"""Ship crdb2spanner to Dataflow workers from wherever it is installed.

``build_wheel`` zips the imported package (a pip/pipx install or a source checkout alike) together
with its installed metadata into a wheel - no source tree, build backend or network needed.
``build_worker_image`` puts that wheel into the Dataflow worker image.
"""

from __future__ import annotations

import base64
import hashlib
import importlib.metadata as md
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

DIST = "crdb2spanner"


def version() -> str:
    try:
        return md.version(DIST)
    except md.PackageNotFoundError:
        return "0.0.0"


def _metadata() -> str:
    try:
        text = md.distribution(DIST).read_text("METADATA")
    except md.PackageNotFoundError:
        text = None
    return text or f"Metadata-Version: 2.1\nName: {DIST}\nVersion: {version()}\n"


def _record_line(name: str, data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
    return f"{name},sha256={digest},{len(data)}"


def build_wheel(out_dir: str | Path, package_dir: str | Path | None = None) -> Path:
    """Write ``crdb2spanner-<version>-py3-none-any.whl`` into ``out_dir`` and return its path."""
    import crdb2spanner

    pkg = Path(package_dir or Path(crdb2spanner.__file__).parent)
    ver = version()
    info = f"{DIST}-{ver}.dist-info"
    wheel = Path(out_dir) / f"{DIST}-{ver}-py3-none-any.whl"
    record: list[str] = []
    with zipfile.ZipFile(wheel, "w", zipfile.ZIP_DEFLATED) as z:
        def add(name: str, data: bytes):
            z.writestr(name, data)
            record.append(_record_line(name, data))

        for f in sorted(pkg.rglob("*")):
            if f.is_file() and "__pycache__" not in f.parts and f.suffix not in (".pyc", ".pyo"):
                add(f"{DIST}/{f.relative_to(pkg).as_posix()}", f.read_bytes())
        add(f"{info}/METADATA", _metadata().encode())
        add(f"{info}/WHEEL", b"Wheel-Version: 1.0\nGenerator: crdb2spanner\nRoot-Is-Purelib: true\nTag: py3-none-any\n")
        add(f"{info}/entry_points.txt", b"[console_scripts]\ncrdb2spanner = crdb2spanner.cli.main:app\n")
        record.append(f"{info}/RECORD,,")
        z.writestr(f"{info}/RECORD", "\n".join(record) + "\n")
    return wheel


def default_image(project: str, region: str, repo: str = "c2s") -> str:
    """Artifact Registry URI; the tag pins the versions the workers must match."""
    import apache_beam

    py = f"{sys.version_info[0]}.{sys.version_info[1]}"
    tag = f"{version().replace('+', '-')}-py{py}-beam{apache_beam.__version__}"
    return f"{region}-docker.pkg.dev/{project}/{repo}/worker:{tag}"


def build_worker_image(project: str, region: str, repo: str = "c2s", image: str | None = None,
                       local_docker: bool = False, log=print) -> str:
    """Build the worker image from the installed package and push it to Artifact Registry."""
    import apache_beam

    image = image or default_image(project, region, repo)
    py = f"{sys.version_info[0]}.{sys.version_info[1]}"
    beam = apache_beam.__version__
    g = ["gcloud", "--project", project, "--quiet"]

    def run(cmd: list[str], check: bool = True) -> int:
        return subprocess.run(cmd, check=check).returncode

    log(f"==> image {image} (Python {py}, Beam {beam})")
    if run([*g, "services", "enable", "artifactregistry.googleapis.com", "cloudbuild.googleapis.com"], False):
        log("  (could not enable the APIs - assuming they are already enabled)")
    if run([*g, "artifacts", "repositories", "describe", repo, "--location", region], False):
        run([*g, "artifacts", "repositories", "create", repo, "--location", region,
             "--repository-format", "docker", "--description", "crdb2spanner images"])

    ctx = Path(tempfile.mkdtemp(prefix="c2s-image-"))
    try:
        from importlib.resources import files

        (ctx / "Dockerfile").write_bytes(files("crdb2spanner.resources").joinpath("Dockerfile.worker").read_bytes())
        log(f"  wheel: {build_wheel(ctx).name}")
        args = ["--build-arg", f"PY={py}", "--build-arg", f"BEAM_VERSION={beam}"]
        if local_docker:
            run(["gcloud", "auth", "configure-docker", f"{region}-docker.pkg.dev", "--quiet"])
            run(["docker", "build", *args, "-t", image, str(ctx)])
            run(["docker", "push", image])
        else:
            steps = ", ".join(f'"{a}"' for a in ["build", *args, "-t", image, "."])
            (ctx / "cloudbuild.yaml").write_text(
                f"steps:\n- name: gcr.io/cloud-builders/docker\n  args: [{steps}]\nimages: [\"{image}\"]\n")
            run([*g, "builds", "submit", "--region", region, "--config", str(ctx / "cloudbuild.yaml"), str(ctx)])
    finally:
        shutil.rmtree(ctx, ignore_errors=True)
    return image
