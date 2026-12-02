"""Installed-tool behaviour: wheel built from the installed package, `init`, log files, C2S_WORK_DIR."""

import zipfile

from typer.testing import CliRunner

from crdb2spanner.cli.main import app
from crdb2spanner.config import load_job_config
from crdb2spanner.packaging import build_wheel


def test_wheel_from_installed_package(tmp_path):
    whl = build_wheel(tmp_path)
    assert whl.name.startswith("crdb2spanner-") and whl.name.endswith("-py3-none-any.whl")
    names = zipfile.ZipFile(whl).namelist()
    assert "crdb2spanner/cli/main.py" in names
    assert "crdb2spanner/resources/Dockerfile.worker" in names
    assert "crdb2spanner/resources/job.yaml" in names
    assert not any("__pycache__" in n or n.endswith(".pyc") for n in names)
    info = [n for n in names if ".dist-info/" in n]
    assert {n.rsplit("/", 1)[1] for n in info} >= {"METADATA", "WHEEL", "RECORD", "entry_points.txt"}


def test_init_writes_a_job_yaml_that_loads(tmp_path, monkeypatch):
    ws = tmp_path / "migrations" / "uat"
    r = CliRunner().invoke(app, ["init", str(ws)])
    assert r.exit_code == 0, r.output
    for k, v in {"GCP_PROJECT": "p", "SPANNER_INSTANCE": "i", "BUCKET": "b", "CRDB_PASSWORD": "x"}.items():
        monkeypatch.setenv(k, v)
    cfg = load_job_config(ws / "job.yaml")
    assert cfg.target.project == "p" and cfg.cdc.files_read_path == "gs://b/my-database/cdc"
    assert CliRunner().invoke(app, ["init", str(ws)]).exit_code != 0  # never overwrites


def test_work_dir_env_and_command_logs(tmp_path, monkeypatch):
    cfg_file = tmp_path / "job.yaml"
    cfg_file.write_text("job_id: j1\nsource: {database: d, dsn: 'postgresql://x'}\n"
                        "target: {project: p, instance: i, database: d}\n")
    monkeypatch.setenv("C2S_WORK_DIR", str(tmp_path / "state"))
    assert load_job_config(cfg_file).job_dir == tmp_path / "state" / "j1"
    r = CliRunner().invoke(app, ["status", "-c", str(cfg_file)])
    assert r.exit_code == 0, r.output
    assert list((tmp_path / "state" / "j1" / "logs").glob("*.log"))


def test_notify_plan_and_commands():
    from crdb2spanner.config import CdcConfig
    from crdb2spanner.control.notify import create_commands, plan

    cdc = CdcConfig(sink="files", files_read_path="gs://bkt/uat/cdc/",
                    notify_subscription="projects/p1/subscriptions/c2s-uat-cdc")
    p = plan(cdc)
    assert (p.project, p.bucket, p.prefix, p.topic) == ("p1", "bkt", "uat/cdc/", "c2s-uat-cdc")
    notif = create_commands(p)[2]
    assert notif[notif.index("--object-prefix") + 1] == "uat/cdc/" and "gs://bkt" in notif
    import pytest
    with pytest.raises(ValueError):
        plan(CdcConfig(sink="files", files_read_path="./local", notify_subscription="x"))
