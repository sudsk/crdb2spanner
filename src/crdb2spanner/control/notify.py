"""Bucket notifications for `replicate --source gcs_notify` (`crdb2spanner notify create|delete`).

The changefeeds write files under ``cdc.files_read_path`` (gs://bucket/prefix). Cloud Storage
publishes an OBJECT_FINALIZE message for each new file to a Pub/Sub topic, and the streaming
Dataflow job reads them from ``cdc.notify_subscription``. Uses gcloud, so whoever runs it needs
Pub/Sub admin and storage.buckets.update on the bucket (or run --dry-run and hand the commands over).
"""

from __future__ import annotations

import json
import re
import subprocess
from dataclasses import dataclass


@dataclass
class NotifyPlan:
    project: str
    bucket: str
    prefix: str        # object prefix, ending in "/"
    topic: str         # short name
    subscription: str  # short name


def plan(cdc) -> NotifyPlan:
    path = cdc.files_read_path or ""
    m = re.match(r"^gs://([^/]+)/?(.*)$", path)
    if not m:
        raise ValueError("cdc.files_read_path must be a gs:// path for bucket notifications")
    s = re.match(r"^projects/([^/]+)/subscriptions/([^/]+)$", cdc.notify_subscription or "")
    if not s:
        raise ValueError("set cdc.notify_subscription: projects/<project>/subscriptions/<name>")
    prefix = m.group(2).strip("/")
    return NotifyPlan(s.group(1), m.group(1), f"{prefix}/" if prefix else "", s.group(2), s.group(2))


def _g(p: NotifyPlan, *args: str) -> list[str]:
    return ["gcloud", "--project", p.project, "--quiet", *args]


def create_commands(p: NotifyPlan) -> list[list[str]]:
    notif = _g(p, "storage", "buckets", "notifications", "create", f"gs://{p.bucket}", "--topic", p.topic,
               "--event-types", "OBJECT_FINALIZE", "--payload-format", "json")
    if p.prefix:
        notif += ["--object-prefix", p.prefix]
    return [
        _g(p, "pubsub", "topics", "create", p.topic),
        _g(p, "pubsub", "subscriptions", "create", p.subscription, "--topic", p.topic,
           "--ack-deadline", "120", "--message-retention-duration", "7d"),
        notif,  # gcloud also lets the Cloud Storage service agent publish to the topic
    ]


def _ok(cmd: list[str]) -> bool:
    return subprocess.run(cmd, capture_output=True).returncode == 0


def _notifications(p: NotifyPlan) -> list[dict]:
    out = subprocess.run(_g(p, "storage", "buckets", "notifications", "list", f"gs://{p.bucket}", "--format", "json"),
                         capture_output=True, text=True)
    if out.returncode != 0:
        return []
    items = json.loads(out.stdout or "[]")
    # gcloud returns either the notification resources or {"notification_configuration": {...}} wrappers
    return [i.get("notification_configuration", i) for i in items]


def _ours(p: NotifyPlan, n: dict) -> bool:
    return str(n.get("topic", "")).endswith(f"/topics/{p.topic}") and n.get("object_name_prefix", "") == p.prefix


def create(cdc, dry_run: bool = False, log=print) -> int:
    p = plan(cdc)
    topic_cmd, sub_cmd, notif_cmd = create_commands(p)
    log(f"gs://{p.bucket}/{p.prefix}* -> topic {p.topic} -> subscription {p.subscription} (project {p.project})")
    if dry_run:
        for c in (topic_cmd, sub_cmd, notif_cmd):
            log("  " + " ".join(c))
        return 0
    steps = [
        ("topic", _g(p, "pubsub", "topics", "describe", p.topic), topic_cmd),
        ("subscription", _g(p, "pubsub", "subscriptions", "describe", p.subscription), sub_cmd),
    ]
    for what, exists, cmd in steps:
        if _ok(exists):
            log(f"  {what} exists")
        elif subprocess.run(cmd).returncode != 0:
            log(f"  could not create the {what} - see the error above (try --dry-run and ask an admin)")
            return 1
        else:
            log(f"  {what} created")
    if any(_ours(p, n) for n in _notifications(p)):
        log("  bucket notification exists")
    elif subprocess.run(notif_cmd).returncode != 0:
        log("  could not create the bucket notification (needs storage.buckets.update on the bucket)")
        return 1
    else:
        log("  bucket notification created")
    return 0


def delete(cdc, yes: bool = False, log=print) -> int:
    p = plan(cdc)
    ids = [str(n.get("id")) for n in _notifications(p) if _ours(p, n)]
    cmds = [_g(p, "storage", "buckets", "notifications", "delete",
               f"projects/_/buckets/{p.bucket}/notificationConfigs/{i}") for i in ids]
    cmds += [_g(p, "pubsub", "subscriptions", "delete", p.subscription), _g(p, "pubsub", "topics", "delete", p.topic)]
    for c in cmds:
        log(("  " if yes else "  (dry run) ") + " ".join(c))
        if yes:
            subprocess.run(c)
    if not yes:
        log("dry run: add --yes to delete")
    return 0
