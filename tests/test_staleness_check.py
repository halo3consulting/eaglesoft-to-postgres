"""The staleness check must alert when syncs stop, even if no sync pod ever starts.

Runs the chart's shell script with fake psql and wget commands on PATH.
"""

import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "chart/eaglesoft-sync/files/check_staleness.sh"


def run_check(tmp_path, psql, wget="exit 0", **env):
    log = tmp_path / "wget.log"
    for name, body in {"psql": psql, "wget": f'echo "$*" >> "{log}"; {wget}'}.items():
        command = tmp_path / name
        command.write_text(f"#!/bin/sh\n{body}\n")
        command.chmod(0o755)
    full_env = {
        "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
        "MAX_AGE_MINUTES": "60",
        "REMINDER_AFTER_MINUTES": "135",
        "PUSHOVER_TOKEN": "test-token",
        "PUSHOVER_USER": "test-user",
        "RETRY_DELAY": "0",
        **env,
    }
    result = subprocess.run(["sh", str(SCRIPT)], env=full_env, capture_output=True, text=True)
    return result, log.read_text().splitlines() if log.exists() else []


@pytest.mark.parametrize("age", [0, 45, 60])
def test_recent_sync_does_not_alert(tmp_path, age):
    result, sent = run_check(tmp_path, f"echo {age}")
    assert result.returncode == 0
    assert sent == []


@pytest.mark.parametrize("age, priority", [(61, 1), (120, 1), (136, 0), (1682, 0)])
def test_stale_sync_alerts_once_then_reminds_quietly(tmp_path, age, priority):
    result, sent = run_check(tmp_path, f"echo {age}")
    assert result.returncode == 1
    assert len(sent) == 1
    assert f"priority={priority}&" in sent[0]
    assert f"for%20{age}%20minutes" in sent[0]


@pytest.mark.parametrize(
    "psql, text", [("exit 2", "Could%20not%20read"), ("echo -1", "ever%20been%20recorded")]
)
def test_unknown_status_alerts(tmp_path, psql, text):
    result, sent = run_check(tmp_path, psql)
    assert result.returncode == 1
    assert len(sent) == 1
    assert text in sent[0]


def test_failed_push_is_retried(tmp_path):
    result, sent = run_check(tmp_path, "echo 90", wget="exit 1")
    assert result.returncode == 1
    assert len(sent) == 3


def test_missing_pushover_credentials_fail_the_job(tmp_path):
    result, sent = run_check(tmp_path, "echo 90", PUSHOVER_TOKEN="")
    assert result.returncode == 1
    assert sent == []
    assert "are missing" in result.stderr
