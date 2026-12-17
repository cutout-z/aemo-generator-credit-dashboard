"""A failed test gate says so in run_status.json and publishes nothing (estate review 2026-12-17).

The daily lane failed its pytest gate on 15 and 16 Dec 2026, after the pipeline had
written run_status.json, and exited under `set -e`: the clone's manifest still read
"degraded" (the run's own lanes), and nothing recorded that the gate failed.
deploy/run-update.sh now marks the manifest failed and exits with pytest's code before
`git add`; a manifest marked failed is refused at the publish step too.

Runs the real script with stub flock, git and pipeline; run_status.py runs for real.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from src.run_status import LaneRun, build_manifest, write_run_manifest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy" / "run-update.sh"

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="bash not installed")


def _run(tmp_path: Path, *, pytest_rc: int, run_tests: str = "1", result: str | None = None):
    app = tmp_path / "app"
    (app / ".git").mkdir(parents=True)
    docs = app / "docs" / "data"
    manifest = build_manifest({"geninfo": LaneRun(source="geninfo")}, months_back=2)
    if result:
        manifest["run"]["result"] = result
    write_run_manifest(manifest, docs)
    stub = tmp_path / "bin"
    stub.mkdir()
    calls = tmp_path / "git-calls"
    # flock: always granted. git: logs each call; `diff --cached --quiet` says "changes staged".
    (stub / "flock").write_text("#!/bin/sh\nexit 0\n")
    (stub / "git").write_text(
        f'#!/bin/sh\necho "$*" >> "{calls}"\n'
        'case "$*" in "diff --cached --quiet") exit 1;; esac\nexit 0\n'
    )
    # The pipeline and pytest are stubs; anything else (src.run_status) is the real module.
    (stub / "python").write_text(
        "#!/bin/sh\n"
        'case "$1 $2" in "-m src.main") exit 0;; "-m pytest") exit "$PYTEST_RC";; esac\n'
        f'exec "{sys.executable}" "$@"\n'
    )
    for name in ("flock", "git", "python"):
        (stub / name).chmod(0o755)
    env = {
        **os.environ,
        "PATH": f"{stub}:{os.environ['PATH']}",
        "PYTHONPATH": str(ROOT),
        "APP_DIR": str(app),
        "PYTHON": str(stub / "python"),
        "PYTEST_RC": str(pytest_rc),
        "RUN_TESTS": run_tests,
        "RUN_RAW_CACHE_PRUNE": "0",
    }
    run = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=120)
    git = calls.read_text().splitlines() if calls.exists() else []
    return run, json.loads((docs / "run_status.json").read_text()), git


def _published(git_calls: list[str]) -> bool:
    return any(c.startswith(("add", "commit", "push")) for c in git_calls)


def test_failed_gate_marks_the_manifest_failed_and_publishes_nothing(tmp_path):
    run, manifest, git = _run(tmp_path, pytest_rc=1)
    assert run.returncode == 1, run.stderr      # pytest's exit code, not hidden
    assert manifest["run"]["result"] == "failed"
    assert manifest["run"]["problems"][0].startswith("gate: failed — test gate failed (pytest exit 1)")
    assert not _published(git), git


def test_passing_gate_still_publishes(tmp_path):
    run, manifest, git = _run(tmp_path, pytest_rc=0)
    assert run.returncode == 0, run.stderr
    assert manifest["run"]["result"] == "ok"
    assert "add docs/data/" in git and "push origin main" in git


def test_a_manifest_marked_failed_is_never_published(tmp_path):
    run, manifest, git = _run(tmp_path, pytest_rc=0, run_tests="0", result="failed")
    assert run.returncode != 0
    assert "REFUSING TO PUBLISH" in run.stderr
    assert not _published(git), git
