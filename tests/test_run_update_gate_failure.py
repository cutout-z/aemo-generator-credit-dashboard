"""Every failed run is recorded and leaves docs/data as the last commit (estate review 2026-12-17).

The daily lane failed its pytest gate on 15 and 16 Dec 2026 and exited under `set -e`:
nothing recorded which stage failed, and the rejected files stayed in docs/data, where the
next run reads them as its baseline (continuity guard, last-known-good fallbacks, the
processed-cache restore). deploy/run-update.sh now records any non-zero exit after the
lock (stage, exit code) under .git/run-update, keeps the rejected files aside, and puts
docs/data back to the last commit; it does the same restore before the pipeline, for a
clone a run without this record left dirty.

Runs the real script and real git against a local bare origin. flock, the pipeline and
pytest are stubs; src.run_status runs for real.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest

from src.run_status import LaneRun, _cli, build_manifest, write_run_manifest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy" / "run-update.sh"

pytestmark = pytest.mark.skipif(
    shutil.which("bash") is None or shutil.which("git") is None, reason="bash and git needed"
)

# The user's git config (signing, hooks, identity) must not reach these repos.
GIT_ENV = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
           "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}

# The stub pipeline: changes a tracked file, adds an untracked one in a new folder, writes
# this run's manifest, notes whether it started from a clean docs/data, exits PIPELINE_RC.
PIPELINE = """
import os, subprocess, sys
from pathlib import Path
from src.run_status import LaneRun, build_manifest, write_run_manifest
docs = Path("docs/data")
dirty = subprocess.run(["git", "status", "--porcelain", "--", "docs/data"],
                       capture_output=True, text=True, check=True).stdout
Path(os.environ["START_STATE"]).write_text(dirty)
if os.environ.get("PIPELINE_WRITES", "1") == "1":
    (docs / "generators" / "A.json").write_text('{"rejected": true}')
    (docs / "offer_curves").mkdir(exist_ok=True)
    (docs / "offer_curves" / "new.json").write_text("{}")
    # months_back=3: unlike the seeded manifest even when both are written in the same second.
    write_run_manifest(build_manifest({"geninfo": LaneRun(source="geninfo")}, months_back=3), docs)
sys.exit(int(os.environ["PIPELINE_RC"]))
"""


def _git(*args, cwd):
    return subprocess.run(["git", *args], cwd=cwd, env=GIT_ENV, capture_output=True, text=True,
                          check=True).stdout.strip()


def _setup(tmp_path: Path, *, result: str | None = None, manifest: bool = True) -> tuple[Path, Path]:
    origin = tmp_path / "origin.git"
    _git("init", "-q", "--bare", "-b", "main", str(origin), cwd=tmp_path)
    app = tmp_path / "app"
    _git("clone", "-q", str(origin), str(app), cwd=tmp_path)
    _git("checkout", "-q", "-b", "main", cwd=app)
    docs = app / "docs" / "data"
    (docs / "generators").mkdir(parents=True)
    (docs / "generators" / "A.json").write_text('{"published": true}')
    if manifest:
        m = build_manifest({"geninfo": LaneRun(source="geninfo")}, months_back=2)
        if result:
            m["run"]["result"] = result
        write_run_manifest(m, docs)
    (app / ".gitignore").write_text("docs/data/ignored.tmp\n")
    _git("add", "-A", cwd=app)
    _git("commit", "-q", "-m", "seed", cwd=app)
    _git("push", "-q", "origin", "main", cwd=app)
    return origin, app


def _run(tmp_path: Path, origin: Path, app: Path, *, pipeline_rc: int = 0, pytest_rc: int = 0,
         run_tests: str = "1", pipeline_writes: str = "1"):
    stub = tmp_path / "bin"
    stub.mkdir(exist_ok=True)
    (tmp_path / "pipeline.py").write_text(PIPELINE)
    (stub / "flock").write_text("#!/bin/sh\nexit 0\n")
    (stub / "python").write_text(
        "#!/bin/sh\n"
        f'case "$1 $2" in "-m src.main") exec "{sys.executable}" "{tmp_path / "pipeline.py"}";;\n'
        '  "-m pytest") exit "$PYTEST_RC";; esac\n'
        f'exec "{sys.executable}" "$@"\n'
    )
    for name in ("flock", "python"):
        (stub / name).chmod(0o755)
    env = {
        **GIT_ENV,
        "PATH": f"{stub}:{os.environ['PATH']}",
        "PYTHONPATH": str(ROOT),
        "APP_DIR": str(app),
        "PYTHON": str(stub / "python"),
        "PIPELINE_RC": str(pipeline_rc),
        "PIPELINE_WRITES": pipeline_writes,
        "PYTEST_RC": str(pytest_rc),
        "RUN_TESTS": run_tests,
        "RUN_RAW_CACHE_PRUNE": "0",
        "START_STATE": str(tmp_path / "start-state"),
    }
    return subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=120)


def _origin_head(origin: Path) -> str:
    return _git("rev-parse", "main", cwd=origin)


def _docs_status(app: Path) -> str:
    return _git("status", "--porcelain", "--", "docs/data", cwd=app)


def _record(app: Path) -> dict:
    return json.loads((app / ".git" / "run-update" / "last-failure.json").read_text())


def _assert_failed_and_clean(run, origin, app, seeded, *, stage: str, rc: int):
    assert run.returncode == rc, run.stdout + run.stderr
    assert f"FAILED: stage {stage} exited {rc}" in run.stderr
    record = _record(app)
    assert (record["result"], record["stage"], record["exit_code"]) == ("failed", stage, rc)
    log = (app / ".git" / "run-update" / "failures.log").read_text()
    assert f"stage={stage} exit={rc}" in log
    assert _origin_head(origin) == seeded, "a failed run published"
    assert _docs_status(app) == "", "a failed run left its files in docs/data"
    assert (app / "docs" / "data" / "generators" / "A.json").read_text() == '{"published": true}'


@pytest.mark.parametrize("stage,kwargs,rc", [
    ("pipeline", {"pipeline_rc": 3}, 3),   # src.main aborts: a guard, an exception, the constraints lane
    ("tests", {"pytest_rc": 1}, 1),        # the test gate, as on 15 and 16 Dec 2026
])
def test_a_failed_stage_is_recorded_and_docs_data_restored(tmp_path, stage, kwargs, rc):
    origin, app = _setup(tmp_path)
    seeded = _origin_head(origin)
    (app / "docs" / "data" / "ignored.tmp").write_text("not ours")

    run = _run(tmp_path, origin, app, **kwargs)

    _assert_failed_and_clean(run, origin, app, seeded, stage=stage, rc=rc)
    assert not (app / "docs" / "data" / "offer_curves").exists()
    # Ignored files stay: the restore is never `git clean -x`.
    assert (app / "docs" / "data" / "ignored.tmp").read_text() == "not ours"
    # The run's own manifest, marked failed, outside docs/data.
    failed = json.loads((app / ".git" / "run-update" / "failed-run" / "run_status.json").read_text())
    assert failed["run"]["result"] == "failed"
    assert failed["run"]["problems"][0] == f"gate: failed — stage {stage} exited {rc}; not published"
    # The rejected files, kept aside once.
    with tarfile.open(app / ".git" / "run-update" / "rejected-docs-data.tar.gz") as tar:
        assert {"docs/data/generators/A.json", "docs/data/offer_curves/new.json",
                "docs/data/run_status.json"} <= set(tar.getnames())


def test_a_rejected_push_is_recorded(tmp_path):
    origin, app = _setup(tmp_path)
    seeded = _origin_head(origin)
    hook = origin / "hooks" / "pre-receive"
    hook.write_text("#!/bin/sh\nexit 1\n")
    hook.chmod(0o755)

    run = _run(tmp_path, origin, app)

    assert run.returncode != 0
    record = _record(app)
    assert (record["stage"], record["exit_code"]) == ("push", run.returncode)
    assert _origin_head(origin) == seeded
    assert _docs_status(app) == ""   # committed locally: the next run pushes it


def test_a_passing_run_publishes(tmp_path):
    origin, app = _setup(tmp_path)
    seeded = _origin_head(origin)

    run = _run(tmp_path, origin, app)

    assert run.returncode == 0, run.stdout + run.stderr
    assert _origin_head(origin) != seeded
    assert _git("show", "main:docs/data/generators/A.json", cwd=origin) == '{"rejected": true}'
    assert not (app / ".git" / "run-update" / "last-failure.json").exists()
    assert _docs_status(app) == ""


def test_the_next_run_starts_from_the_last_commit(tmp_path):
    """A clone a failed run left dirty (as on 15 and 16 Dec 2026) is restored before the pipeline."""
    origin, app = _setup(tmp_path)
    docs = app / "docs" / "data"
    (docs / "generators" / "A.json").write_text('{"rejected": true}')
    (docs / "offer_curves").mkdir()
    (docs / "offer_curves" / "left.json").write_text("{}")

    run = _run(tmp_path, origin, app, pipeline_writes="0")

    assert run.returncode == 0, run.stdout + run.stderr
    assert (tmp_path / "start-state").read_text() == "", "the pipeline started from a dirty docs/data"
    assert "left by an earlier run" in run.stdout
    assert _docs_status(app) == ""
    with tarfile.open(app / ".git" / "run-update" / "rejected-docs-data.tar.gz") as tar:
        assert "docs/data/offer_curves/left.json" in tar.getnames()


def test_a_recorded_failure_survives_a_later_passing_run(tmp_path):
    origin, app = _setup(tmp_path)
    _run(tmp_path, origin, app, pytest_rc=1)

    run = _run(tmp_path, origin, app)

    assert run.returncode == 0, run.stdout + run.stderr
    assert "Last recorded failure:" in run.stdout and '"stage": "tests"' in run.stdout
    assert _record(app)["stage"] == "tests"


def test_a_manifest_marked_failed_is_never_published(tmp_path):
    origin, app = _setup(tmp_path, result="failed")
    seeded = _origin_head(origin)

    run = _run(tmp_path, origin, app, run_tests="0", pipeline_writes="0")

    assert "REFUSING TO PUBLISH" in run.stderr
    _assert_failed_and_clean(run, origin, app, seeded, stage="publish-check", rc=1)


@pytest.mark.parametrize("content", [None, "{not json", json.dumps({"run": {}})])
def test_check_publishable_refuses_a_missing_or_unreadable_manifest(tmp_path, content, capsys):
    if content is not None:
        (tmp_path / "run_status.json").write_text(content)
    assert _cli(["check-publishable", str(tmp_path)]) == 1
    assert "REFUSING TO PUBLISH" in capsys.readouterr().err


def test_check_publishable_passes_a_valid_manifest(tmp_path):
    write_run_manifest(build_manifest({"geninfo": LaneRun(source="geninfo")}, months_back=2), tmp_path)
    assert _cli(["check-publishable", str(tmp_path)]) == 0
