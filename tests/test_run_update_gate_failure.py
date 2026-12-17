"""Every failed run is recorded and leaves docs/data as the last commit (estate review 2026-12-17).

The daily lane failed its pytest gate on 15 and 16 Dec 2026 and exited under `set -e`:
nothing recorded which stage failed, and the rejected files stayed in docs/data, where the
next run's `git add docs/data/` would publish any it does not rewrite, and its continuity
guard reads them. deploy/run-update.sh now records any non-zero exit after the
lock (stage, exit code, a signal included) under .git/run-update, keeps the rejected
files aside, and puts docs/data back to the last commit; it does the same restore before
the pipeline, for a clone a run without this record left dirty. When the sync changes
the script, the run re-executes the new copy.

Runs the real script and real git against a local bare origin. flock, the pipeline and
pytest are stubs; src.run_status runs for real.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tarfile
import time
from pathlib import Path

import pytest

from src.run_status import LaneRun, _cli, build_manifest, write_run_manifest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy" / "run-update.sh"

pytestmark = pytest.mark.skipif(
    shutil.which("bash") is None or shutil.which("git") is None, reason="bash and git needed"
)

# The user's git config (signing, hooks, identity) must not reach these repos.
GIT_ENV = {**{k: v for k, v in os.environ.items() if k != "RUN_UPDATE_REEXEC"}, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
           "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}

# The stub pipeline: notes whether it started from a clean docs/data, changes a tracked
# file and adds an untracked one in a new folder (PIPELINE_WRITES), writes this run's
# manifest (PIPELINE_MANIFEST: ok, failed or none; PIPELINE_TIME fixes its times), sleeps PIPELINE_SLEEP seconds,
# exits PIPELINE_RC.
PIPELINE = """
import os, subprocess, sys, time
from pathlib import Path
from src.run_status import LaneRun, build_manifest, write_run_manifest
if "RUN_UPDATE_REEXEC" in os.environ:  # the test gate would inherit it too
    sys.exit("RUN_UPDATE_REEXEC reached the pipeline")
docs = Path("docs/data")
dirty = subprocess.run(["git", "status", "--porcelain", "--", "docs/data"],
                       capture_output=True, text=True, check=True).stdout
Path(os.environ["START_STATE"]).write_text(dirty)
if os.environ.get("PIPELINE_WRITES", "1") == "1":
    (docs / "generators" / "A.json").write_text('{"rejected": true}')
    (docs / "offer_curves").mkdir(exist_ok=True)
    (docs / "offer_curves" / "new.json").write_text("{}")
if os.environ.get("PIPELINE_MANIFEST", "ok") != "none":
    # months_back=3: unlike the seeded manifest even when both are written in the same second.
    m = build_manifest({"geninfo": LaneRun(source="geninfo")}, months_back=3)
    if os.environ.get("PIPELINE_MANIFEST") == "failed":
        m["run"]["result"] = "failed"
    if os.environ.get("PIPELINE_TIME"):
        m["run"]["started_utc"] = m["run"]["finished_utc"] = os.environ["PIPELINE_TIME"]
    write_run_manifest(m, docs)
time.sleep(float(os.environ.get("PIPELINE_SLEEP", "0")))
sys.exit(int(os.environ["PIPELINE_RC"]))
"""


def _git(*args, cwd):
    return subprocess.run(["git", *args], cwd=cwd, env=GIT_ENV, capture_output=True, text=True,
                          check=True).stdout.strip()


def _setup(tmp_path: Path, *, result: str | None = None, finished: str | None = None,
           with_script: bool = False) -> tuple[Path, Path]:
    origin = tmp_path / "origin.git"
    _git("init", "-q", "--bare", "-b", "main", str(origin), cwd=tmp_path)
    app = tmp_path / "app"
    _git("clone", "-q", str(origin), str(app), cwd=tmp_path)
    _git("checkout", "-q", "-b", "main", cwd=app)
    docs = app / "docs" / "data"
    (docs / "generators").mkdir(parents=True)
    (docs / "generators" / "A.json").write_text('{"published": true}')
    m = build_manifest({"geninfo": LaneRun(source="geninfo")}, months_back=2)
    if result:
        m["run"]["result"] = result
    if finished:
        m["run"]["started_utc"] = m["run"]["finished_utc"] = finished
    write_run_manifest(m, docs)
    if with_script:  # the lanes run the clone's own copy
        (app / "deploy").mkdir()
        shutil.copy(SCRIPT, app / "deploy" / "run-update.sh")
    (app / ".gitignore").write_text("docs/data/ignored.tmp\n")
    _git("add", "-A", cwd=app)
    _git("commit", "-q", "-m", "seed", cwd=app)
    _git("push", "-q", "origin", "main", cwd=app)
    return origin, app


def _env(tmp_path: Path, app: Path, *, pipeline_rc: int = 0, pytest_rc: int = 0,
         run_tests: str = "1", pipeline_writes: str = "1", pipeline_manifest: str = "ok",
         pipeline_sleep: str = "0", **extra: str) -> dict:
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
    return {
        **GIT_ENV,
        "PATH": f"{stub}:{os.environ['PATH']}",
        "PYTHONPATH": str(ROOT),
        "APP_DIR": str(app),
        "PYTHON": str(stub / "python"),
        "PIPELINE_RC": str(pipeline_rc),
        "PIPELINE_WRITES": pipeline_writes,
        "PIPELINE_MANIFEST": pipeline_manifest,
        "PIPELINE_SLEEP": pipeline_sleep,
        "PYTEST_RC": str(pytest_rc),
        "RUN_TESTS": run_tests,
        "RUN_RAW_CACHE_PRUNE": "0",
        "PUSH_CHANGES": "1",
        "RUN_STATE_DIR": str(app / ".git" / "run-update"),
        "RUN_LOCK_FILE": str(app / ".git" / "run-update.lock"),
        "START_STATE": str(tmp_path / "start-state"),
        **extra,
    }


def _default_signals():
    """Start the script with default HUP, INT and TERM. The lane's job is started in the background
    by a shell, so INT is ignored down to this suite, and bash cannot trap a signal that was
    ignored when it started."""
    for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, signal.SIG_DFL)


def _run(tmp_path: Path, origin: Path, app: Path, *, script: Path = SCRIPT, **kwargs):
    env = _env(tmp_path, app, **kwargs)
    return subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=120,
                          preexec_fn=_default_signals)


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

    run = _run(tmp_path, origin, app, PIPELINE_TIME="2099-01-01T00:00:00Z")

    assert run.returncode != 0
    record = _record(app)
    assert (record["stage"], record["exit_code"]) == ("push", run.returncode)
    assert _origin_head(origin) == seeded
    assert _docs_status(app) == ""
    local = _git("rev-parse", "HEAD", cwd=app)
    assert local != seeded

    # The commit stays local. While origin has not moved, the next run's pull is a no-op
    # and its push carries that commit too. (Had origin moved, the pull could not
    # fast-forward and the reset onto origin/main would drop it.) Two real runs never write the
    # same manifest; these two could, within one second, so each gets its own time.
    hook.unlink()
    again = _run(tmp_path, origin, app, PIPELINE_TIME="2099-01-02T00:00:00Z")
    assert again.returncode == 0, again.stdout + again.stderr
    assert _git("merge-base", "--is-ancestor", local, "main", cwd=origin) == ""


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
    assert "offer_curves/left.json" not in _git("ls-tree", "-r", "--name-only", "main", cwd=origin)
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
    origin, app = _setup(tmp_path)
    seeded = _origin_head(origin)

    run = _run(tmp_path, origin, app, run_tests="0", pipeline_manifest="failed")

    assert "says the run failed" in run.stderr
    _assert_failed_and_clean(run, origin, app, seeded, stage="publish-check", rc=1)


def test_a_manifest_from_an_earlier_run_is_never_published(tmp_path):
    """A pipeline that exits 0 without writing its manifest leaves the committed one."""
    origin, app = _setup(tmp_path, finished="2026-12-14T21:40:00Z")
    seeded = _origin_head(origin)

    run = _run(tmp_path, origin, app, run_tests="0", pipeline_manifest="none")

    assert "is not from this run" in run.stderr
    _assert_failed_and_clean(run, origin, app, seeded, stage="publish-check", rc=1)


@pytest.mark.parametrize("sig,rc", [(signal.SIGTERM, 143), (signal.SIGHUP, 129), (signal.SIGINT, 130)])
def test_a_run_stopped_by_a_signal_is_recorded(tmp_path, sig, rc):
    origin, app = _setup(tmp_path)
    seeded = _origin_head(origin)
    before = signal.signal(signal.SIGINT, signal.SIG_IGN)  # as the lane starts this suite
    try:
        proc = subprocess.Popen(
            ["bash", str(SCRIPT)], env=_env(tmp_path, app, pipeline_sleep="60"),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True,
            preexec_fn=_default_signals,
        )
    finally:
        signal.signal(signal.SIGINT, before)
    manifest = app / "docs" / "data" / "run_status.json"
    seeded_manifest = manifest.read_text()
    deadline = time.monotonic() + 60
    while manifest.read_text() == seeded_manifest:  # the pipeline is now in its sleep
        assert proc.poll() is None and time.monotonic() < deadline, proc.communicate()
        time.sleep(0.05)
    os.killpg(proc.pid, sig)  # as a scheduler's stop or timeout does: the whole group
    out, err = proc.communicate(timeout=60)

    class Run:
        returncode, stdout, stderr = proc.returncode, out, err

    _assert_failed_and_clean(Run, origin, app, seeded, stage="pipeline", rc=rc)


def _push_new_script(tmp_path: Path, origin: Path, marker: str) -> None:
    """Change deploy/run-update.sh on origin, as a merged PR does."""
    other = tmp_path / "other"
    _git("clone", "-q", str(origin), str(other), cwd=tmp_path)
    script = other / "deploy" / "run-update.sh"
    script.write_text(script.read_text().replace(
        "set -euo pipefail\n", f"set -euo pipefail\necho {marker}\n", 1))
    _git("commit", "-q", "-am", "new script", cwd=other)
    _git("push", "-q", "origin", "main", cwd=other)


def test_a_run_whose_sync_changes_the_script_runs_the_new_copy(tmp_path):
    origin, app = _setup(tmp_path, with_script=True)
    _push_new_script(tmp_path, origin, "NEW-COPY-RUNNING")

    run = _run(tmp_path, origin, app, script=app / "deploy" / "run-update.sh")

    assert run.returncode == 0, run.stdout + run.stderr
    assert "changed in the sync; running the new copy" in run.stdout
    assert run.stdout.count("NEW-COPY-RUNNING") == 1  # once: no loop
    assert _git("show", "main:docs/data/generators/A.json", cwd=origin) == '{"rejected": true}'


def test_a_re_executed_run_does_not_re_execute_again(tmp_path):
    origin, app = _setup(tmp_path, with_script=True)
    _push_new_script(tmp_path, origin, "NEW-COPY-RUNNING")

    run = _run(tmp_path, origin, app, script=app / "deploy" / "run-update.sh",
               RUN_UPDATE_REEXEC="1")

    assert run.returncode == 0, run.stdout + run.stderr
    assert "changed again after a re-exec" in run.stderr
    assert "NEW-COPY-RUNNING" not in run.stdout


@pytest.mark.parametrize("content", [None, "{not json", json.dumps({"run": {}})])
def test_check_publishable_refuses_a_missing_or_unreadable_manifest(tmp_path, content, capsys):
    if content is not None:
        (tmp_path / "run_status.json").write_text(content)
    assert _cli(["check-publishable", str(tmp_path)]) == 1
    assert "REFUSING TO PUBLISH" in capsys.readouterr().err


def test_check_publishable_passes_a_valid_manifest(tmp_path):
    write_run_manifest(build_manifest({"geninfo": LaneRun(source="geninfo")}, months_back=2), tmp_path)
    assert _cli(["check-publishable", str(tmp_path)]) == 0


def test_check_publishable_wants_a_manifest_from_this_run(tmp_path, capsys):
    m = build_manifest({"geninfo": LaneRun(source="geninfo")}, months_back=2)
    m["run"]["finished_utc"] = "2026-12-17T21:40:00Z"
    write_run_manifest(m, tmp_path)
    assert _cli(["check-publishable", str(tmp_path), "2026-12-17T21:15:00Z"]) == 0
    assert _cli(["check-publishable", str(tmp_path), "2026-12-17T21:40:00Z"]) == 0
    assert _cli(["check-publishable", str(tmp_path), "2026-12-17T21:40:01Z"]) == 1
    assert "is not from this run" in capsys.readouterr().err
    assert _cli(["check-publishable", str(tmp_path), "yesterday"]) == 1
