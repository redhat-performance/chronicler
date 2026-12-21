"""CLI: per-run log file (issue #73)."""

import io
import os
import re
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = REPO_ROOT / "src"

UPERF_CSV = """number_procs,Gb_Sec,trans_sec,lat_usec,test_type,packet_type,packet_size,Start_Date,End_Date
1,8.2,45000.0,120.5,stream,tcp,1024,2026-06-01T10:00:00Z,2026-06-01T10:00:30Z
2,15.8,88000.0,125.2,stream,tcp,1024,2026-06-01T10:01:00Z,2026-06-01T10:01:30Z
"""


def make_result_zip(base: Path, test_name: str, csv_content: str) -> Path:
    """Create a minimal results_{test}.zip (tar-in-zip) like real Zathras output."""
    ts = "2026.03.17-10.00.00"
    dir_name = f"{test_name}_{ts}"
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        di = tarfile.TarInfo(dir_name)
        di.type = tarfile.DIRTYPE
        di.mode = 0o755
        tar.addfile(di)
        files = {
            "test_results_report": "PASS",
            f"results_{test_name}.csv": csv_content,
            "run1_summary": "Run 1 completed",
            "version": "commit: v1.0.0",
        }
        for fn, content in files.items():
            data = content.encode()
            info = tarfile.TarInfo(f"{dir_name}/{fn}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    buf.seek(0)
    zip_path = base / f"results_{test_name}.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr(f"results_{test_name}_.tar", buf.read())
    return zip_path


@pytest.fixture
def input_tree(tmp_path):
    """One good uperf result and one bad (corrupt) coremark result."""
    indir = tmp_path / "in"
    indir.mkdir()
    make_result_zip(indir, "uperf", UPERF_CSV)
    bad = indir / "results_coremark.zip"
    bad.write_bytes(b"this is not a zip archive")
    return indir


def run_cli(input_dir: Path, *extra_args, env_overrides=None):
    env = {**os.environ, "PYTHONPATH": str(SRC)}
    env.update(env_overrides or {})
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "chronicler.run_postprocessing",
            "--input",
            str(input_dir),
            "--output-json",
            str(input_dir.parent / "json"),
            *extra_args,
        ],
        cwd=str(input_dir.parent),
        env=env,
        capture_output=True,
        text=True,
    )


def test_log_dir_produces_log_file_with_debug_content(tmp_path, input_tree):
    log_dir = tmp_path / "logs"
    proc = run_cli(input_tree, "--log-dir", str(log_dir))

    logs = list(log_dir.glob("chronicler_*.log"))
    assert len(logs) == 1, f"expected exactly one log, found {logs}"
    content = logs[0].read_text(encoding="utf-8")

    # Version banner, argv, summary, and DEBUG traceback all present
    from chronicler import __version__

    assert __version__ in content
    assert "Chronicler" in content
    assert "--log-dir" in content  # command line
    assert "PROCESSING SUMMARY" in content
    assert "Successful: 1" in content
    assert "Traceback" in content  # captured even without --verbose

    # Final stdout line tells the user where the log went
    stdout_lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
    assert stdout_lines[-1] == f"Log file: {logs[0].resolve()}"


def test_log_file_exact_path_wins_over_env(tmp_path, input_tree):
    exact = tmp_path / "exact" / "run.log"
    env = {"CHRONICLER_LOG_DIR": str(tmp_path / "env-logs")}
    proc = run_cli(input_tree, "--log-file", str(exact), env_overrides=env)

    assert exact.is_file()
    assert "PROCESSING SUMMARY" in exact.read_text(encoding="utf-8")
    assert not (tmp_path / "env-logs").exists()


def test_default_location_is_xdg_state_home(tmp_path, input_tree):
    state = tmp_path / "state"
    proc = run_cli(input_tree, env_overrides={"XDG_STATE_HOME": str(state)})

    logs = list((state / "chronicler" / "logs").glob("chronicler_*.log"))
    assert len(logs) == 1
    assert f"Log file: {logs[0].resolve()}" in proc.stdout


def test_default_location_falls_back_to_home(tmp_path, input_tree):
    home = tmp_path / "home"
    home.mkdir()
    env = {"XDG_STATE_HOME": "", "HOME": str(home)}
    proc = run_cli(input_tree, env_overrides=env)

    logs = list((home / ".local" / "state" / "chronicler" / "logs").glob("chronicler_*.log"))
    assert len(logs) == 1
    assert f"Log file: {logs[0].resolve()}" in proc.stdout


def test_no_log_file_disables_file_logging(tmp_path, input_tree):
    state = tmp_path / "state"
    proc = run_cli(
        input_tree,
        "--no-log-file",
        env_overrides={"XDG_STATE_HOME": str(state), "CHRONICLER_LOG_DIR": str(tmp_path / "env-logs")},
    )

    assert not state.exists()
    assert not (tmp_path / "env-logs").exists()
    assert "Log file:" not in proc.stdout


def test_config_credentials_not_in_log(tmp_path, input_tree):
    secret = "sup3rs3cret-password"
    config = tmp_path / "config.yml"
    config.write_text(
        f"opensearch:\n  url: http://localhost:9200\n  username: u\n  password: {secret}\n",
        encoding="utf-8",
    )
    log_dir = tmp_path / "logs"
    run_cli(input_tree, "--log-dir", str(log_dir), "--config", str(config))

    log = next(log_dir.glob("chronicler_*.log"))
    content = log.read_text(encoding="utf-8")
    assert secret not in content
    assert str(config) in content  # path is logged, contents are not


def test_unwritable_log_location_warns_and_continues(tmp_path, input_tree):
    # A directory path under a regular file can never be created.
    blocker = tmp_path / "blocker"
    blocker.write_text("i am a file", encoding="utf-8")
    bad_dir = blocker / "sub" / "logs"

    proc = run_cli(input_tree, "--log-dir", str(bad_dir))

    # Exit code driven only by processing results (one failure -> 1)
    assert proc.returncode == 1
    assert "PROCESSING SUMMARY" in proc.stdout
    assert "Log file:" not in proc.stdout
    combined = proc.stderr + proc.stdout
    assert "Could not open log file" in combined
    assert "WARNING" in combined

    # The good result still produced its JSON
    assert list((tmp_path / "json").glob("*.json"))
