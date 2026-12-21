"""CLI per-run log file tests (issue #73)."""

import io
import logging
import tarfile
import zipfile
from pathlib import Path

import pytest

from chronicler import version_banner
from chronicler import run_postprocessing as cli


def _make_valid_coremark_zip(directory: Path) -> Path:
    """Create a minimal valid Zathras results_coremark.zip archive in ``directory``."""
    csv_body = (
        "# Test general meta start\n"
        "# Test: coremark\n"
        "# Results version: v1.01\n"
        "# Host: test-host\n"
        "# Test general meta end\n"
        "iteration,threads,IterationsPerSec,Start_Date,End_Date\n"
        "1,4,119358.448340,2026-02-04T00:13:05Z,2026-02-04T00:13:39Z\n"
    )
    result_dir_name = "coremark_2026.02.04-00.13.05"
    tar_buffer = io.BytesIO()
    with tarfile.open(fileobj=tar_buffer, mode="w") as tar:
        dir_info = tarfile.TarInfo(name=result_dir_name)
        dir_info.type = tarfile.DIRTYPE
        dir_info.mode = 0o755
        tar.addfile(dir_info)

        files = {
            "test_results_report": "PASS\n",
            "results_coremark.csv": csv_body,
            "version": "commit: v1.0.0\n",
            "tuned_setting": "throughput-performance\n",
        }
        for filename, content in files.items():
            data = content.encode("utf-8")
            info = tarfile.TarInfo(name=f"{result_dir_name}/{filename}")
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))

    tar_buffer.seek(0)
    archive_path = directory / "results_coremark.zip"
    with zipfile.ZipFile(archive_path, "w") as zf:
        zf.writestr("results_coremark_.tar", tar_buffer.read())
    return archive_path


def _make_corrupt_streams_zip(directory: Path) -> Path:
    """Create an intentionally corrupt results_streams.zip that triggers a traceback."""
    archive_path = directory / "results_streams.zip"
    archive_path.write_bytes(b"not-a-valid-zip-archive")
    return archive_path


def _run_main(monkeypatch, argv: list[str]) -> int:
    """Invoke cli.main() with patched sys.argv and return the SystemExit code."""
    monkeypatch.setattr("sys.argv", ["chronicler", *argv])
    with pytest.raises(SystemExit) as exc_info:
        cli.main()
    return int(exc_info.value.code)


def test_log_dir_captures_banner_argv_config_traceback_and_summary(
    tmp_path, monkeypatch, capsys
):
    """--log-dir creates one timestamped log with DEBUG tracebacks even without --verbose."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _make_valid_coremark_zip(input_dir)
    _make_corrupt_streams_zip(input_dir)

    out_json = tmp_path / "out_json"
    log_dir = tmp_path / "logs"

    code = _run_main(
        monkeypatch,
        [
            "--input",
            str(input_dir),
            "--output-json",
            str(out_json),
            "--log-dir",
            str(log_dir),
        ],
    )
    assert code == 1

    captured = capsys.readouterr()
    log_files = list(log_dir.glob("chronicler_*.log"))
    assert len(log_files) == 1
    log_file = log_files[0]

    stdout_lines = [line for line in captured.out.splitlines() if line.strip()]
    assert stdout_lines[-1] == f"Log file: {log_file.resolve()}"
    assert "Traceback (most recent call last):" not in captured.err

    contents = log_file.read_text(encoding="utf-8")
    assert version_banner() in contents
    assert "Command: chronicler" in contents
    assert "Config:" in contents
    assert "Traceback (most recent call last):" in contents
    assert "PROCESSING SUMMARY" in contents
    assert "Successful: 1" in contents
    assert "Failed: 1" in contents


def test_log_file_exact_path_overrides_log_dir_and_env(tmp_path, monkeypatch, capsys):
    """--log-file exact path takes precedence over --log-dir and CHRONICLER_LOG_DIR."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _make_valid_coremark_zip(input_dir)

    env_log_dir = tmp_path / "env_logs"
    flag_log_dir = tmp_path / "flag_logs"
    exact_log_file = tmp_path / "custom" / "run.log"
    monkeypatch.setenv("CHRONICLER_LOG_DIR", str(env_log_dir))

    code = _run_main(
        monkeypatch,
        [
            "--input",
            str(input_dir),
            "--output-json",
            str(tmp_path / "json"),
            "--log-dir",
            str(flag_log_dir),
            "--log-file",
            str(exact_log_file),
        ],
    )
    assert code == 0
    assert exact_log_file.is_file()
    assert not env_log_dir.exists()
    assert not flag_log_dir.exists()

    captured = capsys.readouterr()
    assert f"Log file: {exact_log_file.resolve()}" in captured.out


def test_env_chronicler_log_dir_used_when_no_cli_flag(tmp_path, monkeypatch):
    """CHRONICLER_LOG_DIR is used when neither --log-file nor --log-dir is provided."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _make_valid_coremark_zip(input_dir)

    env_log_dir = tmp_path / "from_env"
    monkeypatch.setenv("CHRONICLER_LOG_DIR", str(env_log_dir))

    code = _run_main(
        monkeypatch,
        ["--input", str(input_dir), "--output-json", str(tmp_path / "json")],
    )
    assert code == 0
    log_files = list(env_log_dir.glob("chronicler_*.log"))
    assert len(log_files) == 1


def test_default_location_uses_xdg_state_home(tmp_path, monkeypatch):
    """With no flag or CHRONICLER_LOG_DIR, default log lands in $XDG_STATE_HOME/chronicler/logs."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _make_valid_coremark_zip(input_dir)

    xdg_state = tmp_path / "state_home"
    monkeypatch.setenv("XDG_STATE_HOME", str(xdg_state))
    monkeypatch.delenv("CHRONICLER_LOG_DIR", raising=False)

    code = _run_main(
        monkeypatch,
        ["--input", str(input_dir), "--output-json", str(tmp_path / "json")],
    )
    assert code == 0
    expected_dir = xdg_state / "chronicler" / "logs"
    assert len(list(expected_dir.glob("chronicler_*.log"))) == 1


def test_default_location_falls_back_to_home_local_state(tmp_path, monkeypatch):
    """When XDG_STATE_HOME is unset, default log lands in ~/.local/state/chronicler/logs."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _make_valid_coremark_zip(input_dir)

    fake_home = tmp_path / "fake_home"
    fake_home.mkdir()
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    monkeypatch.delenv("CHRONICLER_LOG_DIR", raising=False)
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: fake_home))

    code = _run_main(
        monkeypatch,
        ["--input", str(input_dir), "--output-json", str(tmp_path / "json")],
    )
    assert code == 0
    expected_dir = fake_home / ".local" / "state" / "chronicler" / "logs"
    assert len(list(expected_dir.glob("chronicler_*.log"))) == 1


def test_no_log_file_disables_file_logging(tmp_path, monkeypatch, capsys):
    """--no-log-file overrides --log-file, --log-dir, and CHRONICLER_LOG_DIR."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _make_valid_coremark_zip(input_dir)

    env_dir = tmp_path / "env_logs"
    exact_file = tmp_path / "should_not_exist.log"
    monkeypatch.setenv("CHRONICLER_LOG_DIR", str(env_dir))

    code = _run_main(
        monkeypatch,
        [
            "--input",
            str(input_dir),
            "--output-json",
            str(tmp_path / "json"),
            "--log-file",
            str(exact_file),
            "--no-log-file",
        ],
    )
    assert code == 0
    assert not exact_file.exists()
    assert not env_dir.exists()

    captured = capsys.readouterr()
    assert "Log file:" not in captured.out


def test_unwritable_log_path_warns_and_preserves_exit_code(tmp_path, monkeypatch, capsys):
    """Failure to open the log file warns on console and never changes the processing exit code."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _make_valid_coremark_zip(input_dir)

    blocker_file = tmp_path / "not_a_directory"
    blocker_file.write_text("blocking file", encoding="utf-8")
    impossible_log = blocker_file / "subdir" / "run.log"

    code = _run_main(
        monkeypatch,
        [
            "--input",
            str(input_dir),
            "--output-json",
            str(tmp_path / "json"),
            "--log-file",
            str(impossible_log),
        ],
    )
    assert code == 0

    captured = capsys.readouterr()
    assert "Could not open log file" in captured.err
    assert "Log file:" not in captured.out


def test_config_credentials_never_appear_in_log_file(tmp_path, monkeypatch):
    """Resolved config path/source are logged, but secret credentials from the YAML are never written."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _make_valid_coremark_zip(input_dir)

    secret_pw = "super-secret-opensearch-pass-98765"
    config_file = tmp_path / "export_config.yml"
    config_file.write_text(
        f"opensearch:\n  url: https://opensearch.example.internal:9200\n  username: svc-bench\n  password: {secret_pw}\n",
        encoding="utf-8",
    )
    log_file = tmp_path / "audit.log"

    code = _run_main(
        monkeypatch,
        [
            "--input",
            str(input_dir),
            "--config",
            str(config_file),
            "--output-json",
            str(tmp_path / "json"),
            "--log-file",
            str(log_file),
        ],
    )
    assert code == 0
    contents = log_file.read_text(encoding="utf-8")
    assert str(config_file) in contents
    assert "explicit --config" in contents
    assert secret_pw not in contents


def test_repeated_main_invocations_keep_handler_isolation(tmp_path, monkeypatch):
    """Calling main() twice resets root handlers cleanly without leaking FileHandlers."""
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    _make_valid_coremark_zip(input_dir)

    log1 = tmp_path / "run1.log"
    log2 = tmp_path / "run2.log"

    assert _run_main(
        monkeypatch,
        ["--input", str(input_dir), "--output-json", str(tmp_path / "j1"), "--log-file", str(log1)],
    ) == 0
    assert _run_main(
        monkeypatch,
        ["--input", str(input_dir), "--output-json", str(tmp_path / "j2"), "--log-file", str(log2)],
    ) == 0

    root_file_handlers = [
        h for h in logging.getLogger().handlers if isinstance(h, logging.FileHandler)
    ]
    assert root_file_handlers == []
    assert log1.is_file() and log2.is_file()
