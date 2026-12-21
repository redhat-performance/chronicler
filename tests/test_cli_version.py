"""CLI: --version flag, startup version banner, and summary version line."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

import chronicler
from chronicler.run_postprocessing import ProcessingStats, main, version_banner


def _run_cli(args, tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    src = repo_root / "src"
    return subprocess.run(
        [sys.executable, "-m", "chronicler.run_postprocessing", *args],
        cwd=str(tmp_path),
        env={**os.environ, "PYTHONPATH": str(src)},
        capture_output=True,
        text=True,
    )


def test_version_flag_prints_version_and_exits_zero(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["chronicler", "--version"])
    with pytest.raises(SystemExit) as excinfo:
        main()
    assert excinfo.value.code == 0
    assert chronicler.__version__ in capsys.readouterr().out


def test_version_flag_needs_no_input(tmp_path):
    proc = _run_cli(["--version"], tmp_path)
    assert proc.returncode == 0
    assert chronicler.__version__ in proc.stdout


def test_help_lists_version_flag(tmp_path):
    proc = _run_cli(["--help"], tmp_path)
    assert proc.returncode == 0
    assert "--version" in proc.stdout


def test_summary_includes_version():
    summary = ProcessingStats().get_summary()
    assert f"Chronicler version: {chronicler.__version__}" in summary


def test_version_banner_reports_version_and_python():
    banner = version_banner()
    assert chronicler.__version__ in banner
    assert "Python" in banner


def test_startup_logs_version_banner(tmp_path):
    empty = tmp_path / "in"
    empty.mkdir()
    proc = _run_cli(["--input", str(empty)], tmp_path)
    # The run itself fails (no result directories), but the banner is the
    # first thing the run logs, before any processing happens.
    assert proc.returncode == 1
    assert version_banner() in proc.stderr
