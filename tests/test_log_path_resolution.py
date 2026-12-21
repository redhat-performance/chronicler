"""Per-run log file path resolution (issue #73)."""

import os
import re
from pathlib import Path

import pytest

from chronicler.run_postprocessing import resolve_log_path


FILENAME_RE = re.compile(
    r"chronicler_\d{8}T\d{6}Z_\d+\.log"
)


class Args:
    """Minimal stand-in for the argparse namespace."""

    def __init__(self, log_file=None, log_dir=None, no_log_file=False):
        self.log_file = log_file
        self.log_dir = log_dir
        self.no_log_file = no_log_file


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    monkeypatch.delenv("CHRONICLER_LOG_DIR", raising=False)
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)


def test_no_log_file_disables_everything(monkeypatch, tmp_path):
    monkeypatch.setenv("CHRONICLER_LOG_DIR", str(tmp_path))
    assert resolve_log_path(Args(log_file=tmp_path / "a.log", log_dir=tmp_path, no_log_file=True)) is None


def test_log_file_exact_path_wins(monkeypatch, tmp_path):
    exact = tmp_path / "exact.log"
    monkeypatch.setenv("CHRONICLER_LOG_DIR", str(tmp_path / "envdir"))
    assert resolve_log_path(Args(log_file=exact, log_dir=tmp_path / "dir")) == exact


def test_log_dir_generates_dated_filename(tmp_path):
    log_dir = tmp_path / "logs"
    path = resolve_log_path(Args(log_dir=log_dir))
    assert path.parent == log_dir
    assert FILENAME_RE.match(path.name), path.name


def test_env_var_log_dir(monkeypatch, tmp_path):
    env_dir = tmp_path / "env-logs"
    monkeypatch.setenv("CHRONICLER_LOG_DIR", str(env_dir))
    path = resolve_log_path(Args())
    assert path.parent == env_dir
    assert FILENAME_RE.match(path.name)


def test_default_xdg_state_home(monkeypatch, tmp_path):
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    path = resolve_log_path(Args())
    assert path.parent == tmp_path / "chronicler" / "logs"
    assert FILENAME_RE.match(path.name)


def test_default_falls_back_to_home(monkeypatch, tmp_path):
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    path = resolve_log_path(Args())
    assert path.parent == tmp_path / ".local" / "state" / "chronicler" / "logs"


def test_empty_xdg_state_home_falls_back(monkeypatch, tmp_path):
    monkeypatch.setenv("XDG_STATE_HOME", "")
    monkeypatch.setenv("HOME", str(tmp_path))
    path = resolve_log_path(Args())
    assert path.parent == tmp_path / ".local" / "state" / "chronicler" / "logs"


def test_empty_env_var_ignored(monkeypatch, tmp_path):
    monkeypatch.setenv("CHRONICLER_LOG_DIR", "")
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    path = resolve_log_path(Args())
    assert path.parent == tmp_path / "chronicler" / "logs"
