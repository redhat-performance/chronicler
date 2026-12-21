"""version_banner() helper: reports Chronicler and Python versions."""

import sys

from chronicler import version_banner


def test_version_banner_contains_versions():
    banner = version_banner()
    assert "Chronicler" in banner
    from chronicler import __version__
    assert __version__ in banner
    assert f"Python {sys.version_info.major}.{sys.version_info.minor}" in banner
