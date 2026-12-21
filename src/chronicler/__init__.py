"""
Chronicler - Benchmark Results Processing and Export

This module handles the extraction, transformation, and export of Zathras
benchmark results to OpenSearch (Horreum export is a stub for future use).
"""

import platform

__version__ = "0.1.0"


def version_banner() -> str:
    """Return a single-line Chronicler + Python version banner."""
    return f"chronicler {__version__} (Python {platform.python_version()})"
