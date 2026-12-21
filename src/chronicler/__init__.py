"""
Chronicler - Benchmark Results Processing and Export

This module handles the extraction, transformation, and export of Zathras
benchmark results to OpenSearch (Horreum export is a stub for future use).
"""

import sys

__version__ = "0.1.0"


def version_banner() -> str:
    """One-line banner naming the Chronicler and Python versions."""
    return f"Chronicler {__version__} (Python {sys.version_info.major}.{sys.version_info.minor})"
