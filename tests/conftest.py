"""Shared pytest configuration for Manatuabon test suite.

Ensures the project root is on sys.path so all production imports
(both ``manatuabon.*`` and backward-compatible root wrappers) resolve
correctly regardless of where pytest is invoked from.
"""

import sys
from pathlib import Path

# Project root = parent of this tests/ directory
_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)
