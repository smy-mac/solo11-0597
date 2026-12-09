#!/usr/bin/env python3
"""Runnable entry point for the wait_ms segment-slot regression.

Delegates to tools.wait_regression, which owns the scenarios and the
warmup-plus-three-measured availability report (final JSON kind
``systems-wait-v1``).

Examples:
    python3 -B tools/verify_wait.py all
    python3 -B tools/verify_wait.py functional
    python3 -B tools/verify_wait.py availability [evidence-dir]
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.wait_regression import main  # noqa: E402

if __name__ == '__main__':
    sys.exit(main(sys.argv))
