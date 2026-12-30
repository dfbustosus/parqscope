"""Typed Python SDK and CLI wrapper for parqscope."""

from .api import (
    ParqscopeError,
    TraceResult,
    assert_gate_passes,
    compare,
    demo,
    doctor,
    inspect,
    optimize,
    trace,
)

__all__ = [
    "ParqscopeError",
    "TraceResult",
    "assert_gate_passes",
    "compare",
    "demo",
    "doctor",
    "inspect",
    "optimize",
    "trace",
]
__version__ = "0.2.2"
