"""Typed Python SDK and CLI wrapper for parqscope."""

from .api import ParqscopeError, TraceResult, inspect, trace

__all__ = ["ParqscopeError", "TraceResult", "inspect", "trace"]
__version__ = "0.1.0"
