"""Shared error base classes (no MCP or adapter imports)."""


class SafeError(Exception):
    """An error whose message is vetted to contain no secrets or internals, so it may be
    shown to the MCP client. All other exceptions are reduced to their type name."""
