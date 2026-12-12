"""Shared fork-safety registry.

Threads and lock state do not survive ``os.fork()``: the child inherits locks
that may be held by threads that no longer exist. Components with locks or
background threads register here; an ``os.register_at_fork`` hook calls their
``handle_fork()`` in the child to re-arm locks and drop dead thread handles so
they restart lazily.
"""

from __future__ import annotations

import contextlib
import os
import threading
import weakref
from typing import Protocol


class ForkAware(Protocol):
    def handle_fork(self) -> None: ...


_registry: weakref.WeakSet[ForkAware] = weakref.WeakSet()
_registry_lock = threading.Lock()
_hook_installed = False


def _after_in_child() -> None:
    global _registry_lock
    _registry_lock = threading.Lock()
    for member in list(_registry):
        # One member failing must not leave the others with inherited locks.
        with contextlib.suppress(Exception):
            member.handle_fork()


def register_fork_aware(member: ForkAware) -> None:
    """Registers ``member`` (weakly) for ``handle_fork()`` in forked children."""
    global _hook_installed
    with _registry_lock:
        _registry.add(member)
        if not _hook_installed and hasattr(os, "register_at_fork"):
            os.register_at_fork(after_in_child=_after_in_child)
            _hook_installed = True
