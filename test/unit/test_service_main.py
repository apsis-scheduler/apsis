import asyncio

import pytest

from apsis.service import main

# -------------------------------------------------------------------------------


class _Built(Exception):
    """Stops `serve` once its event loop is set up."""


@pytest.mark.parametrize("kw_args, debug", [({}, False), ({"debug": True}, True)])
def test_serve_loop_debug(monkeypatch, kw_args: dict[str, bool], debug: bool):
    """The event loop runs in debug mode only with the debug flag."""
    loops = []

    def build_apsis(cfg: dict) -> None:
        raise _Built

    # capture the new loop without installing it for later tests
    monkeypatch.setattr(asyncio, "set_event_loop", loops.append)
    monkeypatch.setattr(main, "build_apsis", build_apsis)
    with pytest.raises(_Built):
        main.serve({}, **kw_args)

    (loop,) = loops
    assert loop.get_debug() is debug
    loop.close()
