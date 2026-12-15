import asyncio
import os
import typing as t

import pytest
from pgqueuer.db import AsyncpgDriver
from typedal import TypeDAL

from src.pgskewer import ImprovedQueuer, parse_payload, safe_dill, safe_json, unblock
from src.pgskewer.queuer import _extract_initial_payload
from src.pgskewer.unblocking import _attach_worker_traceback

pytestmark = pytest.mark.anyio


def test_safe_json():
    # validate the examples in the safe_json docstring:
    assert safe_json('{"key": "value"}') == safe_json(b'{"key": "value"}') == {"key": "value"}
    assert safe_json("invalid json") is None
    assert safe_json(None) is None


def test_safe_dill_only_reads_bytes():
    assert safe_dill('{"key": "value"}') is None
    assert safe_dill(None) is None


def test_parse_payload_strict():
    assert parse_payload(None) is None

    with pytest.raises(ValueError, match="strict=True"):
        parse_payload(None, strict=True)


def test_extract_initial_payload_without_pipeline():
    assert _extract_initial_payload(None) == (None, {})
    assert _extract_initial_payload("raw") == ("raw", {})


def test_attach_worker_traceback_without_traceback():
    exc = ValueError("boom")

    assert _attach_worker_traceback(exc, None) is exc
    assert not getattr(exc, "__notes__", [])


class NoNotesError(Exception):
    def add_note(self, note: str, /) -> None:
        raise TypeError("this exception refuses notes")


def test_attach_worker_traceback_when_add_note_fails():
    exc = NoNotesError("boom")

    replacement = _attach_worker_traceback(exc, "Traceback: worker line 1")

    # the original can't carry the traceback, so a RuntimeError with both messages replaces it
    assert isinstance(replacement, RuntimeError)
    assert "boom" in str(replacement)
    assert "Traceback: worker line 1" in str(replacement)


def offline_queuer() -> ImprovedQueuer:
    # `pipeline()` only reads the entrypoint registry, so no database connection is needed
    return ImprovedQueuer(AsyncpgDriver(t.cast(t.Any, None)))


def test_pipeline_rejects_invalid_steps():
    pgq = offline_queuer()

    async def unregistered(job): ...

    with pytest.raises(ValueError, match="not registered as an entrypoint"):
        pgq.pipeline(unregistered)

    with pytest.raises(TypeError, match="Step must be a string, function, or Sequence"):
        pgq.pipeline(t.cast(t.Any, 123))


def test_pipeline_warns_about_missing_steps(capsys: pytest.CaptureFixture[str]):
    pgq = offline_queuer()

    @pgq.entrypoint("known")
    async def known(job): ...

    pgq.pipeline(["known", "missing_step", ["known", "missing_substep"]])
    output = capsys.readouterr().out

    assert "step 'missing_step' is missing" in output
    assert "step 'missing_substep' is missing" in output
    assert "step 'known' is missing" not in output

    pgq.pipeline(["missing_step"], check=False)
    assert capsys.readouterr().out == ""


def time_blocker(duration):
    import time

    time.sleep(duration)
    return duration


def db_blocker():
    db = TypeDAL("sqlite:memory")

    try:
        db.executesql("select 1")
        return 1
    finally:
        db.close()


class UnblockTestError(RuntimeError):
    pass


def fail_blocker():
    raise UnblockTestError("boom from worker")


def sleep_blocker(duration):  # pragma: no cover - its worker is killed, so it never writes coverage data
    import time

    time.sleep(duration)
    return duration


async def test_unblock():
    time_result = await unblock(time_blocker, 2)
    assert time_result == 2

    db_result = await unblock(db_blocker)
    assert db_result == 1


async def test_unblock_local_callable():
    # Local callables are not importable by module path in worker processes.
    # unblock() should serialize and execute them anyway.
    def local_blocker(value):
        return value + 1

    assert await unblock(local_blocker, 41) == 42
    assert await unblock(local_blocker, 41, logs=False) == 42


async def test_unblock_forwards_exceptions():
    with pytest.raises(UnblockTestError, match="boom from worker"):
        await unblock(fail_blocker)

    with pytest.raises(UnblockTestError, match="boom from worker"):
        await unblock(fail_blocker, logs=False)


async def test_unblock_exception_contains_worker_traceback():
    with pytest.raises(UnblockTestError) as exc_info:
        await unblock(fail_blocker)

    notes = getattr(exc_info.value, "__notes__", [])
    joined = "\n".join(notes)
    assert "Remote traceback from unblock worker:" in joined
    assert "fail_blocker" in joined


async def test_unblock_cancel_propagates():
    task = asyncio.create_task(unblock(sleep_blocker, 5000))
    await asyncio.sleep(0.1)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


async def test_unblock_worker_exit_without_error_payload():
    # os._exit ends the worker immediately, so it never writes a result or an error payload
    with pytest.raises(RuntimeError, match="exited with status 3 without error payload"):
        await unblock(os._exit, 3, logs=False)
