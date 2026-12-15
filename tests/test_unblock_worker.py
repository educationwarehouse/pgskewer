"""
The `unblock()` worker's error paths, called in-process.

`unblock()` normally starts the worker as a subprocess; calling `main()` directly
makes the cases that a healthy parent never triggers easy to set up.
"""

import sys
from pathlib import Path

import dill
import pytest

from src.pgskewer._unblock_worker import _dump_exception, main


def worker_paths(tmp_path: Path) -> list[Path]:
    names = ["fn", "args", "result", "error", "stdout", "stderr"]
    return [tmp_path / f"{name}.bin" for name in names]


def test_wrong_number_of_arguments(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(sys, "argv", ["_unblock_worker"])

    assert main() == 2


def test_unreadable_function_payload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    paths = worker_paths(tmp_path)
    fn_path, args_path, _result_path, error_path, *_ = paths
    fn_path.write_bytes(b"this is not a pickle")
    args_path.write_bytes(dill.dumps(()))
    monkeypatch.setattr(sys, "argv", ["_unblock_worker", *map(str, paths)])

    assert main() == 1

    payload = dill.loads(error_path.read_bytes())
    assert isinstance(payload["exc"], Exception)
    assert payload["traceback"]


def test_dump_exception_falls_back_for_unpicklable_exceptions(tmp_path: Path):
    error_path = tmp_path / "error.bin"
    # dill can't pickle a generator, so it can't pickle this exception either
    exc = ValueError(x for x in [1])

    _dump_exception(str(error_path), exc)

    payload = dill.loads(error_path.read_bytes())
    assert isinstance(payload["exc"], RuntimeError)
    assert "generator" in str(payload["exc"])
