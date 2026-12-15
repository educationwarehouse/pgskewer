"""Run blocking synchronous functions in a separate process, without blocking the event loop."""

import asyncio
import os
import sys
import tempfile
import typing as t
from pathlib import Path

import dill


def _serialize_callable_and_args(sync_fn: t.Callable[..., t.Any], args: tuple[t.Any, ...]) -> tuple[bytes, bytes]:
    return dill.dumps(sync_fn, recurse=True), dill.dumps(args, recurse=True)  # nosec


def _attach_worker_traceback(exc: BaseException, worker_traceback: str | None) -> BaseException:
    if not worker_traceback:
        return exc

    note = "Remote traceback from unblock worker:\n" + worker_traceback.rstrip()
    try:
        exc.add_note(note)
        return exc
    except Exception:  # noqa: BLE001 - extremely defensive fallback for exception types without add_note
        return RuntimeError(f"{exc}\n\n{note}")


async def _run_subprocess_callable(
    sync_fn: t.Callable[..., t.Any],
    args: tuple[t.Any, ...],
    stdout_path: Path | None,
    stderr_path: Path | None,
) -> t.Any:
    fn_bytes, args_bytes = _serialize_callable_and_args(sync_fn, args)

    with tempfile.TemporaryDirectory() as work_dir:
        work_path = Path(work_dir)
        fn_path = work_path / "fn.bin"
        args_path = work_path / "args.bin"
        result_path = work_path / "result.bin"
        error_path = work_path / "error.bin"

        fn_path.write_bytes(fn_bytes)
        args_path.write_bytes(args_bytes)

        worker_stdout_path = stdout_path or Path(os.devnull)
        worker_stderr_path = stderr_path or Path(os.devnull)

        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            f"{__package__}._unblock_worker",
            str(fn_path),
            str(args_path),
            str(result_path),
            str(error_path),
            str(worker_stdout_path),
            str(worker_stderr_path),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            return_code = await proc.wait()
        except asyncio.CancelledError:
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
            raise

        serializer: t.Any = dill

        if return_code == 0:
            return serializer.loads(result_path.read_bytes())  # nosec

        if error_path.exists() and error_path.stat().st_size:
            # the worker (always from this same install) writes {"exc": <exception>, "traceback": <str>}
            payload = serializer.loads(error_path.read_bytes())  # nosec
            raise _attach_worker_traceback(payload["exc"], payload["traceback"])

        raise RuntimeError(f"unblock() worker exited with status {return_code} without error payload")


def _read_from(file_path: Path, pos: int) -> tuple[str, int]:
    """Read everything after `pos`; returns the new content and the new position."""
    with file_path.open() as f:
        f.seek(pos)
        return f.read(), f.tell()


async def stream_file(file_path: Path, stream: t.Literal["out", "err"], stop_event: asyncio.Event | None = None):
    """
    Stream a file's content in real-time to stdout or stderr.

    This function continuously reads from a file and writes new content to
    the specified output stream. It stops when the stop_event is set and
    there is no unread content left in the file.

    Args:
        file_path: Path to the file to stream.
        stream: Target stream - "out" for stdout, "err" for stderr.
        stop_event: Optional event to signal when to stop streaming.

    Example:
        >>> stop_event = asyncio.Event()
        >>> task = asyncio.create_task(stream_file(Path("output.log"), "out", stop_event))
        >>> # ... do some work ...
        >>> stop_event.set()  # Stop streaming
        >>> await task
    """

    pos = 0
    output_stream = sys.stdout if stream == "out" else sys.stderr
    while True:
        wrote_content = False
        if file_path.exists():
            new_content, pos = await asyncio.to_thread(_read_from, file_path, pos)
            if new_content:
                output_stream.write(new_content)
                output_stream.flush()  # Force flush for real-time output
                wrote_content = True

        if stop_event and stop_event.is_set() and not wrote_content:
            break

        await asyncio.sleep(0.1)


async def unblock[*Ts, R](sync_fn: t.Callable[[*Ts], R], *args: *Ts, logs: bool = True) -> R:
    """
    Convert a blocking synchronous function to async with real-time log streaming.

    This function runs a synchronous function in a separate process while
    providing real-time streaming of its stdout and stderr output. It's
    useful for integrating blocking operations into async workflows.

    Args:
        sync_fn: The synchronous function to execute.
        *args: Arguments to pass to the synchronous function.
        logs: Whether to enable real-time log streaming. If False, logs
            are redirected to /dev/null.

    Returns:
        The return value of the synchronous function.

    Raises:
        Any exception raised by the synchronous function.

    Example:
        >>> import time
        >>> def slow_task(duration):
        ...     print(f"Starting task for {duration} seconds")
        ...     time.sleep(duration)
        ...     print("Task completed")
        ...     return f"Done in {duration}s"
        >>>
        >>> result = await unblock(slow_task, 5)
        >>> print(result)  # "Done in 5s"
    """
    # todo: include unblock() in the test scenario's!
    if not logs:
        return t.cast(R, await _run_subprocess_callable(sync_fn, tuple(args), None, None))

    # store logs in a file so we can read them:
    with tempfile.TemporaryDirectory() as temp_dir:
        # Create log files
        temp_path = Path(temp_dir)
        stdout_path = temp_path / "stdout.txt"
        stderr_path = temp_path / "stderr.txt"

        # Create empty files
        stdout_path.touch()
        stderr_path.touch()

        # Event to stop streaming when task completes
        stop_event = asyncio.Event()

        # Start streaming tasks
        stdout_streamer = asyncio.create_task(stream_file(stdout_path, "out", stop_event))
        stderr_streamer = asyncio.create_task(stream_file(stderr_path, "err", stop_event))

        try:
            # Run the subprocess
            result = t.cast(R, await _run_subprocess_callable(sync_fn, tuple(args), stdout_path, stderr_path))

            # The worker is done: tell the streamers to stop once they have written the remaining output,
            # and give them a moment to do so. (Setting the event only in `finally` made this wait always
            # run its full timeout, because the streamers kept polling until it expired.)
            stop_event.set()
            await asyncio.wait([stdout_streamer, stderr_streamer], timeout=1.0)

            return result

        finally:
            # Clean up streaming tasks
            stop_event.set()

            # Cancel tasks if they're still running
            for task in [stdout_streamer, stderr_streamer]:
                if not task.done():
                    task.cancel()

            # Wait for tasks to complete. Their own cancellation comes back as a result (return_exceptions);
            # a cancellation of `unblock()` itself propagates.
            await asyncio.gather(stdout_streamer, stderr_streamer, return_exceptions=True)
