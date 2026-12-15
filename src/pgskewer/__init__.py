"""
Enhanced PgQueuer implementation with pipeline support and improved job management.

This module provides an improved version of PgQueuer with additional features like
result storage, cancellation support, crash protection, and pipeline execution.
"""

import asyncio
import contextlib
import functools
import inspect
import json
import os
import sys
import tempfile
import traceback
import typing as t
from pathlib import Path

import asyncpg
import dill
from edwh_uuid7 import uuid7
from pgqueuer import PgQueuer, executors
from pgqueuer.core.completion import CompletionWatcher
from pgqueuer.db import AsyncpgDriver
from pgqueuer.models import JOB_STATUS, Context, Job
from pgqueuer.types import OnFailure

from .helpers import safe_dill, safe_json

type AsyncTask = t.Callable[[Job], t.Awaitable[t.Any]]
# any job function: `(job)` or `(job, context)`; the pgskewer wrappers forward the optional context.
type AnyEntrypoint = t.Callable[..., t.Awaitable[t.Any]]


# Wrap each job with the substep name and job id, using a helper coroutine
async def named_future(
    substep: str, job_id: int, fut: asyncio.Future[JOB_STATUS]
) -> tuple[str, int, JOB_STATUS | Exception]:
    """
    Associate a substep name and job ID with a future for tracking purposes.

    This helper function wraps a future with identifying information so that
    when used with asyncio.as_completed(), you can track which future belongs
    to which job without losing context.

    Args:
        substep: The name of the substep/task being executed.
        job_id: The unique identifier for the job.
        fut: The future representing the job's execution.

    Returns:
        A tuple containing (substep_name, job_id, result_or_exception).
        If the future completes successfully, result is the JOB_STATUS.
        If it raises an exception, the exception is captured and returned.

    Example:
        >>> futures = [named_future("task1", 123, future1), named_future("task2", 124, future2)]
        >>> for coro in asyncio.as_completed(futures):
        ...     substep, job_id, result = await coro
        ...     print(f"Task {substep} (job {job_id}) completed with: {result}")
    """

    try:
        result = await fut
        return substep, job_id, result
    except Exception as e:  # noqa: BLE001  # pragma: no cover
        return substep, job_id, e  # Still capture which substep failed


class TaskResult(t.TypedDict):
    """
    Result structure for individual task execution.

    Attributes:
        status: The final status of the job execution.
        ok: Whether the task completed successfully without exceptions.
        result: The actual result data returned by the task.
    """

    status: JOB_STATUS
    ok: bool
    result: t.Any


class PipelineMeta(t.TypedDict):
    name: str
    steps: list[str | list[str]]


class PipelinePayload(t.TypedDict):
    """
    Complete payload structure for pipeline execution results.

    Attributes:
        initial: The original input data that started the pipeline.
        tasks: Dictionary mapping task names to their individual results.
    """

    initial: t.Any
    pipeline: PipelineMeta
    tasks: dict[str, TaskResult]


class SkewerException(Exception): ...


class SubstepFailed(SkewerException): ...


def _extract_initial_payload(payload: t.Any) -> tuple[t.Any, dict[str, TaskResult]]:
    """
    Preserve the original root input when a pipeline step invokes another pipeline.

    Nested pipelines receive the parent pipeline payload (`initial`, `pipeline`, `tasks`).
    For those cases, this returns the parent's `initial` value and carries forward
    already-completed parent tasks.
    """
    if payload is None:
        return None, {}

    if not isinstance(payload, dict):
        return payload, {}

    pipeline_meta = payload.get("pipeline")
    tasks = payload.get("tasks", {})

    if (
        "initial" in payload
        and isinstance(pipeline_meta, dict)
        and "name" in pipeline_meta
        and "steps" in pipeline_meta
        and isinstance(tasks, dict)
    ):
        return payload["initial"], dict(tasks)

    return payload, {}


def is_async(fn: t.Callable[..., t.Any]) -> bool:
    """
    Determine whether a given callable is an asynchronous function.

    This function checks if the provided callable is recognized as a coroutine
    function. It is typically used to differentiate between regular synchronous
    functions and asynchronous coroutine functions.

    Args:
        fn: A callable object to be checked. This can be any callable,
            including functions, methods, or classes implementing `__call__`.

    Returns:
        bool: True if the provided callable is a coroutine function, False otherwise.
    """
    return inspect.iscoroutinefunction(fn)


type InputStep = str | AsyncTask | t.Sequence[str | AsyncTask] | t.Sequence[t.Sequence[str | AsyncTask]]


class ImprovedQueuer(PgQueuer):
    """
    Enhanced PgQueuer with additional features for job management and pipeline execution.

    This class extends the base PgQueuer with:
    - Result storage in database tables
    - Job cancellation support
    - Crash protection for unreliable tasks
    - Pipeline execution with sequential and parallel steps
    """

    def entrypoint(
        self,
        name: str,
        *,
        concurrency_limit: int = 0,
        accepts_context: bool | None = None,
        on_failure: OnFailure = "delete",
        executor_factory: t.Callable[
            [executors.EntrypointExecutorParameters],
            executors.AbstractEntrypointExecutor,
        ]
        | None = None,
        # new:
        cancelable: bool = True,
        store_results: bool = True,
        crashable: bool = False,
    ) -> t.Callable[[executors.EntrypointTypeVar], executors.EntrypointTypeVar]:
        """
        Enhanced entrypoint decorator with additional job management features.

        This decorator extends the base PgQueuer entrypoint with three optional
        wrappers that can be applied to job functions: cancelable, store_results,
        and crashable. These wrappers are applied in a specific order to ensure
        proper functionality.

        Args:
            name: The name of the entrypoint for job identification.
            concurrency_limit: Maximum concurrent executions across all workers (0 = unlimited).
                Use 1 for what used to be `serialized_dispatch=True`.
            accepts_context: Whether the function takes a second `pgqueuer.models.Context` argument.
                None (default) detects this from a parameter annotated with `Context`.
            on_failure: What pgqueuer does with a job that raised: "delete" it (default),
                or "hold" it with status 'failed' so it can be inspected and requeued (`pgq failed` / `pgq requeue`).
            executor_factory: Custom executor factory function,
                e.g. `pgqueuer.DatabaseRetryEntrypointExecutor` for retries with backoff.
            cancelable: Whether to enable job cancellation support.
            store_results: Whether to store job results in the database.
            crashable: Whether to prevent task failures from halting pipeline execution.
                When True, exceptions are caught and None is returned instead of propagating.

        Returns:
            A decorator function that can be applied to async job functions.

        Example:
            >>> @pgq.entrypoint("my_task", store_results=True, cancelable=True)
            ... async def my_task(job: Job):
            ...     return {"processed": job.payload}
        """

        def decorator(func: executors.EntrypointTypeVar) -> executors.EntrypointTypeVar:
            if not is_async(func):  # pragma: no cover
                culprit = getattr(func, "__name__", repr(func))
                raise RuntimeError(
                    f"Please use only `async` functions (with `unblock`) for pgskewer entrypoints! (culprit: {culprit})"
                )

            # resolve this on the original function; the wrappers below take `(job, *context)`:
            with_context = executors.wants_context(func, Context) if accepts_context is None else accepts_context

            wrapped: AnyEntrypoint = func
            if cancelable:
                # Apply cancelable wrapper if requested
                wrapped = self.cancelable(wrapped)

            if store_results:
                # Apply results wrapper if requested
                wrapped = self.store_results(wrapped)

            if crashable:
                # Apply exception wrapper if requested
                wrapped = self.crashable(wrapped)

            # Apply the original entrypoint decorator
            return self.qm.entrypoint(
                name=name,
                concurrency_limit=concurrency_limit,
                accepts_context=with_context,
                on_failure=on_failure,
                executor_factory=executor_factory,
            )(t.cast(executors.EntrypointTypeVar, wrapped))

        return decorator

    def store_results(self, async_fn: AnyEntrypoint) -> AnyEntrypoint:
        """
        Decorator that stores job execution results in the pgqueuer_result table.

        This decorator wraps an async function to automatically persist its execution
        results to a database table for later retrieval. It captures both successful
        results and exceptions, storing them with metadata about the job execution.

        Args:
            async_fn: The async function to wrap. Must accept a Job parameter and
                return any serializable result.

        Returns:
            The wrapped function that will store results in the database after execution.

        Note:
            Depends on the table structure as defined in `pgskewer_add_pgq_result_table`

        Example:
            >>> @pgq.entrypoint("name", store_results=True) # try by Default
            ... async def my_task(job: Job):
            ...     return {"processed": True}

            The result will be stored in pgqueuer_result table with job metadata.
        """

        @functools.wraps(async_fn)
        async def wrapper(job: Job, *context: Context) -> t.Any:
            exc = None

            job_row = (
                await self.connection.fetch(
                    """
                    SELECT dedupe_key
                    FROM pgqueuer
                    WHERE id = $1;
                    """,
                    job.id,
                )
            )[0]
            # ^ before running the function, otherwise the row may already be removed

            try:
                result = await async_fn(job, *context)
            except Exception as e:  # noqa: BLE001 - stored as result, then re-raised
                exc = e  # cursed but otherwise the scope is f'ed up
                result = {
                    "exception": [type(exc).__name__, exc],
                }

            # pgqueuer_log for job_id with status = 'successful' doesn't exit yet so store in pgqueuer_result table
            ok = exc is None
            await self.connection.execute(
                """
                INSERT INTO pgqueuer_result (job_id, entrypoint, result, ok, status, unique_key)
                VALUES ($1, $2, $3, $4, $5, $6);
                """,
                job.id,
                job.entrypoint,
                json.dumps(result, default=str),
                ok,
                "successful" if ok else "exception",
                job_row["dedupe_key"],
            )

            if exc is not None:
                raise exc

            return result

        return wrapper

    def cancelable(self, async_fn: AnyEntrypoint) -> AnyEntrypoint:
        """
        Wraps an asynchronous function to provide cancelation capability for a job.

        This decorator ensures that the wrapped asynchronous function respects a cancellation context. If the job gets
        canceled during execution, a `ChildProcessError` exception is raised.

        Note that canceling only works on async, non-blocking functions.
        You can use `unblock` to move cpu-blocking sync tasks to a cancelable context.

        You can set `cancelable` to False in case you do need a subtask to finish even when other tasks fail,
        such as cleanup operations, data consistency checks, or critical logging that must complete regardless
        of pipeline cancellation.

        Example:
            >>> @pgq.entrypoint("name") # cancelable by default
            ... async def unreliable_task(job: Job):
            ...     await unblock(time.sleep, 5) # cancelable
            ...     return "success" # unless a sibling task crashes
            >>> @pgq.entrypoint("name", cancelable=False)
            ... async def unreliable_task(job: Job):
            ...     await unblock(time.sleep, 5) # it's still a good idea not to block this thread
            ...     return "success" # even if a sibling task crashes

        """

        @functools.wraps(async_fn)
        async def wrapper(job: Job, *context: Context) -> t.Any:
            with self.qm.get_context(job.id).cancellation:
                return await async_fn(job, *context)

            raise ChildProcessError("Job cancelled!")

        return wrapper

    def crashable(self, async_fn: AnyEntrypoint) -> AnyEntrypoint:
        """
        Decorator that prevents job functions from crashing the worker process.

        This decorator wraps an async function to catch all exceptions and return
        None instead of propagating them. This is useful for jobs where you want
        to continue processing other jobs even if individual jobs fail.

        Args:
            async_fn: The async function to wrap. Must accept a Job parameter.

        Returns:
            The wrapped function that returns None on any exception instead of
            raising it.

        Warning:
            This decorator silently swallows all exceptions. Use with caution and
            consider combining with store_results() to track failures.

        Example:
            >>> @pgq.entrypoint("name", crashable=True) # False by Default
            ... async def unreliable_task(job: Job):
            ...     if random.random() < 0.5:
            ...         raise ValueError("Random failure")
            ...     return "success"

            # This will return None on failures instead of crashing
        """

        @functools.wraps(async_fn)
        async def wrapper(job: Job, *context: Context) -> t.Any:
            try:
                return await async_fn(job, *context)
            except Exception as e:  # noqa: BLE001 - that's the point of `crashable`
                print(f"Warn: crashable job `{job.entrypoint}` failed", file=sys.stderr)
                traceback.print_exception(e)
                return None

        return wrapper

    async def log(
        self,
        job: Job,
        status: str,
        data: str | t.Any,
        priority: int = 0,
    ):
        await self.connection.execute(
            """
            INSERT INTO pgqueuer_log (job_id, status, priority, entrypoint, traceback)
            VALUES ($1,
                    $2,
                    $3,
                    $4,
                    $5)
            """,
            job.id,
            status,
            priority,
            job.entrypoint,
            data if isinstance(data, str) else json.dumps(data),
        )

    def pipeline(
        self,
        *input_steps: InputStep,
        check: bool = True,
    ) -> AsyncTask:
        """
        Defines a pipeline of tasks to be executed in sequence or parallel.

        The top-level steps are executed **sequentially**, one after the other.
        If a step is a list of tasks, those tasks are executed **in parallel**.
        For example:
            pgq.pipeline([
                "task_1",
                ["task_2a", "task_2b"],
                "task_3"
            ])
        This runs `task_1`, then runs both `task_2a` and `task_2b` concurrently,
        and once both are complete, runs `task_3`.

        If any task in a parallel group fails (raises or returns an error status),
        its sibling tasks are terminated, and the pipeline halts—no subsequent steps are executed.

        You can pass steps using either:
        - A single list of steps (as shown above), or
        - Variadic arguments (e.g. `pgq.pipeline(task_1, ["task_2a", task_2b], "task_3")`)

        Each step can be either:
        - The **name** of an entrypoint (as a `str`)
        - A **reference** to an `AsyncTask` function

        If `check=True` (default), any task provided by **name** (as a string) will be validated
        against the task registry. If a name is missing, a warning will be shown.
        This helps catch typos or missing entrypoints.
        If you're defining the pipeline **before** the entrypoints are registered,
        you can set `check=False` to skip this validation.

        ### Result structure

        The pipeline returns a `PipelinePayload` with the following structure:

        ```python
        class TaskResult(t.TypedDict):
            status: JOB_STATUS
            ok: bool
            result: t.Any

        class PipelinePayload(t.TypedDict):
            initial: t.Any
            tasks: dict[str, TaskResult]  # keyed by entrypoint name
        ```

        Each task's result is stored under its entrypoint name in the `tasks` dictionary.
        """

        # todo:
        #  - configuring timeouts (which pgqueuer doesn't seem to support?)
        #  - configuring retries (which pgqueuer should already support?)
        #  - improved pytests/coverage

        key_to_fn: dict[str, object] = {k: v.parameters.func for k, v in self.qm.entrypoint_registry.items()}
        fn_to_key = {v: k for k, v in key_to_fn.items()}

        # 1. Map functions into entrypoint names
        def map_name(step: object) -> str:
            if isinstance(step, str):
                return step
            elif callable(step):
                if step in fn_to_key:
                    return fn_to_key[step]
                raise ValueError(f"Function {getattr(step, '__name__', step)} is not registered as an entrypoint")
            else:
                raise TypeError(f"Step must be a string, function, or Sequence, not {type(step)}")

        def map_step(step: object) -> str | list[str]:
            if isinstance(step, t.Sequence) and not isinstance(step, str):
                # tuple, list (a parallel group); NOT dict, set
                return [map_name(s) for s in step]
            return map_name(step)

        # 2. Ensure pipeline() can be called with one list as input or multiple inputs
        if len(input_steps) == 1 and isinstance(input_steps[0], list):
            # Single list input
            steps = [map_step(step) for step in input_steps[0]]
        else:
            # Multiple inputs
            steps = [map_step(step) for step in input_steps]

        # 3. Check for missing steps if check is True
        if check:
            for step in steps:
                if isinstance(step, str) and step not in key_to_fn:
                    print(f"warn: step '{step}' is missing, are you declaring a pipeline before the steps it uses?")
                elif isinstance(step, list):
                    for substep in step:
                        if isinstance(substep, str) and substep not in key_to_fn:
                            print(
                                f"warn: step '{substep}' is missing, are you declaring a pipeline before the steps it uses?"
                            )

        async def callback(job: Job) -> PipelinePayload:
            raw_payload = parse_payload(job.payload)

            initial, tasks = _extract_initial_payload(raw_payload)

            results: PipelinePayload = {
                "initial": initial,
                "pipeline": {
                    "name": job.entrypoint,
                    "steps": steps,
                },
                "tasks": tasks,
            }

            driver = self.connection

            for step in steps:
                substeps = [step] if isinstance(step, str) else list(step)

                payload = json.dumps(results).encode()

                queue = self.qm.queries
                job_ids = await queue.enqueue(
                    substeps,
                    payload=[payload] * len(substeps),
                    priority=[0] * len(substeps),
                    dedupe_key=[str(uuid7()) for _ in substeps],
                )

                await self.log(job, "spawned", job_ids)

                async with CompletionWatcher(driver, queries=queue) as w:
                    jobs = [w.wait_for(j) for j in job_ids]
                    named_jobs = [named_future(name, job_id, fut) for name, job_id, fut in zip(substeps, job_ids, jobs)]

                    for coro in asyncio.as_completed(named_jobs):
                        substep, job_id, status = await coro

                        if status == "exception" or isinstance(status, Exception):
                            await queue.mark_job_as_cancelled(job_ids)
                            raise SubstepFailed(substep)

                        print(f"✅ {substep} completed: {status}")

                        if task_result := await self.result(job_id, timeout=1):
                            results["tasks"][substep] = task_result

            return results

        return callback

    def entrypoint_pipeline(
        self,
        name: str,
        *input_steps: InputStep,
        check: bool = True,
    ):
        """
        Register a pipeline as an entrypoint that can be queued like any other job.

        This is a convenience method that combines pipeline() and entrypoint()
        to create a named pipeline that can be enqueued and executed.

        Args:
            name: The entrypoint name for the pipeline.
            *input_steps: The steps to include in the pipeline (same as pipeline()).
            check: Whether to validate step names against the registry.

        Returns:
            A decorator that registers the pipeline as an entrypoint.

        Example:
            >>> pgq.entrypoint_pipeline("data_processing", "extract", ["transform", "validate"], "load")
        """

        return self.entrypoint(name)(self.pipeline(*input_steps, check=check))

    async def result(self, job_id: int, timeout: int | None = None) -> TaskResult | None:
        """
        Retrieve the stored result of a job by its ID.

        This method polls the pgqueuer_result table to find the result of a
        specific job. It will wait until the result is available or the timeout
        is reached.

        Args:
            job_id: The unique identifier of the job to retrieve results for.
            timeout: Maximum time to wait for results in seconds. None means wait indefinitely.

        Returns:
            TaskResult containing the job's status, success flag, and result data.
            Returns None if timeout is reached and no result is found.

        Example:
            >>> result = await pgq.result(123, timeout=30)
            >>> if result and result["ok"]:
            ...     print(f"Job succeeded: {result['result']}")
            ... else:
            ...     print("Job failed or timed out")
        """

        start_time = asyncio.get_event_loop().time()

        while True:
            # Query the database for results
            rows = await self.connection.fetch(
                """
                SELECT ok, result, status
                FROM pgqueuer_result
                WHERE job_id = $1
                ;
                """,
                job_id,
            )

            # If we found results, return them
            if rows:
                row = rows[0]
                result: TaskResult = {
                    "status": t.cast(JOB_STATUS, row["status"]),
                    "ok": bool(row["ok"]),
                    "result": safe_json(t.cast(str | None, row["result"])),
                }
                return result

            # Check if we've exceeded the timeout
            if timeout is not None:  # todo: pytests?
                elapsed = asyncio.get_event_loop().time() - start_time
                if elapsed >= timeout:
                    return None  # Return None if timeout reached

                # Wait a bit before trying again, but don't exceed the remaining timeout
                remaining = timeout - elapsed
                await asyncio.sleep(min(0.1, remaining))
            else:
                # No timeout specified, wait a bit before trying again
                await asyncio.sleep(0.1)

    @classmethod
    async def from_env(cls, key: str = "POSTGRES_URI") -> t.Self:
        """
        Create an ImprovedQueuer instance from environment variables.

        This class method provides a convenient way to initialize the queuer
        using a PostgreSQL connection string from environment variables.

        Args:
            key: The environment variable name containing the PostgreSQL URI.
                Defaults to "POSTGRES_URI".

        Returns:
            A new ImprovedQueuer instance connected to the specified database.

        Raises:
            KeyError: If the environment variable is not set.
            ConnectionError: If the database connection fails.

        Example:
            >>> # Set environment variable: POSTGRES_URI=postgresql://user:pass@host:5432/db
            >>> pgq = await ImprovedQueuer.from_env()
            >>> # Or use a custom environment variable
            >>> pgq = await ImprovedQueuer.from_env("DATABASE_URL")
        """

        # todo: 'verbose' option that logs start/end (ok/err) for all jobs it does; pipeline or regular

        connection = await asyncpg.connect(
            os.getenv(key),
        )
        driver = AsyncpgDriver(connection)
        return cls(driver)

    @classmethod
    @contextlib.asynccontextmanager
    async def connect(cls, key: str = "POSTGRES_URI") -> t.AsyncGenerator[t.Self, None]:  # noqa: UP043 - the one-argument form fails at import on 3.12
        """
        Like `from_env`, but as an async context manager that closes the connection afterward.

        Since pgqueuer 1.0, `pgq run module:factory` requires the factory to return an
        async context manager, so this is the easiest way to write one:

        Example:
            >>> @contextlib.asynccontextmanager
            ... async def main():
            ...     async with ImprovedQueuer.connect() as pgq:
            ...         @pgq.entrypoint("my_task")
            ...         async def my_task(job: Job): ...
            ...
            ...         yield pgq
        """
        connection = await asyncpg.connect(os.getenv(key))
        try:
            yield cls(AsyncpgDriver(connection))
        finally:
            await connection.close()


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
            f"{__name__}._unblock_worker",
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
            payload = serializer.loads(error_path.read_bytes())  # nosec

            # Backward compatibility with older worker payloads.
            if isinstance(payload, BaseException):
                raise payload

            if isinstance(payload, dict):
                exc = payload.get("exc")
                worker_traceback = payload.get("traceback")
                if isinstance(exc, BaseException):
                    raise _attach_worker_traceback(exc, worker_traceback)

            raise RuntimeError(f"unblock() worker returned non-exception error payload: {payload!r}")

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

            # Wait briefly so streamers can flush remaining content.
            await asyncio.wait([stdout_streamer, stderr_streamer], timeout=1.0)

            return result

        finally:
            # Clean up streaming tasks
            stop_event.set()

            # Cancel tasks if they're still running
            for task in [stdout_streamer, stderr_streamer]:
                if not task.done():
                    task.cancel()

            # Wait for tasks to complete
            try:
                await asyncio.gather(stdout_streamer, stderr_streamer, return_exceptions=True)
            except asyncio.CancelledError:
                pass


@t.overload
def parse_payload[T](
    data: bytes | str | None,
    strict: t.Literal[False],
    as_type: type[T],
) -> T | None: ...


@t.overload
def parse_payload[T](
    data: bytes | str | None,
    strict: t.Literal[True],
    as_type: type[T],
) -> T: ...


@t.overload
def parse_payload(data: bytes | str | None, strict: t.Literal[False] = False) -> PipelinePayload | None: ...


@t.overload
def parse_payload(data: bytes | str | None, strict: t.Literal[True]) -> PipelinePayload: ...


def parse_payload[T](
    data: bytes | str | None,
    strict: bool = False,
    as_type: type[T] | None = None,
) -> T | None:
    """
    Parse job payload data into a typed payload structure.

    This function is a convenience wrapper around safe_json() specifically
    for parsing pipeline payload data. By default it returns
    `PipelinePayload | None`, but callers can override this with a
    custom type parameter.

    Args:
        data: The payload data to parse (bytes, string, or None).
        strict: raise exception if data is None
        as_type: Static typing hint for callers that expect a specific payload type.

    Returns:
        The parsed payload, or None if parsing fails.

    Example:
        >>> payload_data = '{"initial": {"id": 1}, "tasks": {}}'
        >>> payload = parse_payload(payload_data)
        >>> print(payload["initial"])  # {"id": 1}
    """

    parsed = safe_dill(data) or safe_json(data)

    if parsed is None and strict:
        raise ValueError("parsed_payload encountered None value with strict=True")

    # `as_type` is intentionally runtime-noop and exists to help static checkers.
    _ = as_type

    return parsed
