"""Payload and result types shared by the queue and its pipelines."""

import typing as t

from pgqueuer.models import JOB_STATUS, Job

type AsyncTask = t.Callable[[Job], t.Awaitable[t.Any]]


# any job function: `(job)` or `(job, context)`; the pgskewer wrappers forward the optional context.
type AnyEntrypoint = t.Callable[..., t.Awaitable[t.Any]]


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


type InputStep = str | AsyncTask | t.Sequence[str | AsyncTask] | t.Sequence[t.Sequence[str | AsyncTask]]
