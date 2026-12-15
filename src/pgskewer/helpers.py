import dataclasses as dc
import datetime as dt
import json
import typing as t
import uuid
from pickle import UnpicklingError

from dill import dumps as dill_encode
from dill import loads as dill_decode
from edwh_uuid7 import uuid7

if t.TYPE_CHECKING:
    # `queue_job` works with any pydal DAL; `queue_job_async` needs typedal's async API.
    from pydal.base import DALBase as DAL
    from typedal import TypeDAL


def utcnow():
    return dt.datetime.now(dt.UTC)


@dc.dataclass
class EnqueuedJob:
    id: int
    key: uuid.UUID | str

    _db: "DAL | None" = None


def queue_job(
    db: "DAL",
    entrypoint: str,
    payload: str | dict,
    priority: int = 10,
    execute_after: dt.datetime | None = None,
    unique_key: str | uuid.UUID | None = None,
    dill: bool = False,
    commit: bool = True,
) -> EnqueuedJob:
    """
    Queue a job in the pgqueuer table and log it in pgqueuer_log.

    Parameters:
        db: A database connection object with an `executesql` method.
        entrypoint (str): The job entrypoint to execute.
        payload (dict): Payload for the job.
        priority (int, optional): Job priority (default is 10).
        execute_after (datetime, optional): When to execute the job. Defaults to datetime.now().
        unique_key: since job ids only live temporarily, these keys can be used to uniquely identify a run.
        dill: use binary serialization instead of json?
        commit: commit the transaction after queueing (default). Pass False to queue the job as part of
            the caller's transaction: it only becomes visible to workers when the caller commits, and a
            rollback removes it together with the caller's other changes.

    Returns:
        int: The ID of the queued job.
    """
    unique_key = unique_key or uuid7()

    execute_after = execute_after or utcnow()

    if isinstance(payload, (str, bytes)):
        # raw
        encoded_payload = payload
    elif dill:
        encoded_payload = dill_encode(payload)
    else:
        encoded_payload = json.dumps(payload)

    # Insert the job
    result = db.executesql(
        """
        INSERT INTO pgqueuer
            (priority, entrypoint, payload, execute_after, dedupe_key, status)
        VALUES (%(priority)s,
                %(entrypoint)s,
                %(payload)s,
                %(execute_after)s,
                %(unique_key)s,
                'queued')
        RETURNING id;
    """,
        placeholders={
            "priority": priority,
            "entrypoint": entrypoint,
            "payload": encoded_payload,
            "unique_key": str(unique_key),
            "execute_after": execute_after,
        },
    )

    job_id = result[0][0]

    # Log the job
    db.executesql(
        """
        INSERT INTO pgqueuer_log
            (job_id, status, entrypoint, priority)
        VALUES (%(job_id)s,
                'queued',
                %(entrypoint)s,
                %(priority)s);
    """,
        placeholders={
            "job_id": job_id,
            "entrypoint": entrypoint,
            "priority": priority,
        },
    )

    if commit:
        db.commit()

    return EnqueuedJob(job_id, unique_key, db)


async def queue_job_async(
    db: "TypeDAL",
    entrypoint: str,
    payload: str | dict,
    priority: int = 10,
    execute_after: dt.datetime | None = None,
    unique_key: str | uuid.UUID | None = None,
    dill: bool = False,
) -> EnqueuedJob:
    """
    Queue a job in the pgqueuer table and log it in pgqueuer_log.

    Parameters:
        db: A database connection object with an `executesql` method.
        entrypoint (str): The job entrypoint to execute.
        payload (dict): Payload for the job.
        priority (int, optional): Job priority (default is 10).
        execute_after (datetime, optional): When to execute the job. Defaults to datetime.now().
        unique_key: since job ids only live temporarily, these keys can be used to uniquely identify a run.
        dill: use binary serialization instead of json?

    Returns:
        int: The ID of the queued job.
    """
    unique_key = unique_key or uuid7()

    execute_after = execute_after or utcnow()

    if isinstance(payload, (str, bytes)):
        # raw
        encoded_payload = payload
    elif dill:
        encoded_payload = dill_encode(payload)
    else:
        encoded_payload = json.dumps(payload)

    async with db.session():
        # Insert the job
        result = await db.executesql_async(
            """
            INSERT INTO pgqueuer
                (priority, entrypoint, payload, execute_after, dedupe_key, status)
            VALUES (%(priority)s,
                    %(entrypoint)s,
                    %(payload)s,
                    %(execute_after)s,
                    %(unique_key)s,
                    'queued')
            RETURNING id;
        """,
            placeholders={
                "priority": priority,
                "entrypoint": entrypoint,
                "payload": encoded_payload,
                "unique_key": str(unique_key),
                "execute_after": execute_after,
            },
        )

        job_id = result[0][0]

        # Log the job
        await db.executesql_async(
            """
            INSERT INTO pgqueuer_log
                (job_id, status, entrypoint, priority)
            VALUES (%(job_id)s,
                    'queued',
                    %(entrypoint)s,
                    %(priority)s);
        """,
            placeholders={
                "job_id": job_id,
                "entrypoint": entrypoint,
                "priority": priority,
            },
        )

        # leaving the `async with` block commits (or rolls back on exception)

    return EnqueuedJob(job_id, unique_key, db)


def safe_json(data: bytes | str | None) -> t.Any | None:
    """
    Safely parse JSON data with error handling.

    This function attempts to parse JSON data from bytes or string input,
    handling various error conditions gracefully by returning None instead
    of raising exceptions.

    Args:
        data: The data to parse. Can be bytes, string, or None.

    Returns:
        The parsed JSON object, or None if parsing fails or data is empty.

    Example:
        >>> safe_json('{"key": "value"}')
        {'key': 'value'}
        >>> safe_json(b'{"key": "value"}')
        {'key': 'value'}
        >>> safe_json('invalid json')
        None
        >>> safe_json(None)
        None
    """

    if not data:
        return None

    data = data.decode() if isinstance(data, bytes) else data

    try:
        return json.loads(data)
    except (TypeError, ValueError, json.decoder.JSONDecodeError):
        return None


def safe_dill(data: bytes | str | None) -> t.Any | None:
    if not isinstance(data, bytes):
        return None

    try:
        return dill_decode(data)
    except UnpicklingError:
        return None
