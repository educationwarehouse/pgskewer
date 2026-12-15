"""Enqueueing (sync and async) and reading results back through `ImprovedQueuer`."""

import datetime

import anyio
import pytest
from pgqueuer.db import AsyncpgDriver
from typedal import TypeDAL

from src.pgskewer import ImprovedQueuer
from src.pgskewer.helpers import queue_job, queue_job_async, utcnow
from tests.db import DB_URI

pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("docker_compose")]

# a job takes about a second to run on the pgq worker; this is the upper bound for one test
RESULT_TIMEOUT = 10


@pytest.fixture()
async def pgq(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("PGSKEWER_TEST_DB", DB_URI)
    pgq = await ImprovedQueuer.from_env("PGSKEWER_TEST_DB")
    yield pgq
    # `from_env` opens its own asyncpg connection; the driver has no public way to close it
    assert isinstance(pgq.connection, AsyncpgDriver)
    await pgq.connection._connection.close()


@pytest.fixture()
def async_db():
    db = TypeDAL(DB_URI, migrate=False, use_pyproject=False, use_env=False)
    yield db
    db.close()


async def test_queue_job_async_json(async_db: TypeDAL, pgq: ImprovedQueuer):
    job = await queue_job_async(async_db, "basic", {"key": "value"})

    result = await pgq.result(job.id, timeout=RESULT_TIMEOUT)

    assert result is not None, "job did not finish in time"
    assert result["ok"] is True
    assert result["result"] is True


async def test_queue_job_async_dill(async_db: TypeDAL, pgq: ImprovedQueuer):
    job = await queue_job_async(async_db, "dill", {"key": datetime.UTC}, dill=True)

    result = await pgq.result(job.id, timeout=RESULT_TIMEOUT)

    assert result is not None, "job did not finish in time"
    assert result["ok"] is True


async def test_queue_job_async_raw_payload(async_db: TypeDAL, pgq: ImprovedQueuer):
    job = await queue_job_async(async_db, "basic", '{"key": "value"}')

    result = await pgq.result(job.id, timeout=RESULT_TIMEOUT)

    assert result is not None, "job did not finish in time"
    assert result["ok"] is True


async def test_queue_job_raw_payload_and_result_without_timeout(db, pgq: ImprovedQueuer):
    # the delay makes sure the job is not done yet on `result()`'s first check, so it has to poll
    job = queue_job(db, "basic", b'{"key": "value"}', execute_after=utcnow() + datetime.timedelta(seconds=1))

    # without a timeout, `result()` polls until the job is done; fail_after keeps a broken job from hanging the run
    with anyio.fail_after(RESULT_TIMEOUT):
        result = await pgq.result(job.id)

    assert result is not None
    assert result["ok"] is True


async def test_result_times_out(pgq: ImprovedQueuer):
    # no job has this id, so there is never a result
    assert await pgq.result(-1, timeout=1) is None
