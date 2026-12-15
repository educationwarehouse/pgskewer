import time

import pytest

from tests.db import connect_to_db, start_dc, stop_dc


@pytest.fixture(scope="session")
def docker_compose():
    """Start the postgres + pgq worker containers once, for the tests that need them."""
    start_dc()

    # now let's wait until healthy
    for _ in range(10):
        try:
            db = connect_to_db()
            db.executesql("SELECT id FROM pgqueuer_result;")
            break
        except Exception as e:  # noqa: BLE001  # pragma: no cover - only runs when startup is slow
            print(f"db still starting, waiting 1s; {type(e)} {e!s}")
            time.sleep(1)
    else:  # pragma: no cover
        print("db down too long, stopping")
        stop_dc()
        raise RuntimeError("db down too long, stopping")

    yield
    stop_dc()


@pytest.fixture()
def db(docker_compose):
    yield connect_to_db()


# for debug:
# watch -n 1 "docker compose logs --since 2s"
# watch -n 1 "docker compose logs --tail 3"
