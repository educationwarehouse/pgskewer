import os
import typing as t

if t.TYPE_CHECKING:
    # pydal-stubs keep `DAL` as `Any` on purpose; `DALBase` is the typed (type-checking only) surface
    from pydal.base import DALBase as DAL
else:
    from pydal import DAL

# the postgres service from tests/docker-compose.yml
DB_URI = "postgres://test_user:test_password@localhost:55535/test_db"


def start_dc():
    os.system("cd tests; docker compose up -d")


def stop_dc():
    os.system("cd tests; docker compose down --timeout 0")


def connect_to_db() -> DAL:
    return DAL(DB_URI)
