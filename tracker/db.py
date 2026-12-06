from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from . import config

# A pool keeps connections open and reuses them. Rows come back as dictionaries.
pool = ConnectionPool(
    config.DATABASE_URL,
    min_size=1,
    max_size=10,
    kwargs={"row_factory": dict_row},
    open=False,
)


def open_pool() -> None:
    pool.open(wait=True, timeout=10)