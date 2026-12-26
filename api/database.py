"""How the API talks to Postgres: a small pool of read-only connections."""

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from common.config import postgres_connection_string

# Two safety settings that Postgres itself enforces on every connection:
# - read only: even a bug in our code cannot change or delete data
# - statement_timeout: a query that takes over 5 seconds is cancelled, so one
#   slow request cannot tie up the database the live pipeline also needs
POSTGRES_OPTIONS = "-c default_transaction_read_only=on -c statement_timeout=5000"


def make_pool():
    """Return a pool of connections that requests borrow and give back.

    Logging in to Postgres for every request is slow. The pool logs in a few
    times and reuses those connections.
    """
    return ConnectionPool(
        postgres_connection_string(),
        min_size=1,
        max_size=5,
        # A request waits at most this long for a free connection
        timeout=5,
        kwargs={
            "options": POSTGRES_OPTIONS,
            "row_factory": dict_row,  # rows as {"column": value}, ready to become JSON
            "connect_timeout": 3,
        },
        # Test each connection before lending it out, so that a connection broken
        # by a Postgres restart is quietly replaced instead of failing a request
        check=ConnectionPool.check_connection,
        open=False,  # the API opens it at startup and closes it at shutdown
    )
