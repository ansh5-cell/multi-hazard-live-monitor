"""Reads project settings from environment variables.

Settings live in the .env file (never committed). Keeping them out of the code
means the same code runs on your Mac, inside Docker, or on a server just by
changing the environment, and passwords never end up in git.
"""

import os

from dotenv import load_dotenv

# Copy the values from .env into os.environ. Variables that are already set
# (for example by Docker Compose) win over the file.
load_dotenv()


def get_setting(name, default=None):
    """Return an environment variable, or stop with a clear message if it is missing."""
    value = os.environ.get(name, default)
    if value is None or value == "":
        raise RuntimeError(
            f"Missing setting {name}. Did you copy .env.example to .env and fill it in?"
        )
    return value


KAFKA_BOOTSTRAP_SERVERS = get_setting("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")

POSTGRES_HOST = get_setting("POSTGRES_HOST", "localhost")
POSTGRES_PORT = get_setting("POSTGRES_PORT", "5433")
POSTGRES_USER = get_setting("POSTGRES_USER", "hazards")
POSTGRES_PASSWORD = get_setting("POSTGRES_PASSWORD")
POSTGRES_DB = get_setting("POSTGRES_DB", "hazards")


def postgres_connection_string():
    """Build the connection string that psycopg uses to log in to Postgres."""
    return (
        f"host={POSTGRES_HOST} port={POSTGRES_PORT} dbname={POSTGRES_DB} "
        f"user={POSTGRES_USER} password={POSTGRES_PASSWORD}"
    )
