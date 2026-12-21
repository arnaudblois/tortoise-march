"""Keep model imports fresh and isolate tests that need a real PostgreSQL server."""

import os
import sys

import asyncpg
import pytest
from tortoise import Tortoise

# Never use an application's DATABASE_URL here. Integration tests reset public.
DATABASE_URL = os.environ.get(
    "TORTOISEMARCH_TEST_DATABASE_URL",
    "postgres://postgres:test@localhost:5445/testdb",
)


@pytest.fixture(autouse=True)
async def reset_tortoise(request):
    """Allow unit tests to run offline and give each integration test a clean DB."""
    if request.node.get_closest_marker("postgres"):
        conn = await asyncpg.connect(DATABASE_URL)
        try:
            await conn.execute(
                "DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;",
            )
        finally:
            await conn.close()

    # Tests generate several different packages with the same import name.
    for key in list(sys.modules):
        if key == "models" or key.startswith("models."):
            del sys.modules[key]

    yield

    await Tortoise.close_connections()
