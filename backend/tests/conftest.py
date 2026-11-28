"""An owned PostgreSQL database for tests that downgrade old migrations."""

import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from app.db import Database

BACKEND_DIR = Path(__file__).resolve().parents[1]


@pytest.fixture
def isolated_migration_database():
    raw_url = os.getenv("TEST_DATABASE_URL")
    if not raw_url:
        pytest.fail("TEST_DATABASE_URL must point to a separate PostgreSQL test database")
    base = make_url(raw_url)
    if base.get_backend_name() != "postgresql" or not (base.database or "").startswith("diploma_test"):
        pytest.fail("Migration tests require a diploma_test PostgreSQL database")

    name = f"diploma_test_migration_{uuid4().hex[:12]}"
    admin = create_engine(base.set(database="postgres"), isolation_level="AUTOCOMMIT")
    created = False
    database = None
    try:
        with admin.connect() as connection:
            connection.execute(text(f'CREATE DATABASE "{name}"'))
        created = True
        url = base.set(drivername="postgresql+psycopg", database=name).render_as_string(
            hide_password=False
        )
        environment = {**os.environ, "DATABASE_URL": url}
        environment.pop("DATABASE_URL_FILE", None)
        subprocess.run(
            [sys.executable, "-B", "-m", "alembic", "upgrade", "head"],
            cwd=BACKEND_DIR, env=environment, check=True, capture_output=True, text=True,
        )
        database = Database(url)
        yield url, database
    finally:
        try:
            if database is not None:
                database.dispose()
        finally:
            try:
                if created:
                    with admin.connect() as connection:
                        connection.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
            finally:
                admin.dispose()
