import os
import sys
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Keep the general tests offline and fast: no embedding-model downloads, no shared
# vector store on disk. The RAG tests build their own in-memory knowledge base.
os.environ.setdefault("A2A_RAG", "0")


@pytest.fixture
def database_url(monkeypatch):
    """A private, empty schema in the test database, also set as A2A_DATABASE_URL."""
    base = os.environ.get("A2A_TEST_DATABASE_URL")
    if not base:
        pytest.skip("set A2A_TEST_DATABASE_URL to run the Postgres tests")
    psycopg = pytest.importorskip("psycopg")
    schema = f"test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(base, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA {schema}")
    url = f"{base}{'&' if '?' in base else '?'}options=-csearch_path%3D{schema}"
    monkeypatch.setenv("A2A_DATABASE_URL", url)
    yield url
    with psycopg.connect(base, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA {schema} CASCADE")
