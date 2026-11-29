"""Shared fixtures. MongoDB-backed tests use throw-away databases named
cfpb_test_*; they are skipped if MongoDB is not reachable. MinIO is replaced by a
filesystem store with the same interface (LocalStore) so tests run offline."""
from __future__ import annotations

import hashlib
import json
import os
import socket
import threading
import uuid
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest
from pymongo import MongoClient

REPO = Path(__file__).resolve().parents[1]
FIXTURES = REPO / "tests" / "fixtures"
MONGO_URI = os.environ.get("TEST_MONGO_URI", os.environ.get("MONGO_URI", "mongodb://localhost:27017"))


class LocalStore:
    """Filesystem implementation of ingestion.common.RawStore (write-once)."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _p(self, key):
        return self.root / key

    def stat(self, key):
        p = self._p(key)
        if not p.exists():
            return None
        meta = p.with_name(p.name + ".sha256")
        sha = meta.read_text() if meta.exists() else None
        return SimpleNamespace(size=p.stat().st_size, metadata={"x-amz-meta-sha256": sha})

    def exists(self, key):
        return self._p(key).exists()

    def put_bytes(self, key, data, content_type="application/json", overwrite=False):
        digest = hashlib.sha256(data).hexdigest()
        st = self.stat(key)
        if st is not None and not overwrite:
            if st.metadata["x-amz-meta-sha256"] == digest:
                return "skipped_identical"
            raise FileExistsError(key)
        p = self._p(key)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        p.with_name(p.name + ".sha256").write_text(digest)
        return "written"

    def put_json(self, key, obj, overwrite=False):
        return self.put_bytes(key, json.dumps(obj, default=str).encode(), overwrite=overwrite)

    def get_json(self, key):
        return json.loads(self._p(key).read_bytes())

    def list(self, prefix, recursive=True):
        return sorted(str(p.relative_to(self.root)) for p in self.root.rglob("*")
                      if p.is_file() and not p.name.endswith(".sha256") and str(p.relative_to(self.root)).startswith(prefix))

    def download(self, key, dest):
        return self._p(key)


def mongo_available() -> bool:
    try:
        MongoClient(MONGO_URI, serverSelectionTimeoutMS=1500).admin.command("ping")
        return True
    except Exception:
        return False


@pytest.fixture
def test_db():
    if not mongo_available():
        pytest.skip("MongoDB not reachable")
    name = f"cfpb_test_{uuid.uuid4().hex[:8]}"
    client = MongoClient(MONGO_URI, tz_aware=True)
    yield client[name]
    client.drop_database(name)


@pytest.fixture
def env(monkeypatch, tmp_path, test_db):
    """Point Settings at the throw-away DB and a temp lake."""
    monkeypatch.setenv("MONGO_URI", MONGO_URI)
    monkeypatch.setenv("MONGO_DB", test_db.name)
    monkeypatch.setenv("LAKE_LOCAL_DIR", str(tmp_path / "lake"))
    monkeypatch.setenv("API_PAGE_SIZE", "50")
    monkeypatch.setenv("API_MAX_RETRIES", "2")
    monkeypatch.setenv("API_OVERLAP_DAYS", "5")
    monkeypatch.setenv("API_MAX_WINDOW_DAYS", "10")
    return SimpleNamespace(db=test_db, lake=tmp_path / "lake",
                           store=LocalStore(tmp_path / "lake" / "raw_mirror"))


@pytest.fixture(scope="session")
def spark():
    from processing.spark_curate import spark_session
    s = spark_session("cfpb-tests", "2g")
    yield s


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@pytest.fixture
def mock_api():
    """Starts the dev mock API on a free port; yields a factory(csv, fail_first)."""
    from ingestion.dev_mock_api import load_records, make_handler
    servers = []

    def start(csv_path, fail_first=0):
        port = free_port()
        httpd = ThreadingHTTPServer(("127.0.0.1", port), make_handler(load_records(str(csv_path)), fail_first))
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        servers.append(httpd)
        return f"http://127.0.0.1:{port}/"

    yield start
    for s in servers:
        s.shutdown()
