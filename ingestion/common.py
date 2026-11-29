"""Shared helpers for ingestion: object storage (MinIO), run IDs, run logging,
checksums and the high-water mark."""
from __future__ import annotations

import hashlib
import io
import json
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from minio import Minio
from minio.error import S3Error
from pymongo import MongoClient

from config.settings import Settings, get_settings

log = logging.getLogger("ingestion")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def new_run_id(prefix: str) -> str:
    return f"{prefix}-{utcnow().strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"


def sha256_file(path: Path, chunk: int = 8 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            block = fh.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class RawStore:
    """Thin wrapper around MinIO. Raw objects are write-once: put_* refuses to
    overwrite an existing key unless the content is byte-identical."""

    def __init__(self, settings: Settings | None = None):
        self.s = settings or get_settings()
        self.client = Minio(self.s.minio_endpoint, access_key=self.s.minio_access_key,
                            secret_key=self.s.minio_secret_key, secure=self.s.minio_secure)
        self.bucket = self.s.minio_bucket
        if not self.client.bucket_exists(self.bucket):
            self.client.make_bucket(self.bucket)

    # -- existence / metadata --
    def stat(self, key: str):
        try:
            return self.client.stat_object(self.bucket, key)
        except S3Error as exc:
            if exc.code in ("NoSuchKey", "NoSuchObject"):
                return None
            raise

    def exists(self, key: str) -> bool:
        return self.stat(key) is not None

    # -- writes (write-once) --
    def put_file(self, key: str, path: Path, sha256: str, content_type: str = "application/octet-stream") -> str:
        existing = self.stat(key)
        if existing is not None:
            if (existing.metadata or {}).get("x-amz-meta-sha256") == sha256:
                log.info("raw object already present with identical checksum, skipping: %s", key)
                return "skipped_identical"
            raise FileExistsError(f"refusing to overwrite raw object with different content: {key}")
        self.client.fput_object(self.bucket, key, str(path), content_type=content_type,
                                metadata={"sha256": sha256})
        return "written"

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/json",
                  overwrite: bool = False) -> str:
        digest = sha256_bytes(data)
        existing = self.stat(key)
        if existing is not None and not overwrite:
            if (existing.metadata or {}).get("x-amz-meta-sha256") == digest:
                return "skipped_identical"
            raise FileExistsError(f"refusing to overwrite raw object with different content: {key}")
        self.client.put_object(self.bucket, key, io.BytesIO(data), len(data),
                               content_type=content_type, metadata={"sha256": digest})
        return "written"

    def put_json(self, key: str, obj: Any, overwrite: bool = False) -> str:
        data = json.dumps(obj, indent=2, default=str).encode("utf-8")
        return self.put_bytes(key, data, "application/json", overwrite=overwrite)

    # -- reads --
    def get_bytes(self, key: str) -> bytes:
        resp = self.client.get_object(self.bucket, key)
        try:
            return resp.read()
        finally:
            resp.close()
            resp.release_conn()

    def get_json(self, key: str) -> Any:
        return json.loads(self.get_bytes(key))

    def download(self, key: str, dest: Path) -> Path:
        dest.parent.mkdir(parents=True, exist_ok=True)
        self.client.fget_object(self.bucket, key, str(dest))
        return dest

    def list(self, prefix: str, recursive: bool = True) -> list[str]:
        return sorted(o.object_name for o in self.client.list_objects(self.bucket, prefix=prefix,
                                                                       recursive=recursive))

    def upload_dir(self, local_dir: Path, prefix: str) -> int:
        n = 0
        for p in sorted(local_dir.rglob("*")):
            if p.is_file() and not p.name.startswith(".") and not p.name.endswith(".crc"):
                key = f"{prefix.rstrip('/')}/{p.relative_to(local_dir).as_posix()}"
                self.client.fput_object(self.bucket, key, str(p))
                n += 1
        return n

    def remove_prefix(self, prefix: str) -> int:
        keys = self.list(prefix)
        for k in keys:
            self.client.remove_object(self.bucket, k)
        return len(keys)


def mongo_db(settings: Settings | None = None, timeout_ms: int = 5000):
    s = settings or get_settings()
    client = MongoClient(s.mongo_uri, serverSelectionTimeoutMS=timeout_ms, tz_aware=True)
    return client[s.mongo_db]


class RunLog:
    """Run metadata written to MongoDB (ingestion_runs) and mirrored to MinIO."""

    def __init__(self, db, store: RawStore | None, run_id: str, run_type: str, **fields):
        self.db, self.store = db, store
        self.doc = {"_id": run_id, "run_id": run_id, "run_type": run_type, "status": "running",
                    "started_at": utcnow(), "ended_at": None, **fields}
        self.db.ingestion_runs.insert_one(self.doc)

    def update(self, **fields):
        self.doc.update(fields)
        self.db.ingestion_runs.update_one({"_id": self.doc["_id"]}, {"$set": fields})

    def finish(self, status: str, **fields):
        self.update(status=status, ended_at=utcnow(), **fields)
        if self.store is not None:
            date = self.doc["started_at"].strftime("%Y-%m-%d")
            key = f"logs/run_type={self.doc['run_type']}/ingest_date={date}/{self.doc['_id']}.json"
            try:
                self.store.put_json(key, self.doc, overwrite=True)
            except Exception as exc:  # log mirroring must not hide the real outcome
                log.warning("could not mirror run log to MinIO: %s", exc)


HWM_ID = "cfpb_api_high_water_mark"


def get_high_water_mark(db) -> dict | None:
    return db.pipeline_state.find_one({"_id": HWM_ID})


def set_high_water_mark(db, value_date: str, run_id: str, field: str = "date_received"):
    db.pipeline_state.update_one(
        {"_id": HWM_ID},
        {"$set": {"value": value_date, "field": field, "updated_by_run": run_id, "updated_at": utcnow()},
         "$push": {"history": {"value": value_date, "run_id": run_id, "at": utcnow()}}},
        upsert=True)
