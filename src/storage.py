"""
storage.py — the two stores the pipeline writes to, each with a local fallback so the
whole pipeline runs on a laptop with no credentials:

  bronze_db()  -> MongoDB database (Atlas) or a JSONL-backed stand-in with the same
                  insert_one / insert_many / find / find_one / count_documents / update_one API.
  gold_engine()-> SQLAlchemy engine on Neon PostgreSQL or on local SQLite.
  qualify()    -> maps "gold.daily_rides" to "gold_daily_rides" on SQLite (no schemas there).
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, date
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text

from . import config


# --------------------------------------------------------------------------- Mongo / fallback
class _JsonlCollection:
    """A very small subset of pymongo's Collection API on top of a JSONL file."""

    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def _read(self) -> list[dict]:
        if not self.path.exists():
            return []
        return [json.loads(l) for l in self.path.read_text(encoding="utf-8").splitlines() if l.strip()]

    def _write(self, docs: list[dict]) -> None:
        self.path.write_text("".join(json.dumps(d, default=str) + "\n" for d in docs), encoding="utf-8")

    @staticmethod
    def _match(doc: dict, flt: dict | None) -> bool:
        for k, v in (flt or {}).items():
            if isinstance(v, dict):
                for op, val in v.items():
                    x = doc.get(k)
                    if op == "$gte" and not (x is not None and x >= val): return False
                    if op == "$lte" and not (x is not None and x <= val): return False
                    if op == "$in" and x not in val: return False
                    if op == "$ne" and x == val: return False
            elif doc.get(k) != v:
                return False
        return True

    def insert_one(self, doc: dict):
        doc = dict(doc); doc.setdefault("_id", uuid.uuid4().hex)
        docs = self._read(); docs.append(doc); self._write(docs)
        return type("R", (), {"inserted_id": doc["_id"]})()

    def insert_many(self, docs: list[dict]):
        cur = self._read()
        for d in docs:
            d = dict(d); d.setdefault("_id", uuid.uuid4().hex); cur.append(d)
        self._write(cur)

    def find(self, flt: dict | None = None, projection=None):
        return [d for d in self._read() if self._match(d, flt)]

    def find_one(self, flt: dict | None = None, sort=None):
        rows = self.find(flt)
        if sort:
            k, direction = sort[0]
            rows.sort(key=lambda d: d.get(k) or "", reverse=direction < 0)
        return rows[0] if rows else None

    def count_documents(self, flt: dict | None = None) -> int:
        return len(self.find(flt))

    def update_one(self, flt: dict, update: dict, upsert: bool = False):
        docs = self._read()
        for d in docs:
            if self._match(d, flt):
                d.update(update.get("$set", {})); self._write(docs); return
        if upsert:
            new = dict(flt); new.update(update.get("$set", {})); self.insert_one(new)

    def delete_many(self, flt: dict):
        docs = [d for d in self._read() if not self._match(d, flt)]
        self._write(docs)

    def create_index(self, *a, **k):
        return None


class _JsonlDatabase:
    def __init__(self, root: Path):
        self.root = root

    def __getitem__(self, name: str) -> _JsonlCollection:
        return _JsonlCollection(self.root / f"{name}.jsonl")

    def list_collection_names(self):
        return [p.stem for p in self.root.glob("*.jsonl")]


_bronze = None


def bronze_db():
    """MongoDB database if MONGODB_URI is set and reachable; otherwise the JSONL stand-in."""
    global _bronze
    if _bronze is not None:
        return _bronze
    if config.MONGODB_URI:
        try:
            from pymongo import MongoClient
            client = MongoClient(config.MONGODB_URI, serverSelectionTimeoutMS=5000)
            client.admin.command("ping")
            _bronze = client[config.MONGO_DB]
            print("bronze store: MongoDB Atlas")
            return _bronze
        except Exception as exc:  # noqa: BLE001
            print(f"MongoDB unavailable ({type(exc).__name__}); using local JSONL store")
    _bronze = _JsonlDatabase(config.BRONZE / "_mongo_fallback")
    print("bronze store: local JSONL (data/bronze/_mongo_fallback)")
    return _bronze


# --------------------------------------------------------------------------- Postgres / SQLite
_engine = None
IS_SQLITE = False


def gold_engine():
    global _engine, IS_SQLITE
    if _engine is not None:
        return _engine
    if config.DATABASE_URL:
        try:
            eng = create_engine(config.DATABASE_URL, pool_pre_ping=True)
            with eng.connect() as c:
                c.execute(text("SELECT 1"))
            _engine = eng; IS_SQLITE = False
            print("gold store: Neon PostgreSQL")
            return _engine
        except Exception as exc:  # noqa: BLE001
            print(f"Postgres unavailable ({type(exc).__name__}); using local SQLite")
    _engine = create_engine(f"sqlite:///{config.GOLD_SQLITE}")
    IS_SQLITE = True
    print(f"gold store: SQLite ({config.GOLD_SQLITE.name})")
    return _engine


def qualify(table: str) -> str:
    """'gold.daily_rides' -> 'gold.daily_rides' on Postgres, 'gold_daily_rides' on SQLite."""
    gold_engine()
    return table.replace(".", "_") if IS_SQLITE else table


def json_safe(obj: Any) -> Any:
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, dict):
        return {k: json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [json_safe(v) for v in obj]
    return obj
