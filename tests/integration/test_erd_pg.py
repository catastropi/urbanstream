"""docs/erd/gold.md 의 표·열·PK 가 마이그레이션을 적용한 DB 와 같은지."""
from __future__ import annotations

import re
from pathlib import Path

import pytest

from pg_support import pg  # noqa: F401

pytestmark = pytest.mark.pg
ERD = Path(__file__).resolve().parents[2] / "docs/erd/gold.md"


def erd_columns() -> dict[str, dict[str, bool]]:
    """{표: {열: PK 여부}}."""
    text = ERD.read_text(encoding="utf-8")
    out: dict[str, dict[str, bool]] = {}
    for name, body in re.findall(r"^    (\w+) \{\n(.*?)^    \}", text, re.M | re.S):
        out[name] = {parts[1]: parts[2:] == ["PK"] for parts in (line.split() for line in body.splitlines())}
    return out


def db_columns(conn) -> dict[str, dict[str, bool]]:
    pks = {(r[0], r[1]) for r in conn.execute(
        "SELECT c.relname, a.attname FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid "
        "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) WHERE i.indisprimary")}
    out: dict[str, dict[str, bool]] = {}
    for t, col in conn.execute(
            "SELECT table_name, column_name FROM information_schema.columns "
            "WHERE table_schema IN ('dim','fact') OR (table_schema='ops' AND table_name='call_audit')"):
        out.setdefault(t, {})[col] = (t, col) in pks
    return out


def test_erd_matches_the_migrated_schema(pg):
    assert erd_columns() == db_columns(pg)
