"""돌발 Bronze 파일을 수정 시각으로 고르는 규칙 (ADR-0019)."""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta

from streaming import bronze_files as B


def _file(root, part, name, when: datetime):
    d = root / f"event_date={part}"
    d.mkdir(parents=True, exist_ok=True)
    f = d / name
    f.write_bytes(b"x")
    os.utime(f, (when.timestamp(), when.timestamp()))
    return str(f)


def _kst(day, hour=0, minute=0):
    return datetime(2026, 11, day, hour, minute, tzinfo=B.KST)


def test_window_for_days_covers_clock_margin_and_kafka_retention():
    since, until = B.window_for_days([date(2026, 11, 11), date(2026, 11, 10)])
    assert since == (_kst(10) - timedelta(hours=6)).timestamp()
    assert until == (_kst(12) + timedelta(days=8)).timestamp()


def test_files_are_chosen_by_mtime_across_every_partition_including_boundaries(tmp_path):
    since, until = B.window_for_days([date(2026, 11, 10)])
    old_partition = _file(tmp_path, "2026-10-01", "a.parquet", _kst(10, 12))        # 장기 돌발: 옛 발생 날짜 폴더의 새 파일
    future_partition = _file(tmp_path, "2026-12-01", "b.parquet", _kst(10, 12))     # 예고 돌발: 관측보다 뒤의 발생 날짜
    at_since = _file(tmp_path, "2026-11-10", "c.parquet", _kst(9, 18))
    at_until = _file(tmp_path, "2026-11-10", "d.parquet", _kst(19))
    _file(tmp_path, "2026-11-10", "before.parquet", _kst(9, 17, 59))
    _file(tmp_path, "2026-11-10", "after.parquet", _kst(19, 0, 1))
    _file(tmp_path, "2026-11-10", ".hidden.parquet", _kst(10, 12))
    _file(tmp_path, "2026-11-10", "note.txt", _kst(10, 12))
    assert B.files_modified_between(tmp_path, since, until) == sorted([old_partition, future_partition, at_since, at_until])


def test_no_upper_bound_and_missing_root(tmp_path):
    late = _file(tmp_path, "2026-11-10", "late.parquet", _kst(30))
    assert B.files_modified_between(tmp_path, _kst(10).timestamp()) == [late]
    assert B.files_modified_between(tmp_path / "none", 0) == []


def test_full_scan_switch(monkeypatch):
    monkeypatch.delenv(B.FULL_SCAN_ENV, raising=False)
    assert not B.full_scan()
    monkeypatch.setenv(B.FULL_SCAN_ENV, "1")
    assert B.full_scan()
