"""돌발 Bronze 파일을 수정 시각으로 골라 낸다 (docs/adr/0019-load-memory-and-incident-read.md). pyspark 를 가져오지 않는다.

돌발 Bronze 는 '발생 날짜'로 폴더가 나뉘어서 장기 돌발 때문에 옛 폴더에도 새 파일이 계속 붙는다. 그래서 폴더로는 좁힐 수 없다.
대신 파일은 수집(fetched_at) 뒤에 써진다는 점을 쓴다: 어떤 시각 이후에 수집한 행은 그보다 먼저 써진 파일에 있을 수 없다.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

KST = timezone(timedelta(hours=9))
CLOCK_MARGIN = timedelta(hours=6)     # 수집기 시계와 파일 시각의 어긋남 여유 (Docker VM 시계는 잠자기 뒤 늦을 수 있다)
MAX_WRITE_LAG = timedelta(days=8)     # Kafka 보관 7일 + 1일. 이보다 늦게 Bronze 에 써지는 행은 없다
FULL_SCAN_ENV = "BRONZE_FULL_SCAN"    # 1 이면 좁히지 않는다 (Bronze 를 복사해 되살려 수정 시각이 바뀐 뒤)


def full_scan() -> bool:
    return os.environ.get(FULL_SCAN_ENV, "") == "1"


def window_for_days(days: list[date]) -> tuple[float, float]:
    """KST 관측 날짜들의 행이 들어 있을 수 있는 파일 수정 시각 범위 (epoch 초)."""
    first = datetime.combine(min(days), datetime.min.time(), KST)
    end = datetime.combine(max(days) + timedelta(days=1), datetime.min.time(), KST)
    return (first - CLOCK_MARGIN).timestamp(), (end + MAX_WRITE_LAG).timestamp()


def files_modified_between(table_root: str | Path, since: float, until: Optional[float] = None) -> list[str]:
    """table_root/event_date=*/ 의 Parquet 중 수정 시각이 [since, until] 인 것 (until=None 이면 상한 없음)."""
    out: list[str] = []
    root = Path(table_root)
    if not root.is_dir():
        return out
    for part in root.glob("event_date=*"):
        if not part.is_dir():
            continue
        with os.scandir(part) as it:
            for e in it:
                if not e.name.endswith(".parquet") or e.name.startswith((".", "_")) or not e.is_file():
                    continue
                m = e.stat().st_mtime
                if m >= since and (until is None or m <= until):
                    out.append(e.path)
    return sorted(out)
