# dags

Airflow DAG. 로직은 여기 두지 않고 `batch/` 의 함수를 얇게 부르기만 한다. pyspark 같은 무거운 의존성은 태스크 함수 안에서 import 한다.

| DAG | 언제(KST) | 하는 일 |
|---|---|---|
| `gold_intraday` | 매시 20분 | 새 Silver 파일만 Gold 로 적재(증분) |
| `gold_daily` | 01:00 | 남은 파일 적재, 마트 갱신, 오래된 스테이징 정리 |
| `bus_delay` | 02:00 | 버스 도착 예측 드리프트, 구간 통과 시간 |
| `baseline_build` | 일요일 02:30 | 혼잡 기준선 |
| `incident_impact_finalize` | 03:00 | 돌발 영향 확정 |
| `weather_traffic_analysis` | 03:30 | 날씨별 속도 비율 |
| `warehouse_maintenance` | 일요일 04:00 | ANALYZE, 표 크기 기록, 오래된 운영 기록 삭제 |
| `silver_reconcile_daily` | 04:30 | Bronze·Silver 행 수 대조(pool `gold_io`) |
| `dq_report_daily` | 05:00 | DQ 규칙 검사 |
| `anomaly_scan` | 매시 35분 | 속도 이상 탐지 |
| `backfill` | 수동 | 날짜 범위를 Silver → Gold 로 다시 적재 |
| `reprocess` | 수동 | Bronze → Silver 재처리와 Gold 범위 교체([reprocess.md](../docs/runbooks/reprocess.md)) |

운영 절차는 [docs/runbooks/airflow.md](../docs/runbooks/airflow.md), 결정 근거는 [ADR-0009](../docs/adr/0009-airflow-batch.md).

처음 계획에 있었지만 만들지 않은 것: 기준 데이터 동기화(D-101, 링크는 손으로 시드), 실패 메시지 재생, 플랫폼 감시 DAG(`monitor` 컨테이너로 대신, ADR-0010). Silver 대조는 매시가 아니라 매일 돈다(Spark 비용).
