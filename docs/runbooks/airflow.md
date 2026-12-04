# Airflow 와 Gold 적재

Airflow 3.3(LocalExecutor)가 Gold 적재, 마트 계산, DQ, 이상 탐지, 재처리를 예약 실행한다. Gold 의 Spark 작업은 Airflow 안에서 돌지 않고 `gold-runner` 컨테이너가 요청 파일을 받아 하나씩 실행한다.
결정 근거는 [ADR-0008](../adr/0008-gold-postgres.md)(Gold), [ADR-0009](../adr/0009-airflow-batch.md)(Airflow·실행기), [ADR-0010](../adr/0010-dq-monitoring.md)(DQ·이상 탐지).

## 1. 켜기

```zsh
scripts/stack.sh up-airflow
```

마이그레이션과 DB 역할 설정을 먼저 하고, Airflow 이미지를 만든 뒤 scheduler·apiserver·dag-processor 와 gold-runner 를 켠다. 첫 빌드는 몇 분 걸린다.
화면은 http://127.0.0.1:8080 이고 계정은 `.env` 의 `AIRFLOW_ADMIN_USER`·`AIRFLOW_ADMIN_PASSWORD` 다(`init-env` 가 만든다).

DAG 는 처음 만들어질 때 일시 중지 상태다(실수로 켜지지 않게). 목록에 보인 뒤에 켠다. 보이기 전에 켜면 "No paused DAGs were found" 가 나온다.

```zsh
docker exec urbanstream-airflow-scheduler airflow dags list
```

```zsh
for d in gold_intraday gold_daily bus_delay baseline_build incident_impact_finalize weather_traffic_analysis warehouse_maintenance dq_report_daily silver_reconcile_daily anomaly_scan; do docker exec urbanstream-airflow-scheduler airflow dags unpause $d; done
```

켜는 순간 가장 최근에 놓친 실행이 한 번 생긴다. 앞 단계가 아직 없어 실패할 수 있지만 다음 정상 실행에서 수렴한다.

## 2. DAG

시각은 모두 KST 다.

| DAG | 언제 | 하는 일 |
|---|---|---|
| `gold_intraday` | 매시 20분 | 지난 실행 뒤 새로 생긴 Silver 파일만 Gold 로 적재(증분, D-278) |
| `gold_daily` | 01:00 | 남은 파일을 마저 적재하고 마트 갱신, 오래된 스테이징 정리 |
| `bus_delay` | 02:00 | 버스 도착 예측 드리프트, 구간 통과 시간 |
| `baseline_build` | 일요일 02:30 | 링크 × 요일유형 × 시각의 혼잡 임계값 |
| `incident_impact_finalize` | 03:00 | 해제된 지 24시간 지난 돌발의 영향 확정 |
| `weather_traffic_analysis` | 03:30 | 기준선 대비 속도 비율을 날씨별로 |
| `warehouse_maintenance` | 일요일 04:00 | ANALYZE, 표 크기 기록, 오래된 운영 기록 삭제 |
| `silver_reconcile_daily` | 04:30 | Bronze 와 Silver 행 수 대조(최근 1일) |
| `dq_report_daily` | 05:00 | 전날 데이터 품질 규칙 검사 |
| `anomaly_scan` | 매시 35분 | 최근 3시간 속도를 기준선과 비교 |
| `backfill` | 수동 | 날짜 범위(최대 31일)를 하루씩 Silver → Gold 로 다시 적재 |
| `reprocess` | 수동 | Bronze → Silver 재처리와 Gold 범위 교체([reprocess.md](reprocess.md)) |

마트 DAG 는 시작할 때 Gold 적재와 DQ 결과를 확인한다. DQ 의 차단 규칙이 실패면 재시도 없이 바로 실패한다(D-295). 적재가 아직 안 끝났으면 기다렸다 다시 본다.

## 3. 손으로 실행하고 확인하기

```zsh
docker exec urbanstream-airflow-scheduler airflow dags trigger gold_intraday
```

```zsh
docker exec urbanstream-airflow-scheduler airflow dags list-runs gold_intraday
```

적재 이력과 행 수:

```zsh
docker exec urbanstream-postgres psql -U urbanstream -d urbanstream -c "select run_id, dag_id, status, started_at from ops.load_run order by run_id desc limit 5"
```

```zsh
docker exec urbanstream-postgres psql -U urbanstream -d urbanstream -c "select count(*) from fact.traffic_speed"
```

같은 구간을 다시 적재해도 사실 표의 행 수는 늘지 않는다(PK + `ON CONFLICT DO NOTHING`).

실행기 로그에 표별 시간이 `[경과초] 표: 행, 초` 로 남는다.

```zsh
docker logs --tail 60 urbanstream-gold-runner
```

지난 날짜를 다시 적재하려면:

```zsh
docker exec urbanstream-airflow-scheduler airflow dags trigger backfill --conf '{"date_from":"2026-11-03","date_to":"2026-11-04"}'
```

Airflow 없이 하루치를 손으로 돌릴 수도 있다(Spark 는 일회성 컨테이너, 적재는 호스트 Python).

```zsh
scripts/gold_run.sh 2026-11-04 --refresh-mart
```

## 4. 마트 결과 보기

```zsh
docker exec urbanstream-postgres psql -U urbanstream -d urbanstream -c "select link_id, speed_kmh, level, threshold_provisional from mart.v_traffic_level"
```

```zsh
docker exec urbanstream-postgres psql -U urbanstream -d urbanstream -c "select * from mart.v_weather_effect order by 1"
```

```zsh
docker exec urbanstream-postgres psql -U urbanstream -d urbanstream -c "select schema_name||'.'||table_name t, n_live_est, n_dead_est, pg_size_pretty(total_bytes) size from ops.table_stats where snapshot_date=(select max(snapshot_date) from ops.table_stats) order by total_bytes desc limit 8"
```

읽는 법:
- 혼잡 임계값은 같은 요일유형·시각에 20건이 모여야 칸이 채워진다. 기준선이 28일 미만이면 `provisional` 이다(D-125).
- 날씨 비율은 비가 거의 없으면 `none` 만 보인다. `sufficient` 가 거짓인 행은 읽지 않는다.
- 돌발 영향은 해제 뒤 24시간이 지나야 생긴다. 수집 링크가 4개라 링크와 연결된 돌발이 적은 것이 정상이다(D-112).
- 드리프트는 시간표 대비 지연이 아니라 도착 예측값의 변동이다.

## 5. 막혔을 때

| 증상 | 원인 | 할 일 |
|---|---|---|
| `AIRFLOW_FERNET_KEY 가 .env 에 없습니다` | `init-env` 를 하지 않음 | `scripts/stack.sh init-env` |
| `gold_writer 역할이 없습니다` | 마이그레이션 전 | `python scripts/migrate.py` |
| `Permission denied` (logs, gold_stage) | 마운트 폴더 소유자(uid 50000) | `chmod -R a+rwX data/airflow data/gold_stage data/silver_rebuild` 뒤 다시 `up-airflow` |
| 실행이 `queued` 에서 멈춤 | 다른 실행이 슬롯을 쓰는 중 | 정상. 앞 실행을 기다린다 |
| "gold-runner 가 응답하지 않습니다" | 실행기 박동이 3분 넘게 멈춤 | `docker logs urbanstream-gold-runner`, `python scripts/recover.py diagnose` |
| "작업 잠금 … 대기 중" 뒤 실패 | 같은 작업의 다른 시도가 잠금을 잡고 있음 | 메시지의 `application_name` 으로 누가 잡았는지 보고 diagnose 안내를 따른다([recovery.md](recovery.md) 5절) |
| 깨어난 뒤 scheduler·dag-processor 의 CPU·메모리가 치솟음 | 밀린 실행이 한꺼번에(D-280) | `docker compose --profile core --profile airflow stop airflow-scheduler` 뒤 상태를 보고 다시 켠다 |
| 태스크가 137 로 끝남 | 컨테이너 메모리 한도 | 다시 만들기 전에 `docker inspect` 로 `OOMKilled`, `RestartCount` 를 먼저 남긴다(D-214) |

## 6. 끄기

```zsh
docker stop urbanstream-airflow-dag-processor urbanstream-airflow-apiserver urbanstream-airflow-scheduler urbanstream-gold-runner
```

Mac 전체를 끄고 켜는 순서는 [mac-on-off.md](mac-on-off.md).
