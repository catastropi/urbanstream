# Bronze·Silver 스트리밍 운영

Kafka 토픽 7개를 Bronze(Parquet)로 보존하고, Bronze 를 Silver(정제 표 5개)로 바꾸는 Spark Structured Streaming 두 개를 다룬다.
결정 근거는 [ADR-0005](../adr/0005-bronze-spark.md)(Bronze), [ADR-0006](../adr/0006-silver-pre-decisions.md)·[ADR-0007](../adr/0007-silver-rules.md)(Silver).
장애가 났을 때 칠 명령은 [recovery.md](recovery.md)에 모았다.

## 1. 켜기

```zsh
scripts/stack.sh up-silver
```

`spark-bronze` 와 `spark-silver` 는 같은 이미지(`urbanstream/spark-bronze`)를 쓴다. 이 이미지는 코드를 안에 복사하므로, `streaming/` 이나 `batch/` 코드를 바꾸면 이미지를 다시 만들어야 반영된다(D-56). 돌고 있는 컨테이너는 이 빌드로 재시작되지 않는다.

```zsh
docker compose --profile core --profile streaming build spark-bronze
```

Spark UI: Bronze http://127.0.0.1:4040, Silver http://127.0.0.1:4041 (Structured Streaming 탭).

## 2. 무엇이 어디에 쌓이나

| 표 | 파티션 | 중복 제거 | 덧붙이는 열 |
|---|---|---|---|
| Bronze 7개 (`data/bronze/<토픽>/`) | `event_date` | 하지 않음(원문 보존) | Kafka offset, `_parse_ok`, 원문 |
| `silver_traffic_speed` | `event_date` | 워터마크 10분, `dedup_key` | `dq_flags`(속도 0, 속도 없음, 통행 시간 0) |
| `silver_incident_observation` | `observed_date`(수집일, KST) | 워터마크 10분(`fetched_at`), `(dedup_key, ingest_id)`. 호출 사이 반복은 남긴다 | WGS84 `lon`·`lat`, `planned_duration_days`, `is_long_term` |
| `silver_bus_position` | `event_date` | 워터마크 10분, `dedup_key` | |
| `silver_bus_arrival` | `event_date` | 워터마크 10분, `dedup_key` | `arrive_zero`·`arrive_null` |
| `silver_weather` (긴 형태) | `event_date` | 워터마크 3시간, `dedup_key` | `value_unparsed` |

결측이나 0값은 고쳐 넣지 않고 `dq_flags` 로 표시만 한다. 체크포인트는 `data/checkpoints/` 에 있다. Bronze 와 Silver 폴더는 각자의 스트리밍 잡만 쓰고, 나머지 모든 작업은 읽기 전용으로 마운트한다([architecture.md](../architecture.md) 의 폴더 규칙).

## 3. 확인

로그:

```zsh
docker logs --tail 40 urbanstream-spark-bronze 2>&1 | grep -v -E "INFO|WARN"
```

```zsh
docker logs --tail 20 urbanstream-spark-silver 2>&1 | grep -v -E "INFO|WARN"
```

Bronze 행 수가 Kafka 의 같은 offset 구간과 같은지(중복·유실 0). 별도 JVM 이 약 1 GiB 를 잠시 더 쓴다.

```zsh
scripts/bronze_verify.sh
```

표마다 `OK`, `중복 0`, `유실 0` 이고 마지막 줄이 `전체: 통과` 면 된다. `뒤처짐 N건` 은 아직 쓰이지 않은 최근 구간이라 정상이다. 계속 늘면 쓰기가 못 따라가는 것이다.

Silver 가 Bronze 에서 행을 잃거나 만들지 않았는지. 표마다 'Bronze 전체 = 읽을 수 없는 행 + 정상 행' 이고, 정상 행의 서로 다른 키가 Silver 의 키와 같아야 한다(유실 0, 초과 0). 구간을 주지 않으면 전체 이력을 읽어 한 시간 넘게 걸린다(D-258).

```zsh
SILVER_VERIFY_LOOKBACK_DAYS=1 scripts/silver_verify.sh 2>&1 | grep -v -E "INFO|WARN|^\s+at |Suppressed"
```

같은 대조를 Airflow 의 `silver_reconcile_daily`(04:30)가 매일 최근 1일 구간으로 돌려 `ops.dq_result` 에 남긴다.

## 4. Bronze 프로파일 (워터마크 등을 다시 정할 때)

```zsh
scripts/silver_profile.sh 2>&1 | grep -v -E "INFO|WARN|^\s+at |Suppressed"
```

| 항목 | 읽는 법 |
|---|---|
| `lateness_sec` | 먼저 호출된 행보다 event_time 이 얼마나 늦었나. `p99`, `max` 가 워터마크의 근거다 |
| `pipeline_delay` | `ingested_at - fetched_at`. 꼬리는 재시작 구간이라 워터마크 근거로 쓰지 않는다 |
| `duplicates` | 한 호출 안 중복(0 이어야 정상)과 여러 호출에 걸친 반복 |
| `time_anomalies` | 미래 event_time, 시계 어긋남 |

## 5. Kafka 를 지우거나 새로 만들었을 때

`stack.sh reset` 이나 볼륨 삭제 뒤에는 Kafka offset 이 0 부터 다시 시작한다. 그대로 켜면 체크포인트 offset 이 새 Kafka 보다 커서 실패하거나, 옛 Bronze 와 offset 이 겹쳐 중복으로 판정된다. 옛 데이터를 옆으로 옮기고 새로 시작한다.

```zsh
docker compose --profile core --profile streaming --profile silver stop spark-silver spark-bronze
```

```zsh
mkdir -p data/_old && t=$(date +%Y%m%dT%H%M%S) && mv data/bronze data/_old/bronze_$t && mv data/silver data/_old/silver_$t && mv data/checkpoints data/_old/checkpoints_$t
```

```zsh
scripts/stack.sh up-silver
```

Mac 을 오래 꺼 두어 체크포인트가 Kafka 보존 범위를 벗어난 경우(`OffsetOutOfRange`)는 이것과 다르다. 데이터를 옮기지 말고 [recovery.md](recovery.md) 3절의 `recover.py bronze` 를 쓴다(D-255).

## 6. 설정

`.env` 의 `BRONZE_*`, `SILVER_*`, `SPARK_*` 항목으로 바꾼다. 비우면 기본값이다(`.env.example`). 예를 들어 Bronze 쓰기 주기를 늘려 파일 수를 줄이려면 `.env` 에 `BRONZE_TRIGGER_SEC=300` 을 넣고 `scripts/stack.sh up-silver` 로 다시 만든다.

## 7. 테스트

Spark 테스트는 운영과 같은 이미지(Java 17) 안에서 돈다.

```zsh
scripts/spark_test.sh
```

pytest 인자는 그대로 넘어간다(예: `scripts/spark_test.sh -k restart`). PostgreSQL 이 필요한 테스트는 컨테이너에 DB 가 없어 건너뛴다. 계층별 설명은 [testing.md](../testing.md).
