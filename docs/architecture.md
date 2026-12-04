# 아키텍처

데이터가 어디서 와서 어디에 쌓이고, 각 단계가 무엇을 보장하고 무엇을 보장하지 않는지 적는다. 결정마다의 이유는 [adr/](adr/), 운영 중 생긴 장애는 [incidents.md](incidents.md), 알려진 한계는 [limitations.md](limitations.md).

![아키텍처](img/architecture.png)

## 1. 데이터 흐름

```
공공 API 5종 ─▶ collector ─▶ Kafka (토픽 7개) ─▶ spark-bronze ─▶ data/bronze (Parquet, 원문 보존)
   (HTTP)        │                                                     │
                 └─▶ data/raw (응답 원본 gzip)                          ▼
                                                    spark-silver ─▶ data/silver (정제 표 5개)
                                                                       │
                     reprocess DAG (Bronze → data/silver_rebuild) ─────┤
                                                                       ▼
                                 gold-runner (Spark 배치) ─▶ data/gold_stage (스테이징 Parquet)
                                                                       │
                                            Python 로더 (gold_writer) ─▼
                                                    PostgreSQL/PostGIS: dim · fact · mart · ops
                                                                       │
                                     api (api_reader, 읽기 전용) ◀──────┘
                                       │
                                  dashboard (API 만 부른다)
```

Airflow 는 Gold 적재, 마트 계산, DQ, 이상 탐지, 재처리를 예약하고 결과를 기록한다. Spark 작업은 Airflow 안에서 돌지 않고 `gold-runner` 가 요청 파일을 받아 하나씩 실행한다. `monitor` 와 Docker 밖의 `host_watch` 가 상태를 보고 웹훅으로 알린다.

## 2. 계층별 책임

| 계층 | 하는 일 | 하지 않는 일 | 코드 |
|---|---|---|---|
| 수집 | API 호출, 재시도, 회로 차단, 소스별 일일 호출 예산, 응답 원본 보관, 계약 위반 행은 DLQ 토픽, 호출마다 audit 기록 | 값 고치기, 중복 제거 | `collector/` |
| 전달 | 토픽 7개(데이터 5, DLQ, audit), 보존 7일, 생산자는 멱등 + `acks=all` | 복제(단일 브로커) | `config/topics.yaml` |
| Bronze | Kafka 메시지를 그대로 Parquet 으로. Kafka offset 과 원문을 같이 남긴다 | 중복 제거, 해석 실패 행 버리기(표시만) | `streaming/bronze*.py` |
| Silver | 타입 변환, event time 워터마크, `dedup_key` 중복 제거, 좌표 변환(TM → WGS84), 이상값 표시(`dq_flags`) | 결측·0값 채우기 | `streaming/silver*.py` |
| Gold | Spark 가 스테이징 Parquet 을 만들고 Python 로더가 PostgreSQL 에 적재. Star schema(dim·fact)와 마트 | 스트리밍 적재(시간 단위 배치) | `batch/`, `sql/` |
| 품질·감시 | DQ 규칙, Bronze·Silver 행 수 대조, 이상 탐지, 소스·계층 상태, 알림 | 자동 수리 | `src/urbanstream/{dq,monitor,notify}`, `dags/` |
| 서빙 | 읽기 전용 API, 대시보드 7개 화면, Tableau CSV | 쓰기, 실시간 값 | `api/`, `dashboard/` |

## 3. 폴더 규칙

스트리밍 sink 폴더(`data/bronze`, `data/silver`)는 그 폴더를 쓰는 스트리밍 잡 하나만 쓴다. 나머지 모든 컨테이너(Silver 는 Bronze 를, Airflow·gold-runner·monitor 는 둘 다)는 읽기 전용으로 마운트한다.

Spark 의 파일 sink 는 `_spark_metadata` 로그에 적힌 파일만 보여 준다. 로그에 없는 파일은 보이지 않고, 로그에 있는 파일을 지우면 배치 읽기는 오류가 나고 스트리밍은 조용히 빠뜨린다. 그래서 다른 작업이 이 폴더를 고치거나 정리하면 데이터가 사라진 것처럼 보인다(D-21, D-258).

- 재처리는 스트리밍 폴더를 고치지 않고 `data/silver_rebuild/<표>/<버전>/` 에 쓰고, 날짜별 포인터(`_active/<표>.json`)로 어느 쪽을 읽을지 정한다([ADR-0015](adr/0015-reprocess.md)).
- Bronze·Silver 파일을 지우는 보존 정책은 없다. 디스크는 사람이 본다.

## 4. 무엇을 보장하나

| 구간 | 보장 | 근거 | 보장하지 않는 것 |
|---|---|---|---|
| API → Kafka | 한 번 받은 응답은 Kafka 에 한 번 쓴다 | 멱등 생산자, `acks=all` | 수집기가 꺼진 동안의 값(다시 부를 수 없는 실시간 API) |
| Kafka → Bronze | 유실 0, 중복 0 (offset 구간 기준) | 체크포인트, `failOnDataLoss=true`, `scripts/bronze_verify.sh` | Kafka 보존 기간(7일)을 넘겨 꺼져 있던 구간 |
| Bronze → Silver | 정상 행의 키 집합이 같다(유실 0, 초과 0) | 워터마크 + `dedup_key`, `scripts/silver_verify.sh`, 매일 `silver_reconcile_daily` | 워터마크(10분, 기상 3시간)보다 늦게 온 행은 버린다 |
| Silver → Gold | 같은 구간을 다시 적재해도 행이 늘지 않는다 | fact PK + `ON CONFLICT DO NOTHING`, 증분 진행 기록 | 이미 들어간 행의 값 정정(아래 재처리로만) |
| 재처리 | Silver 규칙을 바꿔 다시 만든 날짜는 Gold 에서 그 범위를 한 트랜잭션으로 교체 | `reprocess` DAG, 범위 교체 | Bronze 에 없는 구간 |
| Gold → API | API 는 읽기 전용 역할로만 읽는다. 응답에 값의 시각(`as_of`, `age_sec`, `stale`)을 붙인다 | `api_reader` 권한, 응답 봉투 | 실시간 값(Gold 적재가 매시 20분이라 최대 약 80분 늦다) |

시각 규칙: event time 은 소스가 준 시각이고, 저장은 UTC `timestamptz`, 화면과 파티션 날짜는 KST 다. 소스별 `event_time`·`dedup_key` 정의는 [ADR-0001](adr/0001-envelope-event-time-dedup.md).

## 5. 비밀과 권한

- 외부 API 키는 `.env` 에만 있고 수집기 컨테이너만 받는다. Spark 에는 DB 비밀을 넘기지 않는다(스테이징 Parquet 까지만 만든다).
- DB 역할: `gold_writer`(적재), `api_reader`·`api_service`(API, 읽기 전용), `bi_reader`(조회). 마이그레이션과 역할 설정은 `scripts/migrate.py`, `scripts/db_bootstrap.py`.
- 모든 포트는 127.0.0.1 에만 연다. 외부 공개는 하지 않는다(Azure 배포도 SSH 터널).

## 6. 컨테이너

`docker-compose.yml` 하나에 프로필로 나눈다. 다른 프로필의 서비스가 `core` 에 의존하므로 `core` 를 늘 같이 켠다.

| 서비스 | 프로필 | 메모리 한도(기본) | 쓰는 폴더 |
|---|---|---|---|
| postgres | core | 768m | 볼륨 |
| kafka | core | 1g | 볼륨 |
| kafka-ui | dev | 768m | |
| collector | collector | 256m | `data/raw`, `data/collector` |
| spark-bronze | streaming | 1536m | `data/bronze`, `data/checkpoints` |
| spark-silver | silver | 1536m | `data/silver`, `data/checkpoints` |
| gold-runner | airflow | 1536m | `data/gold_stage`, `data/silver_rebuild` |
| airflow-scheduler | airflow | 3g | 없음(읽기 전용) |
| airflow-apiserver | airflow | 1g | 없음 |
| airflow-dag-processor | airflow | 768m | 없음 |
| monitor | monitor | 256m | 없음 |
| api | api | 256m | 없음 |
| dashboard | dashboard | 512m | 없음 |
| measure | measure | 1g | `data/measure` |
| spark-gold | gold | 1536m | `data/gold_stage` (Airflow 없이 손으로 돌릴 때) |

한도는 `.env` 의 `*_MEM_LIMIT` 로 바꾼다. Docker 밖에서는 `host_watch`(Mac 의 Python, 1분마다)가 Docker 자체의 멈춤을 본다.

켜고 끄는 법은 [runbooks/local-stack.md](runbooks/local-stack.md).
