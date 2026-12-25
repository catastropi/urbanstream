# UrbanStream

서울시 도로 소통·돌발·버스 위치·버스 도착 Open API 와 기상청 초단기실황 API 를 수집해 Kafka 와 Spark Structured Streaming 으로 Bronze → Silver 를 만들고, Gold(PostgreSQL/PostGIS)에 적재해 FastAPI 와 Streamlit 대시보드로 보여 주는 개인 데이터 엔지니어링 프로젝트다. 첫 프로젝트(Olist 이커머스 배치 파이프라인)가 정적 데이터와 배치에 머물렀던 것을 보완하려고 시작했다.

## 범위

수집 대상은 도로 링크 4개, 버스 노선 1개(753번), 기상 격자 1개다. 서울 교통 전체를 분석하는 시스템이 아니다. 한 줄기 데이터가 수집부터 서빙까지 흐르는 동안 생기는 실패(API 오류, 중복, 지연, 프로세스 중단, Mac 절전)를 어떻게 다뤘는지가 이 프로젝트의 내용이다.

하지 않는 것: 24시간 무중단 운영, 여러 브로커의 Kafka, 실시간(초 단위) 서빙, 외부 공개.

## 아키텍처

![UrbanStream 아키텍처](docs/img/architecture.png)

| 계층 | 하는 일 | 코드 |
|---|---|---|
| 수집 | API 호출, 재시도, 회로 차단, 일일 호출 예산, 응답 원본 보관, 계약 위반 행은 DLQ 토픽으로 | `collector/` |
| 전달 | Kafka(KRaft 단일 브로커) 토픽 7개, 호출마다 결과를 남기는 audit 토픽 | `config/topics.yaml` |
| Bronze | Kafka 메시지를 그대로 Parquet 으로 보존 | `streaming/bronze*.py` |
| Silver | 타입 변환, event time 워터마크, `dedup_key` 중복 제거, 좌표 변환, 이상값 표시 | `streaming/silver*.py` |
| Gold | Spark 배치가 스테이징 Parquet 을 만들고 Python 로더가 PostgreSQL 에 적재. fact 표와 일부 dim, 마트 | `batch/`, `sql/` |
| 오케스트레이션 | Airflow DAG 12개(Gold 적재, 혼잡 기준선, 돌발 영향, 날씨·교통, DQ, 이상 탐지, 재처리 등) | `dags/` |
| 품질·감시 | DQ 규칙 24개, Bronze·Silver 행 수 대조, 이상 탐지, 소스·계층 상태 감시, 웹훅 알림 | `src/urbanstream/{dq,monitor,notify}` |
| 서빙 | FastAPI 엔드포인트 25개, 대시보드 7개 화면, Tableau 용 CSV | `api/`, `dashboard/` |
| 배포·검증 | GitHub Actions(ci, weekly, release), Terraform(Azure) | `.github/`, `infra/terraform/` |

계층별 책임과 보장 범위, 컨테이너 구성은 [docs/architecture.md](docs/architecture.md).

## 설계 결정

결정마다 이유와 버린 대안, 되돌리는 법을 [docs/adr/](docs/adr/)에 적었다.

**원본을 남기고 정제는 다시 할 수 있게 했다.** Bronze 는 Kafka 메시지를 그대로 보존하고 정제 규칙은 Silver 에 둔다. 결측이나 0값은 고쳐 넣지 않고 `dq_flags` 로 표시만 한다. 규칙을 바꾸면 Bronze 에서 Silver 를 다시 만들고 Gold 의 해당 날짜 범위를 한 트랜잭션으로 교체한다. Delta Lake 는 이번 범위에서 보류했다.

**Spark 에는 DB 비밀을 넘기지 않는다.** Spark 는 스테이징 Parquet 까지만 만들고 DB 적재는 별도 로더가 한다. Spark 작업은 Airflow 안에서 돌리지 않고 `gold-runner` 컨테이너가 요청 파일을 하나씩 받아 실행한다. 같은 작업이 두 번 요청돼도 Spark 는 한 번에 하나만 뜬다.

**대시보드는 API 로만 데이터를 읽는다.** Streamlit 은 DB 에 연결하지 않고, API 는 읽기 전용 DB 역할을 쓴다. 이 규칙은 테스트가 import 를 검사해 막는다.

**감시는 감시 대상 밖에 둔다.** Airflow 가 멈추면 Airflow 안의 감시도 멈추므로 monitor 를 별도 컨테이너로 두었다. Docker Desktop 이 멈추면 monitor 도 멈추므로 Docker 밖에서 `host_watch` 가 한 번 더 본다.

**모르는 것은 모른다고 표시한다.** 표본이 부족하면 혼잡 단계를 '원활' 이 아니라 '판정 불가' 로 두고, API 응답에는 값의 시각(`as_of`, `age_sec`, `stale`)을 붙인다.

## 중복, 지연, 재처리

| 구간 | 보장 | 확인 방법 |
|---|---|---|
| API → Kafka | 받은 응답은 한 번 쓴다(멱등 생산자, `acks=all`) | 발행 수 = 레코드 수 |
| Kafka → Bronze | offset 구간 기준 유실 0, 중복 0 | `scripts/bronze_verify.sh` |
| Bronze → Silver | 정상 행의 키 집합이 같다. 워터마크(도로·버스 10분, 기상 3시간)보다 늦은 행은 버린다 | `scripts/silver_verify.sh`, 매일 `silver_reconcile_daily` |
| Silver → Gold | 같은 구간을 다시 적재해도 행이 늘지 않는다(fact PK + `ON CONFLICT DO NOTHING`) | 재적재 테스트 |
| 재처리 | 다시 만든 날짜는 Gold 범위를 한 트랜잭션으로 교체 | `reprocess` DAG |

수집기가 꺼져 있던 동안의 값과 Kafka 보존 기간(7일)을 넘긴 구간은 되살릴 수 없다.

## 화면

Azure 에 올렸던 서빙 계층에서 캡처했다. 11-12 스냅샷이라 실시간 값이 아니다.

<table>
<tr>
<td><img src="docs/evidence/azure/11_dash_overview.png" width="100%"><br>개요</td>
<td><img src="docs/evidence/azure/12_dash_map.png" width="100%"><br>지도</td>
<td><img src="docs/evidence/azure/17_dash_anomaly_health.png" width="100%"><br>이상·파이프라인 상태</td>
</tr>
</table>

## 규모와 측정값

2026-11-25 ~ 12-25 에 MacBook 한 대(Docker Desktop, CPU 4개)에서 수집을 켜 둔 채 잰 값이다. 절전과 종료 때문에 하루가 온전히 채워진 날은 30일 중 9일이라, 저장량은 그 9일의 중앙값이다. 전체 표와 조건은 [docs/performance.md](docs/performance.md), 방법은 [ADR-0016](docs/adr/0016-performance-measurement.md).

| 항목 | 값 |
|---|---|
| 온전한 하루의 저장량 | Bronze 약 140 MiB(파일 약 7,300개), Silver 약 110 MiB(파일 약 9,100개) |
| 스트리밍 마이크로배치 | p90 4~8.5초 (트리거 60초) |
| 매시 Gold 스테이징(`gold_intraday`) | 492회 중 1회 실패, 중앙값 40초, p90 81초 |
| API 응답(로컬, 20회) | 중앙값 13~21 ms (`/v1/traffic/current`, `/v1/incidents/active`, `/v1/pipeline/health`) |
| 합성 5배 하루(693,266행) | Silver 빌드 252초, Gold 스테이징 53초, 적재 30~37초 |

측정에서 걸린 두 곳을 고치고 같은 조건으로 다시 쟀다([ADR-0019](docs/adr/0019-load-memory-and-incident-read.md)).

| 고친 것 | 전 | 후 |
|---|---|---|
| Gold 로더 최대 메모리(합성 5배) | 851 MiB | 152~156 MiB |
| 하루 재처리의 Silver 빌드(버스 위치·버스 도착·돌발, 결과 동일) | 1,527초 | 406초 |

앞의 값은 3회, 재처리 시간은 전후 한 번씩 잰 것이다. 5배를 넘는 규모와 여러 대의 장비에서는 재지 않았다.

## 운영하며 겪은 장애

전체 기록은 [docs/incidents.md](docs/incidents.md).

**Kafka 보존 기간을 넘겨 Bronze 가 멈췄다.** Mac 을 4일 가까이 껐다 켜니 체크포인트가 가리키던 offset 이 Kafka(당시 보존 72시간)에서 지워져 있었다. 유실을 숨기지 않으려고 켜 둔 `failOnDataLoss` 가 그대로 작동한 것이다. 체크포인트만 비우면 새 batch 가 `_spark_metadata` 의 마지막 커밋 기록 때문에 조용히 건너뛰어진다는 것을 확인했다. 지금은 보존을 7일로 늘렸고, 체크포인트의 시작 위치만 Kafka 에 남은 가장 이른 offset 으로 올리는 `scripts/bronze_recover.py` 로 복구한다(실제 Kafka 로 재현하는 테스트 포함). 꺼져 있던 구간은 되살리지 못했다.

**절전과 Airflow 메모리 부족이 겹쳤다.** 11-07 하루 `pmset` 로그에서 절전 진입 115회, 깨어 있던 시간은 합쳐 약 37분이었다. 절전 때문에 scheduler 박동이 100초 넘게 끊기자 실행 중이던 Gold 작업이 고아로 판정돼 같은 작업이 한 컨테이너에서 두 번 돌았고, 작업 하나가 약 1.6 GiB 라 메모리 한도를 넘었다. Gold 의 Spark 를 scheduler 밖 `gold-runner` 로 옮기고, 같은 작업이 겹쳐 돌지 않게 DB 세션 잠금을 걸었다.

**재처리가 Mac 전체를 느리게 했다.** 첫 재처리가 작은 파일을 표마다 여러 번 읽어 30분 한도를 넘겼고, CPU 4개가 꽉 차자 Kafka 헬스체크 JVM 이 제한 시간 안에 뜨지 못해 Kafka 와 그 뒤 컨테이너가 연달아 unhealthy 가 됐다. 읽기를 한 번으로 줄이고 재처리를 낮은 우선순위로 돌렸다. 하루치 재처리는 표별 41~241초가 됐다.

**Docker Desktop 이 멈추자 알림이 0건이었다.** 알림을 보내는 monitor 도 Docker 안에 있어 같이 멈췄다. Docker 밖에서 1분마다 Docker 응답, 컨테이너 상태, monitor 박동, Docker 시계를 보고 웹훅으로 직접 보내는 `host_watch` 를 더했다. Mac 이 잠들거나 꺼진 경우는 여전히 알릴 수 없다. 일부러 고장 내는 훈련과 실제 장애는 [docs/recovery-drills.md](docs/recovery-drills.md) 한 표에 적는다.

## 테스트

<!-- tests:readme:start -->테스트 함수 999개(파일 96개, 파라미터 확장 전): unit 543, contract 50, integration 96, spark 125, e2e 4, recovery 47, api 59, dashboard 75. 뮤테이션 테스트는 데이터 로직 27건, API 30건, 대시보드 33건, CI 설정 65건. 실행 결과와 환경은 [docs/testing.md](docs/testing.md)<!-- tests:readme:end -->

숫자는 `scripts/test_inventory.py` 가 코드에서 세어 쓰고 CI 가 코드와 같은지 확인한다. 데이터 로직(재처리, 중복 제거, 적재, DQ, 증분, 잠금)을 한 곳씩 망가뜨리는 뮤테이션 테스트를 처음 돌렸을 때 2건을 테스트가 잡지 못해 보강했다.

## Azure 배포

서빙 계층(PostgreSQL, FastAPI, Streamlit)만 VM 1대에 올렸고 Kafka·Spark·Airflow·수집기는 올리지 않았다. 데이터는 11-12 에 Mac 에서 뜬 스냅샷이고 접속은 SSH 터널로만 했다.

- Terraform 으로 리소스 8개를 만들어 5일 가동한 뒤 `destroy` 로 모두 지웠다. 같은 코드로 다시 만들어 접속까지 확인하고 다시 지웠다.
- 5일 비용은 ₩17,587.77 이었다.
- 캡처 19장(구독 ID·IP·계정 이름은 가림)과 설명은 [docs/evidence/azure/](docs/evidence/azure/README.md).

## 한계

전체 목록은 [docs/limitations.md](docs/limitations.md).

- 수집 범위가 작다(도로 링크 4개, 버스 노선 1개, 기상 격자 1개). 서울 호출 한도는 가정치(1,000건)이고 포털 통계와 대조하지 않았다.
- API 의 '현재' 값은 실시간이 아니다. Gold 적재가 매시 20분이라 최대 약 80분 늦고, 응답의 `meta` 로 이를 드러낸다.
- 24시간 운영을 한 적이 없다. 평소 실행은 Mac 이라 절전이나 종료 때 수집이 끊긴다. 클라우드는 서빙 계층만 올려 본 것이다.
- Kafka 는 단일 브로커다. fact 표에 파티션이 없다(D-70).
- 분석 지표에는 해석의 한계가 있다. 버스 도착 드리프트는 시간표 대비 지연이 아니라 도착 예측값의 변동이고, 돌발 해제 시각은 목록에서 처음 안 보인 시각이다. 이상 탐지 기준선이 28일 미만이면 `candidate` 로 기록만 한다.

## 실행

환경: Mac(Apple Silicon), Docker Desktop, Conda, Python 3.11(CI 는 3.12).

```zsh
conda create -n urbanstream python=3.11 -y && conda activate urbanstream && pip install -r requirements-dev.txt
```

```zsh
cp .env.example .env
```

`.env` 에 `SEOUL_API_KEY`, `DATA_GO_KR_KEY` 를 채운다(커밋하지 않는다). 나머지 비밀 값은 `init-env` 가 만든다.

```zsh
scripts/stack.sh init-env && scripts/stack.sh up && python scripts/create_topics.py
```

```zsh
scripts/stack.sh up-collector && scripts/stack.sh up-silver && scripts/stack.sh up-airflow && scripts/stack.sh up-dashboard
```

```zsh
scripts/stack.sh check
```

API 는 http://127.0.0.1:8010/docs, 대시보드는 http://127.0.0.1:8501. 순서와 확인 방법은 [docs/runbooks/local-stack.md](docs/runbooks/local-stack.md), Mac 을 끄고 켜는 절차는 [docs/runbooks/mac-on-off.md](docs/runbooks/mac-on-off.md).

테스트는 `python -m pytest`. 네트워크와 Docker 없이 대부분 돈다. PostgreSQL 이 필요한 테스트는 `GOLD_TEST_DSN` 을 주면 돌고, 없으면 건너뛴다.

`requirements*.txt` 는 호환 범위이고 Mac(Python 3.11)에서 확인한 버전은 `requirements-lock.txt` 에 있다. 정확한 고정(`==`)은 api·dashboard 이미지에만 썼다. CI 의 DAG 테스트가 Airflow 공식 constraints 와 같이 설치되는데, constraints 가 이미 일부 버전을 못 박고 있어 `==` 로 고정하면 충돌하기 때문이다.

## 디렉터리

| 폴더 | 내용 |
|---|---|
| `collector/` | API 수집, Kafka 발행 |
| `streaming/`, `batch/` | Spark 스트리밍(Bronze, Silver)과 배치(Gold 스테이징, 재처리, 마트) |
| `dags/` | Airflow DAG |
| `api/`, `dashboard/` | FastAPI, Streamlit |
| `src/urbanstream/` | 공통 라이브러리(계약, DQ, 감시, 알림, 좌표) |
| `sql/` | 마이그레이션 001~015 |
| `config/` | 소스, 토픽, DQ 규칙, 알림, 측정 설정 |
| `scripts/` | 운영, 복구, 측정, CI 도구 |
| `docker/`, `infra/terraform/` | 이미지 정의, Azure IaC |
| `tests/` | unit, contract, integration, spark, e2e, recovery, api, dashboard |
| `docs/` | 아키텍처, ADR, 런북, 장애 기록, 한계, 증거 |

## 문서

| 문서 | 내용 |
|---|---|
| [docs/README.md](docs/README.md) | 문서 지도 |
| [docs/architecture.md](docs/architecture.md) | 데이터 흐름, 계층별 책임, 보장 범위 |
| [docs/adr/](docs/adr/) | 설계 결정 기록 |
| [docs/runbooks/](docs/runbooks/) | 켜기, 확인, 복구 절차 |
| [docs/incidents.md](docs/incidents.md) | 장애 기록 |
| [docs/limitations.md](docs/limitations.md) | 알려진 한계 |
| [docs/testing.md](docs/testing.md) | 테스트 계층과 실행 기록 |
| [docs/api-catalog/](docs/api-catalog/README.md) | 공공 API 5종을 직접 호출해 확인한 기록 |
| [docs/erd/gold.md](docs/erd/gold.md) | Gold 스키마 |

## 라이선스

MIT. [LICENSE](LICENSE).
