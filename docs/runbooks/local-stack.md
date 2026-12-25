# 로컬 스택 켜기와 점검

Mac(Apple Silicon) + Docker Desktop 에서 전체 스택을 처음부터 켜는 순서다. 이미 켜 둔 스택을 끄고 다시 켜는 일상 절차는 [mac-on-off.md](mac-on-off.md)에 있다.
명령은 프로젝트 루트에서 `conda activate urbanstream`(Python 3.11) 상태로 친다. 결정 근거는 [ADR-0003](../adr/0003-compose-infra.md), [ADR-0004](../adr/0004-collector-topics.md).

## 1. 무엇이 어디서 도나

| Compose 프로필 | 서비스 | 켜는 명령 |
|---|---|---|
| `core` | postgres(PostGIS 17), kafka(KRaft 단일 브로커) | `scripts/stack.sh up` |
| `dev` | kafka-ui (http://127.0.0.1:8090) | `scripts/stack.sh up-dev` |
| `collector` | collector (Open API → Kafka) | `scripts/stack.sh up-collector` |
| `streaming`, `silver` | spark-bronze, spark-silver | `scripts/stack.sh up-silver` |
| `airflow` | airflow-scheduler·apiserver·dag-processor, gold-runner | `scripts/stack.sh up-airflow` |
| `monitor` | monitor (감시·알림) | `scripts/stack.sh up-monitor` |
| `api`, `dashboard` | api (http://127.0.0.1:8010/docs), dashboard (http://127.0.0.1:8501) | `scripts/stack.sh up-dashboard` |

모든 포트는 127.0.0.1 에만 열린다. 프로필을 골라 `docker compose` 를 직접 칠 때는 `core` 를 꼭 같이 켠다(예: `COMPOSE_PROFILES=core,collector`). 다른 프로필의 서비스가 `core` 에 의존하기 때문이다(D-291).

## 2. 처음 한 번

```zsh
conda create -n urbanstream python=3.11 -y && conda activate urbanstream && pip install -r requirements-dev.txt
```

```zsh
cp .env.example .env
```

`.env` 에 `SEOUL_API_KEY`(서울 열린데이터광장), `DATA_GO_KR_KEY`(공공데이터포털)를 채운다. `.env` 는 git 에 올라가지 않는다. 나머지 비밀 값(DB 비밀번호, Kafka 클러스터 ID, Airflow·API 키)은 자동으로 만든다.

```zsh
scripts/stack.sh init-env
```

이미 있는 값은 건드리지 않고 없는 항목만 더한다. 값은 화면에 나오지 않는다. 5433·9092·8090 포트가 다른 프로그램과 겹치면 `.env` 의 `POSTGRES_PORT`, `KAFKA_UI_PORT` 를 바꾼다.

## 3. 켜는 순서

```zsh
scripts/stack.sh up && scripts/stack.sh check
```

`check` 는 컨테이너 상태, PostGIS 버전, Kafka 메시지 왕복, 토픽 설정이 `config/topics.yaml` 과 같은지를 본다.

토픽은 처음 한 번만 만든다(브로커의 자동 생성은 꺼 두었다. 이름 오타가 새 토픽을 만들지 않게).

```zsh
python scripts/create_topics.py --plan && python scripts/create_topics.py
```

`urban.*` 6개와 `platform.audit` 1개, 모두 7개가 생긴다. 파일의 보존 기간 등을 바꾼 뒤에는 `python scripts/create_topics.py --check` 로 차이를 보고 `--apply-config` 로 실행 중인 브로커에 적용한다.

수집기는 한 번 손으로 돌려 본 뒤 컨테이너로 켠다.

```zsh
python -m collector status
```

```zsh
python -m collector once --dry-run
```

`status` 는 소스별 오늘 호출 수와 한도를 보여 준다. 계획 호출이 한도의 80% 를 넘으면 시작을 거부한다. `once --dry-run` 은 소스 5개를 한 번씩 실제로 호출하고 Kafka 에는 보내지 않는다. 원본은 `data/raw/<소스>/<날짜>/` 에 gzip 으로 남는다.

```zsh
scripts/stack.sh up-collector && scripts/stack.sh logs collector
```

호스트에서 `python -m collector run` 이 돌고 있으면 컨테이너는 시작을 거부한다. 둘이 같은 예산 파일을 덮어쓰고 API 를 두 번 부르게 되기 때문이다.

이어서 Spark, Airflow, 감시, API·대시보드를 켠다. `up-airflow`, `up-monitor`, `up-api` 는 마이그레이션(`scripts/migrate.py`)과 DB 역할 설정(`scripts/db_bootstrap.py`)을 먼저 한다.

```zsh
scripts/stack.sh up-silver
```

```zsh
scripts/stack.sh up-airflow
```

```zsh
scripts/stack.sh up-monitor && scripts/stack.sh up-dashboard
```

마지막으로 Docker 밖의 감시를 켠다. Docker Desktop 이 멈췄을 때 알림을 보내는 것은 이것뿐이다.

```zsh
python scripts/host_watch.py --start
```

## 4. Gold 의 기준 데이터 (처음 한 번)

도로 링크 지오메트리(`LINK_VERTEX_2025.xlsx`, 서울 열린데이터광장)를 `data/reference/` 에 두고 시드한다. 파일은 git 에 올리지 않는다.

```zsh
python -m batch.seed_dim_link data/reference/LINK_VERTEX_2025.xlsx
```

`loaded` 가 5,093 안팎이고 `collected_missing` 이 0 이면 된다. 수집 링크(`config/sources.yaml`)가 모두 시드에 있다는 뜻이다.

## 5. 점검

| 무엇을 | 명령 |
|---|---|
| 전체 상태 | `scripts/stack.sh check` |
| 증상별 진단 | `python scripts/recover.py diagnose` ([recovery.md](recovery.md)) |
| 컨테이너 메모리·CPU | `scripts/stack.sh stats` (결과는 `data/stack/` 에 저장) |
| 수집 호출·예산 | `python -m collector status` |
| Bronze 행 수 = Kafka | `scripts/bronze_verify.sh` |
| Bronze 행 수 = Silver 행 수 + 읽을 수 없는 행 | `SILVER_VERIFY_LOOKBACK_DAYS=1 scripts/silver_verify.sh` ([streaming.md](streaming.md)) |
| Gold 적재 이력 | `docker exec urbanstream-postgres psql -U urbanstream -d urbanstream -c "select run_id, dag_id, status, started_at from ops.load_run order by run_id desc limit 5"` |
| 파이프라인 상태 한눈에 | `scripts/recovery_drill.sh status` |

## 6. 끄기와 지우기

| 하고 싶은 것 | 명령 | 데이터 |
|---|---|---|
| 잠깐 끄기, 다시 켜기 | [mac-on-off.md](mac-on-off.md) 의 `docker stop` / `docker compose start` | 유지 |
| 컨테이너를 지우고 끄기 | `scripts/stack.sh down` | 볼륨 유지 |
| 처음 상태로 | `scripts/stack.sh reset` (`yes` 입력) | Kafka·PostgreSQL 볼륨 삭제 |

`reset` 뒤에는 Kafka offset 이 0 부터 다시 시작하므로 Bronze 체크포인트와 맞지 않는다. Bronze 를 다시 켜기 전에 [streaming.md](streaming.md) 5절을 본다.

### 내부 비밀 다시 만들기

DB·Airflow·API 비밀을 새 값으로 바꾼다. 외부 API 키와 웹훅 URL 은 바꾸지 않는다. 컨테이너가 다시 만들어지므로 수집이 잠깐 끊긴다.

```zsh
python scripts/rotate_secrets.py --apply && scripts/stack.sh check
```

`.env` 백업이 `~/urbanstream-private/` 에 남는다. 중간에 멈추면 `python scripts/rotate_secrets.py --restore <백업 파일>`.

### 제출용 ZIP 만들기

커밋한 상태에서 만든다. git 이 추적하는 파일만 담고, `.env` 의 비밀 값이 들어 있는 파일이 있으면 만들지 않는다.

```zsh
python scripts/package_submission.py
```

## 7. 막혔을 때

| 증상 | 원인 | 할 일 |
|---|---|---|
| `POSTGRES_PASSWORD 가 .env 에 없습니다` | `init-env` 를 하지 않음 | `scripts/stack.sh init-env` |
| `port is already allocated` | 포트가 이미 쓰임 | `.env` 의 포트를 바꾸고 다시 `up` |
| kafka 가 unhealthy, 재시작 반복 | 메모리 부족이나 CPU 포화 | `scripts/stack.sh logs kafka`, `scripts/stack.sh stats`. CPU 포화로 검사가 늦은 경우는 D-281 |
| `Cluster ID mismatch` | `KAFKA_CLUSTER_ID` 를 바꿨는데 옛 볼륨이 남음 | 데이터가 필요 없으면 `scripts/stack.sh reset` |
| 호스트에서 Kafka 접속이 안 됨 | 컨테이너 안 주소(`kafka:19092`)와 밖 주소(`localhost:9092`)가 다름 | 호스트 코드는 `localhost:9092` |
| `설정 오류: ... daily_budget` | 계획 호출이 한도의 80% 초과 | `config/sources.yaml` 의 `interval_sec` 를 늘림 |
| audit 에 `circuit_open` 이 반복 | 연속 실패나 인증 오류로 그 대상을 쉬는 중(인증 오류는 15분) | 원인(`status_kind`)을 고친 뒤 기다림 |
| `no such service: kafka` | 프로필에 `core` 가 빠짐 | `COMPOSE_PROFILES=core,<프로필>` |
| 수집 설정을 바꿨는데 그대로 | 수집기는 시작할 때만 설정을 읽음(D-81) | `docker restart urbanstream-collector` |
