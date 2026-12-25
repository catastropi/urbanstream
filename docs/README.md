# 문서 지도

처음 읽는다면 [../README.md](../README.md) → [architecture.md](architecture.md) → 궁금한 결정의 ADR 순서가 좋다.

## 설명

| 문서 | 내용 |
|---|---|
| [architecture.md](architecture.md) | 데이터 흐름, 계층별 책임, 폴더 규칙, 보장 범위, 컨테이너 |
| [incidents.md](incidents.md) | 운영 중 생긴 장애: 무엇이, 왜, 어떻게 고쳤고 무엇이 남았나 |
| [limitations.md](limitations.md) | 알려진 한계와 미룬 일(열린 항목만) |
| [testing.md](testing.md) | 테스트 계층, 계층마다 확인하는 것, 뮤테이션 테스트, 실행 기록 |
| [recovery-drills.md](recovery-drills.md) | 장애 훈련과 실제 장애 기록 표(`scripts/drill.py` 가 한 줄씩 붙인다) |
| [erd/gold.md](erd/gold.md) | Gold 스키마 |
| [api-catalog/](api-catalog/README.md) | 공공 API 5종을 직접 호출해 확인한 필드·코드·형식 |
| [evidence/azure/](evidence/azure/README.md) | Azure 배포 캡처 19장과 설명 |

`incidents.md` 와 `limitations.md` 의 `D-123` 같은 번호는 코드 주석과 ADR 에서 같은 항목을 가리킨다. 번호가 두 문서 어디에도 없으면 테스트(`tests/unit/test_doc_links.py`)가 실패한다.

## 결정 기록 (ADR)

결정마다 이유, 버린 대안, 되돌리는 법을 적는다. 결정이 바뀌면 옛 ADR 을 고치지 않고 새 ADR 이 무엇을 바꾸는지 밝힌다.

| ADR | 주제 |
|---|---|
| [0001](adr/0001-envelope-event-time-dedup.md) | 메시지 봉투, 소스별 event time 과 `dedup_key` |
| [0002](adr/0002-contracts-stdlib-dataclasses.md) | 계약 코드는 표준 라이브러리 dataclass 로 |
| [0003](adr/0003-compose-infra.md) | Docker Compose 인프라: 범위, 이미지, 포트, 메모리 |
| [0004](adr/0004-collector-topics.md) | Kafka 토픽, 메시지 형식, 수집기(재시도, 회로 차단, 예산) |
| [0005](adr/0005-bronze-spark.md) | Bronze: Spark 버전과 이미지, Parquet, 메모리, 쓰기 방식 |
| [0006](adr/0006-silver-pre-decisions.md) | Silver 입력, Delta 보류, 과거 구간, 돌발 처리 |
| [0007](adr/0007-silver-rules.md) | Silver 규칙: 워터마크, 0값과 결측, 장기 돌발, 기상 긴 형태 |
| [0008](adr/0008-gold-postgres.md) | Gold(PostgreSQL) 설계 |
| [0009](adr/0009-airflow-batch.md) | Airflow 와 Spark 배치, 마트 |
| [0010](adr/0010-dq-monitoring.md) | 데이터 품질, 감시, 알림, 이상 탐지 |
| [0011](adr/0011-api.md) | FastAPI 읽기 전용 서빙 |
| [0012](adr/0012-dashboard.md) | 대시보드(Streamlit)와 Tableau CSV |
| [0013](adr/0013-ci-cd.md) | 테스트 계층과 GitHub Actions |
| [0014](adr/0014-azure-evidence-deploy.md) | Azure 에 서빙 계층만 올리고 지우기 |
| [0015](adr/0015-reprocess.md) | Bronze → Silver 재처리와 Gold 범위 교체 |
| [0016](adr/0016-performance-measurement.md) | 성능·규모 측정(실제와 합성 분리, 안전장치) |
| [0017](adr/0017-recovery-automation.md) | 복구 자동화와 장애 훈련 |
| [0018](adr/0018-test-inventory-and-mutation.md) | 테스트 숫자 자동화, 데이터 로직 뮤테이션, 린트, 작업 흔적 검사 |
| [0019](adr/0019-load-memory-and-incident-read.md) | Gold 적재를 나눠 읽기, 돌발 Bronze 를 수정 시각으로 좁히기 |

## 런북

명령은 프로젝트 루트에서 `conda activate urbanstream` 상태로 친다.

| 런북 | 언제 |
|---|---|
| [local-stack.md](runbooks/local-stack.md) | 처음 켤 때, 전체 점검 |
| [mac-on-off.md](runbooks/mac-on-off.md) | Mac 을 끄고 켤 때 |
| [streaming.md](runbooks/streaming.md) | Bronze·Silver 스트리밍 확인, Kafka 를 새로 만들었을 때 |
| [airflow.md](runbooks/airflow.md) | Airflow 와 Gold 적재, 마트 조회 |
| [alerts-and-dq.md](runbooks/alerts-and-dq.md) | 웹훅, 감시, 데이터 품질 결과 |
| [api-and-dashboard.md](runbooks/api-and-dashboard.md) | API 확인, 대시보드, Tableau CSV, 키 교체 |
| [recovery.md](runbooks/recovery.md) | 장애 증상별 명령, 복구 훈련 |
| [reprocess.md](runbooks/reprocess.md) | Bronze 에서 Silver 를 다시 만들고 Gold 범위를 교체할 때 |
| [measure.md](runbooks/measure.md) | 성능·규모 측정 |
| [ci.md](runbooks/ci.md) | CI 가 빨간불일 때, 로컬에서 같은 검사, 릴리스 |
| [azure.md](runbooks/azure.md) | Azure 에 서빙 계층을 올리고 지울 때 |
