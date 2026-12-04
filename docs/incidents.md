# 운영 중 장애 기록

이 프로젝트는 2026-11-03부터 MacBook 한 대(Docker Desktop, CPU 4개, 메모리 약 11 GiB)에서 돌고 있다.
이 문서는 그동안 실제로 생긴 장애와, 일부러 고장을 내는 훈련에서 드러난 결함을 모은 것이다.
항목마다 증상, 원인, 복구, 재발 방지, 남은 한계를 적었다. 시각은 모두 KST다.

`D-` 로 시작하는 번호는 코드 주석과 이 문서를 잇는 식별자다. 주석에 `D-255` 가 있으면 이 문서에서 그 번호를 찾으면 된다.
아직 해결하지 않은 한계는 [limitations.md](limitations.md)에, 훈련과 장애의 짧은 기록 표는 [recovery-drills.md](recovery-drills.md)에 있다.

## 한눈에 보기

| 날짜 | 번호 | 무엇이 | 지금 |
|---|---|---|---|
| 11-04 ~ 11-07 | D-09, D-104, D-222 | Mac 절전으로 수집과 처리가 하루 대부분 멈춤 | 절전 감지·공백 기록·끄고 켜는 절차. 24시간 운영은 하지 못함 |
| 11-05 ~ 11-06 | D-114, D-115, D-138, D-140, D-141, D-142, D-145, D-176 | 첫 실행과 훈련에서 나온 권한 누락, 오경보, 재시작 정책 결함 | 모두 고치고 회귀 테스트를 더함 |
| 11-07 ~ 11-10 | D-211, D-212, D-213, D-214, D-219 | Airflow scheduler·dag-processor 메모리 초과 종료 | Gold Spark 를 전용 실행기로 분리, 작업 잠금 |
| 11-16 | D-255, D-256 | Kafka 보존 기간을 넘겨 Bronze 가 멈춤 | 보존 7일, 체크포인트 복구 도구 |
| 11-17 | D-257 | 깨어난 뒤 scheduler 메모리가 한도 직전 | D-211 과 같은 해법 |
| 11-19 | D-258 | Silver 대조 작업이 30분 한도를 넘김, 복구한 표의 가짜 실패 | 비교 구간 제한, 한 번 읽고 재사용 |
| 11-22 | D-274, D-278, D-279 | Gold 스테이징이 매일 느려져 30분을 넘김 | 읽기 범위 제한, 새 파일만 읽는 증분 적재 |
| 11-23 | D-280, D-281 | 깨어난 뒤 Airflow 폭주, Kafka healthcheck 연쇄 실패 | 동시 실행 상한, 검사 JVM 설정 |
| 11-23 | D-282 | 첫 재처리가 30분 한도에 걸리고 다른 컨테이너까지 느려짐 | 읽기 횟수 줄임, 낮은 우선순위 |
| 11-24 | D-295, D-296, D-299 | 버스 표 DQ 차단으로 마트 3개 실패, Silver 대조 시간 초과 | 차단은 즉시 실패, 대조를 실행기로. 원인 가설은 미확인 |
| 11-24 ~ 11-25 | D-126, D-297 | Docker Desktop 이 멈췄는데 알림 0건 | Docker 밖에서 도는 host_watch |
| 11-25 | D-289, D-290, D-291 | 수집기 좀비 프로세스, launchd 미실행, Compose 프로필 오류 | init, 자체 반복 표본 수집기, 프로필 검사 테스트 |
| 11-26 | D-298 | 테스트 파일 이름이 겹쳐 pytest 전체가 수집 오류 | 파일 이름 변경 |
| 12-04 | D-312 | CI hygiene job 이 pytest 없이 import 하다 실패 | import 위치 변경, job 별 설치 집합으로 검증 |

## D-222. Mac 절전으로 수집과 처리가 멈춤 (11-04 ~ 11-07)

관련 번호: D-09, D-104, D-219

**증상.** 11-04 에 수집 공백이 두 번 생겼다(16:26~18:00, 20:12~00:20). 11-07 에는 Airflow 의 `gold_intraday` 가 이틀 가까이 연속 실패했고, 매일 아침 요약에 "5개 소스 모두 unknown" 이 나왔다.

**원인.** `pmset -g log` 로 확인했다. 11-07 하루 동안 절전 진입이 115번 있었고, 깨어 있던 시간은 합쳐서 약 37분이었다(97% 를 잠든 상태로 보냄). 배터리 상태에서 약 15분 잠들고 몇 초에서 45초 깨는 주기가 하루 종일 반복됐다. Docker VM 과 그 안의 수집기, Kafka, Spark, Airflow 가 그 사이 함께 멈췄다. 로그 시각이 근거다. dag-processor 의 `Heartbeat recovered after 1391 s` 는 절전 구간(1,371초)과 20초 차이였고, 작업 로그의 SIGTERM 은 Mac 이 다시 잠드는 순간과 같은 초였다.

**복구.** 데이터가 Kafka 와 raw 어디에도 없어 되살릴 수 없었다. 수집 API 는 지금 값만 주기 때문이다.

**재발 방지.**
- 수집기가 깨어날 때 잠들어 있던 시간을 `host_resume` 이벤트로 남긴다. 벽시계와 단조시계 경과의 차이로 잰다.
- 수집 공백을 `ops.data_gap` 에 `recoverable=false` 로 기록하고, DQ 커버리지 규칙은 공백으로 설명되면 실패 대신 경고로 낮춘다.
- 잠자기 구간에 실패한 DAG 알림은 경고로 낮추고 묶어서 보낸다.
- [runbooks/mac-on-off.md](runbooks/mac-on-off.md)에 전원 연결, `caffeinate -i`, 덮개를 닫아야 할 때의 `pmset` 절차를 적었다.

**남은 한계.** 24시간 운영은 한 번도 하지 못했다. 덮개를 닫고 하루 이상 돌린 실측도 없다(D-260). 그래서 11-03 ~ 11-18 의 규모 수치는 하루 평균이 아니라 최댓값과 가동 일수로 적는다(D-261).

## D-211. Airflow 메모리 초과 종료: 고아 판정과 중복 실행 (11-07 ~ 11-10)

관련 번호: D-212, D-213, D-214, D-219, D-257

**증상.** 11-10 에 `stack.sh ps` 로 Airflow 컨테이너 두 개가 `exited 137` 인 것을 발견했다. `docker inspect` 로 둘 다 `OOMKilled=true` 를 확인했다. dag-processor 는 11-07 15:19, scheduler 는 11-09 11:41 에 죽었다. 그 사이 Gold 와 마트 갱신이 멈췄지만, 컨테이너 종료를 알리는 메시지는 없었다.

**원인.** 11-09 scheduler 로그로 이어지는 순서를 확인했다.
1. Mac 이 덮개를 닫은 채 1분 절전, 45초 기상을 반복했다(D-222).
2. scheduler heartbeat 가 102~362초 늦게 돌아왔다.
3. scheduler 가 실행 중이던 `gold_intraday` 를 고아 작업으로 판정하고 두 번째 시도를 시작했다.
4. 첫 시도 프로세스는 SIGTERM 과 SIGKILL 에도 끝나지 않았다.
5. 같은 컨테이너에 Gold 실행이 두 개 떠 있게 됐다. 한 번에 약 1.6 GiB 라 한도 3 GiB 를 넘었다.

`max_active_runs=1`, 실행 시간 한도, 슬롯 1개짜리 풀은 이미 있었지만 같은 실행의 재시도가 겹치는 것은 막지 못했다. dag-processor 쪽은 DAG 파일 파싱이 30~50초씩 걸려 파싱 제한을 넘긴 DAG 두 개가 스케줄에서 빠지기도 했다(D-213). 원인은 CPU 경합과 Mac 폴더 공유의 느린 import 로 보지만 확정하지 못했다.

**복구.** 메모리 한도를 임시로 올리고 `stack.sh up-airflow` 로 다시 만들었다. 재시작 정책 `on-failure` 가 왜 컨테이너를 되살리지 못했는지는 다시 만든 뒤라 확인할 수 없었다(D-214). 그 뒤로는 다시 만들기 전에 `docker inspect` 로 `RestartCount` 와 `State.Error` 를 먼저 남긴다.

**재발 방지.**
- Gold 의 Spark 를 scheduler 에서 빼서 상주 컨테이너 `gold-runner` 로 옮겼다. Airflow 는 요청 파일만 남기고 기다린다. 실행기는 한 번에 하나만 실행하고, 같은 실행의 재시도 요청이 함께 쌓이면 최신 것만 실행한다([ADR-0009](adr/0009-airflow-batch.md) 갱신, `batch/stage_runner.py`).
- Gold 적재와 대조 작업이 PostgreSQL 세션 잠금을 잡고 돈다. 두 시도가 동시에 DB 에 쓰지 않는다. 프로세스가 죽으면 연결이 끊겨 잠금도 풀린다([ADR-0017](adr/0017-recovery-automation.md)).
- 11-17 에 깨어난 뒤 scheduler 메모리가 3.99 GiB / 4 GiB 까지 오른 일(D-257)도 같은 원인으로 보고 같은 해법을 적용했다.

**남은 한계.** 분리한 뒤 scheduler 와 gold-runner 의 메모리는 아직 따로 재지 않았다. 성능 측정 때 함께 잰다.

## D-255. Kafka 보존 기간을 넘겨 Bronze 가 멈춤 (11-16)

관련 번호: D-256, D-258

**증상.** 11-12 17:05 에 Mac 을 끄고 11-16 10:08 에 다시 켰더니 `spark-bronze` 가 unhealthy 였다. 로그에 `OffsetOutOfRange` 가 있었다.

**원인.** Kafka 보존 기간이 72시간이었다. 4일 가까이 꺼 둔 사이 체크포인트가 가리키던 offset 의 데이터가 지워졌다. Bronze 는 `failOnDataLoss=true` 로 설정돼 있어서 유실을 조용히 넘기지 않고 멈췄다. 의도한 동작이다.

**복구.** 처음에는 체크포인트만 옮겼다. 그러자 새 batch 가 조용히 버려졌다. Spark 의 파일 sink 는 `_spark_metadata` 에 마지막으로 커밋한 batch 번호(2034)를 기억하는데, 새 체크포인트의 batch 번호(72)가 그보다 작아 "이미 처리됨" 으로 건너뛴 것이다. 두 번호를 비교해 알아냈다. 결국 체크포인트와 `_spark_metadata` 를 같이 옮겨 복구했다. 이 방법에는 부작용이 남았다. 옮기기 전의 Bronze 파일이 sink 기록에서 빠져 Spark 에서 보이지 않게 됐다(D-258).

**재발 방지.**
- 보존 기간을 7일로 늘렸다. `python scripts/create_topics.py --check` 가 파일과 실제 토픽 설정의 차이를 보여 준다(D-256).
- `scripts/bronze_recover.py` 를 만들었다. 체크포인트의 시작 위치만 Kafka 에 남은 가장 이른 offset 으로 올리고, batch 번호와 `_spark_metadata` 는 그대로 둔다. 실제 Kafka 브로커로 이 장애를 재현하고 복구하는 테스트가 있다(`tests/spark/test_bronze_recover_kafka.py`).
- 증상별로 칠 명령은 [runbooks/recovery.md](runbooks/recovery.md)에 있다.

**남은 한계.** 꺼져 있던 4일 17시간의 데이터는 수집기도 꺼져 있어서 어디에도 없다.

## D-258. Silver 대조 작업의 시간 초과와 가짜 실패 (11-19)

**증상.** 매일 Bronze 와 Silver 의 행 수를 대조하는 `silver_reconcile_daily` 가 30분 한도를 넘겼다. 손으로 돌리니 75분이 걸렸다. 결과도 세 표에서 FAIL 이었다(예: bus_arrival 초과 462,389행).

**원인.** 두 가지였다.
1. 매번 전체 이력을 비교했다. 작은 Parquet 파일 약 6.9만 개를 매번 모두 읽었다. 첫 수정으로 비교 구간을 1일로 줄였지만, 시간 검사와 돌발 표본 확인은 여전히 전체 이력을 읽었고 같은 파일을 액션마다 다시 열었다.
2. D-255 복구 때 `_spark_metadata` 를 옮긴 세 표는 복구 전 Bronze 파일이 sink 기록에 없어 읽히지 않았다. Silver 에는 그 행들이 남아 있으니 "초과" 로 보였다.

**수정.** 비교 구간을 Bronze·Silver 양쪽에 파티션 날짜와 `fetched_at` 으로 적용하고, 구간 안 데이터를 한 번 읽어 캐시한 뒤 재사용한다. 돌발 Bronze 는 `event_date` 가 사건 발생일이라 파티션으로 거르면 오래된 장기 돌발이 빠지므로 `fetched_at` 으로만 자른다. 수정 뒤 Mac 에서 1일 구간 8분 12초, Airflow 실행 3분 31초, 다섯 표 모두 통과했다.

**남은 한계.** 복구 전 구간(11-16 이전)은 이 대조로 비교할 수 없다. 구간 안에서도 작은 파일이 늘면 느려진다. 근본 해법은 작은 파일 병합이다(D-23).

## D-274. Gold 스테이징이 매일 느려짐 (11-22 ~ 11-23)

관련 번호: D-278, D-279

**증상.** `gold_intraday` 의 스테이징이 11-22 16:25 에 1,244초, 17:38 에는 30분 한도를 넘겼다. 그 사이 다음 시도는 "gold-runner 가 응답하지 않습니다" 로 바로 실패했다. 밤 22:42 와 23:50 실행도 한도를 넘겼다.

**원인.**
1. 스테이징이 Silver 돌발 관측과 Bronze audit 을 날짜 제한 없이 읽었다. 둘 다 1분마다 작은 파일을 남기므로 읽는 파일 수가 수집 일수에 비례해 늘었다.
2. 매시 실행이 그날 하루치를 통째로 다시 읽었다. 저녁이 될수록 느려졌다.
3. 실행기의 박동이 요청 사이에만 갱신돼, Spark 가 3분을 넘게 도는 동안 들어온 요청이 모두 "응답 없음" 으로 실패했다. Airflow 가 30분에 포기해도 실행기는 Spark 를 끝까지 돌렸다.
4. 11-23 01:00 `gold_daily` 는 계산이 538초였는데 Airflow 쪽 대기 한도(벽시계 1800초)가 Mac 이 잠든 시간까지 세어 취소했다(D-279).

**수정.**
- 돌발 관측과 audit 은 '시작일 하루 전 ~ 종료일' 파티션만 읽는다. 돌발 수명은 그 구간으로 계산하고 적재 때 기존 행과 합친다. 하루씩 돌린 결과가 전체 이력 결과와 같다는 것을 Spark+PostgreSQL 테스트로 고정했다.
- 매시 실행은 지난 실행 뒤 수정 시각이 새로운 Silver 파일만 읽는다. 5분 겹쳐 읽고, 밀려 있으면 3시간씩 나눠 따라잡는다. 전체를 한 번에 읽은 결과와 같다는 것을 테스트로 고정했다(`tests/spark/test_gold_stage_incremental_pg.py`).
- 실행기는 Spark 를 별도 프로세스 그룹으로 띄우고 5초마다 박동한다. 취소나 시간 초과면 그룹째 끈다.
- Airflow 쪽 대기 한도는 단조시계로 센다(잠든 시간 제외).

수정 뒤 매시 실행은 몇 분 안에 끝난다.

## D-280. 깨어난 뒤 Airflow 폭주와 Kafka healthcheck 연쇄 실패 (11-23)

관련 번호: D-281

**증상.** Mac 이 깨어난 직후 scheduler 와 dag-processor 의 CPU·메모리가 치솟았다. 같은 시각 CPU 합이 약 390%/400% 였고, Kafka 가 unhealthy 가 되자 그 뒤의 컨테이너들도 연달아 unhealthy 가 됐다. `spark-bronze` 는 `Timed out waiting for a node assignment` 로 재시작됐다.

**원인.**
- Airflow 의 동시 실행 상한이 기본값(`parallelism=32`)이라 깨어나는 순간 여러 DAG 의 밀린 실행이 한꺼번에 돌았다. dag-processor 는 30초마다 다시 파싱하다 제한(50초)에 걸렸다.
- Kafka healthcheck 는 매번 JVM 을 새로 띄우는데, 이 JVM 이 브로커용 힙 설정을 물려받았다. CPU 가 꽉 찬 동안 15초 안에 뜨지 못해 실패했고, 시간을 넘긴 검사 JVM 이 남아 쌓였다(PIDS 449).

**수정.** `parallelism` 4, DAG 당 동시 작업 2, 파싱 프로세스 1개·5분 간격·제한 120초. scheduler 를 `dumb-init` 아래에서 띄운다. Kafka 검사 JVM 에는 작은 힙(`-Xmx64m`)을 따로 주고 `timeout 40` 으로 직접 끝낸다. 상세는 `docker-compose.yml` 의 해당 주석에 있다.

## D-282. 첫 재처리가 Mac 전체를 느리게 함 (11-23)

**증상.** 11-10 하루치를 다섯 표 모두 재처리한 첫 시도가 30분 한도를 넘겨 실패했다. 그동안 Kafka, API, 대시보드, Airflow, gold-runner, spark-silver 가 unhealthy 가 됐다.

**원인.** 표마다 Bronze 하루치(작은 파일)를 두 번, 현재 Silver 를 다섯 번 따로 읽었다. 실행기 한도(1800초)가 Airflow 쪽 대기(3600초)와 맞지 않았고, 실패하면 5분 뒤 같은 빌드를 처음부터 다시 했다.

**수정.** Bronze 와 현재 Silver 를 한 번씩만 읽어 캐시한다. 재처리 Spark 는 `nice -n 10` 으로 돈다. 재처리 한도는 3600초, 자동 재시도는 없다. 수정 뒤 같은 날짜를 표별로 다시 돌리니 `silver_weather` 41초, `silver_traffic_speed` 46초, 나머지 세 표 합쳐 241초였고, 다섯 표 모두 기존 Silver 와 차이가 0 이었다(D-269). 절차는 [runbooks/reprocess.md](runbooks/reprocess.md).

## 11-24. 버스 표 DQ 차단과 Silver 대조 시간 초과

관련 번호: D-295, D-296, D-299

**증상.** 새벽에 마트 DAG 세 개(`bus_delay`, `incident_impact_finalize`, `weather_traffic_analysis`)가 `check_upstream` 에서 실패했고, `silver_reconcile_daily` 가 다시 30분을 넘겼다.

**원인.** 마트 세 개는 DQ 규칙 `bus_arrival_future_event`·`bus_position_future_event` 의 실패(event_time 이 수집 시각보다 10분 넘게 앞섬, 차단 규칙) 하나에 모두 막혔다. DQ 결과는 05:00 `dq_report_daily` 에서만 바뀌므로 20분 간격 재시도 세 번은 소용이 없었다. 미래 시각이 생긴 이유는 아직 확인하지 못했다. 유력한 가설은 수집기를 컨테이너로 옮긴 뒤 수집 시각을 Docker VM 시계로 찍게 됐고, 그 시계가 잠자기 뒤 늦게 따라온다는 것이다(D-44). 도로 표는 event_time 을 수집 시각에서 만들기 때문에 같은 규칙이 실패할 수 없다는 점이 가설과 맞는다. Silver 대조가 30분을 넘긴 이유도 확인하지 못했다. 시간 초과 때 stderr 를 버려 어디까지 갔는지 남지 않았다.

**수정.** 차단 규칙 실패는 재시도 없이 바로 실패한다(D-295). Silver 대조는 scheduler 가 아니라 gold-runner 에서 돌고, 시간 초과 때 stderr 마지막 40줄을 남긴다(D-296). host_watch 가 5분마다 Mac 과 Docker VM 시계를 비교하고, `recover.py clock` 이 차이를 보여 준다. 수집기 시계 보정은 가설이 확인될 때까지 넣지 않았다(D-299).

## D-297. Docker Desktop 이 멈췄는데 알림이 0건 (11-24 ~ 11-25)

관련 번호: D-126

**증상.** Docker Desktop 이 응답하지 않아 모든 컨테이너가 멈췄다. 알림은 한 건도 오지 않았다.

**원인.** 알림을 보내는 monitor 도 Docker 안의 컨테이너라 같이 멈췄다. 감시자 자체가 죽었을 때 알려 줄 곳이 없다는 한계(D-126)가 실제로 일어난 것이다.

**수정.** `scripts/host_watch.py` 가 Docker 밖(Mac 의 Python)에서 1분마다 Docker 응답, 늘 켜져 있어야 하는 컨테이너 12개, monitor 박동, Docker VM 시계, Airflow 메모리를 보고 웹훅으로 직접 보낸다. 같은 문제는 쿨다운 안에 다시 보내지 않고, 해소되면 한 번 알린다. 증상마다 칠 명령은 `scripts/recover.py diagnose` 하나로 모았다([ADR-0017](adr/0017-recovery-automation.md)).

**남은 한계.** Mac 이 잠들거나 꺼지면 host_watch 도 멈춘다. 외부 데드맨 스위치는 없다.

## 11-25. 측정 도구를 적용하며 생긴 문제

### D-289. 수집기 컨테이너가 `docker stop` 으로 꺼지지 않음

`docker stop urbanstream-collector` 가 `PID 2788 is zombie and can not be killed` 로 실패했다. 수집기는 Python 이 PID 1 로 돌고 있었고, 끝난 자식 프로세스를 거둘 init 이 없었다. 우리 코드가 PID 1 로 도는 서비스 9개에 `init: true` 를 넣었다(`test_services_running_our_code_as_pid1_have_an_init`). 그때의 대처 순서는 [runbooks/mac-on-off.md](runbooks/mac-on-off.md) 1-A 에 있다.

### D-290. launchd 로 등록한 표본 수집기가 주기 실행되지 않음

plist 는 문법 검사를 통과했고 손으로 띄우면 기록도 남았다. 그러나 `launchctl print` 의 실행 횟수는 0 이었고, 시스템 로그에는 5분마다 `pending spawn, domain in on-demand-only mode` 가 남았다. 원인은 확정하지 못했다. 대신 `scripts/measure_sample.py --start` 가 스스로 5분마다 반복하게 했다. PID 파일로 하나만 돌고 `caffeinate -i` 아래에서 돈다. Mac 을 재시작하면 저절로 켜지지 않는다.

### D-291. 프로필 하나만 켠 `docker compose` 명령이 실패

`COMPOSE_PROFILES="collector" docker compose up -d --no-deps collector` 가 `no such service: kafka` 로 실패했다. Compose 는 켜진 프로필의 서비스가 `depends_on` 하는 서비스도 켜진 프로필에 있어야 정의를 받아들인다. `--no-deps` 를 줘도, `logs` 나 `stop` 이어도 같다. 문서와 도구의 명령이 모두 `core` 를 함께 켜도록 고쳤고, 문서에 적힌 모든 프로필 조합을 테스트가 검사한다(`test_every_documented_profile_set_includes_the_services_it_depends_on`).

## 첫 실행과 훈련에서 드러난 결함 (11-04 ~ 11-06)

코드는 리눅스 개발 환경(PostgreSQL 16, Spark, 가짜 Kafka·웹훅)에서 테스트를 통과한 뒤 Mac 에 올렸다. 아래는 Mac 의 실제 스택에서 처음 드러난 것이다. 모두 고쳤고, 같은 종류를 잡는 테스트를 더했다.

| 번호 | 무엇이 | 원인 | 고친 것 |
|---|---|---|---|
| D-114 | 마트 DAG 두 개가 `permission denied` 로 재시도를 반복 | 테스트가 관리자 계정으로 돌아 `gold_writer` 의 기준선 읽기 권한 누락을 놓침 | 권한 마이그레이션 008, 모든 마트 빌더를 `gold_writer` 로 돌리는 테스트 |
| D-138 | DQ 규칙 하나가 늘 `unknown` | 같은 종류의 권한 누락(마트 뷰). 규칙 오류가 `unknown` 으로 흡수돼 드러나지 않음 | 마이그레이션 012, "실제 규칙 전부를 `gold_writer` 로 돌려 check_error 가 없는지" 테스트 |
| D-115 | 날씨 마트 DAG 가 NOT NULL 위반으로 실패 | 기준선이 아직 없는 최근 시간대에서 `sufficient` 가 NULL | `coalesce(..., false)`, 회귀 테스트 |
| D-140 | 도로 소스 `degraded` 알림이 450초마다 반복 | 기대 호출 간격을 '간격 ÷ 링크 수' 로 계산했는데, 실제로는 링크 4개를 거의 동시에 부름 | 기대 간격 = 수집 간격 |
| D-141 | 매일 04:00 버스 수집 시간대가 열릴 때 '적재 정체' 오경보 | 마지막 파일이 어제 것이라 시간대가 열리자마자 4시간 정체로 판정 | 정체 판정을 max(마지막 파일, 시간대 시작) 부터 잼 |
| D-142 | Kafka 를 내렸다 올리자 Bronze 가 약 8시간 멈춤 | `restart: on-failure:3` 이 Kafka 가 돌아오기 전에 세 번을 다 씀 | 재시작 횟수 제한 제거. 정책 테스트 |
| D-145 | Kafka 다운 critical 알림이 7분 넘게 억제됨 | 복구 '해소' 알림이 시간당 상한(10건)을 먼저 채움 | critical 은 상한에서 제외 |
| D-176 | 대시보드 지도·버스 화면이 HTTP 422 | API 는 `route_id` 가 필수인데 대시보드가 보내지 않음. 가짜 API 가 너그러워서 테스트가 못 잡음 | 기본 노선 설정, 가짜 API 가 OpenAPI 스냅샷대로 검증, PostgreSQL 을 쓰는 e2e 테스트 |
| D-44 | 일부 행에서 적재 시각이 수집 시각보다 앞섬(최대 -1,906초) | 잠자기 뒤 Docker VM 시계 지연으로 추정. 확정하지 못함 | Silver 가 `ingest_clock_skew` 플래그만 단다(판단에 쓰지 않음). host_watch 가 시계 차이를 감시 |

## 개발 도구에서 생긴 문제

| 날짜 | 번호 | 무엇이 | 고친 것 |
|---|---|---|---|
| 11-26 | D-298 | `tests/spark/test_synth_bronze.py` 와 `tests/unit/test_synth_bronze.py` 의 파일 이름이 같아 `python -m pytest` 가 수집 오류로 테스트를 하나도 돌리지 않음. 폴더 하나만 돌리면 보이지 않았다 | Spark 쪽 파일 이름을 바꿈 |
| 12-04 | D-312 | CI 의 hygiene job 에서 `test_inventory.py` 가 import 하는 플러그인이 맨 위에서 `import pytest` 를 해 실패. hygiene job 은 pytest 를 설치하지 않는다 | import 를 훅 안으로 옮기고, pytest 를 막은 채 hygiene 스크립트를 돌리는 테스트를 더함. 각 CI job 을 그 job 이 설치하는 패키지만으로 다시 확인 |
