# 알림, 감시, 데이터 품질

`monitor` 컨테이너가 수집·스트리밍·적재 상태를 보고 웹훅으로 알린다. Docker 밖에서는 `host_watch` 가 같은 웹훅으로 Docker 자체의 멈춤을 알린다. 데이터 품질(DQ) 규칙과 이상 탐지는 Airflow DAG 가 돌린다.
결정 근거는 [ADR-0010](../adr/0010-dq-monitoring.md). 장애가 났을 때 칠 명령과 복구 훈련은 [recovery.md](recovery.md)에 있다.

## 1. 웹훅 넣기 (처음 한 번)

웹훅 URL 은 비밀이다. `.env` 에만 넣고 메신저·코드·문서에는 붙이지 않는다.

- Discord: 서버 설정 → 연동 → 웹후크 → 새 웹후크 → URL 복사
- Slack: Incoming Webhooks 앱으로 URL 생성

```zsh
open -e .env
```

맨 아래에 `ALERT_WEBHOOK_URL=<복사한 URL>` 을 더한다. Slack 이면 `ALERT_WEBHOOK_KIND=slack` 도 더한다(Discord 는 생략). 저장하고 닫는다.

## 2. 켜기

```zsh
scripts/stack.sh up-monitor
```

마이그레이션과 DB 역할 설정을 먼저 하고 `monitor` 를 켠다. monitor 는 Airflow 와 같은 이미지라 처음에는 이미지 빌드가 몇 분 걸린다.

Docker 밖의 감시:

```zsh
python scripts/host_watch.py --start
```

## 3. 웹훅이 되는지

```zsh
scripts/recovery_drill.sh webhook-test
```

채널에 `[ERROR] 웹훅 테스트 (UrbanStream)` 이 오고, 본문의 `password=` 뒤가 `***` 로 가려져 있으면 된다. URL 은 화면에 나오지 않는다.

## 4. 상태 보기

```zsh
scripts/recovery_drill.sh status
```

`ops.v_pipeline_health`(소스·레이어·감시·적재·마트 상태)와 최근 알림 10건이 나온다. 켠 직후 몇 분은 `unknown`(아직 자료 없음)이 정상이다. monitor 가 Kafka 의 감사 토픽을 읽어 오는 중이다.

알림의 `status` 열:

| 값 | 뜻 |
|---|---|
| `sent` | 보냄 |
| `digest` | 아침 요약으로 모아 보낼 예정(경고 수준). 정상 |
| `dropped` | URL 이 없거나 알림이 꺼져 있음 |
| `failed` | 보내지 못함. 이유는 `reason` 열. 다음 전송이 성공할 때 "이전 전달 실패 N건" 이 붙는다 |

## 5. 데이터 품질 결과

`dq_report_daily`(05:00)가 전날 데이터에 `config/dq_rules.yaml` 의 규칙을 돌려 `ops.dq_result` 에 남긴다. 규칙마다 최근 결과:

```zsh
docker exec urbanstream-postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT rule_id, target, status, round(value::numeric,3) AS value, threshold FROM ops.v_dq_latest ORDER BY status DESC, rule_id"'
```

- `fail` 이 차단 규칙(`blocking`)이면 그날의 마트 DAG 가 재시도 없이 실패한다(D-295). 버스 표의 '미래 시각' 차단은 [recovery.md](recovery.md) 4절.
- `unknown` 은 자료가 없어 판정하지 못한 것이다. 수집이 멈췄던 날에 나온다.
- 임계값을 바꾸려면 `config/dq_rules.yaml` 의 숫자를 고친다. 다음 실행부터 반영된다.

Bronze 와 Silver 행 수 대조는 `silver_reconcile_daily`(04:30)가 같은 표에 남긴다([streaming.md](streaming.md) 3절).

## 6. 이상 탐지

`anomaly_scan` 이 매시 35분에 최근 3시간 속도를 기준선과 비교해 `mart.anomaly_event` 에 남긴다. `status` 가 `candidate`(표본 부족)나 `degenerate_baseline`(기준선의 퍼짐이 0)인 행은 이상이 아니며 알리지 않는다.

```zsh
docker exec urbanstream-postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT link_id, event_time, round(speed_kmh::numeric,1) speed, round(robust_z::numeric,2) z, direction, status FROM mart.v_anomaly_recent ORDER BY event_time DESC LIMIT 10"'
```

## 7. 잠자기와 알림

Mac 이 잠들면 monitor 와 host_watch 가 모두 멈춘다. 깨어난 뒤 monitor 는 그 사이의 빈 구간을 `ops.data_gap` 에 `host_stall` 로 남기고, 그 구간에 실패한 DAG 알림은 경고 수준(아침 요약)으로 내린다.

```zsh
docker exec urbanstream-postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT kind, gap_start AT TIME ZONE '"'"'Asia/Seoul'"'"', duration_sec FROM ops.data_gap ORDER BY gap_id DESC LIMIT 5"'
```

잠든 시간이 실제와 맞게 잡히는지 보려면 `python scripts/sleep_probe.py` 를 켜 두고 덮개를 1~2분 닫았다 연다. 깨어난 뒤 Docker 의 시계가 늦었는지는 `python scripts/recover.py clock`([recovery.md](recovery.md) 4절).

## 8. 막혔을 때

| 증상 | 할 일 |
|---|---|
| `up-monitor` 에서 이미지 빌드 실패 | 로그 끝부분을 본다(비밀 값은 지우고 공유). pip constraints URL 에 닿지 못하는 경우가 있다 |
| monitor 가 `unhealthy` | `docker logs urbanstream-monitor --tail 50`. DB 나 Kafka 접속 오류가 보인다 |
| 알림이 오지 않음 | 4절의 `status` 열을 본다 |
| 모든 소스가 계속 `unknown` | monitor 로그에서 Kafka 읽기 오류를 찾는다. 수집기가 꺼져 있으면 감사 기록이 없다 |
| 수집기 설정을 바꿨는데 잠자기 감지가 그대로 | 수집기는 시작할 때만 설정을 읽는다(D-81). `docker restart urbanstream-collector` |
