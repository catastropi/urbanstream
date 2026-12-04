# monitoring

**Prometheus/Grafana 는 만들지 않았다** (ADR-0010 D8-7, D-129). Docker VM 메모리 여유가 작아서, 건강 상태를 Postgres 표(`ops.source_status`, `ops.layer_status`, `ops.source_health`, `ops.data_gap`, `ops.v_pipeline_health` …)에 두고 `monitor` 컨테이너(`src/urbanstream/monitor/`)가 채운다.

- Grafana 가 필요해지면 이 Postgres 표·뷰를 데이터 소스로 바로 읽으면 된다.
- 알림은 `src/urbanstream/notify/`, 점검 절차는 `docs/runbooks/alerts-and-dq.md`.
- 처음 계획에 있었지만 만들지 않은 것: prometheus.yml · kafka-exporter · postgres-exporter · Grafana 대시보드.
