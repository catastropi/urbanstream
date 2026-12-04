# API 와 대시보드

FastAPI 읽기 전용 API(`api`)가 Gold 의 마트와 운영 뷰를 내주고, Streamlit 대시보드(`dashboard`)는 이 API 만 부른다. Tableau 용 CSV 는 스크립트로 만든다.
결정 근거는 [ADR-0011](../adr/0011-api.md)(API), [ADR-0012](../adr/0012-dashboard.md)(대시보드). 비밀 값(`.env` 의 `API_KEYS`, `API_DB_PASSWORD`, `DASHBOARD_API_KEY`)은 메신저나 git 에 붙이지 않는다.

## 1. 켜기

```zsh
scripts/stack.sh init-env
```

API 키, API 용 DB 비밀번호, 대시보드 키가 없으면 만든다. 출력에는 키 이름만 나온다. 대시보드 키는 `API_KEYS` 끝에 덧붙는다.

```zsh
scripts/stack.sh up-dashboard
```

PostgreSQL, 마이그레이션, `api_service` 역할 비밀번호 설정을 거쳐 api 와 dashboard 를 만들고 켠다. API 만 켜려면 `scripts/stack.sh up-api`. `docker compose ps` 에서 `urbanstream-api`, `urbanstream-dashboard` 가 `healthy` 면 된다.

## 2. API 확인

키를 쉘 변수에 담는다(화면에 나오지 않는다).

```zsh
export K="$(grep '^API_KEYS=' .env | cut -d= -f2 | cut -d, -f1)"
```

```zsh
curl -s http://127.0.0.1:8010/health
```

`{"status":"ok",...}` 면 살아 있다. DB 까지 보려면 `/ready`. 둘 다 키가 필요 없다.

```zsh
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8010/v1/pipeline/health
```

키 없이 부르면 `401` 이어야 한다.

```zsh
curl -s -H "X-API-Key: $K" "http://127.0.0.1:8010/v1/traffic/current?limit=3"
```

값은 실시간이 아니다. `meta.age_sec`, `meta.stale` 로 얼마나 지난 값인지 본다. `meta.notes` 의 `baseline_provisional` 은 기준선이 28일 미만이라는 뜻이다.

브라우저로 http://127.0.0.1:8010/docs 를 열고 오른쪽 위 Authorize 에 키를 넣으면 모든 엔드포인트를 실행해 볼 수 있다. 끄려면 `.env` 에 `API_DOCS_ENABLED=false`.

## 3. 오류 코드 (응답의 `code`)

| code | 상태 | 뜻과 할 일 |
|---|---|---|
| `missing_api_key`, `invalid_api_key` | 401 | 헤더 `X-API-Key` 확인 |
| `rate_limited` | 429 | `Retry-After` 초 뒤에 다시. 한도는 `.env` 의 `API_RATE_LIMIT_PER_MIN`, `API_RATE_BURST` |
| `validation_error`, `invalid_cursor`, `invalid_parameter` | 422 | 매개변수 오류. `errors` 에 위치와 이유 |
| `naive_datetime` | 422 | `from`·`to` 에 시간대 오프셋이 없음. URL 에서는 `+` 를 `%2B` 로 쓴다 |
| `window_too_large`, `invalid_window` | 422 | 기간은 최대 7일, `from` < `to` |
| `link_not_found` | 404 | 없는 링크 |
| `query_timeout` | 503 | 조회가 5초를 넘음. 기간이나 `limit` 를 줄인다 |
| `data_not_ready` | 503 | 마트가 아직 비어 있음(첫 `baseline_build` 전) |
| `database_unavailable` | 503 | DB 에 붙지 못함. `docker compose ps` 로 postgres 확인 |
| `internal_error` | 500 | 응답의 `request_id` 로 `docker compose logs api` 에서 찾는다 |

## 4. 대시보드 화면

http://127.0.0.1:8501

| 화면 | 보는 것 | 읽는 법 |
|---|---|---|
| 개요 | 파이프라인이 도는가 | 전체 상태, 소스별 마지막 정상 시각 |
| 지도 | 어디가 막히나, 돌발·버스 위치 | 링크가 회색이면 판정 불가(표본 부족). 바탕 지도는 브라우저가 인터넷에서 받는다 |
| 혼잡 | 평소보다 얼마나 막히나 | 기준선이 모자라면 "판정 불가" |
| 돌발 영향 | 돌발이 속도에 준 영향 | 해제 뒤 24시간 전은 잠정 |
| 버스 | 예측 도착이 얼마나 밀리나 | 시간표 대비 지연이 아니다 |
| 날씨 | 비 올 때 속도 비율 | 연관이지 인과가 아니다. 표본 부족 구간은 읽지 않는다 |
| 이상·건강 | 평소와 다른 값, 어디서 멈췄나 | 후보(표본 부족)는 이상이 아니다 |

화면 위쪽에 "'현재' 값은 실시간이 아니다(최대 약 80분)" 안내가 있다. 사이드바의 "API 호출(최근 1분)" 은 평소 12회 안팎이다(서버 한도 120).

버스 노선은 `.env` 의 `SEOUL_BUS_ROUTE_ID`(기본 753번, `100100118`)를 따른다. 대시보드만 바꾸려면 `DASHBOARD_BUS_ROUTE_ID`.

## 5. Tableau CSV

```zsh
python scripts/export_tableau.py --preview
```

```zsh
python scripts/export_tableau.py
```

`tableau/export/` 에 CSV 5개와 `manifest.json` 이 생긴다(git 제외). 스크립트는 업로드하지 않는다. Tableau Public 에 올리면 누구나 보고 내려받을 수 있으므로, `manifest.json` 의 `publish_checklist` 와 원천 데이터 이용 조건, Tableau Public 약관을 확인한 뒤에만 올린다(D-170). 자동 갱신은 없다. CSV 를 다시 만들고 데이터 원본을 새로 고쳐 다시 올린다. 자세한 것은 [tableau/README.md](../../tableau/README.md).

## 6. 메모리

```zsh
scripts/stack.sh stats
```

한도는 api 256m, dashboard 512m 이다. 한도의 70% 를 넘으면 `.env` 에 `API_MEM_LIMIT=384m` 이나 `DASHBOARD_MEM_LIMIT=768m` 를 쓰고 `scripts/stack.sh up-dashboard` 를 다시 한다.

## 7. 키와 비밀번호 바꾸기

- API 키: `.env` 의 `API_KEYS=새키,옛키` 로 둘을 잠시 같이 둔다 → `scripts/stack.sh up-api` → 클라이언트를 새 키로 바꾼다 → 옛 키를 지우고 다시 `up-api`. 로그의 `key_id`(키 해시 앞 8자)로 어느 키가 쓰였는지 구분한다.
- DB 비밀번호: `.env` 의 `API_DB_PASSWORD` 를 바꾸고 `scripts/stack.sh up-api`. 역할 비밀번호를 다시 설정하고 컨테이너를 새 값으로 켠다.

## 8. 코드를 고칠 때

```zsh
python -m pytest -q tests/api tests/dashboard
```

`fastapi`·`streamlit` 이 없으면 해당 테스트는 건너뛴다(`pip install -r requirements-api.txt -r requirements-dashboard.txt`). DB 가 필요한 테스트와 테스트용 DB 만드는 법은 [testing.md](../testing.md).

OpenAPI 명세를 일부러 바꿨으면 스냅샷을 다시 만든다. 같은지만 보려면 `--check`.

```zsh
python scripts/export_openapi.py
```

필드나 열거값을 지우거나 이름을 바꾸는 것은 비호환 변경이다. ADR-0011 의 버전 규칙을 따른다.

## 9. 막혔을 때

| 증상 | 할 일 |
|---|---|
| `up-dashboard` 가 ".env 에 DASHBOARD_API_KEY…" 로 멈춤 | `scripts/stack.sh init-env` 먼저 |
| 화면에 "API 키가 거부되었습니다" | `DASHBOARD_API_KEY` 가 `API_KEYS` 에 없음. `init-env` 뒤 `scripts/stack.sh up-dashboard` |
| "갱신 실패 … 에 받은 값을 보여 주는 중" | API 일시 오류. 옛 값을 시각과 함께 보여 주는 중 |
| 지도에 점·선은 있는데 바탕이 비어 있음 | 브라우저가 지도 타일을 받지 못함(인터넷). 데이터 문제가 아니다 |
| 컨테이너가 계속 재시작 | `scripts/stack.sh logs dashboard` 또는 `logs api` |

## 10. 끄기

```zsh
docker compose --profile core --profile api --profile dashboard stop dashboard api
```

데이터와 다른 서비스에는 영향이 없다. 문제를 나눠 보려고 캐시를 끄려면 `.env` 에 `API_CACHE_TTL_SCALE=0`.
