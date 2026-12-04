# api-catalog

공공 API 를 **실제로 호출해 확인한 것**을 소스별로 정리한 문서. 설계 문서가 아니라 관측 기록이다.
계약(`src/urbanstream/contracts/`)의 근거이며, 계약의 payload 필드는 이 문서에 모두 설명돼 있어야 한다
(`tests/contract/test_envelope_and_schema.py::test_catalog_documents_every_payload_field_and_rules` 가 검사한다).

## 소스 목록

| source_system | 문서 | 스키마 | 인증 키 | 형식 | 갱신 주기 | 한도 |
|---|---|---|---|---|---|---|
| `seoul_traffic` | [seoul_traffic.md](seoul_traffic.md) | traffic_speed_v1 | SEOUL_API_KEY | XML | 미확인 | 미확인 |
| `seoul_incident` | [seoul_incident.md](seoul_incident.md) | incident_v1 | SEOUL_API_KEY | XML | 미확인 | 미확인 |
| `bus_position` | [bus_position.md](bus_position.md) | bus_position_v1 | DATA_GO_KR_KEY | XML | 미확인 | 일 1,000건 가정 |
| `bus_arrival` | [bus_arrival.md](bus_arrival.md) | bus_arrival_v1 | DATA_GO_KR_KEY | XML | 약 20초 (mkTm 초 단위, 2026-11-03) | 일 1,000건 가정 |
| `kma_ncst` | [kma_ncst.md](kma_ncst.md) | weather_observation_v1 | DATA_GO_KR_KEY | JSON | 매시 정각 발표 | 일 10,000건 |

## 표기 규칙

- **미확인** = 이 프로젝트에서 직접 확인하지 못했다. 추측으로 채우지 않는다. 확인하면 근거(날짜, 샘플)와 함께 바꾼다.
- **가정** = 코드나 다른 자료가 그렇게 전제하지만 공식 확인은 안 됐다.
- **추정** = 관측한 값에서 합리적으로 짐작했지만 정의를 확인하지 못했다.
- 날짜·시각은 모두 KST. 샘플은 `tests/fixtures/recorded/` (호출 맥락은 `manifest.json`).

## 소스가 서로 다른 것 (한눈에)

| | 도로소통 | 돌발 | 버스위치 | 버스도착 | 기상 |
|---|---|---|---|---|---|
| 소스가 주는 event 시각 | 없음 | 발생 시각 | 차량별 GPS 시각 | 초 단위 생성 시각(mkTm) | 발표 시각 |
| 한 호출의 행 단위 | 링크 | 돌발 | 차량 | 정류소 (슬롯 2개) | 카테고리 |
| 오류 응답 모양 | `<RESULT>` / `<response>` | 같음 | HTTP 401 JSON, 게이트웨이 JSON | 같음 | JSON `resultCode` |
| 좌표 | 없음 (link_id) | TM(EPSG:5181) + link_id | 위경도 + TM | 없음 (정류소 ID) | 격자 nx, ny |

## 공통 계약 (envelope)

모든 레코드는 같은 envelope 를 가진다 (필드 정의: `src/urbanstream/contracts/envelope.py`, 결정 근거: [ADR-0001](../adr/0001-envelope-event-time-dedup.md)).

`event_id, source_system, schema_version, event_time, fetched_at, ingested_at, ingest_id, raw_uri, dedup_key, http_status, latency_ms` + `payload`

`ApiStatus.kind`: `ok`, `empty`, `auth`, `param`, `no_service`, `rate_limited`, `server_error`, `http_error`, `malformed`, `unknown`.
관측하지 못한 오류 코드는 추측해서 분류하지 않고 `unknown` 으로 두며 `code`/`message` 를 보존한다.

## 소스 사이의 연결 (검증한 것)

- 버스위치 `nextStId` ↔ 버스도착 `stId`: 12/12 일치
- 버스위치 `vehId` ↔ 버스도착 `vehId{n}`: 13/13 일치
- 버스위치 gps ↔ pos 좌표: EPSG:5181, 최대 오차 약 6 m (13점)
- 돌발 `grs80tm_x/y`: EPSG:5181 로 변환하면 설명문의 지명 위치와 일치 (10건)
- 도로소통 `link_id` ↔ 돌발 `link_id`: **미확인** (링크 지오메트리 확보 후 검증)

## 다시 확인하는 법

응답 모양이나 갱신 주기를 다시 확인할 때 쓴다. 키는 `.env` 에서 읽고, 출력과 리포트의 키는 `***KEY***` 로 가려진다.

```zsh
python scripts/smoke_test.py check-env
```

```zsh
python scripts/smoke_test.py run
```

5개 API 를 한 번씩 부르고 `data/smoke/report_*.md` 를 만든다. 일부만 부르려면 `--only bus_position,bus_arrival`.

갱신 주기(소스마다 20분, 1분 간격). 도로·버스는 한가한 시간에는 값이 덜 바뀌어 주기를 잘못 읽을 수 있으니 평일 출근 시간대에 돌린다.

```zsh
python scripts/smoke_test.py cadence --api seoul_traffic --interval 60 --minutes 20
```

`--api` 를 `seoul_incident`, `bus_position`, `bus_arrival` 로 바꿔 같은 시간에 돌린다. 버스위치는 1분 간격이면 해상도가 모자라 `--interval 15 --minutes 10` 으로 한 번 더 본다. 결과는 `data/smoke/cadence_<api>_<시각>.md`.

기상청 발표 뒤 실제로 받을 수 있게 되는 시각:

```zsh
python scripts/smoke_test.py kma-lag --wait-top
```

자주 만나는 오류:

| 증상 | 원인 | 할 일 |
|---|---|---|
| `INFO-100 인증키가 유효하지 않습니다` | `SEOUL_API_KEY` 가 열린데이터광장 키가 아님 | 열린데이터광장에서 발급한 키로 바꾼다 |
| `ERROR-301 파일타입 값이 누락...` | 도로소통·돌발은 XML 만 된다 | URL 의 `json` 을 `xml` 로 |
| `code=12 NO_OPENAPI_SERVICE_ERROR` | 없는 경로 | `ws.bus.go.kr/api/rest/...` 를 쓴다 |
| 버스 `401 등록되지 않은 서비스키` | 노선·정류소 조회는 별도 신청 서비스 | 위치·도착만 쓴다. 다른 서비스는 신청 뒤 승인을 기다린다 |
| 키 재발급 직후 401 | 반영 지연 | 몇 분 뒤 다시 |

서울 버스는 `ws.bus.go.kr`(공공데이터포털의 서울특별시 버스위치·도착정보 조회 서비스)를 쓴다. TAGO 는 서울을 다루지 않는다(도시코드 138건에 서울 없음).
