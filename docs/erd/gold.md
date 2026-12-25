# Gold ERD

`sql/` 의 마이그레이션을 모두 적용한 `dim`·`fact` 표와 `ops.call_audit` 이다. 표와 열, PK 가 DDL 과 같은지 `tests/integration/test_erd_pg.py` 가 확인한다.
마트(`mart` 스키마)는 `sql/004`·`006`·`007` 에 있다.

구조는 fact 표, 일부 dim, 마트다. 날짜 키와 노선·정류장·차량 dim 은 없고 fact 는 자연키와 `event_date` 를 그대로 쓴다(ADR-0008 §4).

```mermaid
erDiagram
    dim_link ||--o{ traffic_speed : "link_id (논리, FK 없음)"
    dim_link ||--o{ incident_observation : "link_id (논리, FK 없음)"
    dim_date ||--o{ weather_obs : "event_date (논리)"
    incident_episode ||--o{ incident_observation : "acc_id, occurred_at (논리)"
    dim_date {
        date date_key PK
        int2 iso_dow
        bool is_weekend
        bool is_holiday
        text holiday_name
    }
    dim_link {
        text link_id PK
        int4 vertex_count
        float8 length_m
        geometry geom
        bool is_collected
        text source_note
    }
    dim_weather_category {
        text category PK
        text name_ko
        text unit
    }
    bus_arrival {
        text dedup_key PK
        text route_id
        text station_id
        int4 station_order
        int2 slot
        text veh_id
        text plain_no
        timestamptz event_time
        timestamptz fetched_at
        text arrival_msg
        int4 stops_away
        int4 arrive_in_sec
        int4 pred_exps_sec
        int4 pred_kals_sec
        int4 pred_neus_sec
        int4 arrive_code
        bool is_last_bus
        text_array dq_flags
        date event_date
    }
    bus_position {
        text dedup_key PK
        text route_id
        text veh_id
        text plain_no
        timestamptz event_time
        timestamptz fetched_at
        float8 lon
        float8 lat
        text section_id
        int4 sect_ord
        text last_stop_id
        text next_stop_id
        float8 sect_dist
        float8 full_sect_dist
        float8 rt_dist
        int4 congestion
        int4 stop_flag
        bool is_running
        bool is_last
        bool is_full
        text_array dq_flags
        date event_date
    }
    incident_episode {
        text acc_id PK
        timestamptz occurred_at PK
        timestamptz first_seen_at
        timestamptz last_seen_at
        timestamptz absent_since
        timestamptz expected_clear_at
        int4 obs_count
        bool is_long_term
    }
    incident_observation {
        text dedup_key PK
        text ingest_id PK
        text acc_id
        text link_id
        timestamptz fetched_at
        timestamptz occurred_at
        timestamptz expected_clear_at
        text acc_type
        text acc_detail_type
        float8 lon
        float8 lat
        geometry geom
        text description
        text road_code
        float8 planned_duration_days
        bool is_long_term
        text_array dq_flags
        date observed_date
    }
    traffic_speed {
        text dedup_key PK
        text link_id
        timestamptz event_time
        timestamptz fetched_at
        float8 speed_kmh
        int4 travel_time_sec
        text_array dq_flags
        date event_date
    }
    weather_obs {
        timestamptz base_time PK
        int4 nx PK
        int4 ny PK
        float8 t1h
        float8 rn1
        float8 uuu
        float8 vvv
        float8 reh
        float8 pty
        float8 vec
        float8 wsd
        int4 value_unparsed_count
        date event_date
    }
    call_audit {
        text ingest_id PK
        text source_system
        text target
        timestamptz fetched_at
        text status_kind
        bool ok
        int4 http_status
        int4 latency_ms
        bool truncated
        int4 record_count
        date event_date
    }
```

`dim_date` 는 마트 SQL 이 KST 날짜로 조인한다. `dim_weather_category` 는 기상 항목의 이름과 단위를 담은 참고 표이고, `weather_obs` 는 항목을 열로 펼쳐 저장해서 조인하지 않는다.

FK 를 두지 않은 이유: 수집 링크 밖의 `link_id`(돌발)와 시드 전 적재 순서를 허용하기 위해서다. 정합성은 DQ 에서 본다.
