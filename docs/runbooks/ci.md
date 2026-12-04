# CI 와 릴리스

GitHub Actions 워크플로 세 개를 쓴다. 실제 API 키나 비밀은 쓰지 않는다(자동 발급되는 읽기 전용 `GITHUB_TOKEN` 만).
결정 근거는 [ADR-0013](../adr/0013-ci-cd.md), 테스트 계층과 뮤테이션 테스트는 [testing.md](../testing.md), 테스트 목록 관리는 [ADR-0018](../adr/0018-test-inventory-and-mutation.md).

## 1. 워크플로

| 워크플로 | 언제 | 하는 일 |
|---|---|---|
| `ci` | PR, main 에 push, 수동 | 아래 job 들. `docs/` 와 `*.md` 만 바뀐 push 에서는 돌지 않는다 |
| `weekly` | 일요일 03:17 KST, 수동 | 무겁거나 드물게 바뀌는 것 |
| `release` | `v*` 태그 push | api·dashboard 이미지를 ghcr.io 에 private 패키지로 올림 |

`ci` 의 job:

| job | 하는 일 |
|---|---|
| `changes` | 바뀐 경로를 보고 무거운 job 을 돌릴지 정한다(`scripts/ci_changes.py`, 모르면 돌린다) |
| `hygiene` | ruff, 테스트 수 표가 코드와 같은지, 작업 흔적 검사, 추적 파일 검사, compose 정책, OpenAPI 스냅샷 |
| `secrets` | gitleaks(바뀐 커밋만) |
| `test-core` | DB 없이 unit·contract·recovery·api·dashboard, 대시보드 뮤테이션 테스트 |
| `test-minimal` | `requirements.txt` 와 pytest 만 깔고 전체. 선택 패키지가 없을 때 skip 이 제대로 되는지 |
| `test-pg` | PostGIS 17 서비스 컨테이너로 Spark 를 뺀 전체 |
| `mutation-api` | API 뮤테이션 테스트(API 가 바뀌었을 때) |
| `mutation-data` | 데이터 품질·마트 뮤테이션 테스트(관련 파일이 바뀌었을 때) |
| `dags` | Airflow 를 깔고 DAG 를 불러 본다 |
| `docker-build` | 이미지 빌드 |
| `terraform` | `infra/terraform` 의 fmt·validate |
| `ci-ok` | 위 결과를 모은다. 브랜치 보호에는 이것 하나만 건다 |

`weekly` 의 job: `secrets-full`(전체 이력 gitleaks), `python-matrix`(3.11·3.12), `spark`, `recovery-kafka`(진짜 Kafka 로 복구 스크립트), `mutation-api-full`, `dags`.

## 2. 로컬에서 같은 검사

push 전에 `hygiene` 과 같은 것을 돌린다.

```zsh
ruff check .
```

```zsh
python scripts/test_inventory.py readme --check
```

```zsh
python scripts/doc_traces.py check
```

```zsh
python scripts/ci_checks.py tracked
```

```zsh
python scripts/ci_checks.py compose
```

```zsh
python scripts/export_openapi.py --check
```

`compose` 는 Docker 가 필요하다. 테스트를 더하거나 지워 표가 달라졌으면 `python scripts/test_inventory.py readme --write` 로 고친다.

`doc_traces.py check` 는 0건이어야 통과한다. 걸리면 `python scripts/doc_traces.py report` 로 파일과 줄을 보고 고친다. 이미 적용된 마이그레이션(`sql/001`~`015`)은 체크섬 때문에 고칠 수 없어 검사에서 뺐다.

CI 도구 자체의 뮤테이션 테스트(e2e 1건은 `GOLD_TEST_DSN` 이 없으면 건너뜀):

```zsh
python scripts/mutation_ci.py
```

## 3. 핀

액션과 도구의 버전은 고정한다. 바꿀 때만 다시 만든다.

```zsh
python scripts/pin_gitleaks.py
```

```zsh
python scripts/pin_actions.py
```

```zsh
python scripts/pin_actions.py --check
```

`.github/gitleaks.pin` 이 없으면 `secrets` job 이 일부러 실패한다. 액션은 40자 SHA 와 `# vN` 주석으로 고정된다. Terraform 은 `scripts/pin_terraform.py`.

## 4. 빨간불일 때

1. Actions 에서 실패한 job 과 단계의 로그 마지막 20줄을 본다. 로그에 비밀이 보이면 붙여넣지 않는다(gitleaks 는 `--redact` 로 값을 가린다).
2. 흔한 원인:

| job | 원인 |
|---|---|
| `secrets` | 핀 파일을 커밋하지 않음 |
| `hygiene` | 테스트 수 표가 낡음, 작업 흔적이 새로 들어감, OpenAPI 스냅샷이 낡음 |
| `hygiene` 의 설치 단계 | 그 job 이 깔지 않는 패키지를 모듈 맨 위에서 import 함(D-312). job 마다 그 job 의 설치 목록만으로 확인한다 |
| `test-pg` | 서비스 컨테이너 헬스체크 시간 초과 |
| `dags` | Airflow 설치나 constraints URL |
| `docker-build` | 빌드 컨텍스트에서 파일이 빠짐 |

## 5. 릴리스

```zsh
git tag v0.1.0
```

```zsh
git push origin v0.1.0
```

`release` 가 `ghcr.io/<계정>/urbanstream-api:0.1.0` 과 dashboard 이미지를 올린다. 되돌리려면 GitHub → Packages 에서 그 버전을 지우고 `git push origin :refs/tags/v0.1.0`.

## 6. 되돌리기

- 워크플로 전체: `.github/workflows/` 를 지우고 push. 앱 코드에는 영향이 없다.
- 계층 표시만: `pytest.ini` 에서 `-p layers_plugin` 을 뺀다.
- push 한 비밀이 gitleaks 에 걸렸으면 키를 먼저 폐기하고 다시 발급한다. 이력 정리는 그 뒤에 따로 판단한다.
