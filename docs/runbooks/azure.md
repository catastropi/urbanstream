# Azure 에 서빙 계층 올리기와 지우기

Azure VM 한 대에 PostgreSQL, API, 대시보드만 올려 시연하고 바로 지우는 절차다. 11-12 에 처음 만들어 5일 가동했고, 11-17 에 지운 뒤 같은 코드로 다시 만들고 다시 지웠다. 증거는 [evidence/azure](../evidence/azure/README.md), 결정 근거는 [ADR-0014](../adr/0014-azure-evidence-deploy.md).

구독 ID, 키, `.env`, `terraform.tfvars`, tfstate, 내 공인 IP 는 메신저나 git 에 붙이지 않는다.

## 0. 하는 일과 하지 않는 일

- 하는 일: VM 1대(Korea Central, `Standard_B2s_v2`)와 네트워크·NSG(SSH 는 내 IP 만)를 Terraform 으로 만들고, `scripts/cloud.sh up` 이 소스와 마트 스냅샷을 올려 `postgres`·`api`·`dashboard` 를 켠다. 접속은 SSH 터널로만 한다(공개하지 않는다).
- 하지 않는 일: Kafka, Spark, Airflow, monitor, 수집기는 올리지 않는다. 그래서 VM 에 외부 API 키가 없고, 대시보드는 스냅샷 시각의 값을 '오래됨' 으로 보여 준다. 정상이다.
- 비용: 켜 두면 하루 약 ₩3.5K 다(11-12~11-17 실측, 5일 ₩17,587.77). 시연이 끝나면 바로 지운다(stop 이 아니라 destroy).
- 처음이면 포털의 비용 관리 → 예산에서 월 예산과 50%·80% 경보를 먼저 만든다.

## 1. 순서

1. (Mac) 스냅샷 파일과 내 공인 IP 확인
2. (Cloud Shell) 파일 올리기, `terraform apply`
3. (Mac) `cloud.sh up`
4. (Mac) `cloud.sh tunnel` 로 시연
5. (Cloud Shell) `terraform destroy`, `az group exists` 가 `false` 인지 확인
6. 비용 확인

Terraform 은 포털의 Cloud Shell 에서 돌린다. Mac 의 `az` 는 학교 계정 MFA 때문에 `AADSTS50076` 으로 막힌다(D-252). Cloud Shell 은 포털에서 이미 로그인된 상태라 막히지 않는다.

리소스 그룹 이름은 `<name_prefix>-rg` 다. 기본값은 `urbanstream-azure-rg` 이고, 아래 명령도 이 이름을 쓴다. 증거 캡처(11-12~11-17)에 보이는 이름은 그때의 접두사다.

## 2. 준비 (Mac)

스냅샷 파일이 있어야 `up` 이 돈다. `data/` 는 git 에 없으니 지우지 않는다.

```zsh
ls -1t data/cloud/snapshot_*.sql.gz | head -1
```

더 최근 데이터로 시연하려면 Mac 스택을 켜고([mac-on-off.md](mac-on-off.md)) 마트가 최신인지 본 뒤 새 스냅샷을 만든다.

```zsh
scripts/cloud.sh dump
```

내 현재 공인 IP 를 확인한다(어디에도 붙이지 않는다).

```zsh
curl -s https://ifconfig.me
```

`infra/terraform/terraform.tfvars` 의 `allowed_ssh_cidr` 가 위 IP 의 `/32` 인지 본다. 장소나 네트워크가 바뀌면 달라진다. 처음이면 `terraform.tfvars.example` 을 복사해 만든다(git 에 올리지 않는 파일).

```zsh
grep allowed_ssh_cidr infra/terraform/terraform.tfvars
```

## 3. 인프라 만들기 (Cloud Shell)

1. 포털(`portal.azure.com`) 오른쪽 위 `>_` → Bash. 프롬프트가 `이름@Azure:~$` 모양이면 맞다.
2. `Manage files` → `Upload` 로 올린다.
   - `infra/terraform/` 의 `main.tf`, `variables.tf`, `outputs.tf`, `versions.tf`, `cloud-init.yaml.tftpl`, `terraform.tfvars`
   - SSH 공개키 `~/.ssh/urbanstream_azure.pub` (`.pub` 로 끝나는 것만. 개인키는 절대 올리지 않는다)
   - 올리지 않는 것: `terraform.tfstate`, `terraform.tfstate.backup`
3. 공개키를 제 위치로 옮긴다(`main.tf` 가 `~/.ssh/urbanstream_azure.pub` 를 읽는다).

```
mkdir -p ~/.ssh
```

```
mv ~/urbanstream_azure.pub ~/.ssh/urbanstream_azure.pub
```

4. 같은 이름의 리소스 그룹이 이미 있는지 먼저 본다. `true` 면 apply 하지 않는다(state 와 현실이 달라 충돌한다, D-251).

```
az group exists --name urbanstream-azure-rg
```

5. 초기화, 계획, 적용.

```
terraform init
```

```
terraform plan
```

빈 상태에서 `8 to add` 가 나와야 한다.

```
terraform apply
```

중간에 `yes`. 마지막에 `Apply complete! Resources: 8 added` 와 `public_ip` 가 나온다. 캡처할 때 `public_ip` 줄과 `plan` 의 `source_address_prefix` 줄은 검은 박스로 가린다. 공인 IP 는 `terraform output public_ip` 로 다시 볼 수 있다.

## 4. 서비스 올리기 (Mac)

Mac 에는 이번 배포의 state 가 없으므로 접속 정보를 환경 변수로 준다.

```zsh
export CLOUD_HOST=<공인 IP> CLOUD_USER=azureuser CLOUD_RG=urbanstream-azure-rg
```

```zsh
scripts/cloud.sh up
```

VM 의 cloud-init(Docker 설치)이 끝나길 최대 약 5분 기다린 뒤, 소스(`.gitignore` 에 걸린 `.env`·`data/`·state·tfvars 는 빼고)와 스냅샷을 보낸다. VM 에서 새 비밀로 `.env` 를 만들고, 빈 DB 에 마이그레이션을 적용하고, 스냅샷을 한 트랜잭션으로 복원한 뒤 이미지를 빌드해 켠다. 첫 실행은 몇 분 걸린다. 끝에 `/health` ok, `/ready` ok, `pipeline overall` 이 나온다.

```zsh
scripts/cloud.sh ps
```

`postgres`·`api`·`dashboard` 가 `healthy` 여야 한다.

```zsh
scripts/cloud.sh tunnel
```

끝낼 때 Ctrl+C. API 는 http://127.0.0.1:18010/docs, 대시보드는 http://127.0.0.1:18501 (Mac 로컬 스택의 8010·8501 과 겹치지 않게). VM 의 메모리·CPU 는 `scripts/cloud.sh ssh docker stats --no-stream`.

## 5. 지우기 (비용이 나가니 바로)

1. 터널 터미널에서 Ctrl+C.
2. Cloud Shell 에서 지운다(`yes`). `Destroy complete! Resources: 8 destroyed.` 를 확인한다.

```
terraform destroy
```

3. `false` 가 나와야 한다.

```
az group exists --name urbanstream-azure-rg
```

4. Mac 의 환경 변수를 지운다(옛 IP 를 가리키지 않게).

```zsh
unset CLOUD_HOST CLOUD_USER CLOUD_RG
```

5. 이틀쯤 뒤 포털 비용 분석(리소스 그룹 필터)에서 일별 비용이 0 인지 본다.

`scripts/cloud.sh destroy` 는 `CLOUD_RG` 가 있으면 포털에서 지우라고 안내만 한다. 정식 절차는 위의 `terraform destroy` 다. Cloud Shell 에 state 가 없으면 `az group delete --name urbanstream-azure-rg --yes` 로 지운다.

## 6. 막혔을 때

| 증상 | 원인 | 할 일 |
|---|---|---|
| Mac 에서 `az`·`terraform` 이 `AADSTS50076` | 학교 계정 MFA | Cloud Shell 에서 한다. Mac 에서 `az login` 을 반복하지 않는다 |
| 리소스가 있는데 `plan` 이 `8 to add` | 그 자리에 state 가 없다(D-251) | apply 하지 않는다. 리소스 그룹을 지우고 다시 만들거나 state 가 있는 곳에서 한다 |
| `plan`: `no file exists at ...urbanstream_azure.pub` | 공개키가 Cloud Shell 에 없다 | 3절 2~3번 |
| `init`: `empty directory` | `.tf` 파일을 올리지 않았다 | 3절 2번 |
| `cloud.sh up`: `ssh: connect ... Operation timed out` 반복 | NSG 가 지금 IP 를 막는다(허용 IP 는 tfvars 의 하나뿐) | 2절로 IP 를 비교하고 Cloud Shell 의 `terraform.tfvars` 를 고쳐 `terraform apply`(NSG 규칙 하나만 바뀐다). 그 뒤 `up` |
| `cloud.sh up`: "VM 준비를 확인하지 못했습니다" | IP 가 막혔거나 cloud-init 실패 | 위 줄, 또는 `scripts/cloud.sh ssh sudo cat /var/log/cloud-init-output.log` |
| `cloud.sh up`: "전송 목록에 비밀/상태 파일이 섞여 있어 중단" | `.gitignore` 에 걸리지 않은 `.env*`·`*.tfstate`·`*.tfvars`·`data/` 가 있다 | `.gitignore` 를 고친다. 우회하지 않는다 |
| `cloud.sh up`: "스냅샷이 없습니다" | `data/cloud/snapshot_*.sql.gz` 가 없다 | `scripts/cloud.sh dump`(Mac 스택이 켜져 있어야 한다) |
| 복원 단계 오류 | pg_dump 와 psql 버전, 외래 키 | 한 트랜잭션이라 데이터는 비어 있다. 오류 문구로 원인을 찾는다 |
| Swagger 에서 `/v1/...` 가 401 | `X-API-Key` 가 필요하다(`/health`·`/ready`·`/docs` 만 인증 없음) | Authorize 에 키를 넣는다. 키가 보이는 화면은 캡처하지 않는다 |
| 대시보드에 '오래됨'·'중단' | 수집을 올리지 않았다. 스냅샷 시각의 값이다 | 정상 |
| 터널 "address already in use" | 이전 터널이 살아 있다 | 이전 탭에서 Ctrl+C |

## 7. 알아 둘 것

- state 를 원격에 두지 않는다(D-251). apply 직후 Cloud Shell 의 `terraform.tfstate` 를 안전한 곳에 받아 두거나 원격 backend 를 쓰는 것을 검토한다.
- 다시 만드는 데 걸린 시간은 재지 않았다. VM 생성, cloud-init, 이미지 빌드를 합쳐 수십 분으로 잡는다.
- VM 에는 외부 API 키가 없다. 수집까지 올리려면 키를 VM 에 넣는 방법부터 다시 설계한다([limitations.md](../limitations.md) 'CI 와 배포').
