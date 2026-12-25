"""로컬 스택의 내부 비밀(DB·Airflow·API)을 새로 만든다. 외부 API 키와 웹훅 URL, KAFKA_CLUSTER_ID 는 바꾸지 않는다.

  python scripts/rotate_secrets.py                      바꿀 항목만 보여 준다
  python scripts/rotate_secrets.py --apply              새 값을 만들어 적용한다
  python scripts/rotate_secrets.py --restore <백업파일>  백업해 둔 .env 의 값으로 되돌려 다시 적용한다

순서: .env 백업(~/urbanstream-private/) → Postgres 관리자 비밀번호 변경 → .env 교체 → 역할 비밀번호(db_bootstrap)
→ 실행 중인 컨테이너 다시 만들기 → Airflow 관리자 비밀번호 변경. postgres 컨테이너가 켜져 있어야 한다. 값은 출력하지 않는다.
Fernet 키는 Airflow 에 암호화해 저장한 connection·variable 이 있으면 바꾸지 않는다(바꾸면 못 읽는다).
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from stack_env import GENERATORS, _append_dashboard_key  # noqa: E402

ROTATE = ("POSTGRES_PASSWORD", "AIRFLOW_DB_PASSWORD", "GOLD_LOADER_PASSWORD", "AIRFLOW_FERNET_KEY", "AIRFLOW_JWT_SECRET",
          "AIRFLOW_ADMIN_PASSWORD", "API_DB_PASSWORD", "API_KEYS", "DASHBOARD_API_KEY")
PG = "urbanstream-postgres"
SCHEDULER = "urbanstream-airflow-scheduler"
PROFILES = "core,streaming,silver,airflow,monitor,collector,api,dashboard"
# 바꾸는 비밀을 환경변수로 받는 서비스만 다시 만든다 (다른 컨테이너의 상태 때문에 멈추지 않게)
SECRET_SERVICES = ("postgres", "airflow-scheduler", "airflow-apiserver", "airflow-dag-processor", "monitor", "api", "dashboard")


def read_env(text: str) -> dict[str, str]:
    out = {}
    for line in text.splitlines():
        s = line.strip()
        if s and not s.startswith("#") and "=" in s:
            k, _, v = s.partition("=")
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def replace_values(text: str, values: dict[str, str]) -> str:
    """.env 에서 values 의 줄만 바꾼다. 다른 줄은 그대로 둔다. 없는 키는 더하지 않는다."""
    lines = text.split("\n")
    for i, line in enumerate(lines):
        s = line.strip()
        key = s.partition("=")[0].strip()
        if s and not s.startswith("#") and "=" in s and key in values:
            lines[i] = f"{key}={values[key]}"
    _append_dashboard_key(lines)
    return "\n".join(lines)


def new_values(current: dict[str, str], *, keep_fernet: bool) -> dict[str, str]:
    return {k: GENERATORS[k]() for k in ROTATE if k in current and not (keep_fernet and k == "AIRFLOW_FERNET_KEY")}


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


Run = Callable[..., subprocess.CompletedProcess]


def psql(run: Run, env: dict[str, str], db: str, sql: str) -> str:
    """컨테이너 안 psql(로컬 소켓). SQL 은 표준 입력으로 보내 프로세스 목록에 비밀 값이 남지 않게 한다."""
    r = run(["docker", "exec", "-i", PG, "psql", "-U", env.get("POSTGRES_USER", "urbanstream"), "-d", db, "-v", "ON_ERROR_STOP=1", "-tA"],
            input=sql, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"psql 실패(db={db}). postgres 컨테이너가 켜져 있는지 확인하세요")
    return r.stdout.strip()


def has_airflow_secrets(run: Run, env: dict[str, str]) -> bool:
    if psql(run, env, "postgres", "SELECT 1 FROM pg_database WHERE datname='airflow';") != "1":
        return False
    n = psql(run, env, "airflow", "SELECT (SELECT count(*) FROM connection WHERE is_encrypted OR is_extra_encrypted)"
                                  " + (SELECT count(*) FROM variable WHERE is_encrypted);")
    return n != "0"


def running_services(run: Run) -> list[str]:
    r = run(["docker", "compose", "ps", "--services", "--status", "running"], cwd=str(ROOT), capture_output=True, text=True,
            env={**os.environ, "COMPOSE_PROFILES": PROFILES})
    if r.returncode != 0:
        raise RuntimeError("docker compose ps 실패")
    return r.stdout.split()


def apply(env_path: Path, values: dict[str, str], *, run: Run = subprocess.run, python: str = sys.executable,
          sleep: Callable[[float], None] = time.sleep) -> None:
    text = env_path.read_text(encoding="utf-8")
    old = read_env(text)
    services = running_services(run)
    if "postgres" not in services:
        raise RuntimeError("postgres 컨테이너가 켜져 있어야 합니다 (scripts/stack.sh up)")
    user = old.get("POSTGRES_USER", "urbanstream")
    psql(run, old, "postgres", f'ALTER ROLE "{user}" PASSWORD {sql_literal(values["POSTGRES_PASSWORD"])};')
    tmp = env_path.with_name(env_path.name + ".tmp")
    tmp.write_text(replace_values(text, values), encoding="utf-8")
    os.chmod(tmp, 0o600)
    tmp.replace(env_path)
    # 자식 프로세스가 셸에 남은 옛 값을 쓰지 않게 뺀다
    clean = {k: v for k, v in os.environ.items() if k not in ROTATE}
    boot = [python, "scripts/db_bootstrap.py"]
    if psql(run, old, "postgres", "SELECT 1 FROM pg_database WHERE datname='airflow';") != "1":
        boot.append("--api")
    if run(boot, cwd=str(ROOT), env=clean).returncode != 0:
        raise RuntimeError("역할 비밀번호 설정(db_bootstrap) 실패")
    if run(["docker", "compose", "up", "-d", "--no-build", "--wait", *[s for s in services if s in SECRET_SERVICES]], cwd=str(ROOT),
           env={**clean, "COMPOSE_PROFILES": PROFILES}).returncode != 0:
        raise RuntimeError("컨테이너 다시 만들기 실패 (docker compose ps 로 확인)")
    if "airflow-scheduler" in services:
        now = read_env(env_path.read_text(encoding="utf-8"))
        script = 'airflow users reset-password --username "$AIRFLOW_ADMIN_USER" --password "$AIRFLOW_ADMIN_PASSWORD"'
        for _ in range(5):
            if run(["docker", "exec", SCHEDULER, "sh", "-c", script], capture_output=True, text=True).returncode == 0:
                break
            sleep(10)
        else:
            raise RuntimeError(f"Airflow 관리자 비밀번호 변경 실패 (계정 {now.get('AIRFLOW_ADMIN_USER', 'admin')})")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="내부 비밀 다시 만들기")
    ap.add_argument("--env", default=str(ROOT / ".env"))
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--restore", default=None)
    a = ap.parse_args(argv)
    env_path = Path(a.env)
    if not env_path.exists():
        print(f".env 가 없습니다: {env_path}")
        return 2
    current = read_env(env_path.read_text(encoding="utf-8"))
    if not (a.apply or a.restore):
        print("바꿀 항목: " + ", ".join(k for k in ROTATE if k in current) + "\n적용하려면 --apply")
        return 0
    try:
        if a.restore:
            saved = read_env(Path(a.restore).expanduser().read_text(encoding="utf-8"))
            values = {k: saved[k] for k in ROTATE if k in saved}
        else:
            keep = has_airflow_secrets(subprocess.run, current)
            values = new_values(current, keep_fernet=keep)
            if keep:
                print("Airflow 에 암호화한 값이 있어 AIRFLOW_FERNET_KEY 는 그대로 둡니다")
        backup = Path.home() / "urbanstream-private" / f"env-backup-{time.strftime('%Y%m%d-%H%M%S')}"
        backup.parent.mkdir(parents=True, exist_ok=True)
        backup.write_text(env_path.read_text(encoding="utf-8"), encoding="utf-8")
        os.chmod(backup, 0o600)
        print(f"백업: {backup}")
        apply(env_path, values)
    except RuntimeError as e:
        print(f"멈춤: {e}\n되돌리기: python scripts/rotate_secrets.py --restore <위 백업 파일>")
        return 1
    print("바꿈: " + ", ".join(values) + "\n확인: scripts/stack.sh check")
    return 0


if __name__ == "__main__":
    sys.exit(main())
