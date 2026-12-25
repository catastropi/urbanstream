"""제출 ZIP(scripts/package_submission.py)과 내부 비밀 재생성(scripts/rotate_secrets.py)."""
from __future__ import annotations

import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import package_submission as P  # noqa: E402
import rotate_secrets as R  # noqa: E402


@pytest.mark.parametrize("path,out", [
    (".env", True), (".env.bak", True), (".env.example", False), ("data/bronze/x.parquet", True), ("data/.gitkeep", False),
    ("infra/terraform/.terraform/a", True), ("infra/terraform/terraform.tfstate", True), ("infra/terraform/x.tfvars.example", False),
    ("HANDOFF.md", True), ("a/b.zip", True), ("scripts/stack.sh", False), ("src/urbanstream/dq/engine.py", False),
])
def test_excluded_names(path, out):
    assert P.excluded(path) is out


def _repo(tmp_path: Path, files: dict[str, str]) -> Path:
    for name, text in files.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text)
    for args in (["init", "-q"], ["add", "-f", *files], ["-c", "user.email=t@t", "-c", "user.name=t", "commit", "-qm", "x"]):
        subprocess.run(["git", *args], cwd=tmp_path, check=True)
    return tmp_path


def test_zip_holds_tracked_files_without_excluded_ones(tmp_path):
    root = _repo(tmp_path, {"README.md": "hi", ".env.bak": "x", ".env.example": "API_KEYS=\n"})
    (root / "untracked.txt").write_text("no")
    assert P.main(["--out", str(root / "o.zip")], root) == 0
    assert sorted(zipfile.ZipFile(root / "o.zip").namelist()) == ["urbanstream/.env.example", "urbanstream/README.md"]


def test_zip_refuses_a_secret_value_and_a_dirty_tree_without_printing_the_value(tmp_path, capsys):
    root = _repo(tmp_path, {"a.py": "KEY = 'topsecretvalue1'\n"})
    (root / ".env").write_text("SEOUL_API_KEY=topsecretvalue1\n")
    assert P.main(["--out", str(root / "o.zip")], root) == 1
    out = capsys.readouterr().out
    assert "a.py: SEOUL_API_KEY" in out and "topsecretvalue1" not in out and not (root / "o.zip").exists()
    (root / "a.py").write_text("changed")
    assert P.main(["--out", str(root / "o.zip")], root) == 1
    assert "커밋하지 않은" in capsys.readouterr().out


def test_new_values_replace_only_internal_secrets_and_keep_dashboard_key_usable():
    text = "SEOUL_API_KEY=ext\n# POSTGRES_PASSWORD=comment\n" + "".join(f"{k}=old-{k}\n" for k in R.ROTATE) + "KAFKA_CLUSTER_ID=c\n"
    values = R.new_values(R.read_env(text), keep_fernet=True)
    assert set(values) == set(R.ROTATE) - {"AIRFLOW_FERNET_KEY"}
    after = R.read_env(R.replace_values(text, values))
    assert after["SEOUL_API_KEY"] == "ext" and after["KAFKA_CLUSTER_ID"] == "c" and after["AIRFLOW_FERNET_KEY"] == "old-AIRFLOW_FERNET_KEY"
    assert all(after[k] != f"old-{k}" for k in values)
    assert after["DASHBOARD_API_KEY"] in after["API_KEYS"].split(",")
    assert "# POSTGRES_PASSWORD=comment" in R.replace_values(text, values)


def test_apply_order_and_secrets_stay_out_of_command_lines(tmp_path):
    env = tmp_path / ".env"
    env.write_text("POSTGRES_USER=urbanstream\nPOSTGRES_PASSWORD=old\nAIRFLOW_ADMIN_USER=admin\n")
    calls = []

    def run(cmd, **kw):
        calls.append((cmd, kw.get("input")))
        out = "postgres\nairflow-scheduler\nspark-bronze\n" if "ps" in cmd else "1" if "datname" in (kw.get("input") or "") else ""
        return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")

    R.apply(env, {"POSTGRES_PASSWORD": "brand-new-secret"}, run=run, python="py")
    assert all("brand-new-secret" not in " ".join(cmd) for cmd, _ in calls)
    steps = [("alter" if "ALTER ROLE" in (i or "") else "boot" if cmd[0] == "py" else "up" if "up" in cmd
              else "airflow" if cmd[:2] == ["docker", "exec"] and R.SCHEDULER in cmd else None) for cmd, i in calls]
    assert [s for s in steps if s] == ["alter", "boot", "up", "airflow"]
    assert R.read_env(env.read_text())["POSTGRES_PASSWORD"] == "brand-new-secret"
    up = next(cmd for cmd, _ in calls if "up" in cmd)
    assert "airflow-scheduler" in up and "spark-bronze" not in up


def test_apply_changes_nothing_when_postgres_is_down(tmp_path):
    env = tmp_path / ".env"
    env.write_text("POSTGRES_PASSWORD=old\n")
    run = lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
    with pytest.raises(RuntimeError, match="postgres"):
        R.apply(env, {"POSTGRES_PASSWORD": "new"}, run=run)
    assert env.read_text() == "POSTGRES_PASSWORD=old\n"
