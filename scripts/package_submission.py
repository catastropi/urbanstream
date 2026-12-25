"""제출용 ZIP 을 만든다. git 이 추적하는 파일만 담고, 담으면 안 되는 이름과 .env 의 비밀 값이 있으면 만들지 않는다.

  python scripts/package_submission.py            dist/urbanstream-<커밋>.zip
  python scripts/package_submission.py --list     담을 파일만 출력한다

커밋하지 않은 변경이 있으면 멈춘다(ZIP 내용이 어느 커밋인지 알 수 있어야 한다). 비밀 값은 출력하지 않는다.
"""
from __future__ import annotations

import argparse
import fnmatch
import subprocess
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# (파일 이름 또는 경로 패턴). .gitignore 가 이미 막지만, 실수로 추적된 파일까지 걸러낸다
EXCLUDE_NAMES = (".env", ".env.*", "*.zip", "*.tfstate", "*.tfstate.*", "*.tfvars", "*.pyc", ".DS_Store", "crash.log",
                 "HANDOFF.md", "NEXT_CHAT_PROMPT.md", "AUDIT_*.md", "GUIDE.md", "*.pem", "*.key")
EXCLUDE_DIRS = (".git", ".terraform", "__pycache__", ".idea", "dist")
ALLOW_NAMES = (".env.example",)
# .env 에서 값이 비밀인 항목. 이 값이 담을 파일 안에 있으면 멈춘다
SECRET_HINTS = ("KEY", "PASSWORD", "SECRET", "WEBHOOK")
MIN_SECRET_LEN = 8


def excluded(path: str) -> bool:
    parts = path.split("/")
    name = parts[-1]
    if name in ALLOW_NAMES:
        return False
    if any(p in EXCLUDE_DIRS for p in parts[:-1]):
        return True
    if parts[0] == "data" and name != ".gitkeep":
        return True
    return any(fnmatch.fnmatchcase(name, pat) for pat in EXCLUDE_NAMES)


def secret_values(env_text: str) -> dict[str, list[str]]:
    """{키: 비밀 값들}. 쉼표로 여러 개인 항목(API_KEYS)은 나눠서 본다."""
    out: dict[str, list[str]] = {}
    for line in env_text.splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        key, _, val = s.partition("=")
        key = key.strip()
        if not any(h in key for h in SECRET_HINTS):
            continue
        values = [v.strip() for v in val.strip().strip('"').strip("'").split(",") if len(v.strip()) >= MIN_SECRET_LEN]
        if values:
            out[key] = values
    return out


def leaks(root: Path, files: list[str], secrets: dict[str, list[str]]) -> list[str]:
    """비밀 값이 들어 있는 '파일: 키 이름' 목록."""
    found = []
    for f in files:
        data = (root / f).read_bytes()
        found += [f"{f}: {key}" for key, values in secrets.items() if any(v.encode() in data for v in values)]
    return found


def tracked(root: Path) -> list[str]:
    out = subprocess.run(["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True).stdout.decode()
    return [f for f in out.split("\0") if f]


def build(root: Path, files: list[str], out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for f in files:
            z.write(root / f, f"urbanstream/{f}")          # 실행 권한은 ZipFile.write 가 보존한다


def main(argv: list[str] | None = None, root: Path = ROOT) -> int:
    ap = argparse.ArgumentParser(description="제출용 ZIP 만들기")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--out", default=None)
    a = ap.parse_args(argv)
    git = lambda *args: subprocess.run(["git", *args], cwd=root, capture_output=True, text=True, check=True).stdout.strip()
    all_files = tracked(root)
    files = [f for f in all_files if not excluded(f)]
    if a.list:
        print("\n".join(files))
        return 0
    if git("status", "--porcelain", "--untracked-files=no"):
        print("커밋하지 않은 변경이 있습니다. 커밋한 뒤 다시 실행하세요.")
        return 1
    env = root / ".env"
    found = leaks(root, files, secret_values(env.read_text(encoding="utf-8")) if env.exists() else {})
    if found:
        print("비밀 값이 들어 있는 파일이 있어 만들지 않습니다:\n  " + "\n  ".join(found))
        return 1
    out = Path(a.out) if a.out else root / "dist" / f"urbanstream-{git('rev-parse', '--short', 'HEAD')}.zip"
    build(root, files, out)
    print(f"만듦: {out}  파일 {len(files)}개, {out.stat().st_size / 1048576:.1f} MiB, 제외 {len(all_files) - len(files)}개")
    return 0


if __name__ == "__main__":
    sys.exit(main())
