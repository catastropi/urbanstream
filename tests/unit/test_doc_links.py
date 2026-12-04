"""문서 사이의 연결이 끊기지 않았는지 본다 (ADR-0018 4장).

1. 추적되는 파일에 적힌 `docs/...` 경로와 마크다운 상대 링크가 실제로 있는지
2. 코드·문서의 `D-123` 같은 번호가 docs/incidents.md 나 docs/limitations.md 에 있는지
3. ADR 파일 이름의 번호와 첫 줄 제목의 번호가 같은지

검사 대상 파일은 scripts/doc_traces.py 와 같다(git 추적 텍스트, 적용된 마이그레이션 제외).
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import doc_traces as DT  # noqa: E402

DOC_PATH = re.compile(r"(?<![\w/.-])docs/[\w./-]*[\w/]")
MD_LINK = re.compile(r"\]\(([^)\s]+)\)")
D_REF = re.compile(r"(?<![\w-])D-[0-9]{1,3}(?![0-9])")

# 아직 없지만 도구가 만들 경로(성능 측정 보고서)
GENERATED = ("docs/performance",)
# 경로가 아니라 무시 패턴을 적는 파일
NOT_LINKS = {".gitignore"}
# 테스트가 가짜 저장소 안에 만드는 경로
FAKE_IN_TESTS = {
    "tests/unit/test_ci_checks.py", "tests/unit/test_ci_tools.py", "tests/unit/test_doc_traces.py",
    "tests/unit/test_test_inventory.py", "tests/unit/test_measure_tools.py", "tests/unit/test_doc_links.py",
}


def _files() -> list[str]:
    return [f for f in DT.candidate_files(ROOT) if (ROOT / f).is_file()]


def _text(f: str) -> str:
    try:
        return (ROOT / f).read_text(encoding="utf-8")
    except (UnicodeDecodeError, OSError):
        return ""


def _exists(rel: str) -> bool:
    rel = rel.rstrip(".")
    return rel.startswith(GENERATED) or (ROOT / rel).exists()


def test_docs_paths_written_in_files_exist():
    broken = []
    for f in _files():
        if f in FAKE_IN_TESTS or f in NOT_LINKS:
            continue
        for m in DOC_PATH.finditer(_text(f)):
            rel = m.group(0)
            if "*" in rel or "<" in rel:
                continue
            if not _exists(rel):
                broken.append(f"{f}: {rel}")
    assert broken == [], "없는 문서 경로:\n  " + "\n  ".join(broken)


def test_relative_markdown_links_resolve():
    broken = []
    for f in _files():
        if not f.endswith(".md"):
            continue
        base = (ROOT / f).parent
        for m in MD_LINK.finditer(_text(f)):
            target = m.group(1).split("#", 1)[0]
            if not target or re.match(r"^[a-z]+:", target):
                continue
            if not (base / target).exists():
                broken.append(f"{f}: {m.group(1)}")
    assert broken == [], "끊긴 링크:\n  " + "\n  ".join(broken)


def test_every_d_number_is_defined_in_incidents_or_limitations():
    defined = set(D_REF.findall(_text("docs/incidents.md") + _text("docs/limitations.md")))
    missing = []
    for f in _files():
        if f in FAKE_IN_TESTS:
            continue
        for ref in sorted(set(D_REF.findall(_text(f))) - defined):
            missing.append(f"{f}: {ref}")
    assert missing == [], ("incidents.md·limitations.md 에 없는 번호. 번호를 지우거나 두 문서 중 하나에 항목을 더한다:\n  "
                           + "\n  ".join(missing))


def test_adr_file_number_matches_its_title():
    bad = []
    for p in sorted((ROOT / "docs" / "adr").glob("*.md")):
        num = p.name[:4]
        first = p.read_text(encoding="utf-8").splitlines()[0]
        if not first.startswith(f"# ADR-{num}"):
            bad.append(f"{p.name}: {first}")
    assert bad == []


def test_patterns_find_paths_links_and_numbers():
    assert DOC_PATH.findall("see docs/runbooks/recovery.md, and `docs/adr/`.") == ["docs/runbooks/recovery.md", "docs/adr/"]
    assert MD_LINK.findall("[a](runbooks/x.md#s) [b](https://x.y)") == ["runbooks/x.md#s", "https://x.y"]
    assert D_REF.findall("D-255, (D-9) ADR-0010 D8-2 D-1000 XD-12") == ["D-255", "D-9"]
