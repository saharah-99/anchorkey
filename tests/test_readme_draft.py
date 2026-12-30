# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
Guards for a held README draft (README.next.md, gitignored while it waits for its release).

A draft of a tracked file is dangerous: copied over the live file at release, it silently reverts
whatever changed in the live file meanwhile (this happened to this repository's README twice).
So the draft records the SHA-256 of the README.md it was written against, and a test fails as soon
as README.md no longer matches: merge the live changes into the draft first, then update the
recorded hash. Another checks that every link is a full one
(PyPI shows the README too) and that every repository file it names exists.

And one guard runs on every checkout, draft or not: the live README.md must never carry the
draft's internal header, so promoting the draft cannot leak release notes into the public page.
"""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DRAFT = ROOT / "README.next.md"
needs_draft = pytest.mark.skipif(not DRAFT.is_file(), reason="no held README draft in this checkout")


@needs_draft
def test_live_readme_has_not_changed_under_the_draft():
    m = re.search(r"base-readme-sha256:\s*([0-9a-f]{64})", DRAFT.read_text(encoding="utf-8"))
    assert m, "the draft must record base-readme-sha256"
    live = hashlib.sha256((ROOT / "README.md").read_bytes()).hexdigest()
    assert live == m.group(1), ("README.md changed since the draft was written: merge those changes "
                                "into README.next.md by hand, then update base-readme-sha256")


@needs_draft
def test_every_linked_repository_file_exists():
    text = DRAFT.read_text(encoding="utf-8")
    links = set(re.findall(r"\]\(([^)#\s]+)\)", text))
    relative = sorted(l for l in links if "://" not in l)
    assert not relative, f"PyPI shows the README without the repository, so these would be dead there: {relative}"
    ours = re.compile(r"https://(?:github\.com/saharah-99/anchorkey/(?:blob|tree)|raw\.githubusercontent\.com/saharah-99/anchorkey)/main/(.+)")
    paths = {m.group(1) for l in links if (m := ours.fullmatch(l))}
    assert paths, "the draft links to no file of this repository: has the link pattern changed?"
    missing = sorted(p for p in paths if not (ROOT / p).exists())
    assert not missing, f"README.next.md links to files that do not exist: {missing}"


@pytest.mark.parametrize("marker", ["base-readme-sha256", "HELD DRAFT", "repos/AGENTS.md", "staged-copy"])
def test_the_live_readme_carries_no_draft_header(marker):
    assert marker not in (ROOT / "README.md").read_text(encoding="utf-8"), (
        f"README.md contains {marker!r}: the draft's internal header was promoted with it; delete it")
