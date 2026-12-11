# anchorkey: research/educational reference implementation for a technical paper series.
# Provided as-is under Apache-2.0 (no warranty); a personal learning project, not a commercial product.
"""
Guard for a held README draft (README.next.md, gitignored while it waits for its release).

A draft of a tracked file is dangerous: copied over the live file at release, it silently reverts
whatever changed in the live file meanwhile (this happened to this repository's README twice).
So the draft records the SHA-256 of the README.md it was written against, and this test fails as
soon as README.md no longer matches: merge the live changes into the draft first, then update the
recorded hash. It also checks that every repository file the draft links to exists.

Skipped when no draft is present, which is the normal state of a clean checkout.
"""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DRAFT = ROOT / "README.next.md"

pytestmark = pytest.mark.skipif(not DRAFT.is_file(), reason="no held README draft in this checkout")


def test_live_readme_has_not_changed_under_the_draft():
    m = re.search(r"base-readme-sha256:\s*([0-9a-f]{64})", DRAFT.read_text(encoding="utf-8"))
    assert m, "the draft must record base-readme-sha256"
    live = hashlib.sha256((ROOT / "README.md").read_bytes()).hexdigest()
    assert live == m.group(1), ("README.md changed since the draft was written: merge those changes "
                                "into README.next.md by hand, then update base-readme-sha256")


def test_every_linked_repository_file_exists():
    text = DRAFT.read_text(encoding="utf-8")
    links = {l for l in re.findall(r"\]\(([^)#\s]+)\)", text) if "://" not in l}
    missing = sorted(l for l in links if not (ROOT / l).exists())
    assert not missing, f"README.next.md links to files that do not exist: {missing}"
