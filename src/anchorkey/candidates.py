# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
candidates.py — propose which key pairs a human should look at. It never decides.

WHAT IT IS FOR
    Paper 2 showed that no string-similarity threshold can decide whether two keys name the
    same part, so pairs go to a person. This module produces that review queue: every pair of
    keys within a small edit distance, minus the pairs the label ledger has already decided.
    Being proposed means "worth a look", nothing more.

THE RULE
    A pair is proposed when its Levenshtein distance is at most `max_distance` (default 2) and
    both keys have at least `min_length` characters (default 4). That is the rule Paper 2
    adopted: the cheapest one measured that still caught every verified typo, including
    sds011/sds1001, which a distance-1 rule misses. Short keys are excluded because at length
    3 or less almost everything is within two edits of something else.

WHY AN INDEX, AND WHY IT IS LOSSLESS
    Comparing every key with every other is n(n-1)/2 distance computations: fine for 99 keys,
    not for 100,000. The index avoids that with DELETION NEIGHBOURHOODS. For each key it stores
    every string you can get by deleting up to `max_distance` characters ("hdc1080" -> "dc1080",
    "hc1080", ..., "hdc10"). Two keys become candidates only if their neighbourhoods share a
    string, and only those pairs get the exact distance check.

    It loses nothing because of this fact: if lev(a, b) <= k, take an optimal alignment with s
    substitutions, i insertions and d deletions (s + i + d <= k). Delete from `a` the s
    substituted characters and the d characters `b` lacks; delete from `b` the same s positions
    and the i characters `a` lacks. Both sides become the same string, after s + d <= k and
    s + i <= k deletions. So every true pair shares a neighbourhood string, and the exact check
    afterwards removes the false ones. The test suite checks this against brute force.

    The cost moves from comparisons to memory: a key of length L has about C(L, k) neighbours,
    around 50 for a typical 10-character sensor code at k = 2.

DECIDED PAIRS ARE SUPPRESSED, BY CANONICAL FORM
    With a ledger, each key is first resolved to what the ledger says it is (at valid time
    `valid_at`, as recorded by `as_of`). A pair is decided when:
      * both sides resolve to the same canonical key (a recorded typo or alias), or
      * either side is `not_an_entity` (it maps to nothing, so there is nothing to merge), or
      * a `distinct_from` verdict covers the two canonical keys.
    Resolving first means one verdict covers its consequences: once `hhdc1080` is recorded as a
    typo of `hdc1080`, and `hdc1080` as distinct from `hdc1008`, the pair hhdc1080/hdc1008 is
    decided too, without a third verdict. Only key-level verdicts count here; a verdict narrowed
    to one label or one device says nothing about the keys in general.

    Two real parts (both `is_entity`) are NOT assumed distinct: a manufacturer can sell one part
    under two names (DHT22 / AM2302), so only an explicit `distinct_from` decides that.

KEYS ARE TAKEN AS GIVEN
    The index compares exactly the strings it is handed. Normalize user-typed strings first
    (`natural_key`); missing keys (None or "") are refused rather than paired with each other.
"""

from __future__ import annotations

from itertools import combinations
from typing import Iterable, Iterator

from .labels import Ledger, _coerce_utc  # one timestamp parser, shared with the ledger

__all__ = ["CandidateIndex", "candidate_pairs", "split_decided", "levenshtein"]


def levenshtein(a: str, b: str, limit: int | None = None) -> int:
    """Edit distance (insertions, deletions, substitutions; each costs 1).

    With `limit`, stops early and returns `limit + 1` once the distance must exceed `limit`.
    """
    if a == b:
        return 0
    if len(a) < len(b):
        a, b = b, a
    if limit is not None and len(a) - len(b) > limit:
        return limit + 1
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, start=1):
        cur = [i]
        for j, cb in enumerate(b, start=1):
            cur.append(min(cur[j - 1] + 1, prev[j] + 1, prev[j - 1] + (ca != cb)))
        if limit is not None and min(cur) > limit:
            return limit + 1
        prev = cur
    # A row can stay within the limit while the final cell exceeds it, so cap here too.
    return prev[-1] if limit is None else min(prev[-1], limit + 1)


def _deletions(key: str, k: int) -> set[str]:
    """Every string obtainable from `key` by deleting 0..k characters (the key included)."""
    out = {key}
    frontier = {key}
    for _ in range(k):
        nxt = set()
        for s in frontier:
            for i in range(len(s)):
                nxt.add(s[:i] + s[i + 1:])
        nxt -= out
        out |= nxt
        frontier = nxt
    return out


def _check_key(key: object) -> str:
    if not isinstance(key, str) or not key:
        raise ValueError(f"keys must be non-empty strings (missing keys are never paired), got {key!r}")
    return key


class CandidateIndex:
    """A deletion-neighbourhood index over keys. Add keys, then ask for pairs.

    `add()` returns only the pairs the new key creates, which is the ongoing review cost when
    new keys arrive: the queue grows by those pairs, not by a re-scan of everything.
    """

    def __init__(self, max_distance: int = 2, min_length: int = 4):
        if max_distance < 0 or min_length < 0:
            raise ValueError("max_distance and min_length must be >= 0")
        self.max_distance = max_distance
        self.min_length = min_length
        self._keys: set[str] = set()
        self._buckets: dict[str, set[str]] = {}
        self._pairs: set[tuple[str, str]] = set()

    def __len__(self) -> int:
        return len(self._keys)

    def __contains__(self, key: object) -> bool:
        return key in self._keys

    def add(self, key: str) -> list[tuple[str, str]]:
        """Index `key` and return the new candidate pairs it forms, sorted."""
        key = _check_key(key)
        if key in self._keys:
            return []
        self._keys.add(key)
        if len(key) < self.min_length:
            return []          # too short to be proposed; kept so `in` and len() stay honest
        neighbours = _deletions(key, self.max_distance)
        seen: set[str] = set()
        for variant in neighbours:
            seen |= self._buckets.get(variant, set())
        new = []
        for other in seen:
            if levenshtein(key, other, self.max_distance) <= self.max_distance:
                pair = (key, other) if key < other else (other, key)
                self._pairs.add(pair)
                new.append(pair)
        for variant in neighbours:
            self._buckets.setdefault(variant, set()).add(key)
        return sorted(new)

    def add_many(self, keys: Iterable[str]) -> None:
        for k in keys:
            self.add(k)

    def pairs(self) -> list[tuple[str, str]]:
        """Every candidate pair, each as (smaller, larger), sorted."""
        return sorted(self._pairs)


def candidate_pairs(keys: Iterable[str], *, max_distance: int = 2, min_length: int = 4,
                    ledger: Ledger | None = None, as_of=None, valid_at=None) -> list[tuple[str, str]]:
    """The review queue: candidate pairs over `keys`, minus pairs the ledger has decided.

    Without a ledger, every candidate pair is returned. With one, `as_of` and `valid_at` are
    both required (see labels.py: transaction time and valid time are different questions).
    """
    index = CandidateIndex(max_distance, min_length)
    index.add_many(keys)
    pairs = index.pairs()
    if ledger is None:
        if as_of is not None or valid_at is not None:
            raise ValueError("as_of / valid_at only mean something with a ledger")
        return pairs
    open_pairs, _ = split_decided(pairs, ledger, as_of=as_of, valid_at=valid_at)
    return open_pairs


def _distinct_set(ledger: Ledger, as_of, valid_at) -> dict[frozenset, int]:
    at = _coerce_utc(valid_at, "valid_at")
    out: dict[frozenset, int] = {}
    for e in ledger.view(as_of=as_of):
        if e.action == "distinct_from" and e.label is None and e.entity_id is None and e.covers(at):
            out[frozenset((e.key, e.other))] = e.seq
    return out


def split_decided(pairs: Iterable[tuple[str, str]], ledger: Ledger, *, as_of, valid_at
                  ) -> tuple[list[tuple[str, str]], dict[tuple[str, str], tuple[str, tuple[int, ...]]]]:
    """Split pairs into (still open, decided). `decided` maps each pair to (why, ledger seqs),
    so the suppression can be audited back to the verdicts that caused it."""
    if as_of is None or valid_at is None:
        raise ValueError("as_of and valid_at are both required when a ledger is given")
    distinct = _distinct_set(ledger, as_of, valid_at)
    cache: dict[str, tuple[str | None, str | None, tuple[int, ...]]] = {}

    def resolved(key: str):
        """(canonical, action, seqs). Unresolved keys stand for themselves."""
        if key not in cache:
            e = ledger.resolve(key, valid_at=valid_at, as_of=as_of)
            if e is None:
                cache[key] = (key, None, ())
            elif e.action == "same_as":
                cache[key] = (e.canonical, e.action, (e.seq,))
            elif e.action == "not_an_entity":
                cache[key] = (None, e.action, (e.seq,))
            else:
                cache[key] = (key, e.action, (e.seq,))
        return cache[key]

    open_pairs: list[tuple[str, str]] = []
    decided: dict[tuple[str, str], tuple[str, tuple[int, ...]]] = {}
    for a, b in pairs:
        ca, act_a, sa = resolved(a)
        cb, act_b, sb = resolved(b)
        if act_a == "not_an_entity" or act_b == "not_an_entity":
            decided[(a, b)] = ("not_an_entity", tuple(sorted({*sa, *sb})))
        elif ca == cb:
            decided[(a, b)] = ("same", tuple(sorted({*sa, *sb})))
        elif frozenset((ca, cb)) in distinct:
            decided[(a, b)] = ("distinct", tuple(sorted({*sa, *sb, distinct[frozenset((ca, cb))]})))
        else:
            open_pairs.append((a, b))
    return open_pairs, decided


def _brute_force(keys: Iterable[str], max_distance: int = 2, min_length: int = 4) -> Iterator[tuple[str, str]]:
    """The O(n^2) definition the index must match exactly. Used by the tests."""
    for a, b in combinations(sorted(set(keys)), 2):
        if min(len(a), len(b)) >= min_length and levenshtein(a, b) <= max_distance:
            yield (a, b)
