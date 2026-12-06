# Changelog

All notable changes to anchorkey. Versions follow [Semantic Versioning](https://semver.org/);
while the version is 0.x, a minor release may contain breaking changes, and they are listed first.

## Unreleased (0.3.0)

### Breaking: missing input now has no key (NULL semantics)
- `natural_key(name)` returns **`None`** when nothing identity-bearing survives normalization
  (an empty string, whitespace only, separators only such as `"---"`, invisible characters only).
  It used to return the placeholder `"unknown"`, which made an empty cell collide with a real
  observed label `"Unknown"`. The literal `"Unknown"` still keys as `"unknown"`.
- `same_entity(a, b)` returns **`False`** when either input is missing, including when both are,
  the way SQL's `NULL = NULL` is not true. It used to return `True` for pairs such as
  `("", "   ")` and `("---", "")`, declaring two blank cells the same sensor.
- `needs_review(a, b)` follows: a pair involving a missing value is never "certainly the same".
- `describe(name)["natural_key"]` is `None` for missing input.

**Migrating:** code that relied on `natural_key(...)` always returning a string should handle
`None` explicitly (for example, keep missing values out of joins and counts rather than grouping
them under a placeholder).

### Changed
- Python 3.11 or newer is required (was 3.10).
- Packaging metadata uses an SPDX licence expression (`Apache-2.0`) and ships `LICENSE` and `NOTICE`.

### Fixed
- Docstrings and comments no longer describe typos as "handled by fuzzy matching"; per the
  series' Step 2 finding, unresolved pairs go to human review and are never auto-merged.

## 0.2.0
- Entity-resolution layer: `natural_key`, `same_entity`, `needs_review`, `describe`.

## 0.1.0
- Normalization layer: `normalize`.
