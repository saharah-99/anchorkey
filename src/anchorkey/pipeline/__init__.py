# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""
anchorkey.pipeline: the thin reference pipeline around the identity kernel.

A source adapter is a rules file (`sources/<id>.toml`, validated by `anchorkey.rules`) plus the one
generic extractor here. No per-source Python. The pipeline never decides identity: it reads keys
the way the rules say and reports what a person needs to look at.

    rules = load_source("smartcitizen")
    stored, applied = redact(body, rules)      # in memory, before anything touches disk
    out = extract(stored, rules)               # readings + identity observations
    report = identity_report(out.observations)
"""

from .adapter import (Extract, identity_report, load_source, redact, resolve, source_ids,
                      extract, version_tokens)

__all__ = ["Extract", "extract", "identity_report", "load_source", "redact", "resolve",
           "source_ids", "version_tokens"]
