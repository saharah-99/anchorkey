# anchorkey: identity resolution for drifting identifiers, with bitemporal decisions,
# byte-identical replay and full record lineage.
# Provided as-is under Apache-2.0 (no warranty); not a commercial product.
"""Print the SHA-256 of every file `anchorkey demo` left, for the tests workflow to compare.

queue.html is left out: it carries a hash of its own folder's path, so it differs by design.
"""

import hashlib
import sys
from pathlib import Path

sys.stdout.reconfigure(newline="\n")                # the same list on Windows too
root = Path(sys.argv[1])
names = {p.relative_to(root).as_posix(): p for p in root.rglob("*") if p.is_file()}
for name in sorted(set(names) - {"queue.html"}):
    print(hashlib.sha256(names[name].read_bytes()).hexdigest(), name)
