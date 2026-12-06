#!/usr/bin/env python3
"""Restore the local demo cluster to its pre-migration baseline.

Used by tests/local_up.sh (after the cluster is formed) and by anyone who
wants a clean slate without dropping the whole stack. Talks RESP directly so
no third-party client is involved.
"""

from __future__ import annotations

import sys
import time

sys.path.insert(0, __file__.rsplit("/", 2)[0])

from app.config import load_config  # noqa: E402
from app.migrate import reset_cluster  # noqa: E402


def main() -> int:
    config = load_config()
    reset_cluster(config)
    print(f"reset: slot {config.slot} owned by {config.source}, "
          f"samples reseeded: {', '.join(config.sample_keys)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
