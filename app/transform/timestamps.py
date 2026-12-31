"""ISO timestamp parsing shared by normalization and schema validation."""
import re
from datetime import datetime


# Capture minutes and optional seconds in both +HH:MM[:SS] and +HHMM[SS].
_OFFSET_PARTS = re.compile(r"[+-]\d{2}:?(\d{2})(?::?(\d{2}))?(?:[.,]\d+)?\Z")


def parse_iso_timestamp(value: str) -> datetime:
    """Reject out-of-range offset fields before fromisoformat carries them."""
    offset = _OFFSET_PARTS.search(value)
    if offset and any(int(part) >= 60 for part in offset.groups(default="00")):
        raise ValueError("Invalid UTC offset minutes or seconds")
    return datetime.fromisoformat(value.replace("Z", "+00:00"))
