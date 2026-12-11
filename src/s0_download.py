"""Section 1: download the Food Inspections CSV and record its provenance."""
import hashlib
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from common import CFG, PATH, log

csv_path = Path(PATH["raw_csv"])
csv_path.parent.mkdir(parents=True, exist_ok=True)

log(f"Downloading {CFG['dataset']['url']}")
with urllib.request.urlopen(CFG["dataset"]["url"], timeout=1800) as response, open(csv_path, "wb") as out:
    while chunk := response.read(1 << 20):
        out.write(chunk)

metadata = {
    "source_url": CFG["dataset"]["url"],
    "downloaded_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    "bytes": csv_path.stat().st_size,
    "sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest(),
}
Path(PATH["download_metadata"]).write_text(json.dumps(metadata, indent=2))
log(f"Saved {metadata['bytes'] / 1e6:,.1f} MB to {csv_path}")
