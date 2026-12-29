import json
import sys
from pathlib import Path

config = json.loads(Path("generated/runtime.json").read_text())
if len(sys.argv) != 2 or sys.argv[1] not in {g["id"] for g in config["processing_groups"]}:
    raise SystemExit("Choose a configured processing group")
