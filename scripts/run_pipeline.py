from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from fleetpulse.pipeline import run_pipeline
import json

result = run_pipeline()
print(json.dumps(result, indent=2, default=str))
raise SystemExit(0 if result["status"] == "success" else 1)
