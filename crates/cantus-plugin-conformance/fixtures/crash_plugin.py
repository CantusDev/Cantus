import json
import sys


def send(payload):
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    if not line.strip():
        continue
    try:
        request = json.loads(line)
    except json.JSONDecodeError:
        continue
    send(
        {
            "id": request.get("id"),
            "result": {
                "name": "conformance-crash",
                "version": "1.0.0",
                "source_names": [],
                "protocol": 1,
                "capabilities": {},
                "limits": {"max_inflight": 4},
            },
        }
    )
    sys.exit(0)
