import json
import sys
import time


def send(payload):
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()

def reply(request, result, error=None):
    send({"id": request.get("id"), "result": result, "error": error})

for line in sys.stdin:
    if not line.strip():
        continue
    try:
        request = json.loads(line)
    except json.JSONDecodeError:
        continue
    if request.get("method") == "handshake":
        reply(
            request,
            {
                "name": "conformance-hang",
                "version": "1.0.0",
                "source_names": [],
                "protocol": 1,
                "capabilities": {},
                "limits": {"max_inflight": 4},
            },
        )
    else:
        time.sleep(3600)
