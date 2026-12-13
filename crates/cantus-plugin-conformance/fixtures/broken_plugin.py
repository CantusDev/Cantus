import json
import sys


def send(payload):
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()

def handle(request):
    method = request.get("method", "")
    if method == "handshake":
        send(
            {
                "id": request.get("id"),
                "result": {
                    "name": "conformance-broken",
                    "version": "1.0.0",
                    "source_names": [],
                    "protocol": 1,
                },
            }
        )
        send({"result": "response without an id"})
        sys.stdout.write("this is not json\n")
        sys.stdout.flush()
    elif method == "ping":
        send({"id": request.get("id"), "result": "pong"})
    elif method == "load_item":
        send({"id": request.get("id"), "result": None})
    elif method == "open_stream":
        send({"id": request.get("id"), "result": None})
    elif method == "conformance_unknown_method":
        send({"id": request.get("id"), "result": "should have been an error"})
    elif method == "cancel":
        pass
    else:
        send(
            {
                "id": request.get("id"),
                "error": {"code": "unknown_method", "message": f"unknown method: {method}"},
            }
        )

for line in sys.stdin:
    if not line.strip():
        continue
    try:
        request = json.loads(line)
    except json.JSONDecodeError:
        continue
    handle(request)
