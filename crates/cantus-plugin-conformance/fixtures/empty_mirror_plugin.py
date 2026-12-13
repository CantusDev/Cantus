import json
import sys


def send(payload):
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()

def reply(request, result, error=None):
    send({"id": request.get("id"), "result": result, "error": error})

def error(request, code, message):
    reply(request, None, {"code": code, "message": message})

def handle(request):
    method = request.get("method", "")
    if method == "handshake":
        reply(
            request,
            {
                "name": "conformance-empty-mirror",
                "version": "1.0.0",
                "source_names": [],
                "protocol": 1,
                "capabilities": {},
                "limits": {"max_inflight": 4},
            },
        )
    elif method == "ping":
        reply(request, "pong")
    elif method == "open_stream":
        reply(request, {"mirror": []})
    elif method == "cancel":
        pass
    else:
        error(request, "unknown_method", f"unknown method: {method}")

for line in sys.stdin:
    if not line.strip():
        continue
    try:
        request = json.loads(line)
    except json.JSONDecodeError:
        continue
    handle(request)
