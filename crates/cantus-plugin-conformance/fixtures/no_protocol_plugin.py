import json
import sys


def send(payload):
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()

def reply(request, result, error=None):
    send({"id": request.get("id"), "result": result, "error": error})

def handle(request):
    method = request.get("method", "")
    if method == "handshake":
        reply(
            request,
            {
                "name": "conformance-no-protocol",
                "version": "1.0.0",
                "source_names": [],
            },
        )
    elif method == "ping":
        reply(request, "pong")
    else:
        reply(request, None, {"code": "unknown_method", "message": method})

for line in sys.stdin:
    if not line.strip():
        continue
    try:
        request = json.loads(line)
    except json.JSONDecodeError:
        continue
    handle(request)
