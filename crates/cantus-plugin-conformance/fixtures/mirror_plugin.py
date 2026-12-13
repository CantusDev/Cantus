import json
import sys


def send(payload):
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()

def reply(request, result, error=None):
    send({"id": request.get("id"), "result": result, "error": error})

def error(request, code, message):
    reply(request, None, {"code": code, "message": message})

for line in sys.stdin:
    if not line.strip():
        continue
    try:
        request = json.loads(line)
    except json.JSONDecodeError:
        continue
    method = request.get("method", "")
    if method == "handshake":
        reply(
            request,
            {
                "name": "conformance-mirror",
                "version": "1.0.0",
                "source_names": ["conformance"],
                "protocol": 1,
            },
        )
    elif method == "ping":
        reply(request, "pong")
    elif method == "load_item":
        reply(request, {"loadType": "empty", "data": None})
    elif method == "open_stream":
        reply(request, {"mirror": ["conformance mirror query"]})
    elif method == "load_lyrics":
        reply(request, None)
    elif method == "on_event":
        reply(request, None)
    elif method == "cancel":
        pass
    else:
        error(request, "unknown_method", f"unknown method: {method}")
