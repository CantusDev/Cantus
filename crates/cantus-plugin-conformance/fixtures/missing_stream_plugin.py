import json
import sys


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
    method = request.get("method", "")
    if method == "handshake":
        reply(
            request,
            {
                "name": "conformance-missing-stream",
                "version": "1.0.0",
                "source_names": ["conformance"],
                "protocol": 1,
                "capabilities": {},
                "limits": {"max_inflight": 4},
                "routes": [
                    {
                        "path": "/v4/conformance-stream/{name}",
                        "methods": ["GET"],
                        "streaming": True,
                    },
                ],
            },
        )
    elif method == "ping":
        reply(request, "pong")
    elif method == "load_item":
        reply(request, {"loadType": "empty", "data": None})
    elif method == "open_stream":
        reply(request, None)
    elif method in ("load_lyrics", "on_event", "handle_http", "cancel"):
        reply(request, None)
    else:
        reply(
            request,
            None,
            {"code": "unknown_method", "message": f"unknown method: {method}"},
        )
