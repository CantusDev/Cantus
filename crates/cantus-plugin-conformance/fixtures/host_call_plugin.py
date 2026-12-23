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
                "name": "conformance-host-call",
                "version": "1.0.0",
                "source_names": ["conformance"],
                "protocol": 1,
                "capabilities": {},
                "limits": {"max_inflight": 4},
            },
        )
    elif method == "ping":
        reply(request, "pong")
    elif method == "load_item":
        reply(request, {"loadType": "empty", "data": None})
    elif method == "open_stream":
        reply(request, None)
    elif method == "handle_http":
        send(
            {
                "id": "h:conformance",
                "method": "host_call",
                "params": {"function": "sessions.list", "params": {}},
            }
        )
        host_reply = json.loads(sys.stdin.readline())
        if host_reply.get("id") == "h:conformance":
            error = host_reply.get("error") or {}
            if error.get("code") == "unsupported":
                reply(
                    request,
                    {
                        "status": 200,
                        "headers": {"content-type": "text/plain"},
                        "body": [111, 107],
                    },
                )
                continue
        reply(request, None, {"code": "internal", "message": "unexpected host reply"})
    elif method in ("load_lyrics", "on_event", "cancel"):
        reply(request, None)
    else:
        reply(
            request,
            None,
            {"code": "unknown_method", "message": f"unknown method: {method}"},
        )
