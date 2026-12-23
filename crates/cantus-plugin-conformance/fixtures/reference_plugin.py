import json
import sys
import time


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
                "name": "conformance-reference",
                "version": "1.0.0",
                "source_names": ["conformance"],
                "protocol": 1,
                "capabilities": {"routeplanner": True, "http_proxy": False},
                "limits": {"max_inflight": 8, "max_response_bytes": 8388608},
                "routes": [
                    {"path": "/v4/conformance-root/{name}", "methods": ["GET"]},
                    {
                        "path": "/v4/conformance-stream/{name}",
                        "methods": ["GET"],
                        "streaming": True,
                    },
                ],
            },
        )
        send({"method": "log", "params": {"level": "info", "message": "reference ready"}})
        print("INFO reference stderr ready", file=sys.stderr, flush=True)
    elif method == "ping":
        reply(request, "pong")
    elif method == "load_item":
        reply(request, {"loadType": "empty", "data": None})
    elif method == "open_stream":
        reply(
            request,
            {
                "url": "https://example.invalid/audio.mp3",
                "hint_ext": "mp3",
                "headers": {"User-Agent": "cantus-conformance"},
            },
        )
    elif method == "load_lyrics":
        reply(request, None)
    elif method == "on_event":
        reply(request, None)
    elif method == "handle_http":
        reply(
            request,
            {
                "status": 200,
                "headers": {"content-type": "text/plain"},
                "body": [111, 107],
            },
        )
    elif method == "handle_http_stream":
        stream_id = request.get("params", {}).get("stream_id")
        reply(
            request,
            {
                "status": 200,
                "headers": {"content-type": "text/plain"},
            },
        )
        send(
            {
                "method": "http_stream_chunk",
                "params": {"stream_id": stream_id, "data": [111, 107]},
            }
        )
        send({"method": "http_stream_end", "params": {"stream_id": stream_id}})
    elif method == "conformance_slow":
        time.sleep(0.5)
        reply(request, "slow")
    elif method in ("cancel", "http_cancel"):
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
