"""A stand-in for the Claude API that fails on demand, so the demo and tests need no key."""

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ERRORS = {
    "400": "invalid_request_error",
    "401": "authentication_error",
    "429": "rate_limit_error",
    "500": "api_error",
    "529": "overloaded_error",
}
ANSWER = {"category": "other", "urgency": "low", "summary": "(simulated answer)"}


class FakeClaude:
    """next_fault() names what goes wrong with each request, or returns None for success.

    Faults: a status code from ERRORS, "hang", or a stop_reason such as "refusal".
    """

    def __init__(self, next_fault=lambda: None, retry_after=None, hang_seconds=2.0):
        self.requests = []  # (time, body)
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["content-length"])))
                fake.requests.append((time.monotonic(), body))
                fault = next_fault()
                if fault == "hang":
                    time.sleep(hang_seconds)
                    self.close_connection = True
                elif fault in ERRORS:
                    error = {"type": ERRORS[fault], "message": f"simulated {fault}"}
                    headers = {"retry-after": str(retry_after)} if fault == "429" and retry_after else {}
                    self.reply(int(fault), {"type": "error", "error": error}, headers)
                else:
                    text = [] if fault else [{"type": "text", "text": json.dumps(ANSWER)}]
                    self.reply(
                        200,
                        {
                            "id": "msg_fake",
                            "type": "message",
                            "role": "assistant",
                            "model": body["model"],
                            "content": text,
                            "stop_reason": fault or "end_turn",
                            "stop_sequence": None,
                            "usage": {"input_tokens": 100, "output_tokens": 20},
                        },
                    )

            def reply(self, status, body, headers={}):
                data = json.dumps(body).encode()
                self.send_response(status)
                for name, value in {"content-type": "application/json", **headers}.items():
                    self.send_header(name, value)
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self._server.server_port}"

    def __enter__(self):
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *exc):
        self._server.shutdown()
        self._server.server_close()
