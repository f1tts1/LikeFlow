"""Keep a bounded delivery history for the Compose demonstration."""
from collections import deque
from itertools import count
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import time

deliveries = deque(maxlen=100)
sequence = count(1)


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/alerts":
            self.send_error(404)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 65536:
                raise ValueError("invalid payload size")
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict) or payload.get("status") not in {"firing", "resolved"}:
                raise ValueError("invalid Alertmanager notification")
        except ValueError:
            self.send_error(400)
            return
        deliveries.append({"sequence": next(sequence), "received_at": time.time(), "status": payload["status"],
                           "alerts": payload.get("alerts", [])})
        self.send_response(204)
        self.end_headers()

    def do_GET(self):
        if self.path != "/alerts":
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(deliveries.copy(), default=list).encode())


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Receiver).serve_forever()
