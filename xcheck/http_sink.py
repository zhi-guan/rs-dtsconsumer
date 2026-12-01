"""Recording HTTP endpoint for xcheck/e2e.sh: POST /<name> appends the body to
<out>/http_<name>.txt, stores the Content-Type in <out>/http_<name>.headers and replies
{"errorcode":0} like the production endpoint."""
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT, OUT = int(sys.argv[1]), sys.argv[2]
lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        name = self.path.strip("/")
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        with lock:
            with open(os.path.join(OUT, f"http_{name}.txt"), "ab") as f:
                f.write(body + b"\n")
            with open(os.path.join(OUT, f"http_{name}.headers"), "w") as f:
                f.write(self.headers.get("Content-Type", ""))
        resp = b'{"errorcode":0,"errormsg":"ok"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(resp)))
        self.end_headers()
        self.wfile.write(resp)

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
