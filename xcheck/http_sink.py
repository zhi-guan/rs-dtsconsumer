"""Recording HTTP endpoint for xcheck/e2e.sh: POST /<name> appends the body to
<out>/http_<name>.txt, stores the Content-Type in <out>/http_<name>.headers and replies
{"errorcode":0} like the production endpoint.

FAIL_AT=N (env): the N-th request (counted per name, 1-based) is answered with
{"errorcode":1} and not recorded, to test the consumer's error exit."""
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT, OUT = int(sys.argv[1]), sys.argv[2]
lock = threading.Lock()
FAIL_AT = int(os.environ.get("FAIL_AT", "0"))
seen = {}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        name = self.path.strip("/")
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        with lock:
            seen[name] = seen.get(name, 0) + 1
            fail = seen[name] == FAIL_AT
        if fail:
            self.reply(b'{"errorcode":1,"errormsg":"injected failure"}')
            return
        with lock:
            with open(os.path.join(OUT, f"http_{name}.txt"), "ab") as f:
                f.write(body + b"\n")
            with open(os.path.join(OUT, f"http_{name}.headers"), "w") as f:
                f.write(self.headers.get("Content-Type", ""))
        self.reply(b'{"errorcode":0,"errormsg":"ok"}')

    def reply(self, resp):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(resp)))
        self.end_headers()
        self.wfile.write(resp)

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
