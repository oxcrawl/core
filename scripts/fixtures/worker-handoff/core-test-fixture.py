from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock

objects = {}
lock = Lock()


class Store(BaseHTTPRequestHandler):
    def respond(self, status, body=b"", *, send_body=True):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("ETag", '"00000000000000000000000000000000"')
        self.end_headers()
        if send_body:
            self.wfile.write(body)

    def do_PUT(self):
        size = int(self.headers.get("Content-Length", "-1"))
        if not 0 <= size <= 2**20:
            self.respond(413)
            return
        data = self.rfile.read(size)
        with lock:
            objects[self.path] = data
        self.respond(200)

    def read_object(self, send_body):
        with lock:
            body = objects.get(self.path)
        if body is None:
            self.respond(404, b"<Error><Code>NoSuchKey</Code></Error>", send_body=send_body)
        else:
            self.respond(200, body, send_body=send_body)

    def do_GET(self):
        self.read_object(True)

    def do_HEAD(self):
        self.read_object(False)

    def log_message(self, *_):
        pass


with ThreadingHTTPServer(("127.0.0.1", 0), Store) as server:
    print(server.server_port, flush=True)
    server.serve_forever()
