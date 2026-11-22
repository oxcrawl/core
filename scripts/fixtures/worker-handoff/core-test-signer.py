import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import time
import os
from pathlib import Path
import re
import ssl
import subprocess
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit

directory = Path(os.environ["FIXTURE_KEYS"])
key = directory / "signing.pem"
public = subprocess.check_output(["openssl", "pkey", "-in", str(key), "-pubout", "-outform", "DER"])[-32:]
x = base64.urlsafe_b64encode(public).rstrip(b"=").decode()
jwk = f'{{"crv":"Ed25519","kty":"OKP","x":"{x}"}}'.encode()
thumbprint = base64.urlsafe_b64encode(hashlib.sha256(jwk).digest()).rstrip(b"=").decode()


def sign(data):
    with NamedTemporaryFile() as file:
        file.write(data)
        file.flush()
        return subprocess.check_output([
            "openssl", "pkeyutl", "-sign", "-rawin", "-inkey", str(key), "-in", file.name,
        ])


def companion(data):
    fields, params = data.decode().rsplit('\n"@signature-params": ', 1)
    components, after = params.split(");created=", 1)
    created = after.split(';keyid="', 1)[0]
    target = re.search(r'^"@target-uri": (.+)$', fields, re.M).group(1)
    authority = urlsplit(target).netloc
    params = (f'{components} "@authority" "signature-agent");created={created};'
              f'keyid="{thumbprint}";alg="ed25519";tag="web-bot-auth"')
    return (f'{fields}\n"@authority": {authority}\n"signature-agent": "https://fixture.invalid"'
            f'\n"@signature-params": {params}').encode()


class Signer(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.headers.get("Authorization") != "Bearer " + os.environ["FIXTURE_SIGNER_TOKEN"]:
            self.send_error(403)
            return
        size = int(self.headers.get("Content-Length", "-1"))
        if not 0 < size <= 16384:
            self.send_error(400)
            return
        envelope = json.loads(self.rfile.read(size))
        data = base64.b64decode(envelope["signature_base"], validate=True)
        if len(data) > 4096 or self.path not in {"/v1/probe", "/v1/sign", "/v1/sign-v3", "/v1/directory"}:
            self.send_error(400)
            return
        if self.path in {"/v1/sign", "/v1/sign-v3"} and not envelope.get("lease"):
            self.send_error(403)
            return
        if self.path == "/v1/probe" and not data.startswith(b"oxcrawl-key-probe-v1\0"):
            self.send_error(403)
            return
        if b"handoff-inflight-" in data:
            handoff = Path(os.environ["FIXTURE_HANDOFF"])
            (handoff / "inflight").touch()
            deadline = time.monotonic() + 8
            while not (handoff / "release").exists() and time.monotonic() < deadline:
                time.sleep(.03)
        signature = sign(data)
        if self.path == "/v1/sign-v3":
            signature = json.dumps({"crawl": list(signature), "bot": list(sign(companion(data)))}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(signature)))
        self.end_headers()
        self.wfile.write(signature)
        print(self.path, flush=True)

    def log_message(self, *_):
        pass


with ThreadingHTTPServer(("127.0.0.1", 0), Signer) as server:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(directory / "server.pem", directory / "server.key")
    context.load_verify_locations(directory / "ca.pem")
    context.verify_mode = ssl.CERT_REQUIRED
    server.socket = context.wrap_socket(server.socket, server_side=True)
    print(server.server_port, flush=True)
    server.serve_forever()
