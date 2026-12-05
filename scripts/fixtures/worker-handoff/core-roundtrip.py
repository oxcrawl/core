"""Submit two jobs to an isolated Admit while handing off its Fetch worker."""

import json
import os
from pathlib import Path
import secrets
import select
import signal
import sys
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener


def check_fixture_url(url):
    try:
        parsed = urlsplit(url)
        # Reading the port also validates ports outside the supported range.
        port = parsed.port
    except ValueError:
        raise SystemExit("The handoff fixture requires a valid HTTPS URL.") from None
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
            or parsed.password is not None or "#" in url or port == 0
            or not url.isascii() or any(ord(char) <= 32 or ord(char) == 127 for char in url)):
        raise SystemExit("Use an HTTPS fixture URL with no credentials or fragment.")
    return parsed


def wait_for_page(request, path, mode):
    deadline = time.monotonic() + 55
    while time.monotonic() < deadline:
        state = request(path)["header"]["status"]
        if state != "running":
            assert state == "done", (mode, state)
            rows = request(path + "/pages")["pages"]
            assert len(rows) == 1, (mode, len(rows))
            card = rows[0]["body"]["card"]
            assert card["success"] is True, (mode, card.get("error"))
            return
        time.sleep(1)
    raise TimeoutError(f"{mode} did not finish")


def roundtrip(mode, port, token, old, new, scratch, url):
    scratch = Path(scratch)
    base = f"http://127.0.0.1:{port}"
    target = check_fixture_url(url)
    marker = secrets.token_hex(8)
    opener = build_opener(ProxyHandler({}))

    def request(path, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = Request(base + path, data=data, headers={
            "content-type": "application/json", "x-internal-token": token,
        })
        with opener.open(req, timeout=10) as response:
            return json.load(response)

    for phase in ("inflight", "after"):
        case = f"handoff-{phase}-{marker}"
        query = urlencode({"oxcrawl_handoff": case})
        if target.query:
            query = f"{target.query}&{query}"
        job = request("/internal/crawl", {
            "tenant": "native-handoff-fixture",
            "urls": [target._replace(query=query).geturl()],
            "config": {
                "fetch_mode": mode, "cache_mode": "bypass", "page_timeout_ms": 20000,
                "word_count_threshold": 0, "check_robots_txt": True,
                "billing": {"reservation": case, "entrypoint": "fetch",
                            "monthly": 0, "purchased": 0, "bonus": 1, "prices": []},
            },
            "idempotency_key": case, "webhook_url": None,
        })
        path = "/internal/crawls/" + job["crawl_id"]
        if phase == "inflight":
            deadline = time.monotonic() + 20
            while not (scratch / "inflight").exists() and time.monotonic() < deadline:
                time.sleep(.05)
            assert (scratch / "inflight").exists(), "old worker never reached the signer"
            old_pid = int(old)
            old_worker = os.pidfd_open(old_pid)
            try:
                exited = select.poll()
                exited.register(old_worker, select.POLLIN)
                os.kill(old_pid, signal.SIGTERM)
                os.kill(int(new), signal.SIGUSR2)
                (scratch / "release").touch()
                wait_for_page(request, path, mode)
                if not exited.poll(35_000):
                    raise TimeoutError("the old worker did not exit after handoff")
            finally:
                os.close(old_worker)
        else:
            wait_for_page(request, path, mode)
        print(f"{phase}: completed and returned exactly one stored page", flush=True)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--check-url":
        check_fixture_url(sys.argv[2])
    else:
        roundtrip(*sys.argv[1:])
