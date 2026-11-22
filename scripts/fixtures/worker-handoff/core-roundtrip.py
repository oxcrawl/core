import json
import os
from pathlib import Path
import signal
import secrets
import sys
import time
from urllib.request import Request, urlopen

mode, port, token, old, new, scratch = sys.argv[1:]
scratch = Path(scratch)
base = f"http://127.0.0.1:{port}"
marker = secrets.token_hex(8)


def request(path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = Request(base + path, data=data, headers={
        "content-type": "application/json", "x-internal-token": token,
    })
    with urlopen(req, timeout=10) as response:
        return json.load(response)


for phase in ("inflight", "after"):
    case = f"handoff-{phase}-{marker}"
    job = request("/internal/crawl", {
        "tenant": "ubuntu-rehearsal",
        "urls": [f"https://oxcrawl.com/health?ubuntu_rehearsal={case}"],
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
        os.kill(int(old), signal.SIGTERM)
        os.kill(int(new), signal.SIGUSR2)
        (scratch / "release").touch()
    deadline = time.monotonic() + 55
    while time.monotonic() < deadline:
        state = request(path)["header"]["status"]
        if state != "running":
            assert state == "done", (mode, state)
            rows = request(path + "/pages")["pages"]
            assert len(rows) == 1, (mode, len(rows))
            card = rows[0]["body"]["card"]
            assert card["success"] is True, (mode, card.get("error"))
            print(f"{phase}: completed and returned exactly one stored page", flush=True)
            break
        time.sleep(1)
    else:
        raise TimeoutError(f"{mode} did not finish")
