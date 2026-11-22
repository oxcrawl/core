"""Verify version-pinned binary objects before a release rehearsal."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from release_manifest import NATIVE_BUCKET, parse

MAX_ARTIFACT_BYTES = 256 * 1024 * 1024


def verify(object_url, version_id):
    key = object_url.removeprefix(f"s3://{NATIVE_BUCKET}/")
    request = [
        "--region", "ap-northeast-1", "--bucket", NATIVE_BUCKET,
        "--key", key, "--version-id", version_id, "--output", "json",
    ]
    metadata = json.loads(subprocess.check_output(
        ["aws", "s3api", "head-object", *request], timeout=30,
    ))
    length = metadata["ContentLength"]
    if metadata.get("VersionId") != version_id or not 0 < length <= MAX_ARTIFACT_BYTES:
        raise ValueError(f"Invalid object version or size for {key}")
    with TemporaryDirectory() as directory:
        file = Path(directory) / "candidate"
        subprocess.run(["aws", "s3api", "get-object", *request, str(file)],
                       check=True, timeout=150, stdout=subprocess.DEVNULL)
        expected = key.rsplit("/", 1)[1].removesuffix(".tar.gz")
        with file.open("rb") as stream:
            if file.stat().st_size != length or hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                raise ValueError(f"SHA-256 or size mismatch for {key}")
    return key


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifests", type=Path, nargs="+")
    arguments = parser.parse_args()
    objects = {}
    for path in arguments.manifests:
        _, artifacts = parse(path.read_bytes())
        for artifact in artifacts.values():
            if "version_id" in artifact:
                objects[artifact["artifact"], artifact["version_id"]] = None
    if not objects:
        parser.error("Expected at least one version-pinned binary object")
    with ThreadPoolExecutor(max_workers=min(4, len(objects))) as pool:
        jobs = [pool.submit(verify, url, version) for url, version in objects]
        for job in jobs:
            print(f"Verified {job.result()}")


if __name__ == "__main__":
    main()
