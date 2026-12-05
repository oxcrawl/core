#!/usr/bin/env python3
"""Run one libtest target and require a passing test for every filter."""

import argparse
import os
import re
import subprocess
import sys


PASSED = re.compile(r"test (\S+) \.\.\. ok\n?")


def run_tests(args):
    target = ["--lib"] if args.lib else ["--test", args.test]
    command = ["cargo", "test", "--locked", "-p", args.package, *target, "--"]
    command += ["--format", "pretty", "--color", "never"]
    if args.exact:
        command.append("--exact")
    if args.ignored:
        command.append("--ignored")
    if args.test_threads is not None:
        command.extend(["--test-threads", str(args.test_threads)])
    for name in args.skip:
        command.extend(["--skip", name])
    command.extend(args.filters)

    # Keep output from test bodies from interrupting libtest's result lines.
    env = {**os.environ, "RUST_TEST_NOCAPTURE": "0"}
    passed = set()
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True, errors="replace", env=env) as tests:
        for line in tests.stdout:
            print(line, end="", flush=True)
            match = PASSED.fullmatch(line)
            if match:
                passed.add(match[1])
        status = tests.wait()
    if status != 0:
        return status if status > 0 else 128 - status

    if args.exact:
        missing = sorted(set(args.filters) - passed)
    else:
        missing = [name for name in args.filters if not any(name in test for test in passed)]
    if missing:
        print(f"No passing Rust tests for filters: {', '.join(missing)}", file=sys.stderr)
    elif not passed:
        print("No Rust tests passed in the selected target", file=sys.stderr)
    return int(bool(missing) or not passed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-p", "--package", required=True)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--lib", action="store_true")
    target.add_argument("--test")
    parser.add_argument("--exact", action="store_true")
    parser.add_argument("--ignored", action="store_true")
    parser.add_argument("--skip", action="append", default=[], metavar="NAME")
    parser.add_argument("--test-threads", type=int)
    parser.add_argument("filters", nargs="*")
    return run_tests(parser.parse_args())


if __name__ == "__main__":
    sys.exit(main())
