#!/usr/bin/env python3
"""comfy-hook wrapper.

Passes all arguments through to comfy_fetch.py unchanged, then runs the
dispatcher liveness check. The fetch exit code is preserved; a checker
failure never masks it.

Usage: comfy_hook.py [comfy_fetch.py args...]
"""
import os
import subprocess
import sys

TOOLS = os.path.dirname(os.path.abspath(__file__))
FETCH = os.path.join(TOOLS, "comfy_fetch.py")
CHECKER = os.path.expanduser("~/workspace/batch1344/check_dispatcher.py")


def main(argv):
    fetch_rc = subprocess.run([sys.executable, FETCH, *argv]).returncode
    # Liveness check after fetch, regardless of fetch outcome.
    # Skip for --help: no work was done, nothing to check.
    if "-h" not in argv and "--help" not in argv:
        try:
            subprocess.run([sys.executable, CHECKER], timeout=120)
        except Exception as e:
            print(f"comfy_hook: dispatcher check failed: {e}", file=sys.stderr)
    return fetch_rc


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
