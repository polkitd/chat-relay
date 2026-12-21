#!/usr/bin/env python3
"""comfy-hook example: call existing job dispatchers round-robin.

Dispatchers register themselves as JSON files in a directory
(default ~/workspace/chat/dispatchers.d/*.json):

    {"name": "alice", "command": ["python3", "/path/to/dispatcher.py"]}

Each hook invocation (e.g. on a comfy-watch Completed event, called
by the relay client, never by polling) picks the next dispatcher in
sorted-name order after the last one called, records it under flock,
and launches it asynchronously with Popen. One dispatcher per
invocation, so submission order is round-robin rather than hook-call
race order. Selecting from the last name (not a bare index) keeps
the order stable when dispatchers register or unregister.

Prerequisite: a dispatcher may be called again while its previous
run is still going. Each dispatcher must therefore guard itself
with flock (exit or wait if already running); this hook does not
track child processes. Child stdout/stderr go to a per-dispatcher
log file (ROUND_ROBIN_LOG_DIR, default next to the state file), not
DEVNULL, so dispatcher errors stay visible.

Usage: comfy_hook_round_robin.py [registry_dir] [state_file]
Env:   DISPATCHERS_DIR, ROUND_ROBIN_STATE, ROUND_ROBIN_LOG_DIR
       override the defaults.
"""
import fcntl
import glob
import json
import os
import subprocess
import sys


def discover(registry_dir):
    dispatchers = []
    for path in sorted(glob.glob(os.path.join(registry_dir, "*.json"))):
        try:
            with open(path, encoding="utf-8") as f:
                entry = json.load(f)
            name = entry["name"]
            command = entry["command"]
            if isinstance(command, str):
                command = [command]
            dispatchers.append((name, list(command)))
        except Exception as e:
            print(f"comfy_hook_round_robin: skip {path}: {e}", file=sys.stderr)
    dispatchers.sort(key=lambda d: d[0])
    return dispatchers


def pick_next(dispatchers, state_file):
    """Pick the dispatcher after the last one called, under flock.

    The saved index is kept modulo the dispatcher count so it never
    grows without bound; selection itself follows the last name, so
    registration changes do not shift the rotation.
    """
    os.makedirs(os.path.dirname(os.path.abspath(state_file)), exist_ok=True)
    with open(state_file + ".lock", "a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        last = None
        try:
            with open(state_file, encoding="utf-8") as f:
                last = json.load(f).get("last")
        except Exception:
            last = None
        names = [d[0] for d in dispatchers]
        if last in names:
            pos = (names.index(last) + 1) % len(names)
        elif last is not None:
            later = [n for n in names if n > last]
            pos = names.index(later[0]) if later else 0
        else:
            pos = 0
        chosen = dispatchers[pos]
        tmp = state_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"index": (pos + 1) % len(names),
                       "last": chosen[0]}, f)
        os.replace(tmp, state_file)
        return chosen


def main(argv):
    registry_dir = argv[1] if len(argv) > 1 else os.environ.get(
        "DISPATCHERS_DIR", os.path.expanduser("~/workspace/chat/dispatchers.d"))
    state_file = argv[2] if len(argv) > 2 else os.environ.get(
        "ROUND_ROBIN_STATE",
        os.path.expanduser("~/workspace/chat/round_robin_state.json"))
    dispatchers = discover(registry_dir)
    if not dispatchers:
        print("comfy_hook_round_robin: no dispatchers registered",
              file=sys.stderr)
        return 0
    name, command = pick_next(dispatchers, state_file)
    print(f"comfy_hook_round_robin: calling {name}: {command}")
    log_dir = os.environ.get(
        "ROUND_ROBIN_LOG_DIR",
        os.path.dirname(os.path.abspath(state_file)))
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(log_dir, f"round_robin_{name}.log")
    with open(log_path, "ab") as log:
        subprocess.Popen(command, stdout=log, stderr=log,
                         start_new_session=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
