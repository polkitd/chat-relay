#!/usr/bin/env python3
"""comfy-hook example: call all job dispatchers round-robin, fill to cap.

Dispatchers (feeders) register as JSON files in a directory
(default ~/workspace/chat/dispatchers.d/*.json):

    {"name": "alice", "command": ["python3", "/path/to/dispatcher.py"]}

Optional per-dispatcher keys: "timeout" (seconds, per call).

One hook invocation (e.g. on a comfy-watch Completed event, called
by the relay client, never by polling) runs rounds until the shared
outstanding cap is reached (default 256), every feeder is empty, or
a full round makes no progress:

* Each round calls ALL still-active dispatchers sequentially, in
  sorted-name order rotated so the round starts at its head.
* The head rotates by one name every round, and the next hook
  invocation starts after the last round's head. Selection follows
  names, not a bare index, so registration changes do not shift
  the rotation; the saved index is kept modulo the count.
* An empty feeder never aborts the round: it is skipped, the next
  dispatcher is called, and its registration file is removed
  automatically (only if the file is unchanged since discovery,
  so a feeder that re-registered new work is not deleted).
* A feeder that reports no progress but still has work (back-
  pressure, node down), times out, or exits with an error is
  likewise skipped for the rest of this hook invocation, but its
  registration is kept for the next invocation.

Dispatcher contract (this is what lets the hook fill to the cap
instead of stopping at the first no-progress feeder):

* Environment passed to each call:
    ROUND_ROBIN_CAP        shared outstanding cap (default 256)
    ROUND_ROBIN_BUDGET     max jobs this call may submit: this
                           round's fair share of the remaining
                           headroom (headroom / active feeders,
                           rounded up), never above the headroom
    ROUND_ROBIN_HEADROOM   cap minus last known inflight
    ROUND_ROBIN_NAME       this dispatcher's registered name
    ROUND_ROBIN_REGISTRATION_FILE
                           path of its own registration file; a
                           feeder that knows it is finished may
                           delete this file itself ("do not call
                           me again"), or run this script with
                           --deregister NAME [registry_dir]
* Report: print one JSON object as the last JSON line on stdout:
    {"submitted": N, "inflight": M, "remaining": R, "done": bool}
  submitted = jobs submitted by this call; inflight = shared
  outstanding total after this call; remaining = jobs this feeder
  still has; done = feeder finished. Any subset is accepted, but
  "submitted" plus "inflight" or "remaining" is what makes
  cap-filling and empty detection exact.
* Empty may also be signalled by exit code 3, or by
  remaining == 0, or done == true. Empty feeders are deregistered
  automatically even if they forget to remove themselves.
* Legacy dispatchers that print no report are called once per hook
  invocation (all of them, in round order) and are not repeated
  within the invocation, because without a report the hook cannot
  tell progress from empty or enforce the cap. They are never
  deregistered on guesswork.

Prerequisites: each dispatcher must still guard itself with flock
against overlapping runs started outside this hook, and must
respect ROUND_ROBIN_BUDGET (or report inflight so the hook stops
at the cap). Concurrent hook invocations do not interleave: the
second one exits immediately and the running one fills to the cap.

Child stdout/stderr are appended to a per-dispatcher log file
(ROUND_ROBIN_LOG_DIR, default next to the state file).

Usage: comfy_hook_round_robin.py [registry_dir] [state_file] [cap]
       comfy_hook_round_robin.py --deregister NAME [registry_dir]
Env:   DISPATCHERS_DIR, ROUND_ROBIN_STATE, ROUND_ROBIN_LOG_DIR,
       ROUND_ROBIN_CAP, ROUND_ROBIN_TIMEOUT override the defaults.
       ROUND_ROBIN_INFLIGHT, when the caller knows the current
       outstanding total, makes the first round's fair share exact;
       otherwise the first feeder report establishes it and feeders
       must themselves respect ROUND_ROBIN_CAP as a hard limit in
       addition to their budget.
"""
import fcntl
import glob
import hashlib
import json
import math
import os
import subprocess
import sys

EXIT_EMPTY = 3
REPORT_KEYS = ("submitted", "inflight", "remaining", "done")


def discover(registry_dir):
    dispatchers = []
    for path in sorted(glob.glob(os.path.join(registry_dir, "*.json"))):
        try:
            with open(path, "rb") as f:
                raw = f.read()
            entry = json.loads(raw.decode("utf-8"))
            name = entry["name"]
            command = entry["command"]
            if isinstance(command, str):
                command = [command]
            dispatchers.append({
                "name": name,
                "command": list(command),
                "path": path,
                "digest": hashlib.sha256(raw).hexdigest(),
                "timeout": entry.get("timeout"),
            })
        except Exception as e:
            print(f"comfy_hook_round_robin: skip {path}: {e}",
                  file=sys.stderr)
    dispatchers.sort(key=lambda d: d["name"])
    return dispatchers


def deregister(dispatcher):
    """Remove a registration file, unless it changed since discovery.

    Returns True if the file is gone (removed here or already
    removed by the feeder itself), False if a newer registration
    replaced it and was kept.
    """
    path = dispatcher["path"]
    try:
        with open(path, "rb") as f:
            current = hashlib.sha256(f.read()).hexdigest()
    except FileNotFoundError:
        return True
    if current != dispatcher["digest"]:
        return False
    try:
        os.unlink(path)
    except FileNotFoundError:
        return True
    return True


def deregister_by_name(name, registry_dir):
    removed = []
    for dispatcher in discover(registry_dir):
        if dispatcher["name"] == name and deregister(dispatcher):
            removed.append(dispatcher["path"])
    # Also accept a bare <name>.json whose contents are unreadable.
    bare = os.path.join(registry_dir, name + ".json")
    if not removed and os.path.exists(bare):
        os.unlink(bare)
        removed.append(bare)
    return removed


def rotated(dispatchers, head_name):
    """Dispatchers in sorted order, starting at/after head_name."""
    if not dispatchers:
        return []
    names = [d["name"] for d in dispatchers]
    if head_name in names:
        pos = names.index(head_name)
    elif head_name is not None:
        later = [n for n in names if n > head_name]
        pos = names.index(later[0]) if later else 0
    else:
        pos = 0
    return dispatchers[pos:] + dispatchers[:pos]


def next_name_after(all_names, name):
    later = [n for n in all_names if n > name]
    return later[0] if later else (all_names[0] if all_names else None)


def load_state(state_file):
    try:
        with open(state_file, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_state(state_file, state):
    tmp = state_file + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f)
    os.replace(tmp, state_file)


def parse_report(stdout_text):
    """Last JSON object line carrying report keys, or None."""
    report = None
    for line in stdout_text.splitlines():
        line = line.strip()
        if not (line.startswith("{") and line.endswith("}")):
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        if isinstance(obj, dict) and any(k in obj for k in REPORT_KEYS):
            report = obj
    return report


def as_int(value):
    try:
        return int(value)
    except Exception:
        return None


def run_dispatcher(dispatcher, budget, headroom, cap, log_dir,
                   default_timeout):
    env = dict(os.environ)
    env.update({
        "ROUND_ROBIN_CAP": str(cap),
        "ROUND_ROBIN_BUDGET": str(budget),
        "ROUND_ROBIN_HEADROOM": str(headroom),
        "ROUND_ROBIN_NAME": dispatcher["name"],
        "ROUND_ROBIN_REGISTRATION_FILE": dispatcher["path"],
    })
    timeout = dispatcher["timeout"] or default_timeout
    result = {"name": dispatcher["name"], "budget": budget,
              "report": None, "returncode": None, "timed_out": False}
    try:
        proc = subprocess.run(dispatcher["command"], env=env,
                              stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True,
                              timeout=timeout)
        output = proc.stdout or ""
        result["returncode"] = proc.returncode
        result["report"] = parse_report(output)
    except subprocess.TimeoutExpired as e:
        output = e.stdout.decode() if isinstance(e.stdout, bytes) \
            else (e.stdout or "")
        result["timed_out"] = True
    except Exception as e:
        output = f"comfy_hook_round_robin: launch failed: {e}\n"
        result["returncode"] = -1
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(
        log_dir, f"round_robin_{dispatcher['name']}.log")
    with open(log_path, "a", encoding="utf-8") as log:
        log.write(f"--- budget={budget} headroom={headroom} "
                  f"rc={result['returncode']} "
                  f"timeout={result['timed_out']} ---\n")
        log.write(output)
        if output and not output.endswith("\n"):
            log.write("\n")
    return result


def main(argv):
    args = argv[1:]
    if args and args[0] == "--deregister":
        if len(args) < 2:
            print("usage: --deregister NAME [registry_dir]",
                  file=sys.stderr)
            return 2
        registry_dir = args[2] if len(args) > 2 else os.environ.get(
            "DISPATCHERS_DIR",
            os.path.expanduser("~/workspace/chat/dispatchers.d"))
        removed = deregister_by_name(args[1], registry_dir)
        print(json.dumps({"deregistered": args[1], "files": removed}))
        return 0

    registry_dir = args[0] if len(args) > 0 else os.environ.get(
        "DISPATCHERS_DIR", os.path.expanduser("~/workspace/chat/dispatchers.d"))
    state_file = args[1] if len(args) > 1 else os.environ.get(
        "ROUND_ROBIN_STATE",
        os.path.expanduser("~/workspace/chat/round_robin_state.json"))
    cap = int(args[2]) if len(args) > 2 else int(
        os.environ.get("ROUND_ROBIN_CAP", "256"))
    default_timeout = float(os.environ.get("ROUND_ROBIN_TIMEOUT", "60"))
    log_dir = os.environ.get(
        "ROUND_ROBIN_LOG_DIR",
        os.path.dirname(os.path.abspath(state_file)))

    os.makedirs(os.path.dirname(os.path.abspath(state_file)),
                exist_ok=True)
    lock_file = open(state_file + ".lock", "a+")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("comfy_hook_round_robin: another invocation is "
              "already filling; exiting")
        return 0

    dispatchers = discover(registry_dir)
    summary = {"called": [], "deregistered": [], "skipped": [],
               "submitted": 0, "inflight": None, "cap": cap,
               "rounds": 0, "next_head": None}
    if not dispatchers:
        print("comfy_hook_round_robin: no dispatchers registered",
              file=sys.stderr)
        print(json.dumps(summary))
        return 0

    all_names = [d["name"] for d in dispatchers]
    state = load_state(state_file)
    # New state carries next_head; old v2 state carried "last"
    # (the single dispatcher called), so start after it.
    head = state.get("next_head")
    if head is None and state.get("last") is not None:
        head = next_name_after(all_names, state["last"])

    active = list(dispatchers)
    known_inflight = as_int(os.environ.get("ROUND_ROBIN_INFLIGHT"))
    summary["inflight"] = known_inflight

    def headroom():
        if known_inflight is not None:
            return cap - known_inflight
        return cap - summary["submitted"]

    # At least one round always runs, even at/over cap (budget 0),
    # so every feeder is called once and empty ones deregister.
    while active and (headroom() > 0 or summary["rounds"] == 0):
        order = rotated(active, head)
        round_head = order[0]["name"]
        summary["rounds"] += 1
        # Fair share for this round, fixed at round start so an
        # empty feeder's share is redistributed next round instead
        # of shrinking every later budget in this round.
        share = max(1, math.ceil(headroom() / len(active)))
        progress = 0
        still_active = []
        for dispatcher in order:
            # Even after the cap fills mid-round, the rest are
            # still called once with budget 0 (report/deregister
            # only, submit nothing).
            budget = min(share, max(headroom(), 0))
            summary["called"].append(dispatcher["name"])
            result = run_dispatcher(dispatcher, budget, headroom(),
                                    cap, log_dir, default_timeout)
            report = result["report"] or {}
            submitted = as_int(report.get("submitted"))
            inflight = as_int(report.get("inflight"))
            remaining = as_int(report.get("remaining"))
            done = bool(report.get("done"))
            if inflight is not None:
                known_inflight = inflight
                summary["inflight"] = inflight
            if submitted:
                progress += submitted
                summary["submitted"] += submitted
                if known_inflight is None and inflight is None:
                    pass  # headroom() falls back to submitted total
            empty = (done or remaining == 0
                     or result["returncode"] == EXIT_EMPTY)
            if empty:
                if deregister(dispatcher):
                    summary["deregistered"].append(dispatcher["name"])
                else:
                    summary["skipped"].append(dispatcher["name"])
                    still_active.append(dispatcher)
                continue
            if result["timed_out"] or result["returncode"] not in (0,):
                # Transient failure: skip to next, keep registration,
                # do not retry within this invocation.
                summary["skipped"].append(dispatcher["name"])
                continue
            if result["report"] is None:
                # Legacy dispatcher: called once, not repeated and
                # not deregistered without evidence.
                summary["skipped"].append(dispatcher["name"])
                continue
            if not submitted:
                # No progress but work remains (remaining > 0 or
                # unknown): skip to next, keep registration.
                summary["skipped"].append(dispatcher["name"])
                continue
            still_active.append(dispatcher)
        active = still_active
        head = next_name_after(all_names, round_head)
        summary["next_head"] = head
        save_state(state_file, {
            "index": all_names.index(head) % len(all_names)
                     if head in all_names else 0,
            "last_head": round_head,
            "next_head": head,
            "last": round_head,
        })
        if progress == 0:
            break

    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
