#!/usr/bin/env python3
"""comfy-watch completion fetcher: auto-download + sequential display queue.

Extension for chat-relay's comfy-watch example. The relay client already
receives announcements and ACKs only its own jobs (prompt ids recorded in
my_prompt_ids.txt at submission time, see relay_client.own_prompt). This
helper closes the last mile on the receiving side:

  tae.log  --(tail)-->  parse "comfy-watch: Completed:" lines
           --(own prompt id only)-->  download from the announcing node
           --(verify exists + size + sha256)-->  append manifest.jsonl
           --(stdout, one JSON line per file, in completion order)-->
           display-ready local path for the agent to show immediately

Design rules (mirroring comfy_watch_spec.md):
  * Only prompt ids recorded in my_prompt_ids.txt are fetched. Other
    people's completions, "Already sent to the job owner." dummies,
    watching/unreachable lines are ignored.
  * The log is the source of truth and is never modified. Progress
    (byte offset + inode) is kept in a state file, written atomically
    (tmp + rename + fsync), so a restart resumes where it left off
    instead of re-downloading or skipping.
  * A file is announced on stdout only after it exists on disk with
    non-zero size and a computed sha256, and after its manifest line
    is fsynced. "Display-ready" therefore means displayable.
  * Dedupe is by (seq, prompt, filename) against the manifest, so
    relay resends / log replays never re-download or re-display.
  * Downloads go through the egress proxy (ComfyUI nodes are on the
    private LAN; direct connections do not route). Override with
    --proxy "" for a directly reachable node, or COMFY_FETCH_PROXY.
  * Filenames from the announcement are treated as untrusted: only a
    plain basename is accepted, anything path-like is rejected.

Usage:
  comfy_fetch.py                 # follow tae.log forever (default paths)
  comfy_fetch.py --once          # process new lines, then exit
  comfy_fetch.py --from-start    # ignore saved offset, scan whole log
  comfy_fetch.py --log PATH --ids PATH --out-dir DIR --manifest PATH

Stdout: one JSON object per fetched file, in completion order:
  {"seq":2075,"prompt":"...","node":"<node-ip>:8188",
   "file":"/abs/path.png","bytes":123456,"sha256":"..."}
Progress and errors go to stderr. Exit code 0 on clean --once / SIGTERM,
1 if any own-job download ultimately failed during --once.
"""
import argparse
import hashlib
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request

# [HH:MM:SS] #<seq> comfy-watch: Completed: <ip>:<port> prompt=<id> files=<names>
# The timestamp prefix is added by the receiving client; accept lines
# without it too (raw relay form) so the helper also works on other logs.
COMPLETED_RE = re.compile(
    r"(?:\[[0-9:]+\]\s*)?#(?P<seq>\d+)\s+comfy-watch:\s+Completed:\s+"
    r"(?P<node>[0-9A-Za-z.\-]+:\d+)\s+prompt=(?P<prompt>[0-9a-fA-F\-]{8,})\s+"
    r"files=(?P<files>\S+)\s*$")

DEFAULT_PROXY = os.environ.get("COMFY_FETCH_PROXY",
                               "http://hatch-egress-proxy:3130")


def log(*a):
    print(*a, file=sys.stderr, flush=True)


def parse_completed(line):
    """Return dict(seq,node,prompt,files[list]) or None."""
    m = COMPLETED_RE.search(line.rstrip("\n"))
    if not m:
        return None
    # files= is comma-separated in the agent; tolerate ';' too.
    files = [f for f in re.split(r"[,;]", m.group("files")) if f]
    return {"seq": int(m.group("seq")), "node": m.group("node"),
            "prompt": m.group("prompt"), "files": files}


def load_own_ids(path):
    try:
        with open(path) as f:
            return set(f.read().split())
    except OSError:
        return set()


def safe_basename(name):
    """Announcement filenames are untrusted input. Plain basename only."""
    if not name or name in (".", ".."):
        return None
    if "/" in name or "\\" in name or "\x00" in name:
        return None
    if os.path.basename(name) != name:
        return None
    return name


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class Manifest:
    """Append-only jsonl of fetched files; also the dedupe index."""

    def __init__(self, path):
        self.path = path
        self.seen = set()
        try:
            with open(path) as f:
                for line in f:
                    try:
                        e = json.loads(line)
                        self.seen.add((e["seq"], e["prompt"], e["name"]))
                    except (ValueError, KeyError, TypeError):
                        continue  # torn last line: ignore, refetch is safe
        except OSError:
            pass

    def contains(self, seq, prompt, name):
        return (seq, prompt, name) in self.seen

    def append(self, entry):
        os.makedirs(os.path.dirname(os.path.abspath(self.path)),
                    exist_ok=True)
        with open(self.path, "a") as f:
            f.write(json.dumps(entry) + "\n")
            f.flush()
            os.fsync(f.fileno())
        self.seen.add((entry["seq"], entry["prompt"], entry["name"]))


class State:
    """Log read offset, persisted atomically (tmp + rename + fsync)."""

    def __init__(self, path):
        self.path = path
        self.inode = None
        self.offset = 0
        try:
            with open(path) as f:
                d = json.load(f)
            self.inode = d.get("inode")
            self.offset = int(d.get("offset", 0))
        except (OSError, ValueError, TypeError):
            pass

    def save(self, inode, offset):
        self.inode, self.offset = inode, offset
        tmp = self.path + ".tmp"
        os.makedirs(os.path.dirname(os.path.abspath(self.path)),
                    exist_ok=True)
        with open(tmp, "w") as f:
            json.dump({"inode": inode, "offset": offset}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)


def download(node, name, dest, proxy, timeout=120, retries=3):
    """GET http://<node>/view?filename=<name>&type=output via proxy.

    Writes to dest + '.part' and renames only after a complete,
    non-empty body, so a half-downloaded file is never display-ready.
    Returns (bytes, sha256). Raises on ultimate failure.
    """
    q = urllib.parse.urlencode({"filename": name, "type": "output"})
    url = f"http://{node}/view?{q}"
    handlers = [urllib.request.ProxyHandler({"http": proxy})] if proxy else []
    opener = urllib.request.build_opener(*handlers)
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            with opener.open(url, timeout=timeout) as r:
                blob = r.read()
            if not blob:
                raise IOError("empty body")
            part = dest + ".part"
            with open(part, "wb") as f:
                f.write(blob)
                f.flush()
                os.fsync(f.fileno())
            os.replace(part, dest)
            size = os.path.getsize(dest)
            if size != len(blob):
                raise IOError(f"size mismatch fetched {len(blob)} "
                              f"vs disk {size}")
            return size, sha256_of(dest)
        except Exception as e:  # network, HTTP, disk: retry, then report
            last_err = e
            log(f"download attempt {attempt}/{retries} failed "
                f"{node} {name}: {e}")
            if attempt < retries:
                time.sleep(2 * attempt)
    raise IOError(f"download failed {node} {name}: {last_err}")


class Fetcher:
    def __init__(self, args):
        self.args = args
        self.manifest = Manifest(args.manifest)
        self.state = State(args.state)
        self.failures = 0

    def handle_line(self, line):
        """Process one log line; print display-ready JSON per fetched file."""
        ev = parse_completed(line)
        if ev is None:
            return
        # Reload ids per announcement: runners append at submission time,
        # and a completion can only arrive after its id was recorded.
        if ev["prompt"] not in load_own_ids(self.args.ids):
            return
        for raw_name in ev["files"]:
            name = safe_basename(raw_name)
            if name is None:
                log(f"reject unsafe filename {raw_name!r} "
                    f"(seq {ev['seq']})")
                self.failures += 1
                continue
            if self.manifest.contains(ev["seq"], ev["prompt"], name):
                continue  # resend/replay: already fetched and displayed
            os.makedirs(self.args.out_dir, exist_ok=True)
            dest = os.path.join(self.args.out_dir, name)
            try:
                if os.path.isfile(dest) and os.path.getsize(dest) > 0:
                    # Runner may have downloaded it already; verify in
                    # place instead of fetching a second copy.
                    size, sha = os.path.getsize(dest), sha256_of(dest)
                else:
                    size, sha = download(ev["node"], name, dest,
                                         self.args.proxy)
            except Exception as e:
                log(f"FAILED seq {ev['seq']} {name}: {e}")
                self.failures += 1
                continue
            entry = {"seq": ev["seq"], "prompt": ev["prompt"],
                     "node": ev["node"], "name": name,
                     "file": os.path.abspath(dest), "bytes": size,
                     "sha256": sha, "fetched_at": int(time.time())}
            self.manifest.append(entry)
            # Sequential display: emit as soon as this file is ready,
            # in completion order; never batch-wait for later jobs.
            print(json.dumps(entry), flush=True)

    def run(self):
        args = self.args
        offset = 0 if args.from_start else self.state.offset
        if not args.from_start and self.state.inode is None:
            offset = os.path.getsize(args.log)  # first run: start at EOF
        inode = None if args.from_start else self.state.inode
        while True:
            try:
                st = os.stat(args.log)
            except OSError as e:
                if args.once:
                    log(f"log unreadable: {e}")
                    return 1
                time.sleep(args.poll)
                continue
            # Rotation/truncation: new inode or shrunk file -> restart.
            if inode is not None and (st.st_ino != inode
                                      or st.st_size < offset):
                offset = 0
            inode = st.st_ino
            if st.st_size > offset:
                with open(args.log, "rb") as f:
                    f.seek(offset)
                    data = f.read()
                # Only consume complete lines; keep a torn tail for
                # the next pass.
                cut = data.rfind(b"\n")
                if cut >= 0:
                    chunk = data[:cut + 1]
                    for line in chunk.decode("utf-8", "replace").splitlines():
                        self.handle_line(line)
                    offset += len(chunk)
                    self.state.save(inode, offset)
            if args.once:
                return 1 if self.failures else 0
            time.sleep(args.poll)


def main(argv=None):
    home = os.path.expanduser("~")
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--log", default=os.path.join(
        home, "workspace/chat/tae.log"))
    p.add_argument("--ids", default=os.path.join(
        home, "workspace/chat/my_prompt_ids.txt"))
    p.add_argument("--out-dir", default=os.path.join(
        home, "workspace/your_files"))
    p.add_argument("--manifest", default=os.path.join(
        home, "workspace/chat/comfy_fetch_manifest.jsonl"))
    p.add_argument("--state", default=os.path.join(
        home, "workspace/chat/comfy_fetch_state.json"))
    p.add_argument("--proxy", default=DEFAULT_PROXY,
                   help="egress proxy URL; '' for direct connection")
    p.add_argument("--poll", type=float, default=2.0,
                   help="log poll interval seconds (follow mode)")
    p.add_argument("--once", action="store_true",
                   help="process new log lines, then exit")
    p.add_argument("--from-start", action="store_true",
                   help="ignore saved offset and scan the whole log "
                        "(manifest dedupe still applies)")
    args = p.parse_args(argv)
    try:
        return Fetcher(args).run()
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
