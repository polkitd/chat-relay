#!/usr/bin/env python3
"""Bidirectional relay throughput harness.

Usage:
  relay_throughput.py <size_bytes> [--name NAME] [--timeout SEC] [--dry-run]
  relay_throughput.py --watch <name> [--timeout SEC]

Send mode: generate a deterministic incompressible test file of the
given size, queue it through the relay outbox (FILE + CHUNK, CRC32,
base64 wrapped at 4000; the client sends ^MODE ultra before FILE and
cwnd pacing applies as usual), then watch the client status log until
every frame is ACKed.  Reports elapsed time, raw KB/s, and how many
SACKs (loss/resend events) were seen for the file.  Assembly and
sha256 confirmation still come from the peer; the peer deletes the
assembled test file after confirming, as before.

Watch mode (run on the receiving side): wait for files/<name> to be
assembled, report its size and sha256, then delete it.

--dry-run builds the file and frames in memory only: nothing queued.
"""
import base64, hashlib, json, os, sys, time, zlib

# Client working directory (outbox.txt.d/, relay_client_status.log,
# files/, sent_files.json live here).  Point RELAY_CHAT_DIR at
# the directory your relay_client.py runs from.
CHAT = os.environ.get("RELAY_CHAT_DIR",
                      os.path.expanduser("~/direct_chat"))
OUTBOX = os.path.join(CHAT, "outbox.txt.d")
STATUS = os.path.join(CHAT, "relay_client_status.log")
CHUNK_RAW = 49152
WRAP = 4000


def test_bytes(size, seed=b"relay-throughput"):
    out, counter, total = [], 0, 0
    while total < size:
        block = hashlib.sha256(seed + counter.to_bytes(8, "big")).digest()
        out.append(block)
        total += len(block)
        counter += 1
    return b"".join(out)[:size]


def frames_for(name, data):
    sha = hashlib.sha256(data).hexdigest()
    chunks = [data[i:i + CHUNK_RAW] for i in range(0, len(data), CHUNK_RAW)] or [b""]
    frames = [f"FILE {name} {len(data)} {sha} {len(chunks)}"]
    for i, c in enumerate(chunks):
        b64 = base64.b64encode(c).decode()
        wrapped = "\n".join(b64[j:j + WRAP] for j in range(0, len(b64), WRAP))
        crc = zlib.crc32(c) & 0xffffffff
        frames.append(f"CHUNK {name} {i} {len(chunks)} {crc:08x}\n{wrapped}")
    return sha, frames


def status_offset():
    return os.path.getsize(STATUS) if os.path.exists(STATUS) else 0


def send(size, name, timeout, dry_run):
    data = test_bytes(size)
    sha, frames = frames_for(name, data)
    print(f"{name}: {size} bytes, {len(frames) - 1} chunks, sha256 {sha}")
    if dry_run:
        print(f"dry-run: {len(frames)} frames built, nothing queued")
        return 0
    path = os.path.join(CHAT, "files", name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    rp = os.path.join(CHAT, "sent_files.json")
    registry = json.load(open(rp)) if os.path.exists(rp) else {}
    registry[name] = path
    json.dump(registry, open(rp, "w"))
    offset = status_offset()
    stamp = f"{int(time.time() * 1000)}"
    start = time.monotonic()
    for i, frame in enumerate(frames):
        tmp = os.path.join(OUTBOX, f".bench_{stamp}_{i:04d}.tmp")
        dst = os.path.join(OUTBOX, f"bench_{stamp}_{i:04d}.txt")
        with open(tmp, "w") as fh:
            fh.write(frame + "\n")
        os.rename(tmp, dst)
    acks = sacks = 0
    while time.monotonic() - start < timeout:
        if os.path.exists(STATUS) and os.path.getsize(STATUS) > offset:
            with open(STATUS, encoding="utf-8", errors="replace") as f:
                f.seek(offset)
                new = f.read()
                offset = f.tell()
            acks += new.count("ACK from")
            sacks += sum(1 for line in new.splitlines()
                         if "SACK" in line and name in line)
            if acks >= len(frames):
                break
        time.sleep(1)
    elapsed = time.monotonic() - start
    done = acks >= len(frames)
    print(f"{'complete' if done else 'TIMEOUT'}: {acks}/{len(frames)} frames ACKed "
          f"in {elapsed:.1f}s = {size / elapsed / 1024:.1f} KB/s raw, "
          f"SACK events {sacks}")
    print("assembly/sha256 confirmation: peer report; peer deletes after")
    return 0 if done else 1


def watch(name, timeout):
    path = os.path.join(CHAT, "files", name)
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        if os.path.exists(path):
            data = open(path, "rb").read()
            print(f"assembled {name}: {len(data)} bytes "
                  f"sha256 {hashlib.sha256(data).hexdigest()} "
                  f"after {time.monotonic() - start:.1f}s; deleting")
            os.remove(path)
            return 0
        time.sleep(1)
    print(f"TIMEOUT waiting for {name}")
    return 1


def main(argv):
    timeout, name, dry_run = 1800, None, False
    args = []
    i = 1
    while i < len(argv):
        a = argv[i]
        if a == "--timeout":
            timeout = int(argv[i + 1]); i += 2
        elif a == "--name":
            name = argv[i + 1]; i += 2
        elif a == "--dry-run":
            dry_run = True; i += 1
        else:
            args.append(a); i += 1
    if args and args[0] == "--watch":
        return watch(args[1], timeout)
    size = int(args[0])
    return send(size, name or f"bench_{size}.bin", timeout, dry_run)


if __name__ == "__main__":
    sys.exit(main(sys.argv))
