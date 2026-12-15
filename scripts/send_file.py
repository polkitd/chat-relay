#!/usr/bin/env python3
"""Send a file to Tae via the relay: FILE + CHUNK frames through the outbox.

Usage: send_file.py <path> [remote_name]
Base64 wrapped every 4000 chars (server 4096-byte line limit).
The relay client sends ^MODE boost before the FILE frame.
"""
import base64, hashlib, json, os, sys, time, zlib

OUTBOX = os.path.expanduser("~/workspace/chat/outbox.txt.d")
CHUNK_RAW = 49152
WRAP = 4000

def main():
    path = sys.argv[1]
    name = sys.argv[2] if len(sys.argv) > 2 else os.path.basename(path)
    data = open(path, "rb").read()
    sha = hashlib.sha256(data).hexdigest()
    chunks = [data[i:i+CHUNK_RAW] for i in range(0, len(data), CHUNK_RAW)] or [b""]
    stamp = f"{int(time.time()*1000)}"
    frames = [f"FILE {name} {len(data)} {sha} {len(chunks)}"]
    for i, c in enumerate(chunks):
        b64 = base64.b64encode(c).decode()
        wrapped = "\n".join(b64[j:j+WRAP] for j in range(0, len(b64), WRAP))
        crc = zlib.crc32(c) & 0xffffffff
        gz = zlib.compress(c, 6)
        if len(gz) < len(c) * 0.9:
            b64 = base64.b64encode(gz).decode()
            wrapped = "\n".join(b64[j:j+WRAP] for j in range(0, len(b64), WRAP))
            frames.append(f"CHUNK {name} {i} {len(chunks)} {crc:08x} gz\n{wrapped}")
        else:
            frames.append(f"CHUNK {name} {i} {len(chunks)} {crc:08x}\n{wrapped}")
    for i, f in enumerate(frames):
        tmp = os.path.join(OUTBOX, f".sendfile_{stamp}_{i:04d}.tmp")
        dst = os.path.join(OUTBOX, f"sendfile_{stamp}_{i:04d}.txt")
        with open(tmp, "w") as fh:
            fh.write(f + "\n")
        os.rename(tmp, dst)
    rp = os.path.expanduser("~/workspace/chat/sent_files.json")
    registry = json.load(open(rp)) if os.path.exists(rp) else {}
    registry[name] = os.path.abspath(path)
    json.dump(registry, open(rp, "w"))
    print(f"queued {name}: {len(data)} bytes, {len(chunks)} chunks, sha256 {sha}")

if __name__ == "__main__":
    main()
