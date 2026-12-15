#!/usr/bin/env python3
"""Queue a file for sending via relay_client's outbox.d (FILE/CHUNK protocol).

Usage: python3 send_file.py <file> [--outbox <outbox.txt path>]
Writes ordered message files into <outbox>.d/; the running client sends
them in filename order as framed messages. The receiver reassembles and
verifies sha256.
"""
import argparse, base64, hashlib, json, os, sys, zlib

CHUNK = 49152  # raw bytes per chunk -> 65536 base64 chars
B64_LINE = 4000  # wrap base64 lines: the relay server truncates lines at 4096 bytes (confirmed 2026-12-14)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("file")
    ap.add_argument("--outbox", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "longtext_outbox.txt"))
    a = ap.parse_args()
    data = open(a.file, "rb").read()
    name = os.path.basename(a.file)
    sha = hashlib.sha256(data).hexdigest()
    chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)] or [b""]
    d = a.outbox + ".d"
    os.makedirs(d, exist_ok=True)
    existing = [f for f in os.listdir(d) if f[:4].isdigit()]
    base = max([int(f[:4]) for f in existing], default=-1) + 1
    with open(os.path.join(d, f"{base:04d}_{name}_header.txt"), "w") as f:
        f.write(f"FILE {name} {len(data)} {sha} {len(chunks)}")
    # Register the original so the client can answer SACK resend requests.
    registry_path = os.path.join(os.path.dirname(os.path.abspath(a.outbox)), "sent_files.json")
    registry = {}
    if os.path.exists(registry_path):
        try:
            registry = json.load(open(registry_path))
        except Exception:
            registry = {}
    registry[name] = os.path.abspath(a.file)
    with open(registry_path, "w") as f:
        json.dump(registry, f)
    for i, c in enumerate(chunks):
        b64 = base64.b64encode(c).decode()
        wrapped = "\n".join(b64[j:j + B64_LINE] for j in range(0, len(b64), B64_LINE))
        crc = zlib.crc32(c) & 0xffffffff
        with open(os.path.join(d, f"{base + 1 + i:04d}_{name}_chunk{i}.txt"), "w") as f:
            f.write(f"CHUNK {name} {i} {len(chunks)} {crc:08x}\n{wrapped}")
    print(f"queued {name}: {len(data)} bytes, {len(chunks)} chunks, sha256={sha}")

if __name__ == "__main__":
    main()
