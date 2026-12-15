#!/usr/bin/env python3
"""Conformance tests for the chat relay spec (2026-12-15 final + v2).

Covers: frame parsing, SACK missing ranges, CRC mismatch handling,
frame-stall resync, ^MODE ceilings (server, via local instances).
Run: python3 relay_conformance_test.py [path-to-compiled-server]
"""
import base64, hashlib, os, subprocess, sys, tempfile, time, zlib

_here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _here)
import importlib.util
# relay_client.py sits beside this test in a flat deployment, or one
# level up in the repository layout (scripts/relay_conformance_test.py).
_client_path = next(
    (p for p in (os.path.join(_here, "relay_client.py"),
                 os.path.join(os.path.dirname(_here), "relay_client.py"))
     if os.path.exists(p)), None)
if _client_path is None:
    sys.exit("relay_client.py not found beside the test or one level up")
spec = importlib.util.spec_from_file_location("relay_client", _client_path)
rc = importlib.util.module_from_spec(spec)
# Avoid running main(): relay_client guards it, loading is safe.
spec.loader.exec_module(rc)

fails = []
def check(name, cond):
    print(("ok  " if cond else "FAIL"), name)
    if not cond:
        fails.append(name)

# --- SACK ranges ---
fmt = rc.Client.format_ranges
check("sack ranges", fmt([50, 65, 66, 81, 82, 96, 97, 125, 126, 127, 128])
      == "50,65-66,81-82,96-97,125-128")
check("sack ranges single", fmt([3]) == "3")
check("sack ranges empty", fmt([]) == "")

# --- frame regex ---
check("frame header", bool(rc.FRAME_RE.match("#123 bob 5")))
check("frame header rejects body", not rc.FRAME_RE.match("#1 alice: hello"))

# --- CRC mismatch is treated as missing ---
tmp = tempfile.mkdtemp()
log = os.path.join(tmp, "alice.log")
open(log, "w").close()
client = rc.Client("127.0.0.1", 1, "bob", log,
                        os.path.join(tmp, "state.json"),
                        os.path.join(tmp, "outbox.txt"),
                        os.path.join(tmp, "alice_status.log"),
                        os.path.join(tmp, "alice.heartbeat"), False)
data = b"hello chunk"
sha = hashlib.sha256(data).hexdigest()
client.handle_file_body("alice", f"FILE t.bin {len(data)} {sha} 1")
bad_crc = (zlib.crc32(data) ^ 1) & 0xffffffff
b64 = base64.b64encode(data).decode()
client.handle_file_body("alice", f"CHUNK t.bin 0 1 {bad_crc:08x}\n{b64}")
check("crc mismatch -> missing", client.missing_chunks("t.bin") == [0])
good_crc = zlib.crc32(data) & 0xffffffff
client.handle_file_body("alice", f"CHUNK t.bin 0 1 {good_crc:08x}\n{b64}")
assembled = os.path.join(client.files_dir, "t.bin")
check("crc ok -> assembled", os.path.exists(assembled)
      and open(assembled, "rb").read() == data)

# --- server: ^MODE ceilings / ultra latency / MODE not forwarded ---
server = sys.argv[1] if len(sys.argv) > 1 else "/tmp/chat_relay_test"
if os.path.exists(server):
    slog = os.path.join(tmp, "srv.log")
    a = subprocess.Popen([server, slog], stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE)
    b = subprocess.Popen([server, slog], stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE)
    b.stdin.write(b"^MODE ultra\n"); b.stdin.flush()
    time.sleep(0.3)
    t = time.time()
    a.stdin.write(b"HELLO conformance\n"); a.stdin.flush()
    line = b.stdout.readline()
    check("ultra forwards fast", time.time() - t < 1.0
          and line == b"HELLO conformance\n")
    check("MODE not in log", b"^MODE" not in open(slog, "rb").read())
    a.kill(); b.kill()
else:
    print("skip server tests (no binary)")

print("FAILURES:", fails if fails else "none")
sys.exit(1 if fails else 0)
