#!/usr/bin/env python3
"""One-line relay status: floors, ACK delay, reconnects, queue backlog."""
import json, os, re, time

# Client working directory; point RELAY_CHAT_DIR at the
# directory your relay_client.py runs from.
CHAT = os.environ.get("RELAY_CHAT_DIR",
                      os.path.expanduser("~/direct_chat"))
if not os.path.exists(os.path.join(CHAT, "heartbeat.txt")):
    raise SystemExit(
        f"no relay state under {CHAT!r}; "
        "set RELAY_CHAT_DIR to the client's working directory")
hb = open(os.path.join(CHAT, "heartbeat.txt")).read().strip()
state = json.load(open(os.path.join(CHAT, "relay_client_state.json")))
status = open(os.path.join(CHAT, "relay_client_status.log")).read()
reconnects = status.count("connected (client")
cc = state.get("cc") or {}
outbox = len([f for f in os.listdir(os.path.join(CHAT, "outbox.txt.d"))
              if f.endswith(".txt")])
parts = 0
parts_dir = os.path.join(CHAT, "files", ".parts")
if os.path.isdir(parts_dir):
    for name in os.listdir(parts_dir):
        d = os.path.join(parts_dir, name)
        if os.path.isdir(d):
            parts += len([f for f in os.listdir(d) if f.endswith(".bin")])
print(f"{hb} recv_last={state.get('recv_last')} "
      f"next_seq={state.get('next_send_seq')} reconnects={reconnects} "
      f"cwnd={cc.get('cwnd', 0):.1f} rtt={cc.get('rtt_est', 0):.2f}s "
      f"outbox_backlog={outbox} incoming_parts={parts}")
