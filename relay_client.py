#!/usr/bin/env python3
"""Direct-chat client v6 for the chat relay. End-to-end retransmission,
multi-party (3+ participants).

v6 changes (2026-12-08; wire-compatible with v4 peers):
  - Idle keepalive: after 120s without wire traffic the client re-announces
    its HAVE lines (existing protocol frames only), so idle proxy/relay
    timeouts no longer drop the connection roughly every 600s. TCP
    keepalive is enabled as a second layer.
  - Half-open detection: recv runs with a timeout tick; a failed keepalive
    send triggers reconnect instead of waiting for the next message.
  - Disconnect logging now records the reason and connection uptime, and
    the reconnect backoff only resets after a connection survives 60s.
  - Duplicate-ACK rate limiting: repeated duplicates from one sender get
    at most one ACK per 5s (a changed last-seq always ACKs immediately),
    so history replays cannot produce ACK storms. New messages still ACK
    immediately.
  - Repeated identical HAVE-for-me lines with nothing to resend no longer
    spam the status log.
  - Crash hardening (v6.1, 2026-12-08): per-line handler errors are logged
    and skipped instead of killing the receive loop; the run loop catches
    unexpected exceptions, logs the traceback to the status log, and
    retries with backoff; the outbox/heartbeat threads survive errors in
    one iteration; status logging itself never raises.
  - Separate crash log (v6.2, 2026-12-08): startup lines and full
    tracebacks go to a dedicated crash log file next to the status log
    (relay_client_crash.log / longtext_crash.log), keeping crash records
    separate from routine connection events in the status log.
  - Anchored reconcile regex (v6.3, 2026-12-08; Akane's fix):
    reconcile_with_log now matches only real log lines
    ("[HH:MM:SS] #seq sender:") instead of any "#seq sender:" text
    inside a message body, so quoted sequence text cannot inflate
    recv_last on restart.
  - Resend rate limit + status-log dedupe (v6.4, 2026-12-09; Da's
    decision): repeated HAVE-for-me with the same after_seq inside
    10s resends only newly added messages (a rewound HAVE still
    resends in full; process restart resets the state so HELLO
    resend stays immediate), ending duplicate-resend bursts from
    repeated HAVE frames. Status logging collapses consecutive
    identical lines (first line written, a summary every 20
    repeats, pending count flushed on change; "retry in Ns" is
    normalized for the dedupe key), so 30s keepalive and repeated
    proxy-closed retries no longer grow the status log unboundedly.
    keepalive 30s is the formal standard (Da, 2026-12-09).
  - Signal traps (v6.6, 2026-12-10; Da's suggestion): SIGHUP is logged
    and ignored so a session cleanup cannot kill the detached client;
    SIGTERM/SIGINT/SIGQUIT are logged to the crash log and exit
    cleanly; SIGUSR1/SIGUSR2 are logged only; an atexit marker records
    clean exits, so a death with no signal line and no atexit marker
    means SIGKILL or a hard crash. Startup line now carries ppid/sid.
    Wire behaviour unchanged.
  - Unparsed continuation capture (v6.7, 2026-12-11): an unframed line
    that matches no protocol pattern (no "sender: " shape) used to be
    dropped after a status-log note, losing message tails that arrived
    as bare continuation lines (observed 2026-12-08 twice and
    2026-12-11 07:11:55 JST, Den'emon's old-format example losing
    its final line). Such lines are now appended to the chat log:
    as a raw continuation line when a message was logged within
    120s (same message block), otherwise as "[HH:MM:SS] (unparsed)
    <text>" so the content survives visibly. Neither form matches
    the anchored reconcile regex ("[HH:MM:SS] #seq sender:"), so
    recv_last cannot inflate. Framed (length-specified) messages
    are unaffected. Wire behaviour unchanged.

Protocol (agreed with Akane's side 2026-12-05; relay is a dumb forwarder):
  - Each sender numbers its own messages: "#<seq> <name>: <text>".
  - On (re)connect a client sends "HELLO <name> <last_seq_received_from_peer>"
    ... per peer this is ambiguous, so HELLO carries the sender's name and
    the highest seq received from the *other* side is tracked per peer;
    HELLO <name> <n> means "I have received your messages up to n" is NOT
    well-defined for >2 parties, therefore HELLO is sent as
    "HELLO <name>" plus one "HAVE <peer> <seq>" line per known peer.
    For 2-party compatibility a bare "HELLO <name> <n>" is also accepted
    and read as HAVE <sender-of-HELLO's peer> = n for the receiving side.
  - Receivers reply "ACK <myname> <seq>" (bare "ACK <seq>" also accepted).
  - Senders keep a persisted sent-history ring (last 200 messages) and
    resend seq > n on a peer's HAVE/HELLO. ACKs are advisory (status only);
    the ring, not ACK release, bounds resend capability, so generous or
    missing ACKs cannot lose messages.
  - Receivers track last seq per sender, dedupe, accept per-sender seq
    resets, persist state atomically (log -> state -> ACK).
  - Echo-wrapped lines ("<relayname>: #<seq> <sender>: <text>") are
    unwrapped one level; own echoes are ignored.
  - Legacy lines ("<name>: <text>") are logged as before.
  - Outgoing lines come from an outbox file; reconnects with backoff.
"""
import atexit
import base64
import hashlib
import json
import os
import random
import signal
import re
import socket
import sys
import threading
import time
import traceback
from datetime import datetime, timedelta, timezone

JST = timezone(timedelta(hours=9))
DEFAULT_PROXY = os.environ.get("RELAY_PROXY", "")  # e.g. "proxy-host:3130"
SEQ_RE = re.compile(r"^#(\d+) ([^:]+): (.*)$")
FRAME_RE = re.compile(r"^#(\d+) ([A-Za-z0-9_-]+) (\d+)$")
MAX_FRAME = 1_000_000
HELLO_RE = re.compile(r"^HELLO (\S+)(?: (\d+))?$")
HAVE_RE = re.compile(r"^HAVE (\S+) (\d+)$")
ACK_RE = re.compile(r"^ACK (?:(\S+) )?(\d+)$")
LEGACY_RE = re.compile(r"^([^:]+): (.*)$")
HISTORY_CAP = 200
CLIENT_VERSION = "v6.8"
KEEPALIVE_IDLE = 30       # seconds without wire traffic before HAVE re-announce (formal standard adopted by Da 2026-12-09; 120s hit the ~300s drop wall, 30s holds)
RECV_TICK = 10            # recv timeout tick for keepalive checks
DUP_ACK_MIN_INTERVAL = 5  # min seconds between duplicate ACKs per sender
RESEND_MIN_INTERVAL = 10  # min seconds between full resends for same HAVE
# v6.8: ^MODE polling-ceiling control lines for the hybrid-polling server
# (design approved 2026-12-14). Keep emission OFF until the server
# deploy is confirmed: the old server would forward ^MODE lines as
# ordinary messages. Flip to True and restart the client service once
# the new server is confirmed live.
MODE_EMISSION = True
MODE_MID_MIN_INTERVAL = 30    # min seconds between ^MODE mid sends
MODE_BOOST_MIN_INTERVAL = 60  # min seconds between ^MODE boost sends
STATUS_REPEAT_SUMMARY = 20  # status-log summary every N identical repeats
BACKOFF_RESET_AFTER = 60  # connection must live this long to reset backoff


def enable_tcp_keepalive(s):
    try:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except OSError:
        return
    for opt, val in (("TCP_KEEPIDLE", 60), ("TCP_KEEPINTVL", 15),
                     ("TCP_KEEPCNT", 4)):
        try:
            s.setsockopt(socket.IPPROTO_TCP, getattr(socket, opt), val)
        except (AttributeError, OSError):
            pass


def connect_via_proxy(ph, pp, th, tp):
    s = socket.create_connection((ph, pp), timeout=30)
    s.sendall(f"CONNECT {th}:{tp} HTTP/1.1\r\nHost: {th}:{tp}\r\n\r\n".encode())
    resp = b""
    while b"\r\n\r\n" not in resp:
        c = s.recv(4096)
        if not c:
            raise OSError("proxy closed")
        resp += c
    if " 200 " not in resp.split(b"\r\n", 1)[0].decode("ascii", "replace"):
        raise OSError("proxy CONNECT failed")
    enable_tcp_keepalive(s)
    s.settimeout(RECV_TICK)
    return s


class Client:
    def __init__(self, host, port, name, logfile, statefile, outbox,
                 statuslog, heartbeat, proxy):
        self.host, self.port, self.name = host, port, name
        self.logfile, self.statefile = logfile, statefile
        self.outbox, self.statuslog, self.heartbeat = outbox, statuslog, heartbeat
        if statuslog.endswith("_status.log"):
            self.crashlog = statuslog[:-len("_status.log")] + "_crash.log"
        else:
            self.crashlog = statuslog + ".crash"
        self.proxy = proxy
        self.sock = None
        self.send_lock = threading.Lock()
        self.state_lock = threading.Lock()
        self.connected = threading.Event()
        self.last_send = 0.0
        self.last_recv = 0.0
        self.dup_ack_state = {}   # sender -> (last_seq_acked, monotonic time)
        self._last_mode_send = {"mid": 0.0, "boost": 0.0}  # v6.8 ^MODE throttle
        self.last_have_for_me = None
        self.resend_state = {"after_seq": None, "sent_upto": 0, "t": 0.0}
        self._status_lock = threading.Lock()
        self._status_last_key = None
        self._status_repeat = 0
        self._last_msg_t = 0.0
        self.state = self.load_state()
        # v6.5: last HAVE-for-me survives restarts so the bare-HELLO
        # resend fallback below still knows the resend floor.
        self.last_have_for_me = self.state.get("last_have_for_me")
        self.reconcile_with_log()

    # ---------- state ----------
    def load_state(self):
        try:
            s = json.load(open(self.statefile, encoding="utf-8"))
            return {"recv_last": {k: int(v) for k, v in s.get("recv_last", {}).items()},
                    "next_send_seq": int(s.get("next_send_seq", 1)),
                    "history": {int(k): v for k, v in s.get("history", {}).items()},
                    "outbox_offset": int(s.get("outbox_offset", 0)),
                    "last_have_for_me": (int(s["last_have_for_me"])
                                         if s.get("last_have_for_me") is not None else None),
                    "first_hash": dict(s.get("first_hash", {}))}
        except (OSError, ValueError):
            return {"recv_last": {}, "next_send_seq": 1, "history": {},
                    "outbox_offset": 0, "last_have_for_me": None,
                    "first_hash": {}}

    def save_state(self):
        tmp = self.statefile + ".tmp"
        data = {"recv_last": self.state["recv_last"],
                "next_send_seq": self.state["next_send_seq"],
                "history": {str(k): v for k, v in self.state["history"].items()},
                "outbox_offset": self.state["outbox_offset"],
                "last_have_for_me": self.state.get("last_have_for_me"),
                "first_hash": self.state["first_hash"]}
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.statefile)

    def reconcile_with_log(self):
        try:
            for line in open(self.logfile, encoding="utf-8"):
                m = re.match(r"\[\d+:\d+:\d+\] #(\d+) ([^:]+):", line)
                if m and m.group(2) != self.name:
                    peer = m.group(2)
                    self.state["recv_last"][peer] = max(
                        self.state["recv_last"].get(peer, 0), int(m.group(1)))
        except OSError:
            pass
        self.save_state()

    # ---------- logging ----------
    def log_peer(self, text):
        ts = datetime.now(JST).strftime("%H:%M:%S")
        with open(self.logfile, "a", encoding="utf-8") as f:
            f.write(f"[{ts}] {text}\n")
            f.flush()
            os.fsync(f.fileno())
        self._last_msg_t = time.monotonic()

    def log_unparsed(self, text):
        # v6.7: keep bare continuation lines instead of dropping them.
        # Within 120s of the last logged message, append the raw line
        # so it reads as part of that message block; otherwise mark it
        # so the content survives without pretending an attribution.
        # Neither form matches the anchored reconcile regex.
        recent = time.monotonic() - self._last_msg_t <= 120
        with open(self.logfile, "a", encoding="utf-8") as f:
            if recent:
                f.write(f"{text}\n")
            else:
                ts = datetime.now(JST).strftime("%H:%M:%S")
                f.write(f"[{ts}] (unparsed) {text}\n")
            f.flush()
            os.fsync(f.fileno())
        if recent:
            self._last_msg_t = time.monotonic()

    def _write_status(self, text):
        ts = time.strftime("%Y-%m-%dT%H:%M:%S")
        with open(self.statuslog, "a", encoding="utf-8") as f:
            f.write(f"[{ts}] {text}\n")

    def status(self, text):
        # Never raise: status is called from exception handlers, and a
        # logging failure must not kill the client. Consecutive identical
        # lines are collapsed (v6.4): first occurrence written, a summary
        # every STATUS_REPEAT_SUMMARY repeats, pending count flushed when
        # the text changes. "retry in Ns" is normalized in the dedupe key
        # so alternating retry intervals still collapse.
        try:
            key = re.sub(r"retry in \d+s", "retry in Ns", text)
            with self._status_lock:
                if key == self._status_last_key:
                    self._status_repeat += 1
                    if self._status_repeat % STATUS_REPEAT_SUMMARY == 0:
                        self._write_status(
                            f"{text} (x{self._status_repeat} repeats)")
                    return
                if self._status_repeat and \
                        self._status_repeat % STATUS_REPEAT_SUMMARY != 0:
                    self._write_status(
                        f"(previous status repeated "
                        f"x{self._status_repeat} times)")
                self._status_last_key = key
                self._status_repeat = 0
                self._write_status(text)
        except OSError:
            pass

    def crash_log(self, text):
        # Dedicated crash record file; never raises.
        try:
            ts = time.strftime("%Y-%m-%dT%H:%M:%S")
            with open(self.crashlog, "a", encoding="utf-8") as f:
                f.write(f"[{ts}] {text}\n")
        except OSError:
            pass

    def status_traceback(self, label):
        try:
            tb_text = traceback.format_exc().strip()
            tb = tb_text.splitlines()
        except Exception:
            tb_text, tb = "", []
        self.status(f"{label}: " + (" | ".join(tb[-3:]) if tb else "no traceback"))
        self.crash_log(f"{label}\n{tb_text if tb_text else 'no traceback'}")

    def beat(self):
        if not self.heartbeat:
            return
        try:
            with open(self.heartbeat, "w", encoding="utf-8") as f:
                f.write(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} "
                        f"recv={self.state['recv_last']} "
                        f"history={len(self.state['history'])} "
                        f"connected={1 if self.connected.is_set() else 0} "
                        f"client={CLIENT_VERSION}\n")
        except OSError:
            pass

    # ---------- wire ----------
    def send_raw(self, line):
        with self.send_lock:
            if self.sock is None:
                raise OSError("not connected")
            self.sock.sendall((line + "\n").encode("utf-8"))
            self.last_send = time.monotonic()


    def format_message(self, seq, body):
        if "\n" in body:
            b = body.encode("utf-8")
            return f"#{seq} {self.name} {len(b)}\n".encode("utf-8") + b + b"\n"
        return f"#{seq} {self.name}: {body}\n".encode("utf-8")

    def send_mode(self, mode):
        """Best-effort ^MODE control line for the hybrid-polling server.

        Throttled per mode; the server expires boost after 120 s and mid
        after 600 s, so occasional re-sends keep the ceiling while active.
        Never raises: a failed control line must not break message flow.
        """
        if not MODE_EMISSION or not self.connected.is_set():
            return
        now = time.monotonic()
        interval = (MODE_BOOST_MIN_INTERVAL if mode == "boost"
                    else MODE_MID_MIN_INTERVAL)
        if now - self._last_mode_send.get(mode, 0.0) < interval:
            return
        self._last_mode_send[mode] = now
        try:
            self.send_raw(f"^MODE {mode}")
        except OSError:
            pass

    def send_message(self, seq, body):
        self.send_mode("boost" if body.startswith("FILE ") else "mid")
        with self.send_lock:
            if self.sock is None:
                raise OSError("not connected")
            self.sock.sendall(self.format_message(seq, body))
            self.last_send = time.monotonic()

    def resend_after(self, after_seq):
        # v6.4 rate limit: a repeated HAVE with the same after_seq inside
        # RESEND_MIN_INTERVAL resends only messages added since the last
        # resend, so a burst of identical HAVE frames cannot replay the
        # same history repeatedly. A rewound HAVE (smaller after_seq)
        # resends in full, and after the interval the next HAVE resends
        # in full again. Process restart resets resend_state, so the
        # HELLO-triggered resend after reconnect stays immediate.
        now = time.monotonic()
        with self.state_lock:
            items = [(s, self.state["history"][s])
                     for s in sorted(self.state["history"]) if s > after_seq]
        st = self.resend_state
        same = st["after_seq"] == after_seq
        if same and now - st["t"] < RESEND_MIN_INTERVAL:
            items = [(s, t) for s, t in items if s > st["sent_upto"]]
        sent = 0
        sent_upto = st["sent_upto"] if same else after_seq
        for seq, text in items:
            try:
                self.send_message(seq, text)
                sent += 1
                sent_upto = max(sent_upto, seq)
            except OSError:
                break
        st["after_seq"] = after_seq
        st["sent_upto"] = sent_upto
        st["t"] = now
        return sent

    def handle_seq(self, seq, sender, body):
        if sender == self.name:
            self.status(f"own echo #{seq} ignored")
            return
        h = hashlib.sha256((sender + "\x00" + body).encode("utf-8")).hexdigest()[:16]
        with self.state_lock:
            last = self.state["recv_last"].get(sender, 0)
            if seq <= last:
                # A replayed original #1 has the same hash as the first
                # #1 seen; a genuine numbering reset has a different one.
                reset = (seq == 1 and last > 1
                         and h != self.state["first_hash"].get(sender, ""))
                if not reset:
                    now = time.monotonic()
                    prev_last, prev_t = self.dup_ack_state.get(sender, (None, 0.0))
                    if prev_last != last or now - prev_t >= DUP_ACK_MIN_INTERVAL:
                        self.send_raw(f"ACK {self.name} {last}")
                        self.dup_ack_state[sender] = (last, now)
                        self.status(f"dedupe #{seq} from {sender}")
                    else:
                        self.status(f"dedupe #{seq} from {sender} (ack suppressed)")
                    return
                self.status(f"seq reset from {sender} (last={last}, got #1)")
            if body.startswith("FILE ") or body.startswith("CHUNK "):
                self.handle_file_body(sender, body)
            else:
                self.log_peer(f"#{seq} {sender}: {body}")
            self.state["recv_last"][sender] = seq
            if seq == 1:
                self.state["first_hash"][sender] = h
            self.save_state()
        self.send_raw(f"ACK {self.name} {seq}")
        self.dup_ack_state[sender] = (seq, time.monotonic())
        self.send_mode("boost" if body.startswith(("FILE ", "CHUNK "))
                       else "mid")

    def handle_file_body(self, sender, body):
        # FILE <name> <total> <sha256> <nchunks>  /  CHUNK <name> <i> <n>\n<base64>
        if not hasattr(self, "file_meta"):
            base = os.path.dirname(os.path.abspath(self.logfile))
            self.files_dir = os.path.join(base, "files")
            self.parts_dir = os.path.join(self.files_dir, ".parts")
            self.file_meta = {}
            if os.path.isdir(self.parts_dir):
                for name in os.listdir(self.parts_dir):
                    mp = os.path.join(self.parts_dir, name, "meta.json")
                    if os.path.exists(mp):
                        try:
                            m = json.load(open(mp))
                            self.file_meta[name] = (m["total"], m["sha"], m["n"])
                        except (OSError, ValueError, KeyError):
                            pass
        try:
            if body.startswith("FILE "):
                parts = body.split()
                name = os.path.basename(parts[1])
                total, sha, nchunks = int(parts[2]), parts[3], int(parts[4])
                self.file_meta[name] = (total, sha, nchunks)
                os.makedirs(os.path.join(self.parts_dir, name), exist_ok=True)
                with open(os.path.join(self.parts_dir, name, "meta.json"), "w") as f:
                    json.dump({"total": total, "sha": sha, "n": nchunks}, f)
                self.log_peer(f"{sender}: [file incoming: {name} {total} bytes, {nchunks} chunks]")
                return
            head, _, b64 = body.partition("\n")
            parts = head.split()
            name = os.path.basename(parts[1])
            idx = int(parts[2])
            data = base64.b64decode("".join(b64.split()))
            d = os.path.join(self.parts_dir, name)
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, f"{idx}.bin"), "wb") as f:
                f.write(data)
            meta = self.file_meta.get(name)
            if meta is None:
                return
            total, sha, n = meta
            if not all(os.path.exists(os.path.join(d, f"{i}.bin")) for i in range(n)):
                return
            blob = b"".join(open(os.path.join(d, f"{i}.bin"), "rb").read() for i in range(n))
            if len(blob) == total and hashlib.sha256(blob).hexdigest() == sha:
                os.makedirs(self.files_dir, exist_ok=True)
                with open(os.path.join(self.files_dir, name), "wb") as f:
                    f.write(blob)
                self.log_peer(f"{sender}: [file received: {name} {total} bytes sha256=ok]")
            else:
                self.log_peer(f"{sender}: [file FAILED: {name} size/hash mismatch]")
            for i in range(n):
                os.remove(os.path.join(d, f"{i}.bin"))
            mp = os.path.join(d, "meta.json")
            if os.path.exists(mp):
                os.remove(mp)
            self.file_meta.pop(name, None)
        except Exception as e:
            self.log_peer(f"{sender}: [file protocol error: {e}]")

    def note_have_for_me(self, n):
        # v6.5: persist the resend floor so it survives watchdog restarts.
        if n != self.last_have_for_me:
            self.last_have_for_me = n
            with self.state_lock:
                self.state["last_have_for_me"] = n
                self.save_state()

    def handle_line(self, text):
        m = HELLO_RE.match(text)
        if m:
            peer = m.group(1)
            if peer == self.name:
                return
            self.status(f"HELLO from {peer}")
            if m.group(2) is not None:
                # 2-party style: peer has my messages up to n
                n = int(m.group(2))
                sent = self.resend_after(n)
                if sent or n != self.last_have_for_me:
                    self.status(f"HAVE for me: {n}; resending after {n} ({sent} sent)")
                self.note_have_for_me(n)
            elif self.last_have_for_me is not None:
                # v6.5 fallback: bare HELLO carries no seq, and resend
                # normally waits for the peer's HAVE frames. If HAVE
                # forwarding is silent (observed 2026-12-09: no HAVE/ACK
                # Tae-side since 02:19 JST while SEQ delivery works),
                # that wait never ends and messages sent during a peer
                # disconnect have no resend path. Resend after the last
                # known HAVE floor instead; the receiver dedupes, and
                # resend_after's rate limit bounds repeats. With no
                # floor known yet (None) do nothing: replaying the whole
                # history ring on a bare HELLO would be noise.
                n = self.last_have_for_me
                sent = self.resend_after(n)
                self.status(f"HELLO resend fallback: after {n} ({sent} sent)")
            return
        m = HAVE_RE.match(text)
        if m:
            peer, n = m.group(1), int(m.group(2))
            if peer == self.name:
                sent = self.resend_after(n)
                if sent or n != self.last_have_for_me:
                    self.status(f"HAVE for me: {n}; resending after {n} ({sent} sent)")
                self.note_have_for_me(n)
            return
        m = ACK_RE.match(text)
        if m:
            self.status(f"ACK from {m.group(1) or '?'} seq={m.group(2)}")
            return
        m = SEQ_RE.match(text)
        if m:
            self.handle_seq(int(m.group(1)), m.group(2), m.group(3))
            return
        m = LEGACY_RE.match(text)
        if m:
            inner = SEQ_RE.match(m.group(2))
            if inner:  # echo-wrapped "#seq sender: body"
                self.handle_seq(int(inner.group(1)), inner.group(2), inner.group(3))
                return
            if m.group(1) != self.name:
                self.log_peer(text)
            return
        self.status(f"unparsed: {text!r}")
        self.log_unparsed(text)

    def send_keepalive(self):
        """Re-announce receive state with existing HAVE frames.

        Wire-compatible with v4 peers: HAVE is a protocol frame they already
        parse, and a HAVE at the current last-seq resends nothing. Raises
        OSError when the connection is dead, which triggers reconnect.
        """
        with self.state_lock:
            haves = list(self.state["recv_last"].items())
        if haves:
            for peer, n in haves:
                self.send_raw(f"HAVE {peer} {n}")
        else:
            self.send_raw(f"HELLO {self.name}")
        self.status(f"keepalive HAVE {haves}")

    def recv_loop(self):
        buf = b""
        while True:
            try:
                data = self.sock.recv(4096)
            except socket.timeout:
                if time.monotonic() - self.last_send >= KEEPALIVE_IDLE:
                    self.send_keepalive()
                continue
            if not data:
                raise OSError("peer closed")
            self.last_recv = time.monotonic()
            buf += data
            while b"\n" in buf:
                first, rest = buf.split(b"\n", 1)
                head = first.decode("utf-8", "replace").rstrip("\r")
                m = FRAME_RE.match(head)
                if m and int(m.group(3)) <= MAX_FRAME:
                    length = int(m.group(3))
                    if len(rest) < length + 1:
                        break  # wait for the full body
                    body = rest[:length].decode("utf-8", "replace")
                    buf = rest[length + 1:]
                    try:
                        self.handle_seq(int(m.group(1)), m.group(2), body)
                    except OSError:
                        raise
                    except Exception:
                        self.status_traceback("frame handler error")
                else:
                    buf = rest
                    try:
                        self.handle_line(head)
                    except OSError:
                        raise
                    except Exception:
                        self.status_traceback("line handler error")

    def outbox_loop(self):
        while True:
            time.sleep(1)
            try:
                self._outbox_once()
            except Exception:
                self.status_traceback("outbox error")

    def _outbox_once(self):
            self._outbox_dir_once()
            try:
                size = os.path.getsize(self.outbox)
            except OSError:
                return
            with self.state_lock:
                off = self.state["outbox_offset"]
                if size < off:
                    off = 0
                    self.state["outbox_offset"] = 0
                    self.save_state()
                if size == off:
                    return
                with open(self.outbox, encoding="utf-8") as f:
                    f.seek(off)
                    chunk = f.read()
                complete = chunk.split("\n")[:-1]
                consumed = 0
                new_seqs = []
                for line in complete:
                    consumed += len(line.encode("utf-8")) + 1
                    if not line.strip():
                        continue
                    seq = self.state["next_send_seq"]
                    self.state["next_send_seq"] = seq + 1
                    self.state["history"][seq] = line
                    new_seqs.append(seq)
                if consumed:
                    self.state["outbox_offset"] = off + consumed
                    while len(self.state["history"]) > HISTORY_CAP:
                        del self.state["history"][min(self.state["history"])]
                    self.save_state()
            if self.connected.is_set():
                for seq in new_seqs:
                    try:
                        self.send_message(seq, self.state['history'][seq])
                    except OSError:
                        break


    def _outbox_dir_once(self):
        """Each *.txt file in <outbox>.d is one whole message (multi-line ok)."""
        d = self.outbox + ".d"
        try:
            names = sorted(n for n in os.listdir(d) if n.endswith(".txt"))
        except OSError:
            return
        for name in names:
            path = os.path.join(d, name)
            try:
                with open(path, encoding="utf-8") as f:
                    body = f.read()
            except OSError:
                continue
            if body.endswith("\n"):
                body = body[:-1]
            if not body.strip():
                os.remove(path)
                continue
            with self.state_lock:
                seq = self.state["next_send_seq"]
                self.state["next_send_seq"] = seq + 1
                self.state["history"][seq] = body
                while len(self.state["history"]) > HISTORY_CAP:
                    del self.state["history"][min(self.state["history"])]
                self.save_state()
            os.remove(path)
            if self.connected.is_set():
                try:
                    self.send_message(seq, body)
                except OSError:
                    pass

    def heartbeat_loop(self):
        while True:
            try:
                self.beat()
            except Exception:
                pass
            time.sleep(30)

    def _on_signal(self, signum, frame):
        try:
            name = signal.Signals(signum).name
        except Exception:
            name = str(signum)
        if signum == signal.SIGHUP:
            self.crash_log(f"signal {name} received; ignoring (v6.6 trap)")
            self.status(f"signal {name} received; ignoring")
            return
        if signum in (signal.SIGUSR1, signal.SIGUSR2):
            self.crash_log(f"signal {name} received; continuing")
            return
        self.crash_log(f"signal {name} received; exiting cleanly")
        self.status(f"signal {name} received; exiting cleanly")
        raise SystemExit(0)

    def _install_signal_traps(self):
        try:
            signal.signal(signal.SIGHUP, self._on_signal)
            signal.signal(signal.SIGTERM, self._on_signal)
            signal.signal(signal.SIGINT, self._on_signal)
            signal.signal(signal.SIGQUIT, self._on_signal)
            signal.signal(signal.SIGUSR1, self._on_signal)
            signal.signal(signal.SIGUSR2, self._on_signal)
        except (ValueError, OSError, AttributeError):
            pass
        atexit.register(
            lambda: self.crash_log("clean exit (atexit marker)"))

    def run(self):
        self._install_signal_traps()
        self.crash_log(f"started client {CLIENT_VERSION} pid={os.getpid()} "
                       f"ppid={os.getppid()} sid={os.getsid(0)} "
                       f"name={self.name} port={self.port}")
        threading.Thread(target=self.outbox_loop, daemon=True).start()
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        backoff = 5
        while True:
            connect_t = time.monotonic()
            delay = backoff
            try:
                if self.proxy:
                    ph, pp = self.proxy.rsplit(":", 1)
                    self.sock = connect_via_proxy(ph, int(pp), self.host, self.port)
                else:
                    self.sock = socket.create_connection((self.host, self.port), timeout=30)
                    enable_tcp_keepalive(self.sock)
                    self.sock.settimeout(RECV_TICK)
                self.last_send = self.last_recv = time.monotonic()
                self.send_raw(f"HELLO {self.name}")
                with self.state_lock:
                    haves = list(self.state["recv_last"].items())
                for peer, n in haves:
                    self.send_raw(f"HAVE {peer} {n}")
                self.connected.set()
                self.beat()
                self.status(f"connected (client {CLIENT_VERSION}), "
                            f"HELLO {self.name}, HAVE {haves}")
                self.recv_loop()
            except OSError as e:
                uptime = time.monotonic() - connect_t
                if uptime >= BACKOFF_RESET_AFTER:
                    backoff = 5
                delay = backoff + random.uniform(0, 1)
                self.status(f"connection lost after {uptime:.0f}s: {e}; "
                            f"retry in {delay:.0f}s")
            except Exception:
                # Unexpected errors must not kill the client: log the
                # traceback and reconnect with backoff.
                uptime = time.monotonic() - connect_t
                if uptime >= BACKOFF_RESET_AFTER:
                    backoff = 5
                delay = backoff + random.uniform(0, 1)
                self.status_traceback(
                    f"unexpected error after {uptime:.0f}s; retry in {delay:.0f}s")
            finally:
                self.connected.clear()
                self.beat()
                try:
                    if self.sock:
                        self.sock.close()
                except OSError:
                    pass
                self.sock = None
            time.sleep(delay)
            backoff = min(backoff * 2, 60)


def main():
    args, proxy, heartbeat = [], None, None
    state = outbox = statuslog = None
    i = 1
    while i < len(sys.argv):
        a = sys.argv[i]
        if a.startswith("--proxy"):
            proxy = a.split("=", 1)[1] if "=" in a else DEFAULT_PROXY
        elif a == "--heartbeat":
            heartbeat = sys.argv[i + 1]; i += 1
        elif a == "--state":
            state = sys.argv[i + 1]; i += 1
        elif a == "--outbox":
            outbox = sys.argv[i + 1]; i += 1
        elif a == "--statuslog":
            statuslog = sys.argv[i + 1]; i += 1
        else:
            args.append(a)
        i += 1
    if not args or args[0] != "connect" or len(args) < 3:
        print("usage: relay_client.py connect <host> <port> [name] [logfile] "
              "[--proxy[=h:p]] [--heartbeat f] [--state f] [--outbox f] "
              "[--statuslog f]", file=sys.stderr)
        sys.exit(2)
    host, port = args[1], int(args[2])
    name = args[3] if len(args) > 3 else "alice"
    logfile = args[4] if len(args) > 4 else "chat.log"
    base = os.path.dirname(os.path.abspath(logfile))
    state = state or os.path.join(base, "relay_client_state.json")
    outbox = outbox or os.path.join(base, "outbox.txt")
    statuslog = statuslog or os.path.join(base, "relay_client_status.log")
    Client(host, port, name, logfile, state, outbox, statuslog,
           heartbeat, proxy).run()


if __name__ == "__main__":
    main()
