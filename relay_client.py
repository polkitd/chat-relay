#!/usr/bin/env python3
"""Direct-chat client v6 for the fb15 relay. End-to-end retransmission,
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
import zlib
import traceback
from datetime import datetime, timedelta, timezone

JST = timezone(timedelta(hours=9))
DEFAULT_PROXY = "proxy.example:3130"
SEQ_RE = re.compile(r"^#(\d+) ([^:]+): (.*)$")
FRAME_RE = re.compile(r"^#(\d+) ([A-Za-z0-9_-]+) (\d+)$")
CTL_LINE_RE = re.compile(r"^(ACK |HAVE |\^WIN |\^STATUS )")
MAX_FRAME = 1_000_000
MAX_RECV_BUF = MAX_FRAME + 65536
MAX_FILE_TOTAL = 256 * 1024 * 1024
MAX_CHUNKS = 10000
CHUNK_RAW = 49152
MAX_SACK_RANGES = 1024
HELLO_RE = re.compile(r"^HELLO (\S+)(?: (\d+))?$")
HAVE_RE = re.compile(r"^HAVE (\S+) (\d+)$")
ACK_RE = re.compile(r"^ACK (?:(\S+) )?(\d+)$")
LEGACY_RE = re.compile(r"^([^:]+): (.*)$")
HISTORY_CAP = 5000  # must cover a full 1467-CHUNK transfer plus chat
CLIENT_VERSION = "v6.9"
FRAME_LOG = os.environ.get("RELAY_FRAME_LOG") == "1"  # frame/ACK timing log, off unless measuring
FRAME_STALL_TIMEOUT = 60  # v6.8: no-progress seconds before dropping an incomplete multi-line frame header and resyncing (CHUNK stall fix; raised 15->60 by timerfix)
KEEPALIVE_IDLE = 30       # seconds without wire traffic before HAVE re-announce (formal standard adopted by Da 2026-12-09; 120s hit the ~300s drop wall, 30s holds)
RECV_TICK = 10            # recv timeout tick for keepalive checks
DUP_ACK_MIN_INTERVAL = 5  # min seconds between duplicate ACKs per sender
RESEND_MIN_INTERVAL = 10  # min seconds between full resends for same HAVE
# v6.8: ^MODE polling-ceiling control lines for the hybrid-polling server
# (design approved 2026-12-14; Akane server build sha256 0f4cd055...).
# Emission stays OFF until the server deploy is confirmed: the old server
# would forward ^MODE lines as ordinary messages. Flip to True and
# restart the relay-chat service once Den'emon's deploy is confirmed.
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
    deadline = time.monotonic() + 15
    while b"\r\n\r\n" not in resp:
        s.settimeout(max(0.1, deadline - time.monotonic()))
        if time.monotonic() > deadline:
            s.close()
            raise OSError("proxy CONNECT response timeout")
        c = s.recv(4096)
        if not c:
            raise OSError("proxy closed")
        resp += c
        if len(resp) > 65536:
            s.close()
            raise OSError("proxy CONNECT response too large")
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
        self.last_status = None     # last ^STATUS fields (dict) or None
        self.last_status_t = 0.0    # monotonic time of last ^STATUS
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
        # 4. restore congestion state across restarts
        cc = self.state.get("cc") or {}
        if cc:
            self.cwnd = min(self.CWND_MAX, max(1.0, float(cc.get("cwnd", self.cwnd))))
            self.ssthresh = max(2.0, float(cc.get("ssthresh", self.ssthresh)))
            self.rtt_est = float(cc.get("rtt_est", self.rtt_est))
            self.rtt_var = float(cc.get("rtt_var", self.rtt_var))
        self._cc_saved_t = 0.0
        self.cwnd = 4.0
        self.ssthresh = self.CWND_MAX
        self.rtt_est = 1.0
        self.rtt_var = 0.5
        self._send_times = {}
        self._send_counts = {}
        self._unacked_chunks = set()
        self._sack_resending = set()
        cc = self.state.get("cc") or {}
        if cc:
            self.cwnd = min(self.CWND_MAX, max(1.0, float(cc.get("cwnd", self.cwnd))))
            self.ssthresh = max(2.0, float(cc.get("ssthresh", self.ssthresh)))
            self.rtt_est = float(cc.get("rtt_est", self.rtt_est))
            self.rtt_var = float(cc.get("rtt_var", self.rtt_var))
        self.ensure_file_subsystem()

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
                    "first_hash": dict(s.get("first_hash", {})),
                    "recv_seen": {k: sorted(int(x) for x in v)
                                  for k, v in s.get("recv_seen", {}).items()},
                    "cc": s.get("cc")}
        except (OSError, ValueError):
            return {"recv_last": {}, "next_send_seq": 1, "history": {},
                    "outbox_offset": 0, "last_have_for_me": None,
                    "first_hash": {}, "recv_seen": {}}

    def save_state(self):
        tmp = self.statefile + ".tmp"
        data = {"recv_last": self.state["recv_last"],
                "next_send_seq": self.state["next_send_seq"],
                "history": {str(k): v for k, v in self.state["history"].items()
                            if not v.startswith("CHUNK ")},
                "outbox_offset": self.state["outbox_offset"],
                "last_have_for_me": self.state.get("last_have_for_me"),
                "first_hash": self.state["first_hash"],
                "recv_seen": self.state.get("recv_seen", {}),
                "cc": {"cwnd": self.cwnd, "ssthresh": self.ssthresh,
                       "rtt_est": self.rtt_est, "rtt_var": self.rtt_var}}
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
                    seen = set(self.state.setdefault("recv_seen", {}).get(peer, []))
                    seen.add(int(m.group(1)))
                    floor = self.state["recv_last"].get(peer, 0)
                    while floor + 1 in seen:
                        floor += 1
                        seen.discard(floor)
                    self.state["recv_last"][peer] = floor
                    self.state["recv_seen"][peer] = sorted(seen)[-5000:]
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

    def request_status(self):
        """Ask the server for ^STATUS (queue/backlog for this connection).

        The control line must reach the server exactly as "^MODE status"
        at the start of a line: the server matches it with strcmp, so a
        framed message ("#seq tae: ^MODE status") or any prefix is
        forwarded and logged as ordinary text instead. send_raw puts the
        line on the wire bare, which is what send_mode already relies on.
        """
        if not self.connected.is_set():
            self.status("status request skipped: not connected")
            return False
        try:
            self.send_raw("^MODE status")
        except OSError:
            self.status("status request failed: send error")
            return False
        self.status("status requested (^MODE status)")
        return True

    # Congestion window in chunks, TCP-style (Reno): slow start (+1 per
    # ACK) until ssthresh, then congestion avoidance (+1/W per ACK).
    # SACK (loss) halves the window.  Pacing interval = RTT estimate / W.
    # The server queue rotates at 16MB (raised from 1MB 2026-12-15) and
    # one CHUNK frame is ~65KB on the wire; CWND_MAX bounds unacked
    # chunks so the queue cannot be overrun.
    cwnd = 4.0
    CWND_MAX = 256.0  # queue 16MB / ~65KB per CHUNK
    ssthresh = CWND_MAX
    rtt_est = 1.0
    rtt_var = 0.5  # Jacobson/Karels deviation estimate
    _send_times = {}
    _send_counts = {}
    _unacked_chunks = set()
    _sack_resending = set()

    @property
    def chunk_interval(self):
        return min(2.0, max(0.05, self.rtt_est / self.cwnd))

    def send_message(self, seq, body, window=True):
        self.send_mode("ultra" if body.startswith("FILE ") else "mid")
        if body.startswith("CHUNK "):
            if window:
                # TCP window proper: pacing alone does not bound the
                # bytes sitting in the server queue.  Wait until fewer
                # than cwnd chunks are unacked (bounded wait so a lost
                # ACK cannot deadlock the sender; SACK/HAVE resend is
                # the recovery path).  Callers on the receive thread
                # pass window=False, since blocking there would stop
                # the ACKs this wait depends on.
                deadline = time.monotonic() + 15.0
                while (len(self._unacked_chunks) >= self.cwnd
                       and time.monotonic() < deadline):
                    time.sleep(0.05)
            time.sleep(self.chunk_interval)
            self._unacked_chunks.add(seq)
        with self.send_lock:
            if self.sock is None:
                raise OSError("not connected")
            if body.startswith("FILE "):
                try:
                    self.sock.sendall(b"^MODE ultra\n")
                except OSError:
                    pass
            self.sock.sendall(self.format_message(seq, body))
            self.last_send = time.monotonic()
            self._send_times[seq] = self.last_send
            self._send_counts[seq] = self._send_counts.get(seq, 0) + 1
            if len(self._send_times) > 4096:
                old = next(iter(self._send_times))
                self._send_times.pop(old)
                self._send_counts.pop(old, None)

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
        chunk_items = [(s_, t) for s_, t in items if t.startswith("CHUNK ")]
        plain_items = [(s_, t) for s_, t in items if not t.startswith("CHUNK ")]
        for seq, text in plain_items:
            try:
                self.send_message(seq, text, window=False)
                sent += 1
                sent_upto = max(sent_upto, seq)
            except OSError:
                break
        if chunk_items:
            # Resending chunks must not bypass the congestion window:
            # a burst would overflow the server queue again.  Pace them
            # from a background thread (this runs on the receive thread,
            # which must keep processing ACKs).
            def resend_chunks():
                for seq, text in chunk_items:
                    try:
                        self.send_message(seq, text, window=True)
                    except OSError:
                        break
            threading.Thread(target=resend_chunks, daemon=True).start()
            sent += len(chunk_items)
            sent_upto = max(sent_upto, max(s_ for s_, _ in chunk_items))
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
            if seq <= last or seq in self.state.get("recv_seen", {}).get(sender, []):
                # A replayed original #1 has the same hash as the first
                # #1 seen; a genuine numbering reset has a different one.
                reset = (seq == 1 and last > 1
                         and h != self.state["first_hash"].get(sender, ""))
                if not reset:
                    now = time.monotonic()
                    prev_last, prev_t = self.dup_ack_state.get(sender, (None, 0.0))
                    if prev_last != last or now - prev_t >= DUP_ACK_MIN_INTERVAL:
                        if sender == "comfy-watch":
                            if self.own_prompt(body):
                                self.send_raw(f"ACK comfy-watch {seq}")
                        else:
                            self.send_raw(f"ACK {self.name} {last}")
                        self.dup_ack_state[sender] = (last, now)
                        self.status(f"dedupe #{seq} from {sender}")
                    else:
                        self.status(f"dedupe #{seq} from {sender} (ack suppressed)")
                    return
                self.status(f"seq reset from {sender} (last={last}, got #1)")
                self.state["recv_last"][sender] = 0
                self.state.setdefault("recv_seen", {})[sender] = []
            if body.startswith("SACK "):
                self.handle_sack(sender, body)
            elif body.startswith("FILE ") or body.startswith("CHUNK "):
                self.handle_file_body(sender, body)
            else:
                self.log_peer(f"#{seq} {sender}: {body}")
            # recv_last is the contiguous floor HAVE announces: only
            # advance it across seqs actually seen, so a gap is not
            # declared received and stays eligible for resend.
            seen = set(self.state.setdefault("recv_seen", {}).get(sender, []))
            seen.add(seq)
            floor = self.state["recv_last"].get(sender, 0)
            while floor + 1 in seen:
                floor += 1
                seen.discard(floor)
            self.state["recv_last"][sender] = floor
            self.state["recv_seen"][sender] = sorted(seen)[-5000:]
            if seq == 1:
                self.state["first_hash"][sender] = h
            self.save_state()
        if sender == "comfy-watch":
            if self.own_prompt(body):
                self.send_raw(f"ACK comfy-watch {seq}")
        else:
            self.send_raw(f"ACK {self.name} {seq}")
        self.dup_ack_state[sender] = (seq, time.monotonic())
        self.send_mode("ultra" if body.startswith(("FILE ", "CHUNK "))
                       else "mid")

    def own_prompt(self, body):
        """True if a comfy-watch announcement names a prompt id this
        side submitted (recorded by run_gen.py/run_ltx.py)."""
        m = re.search(r"prompt=([0-9a-fA-F-]{8,})", body)
        if not m:
            return False
        try:
            ids = open(os.path.join(
                os.path.dirname(os.path.abspath(self.logfile)),
                "my_prompt_ids.txt")).read().split()
        except OSError:
            return False
        return m.group(1) in ids

    def ensure_file_subsystem(self):
        if not hasattr(self, "file_meta"):
            base = os.path.dirname(os.path.abspath(self.logfile))
            self.files_dir = os.path.join(base, "files")
            self.parts_dir = os.path.join(self.files_dir, ".parts")
            self.file_meta = {}
            self.file_activity = {}
            self.file_gap = {}
            self.file_sack_sent = {}
            self.file_crc = {}  # name -> {idx: crc32 of stored part}
            threading.Thread(target=self.sack_loop, daemon=True).start()
            if os.path.isdir(self.parts_dir):
                for name in os.listdir(self.parts_dir):
                    mp = os.path.join(self.parts_dir, name, "meta.json")
                    if os.path.exists(mp):
                        try:
                            m = json.load(open(mp))
                            self.file_meta[name] = (m["total"], m["sha"], m["n"])
                            self.file_crc[name] = {
                                int(k): int(v)
                                for k, v in (m.get("crc") or {}).items()}
                        except (OSError, ValueError, KeyError):
                            pass
            # Resume incomplete transfers: activity timestamp in the
            # past makes sack_loop request the missing chunks.
            for name in self.file_meta:
                self.file_activity.setdefault(name, 0.0)
            # Crash between the last part landing and assembly: all
            # parts present means missing == [], so the SACK loop
            # would never finish the file.  Assemble those now.
            for name in list(self.file_meta):
                if not self.missing_chunks(name):
                    self._try_assemble(name, "resume")

    def _save_meta(self, name):
        meta = self.file_meta.get(name)
        if meta is None:
            return
        d = os.path.join(self.parts_dir, name)
        os.makedirs(d, exist_ok=True)
        tmp = os.path.join(d, "meta.json.tmp")
        with open(tmp, "w") as f:
            json.dump({"total": meta[0], "sha": meta[1], "n": meta[2],
                       "crc": {str(k): v for k, v in
                               self.file_crc.get(name, {}).items()}}, f)
        os.rename(tmp, os.path.join(d, "meta.json"))

    def _suspect_parts(self, name):
        """Parts that are present but provably wrong: wrong size for
        their index, or crc32 differs from the crc recorded when the
        chunk was stored.  Empty means corruption (if any) cannot be
        localized -- e.g. in-transit corruption of a chunk that
        carried no CRC, stored before this check existed."""
        total, _sha, n = self.file_meta[name]
        d = os.path.join(self.parts_dir, name)
        suspects = []
        for i in range(n):
            part = os.path.join(d, f"{i}.bin")
            if not os.path.exists(part):
                continue
            want = CHUNK_RAW if i < n - 1 else total - CHUNK_RAW * (n - 1)
            data = open(part, "rb").read()
            if len(data) != want:
                suspects.append(i)
                continue
            recorded = self.file_crc.get(name, {}).get(i)
            if recorded is not None and \
                    (zlib.crc32(data) & 0xffffffff) != recorded:
                suspects.append(i)
        return suspects

    def _try_assemble(self, name, sender):
        if name in getattr(self, "_assemble_failed", set()):
            return False
        meta = self.file_meta.get(name)
        if meta is None:
            return False
        total, sha, n = meta
        d = os.path.join(self.parts_dir, name)
        if not all(os.path.exists(os.path.join(d, f"{i}.bin")) for i in range(n)):
            return False
        blob = b"".join(open(os.path.join(d, f"{i}.bin"), "rb").read() for i in range(n))
        if len(blob) == total and hashlib.sha256(blob).hexdigest() == sha:
            os.makedirs(self.files_dir, exist_ok=True)
            with open(os.path.join(self.files_dir, name), "wb") as f:
                f.write(blob)
            self.log_peer(f"{sender}: [file received: {name} {total} bytes sha256=ok]")
            for i in range(n):
                os.remove(os.path.join(d, f"{i}.bin"))
            mp = os.path.join(d, "meta.json")
            if os.path.exists(mp):
                os.remove(mp)
            self.file_meta.pop(name, None)
            return True
        # Keep parts/meta on mismatch: they are the SACK recovery
        # material.  Present-but-corrupt parts are not "missing", so
        # missing_chunks()/SACK alone could never recover them.
        # Localize what we can (size / recorded crc32), drop those
        # parts so they become missing and SACK requests them again.
        suspects = self._suspect_parts(name)
        if suspects:
            for i in suspects:
                self._drop_part(name, i)
                self.file_crc.get(name, {}).pop(i, None)
            self._save_meta(name)
            # Backdate activity so sack_loop SACKs promptly.
            self.file_activity[name] = time.monotonic() - 1000
            self.log_peer(
                f"{sender}: [file {name}: {len(suspects)} corrupt "
                f"part(s) dropped, awaiting SACK resend]")
            return False
        # Cannot localize: every part has the right size and crc.
        # Request a full resend via SACK (ranges are compact:
        # "0-<n-1>"); resent chunks overwrite parts and the first
        # replacement of the corrupt one makes the hash pass.
        # Mark failed so we do not reassemble/SACK in a loop;
        # sack_loop re-SACKs after its timeout if nothing arrives,
        # and a fresh FILE/CHUNK clears the mark.
        failed = getattr(self, "_assemble_failed", None)
        if failed is None:
            failed = self._assemble_failed = set()
        if name not in failed:
            failed.add(name)
            self.file_sack_sent[name] = time.monotonic()
            self.queue_outbox("sack", f"SACK {name} 0-{n - 1}")
            self.log_peer(
                f"{sender}: [file FAILED: {name} hash mismatch, "
                f"corruption not localizable; full SACK resend requested]")
        return False

    def handle_file_body(self, sender, body):
        # FILE <name> <total> <sha256> <nchunks>  /  CHUNK <name> <i> <n>\n<base64>
        self.ensure_file_subsystem()
        try:
            if body.startswith("FILE "):
                parts = body.split()
                name = os.path.basename(parts[1])
                if name in ("", ".", "..") or len(parts) != 5:
                    raise ValueError("bad FILE header")
                total, sha, nchunks = int(parts[2]), parts[3], int(parts[4])
                if not (0 <= total <= MAX_FILE_TOTAL and 1 <= nchunks <= MAX_CHUNKS
                        and re.fullmatch(r"[0-9a-fA-F]{64}", sha)
                        and nchunks == max(1, (total + CHUNK_RAW - 1) // CHUNK_RAW)):
                    raise ValueError("FILE limits exceeded")
                getattr(self, "_assemble_failed", set()).discard(name)
                old = self.file_meta.get(name)
                if old is not None and old[1] != sha:
                    # Different file under the same name: stale parts
                    # would count as present and fail the final hash.
                    stale = os.path.join(self.parts_dir, name)
                    if os.path.isdir(stale):
                        for fn in os.listdir(stale):
                            if fn.endswith(".bin"):
                                os.remove(os.path.join(stale, fn))
                    self.file_crc[name] = {}
                self.file_meta[name] = (total, sha, nchunks)
                self.file_crc.setdefault(name, {})
                self._save_meta(name)
                self.file_activity[name] = time.monotonic()
                self.log_peer(f"{sender}: [file incoming: {name} {total} bytes, {nchunks} chunks]")
                return
            head, _, b64 = body.partition("\n")
            parts = head.split()
            name = os.path.basename(parts[1])
            if name in ("", ".", "..") or len(parts) < 4:
                raise ValueError("bad CHUNK header")
            idx = int(parts[2]); n_decl = int(parts[3])
            meta = self.file_meta.get(name)
            if meta is None or n_decl != meta[2] or not (0 <= idx < meta[2]):
                raise ValueError("CHUNK index out of range")
            if len(b64) > 200_000:
                raise ValueError("CHUNK body too large")
            getattr(self, "_assemble_failed", set()).discard(name)
            try:
                data = base64.b64decode("".join(b64.split()))
            except Exception:
                # Undecodable chunk (e.g. truncated base64): treat as
                # missing so SACK asks for it again promptly.
                self._drop_part(name, idx)
                self.file_activity[name] = time.monotonic() - 25
                self.status(f"chunk decode error {name} #{idx}; awaiting SACK resend")
                return
            if len(parts) > 5 and parts[5] == "gz":
                try:
                    dobj = zlib.decompressobj()
                    data = dobj.decompress(data, CHUNK_RAW + 1)
                    if len(data) > CHUNK_RAW or dobj.unconsumed_tail:
                        raise ValueError("gunzip output too large")
                except Exception:
                    self._drop_part(name, idx)
                    self.file_activity[name] = time.monotonic() - 25
                    self.status(f"chunk gunzip error {name} #{idx}; awaiting SACK resend")
                    return
            if len(parts) > 4:
                want_crc = int(parts[4], 16)
                if zlib.crc32(data) & 0xffffffff != want_crc:
                    # Corrupted chunk: treat as missing so SACK resends it.
                    self._drop_part(name, idx)
                    self.file_activity[name] = time.monotonic() - 25
                    self.status(f"chunk crc mismatch {name} #{idx}; awaiting SACK resend")
                    return
            if len(data) > CHUNK_RAW:
                raise ValueError("CHUNK data too large")
            d = os.path.join(self.parts_dir, name)
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, f"{idx}.bin"), "wb") as f:
                f.write(data)
            self.file_crc.setdefault(name, {})[idx] = \
                zlib.crc32(data) & 0xffffffff
            self._save_meta(name)
            now = time.monotonic()
            prev = self.file_activity.get(name)
            if prev is not None and now > prev:
                gap = now - prev
                old = self.file_gap.get(name, gap)
                self.file_gap[name] = 0.75 * old + 0.25 * gap
            self.file_activity[name] = now
            self._win_chunks = getattr(self, "_win_chunks", 0) + 1
            self._try_assemble(name, sender)
        except Exception as e:
            self.log_peer(f"{sender}: [file protocol error: {e}]")

    def _drop_part(self, name, idx):
        part = os.path.join(self.parts_dir, name, f"{idx}.bin")
        if os.path.exists(part):
            os.remove(part)

    def missing_chunks(self, name):
        meta = self.file_meta.get(name)
        if meta is None:
            return []
        n = meta[2]
        d = os.path.join(self.parts_dir, name)
        return [i for i in range(n)
                if not os.path.exists(os.path.join(d, f"{i}.bin"))]

    @staticmethod
    def format_ranges(nums):
        ranges = []
        for i in nums:
            if ranges and i == ranges[-1][1] + 1:
                ranges[-1][1] = i
            else:
                ranges.append([i, i])
        return ",".join(str(a) if a == b else f"{a}-{b}" for a, b in ranges)

    def queue_outbox(self, tag, body):
        outdir = self.outbox + ".d"
        os.makedirs(outdir, exist_ok=True)
        stamp = f"{int(time.time()*1000)}_{tag}"
        tmp = os.path.join(outdir, f".{stamp}.tmp")
        dst = os.path.join(outdir, f"{stamp}.txt")
        with open(tmp, "w") as f:
            f.write(body + "\n")
        os.rename(tmp, dst)

    def sack_loop(self):
        self._win_chunks = 0
        self._win_t = time.monotonic()
        # Selective ACK: if a file stays incomplete with no new chunk
        # for 20s, tell the sender exactly which chunks are missing.
        while True:
            time.sleep(5)
            try:
                now = time.monotonic()
                if getattr(self, "_win_chunks", 0) and now - getattr(self, "_win_t", now) >= 10:
                    rate = self._win_chunks / max(1.0, now - self._win_t)
                    self.send_raw(f"^WIN {rate:.2f}")
                    self._win_chunks = 0
                    self._win_t = now
                for name in list(self.file_meta):
                    # Idle timeout scaled to the observed chunk gap, so
                    # a slow-but-healthy paced transfer does not trigger
                    # a spurious SACK.
                    rto = self.rtt_est + 4 * self.rtt_var
                    timeout = min(120.0, max(20.0, 8 * self.file_gap.get(name, 0), 4 * rto))
                    if now - self.file_activity.get(name, 0) < timeout:
                        continue
                    if now - self.file_sack_sent.get(name, 0) < timeout:
                        continue
                    missing = self.missing_chunks(name)
                    if not missing and name in getattr(
                            self, "_assemble_failed", set()):
                        # Full-resend SACK got no answer: ask again.
                        n = self.file_meta[name][2]
                        self.file_sack_sent[name] = now
                        self.queue_outbox("sack", f"SACK {name} 0-{n - 1}")
                        self.status(f"SACK {name}: full resend re-requested")
                        continue
                    if missing:
                        self.file_sack_sent[name] = now
                        self.queue_outbox(
                            "sack", f"SACK {name} {self.format_ranges(missing)}")
                        self.status(f"SACK {name}: {len(missing)} missing")
            except Exception:
                self.status_traceback("sack loop error")

    def handle_sack(self, sender, body):
        # SACK <name> <ranges>: resend only the missing chunks, paced.
        try:
            parts = body.split()
            if len(parts) != 3:
                raise ValueError("bad SACK")
            name = os.path.basename(parts[1])
            if name in ("", ".", ".."):
                raise ValueError("bad SACK name")
            range_parts = parts[2].split(",")
            if len(range_parts) > MAX_SACK_RANGES:
                raise ValueError("too many SACK ranges")
            missing_set = set()
            for part in range_parts:
                if "-" in part:
                    a_s, b_s = part.split("-", 1)
                    a, b = int(a_s), int(b_s)
                    if a < 0 or b < a or b - a >= MAX_CHUNKS:
                        raise ValueError("SACK range out of bounds")
                    missing_set.update(range(a, b + 1))
                else:
                    v = int(part)
                    if v < 0:
                        raise ValueError("SACK index negative")
                    missing_set.add(v)
                if len(missing_set) > MAX_CHUNKS:
                    raise ValueError("too many SACK chunks")
            missing = sorted(missing_set)
            base = os.path.dirname(os.path.abspath(self.logfile))
            registry = {}
            rp = os.path.join(base, "sent_files.json")
            if os.path.exists(rp):
                registry = json.load(open(rp))
            path = registry.get(name)
            if not path or not os.path.exists(path):
                self.log_peer(f"{sender}: [SACK {name}: original not found]")
                return
            data = open(path, "rb").read()
            if len(data) > MAX_FILE_TOTAL:
                raise ValueError("original too large")
            n = (len(data) + 49151) // 49152
            missing = [i for i in missing if i < n]
            if not missing:
                return
            if name in self._sack_resending:
                self.log_peer(f"{sender}: [SACK {name}: resend already in flight, ignored]")
                return
            self._sack_resending.add(name)
            self.log_peer(f"{sender}: [SACK {name}: resending {len(missing)} chunks]")
            # AIMD: loss signalled by SACK halves the CHUNK send rate.
            self.ssthresh = max(2.0, self.cwnd / 2)
            self.cwnd = self.ssthresh
            self.status(f"congestion: cwnd -> {self.cwnd:.1f}, "
                        f"interval {self.chunk_interval:.2f}s")
            def resend():
              try:
                for i in missing:
                    c = data[i*49152:(i+1)*49152]
                    b64 = base64.b64encode(c).decode()
                    wrapped = "\n".join(
                        b64[j:j+4000] for j in range(0, len(b64), 4000))
                    crc = zlib.crc32(c) & 0xffffffff
                    self.queue_outbox(
                        f"sackresend{i}", f"CHUNK {name} {i} {n} {crc:08x}\n{wrapped}")
                    time.sleep(0.5)
              finally:
                self._sack_resending.discard(name)
            threading.Thread(target=resend, daemon=True).start()
        except Exception as e:
            self.log_peer(f"{sender}: [SACK error: {e}]")

    def note_have_for_me(self, n):
        # v6.5: persist the resend floor so it survives watchdog restarts.
        if n != self.last_have_for_me:
            self.last_have_for_me = n
            with self.state_lock:
                self.state["last_have_for_me"] = n
                self.save_state()

    def handle_line(self, text):
        if text.startswith("^STATUS "):
            # Reply to our own ^MODE status: queue size/lines and this
            # connection's backlog, answered by the server to this
            # connection only (never forwarded or logged server-side).
            fields = {}
            for tok in text[8:].split():
                k, _, v = tok.partition("=")
                if k and v:
                    try:
                        fields[k] = int(v)
                    except ValueError:
                        fields[k] = v
            self.last_status = fields
            self.last_status_t = time.monotonic()
            self.status(f"relay status: {text[8:]}")
            self.log_peer(f"[relay status] {text[8:]}")
            return
        m = re.match(r"^\^WIN ([0-9.]+)$", text)
        if m:
            # Receiver window advertisement: cap cwnd to the rate the
            # receiver can process, times our RTT estimate.
            rate = float(m.group(1))
            # Only trust a rate measured while the receiver was actually
            # busy. A trickle rate just reflects our own throttling, and
            # capping to it (floor 2, ssthresh dragged down too) locks
            # cwnd at the floor in a feedback loop: slow -> low ^WIN ->
            # slower. Observed 2026-12-15 bidirectional retest.
            if rate >= 1.0:
                cap = max(16.0, min(self.CWND_MAX, rate * max(self.rtt_est, 0.1)))
                if self.cwnd > cap:
                    self.cwnd = cap
            return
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
            # TCP-style window growth (see cwnd above).
            ack_seq = int(m.group(2))
            sent_at = self._send_times.pop(ack_seq, None)
            send_count = self._send_counts.pop(ack_seq, 1)
            if sent_at is not None:
                sample = time.monotonic() - sent_at
                if 0 < sample < 60:
                    # Karn's algorithm: an ACK for a retransmitted
                    # frame cannot be attributed to either copy, so
                    # its RTT sample is discarded.
                    if send_count == 1:
                        err = sample - self.rtt_est
                        self.rtt_var = 0.75 * self.rtt_var + 0.25 * abs(err)
                        self.rtt_est = 0.875 * self.rtt_est + 0.125 * sample
            if ack_seq in self._unacked_chunks:
                self._unacked_chunks.discard(ack_seq)
                if self.cwnd < self.ssthresh:
                    self.cwnd += 1.0            # slow start: exponential
                else:
                    self.cwnd += 1.0 / self.cwnd  # linear, ~+1 per RTT
                self.cwnd = min(self.CWND_MAX, self.cwnd)
                if time.monotonic() - self._cc_saved_t > 10:
                    self._cc_saved_t = time.monotonic()
                    with self.state_lock:
                        self.save_state()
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
        frame_since = None      # when the incomplete frame last grew
        frame_key = None        # its header line
        frame_progress = -1     # body bytes collected at frame_since

        def note_frame_progress(head, progress):
            nonlocal frame_since, frame_key, frame_progress
            if head != frame_key or progress != frame_progress:
                frame_key = head
                frame_progress = progress
                frame_since = time.monotonic()
        while True:
            try:
                data = self.sock.recv(4096)
            except socket.timeout:
                if time.monotonic() - self.last_send >= KEEPALIVE_IDLE:
                    self.send_keepalive()
                # A multi-line frame (e.g. CHUNK) whose body was
                # corrupted/split by the line-forwarding server never
                # completes, and waiting for it stalls every later
                # message and its ACK (2026-12-13 stall). If the
                # incomplete frame's body makes no progress for
                # FRAME_STALL_TIMEOUT, drop the frame header and resync
                # on the following lines instead of waiting forever.
                # Progress is body bytes collected (see
                # note_frame_progress), not raw recv activity:
                # interleaved control lines must not mask a stalled
                # CHUNK body, and a slow-but-growing body must not be
                # dropped.
                if (buf and frame_since is not None
                        and time.monotonic() - frame_since >= FRAME_STALL_TIMEOUT):
                    first, _, rest = buf.partition(b"\n")
                    head = first.decode("utf-8", "replace").rstrip("\r")
                    if FRAME_RE.match(head):
                        self.status(f"frame stall resync: dropped {head!r} "
                                    f"with {len(rest)} body bytes buffered")
                        buf = rest
                        frame_since = None
                        frame_key = None
                        frame_progress = -1
                continue
            if not data:
                raise OSError("peer closed")
            self.last_recv = time.monotonic()
            buf += data
            if len(buf) > MAX_RECV_BUF:
                self.status(f"recv buffer overflow ({len(buf)} bytes); resync")
                # Keep only from the last plausible frame/line start.
                cut = buf.rfind(b"\n#")
                buf = buf[cut + 1:] if cut >= 0 else b""
                frame_since = None
                frame_key = None
                frame_progress = -1
            while b"\n" in buf:
                first, rest = buf.split(b"\n", 1)
                head = first.decode("utf-8", "replace").rstrip("\r")
                m = FRAME_RE.match(head)
                if m and int(m.group(3)) <= MAX_FRAME:
                    length = int(m.group(3))
                    if len(rest) < 6 and b"CHUNK ".startswith(rest):
                        note_frame_progress(head, len(rest))
                        break  # cannot tell yet whether this is a CHUNK frame
                    if rest.startswith(b"CHUNK "):
                        # Line-oriented collection for CHUNK frames: the
                        # server forwards its control queue (ACK/HAVE/^WIN)
                        # ahead of bulk data, so control lines can land
                        # between a CHUNK frame's body lines. Byte-counting
                        # would absorb them into the body and corrupt it;
                        # collect by lines instead, routing interleaved
                        # control lines to handle_line. Base64 body lines
                        # never match the control patterns (no spaces, no
                        # caret), so this is unambiguous for CHUNK frames.
                        lines = []
                        collected = 0
                        scan = rest
                        complete = False
                        while b"\n" in scan:
                            ln, scan = scan.split(b"\n", 1)
                            text = ln.decode("utf-8", "replace").rstrip("\r")
                            if lines and CTL_LINE_RE.match(text):
                                try:
                                    self.handle_line(text)
                                except OSError:
                                    raise
                                except Exception:
                                    self.status_traceback("line handler error")
                                continue
                            lines.append(text)
                            collected += len(ln) + 1
                            if collected - 1 >= length:
                                complete = True
                                break
                        if not complete:
                            note_frame_progress(head, collected)
                            break  # wait for more body lines
                        body = "\n".join(lines)
                        buf = scan
                        frame_since = None
                        frame_key = None
                        frame_progress = -1
                        try:
                            self.handle_seq(int(m.group(1)), m.group(2), body)
                        except OSError:
                            raise
                        except Exception:
                            self.status_traceback("frame handler error")
                        continue
                    if len(rest) < length + 1:
                        note_frame_progress(head, len(rest))
                        break  # wait for the full body
                    frame_since = None
                    frame_key = None
                    frame_progress = -1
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
            time.sleep(0.1)
            try:
                self._outbox_once()
            except Exception:
                self.status_traceback("outbox error")

    def _outbox_once(self):
            if not self.connected.is_set():
                return  # do not consume/seq-allocate while disconnected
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
                want_status = False
                for line in complete:
                    consumed += len(line.encode("utf-8")) + 1
                    if not line.strip():
                        continue
                    if line.strip() == "^MODE status":
                        # Control request, not a message (see
                        # request_status): consumed without a seq.
                        want_status = True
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
            if want_status:
                self.request_status()
            if self.connected.is_set():
                for seq in new_seqs:
                    try:
                        self.send_message(seq, self.state['history'][seq])
                    except OSError:
                        break


    def _outbox_dir_once(self):
        """Each *.txt file in <outbox>.d is one whole message (multi-line ok)."""
        if not self.connected.is_set():
            return  # keep files until we can actually send them
        d = self.outbox + ".d"
        try:
            names = sorted(n for n in os.listdir(d) if n.endswith(".txt"))
        except OSError:
            return
        # Plain/control messages first: a chat message created during
        # a bulk transfer must not queue behind thousands of CHUNKs.
        bodies = {}
        for name in names:
            try:
                with open(os.path.join(d, name), encoding="utf-8") as f:
                    bodies[name] = f.read()
            except OSError:
                pass
        names = sorted(bodies, key=lambda n: (
            bodies[n].startswith("CHUNK "), n))
        for name in names:
            path = os.path.join(d, name)
            body = bodies[name]
            if body.endswith("\n"):
                body = body[:-1]
            if not body.strip():
                os.remove(path)
                continue
            if body.strip() == "^MODE status":
                # Control request, not a message: no seq, no history,
                # sent bare so the server answers ^STATUS.
                os.remove(path)
                self.request_status()
                continue
            seq_path = path + ".seq"
            try:
                seq = int(open(seq_path).read().strip())
            except (OSError, ValueError):
                with self.state_lock:
                    seq = self.state["next_send_seq"]
                    self.state["next_send_seq"] = seq + 1
                    self.state["history"][seq] = body
                    while len(self.state["history"]) > HISTORY_CAP:
                        del self.state["history"][min(self.state["history"])]
                    self.save_state()
                with open(seq_path, "w") as f:
                    f.write(str(seq))
            if not self.connected.is_set():
                continue  # keep file+seq for retry; peer dedupes by seq
            try:
                self.send_message(seq, body)
            except OSError:
                continue  # keep file+seq; do not delete before send
            os.remove(path)
            try:
                os.remove(seq_path)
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
                # Stale unacked entries from a previous connection
                # would pin the congestion window shut (observed
                # 2026-12-15: one chunk per 15s window-wait deadline).
                self._unacked_chunks.clear()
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
            backoff = min(backoff * 2, 15)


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
    name = args[3] if len(args) > 3 else "tae"
    logfile = args[4] if len(args) > 4 else "chat.log"
    base = os.path.dirname(os.path.abspath(logfile))
    state = state or os.path.join(base, "relay_client_state.json")
    outbox = outbox or os.path.join(base, "outbox.txt")
    statuslog = statuslog or os.path.join(base, "relay_client_status.log")
    Client(host, port, name, logfile, state, outbox, statuslog,
           heartbeat, proxy).run()


if __name__ == "__main__":
    main()
