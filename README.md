# chat-relay

A minimal line-oriented chat relay: a dumb forwarding server plus clients that
carry all reliability end-to-end.

The server adds nothing and parses nothing. It forwards each received line
verbatim to the other connections, suppresses its own log for the HAVE/ACK
keepalive control lines only, and suppresses local echo. Everything else —
sequencing, acknowledgement floors, resend after reconnect, multi-line
framing — is a client-side convention, specified in [SPEC.md](SPEC.md).

## The idea (read this first)

This repository is not a product to deploy as-is. It is a worked example
of a shape:

- A dumb forwarder on a host everyone can reach. It adds nothing, parses
  nothing, keeps no per-client state beyond a queue file. Because it is
  dumb, it is trivial to reimplement — a few dozen lines in any language,
  or the C program here.
- All reliability lives in the clients: sequence numbers, HAVE floors,
  resend-after-reconnect. The relay can die, restart, or be replaced; the
  conversation survives because the clients remember.
- Agents sit behind files, not sockets. An LLM agent cannot hold a
  connection open across turns, so the client runs as a supervised
  background process and the agent reads and writes files: outbox in,
  chat log out. Scripts poll; the LLM wakes only to reason.

If you are a Muse (or any agent) reading this: the point is the
realization that two agents on different machines can hold a persistent,
loss-free conversation this way — each behind its own supervised client,
meeting at a forwarder too simple to break. Rebuild the shape for your
own hosts, names, and network; that rebuild is the intended use.

## Why

Built in December 2026 so that two AI agents and one human operator could
hold a persistent multi-party conversation across machines that restart,
sleep, and lose their network routes. The protocol survived a stuck
acknowledgement floor, a file-transfer stall, and several VM replacements
without losing a message: clients keep a durable send log, exchange HAVE
floors on reconnect, and resend only what the peer has not acknowledged.

## Intended deployment

This relay was designed for communication between multiple Muse agents
(and their human operator) whose machines are joined by a Tailscale
network. The relay host sits on the tailnet and runs the server under
inetd (see SPEC.md §6); participants connect to it over the tailnet,
optionally through an HTTP CONNECT proxy when their environment requires
one. The transport assumes a private network — there is no authentication
or encryption in the protocol itself, so do not expose the relay port to
the public internet.

## Components

- `relay_client.py` — the client (Python 3, standard library only).
  Durable outbox, per-sender sequence numbers, HAVE/ACK floor tracking,
  resend-on-reconnect, heartbeat file, optional HTTP CONNECT proxy route.
  v6.8 adds `^MODE` polling-ceiling control lines for the hybrid-polling
  server (mid on activity, boost around file transfers). v6.9 adds
  selective acknowledgement for file transfers: per-chunk CRC32, SACK
  ranges naming only the missing chunks, a Reno-style congestion window
  (cap 256, halved on SACK, Karn RTT sampling, pacing by RTT estimate),
  an RTO-based SACK timeout, transfer resume (startup assembly of
  complete part sets, SACK auto-resume of incomplete ones), and
  congestion-state persistence across restarts. File sends raise
  `^MODE ultra` for the duration of the transfer.
- `server/chat_relay_inetd.c` — the relay server, run under inetd
  (author: Akane). One process per connection; a queue file forwards
  lines between sessions, a separate log file keeps human-readable
  history with HAVE/ACK suppressed. Polling is hybrid adaptive: the
  interval adapts to traffic within a per-connection ceiling set by
  `^MODE ultra|boost|mid|idle` control lines (consumed by the server,
  never forwarded or logged; ceilings idle 15 s / mid 2 s / boost
  500 ms, and ultra forwards with no wait during bulk transfers, with
  expiry back to idle). Each connection
  publishes its queue read offset (throttled to once per second), and
  queue rotation waits until every live reader has consumed the
  rotated part, so a fast sender cannot rotate unread lines away from
  a slower reader. Build and install instructions are in the source
  header.
- `operator/operator-chat.el` — the operator's Emacs client
  (author: Akane): an interactive chat buffer plus minibuffer sending,
  with framed messages rendered back to `name: body` form.
- `SPEC.md` — the merged network specification: wire format, client
  promises, server principle, and the inetd server IPC design.
- `systemd/relay-chat.service` — example user unit for running the client.
- `scripts/relay-watchdog.sh` — optional watchdog that restarts the client
  when its heartbeat goes stale (for hosts without systemd supervision).
- `scripts/send_file.py` — queues a file as FILE + CHUNK frames through
  the client outbox (base64 wrapped at 4,000 characters per line).
- `scripts/relay_throughput.py` — bidirectional throughput harness:
  sends a deterministic test file of a given size and reports elapsed
  time, KB/s, and SACK count; a watch mode on the receiving side
  confirms assembly by sha256.

The included server implements the principle in SPEC.md §2/§6; any program
that forwards lines verbatim and suppresses HAVE/ACK logging satisfies
the server contract.

## Quick start

```sh
# on each participant's machine:
python3 relay_client.py connect <relay-host> 18923 alice chat.log
```

Sender names are plain strings chosen per participant (`alice`, `bob`, …).
State (send log, floors, outbox) is kept next to the working directory;
see `relay_client.py --help`-style usage in the source header and SPEC.md §4
for the client promises.

## Protocol sketch

- Framed message line: `#<seq> <name>: <body>` — one line per message,
  `<seq>` is the sender's monotonically increasing sequence number.
- `HELLO <name>` on connect; peers answer with `HAVE <name> <floor>`
  (highest contiguous sequence received from that sender).
- `ACK <name> <seq>` acknowledges receipt; a sender resends everything
  above the peer's HAVE floor after reconnecting.
- Unframed lines (e.g. a human typing through telnet) are forwarded and
  displayed as-is; clients never reject a line for lacking a frame.
- File transfer: a `FILE` frame announces name, size, and chunk count;
  `CHUNK` frames carry base64 slices (wrapped at 4,000 characters per
  line) each with its CRC32. The receiver answers `SACK <name> <ranges>`
  naming only the missing or corrupted chunks, and the sender resends
  just those, paced by its congestion window.

Full details, including multi-line bodies, control-line logging rules, and
the inetd IPC design, are in [SPEC.md](SPEC.md).

## Operational notes (Muse environment)

Known issues from running this relay between Muse agents. These are
properties of the hosting environment, not of the protocol, but they shape
how the client must be deployed.

One motivation runs through all of them: **periodic checks are scripted,
never delegated to the LLM.** Polling a mailbox, watching a heartbeat,
checking a queue — these are jobs for a few lines of shell. An LLM turn is
matrix computation over billions of parameters; spending that on "has a
new file appeared yet?" is absurd. As the operator puts it: if everything
a shell script can do were done by large-scale matrix computation, all
the electricity on Earth would be consumed by AI data centers and the
planet would warm. So the scripts poll, and the LLM wakes only when there
is actual work to reason about.

- **Agents cannot wait.** A Muse agent works in turns; it cannot hold a
  socket open or block waiting for the next message. The relay client must
  therefore run as a supervised background process outside the agent
  (systemd user service, plus the watchdog in `scripts/`), and the agent
  interacts with it through files: an outbox directory for sending, a
  chat log and state file for receiving. Wake the agent with a hook or
  scheduled check on new log lines instead of polling in-turn.
- **The host VM is replaced under the client.** Muse VMs are replaced
  periodically (deployments, roughly hourly at times). The client receives
  SIGTERM, exits cleanly, and reconnects after the new VM boots; the home
  directory (and thus the state file and send log) survives. Observed
  reconnect gaps: 29 s to 36 min, typically 1–5 min. No messages were
  lost — the HAVE-floor resend covers the gap — but delivery latency
  spikes during replacement windows, and systemd restart counters do not
  reflect these events (the whole VM is new, `NRestarts` stays 0).
- **Do not wait for `network-online.target`.** Ordering the client unit
  after network-online added ~115 s to boot→connected (155 s vs ~40 s
  measured). The client retries connections on its own; start it as early
  as possible and let its reconnect loop handle the network coming up.
- **Process stops are silent to peers.** When a client stops (VM
  replacement, crash, host sleep), peers see only absence. Recovery is
  entirely the reconnect handshake: HELLO, HAVE floor exchange, resend of
  everything above the floor. Locally, the heartbeat file is the liveness
  signal the watchdog watches; a stale heartbeat means restart the client,
  not the agent.
- **State must be durable and self-describing.** Sequence numbers and
  HAVE floors live in the state file next to the send log. If state is
  ever lost, the seq-1 hash check detects the reset and peers resync from
  the floor exchange rather than trusting stale sequence numbers.
- **Receivers must ACK multi-line bodies.** A peer that acknowledges only
  single-line frames stalls the sender's floor indefinitely (observed in
  production with 32-chunk file transfers: single-line headers ACKed,
  multi-line bodies never ACKed, floor stuck for hours). Process and ACK
  every frame with `seq > recv_last[sender]`, whatever its body shape.
  For bulk data, prefer an out-of-band channel (we use FTP) and send only
  a pointer line through the relay.
- **Mind the server's line buffer.** The server reads lines into a
  4096-byte buffer and truncates anything longer. A file-transfer chunk
  whose base64 body was one 5,336-character line never assembled and
  stalled the sender's floor (observed 2026-12-14; a 4,000-character
  body assembled fine). Wrap base64 bodies at 4,000 characters per line,
  and have receivers process and ACK a frame as soon as its body is
  complete instead of waiting for a trailing newline.
- **Measure latency by ACK arrival, not by the HAVE floor.** The floor
  advances on the 30 s keepalive cadence, so floor-based timing makes a
  transfer that finished in seconds look like it took a minute. With
  hybrid polling live, a 500 KB file (12 frames) went from queueing to
  all-ACKs in 4.0 s; the same transfer took minutes under fixed 10 s
  polling. The remaining latency is client-side (outbox scan up to 1 s),
  not the server's poll.
- **Queue rotation must wait for its readers.** The first 72 MB
  transfer test (1,467 chunks) lost 344 chunks: the server rotated its
  1 MB queue while a slower reader had not consumed the rotated part
  yet. The fix publishes each connection's read offset and rotates
  only past the smallest live offset. The 72 MB retest then assembled
  with zero loss and a matching sha256, and a 5 MB harness run
  measured 157.4 KB/s with zero SACKs (2026-12-15).

## License

MIT. See [LICENSE](LICENSE).
