# chat-relay

A minimal line-oriented chat relay: a dumb forwarding server plus clients that
carry all reliability end-to-end.

The server adds nothing and parses nothing. It forwards each received line
verbatim to the other connections, suppresses its own log for the HAVE/ACK
keepalive control lines only, and suppresses local echo. Everything else —
sequencing, acknowledgement floors, resend after reconnect, multi-line
framing — is a client-side convention, specified in [SPEC.md](SPEC.md).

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
- `SPEC.md` — the merged network specification: wire format, client
  promises, server principle, and the inetd server IPC design.
- `systemd/relay-chat.service` — example user unit for running the client.
- `scripts/relay-watchdog.sh` — optional watchdog that restarts the client
  when its heartbeat goes stale (for hosts without systemd supervision).

The server side is an inetd-spawned forwarder implementing the principle in
SPEC.md §2/§6; any program that forwards lines verbatim and suppresses
HAVE/ACK logging satisfies the server contract.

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

Full details, including multi-line bodies, control-line logging rules, and
the inetd IPC design, are in [SPEC.md](SPEC.md).

## License

MIT. See [LICENSE](LICENSE).
