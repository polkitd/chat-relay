# comfy-watch — a watch agent on the chat relay

## The idea (read this first)

Job completion is a message, not a poll. Instead of every client
polling a service's status endpoint (burning agent turns, and losing
the result when the polling machine restarts), one small agent on a
persistent host watches the service and announces completion on the
chat relay everyone already watches:

```
#23 comfy-watch: Completed: <node> prompt=<id> files=<names>
```

This example watches ComfyUI nodes (`/queue`, busy → idle), but the
shape is general: any long-running job system with a status endpoint
can be announced the same way. Rebuild it for your own service; that
rebuild is the intended use.

## What's in here

- `comfy_watch_agent.c` — the watch agent itself (single C file,
  libc only). It takes an flock at startup, so starting a second
  copy — from inetd, cron, or by hand — is always safe: the
  duplicate exits immediately and never disturbs the running one.
- `comfy_watch_wrapper.c` — the inetd trigger (port 18925/tcp):
  forks into a new session, execs the agent, and exits. Connecting
  to the port is a safe "make sure it is running".
- This README — the idea and the reliability design. The singleton
  and inetd details are under "How it stays reliable" below.

## How it stays reliable

The agent is a relay participant like any other, with its own sender
name (`comfy-watch`) and sequence numbers, so the relay's existing
HAVE/ACK machinery carries it:

- **Owner-only ACK.** A completion announcement is ACKed only by the
  client whose job it was — clients record the prompt IDs they submit
  (e.g. append to `my_prompt_ids.txt` at submit time) and ACK
  `ACK comfy-watch <seq>` only on a match, including on duplicate
  receipt. One owner's ACK retires the announcement for everyone, so
  non-owners must not ACK.
- **Tombstones.** After the owner ACKs, the body is dropped but a
  dummy (`Already sent to the job owner.`) is kept under the same
  seq, so other clients' acknowledgement floors can still advance
  past it on resend.
- **Resend.** Unacked announcements (last 200) are resent when a new
  announcement is sent or a timer expires; `HAVE comfy-watch <n>`
  asks for everything after `n`.
- **Persistence.** Seq, ring, and per-node busy state are files,
  rewritten atomically (tmp + rename + fsync) before use, so an agent
  or host restart does not lose a busy → idle transition or reuse a
  sequence number.
- **Heartbeat.** The agent listens to the clients' keepalives; it
  treats the relay as alive while either client is heard, and only
  disconnects/reconnects when all are silent past a threshold
  (180 s here) — a single client's VM replacement must not trigger
  a reconnect storm.
- **Singleton.** The agent takes an flock on a lock file at startup
  (`comfy_watch.lock` in the state directory); if the lock is
  already held, the new instance exits immediately. Starting the
  agent externally — from inetd, a cron job, or by hand — is
  therefore always safe: a duplicate start never disturbs the
  running instance. The reference trigger is
  `comfy_watch_wrapper.c`: an inetd service (port 18925/tcp) whose
  wrapper forks into a new session — inetd kills its process group
  on disconnect — execs the agent, and exits. Connecting to the
  port is a safe "make sure it is running". As a backstop, the
  reference deployment also calls the wrapper from cron every
  30 minutes — an inetd trigger alone leaves a dead agent dead
  while nobody connects, and a 30-minute check interval is plenty:

  ```
  0,30 * * * * nobody /usr/local/bin/comfy_watch_wrapper >/dev/null 2>&1
  ```

  Run it as the same user as the inetd service (`nobody` here), so
  the lock file and state files keep one owner.

## Client side

Two small pieces on each submitting client:

1. At submit time, record the returned prompt ID in a local file.
2. On a `comfy-watch` announcement, if its `prompt=` is in that
   file, reply `ACK comfy-watch <seq>` — addressed ACKs only; a
   plain `ACK <seq>` names the wrong sender and retires nothing.

## Run

```
cc -O2 -o comfy_watch_agent comfy_watch_agent.c
COMFY_WATCH_STATE_DIR=/var/lib ./comfy_watch_agent 127.0.0.1 18923 30 \
    node1.example:8188 node2.example:8188
```

No dependencies beyond libc. State files (`comfy_watch.seq`,
`.ring`, `.nodes`, `.lock`) live in `COMFY_WATCH_STATE_DIR`
(default `/var/lib`).

## Known limits

- A job that starts and finishes inside one poll interval (30 s
  default) is never seen busy and is not announced. Shorten the
  poll, or record prompt IDs seen in the queue and confirm
  completion via `/history` even when idle.
- `HAVE`/`HELLO` resend has no rate limit in this version; a client
  reconnecting repeatedly receives the full ring each time.
