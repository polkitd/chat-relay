/* comfy_watch_agent.c - watch ComfyUI nodes, announce job completion
 * on the chat relay.
 *
 * Runs on fb15 (persistent host), so monitoring survives client VM
 * replacements.  Polls each node's /queue; when a node transitions
 * from busy (running or pending > 0) to idle, sends one line to the
 * relay:  "comfy-watch: <node> idle (was busy <N>s)"
 * Anyone watching the relay sees generation completion.
 *
 * Usage: comfy_watch_agent [relay_host] [relay_port] [poll_s] [node...]
 *   defaults: 127.0.0.1 18923 30
 *             192.168.12.20:8188 192.168.12.21:8188
 *             192.168.3.8:8188   192.168.12.55:8188
 * No dependencies beyond libc.  HTTP is a plain GET; the /queue JSON
 * is scanned for "queue_running" / "queue_pending" array emptiness
 * by counting prompt ids, which is enough for busy/idle.
 */
#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/file.h>

#define MAX_NODES 16
/* /queue and /history bodies embed the full workflow JSON of every
 * queued job, so a deep queue overflows a small buffer; http_get
 * then fails closed (truncated => -1, node treated unreachable)
 * and completions go unannounced until the queue drains below the
 * limit. 16 MiB holds ~1000 queued workflows. The two static
 * buffers are BSS: pages are only touched up to the response size
 * actually received. (2026-12-20, was 65536) */
#define BUF (16 * 1024 * 1024)

static const char *relay_host = "127.0.0.1";
static int relay_port = 18923;
static int relay_fd = -1;
/* Resend control: every announcement carries a seq in the usual
 * "#<seq> comfy-watch: ..." frame shape, the last RING lines are
 * kept, and a peer's "HAVE comfy-watch <n>" (or a bare HELLO)
 * triggers resend of seq > n.  Without this a message sent while a
 * client was disconnected would be lost.
 * 1024 (2026-12-20, was 200): a batch burst can complete more
 * than 200 jobs while a peer is away; evicted bodies can then
 * only be dummy-filled, so the peer's floor advances but the
 * completion notices themselves are gone. Persisted ring lines
 * carry their seq, and load_state derives the slot from it, so
 * an old ring file loads unchanged under the new size. The cost
 * is a ring file of up to ~1.1 MB rewritten per announcement. */
#define RING 1024
static long next_seq = 1;
static char ring[RING][1024];
static long ring_seq[RING];
static int ring_dummy[RING];   /* 0=unacked 1=dummy(tombstone) 2=no-ack */
static time_t ring_time[RING];
static const char *state_dir = "/var/lib";  /* env COMFY_WATCH_STATE_DIR */
static time_t last_heartbeat = 0;  /* last HAVE heard from either client */
#define HEARTBEAT_SILENCE 180      /* silence => inetd side assumed dead */
#define RESEND_TIMER 60            /* unacked resend interval */
#define TIMER_RESEND_MAX_AGE 3600  /* timer resend stops after 1h;
                                      HAVE/HELLO resend still works */

static int atomic_write(const char *name, const char *data) {
    char path[512], tmp[512];
    snprintf(path, sizeof(path), "%s/%s", state_dir, name);
    snprintf(tmp, sizeof(tmp), "%s/.%s.tmp", state_dir, name);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    size_t len = strlen(data), off = 0;
    while (off < len) {
        ssize_t w = write(fd, data + off, len - off);
        if (w <= 0) { if(errno==EINTR) continue; close(fd); unlink(tmp); return -1; }
        off += (size_t)w;
    }
    if (fsync(fd) != 0) { close(fd); unlink(tmp); return -1; }
    if (close(fd) != 0) { unlink(tmp); return -1; }
    if (rename(tmp, path) != 0) { unlink(tmp); return -1; }
    int dfd = open(state_dir, O_RDONLY);
    if (dfd < 0) return -1;
    int rc = fsync(dfd); close(dfd);
    return rc == 0 ? 0 : -1;
}

static int persist_seq(void) {
    char buf[64];
    snprintf(buf, sizeof(buf), "%ld\n", next_seq);
    return atomic_write("comfy_watch.seq", buf);
}

static int persist_ring(void) {
    static char buf[RING * 1100];
    size_t used = 0;
    buf[0] = '\0';
    for (int i = 0; i < RING; i++) {
        if (!ring_seq[i]) continue;
        int n = snprintf(buf + used, sizeof(buf) - used, "%ld %d %ld %s",
                         ring_seq[i], ring_dummy[i], (long)ring_time[i],
                         ring[i]);
        if (n < 0 || (size_t)n >= sizeof(buf) - used) break;
        used += (size_t)n;
    }
    return atomic_write("comfy_watch.ring", buf);
}

static void load_state(void) {
    char path[512], buf[256];
    snprintf(path, sizeof(path), "%s/comfy_watch.seq", state_dir);
    FILE *f = fopen(path, "r");
    if (f) {
        if (fgets(buf, sizeof(buf), f)) next_seq = atol(buf);
        if (next_seq < 1) next_seq = 1;
        fclose(f);
    }
    snprintf(path, sizeof(path), "%s/comfy_watch.ring", state_dir);
    f = fopen(path, "r");
    if (f) {
        char line[1200];
        while (fgets(line, sizeof(line), f)) {
            long seq, when; int dummy; int off = 0;
            if (sscanf(line, "%ld %d %ld %n", &seq, &dummy, &when, &off) == 3
                && seq > 0) {
                int slot = (int)(seq % RING);
                ring_seq[slot] = seq;
                ring_dummy[slot] = dummy;
                ring_time[slot] = (time_t)when;
                snprintf(ring[slot], sizeof(ring[slot]), "%s", line + off);
                if (seq >= next_seq) next_seq = seq + 1;
            }
        }
        fclose(f);
    }
}

static int tcp_connect(const char *host, int port) {
    char portstr[16];
    snprintf(portstr, sizeof(portstr), "%d", port);
    struct addrinfo hints = {0}, *res, *rp;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_family = AF_UNSPEC;
    if (getaddrinfo(host, portstr, &hints, &res) != 0) return -1;
    int fd = -1;
    for (rp = res; rp; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) continue;
        struct timeval tv = {5, 0};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

static int send_all(int fd, const char *buf, int n) {
    int off = 0;
    while (off < n) {
        ssize_t w = send(fd, buf + off, (size_t)(n - off), 0);
        if (w <= 0) return -1;
        off += (int)w;
    }
    return 0;
}

static int ensure_connected(void) {
    if (relay_fd >= 0) return 0;
    relay_fd = tcp_connect(relay_host, relay_port);
    if (relay_fd < 0) return -1;
    const char *hello = "HELLO comfy-watch\n";
    if (send_all(relay_fd, hello, (int)strlen(hello)) < 0) {
        close(relay_fd); relay_fd = -1; return -1;
    }
    return 0;
}

static int relay_raw(const char *buf, int n) {
    for (int attempt = 0; attempt < 2; attempt++) {
        if (ensure_connected() < 0) return -1;
        if (send_all(relay_fd, buf, n) == 0) return 0;
        close(relay_fd);
        relay_fd = -1;
    }
    return -1;
}

/* Announce one line with a seq, keeping it for HAVE resend. */
static void resend_unacked(long except_seq);
/* need_ack=0 for announcements nobody owns (watching/unreachable):
 * kept in the ring so HAVE/HELLO resend can fill a peer's floor,
 * but excluded from timer resend, else they would repeat forever. */
static void relay_send(const char *line, int need_ack) {
    char buf[1024];
    long seq = next_seq++;
    int n = snprintf(buf, sizeof(buf), "#%ld comfy-watch: %s\n", seq, line);
    int slot = (int)(seq % RING);
    snprintf(ring[slot], sizeof(ring[slot]), "%s", buf);
    ring_seq[slot] = seq;
    ring_dummy[slot] = need_ack ? 0 : 2;
    ring_time[slot] = time(NULL);
    persist_seq();
    persist_ring();
    relay_raw(buf, n);
    resend_unacked(seq);  /* new announcement also resends older unacked */
}

static long ring_floor_seq(void) {
    long lo = next_seq - RING;
    return lo < 1 ? 1 : lo;
}

/* Timer / new-announcement resend: real unacked announcements only.
 * Dummies are resent on HAVE/HELLO (the side that missed them asks),
 * not on a timer, else up to RING dummy lines repeat every minute. */
static void resend_unacked(long except_seq) {
    time_t now = time(NULL);
    for (long seq = ring_floor_seq(); seq < next_seq; seq++) {
        if (seq == except_seq) continue;
        int slot = (int)(seq % RING);
        if (ring_seq[slot] == seq && ring_dummy[slot] == 0 &&
            now - ring_time[slot] <= TIMER_RESEND_MAX_AGE)
            relay_raw(ring[slot], (int)strlen(ring[slot]));
    }
}

/* Gap-fill resend (2026-12-20): a peer whose HAVE floor fell more
 * than RING behind (e.g. floor 849 while seq reached 2039) can
 * never advance if resend starts at the ring floor: the seqs
 * between its floor and the ring were evicted, so its contiguous
 * floor stalls forever even though newer announcements arrive.
 * Synthesize the same tombstone dummy used for owner-ACKed
 * announcements for every missing seq, in ascending order, so the
 * receiver's floor walks up to the ring contents.  Bounded to
 * RESEND_MAX_LINES lines per resend; the receiver's floor advances
 * by that many, its next HAVE carries the new floor, and the
 * following resend continues where this one stopped (the same-floor
 * 60s rate limit in handle_relay_line does not block a floor that
 * moved).  Holes inside the ring range (evicted/corrupt slot) get
 * a dummy too, for the same reason. */
#define RESEND_MAX_LINES 500
static void resend_after(long after) {
    if (after < 0) after = 0;
    if (after >= next_seq - 1) return;  /* up to date (or future) */
    int sent = 0;
    for (long seq = after + 1; seq < next_seq && sent < RESEND_MAX_LINES;
         seq++) {
        int slot = (int)(seq % RING);
        if (seq >= ring_floor_seq() && ring_seq[slot] == seq) {
            relay_raw(ring[slot], (int)strlen(ring[slot]));
        } else {
            char dummy[128];
            int n = snprintf(dummy, sizeof(dummy),
                             "#%ld comfy-watch: Already sent to the "
                             "job owner.\n", seq);
            relay_raw(dummy, n);
        }
        sent++;
    }
}

/* Drain relay input (non-blocking): answer HAVE/HELLO with resends,
 * ignore everything else.  Called every second from the main loop.
 * Long lines (CHUNK bodies) are discarded up to their newline
 * instead of filling the buffer and looking like a disconnect.
 * ACK is accepted only in the addressed form "ACK comfy-watch
 * <seq>": a plain client ACK ("ACK akane <seq>") names its sender
 * and its seq belongs to that sender's space, so accepting it
 * would dummy-out announcements nobody has received yet. */
static void handle_relay_line(char *start) {
    long n;
    char who[64];
    if (sscanf(start, "ACK %63s %ld", who, &n) == 2) {
        last_heartbeat = time(NULL);
        if (strcmp(who, "comfy-watch") != 0) return;
        /* Owner ACK: discard the body, keep a same-seq dummy so
         * the other side's floor does not stall on the gap.
         * ACKs for an existing dummy change nothing. */
        int slot = (int)(n % RING);
        if (n > 0 && ring_seq[slot] == n && ring_dummy[slot] == 0) {
            snprintf(ring[slot], sizeof(ring[slot]),
                     "#%ld comfy-watch: Already sent to the job owner.\n", n);
            ring_dummy[slot] = 1;
            persist_ring();
        }
    } else if (sscanf(start, "HAVE comfy-watch %ld", &n) == 1) {
        last_heartbeat = time(NULL);
        /* Resend policy (Den'emon, 2026-12-17): same HAVE floor
         * resends at most once per 60s, else a stalled floor
         * replays the whole ring on every 30s keepalive. */
        static long last_have_floor = -1;
        static time_t last_have_resend = 0;
        time_t now = time(NULL);
        if (n != last_have_floor || now - last_have_resend >= 60) {
            last_have_floor = n;
            last_have_resend = now;
            resend_after(n);  /* includes dummies above the HAVE floor */
        }
    } else if (strncmp(start, "HAVE ", 5) == 0) {
        last_heartbeat = time(NULL);  /* either client's keepalive */
    } else if (strncmp(start, "HELLO ", 6) == 0) {
        /* No resend on HELLO (Den'emon, 2026-12-17): a reconnecting
         * client sends its HAVE floor right after HELLO, and that
         * HAVE drives the resend. Full-ring replay on every HELLO
         * flooded both sides with dummies. */
        last_heartbeat = time(NULL);
    }
}

static void relay_pump(void) {
    if (relay_fd < 0) return;
    static char buf[8192];
    static size_t used = 0;
    static int discarding = 0;  /* inside an over-long line */
    size_t budget = 8 * 1024 * 1024;  /* do not starve node polling */
    while (budget > 0) {
        struct timeval tv = {0, 0};
        fd_set rf;
        FD_ZERO(&rf);
        FD_SET(relay_fd, &rf);
        if (select(relay_fd + 1, &rf, NULL, NULL, &tv) <= 0) return;
        ssize_t r = recv(relay_fd, buf + used, sizeof(buf) - 1 - used, 0);
        if (r <= 0) { close(relay_fd); relay_fd = -1; used = 0;
                      discarding = 0; return; }
        budget -= (size_t)r;
        used += (size_t)r;
        buf[used] = '\0';
        char *start = buf;
        char *nl;
        while ((nl = strchr(start, '\n')) != NULL) {
            *nl = '\0';
            if (!discarding) handle_relay_line(start);
            discarding = 0;
            start = nl + 1;
            if (relay_fd < 0) { used = 0; return; }  /* resend reconnected */
        }
        size_t left = used - (size_t)(start - buf);
        if (left >= sizeof(buf) - 1) {
            /* No newline in a full buffer: drop it, keep dropping
             * until the line ends. */
            discarding = 1;
            left = 0;
        }
        memmove(buf, start, left);
        used = left;
    }
}

/* Extract the first prompt id in "queue_running" into id_out. */
static void extract_prompt_id(const char *buf, char *id_out, size_t cap) {
    id_out[0] = '\0';
    const char *p = strstr(buf, "queue_running");
    if (!p) return;
    /* entry shape: [number, "prompt-id", {...}, {...}, [...]] */
    p = strchr(p, '[');
    if (!p) return;
    p++;
    while (*p == ' ' || *p == '\n' || *p == '\r' || *p == '\t') p++;
    if (*p == ']' || *p == '\0') return;  /* nothing running */
    p = strchr(p, '"');
    if (!p) return;
    p++;
    const char *e = strchr(p, '"');
    if (!e) return;
    size_t len = (size_t)(e - p);
    if (len >= cap) len = cap - 1;
    memcpy(id_out, p, len);
    id_out[len] = '\0';
}

/* GET a path from a node into buf; return bytes or -1. */
static int http_get(const char *host, int port, const char *path,
                    char *buf, size_t cap) {
    int fd = tcp_connect(host, port);
    if (fd < 0) return -1;
    char req[512];
    int n = snprintf(req, sizeof(req),
                     "GET %s HTTP/1.0\r\nHost: %s\r\n\r\n", path, host);
    if (send(fd, req, n, 0) != n) { close(fd); return -1; }
    size_t used = 0;
    ssize_t r;
    while (used < cap - 1 &&
           (r = recv(fd, buf + used, cap - 1 - used, 0)) > 0)
        used += (size_t)r;
    int truncated = (used == cap - 1);
    close(fd);
    buf[used] = '\0';
    /* P0: require HTTP 200; 404/500/proxy error is unknown, not idle */
    int status = 0;
    if (sscanf(buf, "HTTP/%*s %d", &status) != 1 || status != 200) return -1;
    if (truncated) return -1; /* incomplete body: do not guess */
    return (int)used;
}

/* Collect "filename" values from /history/<id> into out. */
static void history_filenames(const char *host, int port, const char *id,
                              char *out, size_t cap) {
    out[0] = '\0';
    if (!id[0]) return;
    char path[256];
    snprintf(path, sizeof(path), "/history/%s", id);
    static char buf[BUF];
    if (http_get(host, port, path, buf, sizeof(buf)) < 0) return;
    const char *p = buf;
    size_t used = 0;
    while ((p = strstr(p, "\"filename\"")) != NULL) {
        p = strchr(p + 10, '"');
        if (!p) break;
        p++;
        const char *e = strchr(p, '"');
        if (!e) break;
        size_t len = (size_t)(e - p);
        if (used + len + 2 < cap) {
            if (used) out[used++] = ' ';
            memcpy(out + used, p, len);
            used += len;
            out[used] = '\0';
        }
        p = e + 1;
    }
}

/* Seen prompt-id ring per node (Den'emon, 2026-12-17): remembering
 * only the running id loses jobs when two finish inside one poll
 * interval. Remember every id seen in /queue (running + pending)
 * in a ring; an id that disappears from /queue is announced via
 * /history, so no completion is overwritten.
 * 1024 (2026-12-20, was 64): the ring must hold every id in the
 * deepest queue, or ids evicted while still queued are never
 * announced when they finish. At 64 this capped each Muse at
 * 32 queued jobs; enlarging the ring removes that correctness
 * cap (the 32-job allocation remains a fairness rule, not a
 * safety limit). seen_ids is MAX_NODES * 1024 * 128 = 2 MiB. */
#define SEEN_RING 1024
static char seen_ids[MAX_NODES][SEEN_RING][128];
static int seen_head[MAX_NODES];
static char queue_ids[SEEN_RING][128];
static int nqueue_ids;

static int is_uuid_at(const char *p) {
    for (int i = 0; i < 36; i++) {
        char c = p[i];
        if (i == 8 || i == 13 || i == 18 || i == 23) {
            if (c != '-') return 0;
        } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') ||
                     (c >= 'A' && c <= 'F')))
            return 0;
    }
    return 1;
}

static void collect_queue_ids(const char *buf) {
    nqueue_ids = 0;
    for (const char *p = buf; *p && nqueue_ids < SEEN_RING; p++) {
        if (!is_uuid_at(p)) continue;
        char id[128];
        memcpy(id, p, 36); id[36] = '\0';
        int dup = 0;
        for (int i = 0; i < nqueue_ids; i++)
            if (strcmp(queue_ids[i], id) == 0) dup = 1;
        if (!dup) snprintf(queue_ids[nqueue_ids++], 128, "%s", id);
        p += 35;
    }
}

static int id_in_queue(const char *id) {
    for (int i = 0; i < nqueue_ids; i++)
        if (strcmp(queue_ids[i], id) == 0) return 1;
    return 0;
}

static int id_seen(int node, const char *id) {
    for (int i = 0; i < SEEN_RING; i++)
        if (strcmp(seen_ids[node][i], id) == 0) return 1;
    return 0;
}

/* GET /queue from a node; return 1 busy, 0 idle, -1 unreachable.
 * On busy, id_out receives the running prompt id if present. */
static int node_busy(const char *host, int port, char *id_out, size_t cap) {
    static char buf[BUF];
    if (http_get(host, port, "/queue", buf, sizeof(buf)) < 0) return -1;
    extract_prompt_id(buf, id_out, cap);
    collect_queue_ids(buf);
    /* Busy iff either array holds an entry: look for the first '['
     * after each key and check the next non-space char. */
    const char *keys[] = {"queue_running", "queue_pending"};
    for (int i = 0; i < 2; i++) {
        const char *p = strstr(buf, keys[i]);
        if (!p) return -1; /* P0: missing key = unknown, not idle */
        p = strchr(p, '[');
        if (!p) return -1;
        p++;
        while (*p == ' ' || *p == '\n' || *p == '\r' || *p == '\t') p++;
        if (*p != ']' && *p != '\0') return 1;
    }
    return 0;
}

/* Node state, persisted in comfy_watch.nodes so a restart (agent or
 * fb15, ~40s) does not lose a busy->idle transition that happens
 * while the agent is down: on restart a node recorded busy and now
 * idle still gets its completion announcement. */
static const char *node_names[MAX_NODES];
static int nnodes = 0;
static int node_state[MAX_NODES];      /* -1 unknown 0 idle 1 busy 2 unreachable */
static time_t node_busy_since[MAX_NODES];  /* 0 = not in a job */
static char node_prompt[MAX_NODES][128];

static int persist_nodes(void) {
    static char buf[MAX_NODES * 320];
    size_t used = 0;
    buf[0] = '\0';
    for (int i = 0; i < nnodes; i++) {
        int n = snprintf(buf + used, sizeof(buf) - used, "%s %d %ld %s\n",
                         node_names[i], node_state[i],
                         (long)node_busy_since[i],
                         node_prompt[i][0] ? node_prompt[i] : "-");
        if (n < 0 || (size_t)n >= sizeof(buf) - used) break;
        used += (size_t)n;
    }
    return atomic_write("comfy_watch.nodes", buf);
}

static void load_nodes(void) {
    char path[512];
    snprintf(path, sizeof(path), "%s/comfy_watch.nodes", state_dir);
    FILE *f = fopen(path, "r");
    if (!f) return;
    char line[512];
    while (fgets(line, sizeof(line), f)) {
        char name[256], prompt[128];
        int state; long since;
        if (sscanf(line, "%255s %d %ld %127s", name, &state, &since,
                   prompt) != 4)
            continue;
        for (int i = 0; i < nnodes; i++) {
            if (strcmp(node_names[i], name) == 0) {
                node_state[i] = state;
                node_busy_since[i] = (time_t)since;
                if (strcmp(prompt, "-") != 0)
                    snprintf(node_prompt[i], sizeof(node_prompt[i]),
                             "%s", prompt);
            }
        }
    }
    fclose(f);
}

static void announce_busy(int i) {
    /* Busy is internal state only; announcements are completion-only. */
    (void)i;
}

static void announce_finished(int i, const char *host, int port) {
    char files[512], line[512];
    history_filenames(host, port, node_prompt[i], files, sizeof(files));
    long dur = node_busy_since[i] ? (long)(time(NULL) - node_busy_since[i]) : 0;
    (void)dur;
    snprintf(line, sizeof(line),
             "Completed: %.100s prompt=%.100s files=%.200s",
             node_names[i],
             node_prompt[i][0] ? node_prompt[i] : "?",
             files[0] ? files : "?");
    relay_send(line, node_prompt[i][0] != '\0');
    node_prompt[i][0] = '\0';
    node_busy_since[i] = 0;
}

static void announce_completed_id(int i, const char *host, int port,
                                  const char *id) {
    char files[512], line[512];
    history_filenames(host, port, id, files, sizeof(files));
    snprintf(line, sizeof(line),
             "Completed: %.100s prompt=%.100s files=%.200s",
             node_names[i], id, files[0] ? files : "?");
    relay_send(line, 1);
}

/* After a successful /queue poll: announce seen ids that vanished,
 * then add current queue ids to the ring. */
static void seen_ring_update(int i, const char *host, int port) {
    for (int k = 0; k < SEEN_RING; k++) {
        char *id = seen_ids[i][k];
        if (!id[0] || id_in_queue(id)) continue;
        char done[128];
        snprintf(done, sizeof(done), "%s", id);
        id[0] = '\0';
        if (strcmp(done, node_prompt[i]) == 0) {
            announce_finished(i, host, port);
        } else {
            announce_completed_id(i, host, port, done);
        }
    }
    for (int k = 0; k < nqueue_ids; k++) {
        if (id_seen(i, queue_ids[k])) continue;
        snprintf(seen_ids[i][seen_head[i]], 128, "%s", queue_ids[k]);
        seen_head[i] = (seen_head[i] + 1) % SEEN_RING;
    }
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    const char *env_dir = getenv("COMFY_WATCH_STATE_DIR");
    if (env_dir && env_dir[0]) state_dir = env_dir;
    int poll_s = 30;
    if (argc > 1) relay_host = argv[1];
    if (argc > 2) relay_port = atoi(argv[2]);
    if (argc > 3) poll_s = atoi(argv[3]);
    if (poll_s < 1) poll_s = 1;
    for (int i = 4; i < argc && nnodes < MAX_NODES; i++)
        node_names[nnodes++] = argv[i];
    if (nnodes == 0) {
        node_names[nnodes++] = "192.168.12.20:8188";
        node_names[nnodes++] = "192.168.12.21:8188";
        node_names[nnodes++] = "192.168.3.8:8188";
        node_names[nnodes++] = "192.168.12.55:8188";
    }
    for (int i = 0; i < nnodes; i++) {
        node_state[i] = -1; node_busy_since[i] = 0; node_prompt[i][0] = '\0';
    }

    {
        char lockpath[512];
        snprintf(lockpath, sizeof(lockpath), "%s/comfy_watch.lock", state_dir);
        int lfd = open(lockpath, O_RDWR | O_CREAT, 0644);
        if (lfd < 0 || flock(lfd, LOCK_EX | LOCK_NB) < 0) return 0;
    }
    load_state();
    load_nodes();
    last_heartbeat = time(NULL);
    char line[512];
    snprintf(line, sizeof(line), "watching %d ComfyUI nodes, poll %ds",
             nnodes, poll_s);
    relay_send(line, 0);

    time_t last_poll = 0, last_resend = time(NULL);
    for (;;) {
        time_t now = time(NULL);
        if (now - last_poll >= poll_s) {
            last_poll = now;
            for (int i = 0; i < nnodes; i++) {
                char host[128];
                int port = 8188;
                const char *colon = strrchr(node_names[i], ':');
                if (colon) {
                    size_t hl = (size_t)(colon - node_names[i]);
                    if (hl >= sizeof(host)) hl = sizeof(host) - 1;
                    memcpy(host, node_names[i], hl);
                    host[hl] = '\0';
                    port = atoi(colon + 1);
                } else {
                    snprintf(host, sizeof(host), "%s", node_names[i]);
                }
                char cur_id[128] = "";
                int b = node_busy(host, port, cur_id, sizeof(cur_id));
                now = time(NULL);
                if (b >= 0) seen_ring_update(i, host, port);
                if (b == 1) {
                    if (node_state[i] == 1 || node_state[i] == 2) {
                        if (node_busy_since[i] && cur_id[0] &&
                            node_prompt[i][0] &&
                            strcmp(cur_id, node_prompt[i]) != 0) {
                            /* Queue advanced to the next job: the
                             * previous one finished while still busy. */
                            announce_finished(i, host, port);
                            node_busy_since[i] = now;
                            snprintf(node_prompt[i],
                                     sizeof(node_prompt[i]), "%s", cur_id);
                            announce_busy(i);
                        } else if (cur_id[0] && !node_prompt[i][0]) {
                            snprintf(node_prompt[i],
                                     sizeof(node_prompt[i]), "%s", cur_id);
                            if (!node_busy_since[i]) node_busy_since[i] = now;
                            announce_busy(i);
                        }
                    } else {
                        node_busy_since[i] = now;
                        snprintf(node_prompt[i], sizeof(node_prompt[i]),
                                 "%s", cur_id);
                        announce_busy(i);
                    }
                    node_state[i] = 1;
                } else if (b == 0) {
                    if (node_busy_since[i])
                        announce_finished(i, host, port);
                    node_state[i] = 0;
                } else {  /* unreachable: announce once per outage */
                    if (node_state[i] != 2 && node_state[i] != -1) {
                        snprintf(line, sizeof(line), "%.100s unreachable",
                                 node_names[i]);
                        relay_send(line, 0);
                    }
                    node_state[i] = 2;
                }
            }
            persist_nodes();
        }
        relay_pump();
        now = time(NULL);
        if (now - last_resend >= RESEND_TIMER) {
            last_resend = now;
            resend_unacked(0);
        }
        if (relay_fd >= 0 && now - last_heartbeat > HEARTBEAT_SILENCE) {
            /* No keepalive from either client: assume the inetd
             * side stopped (leak etc.), disconnect and reconnect. */
            close(relay_fd);
            relay_fd = -1;
            last_heartbeat = now;
            ensure_connected();  /* sends HELLO once */
            resend_unacked(0);
        }
        sleep(1);  /* pump relay every second, poll nodes every poll_s */
    }
    return 0;
}
