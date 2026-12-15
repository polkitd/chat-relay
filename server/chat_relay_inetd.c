/* chat_relay_inetd.c - inetd-based 2-way chat relay for a minimal box.
 *
 * inetd spawns one process per TCP connection, with the socket as stdin/stdout.
 * Two files, kept separate on purpose:
 *   - Queue file (buffer): every line from every client is appended here,
 *     tagged with its session ID. Each process polls it and forwards lines
 *     from other sessions to its client. This file IS the forwarding
 *     mechanism. It is a buffer, not history: it rotates and old content
 *     is dropped. The session tag is internal metadata for local-echo
 *     suppression only: it is stripped before forwarding, so no client
 *     ever sees it, and it never reaches the log.
 *   - Log file (for humans): append-only history the operator reads later.
 *     Protocol keepalive lines (HAVE/ACK, every ~30 s) are NOT written
 *     here, so the log stays readable (~2880 fewer lines/day). Nothing
 *     polls the log, so suppressing a line here cannot affect forwarding.
 *     Log lines are the received lines exactly as they arrived: no
 *     session tag, no sender name. The server adds nothing and subtracts
 *     nothing except HAVE/ACK from the log (the server principle,
 *     2026-12-11): every line already carries its sender in its own form
 *     ("#<seq> <name>: ..." framed, "<name>: ..." unframed).
 *     (A sender tag was briefly restored earlier on 2026-12-11, then
 *     removed the same day under this rule; the session tag was removed
 *     from the log at the same time.)
 * The human-readable file must not double as the forwarding buffer: when
 * it did, the HAVE/ACK log suppression also stopped HAVE/ACK forwarding,
 * because appending to that file was the only way a line reached the
 * other clients. (Split decided 2026-12-11.)
 *
 * Session ID: "<start-time>-<pid>" (e.g. 1764920000-1234). A bare PID can be
 * reused after a process exits, which would make a new process mistake old
 * lines for its own; the start time makes collisions near-impossible.
 *
 * Disk safety (the host is minimal), applied to each file independently:
 *   - MAX_LOG_SIZE: when a file reaches this size, it is rotated: the old
 *     file is renamed to <file>.1 (one backup generation) and a fresh file
 *     is created immediately, so there is never a window with no file.
 *   - MIN_DISK_FREE: before appending, free space is checked with statvfs.
 *     If free space falls below this, the .1 backup is deleted and the file
 *     is truncated to 0 to free space, so the chat keeps working.
 *   A queue reader that notices the queue got smaller resets its read
 *   offset to 0 and re-reads from the start, so queue rotation never
 *   strands a reader. Log rotation affects no reader; nobody polls it.
 *
 * Polling: hybrid adaptive + command (design approved 2026-12-14).
 * Each connection process polls the queue at an interval that adapts to
 * append frequency within a ceiling set by the client with a control
 * line "^MODE boost|mid|idle". Like HAVE/ACK, ^MODE lines are neither
 * forwarded nor logged; only the timing changes, never the content, so
 * the server still adds nothing and subtracts nothing that any client
 * can see. Ceilings/floors: idle 15 s/2 s, mid 2 s/500 ms, boost
 * 500 ms/200 ms. boost expires after 120 s and mid after 600 s back to
 * idle, so a forgotten mode cannot pin the box at fast polling. The
 * 15 s idle ceiling (not 30 s) keeps HAVE forwarding within half the
 * clients' 30 s keepalive period. State is per-connection only; the
 * receiving side's poll decides its own latency, so both clients send
 * ^MODE on activity. Future ideal: kqueue EVFILT_VNODE on the queue
 * file instead of polling at all.
 * The relay is a dumb forwarder only: it does NOT do retransmission.
 * Reliability (sequence numbers, ACKs, retransmission) is end-to-end,
 * between the two clients, like TCP -- not in the relay, like HDLC.
 *
 * Compile:
 *   gcc -O2 -o chat_relay chat_relay_inetd.c
 *   (add -static if the target box lacks the shared libc)
 *
 * Install:
 *   cp chat_relay /usr/local/bin/
 *   touch /var/lib/chat.log /var/lib/chat.log.queue
 *   chmod 666 /var/lib/chat.log /var/lib/chat.log.queue
 *        (both must be writable by the inetd user)
 *   Add to /etc/inetd.conf:
 *     18923 stream tcp nowait nobody /usr/local/bin/chat_relay chat_relay /var/lib/chat.log
 *   The queue defaults to "<log>.queue", so the inetd.conf line above is
 *   unchanged from the single-file version. To put the queue elsewhere,
 *   pass it as a second argument:
 *     18923 stream tcp nowait nobody /usr/local/bin/chat_relay chat_relay /var/lib/chat.log /var/lib/chat.queue
 *   (or add "chatrelay 18923/tcp" to /etc/services and use the name instead
 *    of the number.) Then restart/reload inetd.
 *
 * Both clients then connect OUTBOUND to the relay host on port 18923.
 * Neither side needs to listen.
 *
 * Usage (only via inetd; argv[1] is the log file, argv[2] the optional
 * queue file):
 *   chat_relay /var/lib/chat.log [/var/lib/chat.queue]
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/select.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <errno.h>
#include <dirent.h>
#include <signal.h>
#if defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__) || defined(__APPLE__)
#include <sys/event.h>
#define HAVE_KQUEUE 1
#endif
#include <time.h>

#define BUF_SIZE 4096

/* Tune for the box. */
#define MAX_LOG_SIZE (1024 * 1024)        /* rotate log at 1 MB */
#ifndef MAX_QUEUE_SIZE
#define MAX_QUEUE_SIZE (16 * 1024 * 1024)
#endif
#ifndef MAX_QUEUE_HARD
#define MAX_QUEUE_HARD (256 * 1024 * 1024) /* absolute cap: rotate even
                                            * with unread data past this */
#endif /* queue: 1 MB rotation truncated
                                           * unread CHUNKs during file
                                           * transfer; the host is otherwise
                                           * idle, so give it room */
#define MIN_DISK_FREE (10 * 1024 * 1024)  /* act when free space < 10 MB */
#define MAX_FORWARD_PER_POLL 100          /* lines forwarded per poll */
#define MAX_FORWARD_BOOST 500             /* boost: 100 would cap a CHUNK burst */
/* Hybrid polling ceilings/floors (ms) and mode expiry (s). */
#define IDLE_CEILING_MS 15000
#define IDLE_FLOOR_MS 2000
#define MID_CEILING_MS 2000
#define MID_FLOOR_MS 500
#define MID_EXPIRY_S 600
#define BOOST_CEILING_MS 500
#define BOOST_FLOOR_MS 200
#define BOOST_EXPIRY_S 120
#define ULTRA_EXPIRY_S 120
#define MAX_FORWARD_ULTRA 500 /* fairness: one direction must not
                               * monopolise a poll cycle */

/* Per-connection polling state. Default idle. */
static int poll_ceiling_ms = IDLE_CEILING_MS;
static int poll_floor_ms = IDLE_FLOOR_MS;
static int poll_interval_ms = IDLE_CEILING_MS;
static int max_forward = MAX_FORWARD_PER_POLL;
static time_t mode_expiry = 0; /* 0 = idle, never expires */
static int mode_expiry_s = 0;  /* renewal window while traffic flows */

static void set_mode(int ceiling_ms, int floor_ms, int expiry_s, int fwd) {
    poll_ceiling_ms = ceiling_ms;
    poll_floor_ms = floor_ms;
    max_forward = fwd;
    mode_expiry_s = expiry_s;
    mode_expiry = expiry_s ? time(NULL) + expiry_s : 0;
    if (poll_interval_ms > ceiling_ms) poll_interval_ms = ceiling_ms;
    if (poll_interval_ms < floor_ms) poll_interval_ms = floor_ms;
}

/* "^MODE ultra|boost|mid|idle": set this connection's polling ceiling.
 * Returns 1 if the line was a MODE control line (consumed here, never
 * queued, forwarded, or logged -- same treatment as HAVE/ACK in the
 * log). Whole-line match only, so message bodies cannot trigger it. */
static int handle_mode_line(const char *line) {
    if (strcmp(line, "^MODE ultra") == 0)
        /* No-wait transfer: select timeout 0, forward immediately.
         * the host does nothing else, so burning a core for up to
         * ULTRA_EXPIRY_S is acceptable (operator decision, 2026-12-15). */
        set_mode(0, 0, ULTRA_EXPIRY_S, MAX_FORWARD_ULTRA);
    else if (strcmp(line, "^MODE boost") == 0)
        set_mode(BOOST_CEILING_MS, BOOST_FLOOR_MS, BOOST_EXPIRY_S,
                 MAX_FORWARD_BOOST);
    else if (strcmp(line, "^MODE mid") == 0)
        set_mode(MID_CEILING_MS, MID_FLOOR_MS, MID_EXPIRY_S,
                 MAX_FORWARD_PER_POLL);
    else if (strcmp(line, "^MODE idle") == 0)
        set_mode(IDLE_CEILING_MS, IDLE_FLOOR_MS, 0, MAX_FORWARD_PER_POLL);
    else
        return 0;
    return 1;
}

static const char *logfile;    /* human-readable history: no HAVE/ACK */
static const char *queuefile;  /* forwarding buffer: data lines */
static char ctlfile[BUF_SIZE]; /* control queue: ACK/HAVE/^WIN, forwarded
                                * ahead of data so bidirectional bulk
                                * transfer cannot starve ACKs (observed
                                * 2026-12-15: one direction stalled) */
static long ctl_offset = 0;
static long frame_remaining = 0;
static time_t frame_since = 0; /* when the current frame started;
                                * stall reset so a truncated frame in
                                * the queue cannot block control lines
                                * forever */ /* body bytes of a multi-line frame
                                  * still to forward; control lines
                                  * must not interleave into it */
static long read_offset = 0;   /* our read offset into queuefile */
static char session_id[64]; /* "<start-time>-<pid>" */

/* Free bytes available on the filesystem holding path. -1 on error. */
static long long disk_free_bytes(const char *path) {
    struct statvfs vfs;
    if (statvfs(path, &vfs) != 0) return -1;
    return (long long)vfs.f_bavail * (long long)vfs.f_bsize;
}

/* Reader offset registry: each connection publishes its queue read
 * offset in <queue>.readers/<pid>, so rotation can wait until every
 * live reader has consumed the data instead of truncating unread
 * lines (the 2026-12-15 file-transfer chunk loss). Internal only:
 * nothing here reaches a client or the log. */
static char readers_dir[BUF_SIZE];
static char my_offset_file[BUF_SIZE];

static void publish_offset(long offset) {
    if (!my_offset_file[0]) return;
    /* Throttle disk writes in ultra mode; a stale (smaller) offset
     * only makes rotation wait longer, never truncates unread data. */
    static time_t last_publish = 0;
    time_t now = time(NULL);
    if (now == last_publish) return;
    last_publish = now;
    int fd = open(my_offset_file, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return;
    char buf[32];
    int n = snprintf(buf, sizeof(buf), "%ld\n", offset);
    if (n > 0) { ssize_t w = write(fd, buf, (size_t)n); (void)w; }
    close(fd);
}

static void remove_offset_file(void) {
    if (my_offset_file[0]) unlink(my_offset_file);
}

/* Smallest published offset among live readers; -1 if none. Stale
 * entries (dead pid) are removed. */
static long min_reader_offset(void) {
    DIR *d = opendir(readers_dir);
    if (!d) return -1;
    long min_off = -1;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        char *end;
        long pid = strtol(e->d_name, &end, 10);
        if (*end != '\0' || pid <= 0) continue;
        char path[BUF_SIZE];
        snprintf(path, sizeof(path), "%s/%s", readers_dir, e->d_name);
        if (kill((pid_t)pid, 0) != 0 && errno == ESRCH) {
            unlink(path);
            continue;
        }
        FILE *f = fopen(path, "r");
        if (!f) continue;
        long off = -1;
        if (fscanf(f, "%ld", &off) == 1 && off >= 0 &&
            (min_off < 0 || off < min_off))
            min_off = off;
        fclose(f);
    }
    closedir(d);
    return min_off;
}

/* Rotate / make room before appending to path. Called with its current size. */
static void maybe_rotate(const char *path, long cur_size, long limit) {
    char bak[BUF_SIZE];
    snprintf(bak, sizeof(bak), "%s.1", path);

    long long free_bytes = disk_free_bytes(path);
    if (free_bytes >= 0 && free_bytes < MIN_DISK_FREE) {
        /* Disk is low: drop the backup and empty the file to free space. */
        unlink(bak);
        int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd >= 0) close(fd);
        return;
    }
    if (cur_size >= limit) {
        /* Queue only: never truncate data a live reader has not
         * consumed yet, unless past the hard cap. */
        if (limit == MAX_QUEUE_SIZE && cur_size < MAX_QUEUE_HARD) {
            long min_off = min_reader_offset();
            if (min_off >= 0 && min_off < cur_size) return;
        }
        /* Size rotation: keep one backup generation, and create the fresh
         * file immediately so there is never a window with no file. */
        rename(path, bak);
        int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd >= 0) close(fd);
    }
}

/* Append one line to path. With tag != 0 the line is prefixed with our
 * session ID ("<session-id>:<line>"); with tag == 0 the line is written
 * exactly as received.
 * The queue is tagged: the tag is internal metadata so each process can
 * tell its own lines from others' and suppress local echo. It never
 * reaches a client (stripped before forwarding) and never reaches the
 * log. The log is untagged: the server adds nothing and subtracts
 * nothing except HAVE/ACK from the log (the server principle, 2026-12-11).
 * Single write() with O_APPEND: atomic for short lines. */
static void append_to(const char *path, int tag, const char *line) {
    struct stat st;
    long cur_size = 0;
    if (stat(path, &st) == 0) cur_size = (long)st.st_size;
    maybe_rotate(path, cur_size, tag ? MAX_QUEUE_SIZE : MAX_LOG_SIZE);

    int fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0) return;
    char buf[BUF_SIZE + 192];
    int n;
    if (tag)
        n = snprintf(buf, sizeof(buf), "%s:%s\n", session_id, line);
    else
        n = snprintf(buf, sizeof(buf), "%s\n", line);
    if (n > 0) {
        ssize_t w = write(fd, buf, (size_t)n);
        (void)w;
    }
    close(fd);
}

/* Record one line from our client.
 * Queue first, unconditionally: appending there is what forwards the line
 * to the other clients, and forwarding must not depend on the log write.
 * Log second, without protocol keepalive lines (HAVE/ACK arrive every
 * ~30 s and would bloat the human-readable log by ~2880 lines/day).
 * Message bodies travel in MSG frames and never start with "HAVE " or
 * "ACK ", so no user text is kept out of the log. */
/* ^MODE status: reply to our own client only (never forwarded or
 * logged) with queue size/lines and this connection's backlog, so
 * congestion on the path is visible (2026-12-15). */
static int handle_status_line(const char *line) {
    if (strcmp(line, "^MODE status") != 0) return 0;
    struct stat st;
    long qbytes = 0, qlines = 0, cbytes = 0;
    if (stat(queuefile, &st) == 0) qbytes = (long)st.st_size;
    if (stat(ctlfile, &st) == 0) cbytes = (long)st.st_size;
    FILE *f = fopen(queuefile, "r");
    if (f) {
        int ch;
        while ((ch = fgetc(f)) != EOF)
            if (ch == '\n') qlines++;
        fclose(f);
    }
    long backlog = qbytes > read_offset ? qbytes - read_offset : 0;
    printf("^STATUS queue_bytes=%ld queue_lines=%ld backlog_bytes=%ld ctl_bytes=%ld\n",
           qbytes, qlines, backlog, cbytes);
    fflush(stdout);
    return 1;
}

static void append_line(const char *line) {
    if (handle_status_line(line))
        return;
    if (handle_mode_line(line))
        return; /* control line: timing only, never forwarded or logged */
    /* Control lines go to the priority queue and are not logged. */
    if (strncmp(line, "HAVE ", 5) == 0 || strncmp(line, "ACK ", 4) == 0 ||
        strncmp(line, "^WIN ", 5) == 0) {
        append_to(ctlfile, 1, line);
        return;
    }
    append_to(queuefile, 1, line);
    append_to(logfile, 0, line);
}

/* Read new lines appended by other processes and send them to our client.
 * Format in the queue is "<session-id>:message". Only complete lines are
 * processed; a trailing partial line is left for the next poll. At most
 * MAX_FORWARD_PER_POLL lines are sent per call, so a large backlog cannot
 * starve reading from our own client; the rest drains on later polls. */
static int forward_from(const char *path, long *offset, int cap) {
    struct stat st;
    if (stat(path, &st) != 0) return 0;
    if (*offset > st.st_size) *offset = 0;
    FILE *f = fopen(path, "r");
    if (!f) return 0;
    if (fseek(f, *offset, SEEK_SET) != 0) {
        fclose(f);
        return 0;
    }
    char line[BUF_SIZE + 192];
    int forwarded = 0;
    while (forwarded < cap && fgets(line, sizeof(line), f)) {
        size_t len = strlen(line);
        if (len == 0 || line[len - 1] != '\n') {
            break; /* partial line: wait for it to complete */
        }
        *offset = ftell(f);
        forwarded++;
        char *colon = strchr(line, ':');
        if (!colon) continue;
        /* Sender is the session ID before the first colon. */
        size_t id_len = (size_t)(colon - line);
        if (id_len == strlen(session_id) &&
            strncmp(line, session_id, id_len) == 0)
            continue; /* our own line */
        fputs(colon + 1, stdout);
        fflush(stdout);
        if (path == queuefile) {
            /* Frame header "#<seq> <name> <len>": the next <len>
             * body bytes (+newline) belong to this frame. */
            if (frame_remaining > 0) {
                frame_remaining -= (long)strlen(colon + 1);
                if (frame_remaining < 0) frame_remaining = 0;
            } else {
                long seq, len; char nm[64];
                if (sscanf(colon + 1, "#%ld %63s %ld", &seq, nm, &len) == 3
                    && len > 0 && len <= 1000000)
                    frame_remaining = len + 1;
                    frame_since = time(NULL);
            }
        }
    }
    fclose(f);
    return forwarded;
}

static int forward_new_lines(void) {
    /* Control first: ACKs must not queue behind bulk data.  But a
     * control line must never interleave into a multi-line frame
     * body, or the receiver's frame parser corrupts the chunk
     * (observed 2026-12-16: resends repeatedly decode-erroring). */
    if (frame_remaining > 0 && time(NULL) - frame_since > 60)
        frame_remaining = 0; /* stalled/truncated frame: resync */
    int forwarded = 0;
    if (frame_remaining == 0)
        forwarded += forward_from(ctlfile, &ctl_offset, 500);
    forwarded += forward_from(queuefile, &read_offset, max_forward);
    if (frame_remaining == 0)
        forwarded += forward_from(ctlfile, &ctl_offset, 500);
    if (forwarded > 0) publish_offset(read_offset);
    return forwarded;
}

/* Wait for stdin input or queue-file activity, up to timeout_ms.
 * Returns 1 if stdin is readable, 0 on timeout/queue activity,
 * -1 on error.  On kqueue systems EVFILT_VNODE on the queue file
 * wakes us the moment another connection appends, so forwarding
 * latency no longer depends on the poll interval; the timeout
 * remains as a safety poll (rotation, missed events).  Elsewhere
 * this is plain select() with the adaptive interval, as before.
 * Timing only: content is never inspected here. */
static int wait_input(int timeout_ms) {
#ifdef HAVE_KQUEUE
    static int kq = -1;
    static int qfd = -1;
    if (kq < 0) {
        kq = kqueue();
        if (kq >= 0) {
            struct kevent ev;
            EV_SET(&ev, STDIN_FILENO, EVFILT_READ, EV_ADD, 0, 0, NULL);
            kevent(kq, &ev, 1, NULL, 0, NULL);
        }
    }
    if (kq >= 0) {
        if (qfd < 0) {
            qfd = open(queuefile, O_RDONLY);
            if (qfd >= 0) {
                struct kevent ev;
                EV_SET(&ev, qfd, EVFILT_VNODE, EV_ADD | EV_CLEAR,
                       NOTE_WRITE | NOTE_EXTEND | NOTE_DELETE |
                       NOTE_RENAME, 0, NULL);
                kevent(kq, &ev, 1, NULL, 0, NULL);
            }
        }
        struct timespec ts = {timeout_ms / 1000,
                              (timeout_ms % 1000) * 1000000L};
        struct kevent out[2];
        int n = kevent(kq, NULL, 0, out, 2, &ts);
        if (n < 0) return errno == EINTR ? 0 : -1;
        int stdin_ready = 0;
        for (int i = 0; i < n; i++) {
            if (out[i].filter == EVFILT_READ) stdin_ready = 1;
            if (out[i].filter == EVFILT_VNODE &&
                (out[i].fflags & (NOTE_DELETE | NOTE_RENAME))) {
                close(qfd); /* rotated: reopen next wait */
                qfd = -1;
            }
        }
        return stdin_ready;
    }
#endif
    fd_set rfds;
    FD_ZERO(&rfds);
    FD_SET(STDIN_FILENO, &rfds);
    struct timeval tv = {timeout_ms / 1000, (timeout_ms % 1000) * 1000};
    int r = select(STDIN_FILENO + 1, &rfds, NULL, NULL, &tv);
    if (r < 0) return errno == EINTR ? 0 : -1;
    return (r > 0 && FD_ISSET(STDIN_FILENO, &rfds)) ? 1 : 0;
}

int main(int argc, char *argv[]) {
    if (argc < 2) {
        fprintf(stderr, "usage: %s <log-file> [queue-file]\n", argv[0]);
        return 1;
    }
    logfile = argv[1];
    static char queue_default[BUF_SIZE];
    if (argc >= 3) {
        queuefile = argv[2];
    } else {
        /* Default queue sits beside the log: "<log>.queue". This keeps
         * the old single-argument inetd.conf line working unchanged. */
        snprintf(queue_default, sizeof(queue_default), "%s.queue", logfile);
        queuefile = queue_default;
    }
    snprintf(ctlfile, sizeof(ctlfile), "%s.ctl", queuefile);
    snprintf(session_id, sizeof(session_id), "%ld-%d",
             (long)time(NULL), (int)getpid());

    /* Only forward queue lines appended after we start. */
    struct stat st;
    if (stat(queuefile, &st) == 0) {
        read_offset = st.st_size;
    } else {
        read_offset = 0;
    }
    if (stat(ctlfile, &st) == 0) ctl_offset = st.st_size;

    snprintf(readers_dir, sizeof(readers_dir), "%s.readers", queuefile);
    mkdir(readers_dir, 0755);
    snprintf(my_offset_file, sizeof(my_offset_file), "%s/%d",
             readers_dir, (int)getpid());
    publish_offset(read_offset);
    atexit(remove_offset_file);

    setvbuf(stdout, NULL, _IONBF, 0); /* unbuffered: send immediately */

    char inbuf[BUF_SIZE];
    size_t inlen = 0;
    while (1) {
        /* Mode expiry: fall back to idle so a forgotten boost/mid
         * cannot pin this connection at fast polling. */
        if (mode_expiry && time(NULL) >= mode_expiry)
            set_mode(IDLE_CEILING_MS, IDLE_FLOOR_MS, 0,
                     MAX_FORWARD_PER_POLL);
        int r = wait_input(poll_interval_ms);
        if (r < 0) break;
        if (r > 0) {
            ssize_t n = read(STDIN_FILENO, inbuf + inlen,
                             sizeof(inbuf) - inlen - 1);
            if (n <= 0) break; /* client disconnected */
            inlen += (size_t)n;
            inbuf[inlen] = '\0';
            char *start = inbuf;
            char *nl;
            while ((nl = strchr(start, '\n')) != NULL) {
                *nl = '\0';
                size_t ll = strlen(start);
                if (ll > 0 && start[ll - 1] == '\r')
                    start[ll - 1] = '\0'; /* strip CR */
                append_line(start);
                start = nl + 1;
            }
            size_t remaining = inlen - (size_t)(start - inbuf);
            memmove(inbuf, start, remaining);
            inlen = remaining;
            /* Own client is active: a reply may follow, poll at floor. */
            poll_interval_ms = poll_floor_ms;
            if (mode_expiry)
                mode_expiry = time(NULL) + mode_expiry_s;
        }
        int forwarded = forward_new_lines();
        /* Traffic renews the mode: expiry is an idle timeout, so a
         * transfer longer than the window does not fall back to idle
         * mid-stream. */
        if (mode_expiry && forwarded > 0)
            mode_expiry = time(NULL) + mode_expiry_s;
        /* Adaptive interval within the mode ceiling: activity quarters
         * the interval (down to the floor), silence doubles it (up to
         * the ceiling). Frequency only; content is never inspected. */
        if (forwarded > 0) {
            poll_interval_ms /= 4;
            if (poll_interval_ms < poll_floor_ms)
                poll_interval_ms = poll_floor_ms;
        } else {
            poll_interval_ms *= 2;
            if (poll_interval_ms > poll_ceiling_ms)
                poll_interval_ms = poll_ceiling_ms;
        }
    }
    return 0;
}
