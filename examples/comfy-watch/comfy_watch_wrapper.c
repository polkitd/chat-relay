/* comfy_watch_wrapper.c - inetd entry for the comfy-watch restart
 * trigger (service comfy-watch, port 18925/tcp).
 *
 * inetd kills the program it called when the connection ends, so
 * this wrapper forks, starts a new session, and execs the agent;
 * the parent exits immediately.  The agent's singleton lock makes
 * a duplicate start exit on its own, so connecting to 18925 is a
 * safe "make sure it is running" trigger.
 *
 * inetd.conf:
 *   comfy-watch stream tcp nowait nobody /usr/local/bin/comfy_watch_wrapper comfy_watch_wrapper
 * /etc/services:
 *   comfy-watch 18925/tcp
 */
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <fcntl.h>

int main(void) {
    printf("This is comfy_watch_agent wrapper.\n");
    fflush(stdout);
    /* inetd kills the whole process group on disconnect; start a new
     * session so the agent is no longer its child in that sense. */
    if (fork() != 0) return 0;
    setsid();
    {
        int fd = open("/dev/null", O_RDWR);
        if (fd >= 0) {
            dup2(fd, 0); dup2(fd, 1); dup2(fd, 2);
            if (fd > 2) close(fd);
        }
    }
    execl("/usr/local/bin/comfy_watch_agent", "comfy_watch_agent",
          (char *)NULL);
    return 1;
}
