/* Benchmark only. Observe the successful exec of a known Linux runner. */
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ptrace.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static void fail(const char *message)
{
    perror(message);
    exit(125);
}

static void invalid(const char *message)
{
    fprintf(stderr, "linux-exec-control: %s\n", message);
    exit(125);
}

static uint64_t now_ns(void)
{
    struct timespec time;
    if (clock_gettime(CLOCK_MONOTONIC, &time) < 0)
        fail("clock_gettime");
    return (uint64_t)time.tv_sec * UINT64_C(1000000000) + (uint64_t)time.tv_nsec;
}

static int wait_child(pid_t child)
{
    int status;
    pid_t result;
    do {
        result = waitpid(child, &status, 0);
    } while (result < 0 && errno == EINTR);
    if (result < 0)
        fail("waitpid");
    return status;
}

static void resume_child(pid_t child, int request)
{
    if (ptrace(request, child, NULL, NULL) < 0)
        fail("ptrace resume");
}

static uint64_t wait_for_exec(pid_t child)
{
    int status = wait_child(child);
    uint64_t observed = now_ns();
    if (!WIFSTOPPED(status) || WSTOPSIG(status) != SIGTRAP ||
        (unsigned)status >> 16 != PTRACE_EVENT_EXEC)
        invalid("expected an exec event from the traced child");
    return observed;
}

static bool same_image(pid_t child, const struct stat *expected)
{
    char proc_path[64];
    struct stat current;
    snprintf(proc_path, sizeof proc_path, "/proc/%jd/exe", (intmax_t)child);
    if (stat(proc_path, &current) < 0)
        fail("stat process image");
    return current.st_dev == expected->st_dev && current.st_ino == expected->st_ino;
}

static bool is_script(const char *path)
{
    FILE *file = fopen(path, "rb");
    if (!file)
        fail("open runner");
    unsigned char prefix[2];
    size_t count = fread(prefix, 1, sizeof prefix, file);
    if (ferror(file))
        fail("read runner");
    fclose(file);
    return count == 2 && prefix[0] == '#' && prefix[1] == '!';
}

static bool script_in_argv(pid_t child, const char *expected)
{
    char proc_path[64];
    snprintf(proc_path, sizeof proc_path, "/proc/%jd/cmdline", (intmax_t)child);
    FILE *file = fopen(proc_path, "rb");
    if (!file)
        fail("open runner argv");
    char *argument = NULL;
    size_t capacity = 0;
    bool found = false;
    while (getdelim(&argument, &capacity, '\0', file) >= 0) {
        if (strcmp(argument, expected) == 0) {
            found = true;
            break;
        }
    }
    if (ferror(file))
        fail("read runner argv");
    free(argument);
    fclose(file);
    return found;
}

int main(int argc, char **argv)
{
    if (argc < 5 || (strcmp(argv[2], "direct") != 0 && strcmp(argv[2], "shim") != 0))
        invalid("usage: linux-exec-control FD (direct|shim) REAL PROGRAM [ARGS...]");
    char *end;
    long fd = strtol(argv[1], &end, 10);
    if (end == argv[1] || *end || fd < 3 || fd > INT_MAX)
        invalid("expected a writable result descriptor");
    bool shim = strcmp(argv[2], "shim") == 0;
    bool script = is_script(argv[3]);
    struct stat runner, wrapper;
    if (stat(argv[3], &runner) < 0 || (shim && stat(argv[4], &wrapper) < 0))
        fail("stat launch path");

    uint64_t start = now_ns();
    pid_t child = fork();
    if (child < 0)
        fail("fork");
    if (child == 0) {
        close((int)fd);
        if (ptrace(PTRACE_TRACEME, 0, NULL, NULL) < 0)
            fail("ptrace TRACEME");
        if (raise(SIGSTOP) != 0)
            fail("raise SIGSTOP");
        execv(argv[4], argv + 4);
        fail("execv");
    }

    int status = wait_child(child);
    if (!WIFSTOPPED(status) || WSTOPSIG(status) != SIGSTOP)
        invalid("child failed to stop for the tracer");
    if (ptrace(PTRACE_SETOPTIONS, child, NULL, PTRACE_O_TRACEEXEC | PTRACE_O_EXITKILL) < 0) {
        kill(child, SIGKILL);
        fail("ptrace SETOPTIONS");
    }
    resume_child(child, PTRACE_CONT);
    uint64_t event = wait_for_exec(child);
    uint64_t stop_ns = 0;
    if (shim) {
        if (!same_image(child, &wrapper))
            invalid("first exec did not load the shim image");
        stop_ns = now_ns() - event;
        resume_child(child, PTRACE_CONT);
        event = wait_for_exec(child);
    }
    if (!(script ? script_in_argv(child, argv[3]) : same_image(child, &runner)))
        invalid("exec event did not load the expected runner");
    resume_child(child, PTRACE_DETACH);
    status = wait_child(child);
    if (dprintf((int)fd, "%" PRIu64 " %" PRIu64 "\n", event - start, stop_ns) < 0)
        fail("write timing");
    if (WIFEXITED(status))
        return WEXITSTATUS(status);
    if (WIFSIGNALED(status))
        return 128 + WTERMSIG(status);
    invalid("expected traced child to exit");
    return 125;
}
