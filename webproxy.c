#include <stdio.h>
#include <string.h>
#include <sys/signal.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <mqueue.h>
#include <fcntl.h>
#include <signal.h>
#include <unistd.h>
#include <errno.h>
#include <getopt.h>
#include <stdlib.h>
#include <pthread.h>

#include "shm_channel.h"
#include "cache-student.h"
#include "gfserver.h"
#include "steque.h"

#define USAGE                                                                         \
"usage:\n"                                                                            \
"  webproxy [options]\n"                                                              \
"options:\n"                                                                          \
"  -n [segment_count]  Number of segments to use (Default: 8)\n"                      \
"  -p [listen_port]    Listen port (Default: 25362)\n"                                \
"  -s [server]         The server to connect to (Default: GitHub test data)\n"        \
"  -t [thread_count]   Num worker threads (Default: 8)\n"                             \
"  -z [segment_size]   The segment size (in bytes, Default: 5712).\n"                 \
"  -h                  Show this help message\n"

steque_t        free_segments;
pthread_mutex_t pool_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t  pool_cond = PTHREAD_COND_INITIALIZER;

static segment_info_t *pool_metadata    = NULL;
static int             global_nsegments = 0;
static gfserver_t      gfs;

extern ssize_t handle_with_cache(gfcontext_t *ctx, char *path, void *arg);

static struct option gLongOptions[] = {
    {"server",        required_argument, NULL, 's'},
    {"segment-count", required_argument, NULL, 'n'},
    {"listen-port",   required_argument, NULL, 'p'},
    {"thread-count",  required_argument, NULL, 't'},
    {"segment-size",  required_argument, NULL, 'z'},
    {"help",          no_argument,       NULL, 'h'},
    {NULL,            0,                 NULL,  0}
};

static void _sig_handler(int signo) {
    if (signo == SIGTERM || signo == SIGINT) {
        gfserver_stop(&gfs);
        if (pool_metadata != NULL) {
            for (int i = 0; i < global_nsegments; i++) {
                if (pool_metadata[i].ptr != NULL)
                    munmap(pool_metadata[i].ptr, pool_metadata[i].total_size);
                shm_unlink(pool_metadata[i].name);
            }
            free(pool_metadata);
        }
        exit(0);
    }
}

int main(int argc, char **argv) {
    int option_char = 0;
    char *server __attribute__((unused)) = "https://raw.githubusercontent.com/gt-cs6200/image_data";
    unsigned int nsegments = 8;
    unsigned short port = 25362;
    unsigned short nworkerthreads = 8;
    size_t segsize = 5712;

    setbuf(stdout, NULL);
    signal(SIGTERM, _sig_handler);
    signal(SIGINT,  _sig_handler);

    while ((option_char = getopt_long(argc, argv, "s:n:p:t:z:h", gLongOptions, NULL)) != -1) {
        switch (option_char) {
            case 'p': port           = atoi(optarg); break;
            case 's': server         = optarg;       break;
            case 'n': nsegments      = atoi(optarg); break;
            case 'z': segsize        = atoi(optarg); break;
            case 't': nworkerthreads = atoi(optarg); break;
            case 'h': fprintf(stdout, "%s", USAGE);  exit(0);
            default:  fprintf(stderr, "%s", USAGE);  exit(1);
        }
    }

    steque_init(&free_segments);
    pool_metadata    = malloc(sizeof(segment_info_t) * nsegments);
    global_nsegments = (int)nsegments;

    if (!pool_metadata) {
        perror("malloc");
        exit(SERVER_FAILURE);
    }

    for (int i = 0; i < (int)nsegments; i++) {
        snprintf(pool_metadata[i].name, sizeof(pool_metadata[i].name),
                 "/shm_seg_%d_%d", getpid(), i);
        pool_metadata[i].total_size = segsize + sizeof(shm_segment_t);
        pool_metadata[i].ptr = NULL;

        shm_unlink(pool_metadata[i].name);

        int fd = shm_open(pool_metadata[i].name, O_CREAT | O_RDWR, 0666);
        if (fd == -1) { perror("shm_open"); exit(SERVER_FAILURE); }

        if (ftruncate(fd, (off_t)pool_metadata[i].total_size) == -1) {
            perror("ftruncate");
            close(fd);
            exit(SERVER_FAILURE);
        }

        shm_segment_t *s = mmap(NULL, pool_metadata[i].total_size,
                                 PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        close(fd);
        if (s == MAP_FAILED) { perror("mmap"); exit(SERVER_FAILURE); }

        pthread_mutexattr_t m_attr;
        pthread_condattr_t  c_attr;

        pthread_mutexattr_init(&m_attr);
        pthread_mutexattr_setpshared(&m_attr, PTHREAD_PROCESS_SHARED);
        pthread_mutex_init(&s->lock, &m_attr);
        pthread_mutexattr_destroy(&m_attr);

        pthread_condattr_init(&c_attr);
        pthread_condattr_setpshared(&c_attr, PTHREAD_PROCESS_SHARED);
        pthread_cond_init(&s->cond_proxy, &c_attr);
        pthread_cond_init(&s->cond_cache, &c_attr);
        pthread_condattr_destroy(&c_attr);

        s->status       = SEG_STATUS_FREE;
        s->file_size    = 0;
        s->bytes_in_seg = 0;
        pool_metadata[i].ptr = s;

        steque_enqueue(&free_segments, (void*)(long)i);
    }

    gfserver_init(&gfs, nworkerthreads);
    gfserver_setopt(&gfs, GFS_PORT, port);
    gfserver_setopt(&gfs, GFS_WORKER_FUNC, handle_with_cache);

    for (int i = 0; i < (int)nworkerthreads; i++)
        gfserver_setopt(&gfs, GFS_WORKER_ARG, i, (void *)pool_metadata);

    gfserver_serve(&gfs);

    return 0;
}