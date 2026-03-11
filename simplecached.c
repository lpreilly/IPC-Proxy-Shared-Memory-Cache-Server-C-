#include <stdio.h>
#include <unistd.h>
#include <string.h>
#include <signal.h>
#include <stdlib.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <mqueue.h>
#include <pthread.h>
#include <errno.h>

#include "cache-student.h"
#include "shm_channel.h"
#include "simplecache.h"
#include "gfserver.h"

#define MAX_THREADS 32

static int   nthreads = 6;
static mqd_t g_mq     = (mqd_t)-1;

static void _sig_handler(int signo) {
    if (signo == SIGTERM || signo == SIGINT) {
        if (g_mq != (mqd_t)-1) mq_close(g_mq);
        mq_unlink(SHM_CACHE_MQ_NAME);
        simplecache_destroy();
        exit(0);
    }
}

static void handle_request(cache_request_t *req) {
    int shm_fd = shm_open(req->shm_name, O_RDWR, 0666);
    if (shm_fd == -1) {
        perror("simplecached: shm_open");
        return;
    }

    shm_segment_t *shm = mmap(NULL, req->total_size,
                               PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    close(shm_fd);

    if (shm == MAP_FAILED) {
        perror("simplecached: mmap");
        return;
    }

    size_t data_capacity = req->total_size - sizeof(shm_segment_t);
    int fildes = simplecache_get(req->path);
    struct stat st;

    pthread_mutex_lock(&shm->lock);

    if (fildes < 0 || fstat(fildes, &st) < 0) {
        shm->file_size    = 0;
        shm->bytes_in_seg = 0;
        shm->status       = SEG_STATUS_NOT_FOUND;
        pthread_cond_signal(&shm->cond_proxy);
        pthread_mutex_unlock(&shm->lock);
        munmap(shm, req->total_size);
        return;
    }

    size_t total       = (size_t)st.st_size;
    size_t offset      = 0;
    int    first_chunk = 1;

    while (offset < total) {
        if (!first_chunk) {
            while (shm->status != SEG_STATUS_FREE)
                pthread_cond_wait(&shm->cond_cache, &shm->lock);
        }
        first_chunk = 0;

        size_t to_copy = total - offset;
        if (to_copy > data_capacity) to_copy = data_capacity;

        ssize_t bytes_read = 0;
        while ((size_t)bytes_read < to_copy) {
            ssize_t r = pread(fildes, shm->data + bytes_read,
                              to_copy - bytes_read, offset + bytes_read);
            if (r <= 0) break;
            bytes_read += r;
        }

        shm->bytes_in_seg = (size_t)bytes_read;
        if (offset == 0)
            shm->file_size = total;

        offset += (size_t)bytes_read;
        shm->status = (offset >= total) ? SEG_STATUS_DONE : SEG_STATUS_CHUNK;
        pthread_cond_signal(&shm->cond_proxy);

        if (shm->status == SEG_STATUS_DONE) {
            while (shm->status != SEG_STATUS_FREE)
                pthread_cond_wait(&shm->cond_cache, &shm->lock);
            break;
        }
    }

    pthread_mutex_unlock(&shm->lock);
    munmap(shm, req->total_size);
}

static void *worker_thread(void *arg) {
    mqd_t mq = *(mqd_t *)arg;

    while (1) {
        cache_request_t req;
        memset(&req, 0, sizeof(req));

        ssize_t r = mq_receive(mq, (char *)&req, sizeof(req), NULL);
        if (r == -1) {
            if (errno == EINTR) continue;
            perror("simplecached: mq_receive");
            continue;
        }

        handle_request(&req);
    }
    return NULL;
}

int main(int argc, char **argv) {
    char *cachedir = "locals.txt";
    int option_char;

    while ((option_char = getopt(argc, argv, "c:t:h")) != -1) {
        switch (option_char) {
            case 't': nthreads = atoi(optarg); break;
            case 'c': cachedir = optarg;       break;
            case 'h':
                printf("Usage: simplecached -c [dir] -t [threads]\n");
                exit(0);
        }
    }

    if (nthreads < 1)          nthreads = 1;
    if (nthreads > MAX_THREADS) nthreads = MAX_THREADS;

    signal(SIGINT,  _sig_handler);
    signal(SIGTERM, _sig_handler);

    simplecache_init(cachedir);

    struct mq_attr attr = {
        .mq_flags   = 0,
        .mq_maxmsg  = 10,
        .mq_msgsize = sizeof(cache_request_t),
        .mq_curmsgs = 0
    };

    mq_unlink(SHM_CACHE_MQ_NAME);
    g_mq = mq_open(SHM_CACHE_MQ_NAME, O_RDONLY | O_CREAT, 0666, &attr);
    if (g_mq == (mqd_t)-1) {
        perror("simplecached: mq_open");
        exit(1);
    }

    printf("Cache Daemon started. Waiting for requests...\n");
    fflush(stdout);

    pthread_t threads[MAX_THREADS];
    for (int i = 0; i < nthreads; i++) {
        if (pthread_create(&threads[i], NULL, worker_thread, &g_mq) != 0) {
            perror("simplecached: pthread_create");
            exit(1);
        }
    }

    for (int i = 0; i < nthreads; i++)
        pthread_join(threads[i], NULL);

    mq_close(g_mq);
    mq_unlink(SHM_CACHE_MQ_NAME);
    simplecache_destroy();
    return 0;
}