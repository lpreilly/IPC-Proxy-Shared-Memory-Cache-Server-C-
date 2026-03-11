#include <mqueue.h>
#include <sys/mman.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>

#include "gfserver.h"
#include "shm_channel.h"
#include "cache-student.h"
#include "steque.h"

extern steque_t        free_segments;
extern pthread_mutex_t pool_lock;
extern pthread_cond_t  pool_cond;

ssize_t handle_with_cache(gfcontext_t *ctx, char *path, void *arg) {
    segment_info_t *pool = (segment_info_t *)arg;
    int seg_idx = -1;
    ssize_t bytes_sent = SERVER_FAILURE;

    pthread_mutex_lock(&pool_lock);
    while (steque_isempty(&free_segments))
        pthread_cond_wait(&pool_cond, &pool_lock);
    seg_idx = (int)(long)steque_pop(&free_segments);
    pthread_mutex_unlock(&pool_lock);

    segment_info_t *my_seg = &pool[seg_idx];
    shm_segment_t  *shm   = (shm_segment_t *)my_seg->ptr;

    pthread_mutex_lock(&shm->lock);
    shm->status       = SEG_STATUS_FREE;
    shm->file_size    = 0;
    shm->bytes_in_seg = 0;
    pthread_mutex_unlock(&shm->lock);

    // open MQ, retry a few times if cache hasn't started yet
    mqd_t mq = (mqd_t)-1;
    int attempts = 0;
    while (mq == (mqd_t)-1 && attempts < 10) {
        mq = mq_open(SHM_CACHE_MQ_NAME, O_WRONLY);
        if (mq == (mqd_t)-1) {
            if (errno == ENOENT) {
                sleep(1);
                attempts++;
            } else {
                perror("mq_open");
                goto release_segment;
            }
        }
    }
    if (mq == (mqd_t)-1) {
        fprintf(stderr, "handle_with_cache: cache MQ unavailable\n");
        goto release_segment;
    }

    cache_request_t req;
    memset(&req, 0, sizeof(req));
    strncpy(req.path,     path,         sizeof(req.path)     - 1);
    strncpy(req.shm_name, my_seg->name, sizeof(req.shm_name) - 1);
    req.total_size = my_seg->total_size;

    if (mq_send(mq, (const char *)&req, sizeof(req), 0) == -1) {
        perror("mq_send");
        mq_close(mq);
        goto release_segment;
    }
    mq_close(mq);

    int header_sent = 0;
    bytes_sent = 0;

    pthread_mutex_lock(&shm->lock);

    while (1) {
        while (shm->status == SEG_STATUS_FREE)
            pthread_cond_wait(&shm->cond_proxy, &shm->lock);

        int    cur_status   = shm->status;
        size_t cur_bytes    = shm->bytes_in_seg;
        size_t cur_filesize = shm->file_size;

        if (cur_status == SEG_STATUS_NOT_FOUND) {
            pthread_mutex_unlock(&shm->lock);
            gfs_sendheader(ctx, GF_FILE_NOT_FOUND, 0);
            bytes_sent = 0;
            goto release_segment;
        }
        if (cur_status == SEG_STATUS_ERROR) {
            pthread_mutex_unlock(&shm->lock);
            bytes_sent = SERVER_FAILURE;
            goto release_segment;
        }

        if (!header_sent) {
            pthread_mutex_unlock(&shm->lock);
            gfs_sendheader(ctx, GF_OK, cur_filesize);
            header_sent = 1;
            pthread_mutex_lock(&shm->lock);
            cur_status = shm->status;
            cur_bytes  = shm->bytes_in_seg;
        }

        pthread_mutex_unlock(&shm->lock);

        ssize_t sent = gfs_send(ctx, shm->data, cur_bytes);
        if (sent != (ssize_t)cur_bytes) {
            bytes_sent = SERVER_FAILURE;
            pthread_mutex_lock(&shm->lock);
            shm->status = SEG_STATUS_FREE;
            pthread_cond_signal(&shm->cond_cache);
            pthread_mutex_unlock(&shm->lock);
            goto release_segment;
        }
        bytes_sent += sent;

        pthread_mutex_lock(&shm->lock);

        shm->status = SEG_STATUS_FREE;
        pthread_cond_signal(&shm->cond_cache);

        if (cur_status == SEG_STATUS_DONE)
            break;
    }

    pthread_mutex_unlock(&shm->lock);

release_segment:
    pthread_mutex_lock(&pool_lock);
    steque_enqueue(&free_segments, (void*)(long)seg_idx);
    pthread_cond_signal(&pool_cond);
    pthread_mutex_unlock(&pool_lock);

    return bytes_sent;
}