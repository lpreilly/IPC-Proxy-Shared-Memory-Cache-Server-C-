#ifndef SHM_CHANNEL_H
#define SHM_CHANNEL_H

#include <pthread.h>
#include <sys/types.h>
#include <stddef.h>

/* segment status codes */
#define SEG_STATUS_FREE       0
#define SEG_STATUS_CHUNK      1
#define SEG_STATUS_DONE       2
#define SEG_STATUS_NOT_FOUND  3
#define SEG_STATUS_ERROR      4

/* sent from proxy to cache via MQ */
typedef struct {
    char   path[256];
    char   shm_name[64];
    size_t total_size;
} cache_request_t;

/* layout of each shared memory segment */
typedef struct {
    pthread_mutex_t lock;
    pthread_cond_t  cond_proxy;  /* cache -> proxy */
    pthread_cond_t  cond_cache;  /* proxy -> cache */

    int    status;
    size_t file_size;
    size_t bytes_in_seg;

    char data[];
} shm_segment_t;

#define SHM_CACHE_MQ_NAME "/webproxy_mq_gios_final"

#endif