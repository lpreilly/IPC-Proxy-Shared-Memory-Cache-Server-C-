#ifndef __CACHE_STUDENT_H__844
#define __CACHE_STUDENT_H__844

#include "steque.h"
#include "shm_channel.h"

typedef struct {
    char name[64];
    shm_segment_t *ptr;
    size_t total_size;
} segment_info_t;

#endif // __CACHE_STUDENT_H__844