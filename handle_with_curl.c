#include <curl/curl.h>
#include <stdlib.h>
#include <string.h>
#include "proxy-student.h"
#include "gfserver.h"

typedef struct {
    gfcontext_t *ctx;
    int header_sent;
} curl_worker_t;

static size_t write_callback(void *ptr, size_t size, size_t nmemb, void *userdata) {
    size_t realsize = size * nmemb;
    curl_worker_t *worker = (curl_worker_t *)userdata;
    return (gfs_send(worker->ctx, ptr, realsize) == (ssize_t)realsize) ? realsize : 0;
}

static size_t header_callback(char *buffer, size_t size, size_t nitems, void *userdata) {
    size_t total = size * nitems;
    curl_worker_t *worker = (curl_worker_t *)userdata;

    if (strstr(buffer, "HTTP/1.1 404") || strstr(buffer, "HTTP/1.0 404")) {
        if (!worker->header_sent) {
            gfs_sendheader(worker->ctx, GF_FILE_NOT_FOUND, 0);
            worker->header_sent = 1;
        }
    }

    if (strncasecmp(buffer, "Content-Length:", 15) == 0) {
        if (!worker->header_sent) {
            size_t val = atol(buffer + 15);
            gfs_sendheader(worker->ctx, GF_OK, val);
            worker->header_sent = 1;
        }
    }

    return total;
}

ssize_t handle_with_curl(gfcontext_t *ctx, const char *path, void* arg) {
    char *server_base = (char *)arg;
    CURL *curl;
    CURLcode res;
    curl_worker_t worker = { .ctx = ctx, .header_sent = 0 };

    char *full_url = malloc(strlen(server_base) + strlen(path) + 1);
    if (!full_url) return SERVER_FAILURE;
    strcpy(full_url, server_base);
    strcat(full_url, path);

    curl = curl_easy_init();
    if (curl) {
        curl_easy_setopt(curl, CURLOPT_URL, full_url);
        curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, header_callback);
        curl_easy_setopt(curl, CURLOPT_HEADERDATA, &worker);
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_callback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &worker);
        curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);

        res = curl_easy_perform(curl);

        if (res != CURLE_OK && !worker.header_sent) {
            gfs_sendheader(ctx, GF_ERROR, 0);
        } else if (res == CURLE_OK && !worker.header_sent) {
            // no Content-Length header came through, try getinfo
            double cl;
            curl_easy_getinfo(curl, CURLINFO_CONTENT_LENGTH_DOWNLOAD, &cl);
            gfs_sendheader(ctx, GF_OK, (size_t)cl);
        }

        curl_easy_cleanup(curl);
    }

    free(full_url);
    return 0;
}

ssize_t handle_with_file(gfcontext_t *ctx, const char *path, void* arg){
    return handle_with_curl(ctx, path, arg);
}