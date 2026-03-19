#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <curl/curl.h>
#include <regex.h>
#include <sys/stat.h>
#include <errno.h>
#include <stdint.h>
#include <libgen.h>
#include <ctype.h>
#include <bits/getopt_core.h>

#define MAX_WORKERS 8
#define MAX_RETRIES 3
#define CHUNK_TIMEOUT 30
#define BUFFER_SIZE 1024 * 1024

// Global configuration
typedef struct
{
    const char *m3u8_url;
    const char *output_path;
    char *temp_dir; // Changed from const char* to char*
    int chunk_count;
    char **chunk_urls;
    pthread_mutex_t mutex;
    int success_count;
} AppConfig;

AppConfig g_config;

// Memory write callback (used by libcurl to get M3U8 content)
size_t write_memory_callback(void *contents, size_t size, size_t nmemb, void *userp)
{
    size_t realsize = size * nmemb;
    char **mem = (char **)userp;

    *mem = realloc(*mem, realsize + 1);
    if (*mem == NULL)
    {
        fprintf(stderr, "Memory allocation failed\n");
        return 0;
    }

    memcpy(*mem, contents, realsize);
    (*mem)[realsize] = 0;
    return realsize;
}

// Download single TS chunk
void *download_chunk(void *arg)
{
    int chunk_index = *(int *)arg;
    free(arg);

    char chunk_path[512];
    snprintf(chunk_path, sizeof(chunk_path), "%s/chunk_%05d.ts", g_config.temp_dir, chunk_index);

    // Check if chunk already exists and is valid
    struct stat st;
    if (stat(chunk_path, &st) == 0 && st.st_size > 0)
    {
        pthread_mutex_lock(&g_config.mutex);
        g_config.success_count++;
        pthread_mutex_unlock(&g_config.mutex);
        return NULL;
    }

    CURL *curl = curl_easy_init();
    if (!curl)
        return NULL;

    // Set request parameters
    curl_easy_setopt(curl, CURLOPT_URL, g_config.chunk_urls[chunk_index]);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, CHUNK_TIMEOUT);

    // Set Referer header
    char referer[256];
    snprintf(referer, sizeof(referer), "Referer: %s", g_config.m3u8_url);
    struct curl_slist *headers = NULL;
    headers = curl_slist_append(headers, referer);
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);

    // Open file for writing
    FILE *fp = fopen(chunk_path, "wb");
    if (!fp)
    {
        curl_easy_cleanup(curl);
        curl_slist_free_all(headers);
        return NULL;
    }
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, fp);

    // Retry mechanism
    int success = 0;
    for (int attempt = 0; attempt <= MAX_RETRIES; attempt++)
    {
        CURLcode res = curl_easy_perform(curl);
        if (res == CURLE_OK)
        {
            long http_code = 0;
            curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
            if (http_code == 200)
            {
                success = 1;
                break;
            }
        }
        sleep(1); // Retry interval
    }

    fclose(fp);
    curl_easy_cleanup(curl);
    curl_slist_free_all(headers);

    // Delete empty file if download failed
    if (!success)
    {
        remove(chunk_path);
    }
    else
    {
        pthread_mutex_lock(&g_config.mutex);
        g_config.success_count++;
        pthread_mutex_unlock(&g_config.mutex);
    }

    return NULL;
}

// Parse M3U8 content to get chunk URLs
int parse_m3u8(const char *content, char ***chunk_urls, int *count)
{
    regex_t regex;
    int ret;

    // First try to match absolute URLs
    ret = regcomp(&regex, "^https?://.+$", REG_EXTENDED | REG_NEWLINE);
    if (ret != 0)
        return -1;

    regmatch_t match;
    const char *ptr = content;
    int url_count = 0;
    char **urls = NULL;

    while (regexec(&regex, ptr, 1, &match, 0) == 0)
    {
        int len = match.rm_eo - match.rm_so;
        char *url = malloc(len + 1);
        strncpy(url, ptr + match.rm_so, len);
        url[len] = 0;

        urls = realloc(urls, sizeof(char *) * (url_count + 1));
        urls[url_count++] = url;

        ptr += match.rm_eo;
    }
    regfree(&regex);

    // If no absolute URLs found, try to parse relative paths
    if (url_count == 0)
    {
        ret = regcomp(&regex, "^[^#].+$", REG_EXTENDED | REG_NEWLINE);
        if (ret != 0)
            return -1;

        ptr = content;
        while (regexec(&regex, ptr, 1, &match, 0) == 0)
        {
            int len = match.rm_eo - match.rm_so;
            char *path = malloc(len + 1);
            strncpy(path, ptr + match.rm_so, len);
            path[len] = 0;

            // Trim leading and trailing whitespace
            char *trimmed = path;
            while (*trimmed && isspace(*trimmed))
                trimmed++;
            char *end = trimmed + strlen(trimmed) - 1;
            while (end > trimmed && isspace(*end))
                end--;
            *(end + 1) = 0;

            if (strlen(trimmed) > 0)
            {
                // Concatenate base URL
                char base_url[512];
                strncpy(base_url, g_config.m3u8_url, sizeof(base_url));
                char *last_slash = strrchr(base_url, '/');
                if (last_slash)
                    *last_slash = 0;

                char *full_url = malloc(strlen(base_url) + strlen(trimmed) + 2);
                sprintf(full_url, "%s/%s", base_url, trimmed);

                urls = realloc(urls, sizeof(char *) * (url_count + 1));
                urls[url_count++] = full_url;
            }
            free(path);

            ptr += match.rm_eo;
        }
        regfree(&regex);
    }

    *chunk_urls = urls;
    *count = url_count;
    return url_count > 0 ? 0 : -1;
}

// Create temporary directory
int create_temp_dir(const char *output_path, char **temp_dir)
{
    char *dir = strdup(output_path);
    char *base = basename(dir);

    *temp_dir = malloc(strlen(output_path) + 6); // + ".temp"
    sprintf(*temp_dir, "%s.temp", output_path);

    int ret = mkdir(*temp_dir, 0755);
    if (ret != 0 && errno != EEXIST)
    {
        free(*temp_dir);
        *temp_dir = NULL;
        return -1;
    }

    free(dir);
    return 0;
}

// Merge TS chunks into MP4
int merge_chunks()
{
    char list_path[512];
    snprintf(list_path, sizeof(list_path), "%s/file_list.txt", g_config.temp_dir);

    FILE *fp = fopen(list_path, "w");
    if (!fp)
        return -1;

    for (int i = 0; i < g_config.chunk_count; i++)
    {
        char chunk_path[512];
        snprintf(chunk_path, sizeof(chunk_path), "%s/chunk_%05d.ts", g_config.temp_dir, i);

        // Get absolute path
        char abs_path[1024];
        if (realpath(chunk_path, abs_path) == NULL)
        {
            fclose(fp);
            return -1;
        }

        fprintf(fp, "file '%s'\n", abs_path);
    }
    fclose(fp);

    // Call FFmpeg
    char cmd[2048];
    snprintf(cmd, sizeof(cmd),
             "ffmpeg -f concat -safe 0 -i %s -c copy -y -loglevel error %s",
             list_path, g_config.output_path);

    int ret = system(cmd);
    return ret == 0 ? 0 : -1;
}

// Clean up temporary files
void cleanup_temp_dir()
{
    if (g_config.temp_dir)
    {
        char cmd[1024];
        snprintf(cmd, sizeof(cmd), "rm -rf %s", g_config.temp_dir);
        system(cmd);
        free(g_config.temp_dir); // Added: free dynamically allocated memory
        g_config.temp_dir = NULL;
    }
}

int main(int argc, char *argv[])
{
    // Parse command line arguments
    const char *m3u8_url = NULL;
    const char *output_path = "output.mp4";
    int opt;

    while ((opt = getopt(argc, argv, "u:f:")) != -1)
    {
        switch (opt)
        {
        case 'u':
            m3u8_url = optarg;
            break;
        case 'f':
            output_path = optarg;
            break;
        default:
            fprintf(stderr, "Usage: %s -u <m3u8_url> [-f <output_path>]\n", argv[0]);
            return 1;
        }
    }

    if (!m3u8_url)
    {
        fprintf(stderr, "M3U8 URL must be provided\n");
        return 1;
    }

    // Initialize global configuration
    memset(&g_config, 0, sizeof(g_config));
    g_config.m3u8_url = m3u8_url;
    g_config.output_path = output_path;
    pthread_mutex_init(&g_config.mutex, NULL);

    // Create temporary directory
    if (create_temp_dir(output_path, &g_config.temp_dir) != 0)
    {
        fprintf(stderr, "Failed to create temporary directory\n");
        return 1;
    }

    // Initialize CURL
    curl_global_init(CURL_GLOBAL_ALL);
    CURL *curl = curl_easy_init();
    if (!curl)
    {
        cleanup_temp_dir();
        return 1;
    }

    // Get M3U8 content
    char *m3u8_content = NULL;
    curl_easy_setopt(curl, CURLOPT_URL, m3u8_url);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 10);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_memory_callback);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &m3u8_content);

    CURLcode res = curl_easy_perform(curl);
    if (res != CURLE_OK)
    {
        fprintf(stderr, "Failed to get M3U8 file: %s\n", curl_easy_strerror(res));
        curl_easy_cleanup(curl);
        cleanup_temp_dir();
        return 1;
    }

    // Parse M3U8 to get chunk URLs
    if (parse_m3u8(m3u8_content, &g_config.chunk_urls, &g_config.chunk_count) != 0)
    {
        fprintf(stderr, "Failed to parse M3U8 file\n");
        free(m3u8_content);
        curl_easy_cleanup(curl);
        cleanup_temp_dir();
        return 1;
    }
    free(m3u8_content);
    curl_easy_cleanup(curl);

    printf("Retrieved %d TS chunks\n", g_config.chunk_count);

    // Multi-threaded chunk download
    pthread_t threads[MAX_WORKERS];
    int thread_count = g_config.chunk_count < MAX_WORKERS ? g_config.chunk_count : MAX_WORKERS;
    int current_chunk = 0;

    while (current_chunk < g_config.chunk_count)
    {
        int active_threads = 0;

        for (; active_threads < thread_count && current_chunk < g_config.chunk_count; active_threads++, current_chunk++)
        {
            int *index = malloc(sizeof(int));
            *index = current_chunk;
            if (pthread_create(&threads[active_threads], NULL, download_chunk, index) != 0)
            {
                fprintf(stderr, "Failed to create thread\n");
                free(index);
                current_chunk--; // Retry by decrementing
                break;
            }
        }

        // Wait for threads to complete
        for (int i = 0; i < active_threads; i++)
        {
            pthread_join(threads[i], NULL);
        }
    }

    // Check download results
    if (g_config.success_count != g_config.chunk_count)
    {
        fprintf(stderr, "Incomplete chunk download: %d/%d successful\n", g_config.success_count, g_config.chunk_count);
        cleanup_temp_dir();
        return 1;
    }

    // Merge chunks
    if (merge_chunks() != 0)
    {
        fprintf(stderr, "Failed to merge chunks\n");
        cleanup_temp_dir();
        return 1;
    }

    // Clean up temporary files
    cleanup_temp_dir();

    // Free resources
    for (int i = 0; i < g_config.chunk_count; i++)
    {
        free(g_config.chunk_urls[i]);
    }
    free(g_config.chunk_urls);
    pthread_mutex_destroy(&g_config.mutex);
    curl_global_cleanup();

    printf("Video saved to: %s\n", g_config.output_path);
    printf("Completed\n");
    return 0;
}