#define _POSIX_C_SOURCE 200809L
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

static int32_t width(const int32_t *p, size_t n) {
    int32_t largest = 0;
    for (size_t i = 1; i < n; ++i) {
        int32_t delta = p[i] - p[i - 1];
        largest = largest > delta ? largest : delta;
    }
    return largest;
}

static uint64_t now(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) abort();
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

int main(int argc, char **argv) {
    if (argc != 2) return 1;
    FILE *fp = fopen(argv[1], "rb");
    if (!fp || fseek(fp, 0, SEEK_END)) return 1;
    long bytes = ftell(fp);
    if (bytes < 8 || bytes % 4) return 1;
    rewind(fp);
    int32_t *p = malloc(bytes);
    if (!p || fread(p, 1, bytes, fp) != (size_t)bytes) return 1;
    fclose(fp);
    int32_t (*volatile run)(const int32_t *, size_t) = width;
    for (int i = -4; i < 11; i++) {
        uint64_t t = now();
        int32_t checksum = run(p, bytes / 4);
        uint64_t elapsed = now() - t;
        if (i >= 0) printf("%llu %d\n", (unsigned long long)elapsed, checksum);
    }
    free(p);
    return 0;
}
