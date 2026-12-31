#define _POSIX_C_SOURCE 200809L
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <string.h>

// Same three-column, little-endian dense DTA fast path as statio_core.
// Read via memcpy so unaligned input has defined behaviour.
static int decode(const unsigned char *restrict p, size_t n, double *restrict a,
                  double *restrict b, double *restrict c) {
    uint64_t bad = 0;
    for (size_t i = 0; i < n; i++) {
        uint64_t x[3];
        memcpy(x, p + 24*i, 24);
        for (int j = 0; j < 3; j++)
            bad |= (x[j] & INT64_MAX) >= UINT64_C(0x7fe0000000000000);
        memcpy(a+i, x, 8);
        memcpy(b+i, x+1, 8);
        memcpy(c+i, x+2, 8);
    }
    return !bad;
}

static uint64_t now(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) abort();
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

int main(int argc, char **argv) {
    if (argc != 3) return 1;
    FILE *fp = fopen(argv[1], "rb");
    if (!fp || fseek(fp, 0, SEEK_END)) return 1;
    long bytes = ftell(fp);
    if (bytes <= 0 || bytes % 24) return 1;
    rewind(fp);
    size_t n = bytes / 24;
    unsigned char *p = malloc(bytes);
    double *out = malloc(bytes);
    if (!p || !out || fread(p, 1, bytes, fp) != (size_t)bytes) return 1;
    fclose(fp);
    int (*volatile run)(const unsigned char*,size_t,double*,double*,double*) = decode;
    for (int i = -3; i < 9; i++) {
        uint64_t t = now();
        int ok = run(p, n, out, out+n, out+2*n);
        uint64_t elapsed = now() - t;
        if (!ok) return 1;
        if (i >= 0) printf("%llu\n", (unsigned long long)elapsed);
    }
    fp = fopen(argv[2], "wb");
    if (!fp || fwrite(out,24,n,fp)!=n || fclose(fp)) return 1;
    free(p);
    free(out);
    return 0;
}
