/* What the programs share: a file to keep what was read, and an end when something fails. */
#include <stdio.h>
#include <stdlib.h>

#define CHECK(what) \
    do { \
        if (!(what)) { \
            fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #what); \
            exit(1); \
        } \
    } while (0)

static FILE *create(const char *path)
{
    FILE *file = fopen(path, "wb");
    CHECK(file);
    return file;
}

static inline void put(FILE *file, const void *data, size_t size)
{
    CHECK(fwrite(data, 1, size, file) == size);
}
