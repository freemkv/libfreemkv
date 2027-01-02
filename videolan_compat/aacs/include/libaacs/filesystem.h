/*
 * Files that the program opens for this library, as libaacs 0.13 has them.
 *
 * Part of freemkv, MIT licence.
 */

#ifndef AACS_FILESYSTEM_H_
#define AACS_FILESYSTEM_H_

#include <stdint.h>

#ifndef AACS_PUBLIC
#define AACS_PUBLIC
#endif

#ifdef __cplusplus
extern "C" {
#endif

/* An open file. Each function gets the file itself. */
typedef struct aacs_file_s AACS_FILE_H;
struct aacs_file_s {
    void *internal; /* the program's own */

    void    (*close)(AACS_FILE_H *file);
    /* Origin as for fseek. The new position, or below 0. */
    int64_t (*seek)(AACS_FILE_H *file, int64_t offset, int32_t origin);
    int64_t (*tell)(AACS_FILE_H *file);
    /* Not 0 once a read came to the end. */
    int     (*eof)(AACS_FILE_H *file);
    /* The number of bytes, 0 at the end, below 0 for an error. */
    int64_t (*read)(AACS_FILE_H *file, uint8_t *buf, int64_t size);
    /* The number of bytes. A size of 0 flushes: 0 when that worked. */
    int64_t (*write)(AACS_FILE_H *file, const uint8_t *buf, int64_t size);
};

/* Opens a path in a mode as for fopen; NULL when it cannot. */
typedef AACS_FILE_H *(*AACS_FILE_OPEN)(const char *filename, const char *mode);

/* Opens every file with this function from now on, those of discs, the key
 * files and the cache; NULL brings the first one back. Returns the function in
 * use before. */
AACS_PUBLIC AACS_FILE_OPEN aacs_register_file(AACS_FILE_OPEN p);

/* Opens a file of the disc for reading, by its path from the root of the disc.
 * The handle is the program's own. */
typedef AACS_FILE_H *(*AACS_FILE_OPEN2)(void *handle, const char *filename);

/* Reads the files of this disc with that function. Call it before
 * aacs_open_device. */
struct aacs;
AACS_PUBLIC void aacs_set_fopen(struct aacs *aacs, void *handle, AACS_FILE_OPEN2 p);

#ifdef __cplusplus
}
#endif

#endif /* AACS_FILESYSTEM_H_ */
