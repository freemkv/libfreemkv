/*
 * The functions of this library, which are those of libudfread 1.3.
 *
 * Part of freemkv, MIT licence. An independent implementation with the same
 * interface; not made by VideoLAN.
 */

#ifndef UDFREAD_H_
#define UDFREAD_H_

#include <stdint.h>
#include <sys/types.h>

#if defined(_MSC_VER) && !defined(ssize_t)
#include <basetsd.h>
typedef SSIZE_T ssize_t;
#endif

#ifdef __cplusplus
extern "C" {
#endif

/* A disc image, a list of one of its folders, and one of its files. */
typedef struct udfread      udfread;
typedef struct udfread_dir  UDFDIR;
typedef struct udfread_file UDFFILE;

struct udfread_block_input; /* blockinput.h */

/* Bytes in a block. */
#ifndef UDF_BLOCK_SIZE
#define UDF_BLOCK_SIZE 2048
#endif

/* ---- Set up, before an image is opened ---- */

/* NULL when there is no memory. */
udfread *udfread_init(void);

/* Which partition to read: its number, or one of these. 0 when accepted. */
#define UDFREAD_PARTITION_FIRST (-1)
#define UDFREAD_PARTITION_LAST  (-2)
int udfread_select_partition(udfread *udf, int partition);

/* Where messages go: a function like fprintf, or NULL for stderr. Nowhere
 * before this or udfread_set_log_level is called. 0 when
 * accepted. */
int udfread_set_log(udfread *udf, void *ctx, int (*logger)(void *ctx, const char *fmt, ...));

/* Which messages there are; this one may change at any time. */
#define UDFREAD_LOG_NONE  0
#define UDFREAD_LOG_ERROR 1
#define UDFREAD_LOG_INFO  2
#define UDFREAD_LOG_TRACE 3
int udfread_set_log_level(udfread *udf, int level);

/* ---- The image ---- */

/* Open one by its path. 0, or a negative number. */
int udfread_open(udfread *udf, const char *path);

/* Open one that the program reads itself. When it worked the input belongs to
 * the library until udfread_close(). */
int udfread_open_input(udfread *udf, struct udfread_block_input *input);

/* Close the image and free everything. Close its files and folders first. */
void udfread_close(udfread *udf);

/* The name of the disc; lives as long as the image is open. */
const char *udfread_get_volume_id(udfread *udf);

/* Copies up to size bytes of the 128 that name the set the disc belongs to.
 * Returns 128, or 0 when something is NULL. */
size_t udfread_get_volume_set_id(udfread *udf, void *buffer, size_t size);

/* ---- Folders ---- */

typedef enum {
    UDF_DT_UNKNOWN = 0,
    UDF_DT_DIR     = 1,
    UDF_DT_REG     = 2
} udfread_dirent_type;

struct udfread_dirent {
    unsigned int d_type;
    const char  *d_name;
};

/* Names are told apart by case. The parts of a path stand between slashes. */
UDFDIR *udfread_opendir(udfread *udf, const char *path);
UDFDIR *udfread_opendir_at(UDFDIR *dir, const char *name);

/* Fills in the next entry and returns it, or NULL at the end. */
struct udfread_dirent *udfread_readdir(UDFDIR *dir, struct udfread_dirent *entry);
void udfread_rewinddir(UDFDIR *dir);
void udfread_closedir(UDFDIR *dir);

/* ---- Files ---- */

UDFFILE *udfread_file_open(udfread *udf, const char *path);
UDFFILE *udfread_file_openat(UDFDIR *dir, const char *name);
void     udfread_file_close(UDFFILE *file);

/* In bytes, or a negative number. */
int64_t udfread_file_size(UDFFILE *file);

/* The block of the disc that holds a block of the file; 0 when none does. */
uint32_t udfread_file_lba(UDFFILE *file, uint32_t file_block);

/* Read whole blocks. The flags go to the program's own input. Returns how many
 * were read. */
uint32_t udfread_read_blocks(UDFFILE *file, void *buf, uint32_t file_block,
                             uint32_t num_blocks, int flags);

typedef enum {
    UDF_SEEK_SET = 0,
    UDF_SEEK_CUR = 1,
    UDF_SEEK_END = 2
} udfread_seek_type;

/* Read from a position, as with a file of the system. */
ssize_t udfread_file_read(UDFFILE *file, void *buf, size_t bytes);
int64_t udfread_file_tell(UDFFILE *file);
int64_t udfread_file_seek(UDFFILE *file, int64_t pos, int whence);

#ifdef __cplusplus
}
#endif

#endif /* UDFREAD_H_ */
