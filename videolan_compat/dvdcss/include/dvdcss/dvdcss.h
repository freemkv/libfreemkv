/*
 * The functions of this library, which are those of libdvdcss 1.6.
 *
 * Part of freemkv, MIT licence. An independent implementation with the same
 * interface; not made by VideoLAN.
 */

#ifndef DVDCSS_DVDCSS_H
#define DVDCSS_DVDCSS_H 1

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Bytes in a block. All positions and counts below are in blocks. */
#define DVDCSS_BLOCK_SIZE   2048

/* For dvdcss_seek() and dvdcss_read(): nothing special. */
#define DVDCSS_NOFLAGS      0

/* For dvdcss_read(): descramble what is read. */
#define DVDCSS_READ_DECRYPT (1 << 0)

/* For dvdcss_seek(): the position is in the video of a title; look up its key
 * unless the method is "title". */
#define DVDCSS_SEEK_MPEG    (1 << 0)

/* For dvdcss_seek(): the position is the first block of a title; look up its
 * key. */
#define DVDCSS_SEEK_KEY     (1 << 1)

/* An open disc. */
typedef struct dvdcss_s *dvdcss_t;

/* A disc that the program reads itself. pf_seek gets a position in bytes and
 * returns 0 when it worked. The other two return the number of bytes read, or
 * a negative number. */
typedef struct dvdcss_stream_cb {
    int (*pf_seek)(void *p_stream, uint64_t i_pos);
    int (*pf_read)(void *p_stream, void *p_buffer, int i_read);
    int (*pf_readv)(void *p_stream, const void *p_iovec, int i_blocks);
} dvdcss_stream_cb;

/* Open a disc image by its path. NULL when that does not work. */
extern dvdcss_t dvdcss_open(const char *psz_target);

/* Open a disc that the program reads itself. */
extern dvdcss_t dvdcss_open_stream(void *p_stream, dvdcss_stream_cb *p_stream_cb);

/* Close it. Returns 0. */
extern int dvdcss_close(dvdcss_t dvdcss);

/* Go to a block. Returns the block, or a negative number. */
extern int dvdcss_seek(dvdcss_t dvdcss, int i_blocks, int i_flags);

/* Read blocks. Returns how many were read, which is fewer at the end of the
 * disc, or a negative number. */
extern int dvdcss_read(dvdcss_t dvdcss, void *p_buffer, int i_blocks, int i_flags);

/* The same into i_blocks buffers of a struct iovec array. */
extern int dvdcss_readv(dvdcss_t dvdcss, void *p_iovec, int i_blocks, int i_flags);

/* What went wrong last, in English. */
extern const char *dvdcss_error(const dvdcss_t dvdcss);

/* 1 when the disc is scrambled or may be, as an image always may. */
extern int dvdcss_is_scrambled(dvdcss_t dvdcss);

/* 0: no encryption of DVD-Audio or of recorders. */
extern int dvdcss_get_encryption_type(dvdcss_t dvdcss);

#ifdef __cplusplus
}
#endif

#endif /* DVDCSS_DVDCSS_H */
