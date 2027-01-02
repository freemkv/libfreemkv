/*
 * An image that the program reads itself.
 *
 * Part of freemkv, MIT licence.
 */

#ifndef UDFREAD_BLOCKINPUT_H_
#define UDFREAD_BLOCKINPUT_H_

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#ifndef UDF_BLOCK_SIZE
#define UDF_BLOCK_SIZE 2048
#endif

typedef struct udfread_block_input udfread_block_input;

struct udfread_block_input {
    /* Called once by udfread_close(). May be NULL. */
    int (*close)(udfread_block_input *input);

    /* Reads nblocks blocks from block lba into buf and returns how many it
     * read; less than 1 is a failure. flags are those of
     * udfread_read_blocks(). Called from one thread at a time. */
    int (*read)(udfread_block_input *input, uint32_t lba, void *buf,
                uint32_t nblocks, int flags);

    /* How many blocks the image has. May be NULL. */
    uint32_t (*size)(udfread_block_input *input);
};

#ifdef __cplusplus
}
#endif

#endif /* UDFREAD_BLOCKINPUT_H_ */
