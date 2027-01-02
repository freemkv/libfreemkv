/*
 * The functions of this library, which are those of libaacs 0.13.
 *
 * Part of freemkv, MIT licence. An independent implementation with the same
 * interface; not made by VideoLAN.
 */

#ifndef AACS_H_
#define AACS_H_

#include <stddef.h>
#include <stdint.h>

#ifndef AACS_PUBLIC
#define AACS_PUBLIC
#endif

#ifdef __cplusplus
extern "C" {
#endif

/* A disc. Threads may decrypt with one handle at the same time. */
typedef struct aacs AACS;

/* ---- Errors ---- */

#define AACS_SUCCESS                  0
#define AACS_ERROR_CORRUPTED_DISC    -1  /* a file of the disc is missing or damaged */
#define AACS_ERROR_NO_CONFIG         -2  /* no key file */
#define AACS_ERROR_NO_PK             -3  /* no key in it fits the disc */
#define AACS_ERROR_NO_CERT           -4
#define AACS_ERROR_CERT_REVOKED      -5
#define AACS_ERROR_MMC_OPEN          -6  /* a drive is needed for the volume ID */
#define AACS_ERROR_MMC_FAILURE       -7
#define AACS_ERROR_NO_DK             -8
#define AACS_ERROR_UNKNOWN           -9
#define AACS_ERROR_UNSUPPORTED_DISC -10  /* AACS 2, and no key for the disc */

/* A text in English, never NULL. */
AACS_PUBLIC const char *aacs_error_str(int error);

/* The version of the library in use. Each pointer may be NULL. */
AACS_PUBLIC void aacs_get_version(int *major, int *minor, int *micro);

/* ---- Open and close ---- */

/* A handle without a disc, NULL when there is no memory. */
AACS_PUBLIC AACS *aacs_init(void);

/* Whether keys that were worked out are kept for the next time: yes unless the
 * variable AACS_NO_CACHE is set. */
AACS_PUBLIC void aacs_set_key_caching(AACS *aacs, int enable);

/* Opens a disc: its folder, or an image of it. The path may be NULL after
 * aacs_set_fopen. The key file is a KEYDB.cfg; NULL for those in the usual
 * places. Returns AACS_SUCCESS or one of the errors. */
AACS_PUBLIC int aacs_open_device(AACS *aacs, const char *path, const char *keyfile_path);

/* Both in one. NULL when the disc cannot be opened. */
AACS_PUBLIC AACS *aacs_open(const char *path, const char *keyfile_path);

/* The same, but the handle is there after an error too, for what the disc says
 * without a key. */
AACS_PUBLIC AACS *aacs_open2(const char *path, const char *keyfile_path, int *error_code);

AACS_PUBLIC void aacs_close(AACS *aacs);

/* ---- Decrypt ---- */

#define AACS_TITLE_FIRST_PLAY 0
#define AACS_TITLE_TOP_MENU   0xffff

/* The title that the next units are from: its number on a Blu-ray, that of the
 * playlist on an HD DVD. */
AACS_PUBLIC void aacs_select_title(AACS *aacs, uint32_t title_number);

/* Decrypts 6144 bytes of a Blu-ray stream, from a multiple of that in the file,
 * or a pack of 2048 bytes of an HD DVD. 1 when the data is good now, 0 when no
 * key opens it, -1 when there is no key at all. */
AACS_PUBLIC int aacs_decrypt_unit(AACS *aacs, uint8_t *buf);

/* Removes only what the drive put on a unit. 1 when that worked. */
AACS_PUBLIC int aacs_decrypt_bus(AACS *aacs, uint8_t *buf);

/* Decrypts a file of an HD DVD's menus, all of it, in place. What is packed in
 * it starts at byte 283. 1 when that worked. */
AACS_PUBLIC int aacs_decrypt_file(AACS *aacs, uint8_t *buf, size_t size);

/* ---- What the disc says ---- */

/* These point into the handle, or are NULL. The volume ID and the serial
 * number (PMSN) are read by a drive. */
AACS_PUBLIC int            aacs_get_mkb_version(AACS *aacs);
AACS_PUBLIC const uint8_t *aacs_get_disc_id(AACS *aacs);               /* 20 bytes */
AACS_PUBLIC const uint8_t *aacs_get_vid(AACS *aacs);                   /* 16 bytes */
AACS_PUBLIC const uint8_t *aacs_get_pmsn(AACS *aacs);                  /* 16 bytes */
AACS_PUBLIC const uint8_t *aacs_get_mk(AACS *aacs);                    /* 16 bytes */
AACS_PUBLIC const uint8_t *aacs_get_content_cert_id(AACS *aacs);       /* 6 bytes */
AACS_PUBLIC const uint8_t *aacs_get_bdj_root_cert_hash(AACS *aacs);    /* 20 bytes */
AACS_PUBLIC const uint8_t *aacs2_get_bdj_root_cert_hash(AACS *aacs);   /* 32 bytes, AACS 2 */

#define AACS_BUS_ENCRYPTION_ENABLED 0x01  /* the disc asks for it */
#define AACS_BUS_ENCRYPTION_CAPABLE 0x02  /* the drive can do it */
AACS_PUBLIC uint32_t aacs_get_bus_encryption(AACS *aacs);

/* The copy control flags of a title, see cci_data.h. Release them with free(). */
struct aacs_basic_cci;
AACS_PUBLIC struct aacs_basic_cci *aacs_get_basic_cci(AACS *aacs, uint32_t title);

/* ---- This device ---- */

/* A random number of 16 bytes that stays the same, and one that is new with
 * each call. */
AACS_PUBLIC const uint8_t *aacs_get_device_binding_id(AACS *aacs);
AACS_PUBLIC const uint8_t *aacs_get_device_nonce(AACS *aacs);

/* ---- Revoked hosts and drives ---- */

/* The number id and the range that follow it. */
typedef struct {
    uint16_t range;
    uint8_t  id[6];
} AACS_RL_ENTRY;

/* The newest list from the discs so far, NULL for none. Each pointer may be
 * NULL. */
AACS_PUBLIC AACS_RL_ENTRY *aacs_get_hrl(int *num_entries, int *mkb_version);
AACS_PUBLIC AACS_RL_ENTRY *aacs_get_drl(int *num_entries, int *mkb_version);
AACS_PUBLIC void           aacs_free_rl(AACS_RL_ENTRY **rl);

#ifdef __cplusplus
}
#endif

#endif /* AACS_H_ */
