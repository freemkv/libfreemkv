/* Opens a disc and decrypts a stream of it through the functions of aacs.h:
 * aacs DISC KEYFILE STREAM OUT [MENU] */
#include <string.h>

#include <libaacs/aacs.h>
#include <libaacs/filesystem.h>
#include <libaacs/aacs-version.h>

#include "check.h"

static void number(const char *name, const uint8_t *bytes, size_t size)
{
    printf("%s:", name);
    for (size_t i = 0; bytes && i < size; i++)
        printf(" %02x", bytes[i]);
    printf("%s\n", bytes ? "" : " none");
}

static AACS_FILE_H *open_cb(void *handle, const char *name)
{
    char path[4096];
    /* The function that opens files when none is registered. */
    AACS_FILE_OPEN open = aacs_register_file(NULL);
    aacs_register_file(open);
    snprintf(path, sizeof(path), "%s/%s", (const char *)handle, name);
    return open(path, "rb");
}

/* Decrypts the stream and notes what each call says. */
static void stream(AACS *aacs, const char *path, size_t size, FILE *out)
{
    static uint8_t buf[6144];
    FILE *in = fopen(path, "rb");
    int good = 0, bad = 0;

    CHECK(in);
    while (fread(buf, 1, size, in) == size) {
        if (size == 6144)
            CHECK(aacs_decrypt_bus(aacs, buf) == 1);
        if (aacs_decrypt_unit(aacs, buf) == 1)
            good++;
        else
            bad++;
        put(out, buf, size);
    }
    fclose(in);
    printf("%d good, %d bad\n", good, bad);
}

static void menu(AACS *aacs, const char *path, FILE *out)
{
    static uint8_t buf[1 << 16];
    FILE *in = fopen(path, "rb");
    CHECK(in);
    size_t size = fread(buf, 1, sizeof(buf), in);
    fclose(in);
    printf("menu: %d\n", aacs_decrypt_file(aacs, buf, size));
    put(out, buf, size);
}

int main(int argc, char **argv)
{
    int version[3], error = 99, count = 0, mkb = 0;
    CHECK(argc == 5 || argc == 6);
    size_t size = argc == 6 ? 2048 : 6144;
    FILE *out = create(argv[4]);

    aacs_get_version(&version[0], &version[1], &version[2]);
    printf("%d.%d.%d, header %d %s\n", version[0], version[1], version[2], AACS_VERSION,
           AACS_VERSION_STRING);
    printf("%d %d %d %d %d %d\n", AACS_ERROR_UNSUPPORTED_DISC, AACS_ERROR_NO_PK,
           AACS_TITLE_FIRST_PLAY, AACS_TITLE_TOP_MENU, AACS_BUS_ENCRYPTION_ENABLED,
           AACS_BUS_ENCRYPTION_CAPABLE);
    printf("%zu %zu %zu %zu\n", sizeof(AACS_FILE_H), offsetof(AACS_FILE_H, read),
           sizeof(AACS_RL_ENTRY), offsetof(AACS_RL_ENTRY, id));
    for (int i = 1; i > -13; i--)
        printf("%s\n", aacs_error_str(i));

    AACS *aacs = aacs_open2(argv[1], argv[2], &error);
    printf("opened: %d\n", error);
    CHECK(aacs && error == AACS_SUCCESS);
    number("disc", aacs_get_disc_id(aacs), 20);
    number("media key", aacs_get_mk(aacs), 16);
    number("volume ID", aacs_get_vid(aacs), 16);
    number("serial", aacs_get_pmsn(aacs), 16);
    number("certificate", aacs_get_content_cert_id(aacs), 6);
    number("BD-J root", aacs_get_bdj_root_cert_hash(aacs), 20);
    number("BD-J root 2", aacs2_get_bdj_root_cert_hash(aacs), 32);
    printf("MKB: %d\n", aacs_get_mkb_version(aacs));
    printf("bus encryption: %u\n", aacs_get_bus_encryption(aacs));
    CHECK(aacs_get_device_binding_id(aacs) && aacs_get_device_nonce(aacs));
    /* The README has the difference in this one. */
    free(aacs_get_basic_cci(aacs, 1));
    if (argc == 6)
        aacs_select_title(aacs, 0);
    stream(aacs, argv[3], size, out);
    if (argc == 6)
        menu(aacs, argv[5], out);
    aacs_close(aacs);

    /* The files by way of the program, and nothing kept. */
    aacs = aacs_init();
    CHECK(aacs);
    aacs_set_key_caching(aacs, 0);
    aacs_set_fopen(aacs, argv[1], open_cb);
    CHECK(aacs_open_device(aacs, NULL, argv[2]) == AACS_SUCCESS);
    aacs_select_title(aacs, argc == 6 ? 0 : 1);
    stream(aacs, argv[3], size, out);
    aacs_close(aacs);

    AACS_RL_ENTRY *list = aacs_get_hrl(&count, &mkb);
    printf("revoked: %d in MKB %d\n", count, mkb);
    aacs_free_rl(&list);
    list = aacs_get_drl(&count, &mkb);
    printf("revoked: %d in MKB %d\n", count, mkb);
    aacs_free_rl(&list);
    CHECK(!aacs_open("/nowhere/at/all", argv[2]));
    CHECK(fclose(out) == 0);
    return 0;
}
