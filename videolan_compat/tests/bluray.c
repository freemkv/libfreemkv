/* Reads two streams of an image through libbluray, which uses libudfread and loads libaacs:
 * bluray IMAGE KEYFILE OUT */
#include <stdint.h>

#include <libbluray/bluray.h>
#include <libbluray/filesystem.h>

#include "check.h"

int main(int argc, char **argv)
{
    static uint8_t buf[6144];
    const char *streams[] = { "BDMV/STREAM/00001.m2ts", "BDMV/STREAM/00002.m2ts" };
    void *data = NULL;
    int64_t size = 0, got;

    CHECK(argc == 4);
    FILE *out = create(argv[3]);
    BLURAY *bd = bd_init();
    CHECK(bd);
    /* It has no playlist, so the answer is no; the files open all the same. */
    printf("a whole disc: %d\n", bd_open_disc(bd, argv[1], argv[2]));
    const BLURAY_DISC_INFO *info = bd_get_disc_info(bd);
    CHECK(info);
    printf("AACS: %d %d %d, error %d, MKB %d\n", info->aacs_detected, info->libaacs_detected,
           info->aacs_handled, info->aacs_error_code, info->aacs_mkbv);
    CHECK(info->aacs_handled);
    for (int i = 0; i < 2; i++) {
        BD_FILE_H *file = bd_open_file_dec(bd, streams[i]);
        CHECK(file);
        while ((got = file->read(file, buf, sizeof(buf))) > 0)
            put(out, buf, (size_t)got);
        CHECK(got == 0);
        file->close(file);
    }
    CHECK(bd_read_file(bd, "AACS/Unit_Key_RO.inf", &data, &size));
    printf("file: %lld bytes\n", (long long)size);
    put(out, data, (size_t)size);
    free(data);
    bd_close(bd);
    CHECK(fclose(out) == 0);
    return 0;
}
