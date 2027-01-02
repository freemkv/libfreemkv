/* Reads all of an image through the functions of dvdcss.h: dvdcss IMAGE OUT */
#include <string.h>
#include <sys/uio.h>

#include <dvdcss/dvdcss.h>

#include "check.h"

static int seek_cb(void *stream, uint64_t pos)
{
    return fseek(stream, (long)pos, SEEK_SET);
}

static int read_cb(void *stream, void *buf, int size)
{
    return (int)fread(buf, 1, (size_t)size, stream);
}

static int readv_cb(void *stream, const void *iovec, int count)
{
    const struct iovec *v = iovec;
    int total = 0;
    for (int i = 0; i < count; i++)
        total += read_cb(stream, v[i].iov_base, (int)v[i].iov_len);
    return total;
}

/* The three titles of the image, and what is between them. */
static void copy(dvdcss_t disc, FILE *out)
{
    static unsigned char buf[32 * DVDCSS_BLOCK_SIZE];
    int at = 0, got;

    while (1) {
        int count = 25;
        int title = at > 0 && at % 1000 == 0;
        CHECK(dvdcss_seek(disc, at, title ? DVDCSS_SEEK_KEY : DVDCSS_NOFLAGS) == at);
        if (at % 50 == 0) {
            struct iovec two[2] = {
                { buf, 10 * DVDCSS_BLOCK_SIZE },
                { buf + 10 * DVDCSS_BLOCK_SIZE, 15 * DVDCSS_BLOCK_SIZE },
            };
            got = dvdcss_readv(disc, two, 2, DVDCSS_READ_DECRYPT);
        } else {
            got = dvdcss_read(disc, buf, count, DVDCSS_READ_DECRYPT);
        }
        CHECK(got >= 0);
        put(out, buf, (size_t)got * DVDCSS_BLOCK_SIZE);
        at += got;
        if (got < count)
            break;
    }
    printf("%d blocks\n", at);
}

int main(int argc, char **argv)
{
    dvdcss_stream_cb cb = { seek_cb, read_cb, readv_cb };
    CHECK(argc == 3);
    printf("%d %d %d %d %d\n", DVDCSS_BLOCK_SIZE, DVDCSS_NOFLAGS, DVDCSS_READ_DECRYPT,
           DVDCSS_SEEK_MPEG, DVDCSS_SEEK_KEY);

    FILE *out = create(argv[2]);
    dvdcss_t disc = dvdcss_open(argv[1]);
    CHECK(disc);
    CHECK(dvdcss_error(disc));
    printf("scrambled: %d\n", dvdcss_is_scrambled(disc));
    printf("type: %d\n", dvdcss_get_encryption_type(disc));
    copy(disc, out);
    CHECK(dvdcss_close(disc) == 0);

    FILE *image = fopen(argv[1], "rb");
    CHECK(image);
    disc = dvdcss_open_stream(image, &cb);
    CHECK(disc);
    copy(disc, out);
    CHECK(dvdcss_close(disc) == 0);
    fclose(image);
    CHECK(fclose(out) == 0);

    CHECK(!dvdcss_open("/nowhere/at/all"));
    return 0;
}
