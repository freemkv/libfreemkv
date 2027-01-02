/* Reads the titles of an image through libdvdread, which loads libdvdcss:
 * dvd IMAGE OUT */
#include <stdint.h>
#include <sys/types.h>

#include <dvdread/dvd_reader.h>

#include "check.h"

int main(int argc, char **argv)
{
    static unsigned char buf[16 * DVD_VIDEO_LB_LEN];
    CHECK(argc == 3);
    FILE *out = create(argv[2]);
    dvd_reader_t *dvd = DVDOpen(argv[1]);
    CHECK(dvd);
    for (int title = 1; title <= 3; title++) {
        dvd_file_t *file = DVDOpenFile(dvd, title, DVD_READ_TITLE_VOBS);
        CHECK(file);
        ssize_t size = DVDFileSize(file), got;
        printf("title %d: %zd blocks\n", title, size);
        for (ssize_t at = 0; at < size; at += got) {
            size_t count = size - at < 16 ? (size_t)(size - at) : 16;
            got = DVDReadBlocks(file, (int)at, count, buf);
            CHECK(got > 0);
            put(out, buf, (size_t)got * DVD_VIDEO_LB_LEN);
        }
        DVDCloseFile(file);
    }
    DVDClose(dvd);
    CHECK(fclose(out) == 0);
    return 0;
}
