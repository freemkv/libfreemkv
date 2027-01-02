/* Lists an image and reads every file through the functions of udfread.h:
 * udfread IMAGE OUT */
#include <string.h>
#include <sys/types.h>

#include <udfread/udfread.h>
#include <udfread/blockinput.h>
#include <udfread/udfread-version.h>

#include "check.h"

static FILE *out;

static void file(UDFFILE *file, const char *name)
{
    static unsigned char buf[70000];
    ssize_t got;

    CHECK(file);
    int64_t size = udfread_file_size(file);
    printf("%s: %lld bytes at %u\n", name, (long long)size, udfread_file_lba(file, 0));
    while ((got = udfread_file_read(file, buf, 12345)) > 0)
        put(out, buf, (size_t)got);
    CHECK(got == 0 && udfread_file_tell(file) == size);
    if (size > 3000) {
        CHECK(udfread_file_seek(file, -3000, UDF_SEEK_END) == size - 3000);
        CHECK(udfread_file_seek(file, 50, UDF_SEEK_CUR) == size - 2950);
        CHECK(udfread_file_read(file, buf, 100) == 100);
        put(out, buf, 100);
    }
    CHECK(udfread_file_seek(file, 0, UDF_SEEK_SET) == 0);
    uint32_t blocks = udfread_read_blocks(file, buf, 1, 20, 0);
    printf("  %u blocks\n", blocks);
    put(out, buf, blocks * (size_t)UDF_BLOCK_SIZE);
    udfread_file_close(file);
}

static void folder(UDFDIR *dir, const char *path)
{
    struct udfread_dirent entry;
    char name[1024];

    CHECK(dir);
    udfread_rewinddir(dir);
    while (udfread_readdir(dir, &entry)) {
        printf("%s/%s %u\n", path, entry.d_name, entry.d_type);
        if (!strcmp(entry.d_name, ".") || !strcmp(entry.d_name, ".."))
            continue;
        snprintf(name, sizeof(name), "%s/%s", path, entry.d_name);
        if (entry.d_type == UDF_DT_DIR)
            folder(udfread_opendir_at(dir, entry.d_name), name);
        else
            file(udfread_file_openat(dir, entry.d_name), name);
    }
    udfread_closedir(dir);
}

/* The image by way of the program. */
struct input {
    struct udfread_block_input input;
    FILE *image;
};

static int input_close(struct udfread_block_input *input)
{
    return fclose(((struct input *)input)->image);
}

static uint32_t input_size(struct udfread_block_input *input)
{
    FILE *image = ((struct input *)input)->image;
    fseek(image, 0, SEEK_END);
    return (uint32_t)(ftell(image) / UDF_BLOCK_SIZE);
}

static int input_read(struct udfread_block_input *input, uint32_t lba, void *buf,
                      uint32_t count, int flags)
{
    FILE *image = ((struct input *)input)->image;
    (void)flags;
    if (fseek(image, (long)lba * UDF_BLOCK_SIZE, SEEK_SET))
        return -1;
    return (int)fread(buf, UDF_BLOCK_SIZE, count, image);
}

static void image(udfread *udf)
{
    unsigned char set[128] = { 0 };
    const char *name = udfread_get_volume_id(udf);

    CHECK(name);
    printf("volume: %s\n", name);
    size_t size = udfread_get_volume_set_id(udf, set, sizeof(set));
    printf("volume set: %zu\n", size);
    put(out, set, sizeof(set));
    folder(udfread_opendir(udf, "/"), "");
    UDFFILE *one = udfread_file_open(udf, "/EXTRAS/one/two/three.bin");
    CHECK(one);
    file(one, "by its path");
    CHECK(!udfread_file_open(udf, "/EXTRAS/none"));
    CHECK(!udfread_opendir(udf, "/EXTRAS/none"));
    udfread_close(udf);
}

int main(int argc, char **argv)
{
    int version[3];
    CHECK(argc == 3);
    out = create(argv[2]);
    udfread_get_version(&version[0], &version[1], &version[2]);
    printf("%d.%d.%d, header %d %s\n", version[0], version[1], version[2], UDFREAD_VERSION,
           UDFREAD_VERSION_STRING);
    printf("%d %d %d %d\n", UDF_BLOCK_SIZE, UDF_DT_DIR, UDF_DT_REG, UDFREAD_LOG_TRACE);
    printf("%zu\n", sizeof(struct udfread_dirent));

    udfread *udf = udfread_init();
    CHECK(udf);
    CHECK(udfread_set_log_level(udf, UDFREAD_LOG_NONE) == 0);
    CHECK(udfread_select_partition(udf, UDFREAD_PARTITION_FIRST) == 0);
    CHECK(udfread_open(udf, argv[1]) == 0);
    image(udf);

    struct input input = { { input_close, input_read, input_size }, fopen(argv[1], "rb") };
    CHECK(input.image);
    udf = udfread_init();
    CHECK(udf);
    CHECK(udfread_set_log(udf, NULL, NULL) == 0);
    CHECK(udfread_set_log_level(udf, UDFREAD_LOG_NONE) == 0);
    CHECK(udfread_open_input(udf, &input.input) == 0);
    image(udf);
    CHECK(fclose(out) == 0);
    return 0;
}
