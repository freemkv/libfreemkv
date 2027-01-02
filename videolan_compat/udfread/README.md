# udfread

The functions of libudfread 1.3 for C programs, on top of our crate `udf`. A program made for
libudfread, such as one that uses libbluray, runs with this library in its place.

It is an independent implementation and not made by VideoLAN. How to put it in place of theirs is in
[the README one level up](../README.md). The functions are described in
[udfread.h](include/udfread/udfread.h), an image that the program reads itself in
[blockinput.h](include/udfread/blockinput.h).

| | File | Name it asks for |
|---|---|---|
| Linux, FreeBSD | `libudfread.so` | `libudfread.so.3` |
| macOS | `libudfread.dylib` | `@rpath/libudfread.3.dylib` |
| Windows | `udfread.dll` | the name that the program was made with |

It reads images, devices as the system gives them out, and whatever the program reads for it. No
drive has to be logged in to for that.

## Environment variables

| Variable | Effect |
|---|---|
| `UDFREAD_LOG` | Prints what is opened. |
| `UDFREAD_TRACE` | Prints every read as well. |
| `UDFREAD_LOG_FILE` | The messages go to this file and not to stderr. |

Without them only errors are printed, to stderr. A program changes that with `udfread_set_log` and
`udfread_set_log_level`.

## The Rust function behind each

A Rust program needs none of this: the crate [`udf`](../../crates/udf) has all of it.

| C | Rust |
|---|---|
| `udfread_open` | `FileSectorSource::open`, `open_partition` |
| `udfread_open_input` | `SectorRead` for the program's input, `open_partition` |
| `udfread_select_partition` | `Partition` |
| `udfread_get_volume_id` | `UdfFs::volume_id` |
| `udfread_get_volume_set_id` | `UdfFs::volume_set_id` |
| `udfread_opendir`, `udfread_opendir_at` | `UdfFs::read_folder` |
| `udfread_readdir`, `udfread_rewinddir` | the entries it gave: `DirEntry` |
| `udfread_file_open`, `udfread_file_openat` | `UdfFs::file_map`, `File::new` |
| `udfread_file_size`, `udfread_file_lba` | `FileMap::size`, `FileMap::lba` |
| `udfread_read_blocks` | `FileMap::read_sectors` |
| `udfread_file_read`, `udfread_file_seek`, `udfread_file_tell` | `File`, with `Read` and `Seek` |
| `udfread_init`, `udfread_close`, `udfread_closedir`, `udfread_file_close` | made and dropped |
| `udfread_set_log`, `udfread_set_log_level` | the crate logs through `tracing` |
| `udfread_get_version` | the version of the header |

## What differs from libudfread

- The volume ID and the volume set ID are those of the main volume descriptors. The reserve copy counts
  only when the main one is damaged.
- A folder whose list is longer than 32 MiB cannot be opened.
- A name in UTF-16 with only half of a character pair, which stands for no character, has U+FFFD
  there. U+07FF takes two bytes, as in Modified UTF-8.
- `UDFREAD_PARTITION_FIRST` takes the partition that the Logical Volume Descriptor names (ECMA-167
  3/10.7.2), which is the first on every disc we know of.
- Less is required of an image: a wrong checksum in a descriptor is no reason to refuse it.
- A file or folder that is still open when the image is closed fails from then on, and is not an
  invalid pointer.
- The texts of the messages are our own.
