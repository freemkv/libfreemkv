# C libraries in place of VideoLAN's

Each folder is a C library with the functions of one of VideoLAN's disc libraries, on top of our
crates. A program that was made for theirs runs with ours, without a change to it.

These are independent implementations under the MIT licence. They are not made by VideoLAN, and
nothing of VideoLAN's code is in them.

| Their library | Ours | Stands on | What works | What does not |
|---|---|---|---|---|
| libdvdcss 1.6 | [`dvdcss`](dvdcss) | [`css`](../crates/css), [`udf`](../crates/udf) | Images, and discs that the program reads itself | Drives, DVD-Audio, recorders |
| libudfread 1.3 | [`udfread`](udfread) | [`udf`](../crates/udf) | Images, devices, and discs that the program reads itself | |
| libaacs 0.13 | [`aacs`](aacs) | [`aacs`](../crates/aacs), [`udf`](../crates/udf) | Folders, images, and files that the program opens, with a key file of yours | Logging in to a drive |

The README in each folder lists what differs from theirs. The crates in `crates/` do not depend on
anything here.

## Build

```sh
cargo build --release -p freemkv-compat-dvdcss -p freemkv-compat-udfread -p freemkv-compat-aacs
```

Each gives a shared library and a static one in `target/release`. The C headers are in `include` of
each folder.

## Use one in place of theirs

Programs look for a library by a file name with a version in it. Copy the file under that name to a
folder of its own, so that theirs stays where it is.

| | Linux, FreeBSD | macOS | Windows |
|---|---|---|---|
| Built as | `libNAME.so` | `libNAME.dylib` | `NAME.dll` |
| dvdcss | `libdvdcss.so.2` | `libdvdcss.2.dylib` | `libdvdcss-2.dll` |
| udfread | `libudfread.so.3` | `libudfread.3.dylib` | as the program asks for it, such as `libudfread-3.dll` |
| aacs | `libaacs.so.0` | `libaacs.dylib` | `libaacs.dll` |

**Linux, FreeBSD.** Start the program with the folder first in its search path:

```sh
mkdir -p ~/disc-libraries
cp target/release/libdvdcss.so ~/disc-libraries/libdvdcss.so.2
LD_LIBRARY_PATH=~/disc-libraries mpv dvd:// --dvd-device=disc.iso
```

**macOS.** The same with `DYLD_LIBRARY_PATH`. macOS removes that variable for programs with a
hardened runtime, which most apps are: put the file where such a program looks, for libaacs also
`/usr/local/lib`.

**Windows.** Put the file beside the program's `.exe`, in place of the one that is there.

For libaacs alone there is another way on every system: libbluray loads the library that
`LIBAACS_PATH` names, without the ending and version (`/folder/libaacs` for `/folder/libaacs.so.0`).

## Every function

- **Works**: does what theirs does.
- **Without a drive**: does so for images, folders and what the program reads, not for a disc in a
  drive that has to be logged in to.
- **Needs a drive**: the answer is only in a drive, so it says that there is none.

Each has a test in `src/tests.rs` of its folder. [`tests`](tests) runs the same programs with
VideoLAN's libraries and with ours and compares every byte, also through libdvdread and libbluray.

### dvdcss

| Function | | |
|---|---|---|
| `dvdcss_open` | Without a drive | |
| `dvdcss_open_stream` | Works | |
| `dvdcss_close` | Works | |
| `dvdcss_seek` | Works | The key is worked out from the title's data |
| `dvdcss_read` | Works | |
| `dvdcss_readv` | Works | |
| `dvdcss_error` | Works | |
| `dvdcss_is_scrambled` | Without a drive | 1, as an image does not say |
| `dvdcss_get_encryption_type` | Needs a drive | 0 |

### udfread

| Function | |
|---|---|
| `udfread_init` | Works |
| `udfread_select_partition` | Works |
| `udfread_set_log` | Works |
| `udfread_set_log_level` | Works |
| `udfread_open` | Works |
| `udfread_open_input` | Works |
| `udfread_close` | Works |
| `udfread_get_volume_id` | Works |
| `udfread_get_volume_set_id` | Works |
| `udfread_opendir` | Works |
| `udfread_opendir_at` | Works |
| `udfread_readdir` | Works |
| `udfread_rewinddir` | Works |
| `udfread_closedir` | Works |
| `udfread_file_open` | Works |
| `udfread_file_openat` | Works |
| `udfread_file_close` | Works |
| `udfread_file_size` | Works |
| `udfread_file_lba` | Works |
| `udfread_read_blocks` | Works |
| `udfread_file_read` | Works |
| `udfread_file_tell` | Works |
| `udfread_file_seek` | Works |
| `udfread_get_version` | Works |

### aacs

| Function | | |
|---|---|---|
| `aacs_error_str` | Works | |
| `aacs_get_version` | Works | |
| `aacs_init` | Works | |
| `aacs_set_key_caching` | Works | |
| `aacs_open_device` | Without a drive | |
| `aacs_open` | Without a drive | |
| `aacs_open2` | Without a drive | |
| `aacs_close` | Works | |
| `aacs_register_file` | Works | |
| `aacs_set_fopen` | Works | |
| `aacs_select_title` | Works | |
| `aacs_decrypt_unit` | Without a drive | Not what a drive encrypted once more for the bus |
| `aacs_decrypt_bus` | Needs a drive | Leaves the unit as it is |
| `aacs_decrypt_file` | Works | Menu files of an HD DVD |
| `aacs_get_mkb_version` | Works | |
| `aacs_get_disc_id` | Works | |
| `aacs_get_vid` | Without a drive | From the key file or the cache |
| `aacs_get_pmsn` | Needs a drive | NULL |
| `aacs_get_mk` | Works | NULL when the key file leads to none |
| `aacs_get_content_cert_id` | Works | |
| `aacs_get_bdj_root_cert_hash` | Works | |
| `aacs2_get_bdj_root_cert_hash` | Works | |
| `aacs_get_device_binding_id` | Works | |
| `aacs_get_device_nonce` | Works | |
| `aacs_get_hrl` | Works | |
| `aacs_get_drl` | Works | |
| `aacs_free_rl` | Works | |
| `aacs_get_bus_encryption` | Without a drive | What the disc asks for, not what the drive can do |
| `aacs_get_basic_cci` | Works | |

## Run the comparison

On Linux, with what `tests/theirs.sh` needs to build VideoLAN's libraries (meson, autotools, flex,
bison, libgcrypt) and with genisoimage:

```sh
cargo build --release -p freemkv-compat-dvdcss -p freemkv-compat-udfread -p freemkv-compat-aacs \
    -p freemkv-compat-tests
videolan_compat/tests/theirs.sh /tmp/theirs /tmp/theirs-build
videolan_compat/tests/run.sh target/release /tmp/theirs /tmp/compare
```

VideoLAN's libraries are used in this comparison only and are not part of anything we publish.
