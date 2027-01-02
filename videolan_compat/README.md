# C libraries in place of VideoLAN's

Each folder is a C library with the functions of one of VideoLAN's disc libraries, on top of our
crates. A program that was made for theirs runs with ours, without a change to it.

These are independent implementations under the MIT licence. They are not made by VideoLAN, and
nothing of VideoLAN's code is in them.

| Their library | Ours | Stands on | What works | What does not |
|---|---|---|---|---|
| libdvdcss 1.6 | [`dvdcss`](dvdcss) | [`css`](../crates/css), [`udf`](../crates/udf) | Images, discs in a drive, and discs that the program reads itself | DVD-Audio, recorders |
| libudfread 1.3 | [`udfread`](udfread) | [`udf`](../crates/udf) | Images, devices, and discs that the program reads itself | |
| libaacs 0.13 | [`aacs`](aacs) | [`aacs`](../crates/aacs), [`udf`](../crates/udf) | Folders, images, discs in a drive, and files that the program opens, with a key file of yours | Logging in to a drive on macOS |

The README in each folder lists what differs from theirs. The crates in `crates/` do not depend on
anything here.

## Download

From 1.9.0 on, each [release](https://github.com/freemkv/libfreemkv/releases) has the three libraries
as `freemkv-disc-libraries-` with the system in its name: Linux (x86_64 and aarch64, with glibc 2.35 or
newer, as in Ubuntu 22.04), macOS (Apple silicon and Intel in one file) and Windows (x86_64). In it are
the shared libraries, each under the name that programs look for, their C headers and READMEs. The
static libraries are not in it, nor import libraries for Windows: build those from source.

The files have no signature of a registered developer. macOS blocks what a browser downloaded until you allow it:

```sh
xattr -dr com.apple.quarantine freemkv-disc-libraries-macos
```

## Build

```sh
cargo build --release -p freemkv-compat-dvdcss -p freemkv-compat-udfread -p freemkv-compat-aacs
```

Each gives a shared library and a static one in `target/release`. The C headers are in `include` of
each folder. A program that links the static `dvdcss` or `aacs` also needs, on macOS, the frameworks
IOKit, CoreFoundation and DiskArbitration, and on FreeBSD `libcam`.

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
- **Works, drive imitated**: does so for a disc in a drive too. The login to the drive is tested with
  an imitated drive; no real one has confirmed it yet.

Each has a test of our own in `src` of its folder. **Compared** means that [`tests`](tests) also gives
the same program VideoLAN's library and ours, and every byte and every answer is the same. That is
done with images and folders, never with a drive. Where it says nothing about a case, the last column
names it.

### With a real drive

Nobody has tried these yet, and an imitated drive cannot answer them:

- whether the drives that people have accept the logins: DVD, Blu-ray, UHD and HD DVD;
- whether the bus encryption of a UHD drive comes off right;
- what a user without more rights may do on each system;
- that the disc is released on macOS, and mounted again after `dvdcss_close`;
- that VideoLAN's libraries give the same bytes from the same drive.

### dvdcss

| Function | | Compared | |
|---|---|---|---|
| `dvdcss_open` | Works, drive imitated | Yes | |
| `dvdcss_open_stream` | Works | Yes | |
| `dvdcss_close` | Works | Yes | |
| `dvdcss_seek` | Works, drive imitated | Yes | The key is worked out from the title's data |
| `dvdcss_read` | Works, drive imitated | Yes | |
| `dvdcss_readv` | Works, drive imitated | Yes | |
| `dvdcss_error` | Works | No | The texts are our own |
| `dvdcss_is_scrambled` | Works, drive imitated | Yes | 1 for an image, which does not say |
| `dvdcss_get_encryption_type` | Works, drive imitated | Yes | 0 for an image |

### udfread

The images compared are of UDF 1.02, as on a DVD, and of UDF 2.50 with its Metadata
Partition, as on a Blu-ray. Our own test code writes the second one.

| Function | | Compared | |
|---|---|---|---|
| `udfread_init` | Works | Yes | |
| `udfread_select_partition` | Works | The first partition | One of several: tests of `udf` |
| `udfread_set_log` | Works | No | The texts are our own |
| `udfread_set_log_level` | Works | No | |
| `udfread_open` | Works | Yes | |
| `udfread_open_input` | Works | Yes | |
| `udfread_close` | Works | Yes | |
| `udfread_get_volume_id` | Works | Yes | |
| `udfread_get_volume_set_id` | Works | Yes | It is that of the main descriptors, see [udfread](udfread/README.md) |
| `udfread_opendir` | Works | Yes | |
| `udfread_opendir_at` | Works | Yes | |
| `udfread_readdir` | Works | Yes | |
| `udfread_rewinddir` | Works | Yes | |
| `udfread_closedir` | Works | Yes | |
| `udfread_file_open` | Works | Yes | |
| `udfread_file_openat` | Works | Yes | |
| `udfread_file_close` | Works | Yes | |
| `udfread_file_size` | Works | Yes | |
| `udfread_file_lba` | Works | Yes | |
| `udfread_read_blocks` | Works | Yes | |
| `udfread_file_read` | Works | Yes | |
| `udfread_file_tell` | Works | Yes | |
| `udfread_file_seek` | Works | Yes | |
| `udfread_get_version` | Works | Yes | |

### aacs

libaacs accepts only certificates with a valid signature, which a disc made for a test has not. What
comes from one is covered by our own tests only.

On macOS these functions log in to no drive, see [aacs](aacs/README.md).

| Function | | Compared | |
|---|---|---|---|
| `aacs_error_str` | Works | Yes | |
| `aacs_get_version` | Works | Yes | |
| `aacs_init` | Works | Yes | |
| `aacs_set_key_caching` | Works | No | |
| `aacs_open_device` | Works, drive imitated | AACS 1 | AACS 2 opens with a key of the disc itself: own tests |
| `aacs_open` | Works, drive imitated | The error | A disc that opens: own tests |
| `aacs_open2` | Works, drive imitated | AACS 1 | |
| `aacs_close` | Works | Yes | |
| `aacs_register_file` | Works | No | |
| `aacs_set_fopen` | Works | Yes | |
| `aacs_select_title` | Works | Yes | |
| `aacs_decrypt_unit` | Works, drive imitated | Yes | What a drive encrypted once more for the bus: own tests |
| `aacs_decrypt_bus` | Works, drive imitated | Yes | Without a drive it leaves the unit as it is |
| `aacs_decrypt_file` | Works | Yes | Menu files of an HD DVD |
| `aacs_get_mkb_version` | Works | Yes | |
| `aacs_get_disc_id` | Works | Yes | |
| `aacs_get_vid` | Works, drive imitated | Yes | The one from a drive: own tests |
| `aacs_get_pmsn` | Works, drive imitated | Yes | NULL without a drive |
| `aacs_get_mk` | Works | Yes | NULL when the key file leads to none |
| `aacs_get_content_cert_id` | Works | No certificate | The ID itself: own tests. For AACS 2 no layout is published |
| `aacs_get_bdj_root_cert_hash` | Works | No certificate | The hash itself: own tests |
| `aacs2_get_bdj_root_cert_hash` | Works | No certificate | The hash itself: own tests. No layout is published |
| `aacs_get_device_binding_id` | Works | No | It is random |
| `aacs_get_device_nonce` | Works | No | It is random |
| `aacs_get_hrl` | Works | No list | A list with entries: own tests |
| `aacs_get_drl` | Works | No list | A list with entries: own tests |
| `aacs_free_rl` | Works | Yes | |
| `aacs_get_bus_encryption` | Works, drive imitated | No certificate | What disc and drive say: own tests |
| `aacs_get_basic_cci` | Works | No | Own tests; what it returns is in [aacs](aacs/README.md) |

## The headers

The headers in each `include` folder are written anew and offer a program the same as VideoLAN's. The
comparison checks that against theirs: every function with its type, every struct with its size and
offsets, every constant with its value, and the version.

## VideoLAN's own tests and programs

The comparison also runs these: with VideoLAN's library, with ours in its place, and, but for those of
libbluray and VLC, built with our header. All must print and write the same, and nothing of them is in
this repository.

| From | Runs | On |
|---|---|---|
| libdvdcss | `csstest` | Two scrambled titles and a clear one |
| libudfread | `test_udfread_api`, `test_udf_conformance`, `abi_check.sh` | Images that the tests make |
| libudfread | `udfls`, `udfcat` | DVD and Blu-ray images, UDF 1.02 and 2.50 |
| libaacs | `aacs_info` | A Blu-ray folder and image, an HD DVD folder |
| libbluray | `bd_info`, `bd_list_titles`, `bd_splice` | An encrypted Blu-ray with a film |
| VLC 3 | VLC itself, without a screen | The film on a DVD and a Blu-ray, both encrypted |

What `bd_splice` and VLC give must also be the film before it was encrypted. VLC is the one that Ubuntu
has, with its own libdvdread and libbluray; it does not decode, so what is compared is the picture and
the sound as they are on the disc.

These are left out:

- libudfread's `test_ecma167`, `test_udf_volume`, `test_udf_fs` and `test_udfread` are built out of the
  source files of libudfread and test its inside. They would never call our library.
- libaacs's `parser_test`, `mkb_dump`, `uk_dump` and `cci_dump` likewise.
- libdvdcss's `dvd_region` reads and sets the region of a drive.

## Run the comparison

On Linux, with what `tests/theirs.sh` needs to build VideoLAN's libraries (meson, autotools, flex,
bison, libgcrypt) and with genisoimage, ffmpeg, dvdauthor and VLC:

```sh
cargo build --release -p freemkv-compat-dvdcss -p freemkv-compat-udfread -p freemkv-compat-aacs \
    -p freemkv-compat-tests
videolan_compat/tests/theirs.sh /tmp/theirs /tmp/theirs-build
videolan_compat/tests/run.sh target/release /tmp/theirs /tmp/compare
```

VideoLAN's libraries are used in this comparison only and are not part of anything we publish.
