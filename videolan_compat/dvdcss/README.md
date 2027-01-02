# dvdcss

The functions of libdvdcss 1.6 for C programs, on top of our crate `css`. A program made for
libdvdcss, such as one that uses libdvdread, runs with this library in its place.

It is an independent implementation and not made by VideoLAN. How to put it in place of theirs is in
[the README one level up](../README.md). The functions are described in
[dvdcss.h](include/dvdcss/dvdcss.h).

| | File | Name it asks for |
|---|---|---|
| Linux, FreeBSD | `libdvdcss.so` | `libdvdcss.so.2` |
| macOS | `libdvdcss.dylib` | `@rpath/libdvdcss.2.dylib` |
| Windows | `dvdcss.dll` | `libdvdcss-2.dll` |

The key of a title is worked out from the title's own data. No key is asked of anybody and none is
in this library.

## Drives

A path such as `/dev/sr0`, `/dev/cd0`, `/dev/disk4` or `D:` opens the disc in that drive, and an empty
path the first drive with a disc. A drive gives scrambled blocks only to a program that has logged in.
That is done for every disc, also for one that says it is not protected, and it needs no key.

- **Linux, FreeBSD:** the user needs the right to send commands to the drive, on Linux as a rule as a
  member of the group `cdrom`. Without it the device is read as a file, and its scrambled blocks
  cannot be read.
- **macOS:** the drive belongs to the library while it is open, so the disc is unmounted.
- **Windows:** the drive letter, with or without a backslash.

This is tested with an imitated drive. Nobody has confirmed it with a real one yet.

## Environment variables

| Variable | Effect |
|---|---|
| `DVDCSS_VERBOSE` | 1 prints errors to stderr, 2 prints more. Without it nothing is printed. |
| `DVDCSS_METHOD` | `title`: a key is looked up for `DVDCSS_SEEK_KEY` only. `key` and `disc` are accepted and change nothing. Another value makes the open fail. |
| `DVDCSS_RAW_DEVICE` | Is opened in place of the path the program gives. |
| `DVDCSS_CACHE` | No effect: nothing is kept on disk. A key is found in the first scrambled blocks of its title, and one kept from another pressing of the film would be wrong. |

## The Rust function behind each

A program in Rust needs no C: these are the functions of our crates [`css`](../../crates/css),
[`drive`](../../crates/drive) and [`udf`](../../crates/udf) that do the work.

| C | Rust |
|---|---|
| `dvdcss_open` | `udf::Image`, or `drive::Drive` with `css::login::unlock` |
| `dvdcss_open_stream` | `udf::SectorRead` for the program's functions |
| `dvdcss_seek` | `css::crack_key_scan` with `TitleData::From` |
| `dvdcss_read`, `dvdcss_readv` | `udf::read_up_to_bad`, `css::descramble_sector` |
| `dvdcss_is_scrambled`, `dvdcss_get_encryption_type` | `css::login::protection` |
| `dvdcss_close`, `dvdcss_error` | made and dropped, and the errors of the crates |

## What differs from libdvdcss

- An empty path opens the first drive with a disc. libdvdcss tries some fixed names.
- An empty drive is given some seconds to get ready before the open fails.
- After `dvdcss_close` the tray can be opened, also when another program had locked it.
- There is no disc key, so a title whose data gives no key away stays closed: the seek returns -1.
  libdvdcss can take such a key from the drive.
- When no key is found for a title, none is used: its blocks come as they are on the disc, and
  `dvdcss_error` says so, with `dvdcss_readv` too. libdvdcss goes on with the key of the title before.
- `DVDCSS_READ_DECRYPT` changes packs of a film that are marked scrambled, and nothing else. libdvdcss
  also clears three bits in every other block that is read with it.
- `dvdcss_read` reads on until the buffer is full, when a program that reads the disc itself gives
  fewer blocks than asked for. `dvdcss_readv` calls that program's `pf_read` for each buffer, and
  `pf_readv` only where there is no `pf_read`.
- `dvdcss_readv` returns -1 for a buffer that is not a number of whole blocks.
- `dvdcss_get_encryption_type` tells what the disc in a drive says of itself, but only CSS is undone. The
  `dvdcpxm_*` functions for DVD-Audio and recorders are not in this library. A libdvdread that loads the
  library while it runs, as most builds do, takes that as "not supported". One that was linked with a
  libdvdcss that has them does not start.
- The texts of `dvdcss_error` are our own.
