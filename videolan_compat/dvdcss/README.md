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

## Environment variables

| Variable | Effect |
|---|---|
| `DVDCSS_VERBOSE` | 1 prints errors to stderr, 2 prints more. Without it nothing is printed. |
| `DVDCSS_METHOD` | `title`: a key is looked up for `DVDCSS_SEEK_KEY` only. `key` and `disc` are accepted and change nothing. Another value makes the open fail. |
| `DVDCSS_RAW_DEVICE` | Is opened in place of the path the program gives. |
| `DVDCSS_CACHE` | No effect: nothing is kept on disk. |

## What differs from libdvdcss

- Drives cannot be opened yet: `dvdcss_open` returns NULL for a device and for the empty path.
- There is no disc key, so a title whose data gives no key away stays closed: the seek returns -1.
  libdvdcss can take such a key from the drive.
- After a failed seek the key from before stays in use.
- `dvdcss_readv` leaves a scrambled block as it is when there is no key. libdvdcss changes it with a
  key of zeros.
- `dvdcss_readv` returns -1 for a buffer that is not a number of whole blocks.
- `dvdcss_get_encryption_type` is always 0. The `dvdcpxm_*` functions for DVD-Audio and recorders are
  not in this library. A libdvdread that loads the library while it runs, as most builds do, takes
  that as "not supported". One that was linked with a libdvdcss that has them does not start.
- The texts of `dvdcss_error` are our own.
