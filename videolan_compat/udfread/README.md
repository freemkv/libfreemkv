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
| `UDFREAD_LOG_FILE` | The messages, errors without the other two, go to this file and not to stderr. |

Without them nothing is printed until the program calls `udfread_set_log` or
`udfread_set_log_level`.

## What differs from libudfread

- All folders are read when the image is opened, and not one by one. A damaged folder shows up as
  one that cannot be opened.
- Folders nested deeper than 8, and entries after the first 100,000, are not listed.
- Control characters are left out of names, and blanks at their ends.
- `UDFREAD_PARTITION_FIRST` takes the partition that the volume names as its own, which is the first
  on every disc we know of.
- Less is required of an image: a wrong checksum in a descriptor is no reason to refuse it.
- The volume set identifier is that of the main descriptors. libudfread can give the one of their
  second copy, which is another only in images that some programs make.
- A file or folder that is still open when the image is closed fails from then on, and is not an
  invalid pointer.
- Errors are not printed unless a variable above or the program asks for it. libudfread prints them
  to stderr by default.
- The texts of the messages are our own.
