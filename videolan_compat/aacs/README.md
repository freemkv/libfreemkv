# aacs

The functions of libaacs 0.13 for C programs, on top of our crate `aacs`. A program made for
libaacs, such as one that uses libbluray, runs with this library in its place.

It is an independent implementation and not made by VideoLAN. How to put it in place of theirs is in
[the README one level up](../README.md). The functions are described in
[aacs.h](include/libaacs/aacs.h), files that the program opens itself in
[filesystem.h](include/libaacs/filesystem.h).

| | File | Name it asks for |
|---|---|---|
| Linux, FreeBSD | `libaacs.so` | `libaacs.so.0` |
| macOS | `libaacs.dylib` | `@rpath/libaacs.0.dylib` |
| Windows | `aacs.dll` | `libaacs.dll`, by libbluray |

It reads the folder of a disc, an image, and whatever the program opens for it, of Blu-rays and
HD DVDs. It does not log in to drives yet: a disc in a drive opens by the folder it is mounted at,
when the key file has its volume ID or a key that needs none.

## Keys

No keys come with the library, and it asks no server for any. It reads the key file that the program
names, or else `aacs/KEYDB.cfg` in the folder of the user and in that of the machine:

| | Of the user | Of the machine |
|---|---|---|
| Linux, FreeBSD | `$XDG_CONFIG_HOME` or `~/.config` | the first with the file in `$XDG_CONFIG_DIRS` or `/etc/xdg` |
| macOS | `~/Library/Preferences` | `/Library/Preferences` |
| Windows | `%APPDATA%` | `%ProgramData%` |

`aacs/ProcessingDeviceKeysSimple.txt` is read from the same places. Of a `KEYDB.cfg` it takes the
keys of a disc (`M`, `I`, `V`, `U`, `T`) and device and processing keys (`DK`, `PK`). Host
certificates (`HC`) are for drives.

Keys that were worked out are kept in `aacs` in the cache folder (`$XDG_CACHE_HOME` or `~/.cache`,
`~/Library/Caches`, `%APPDATA%`), in files of the same form as those of libaacs, and so are the
newest revocation lists.

## Environment variables

| Variable | Effect |
|---|---|
| `AACS_HOME` | The folder of the user's key files, in place of the one above. |
| `AACS_NO_CACHE` | Nothing that was worked out is kept, and nothing kept is used. |
| `AACS_DEBUG_MASK`, `BD_DEBUG_MASK` | Prints messages: 0x800 for errors, 8 for the rest. |
| `AACS_DEBUG_FILE` | The messages go to this file and not to stderr. |

## What differs from libaacs

- It does not talk to drives yet. The volume ID comes from the key file or the cache,
  `aacs_get_pmsn` returns NULL, and a drive that encrypts the bus cannot be read.
- No key is built in.
- An image of a disc opens by its path. libaacs takes only a folder or what the program opens.
- The signatures of certificates and of revocation lists are not checked.
- A disc opens without a key only when its usage files say that it is not encrypted. libaacs also
  opens it when they cannot be read, and then fails to decrypt.
- `aacs_get_basic_cci` reads the usage file of the title's own CPS unit, and `digital_only` from the
  bit that the specification gives.
- A media key block may end with its last record. libaacs needs the zeros that follow it on a disc.
- `aacs_decrypt_unit` may be called from several threads at once.
- Nothing is printed unless a variable above asks for it. libaacs prints errors by default. Messages
  never have a key or a number of the disc in them.
