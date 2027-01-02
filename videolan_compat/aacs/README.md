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
HD DVDs.

## Drives

The volume ID of a disc is in no file: the drive gives it to a program that logs in with a host
certificate. The library does so when the path is a drive (`/dev/sr0`, `D:`) or the folder where its
disc is mounted, and the cache has no key of the disc. What the key file says of the disc is for when
that fails. A drive that encrypts what it sends, for a disc that asks for it, also gives the key to
undo that.

- **Linux, FreeBSD:** the user needs the right to send commands to the drive, on Linux as a rule as a
  member of the group `cdrom`.
- **macOS:** the system hands a drive over only when its disc is unmounted. The library unmounts the
  disc for the login and mounts it again before the function returns, also when the login failed. That
  takes some seconds. It never unmounts by force: while a program has a file of the disc open, there is
  no login, and what the key file says of the disc is used.
- **Windows:** the drive letter.

This is tested with an imitated drive. Nobody has confirmed it with a real one yet, HD DVD least of
all.

## Keys

No keys come with the library, and it asks no server for any. It reads the key file that the program
names, or else `aacs/KEYDB.cfg` in the folder of the user and in that of the machine:

| | Of the user | Of the machine |
|---|---|---|
| Linux, FreeBSD | `$XDG_CONFIG_HOME` or `~/.config` | the first with the file in `$XDG_CONFIG_DIRS` or `/etc/xdg` |
| macOS | `~/Library/Preferences` | `/Library/Preferences` |
| Windows | `%APPDATA%` | `%ProgramData%` |

`aacs/ProcessingDeviceKeysSimple.txt` and `aacs/HostKeyCertificate.txt` are read from the same places.
Of a `KEYDB.cfg` it takes the keys of a disc (`M`, `I`, `V`, `U`, `T`), device and processing keys
(`DK`, `PK`) and the host certificates for a drive (`HC`).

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

- On macOS a disc in use is not unmounted for a login, see above. libaacs unmounts it by force, which
  takes it from the program that reads it.
- At most three host certificates are sent to a drive for one disc, as more can hang it: those first that
  know the encryption of the bus, and one that the disc names as revoked only when there is no other. A
  login that failed is not tried again until the disc is opened anew. libaacs sends all of them each time.
- The key that undoes the encryption of the bus is not kept for the next time. libaacs falls back to a
  kept one when the login fails.
- No key is built in.
- An image of a disc opens by its path. libaacs takes only a folder or what the program opens.
- The signatures of content certificates and of revocation lists are not checked. Those of host and drive
  certificates are.
- A disc opens without a key only when its usage files say that it is not encrypted. libaacs also
  opens it when they cannot be read, and then fails to decrypt.
- `aacs_get_basic_cci` returns the flags of the title's own CPS unit, from `CPSUnit00001.cci` for the
  first one, and its `digital_only` is 1 when bit 0x08 is set there and 0 when it is not.
- `aacs_select_title` takes 0xffff for First Playback and 0 for the Top Menu, as libbluray sends them. The
  names in the header, `AACS_TITLE_FIRST_PLAY` and `AACS_TITLE_TOP_MENU`, have these two the other way
  round.
- A unit key of the key file is for the unit with its number, wherever it stands in the line.
- When the disc asks for an encrypted bus and the drive does not say whether it can do that, the layer
  logs in to find out.
- A media key block may end with its last record. libaacs needs the zeros that follow it on a disc.
- `aacs_decrypt_unit` may be called from several threads at once.
- Nothing is printed unless a variable above asks for it. libaacs prints errors by default. Messages
  never have a key or a number of the disc in them.
