# Roadmap

What these libraries do not do yet, and where it would go. Nothing here has a date. It is
written down so that someone who wants to build a part knows where it fits and what exists already.

There is no placeholder code for any of this. A part enters the code when it works.

## The libraries

| Library | Its job |
|---|---|
| `drive` | Find an optical drive, open it and read from it |
| `css`, `aacs` | Open the encryption of DVD, and of Blu-ray, UHD and HD DVD |
| `udf` | The files on the disc |
| `titles` | What can be played on the disc, which title is the film, and the names of its tracks |
| `menus` | Follow the disc's own navigation commands |
| `packetizer` | Cut video, audio and subtitles into frames and describe them. It decodes nothing |
| `mpeg`, `mkv`, `mp4` | Read and write the file formats |

`css`, `aacs`, `udf` and `titles` exist. The others are being taken out of `libfreemkv`.

## At a glance

| Part | Library | State |
|---|---|---|
| [Playing menus](#playing-menus): DVD, then Blu-ray | a new one, above `menus` and `titles` | Next, after 1.9.0 |
| [Java menus](#java-menus) | a new one, above that | After those, large |
| [C libraries](#c-libraries) | `videolan_compat/` | Three exist, more follow |
| [BD+](#bd) | a new one, `bdplus` | In progress |
| [DVD recorder discs](#dvd-recorder-discs-dvd-vr) | `titles` | Open, good to start with |
| [DVD-Audio](#dvd-audio) | `titles`, `packetizer`, and a new one for its encryption | Open |
| [Jump to a time](#jump-to-a-time) | `titles` | Open, only a player needs it |

## Playing menus

To show a disc's menu and let someone choose. First the menus of DVDs, then those of Blu-ray's HDMV mode,
then [Java menus](#java-menus).

- **Exists:** the command sets of DVD and of Blu-ray's HDMV mode, run from First Play until a title
  starts. That is how freemkv finds the film that the disc itself would play.
- **Missing on DVD:** a machine that keeps running: all domains (menu and title), resume, the button
  data in the navigation packs, highlights, still pictures, and the player's settings.
- **Missing on Blu-ray:** the interactive graphics stream with its buttons and pages, the player status
  registers in full, and menu sounds (`sound.bdmv`).
- **Where:** a library of its own. It takes the commands from `menus`, the titles from `titles` and the
  pictures from `packetizer`, says what to show, and takes what the user pressed. `titles` uses `menus`
  to find the film, so this cannot go into `menus` itself. Drawing is up to the player.

## Java menus

Most newer Blu-rays have menus written in Java (BD-J). They need a Java machine, the BD-J class
library and graphics.

- **Exists:** `bdjo` reads the files that start these programs, and the track names are found by
  reading their class files, without running them.
- **Where:** a library of its own on top of the one that plays menus. Nothing else should depend on it.

## C libraries

For programs in C that use one of VideoLAN's disc libraries. Each is an independent implementation with
the functions of theirs, in [`videolan_compat`](videolan_compat), and stands on the libraries here.

| In place of | State |
|---|---|
| libdvdcss, libudfread, libaacs | Exist, for images, folders and drives. No login was tried on a real drive yet, and libaacs on macOS has none |
| libbluray, libdvdread | Further on, titles only: no menus |
| libdvdnav | Far off: it needs DVD menus |
| libbdplus | Far off: it needs BD+ decryption |

- **Where:** a folder each in `videolan_compat`. It translates calls and nothing else: what it lacks goes
  into the library below it.

## BD+

Some Blu-rays carry a second protection: parts of the picture are damaged on purpose, and a program
on the disc (`BDSVM/`) says how to repair them.

- **Where:** a library of its own. It takes the repair table and decrypted data, and repairs the data
  in place. Like `aacs`, it would read no discs and include no keys.
- **In the chain:** after `aacs` has decrypted a unit, before `mpeg` splits it.
- **Exists:** nothing in the libraries.

## DVD recorder discs (DVD-VR)

Discs recorded at home on a DVD recorder. They hold no `VIDEO_TS`, but `DVD_RTAV/VR_MANGR.IFO` with
the list of recordings and `VR_MOVIE.VRO` with all of them in one file.

- **Where:** `titles`: a parser beside `ifo`, and a new `ContentFormat`. That enum is
  `#[non_exhaustive]`, so a new format breaks no user.
- **Exists:** the streams are MPEG program streams, as on a DVD, so the formats can read them.
- **Look out for:** edited recordings, where a programme is a list of pieces. Recordings of some
  broadcasts are encrypted with CPRM. Start with those that are not.

## DVD-Audio

Albums in `AUDIO_TS`, with their own table files (`AUDIO_TS.IFO`, `ATS_nn_0.IFO`) and sound in
`.AOB` files.

- **Titles:** a parser in `titles`, and a new `ContentFormat`.
- **Sound:** LPCM and MLP. `packetizer` knows TrueHD, which grew out of MLP, and the LPCM of DVD-Video.
  The headers of both differ on DVD-Audio.
- **Encryption:** most pressed discs use CPPM. That is a library of its own beside `css`. It takes a
  key from outside and includes none.

## Jump to a time

To start in the middle of a film without reading what comes before. A ripper never needs it.

- **Blu-ray:** the `CPI` section of a `.clpi` file maps times to packets. `titles::clpi` reads the file
  today and leaves that section out.
- **DVD:** the time map (`VTS_TMAPT`) and the address map in the IFO files.
- **Where:** in `titles`, as a function from a time in a title to a sector. `udf::File` can already seek.

## Not planned

- **Decoding** pictures and sound. FFmpeg, dav1d and others do that well.
- **Reading CSS keys from the drive.** `css` finds the key in the data, which also works for images.
- **Keys.** No library here includes any, or looks for any. They come from the caller.

## Before you start

- Open an issue and say which part you take, so that nobody does it twice.
- Write it from the specification or from discs of your own. Well-known libraries do some of this
  already, under the GPL or LGPL. This project is MIT, so their code cannot be copied or translated here.
- Parsers take bytes from a stranger. They return an error on bad input and never panic: see the
  harness tests in `titles` and `aacs`.
- [CONTRIBUTING.md](CONTRIBUTING.md) has the rest.
