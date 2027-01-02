# Changelog

## [1.9.0] — UNRELEASED

**The crate `libfreemkv` is gone. This repository is eleven crates now, and [freemkv-engine](https://github.com/freemkv/freemkv-engine) puts them together.** What was `libfreemkv::X` is `freemkv_engine::X`, with the same behaviour, error codes and texts. What is said below of `Disc`, `ResolveCtx`, `init_drive`, scans and rips is true of the engine. The crates have the version of the release, not 0.1.

### Added

- **FreeBSD: optical drives work through CAM (freemkv#144).** Drives are listed, opened by `/dev/cdN` or `/dev/passN`, and found again after they left the bus, and the library builds and passes its tests on FreeBSD 15. New, and not yet tried on a real drive. A normal user needs a devfs rule for `/dev/pass*`; `/dev/xpt0` is not used.
- **Parts of the library are libraries of their own.** This repository is a Cargo workspace now. Each crate in `crates/` needs nothing else of freemkv but the crates named here, and its README has an example. Only `drive` needs a drive.
  - `aacs` parses the AACS files of a Blu-ray, UHD or HD DVD disc, derives its unit keys from a key you have and decrypts the content, in memory. `aacs::login` logs in to a Blu-ray, UHD or HD DVD drive with a host certificate you have; you send the commands. It holds no key and does not look for one. `freemkv_engine::aacs` still gives no way to decrypt around the key check.
  - `css` recognises, cracks and descrambles CSS. `css::login` opens a DVD drive for scrambled sectors. It finds the title keys of a whole DVD image (`css::DiscKeys`), which it reads through `udf`.
  - `drive` lists the optical drives of a computer, opens one, tells what is in it, reads its sectors and ejects the disc, on Linux, macOS, Windows and FreeBSD. Every wait ends soon after a stop (`drive::Halt`). It has errors of its own and does not change a drive's firmware: `Drive::init` runs the unlock you give it. It uses `aacs` to take a drive's bus encryption off.
  - `menus` tells what a DVD, Blu-ray or UHD disc plays first, from its own navigation. It reads through `udf`.
  - `mkv` writes the title of a disc as a Matroska file, with chapters, languages, HDR10, Dolby Vision and the second view of a Blu-ray 3D, and reads Matroska files back. It uses `packetizer` and `titles`.
  - `mp4` writes and reads MP4 files with HEVC or H.264 video and Dolby, DTS, AAC or MPEG audio. It uses `packetizer` and `titles`.
  - `mpeg` reads and writes Blu-ray transport streams (`.m2ts`) and DVD program streams (`.vob`, `.evo`, `.mpg`): packets out, frames in. It uses `packetizer` and `titles`.
  - `packetizer` cuts H.264, HEVC, VC-1, MPEG video, Dolby, DTS, MPEG audio, AAC, FLAC, LPCM, PGS and DVD subtitles into frames, and reads their times, picture types and channels. It decodes nothing. It uses the track types of `titles`.
  - `titles` finds the titles of a DVD, HD DVD, Blu-ray or UHD disc and its main film. It holds `DiscTitle` with its streams, chapters and extents, and the parsers of DVD IFO files, Blu-ray playlists and clip information. It names the disc and its streams, and `titles::labels` adds the names that publishers put in their Blu-ray menus. It reads through `udf` and uses `menus`.
  - `udf` reads the file system of a DVD, HD DVD, Blu-ray or UHD disc from anything that reads sectors, such as an open image file: the directory tree, whole files, and a file to seek in (`UdfFs::open`). It also reads a folder with the files of a disc as if it were an image (`udf::DirImage`).
- **C libraries in place of libdvdcss, libudfread and libaacs.** Each folder in `videolan_compat` is a C library with the functions of one of them, on top of `css`, `udf` and `aacs`, so a program made for VideoLAN's library can use ours. They read images, folders, discs in a drive and what the program reads for them. New, and the logins are not yet tried on a real drive; on macOS the one in place of libaacs does not log in. Its README has every function and what it does. They are independent implementations and not made by VideoLAN.
- The crates got what these need: `aacs::keydb` reads a `KEYDB.cfg` with its host certificates, `aacs::login::bus_encryption_capable` and `css::login::protection` ask a drive what needs no login, `aacs::hddvd` decrypts the menu files of an HD DVD, `css::TitleData::From` lets `css::crack_key_scan` find the key of a title of which only the first sector is known, the login of `css` and `aacs` takes a `drive::Drive` as it is, and `udf` can mount another partition without reading its folders (`udf::open_partition`), reads one folder at a time (`UdfFs::read_folder`) and gives the volume set identifier and where a file lies and whether it is a link (`UdfFs::file_map`).
- **A key source can ask for the BD+ files of a disc.** `ResolveCtx::bdplus_files` gives every `*.svm` file of `BDSVM`, unchanged, and not those of `BDSVM/BACKUP`. They are read only when a source calls it: from a drive at once, from an image or a folder one by one while they are used (`SectorSource::reopen`). A file that cannot be read whole is an error, never a part of it. An `OnlineSource` of freemkv-keysources sends them to the key service the user entered, when that service asks for them.
- `aacs::variant_error_code` and `aacs::mkb_class_error_code` give the error codes (E7100–E7109) of a failed media key derivation.
- `aacs::aacs1_host_cert_fault` names the first check of the AACS login that a host certificate fails.
- `claimed_by` names the firmware unlocker for a drive from its `DriveId`.
- `init_drive` sets up a drive, and `scsi::Error` and `scsi::Result` name what its commands return. Use these names in a transport of your own.
- **Facts about an AACS disc, for a report:** `Disc::aacs_facts` gives the copy control flags of each CPS unit of a Blu-ray, the ID of the content certificate, the hash of the BD-J root certificate, and the size and version of the lists of revoked hosts and drives. `Disc::read_media_serial` asks the drive for the serial number of a pressed disc, which few discs have; it is redacted in debug output. A scan or a rip calls neither. What no published specification covers (most of it for UHD) is unknown, not guessed, except the ID of a UHD's certificate, which is read where players look for it.
- **The C libraries are a download of their own.** Each release has `freemkv-disc-libraries-*` for Linux, macOS and Windows: the three shared libraries under the names that programs look for, with their headers, and a checksum beside each file.
- **`keysources` finds the unit keys of a disc** in a local `keydb.cfg` or with a key service. It was the repository freemkv-keysources, whose [changelog](https://github.com/freemkv/freemkv-keysources/blob/main/CHANGELOG.md) has its history up to 1.8.15. Take the crate `freemkv-keysources` from this repository now; its names are the same. Without its feature `online`, which is on by default, it has no network code. New in it:
  - For programs that log in to a drive themselves: `Certificates` gives the login of `aacs` the host certificates of several places, and asks a place only when those before it did not open the drive.
  - For programs that open files in a way of their own: `KeyFiles::with_open` reads every key file through a function of the program.
  - **The online key service can supply the host certificate a stock drive needs to give its Volume ID.** `OnlineSource` asks for it with the token and nothing about the disc or drive. The answer is kept in memory only and shared by all drives until 00:00 UTC, so a running program makes one request a day, or two when the first got no answer. Without an answer the scan goes on after 15 seconds at most; a Stop ends the wait at once.
  - **The BD+ files of a disc are sent to the key service the user entered, when that service asks for them.** They are the files `*.svm` of the disc's `BDSVM` folder, unchanged, and not those of `BDSVM/BACKUP`. They are sent in the background after the answer, also when the service has no key, and once per disc. From a drive they are read while the keys are looked up, which can take half a minute, and stay in memory until they are sent; from an image or a folder they are read while they are sent. Nothing waits for the upload, and a failure is a debug line in the log. Files that cannot be read whole are not sent. A service that is not asked for keys, as when the local `keydb.cfg` has them, gets nothing.
  - The key service protocol is documented in PROTOCOL.md, so that anyone can run a service, with example requests and answers in `tests/protocol` and a mock service in `examples/mock-service`.
  - **A disc that is not in your `keydb.cfg` can open all the same.** The processing and device keys in the file are now tried on every disc that the file does not list, as other players do. This needs the Volume ID, which the drive gives. For an image that freemkv made, the program asks for the disc when only the Volume ID is missing. The disc itself tells a right key from a wrong one, so a wrong key never comes out. When none fits, the key service is asked as before.
  - **A `keydb.cfg` that works in VLC works here too.** An entry may go over several lines with a `\` at the end of each, have its tags in lower case, have no blanks around `|` and `=`, and have a key in several parts. The title keys of an HD DVD (`T`) are used. A comment may follow any field of a device key. A file with a title that is not UTF-8 is read, where it was refused as a whole; that letter shows as `�`. What was read before is read the same way. A file that you pick or download, or that an update brings, is taken when it can be read, also as a `.zip` or `.gz`, and is saved as it came.
  - For programs that use this crate: `KeyFiles` reads `KEYDB.cfg` files, lists of processing keys and host certificate files as one. It gives every host certificate, and `Candidates`: the keys that can be those of a disc, one after the other in the order of libaacs, each worked out only when it is asked for.

### Changed

- `labels::analyze`, `labels::fill_defaults`, `labels::vocab` and the types that only they used are removed: no program used them. `labels::apply` names the streams as before.
- MKV: the writer keeps what it knows of each track in one list. Files and speed stay as they are.
- `DiscInputs::volume_label` and `ResolveCtx::title` are removed: no key source asks for the title of a disc.
- `PesFrame::serialize` and `PesFrame::deserialize` are the functions `pes::serialize` and `pes::deserialize`. The bytes are the same.

### Fixed

- **`aacs::login` can log in for an HD DVD.** `Login::disc` takes the kind of disc. The login always asked for the Volume ID and the serial number of a Blu-ray, which a drive can refuse for an HD DVD. Blu-ray and UHD discs get the same commands as before. The C library in place of libaacs uses it; a scan does not pass the kind of disc yet. It is tested with an imitated drive and was not tried on a real HD DVD drive.
- **`aacs::container` makes the menu files of an HD DVD clear for a copy of the disc.** Pictures, fonts, sounds and scripts lie in containers of AACS. A container made clear has the size it had and says that it is not encrypted, as the specification has it. `aacs::hddvd` takes the number of a file's key from one byte, not from two.
- **Much less CPU to decrypt.** DVD packs are descrambled eight bytes at a time, and every disc is decrypted on one thread, as sharing the work between cores cost more than it saved.
- **Less CPU from disc to file.** Reading and decrypting share one thread, and small frames go to the writer in groups.
- **M2TS is written faster, and a Blu-ray takes less CPU on Linux.** The packets of an M2TS file are filled straight from the picture, and the command-line build no longer starts a slow copy for every packet it reads or writes.
- **Less memory during a rip.** Converting an image to MKV holds about 20 MB, where it held about 33 MB: the steps of a rip wait on fewer and smaller blocks, and a whole-disc copy is written without a buffer of its own.
- Checking Dolby Digital frames takes less CPU.
- **AACS: a later key source is asked for a host certificate only when the earlier ones did not open the drive.** All sources were read before the first login, also when the first certificate worked. A drive that its firmware already opened asks none.
- **AACS: each key source gives one host certificate, checked before the drive sees it.** One with a bad length, type, AACS signature or private key is never sent, and one on the disc's own revocation list is used only when there is no other. One source's revoked certificates no longer use up all three attempts.
- **AACS: a failed login now says why.** Certificates that are all invalid are E7033, a drive whose own certificate is bad is E7005, a login that gives no Volume ID is E7017, and a drive that gives no login session is E7025. All of these were reported as a rejected host certificate (E7015).
- `css::DiscKeys::take_unopened` gives the packs of all reads since its last call. Each read dropped the count of the ones before.
- DVD: a pack whose layout is broken on the disc itself no longer speaks against the key that opens it. It could be blanked, and a part with many of them got no key. In turn, the clear start of a sound pack no longer makes a wrong key look right.
- DVD: when the key changes inside a part, every pack behind the first that shows it gets the new key. A few kept the old one and came out as noise.
- The C library in place of libdvdcss passes over a few damaged sectors when it looks for the key of a title, and ends after a fixed number of good ones. It took a title with a damaged spot near its start for an unscrambled one, or read on for a whole side. After a title without a key it no longer uses the key of the one before.
- DVD: an image that was cut short is no longer refused as a whole when the little that is there of a part gives no key. Its packs are counted as lost.
- DVD: a drive that refuses to say what disc is in it can still be read; the CSS login is left out instead of ending the scan.
- **AACS: a `Unit_Key_RO.inf` that lost the sector with its keys to damage is refused**, not read as one without keys. The copy on the disc is used then.
- AACS: the content of a disc unit is no longer said to be unencrypted when its usage file is cut short or asks for an online permission behind its copy control flags (`aacs::cci::is_unencrypted`).
- AACS: a login that the drive ended for a reason of its own says so for each way to log in, and the same certificate given twice is tried once. A drive that answers with the newer error format is understood.
- AACS: the serial number of a disc is read with the same certificates as the login tries, one from each key source.
- **Linux: a read no longer exceeds what the drive's adapter takes in one command (libfreemkv#43).** The limit is read from the device's queue, by device number, and again when a drive comes back on another node. Many USB adapters take 120 KiB, and a 1 MiB read failed with EINVAL.
- **Dolby Digital Plus 7.1: the extension is kept when the disc stores it in a separate packet from its 5.1 core.** It was dropped for the whole track.
- **TrueHD comes back at the next restart point after a damaged spot**, not possibly seconds later, and at the right time. After a clip that starts at an earlier time it is no longer up to 3 seconds late.
- DTS and Dolby Digital Plus: the last frame before a clip change or a damaged spot is no longer lost.
- DTS-HD: one damaged extension header no longer swallows the good frames after it, and a frame reduced to its lossy core is reported in the log.
- DTS and Dolby Digital: a crafted or damaged stream can no longer keep the program busy for minutes.
- Dolby Digital: a cut frame no longer takes the next good one with it. A frame with a damaged header leaves a silence of its length and is counted.
- AAC and MP2: sound stays with the picture when the source clock restarts.
- MP2: a recording that starts in the middle of a frame no longer begins with a block no player can decode.
- PCM: when the bit depth changes inside a title the sound is converted instead of turning to noise. A change of channels or sample rate is left out and reported. Dropped packets are counted in the log.
- DVD PCM: a packet with a damaged header no longer turns the rest of the title to noise.
- **MKV: 24, 30 and 60 fps MPEG-2 video is no longer declared as 23.976, 29.97 or 59.94.**
- **MKV: one damaged audio or subtitle timestamp far ahead no longer shifts everything after it.**
- MKV: an audio track with an unknown sample rate keeps its channel count and bit depth, and one damaged DTS-HD frame can no longer set the track's channel count.
- MKV: the field order follows the whole title, not its first picture.
- MKV: a crafted timestamp can no longer overflow the frame-rate check, and a crafted DVD subtitle can no longer hang a remux.
- MKV: a late AAC configuration of up to 125 bytes is stored; a longer one is reported.
- MKV: finishing a file on a network share is faster, as the index is written in one piece.
- MKV: a Dolby Vision MP4 is no longer declared as dual-layer profile 7; the log says the profile is unknown.
- MKV: a title whose frames were all dropped because no video keyframe was found is named in the log.
- **3D Blu-rays to MKV: every picture keeps its right eye.** In calm scenes the disc stores hundreds of right-eye pictures ahead of the left-eye ones, and the writer dropped them in blocks of 128. In one title more than four of five pictures were 2D for that reason. Up to 64 MiB of them now wait, and past that only the oldest go.
- 3D: a right-eye view that could not be written is reported.
- **Reading an MKV keeps interlaced video interlaced, the Dolby Vision enhancement layer, the DVD subtitle palette, and DTS-HD on tracks freemkv named.** `mpg://` now leaves out a DTS-HD track read from an MKV, as it does from a disc.
- Reading an MKV no longer calls 1088 lines 2160p, and a video without a size is reported.
- Reading an MKV that was cut short, or that has blocks of an undeclared track, counts the loss.
- An MKV with very large track numbers (up to 65535) opens, and reading its last cue needs far fewer disk reads.
- **macOS: copies to a network share that lacks full-sync support work.** A `dir://` copy failed on its first file, and a finished `iso://` image was deleted.
- **An ISO copy no longer ends in one long flush.** Data is written out as it goes, a Stop works during the final flush, and a drive that stops answering is reported (E9056).
- A failed ISO copy removes only the file it wrote: never a device, and not a link in place of its target.
- **Linux: a write error on a very slow drive is no longer lost** when the wait for it took over 30 s, or when the muxer had moved back to patch the file. A slow drive is no longer pushed to 256 MiB write chunks and then treated as failing.
- **A Stop while a finished file is being closed no longer gives up after 5 s.** The close may take up to 30 s without progress.
- **A live rip that meets content no key opens no longer spends a minute re-reading each such spot**, and ends with E7013 when that is the cause, not with a read error.
- A live rip no longer repeats the same failing read near the end of a video part.
- Extracting from an ISO that was cut short says that the image is incomplete, and no longer retries the missing part.
- macOS: disk space reserved for a title and not used is given back.
- Windows: finished files with a path over 260 characters get their final name.
- Folder copies: names too long for the target are shortened, and two names the volume treats as one stop the copy instead of overwriting a file.
- Damaged units are no longer counted twice, and unreadable data is no longer counted as read.
- Writing to the null device ends without a sync error.
- **HD DVD: a disc with several playlists uses the highest-numbered one**, as a player does, and the title key file that belongs to it. The disc's key hash can change for such a disc.
- **HD DVD: a feature with a missing part is no longer offered as if it were whole**, and a part named twice is used once.
- **HD DVD: one bad spot at the start of a clip no longer costs the title all its tracks.**
- HD DVD: tracks, titles and playlists freemkv cannot use are reported in the log instead of missing silently, and so is a "not encrypted" verdict that rests on the small clips alone. Control characters are removed from title names.
- HD DVD: a title whose playlist gives no readable length is as long as its clips, no longer 0 seconds.
- **Crafted Blu-ray, HD DVD and DVD images can no longer crash a scan, exhaust memory during a scan or an extract, or hang the disc-title reading.**
- Blu-ray: the disc title falls back to another language when the English one is missing or unreadable.
- Blu-ray: SD video whose shape is unknown, and clips with no data, are reported in the log. A damaged clip file is no longer read again for every playlist that names it.
- Blu-ray: forced subtitles found from the picture data are labelled forced everywhere, and long multi-part titles are checked to the end.
- DVD: scans of multi-angle and branching discs read each interleaved cell once, and forced-subtitle checks no longer re-read the disc for every decoy title.
- An unreadable content certificate is named in the log as a possible cause of failed decryption.
- Extract: lost files and missing ends count in the run's totals, and Stop works while a gap is being filled.
- Disc profile: the default audio track matches the one the MKV gets, and the key error matches the disc's own.
- **A whole-disc copy or folder made from an AACS disc without keys no longer holds ciphertext presented as decrypted data.** Encrypted Blu-ray units are blanked and counted, an HD DVD copy stops with E7013, and a title stops with E7022.
- **Key lookups for a main movie stored in several pieces on the disc no longer send unusable samples**, which made the lookup fail although the key was known.
- **A damaged unit read after its file's key was proven is blanked and counted** instead of being written as noise. A title no longer stops with E7022 when the units just before a damaged one are damaged too but the ones after it are good.
- AACS 2.1: while forensic keys are pending, titles outside the forensic clip can be converted from an image, as they already could from the drive. A disc in the clear whose segment table points past its clip no longer asks for forensic keys.
- Stop takes effect at the next read while key samples and forensic segments are read, and when host certificates are collected with no key source.
- Loose encrypted files, and files whose key is proven while reading, decrypt on all cores.
- `walk_mkb` returns at most 65,536 records, so a crafted MKB cannot exhaust memory. `ts_packet_total` counts a trailing partial packet, so it is never below `ts_sync_count`.
- **DVD: a title that starts partway into its program chain is ripped from its real start, with the right length**, and its chapters are the title's own, no longer every program of the chain.
- **DVD: a title or file whose scrambling starts late is decrypted, or refused if no key is found.** It is never written scrambled. The first packs after a key change are no longer garbled when an earlier false alarm delayed the new key, and a menu is also tried with its title set's key when its first sample could not be read.
- **Blu-ray: the main title is no longer picked by a branch that depends on the player's region, parental level or language.** Menus that share one object between titles, or call one and return, lead to the right main title.
- DVD: a navigation "go to line 0" no longer stops the search for the main title.
- DVD: a damaged part table can no longer give a title parts that are not its own, and the backup copy of the navigation files is used in three more cases of damage.
- DVD: an interleaved scene whose chain of pieces breaks off early is read whole, so its end is no longer missing.
- DVD: chapter names are left out when their number does not match the chapters, instead of naming the wrong ones.
- DVD: a title whose cells are all marked as another angle's has its chapters at the right times.
- DVD: MPEG-1 video is labelled as MPEG-1; reduced picture sizes are reported in the log.
- Blu-ray: chapters stay in the right clip when an unreadable play item is dropped. A playlist with a cut stream table is treated as incomplete. A cut chapter table, and tracks stored in a clip that is not read, are reported in the log.
- Blu-ray: a track that a playlist lists twice is one track, and a playlist file listed twice on the disc is one title.
- Blu-ray: names from the disc's menus go to the right tracks when the playlist also lists an entry that is no track, such as one without a stream address. They were missing, or went to the tracks beside them.
- Blu-ray: a damaged clip file that states an impossible size no longer makes its title the largest of the disc and hides the film.
- **The main film is found on discs that also carry a very long but tiny looping title.** Before, the disc's own hint to the film could be ignored.
- **Blu-ray: when a disc's menu file names a main film that is not on the disc, freemkv looks for the film in the disc's other menu data** instead of giving up.
- The main film is found on more Blu-rays with Java menus that name many short clips, with fewer reads of the disc, and on those whose menu settings write the playlist address with escaped colons.
- Blu-ray: on some discs with Deluxe menus, audio and subtitle tracks could get the wrong language or purpose label; they get the right one.
- Blu-ray: track names and the main film are also read from menu files stored as UTF-16 text.
- On some Warner discs, subtitles made for descriptive service are marked as such.
- Dolby Atmos and DTS:X are named on audio tracks that also show a region, such as "(Castilian) Dolby Atmos".
- 32-bit systems: crafted offsets in disc files can no longer crash the parsers.
- **`demux://` writes AAC as playable ADTS files, and FLAC with its header.** AAC or Opus that cannot be framed is reported.
- **`demux://` and `sub://` write VobSub `.sub` files as real program streams**, with index positions players accept, and the `.idx` names the correct two-letter language.
- The audio DELAY value is measured from the first picture shown, not the first one decoded.
- **MP4 output keeps the picture shape of anamorphic video, and MP4 input reads it.** The shape of an MKV with crop values is no longer applied to the uncropped picture, in MP4 or MKV output.
- **MP4 output with mixed frame durations no longer drifts**, its length is correct, and audio no longer stays late after a backward timestamp.
- 7.1 Dolby Digital Plus is described as 7.1 in MP4 output and read as 7.1 from MP4 input.
- MP4 output never uses a picture-in-picture stream as the main video, and no longer reserves up to 4 GiB for a wrong declared duration.
- MP4 input lists tracks it cannot map and counts damaged or cut tracks as errors. It names AC-3, E-AC-3 and DTS stored in `mp4a` entries correctly, and takes AAC channel counts from the stream.
- Fragmented MP4 files fail when they are read, no longer pass as empty.
- MP4 input no longer cuts tracks made of very small samples, and crafted files cannot cause very slow opens or endless output. A read error is reported as one, not as an invalid file.
- A failed finish of an MP4 or `demux://` output is no longer reported as success when retried.
- WebVTT chapter files contain no control characters.
- **One damaged video timestamp no longer shifts the rest of the title by minutes.**
- **Clip joins:** pictures at a join without playlist timing no longer interleave with the previous clip's last pictures. On Blu-ray, pictures just before a contiguous join are kept, one damaged timestamp no longer silences a track, and a picture whose reference was trimmed is dropped. A clip shown again later in a playlist no longer disables exact placement; the second showing leaves a gap as long as the clip.
- **An encrypted HD DVD title muxed without keys from an image or reader is refused (E7022)** instead of written as ciphertext.
- **`stdio://`: a failed or stopped rip is reported by the receiver as cut short**, not as a complete title, and so is a sink dropped without `finish()`. The input keeps the title's name, duration and chapters and stops when asked. An empty input is an error, also for `json://` and `chapters://`, which wrote a file describing an empty title. The output writes in large blocks.
- **`mpg://` and `mp4://` no longer empty an existing file when they refuse a title**, and log each track they cannot carry.
- A 16-bit LPCM track that starts late is written correctly instead of as noise; one whose layout differs from its header is left out and reported.
- A drive session's out-of-range title is E6005 (was E9011), and a title index other than the first on a container is logged.
- `MuxOptions::default()` works for `Source::from_image` and `Source::from_reader`.
- `json://` and `chapters://` exports no longer fail on a read error while checking TrueHD labels.
- The last `BytesWritten` event equals the final byte count.
- A disc with no name keeps the playlist name as its title, and `mp4://` with no path is reported as a missing path.
- A long forward jump in video timestamps, and streams of an `mpg://` file that start too late to be found, are logged.
- **Damaged Blu-ray sections no longer join two halves of different frames.** Cut-off frames are dropped and flagged, and complete frames next to a hole are kept. A clock change in a transport stream no longer drops good video.
- **3D Blu-ray to M2TS keeps the right-eye view**, and a gap no longer drops it for the rest of the title. 3D M2TS files are read as 3D.
- **DVD: an unreadable navigation pack no longer picks the wrong version of an interleaved scene**, or shifts later audio and video.
- M2TS output marks the start of every H.264 and HEVC picture, writes VC-1 on its registered stream id, and reports a video track that never reached a keyframe.
- M2TS input: secondary audio and MPEG-1 video are recognised.
- MPG input finds video whose first header comes late, is not misled by false audio sync, calls interlaced 1088-line video 1080i, and counts an error when the file's video codec is not supported.
- MPG output no longer writes a zero-length padding packet or fails on an audio frame that nearly fills its buffer.
- Streams of empty or tiny frames can no longer use unbounded memory.
- Malformed program-stream packets, and stream tables with bad checksums, are logged.
- MKV: players that use the file's index find the per-track bitrate tags.
- **A disc or image with an unreadable anchor, volume descriptor or metadata entry is mounted through the backup copy the disc records.**
- **A decrypted whole-disc copy fails when a damaged directory hides stream files**, instead of writing them still encrypted. A damaged directory is named in the log, and a folder copy that had to leave one out is no longer reported complete.
- **A `VIDEO_TS` folder with a missing VOB part no longer rips another file's content in its place**; that part reads as blank and the log says so. A folder with a damaged IFO is laid out by its BUP copy.
- **1080-line video coded as 1088 lines is no longer reported as 4K.**
- A drive that disappears during a scan or `info --share` is reported as a drive error, not as damaged files or a partial result. A Stop late in an image scan ends the scan.
- A DVD image whose content cannot be read to check for CSS carries the read error in its scan result.
- Two stream files whose names differ only by case are both decrypted in a whole-disc copy, and a small embedded file in the stream folder no longer blocks one.
- An optical drive opened through a link such as `/dev/cdrom` on Linux gets the optical read size, not 16 MiB reads.
- DVD and HD DVD scans no longer bulk-read small VOB and EVO files, and no scan reads the UDF metadata twice. Staging an image for an MKV rip takes far fewer drive commands, and the image keeps every structure it needs to be read again.
- An AVCHD disc on dual-layer DVD media reports its layers.
- Damage that starts just before a title and runs into it is shown at its place in the title.
- Files with unused space allocated after their end can be ripped.
- Mapfiles for `/dev/null` runs are separate for each disc and never use a reserved Windows name.
- Crafted images can no longer exhaust memory or stall a scan through shared File Entries or descriptor chains. A sector read that returns less than asked is a read error, not zeros.
- Errors about folder files name the real file, and folder names are escaped in the log.
- **HD DVD: interlaced VC-1 video plays in the right order and in step with the sound.** Its B-pictures were timestamped in decode order, which made motion judder, and in one film the picture was 0.1 to 0.17 seconds late almost throughout. Pictures of the BI type are placed correctly too.
- HD DVD: H.264 video that uses reference B-pictures is timestamped in display order.
- HD DVD: a loss or clock jump near the start of a title no longer sets the wrong frame spacing for the whole title.
- DVD: at a jump between two parts of a title, the pictures that need the skipped part are left out instead of shown broken.
- MPEG-2: a frame rate change, a timestamp wrap, a very large group of pictures or a stream without GOP headers no longer drops or misplaces good pictures.
- Pictures that follow a damaged spot inside an MPEG-2 picture are dropped up to the next keyframe and counted, not written as good.
- Pictures lost because damage took the picture they depend on are logged.
- After a clip with a high frame rate, a slower clip no longer loses pictures at each keyframe.
- H.264, HEVC and VC-1: a frame without a timestamp no longer jumps to time 0 and shifts the rest of the title. A damaged first header is replaced by the first good one.
- A stream with a huge header can no longer make the output thousands of times larger than the input.
- PGS subtitles: a set cut off by a gap is never written, and a set over the size limit is logged and no longer closed over the missing part.
- Video index (`fvi://`): each picture of a program stream or MPEG-2 file names the right source position.
- **AACS over a host certificate: a disc that needs bus encryption can be read.** The bus key is asked for in a login of its own, as a drive ends the login once it has returned the Volume ID (MMC-6). It refused the bus key before. The log also shows the drive's own answer (sense) when it refuses a step of the login.
- **A second disc scanned in the same drive session is no longer read with the first disc's bus key**, nor given its Volume ID.
- **An unlocked drive that reports a power-on is checked before reading goes on**, so bus-encrypted sectors are not taken for good ones. Drives that report recovered errors by default are watched the same way.
- **With two identical drives in one USB enclosure, a rip can no longer go on with the other drive's disc after a second fault.**
- **Windows: reads respect the adapter's page limit**, which could make every large read fail. A drive held by another program is reported as in use (E1005), and a drive that cannot be opened is still listed.
- A Stop pressed while a Blu-ray's Java menus are read ends the scan; it could hang at full CPU. A Stop during drive setup ends it as stopped.
- A DVD is recognised when the drive's first answer about the disc type fails.
- Linux: `/dev/cdrom` and other links to a drive work like the drive itself, and a container given only `/dev/sr0` finds its drive.
- Linux: after a USB drive reconnects, the second try at unreadable sectors works again. A read is split anew when the drive comes back with a smaller transfer limit.
- macOS: a drive this program is using is no longer reported as empty, an unplugged one is reported as gone, and a hard disk is not taken for a disc. Opening a drive another program holds fails half a second sooner.
- An empty drive that does not report media events is shown as empty or open, not as loading.
- After a transport fault on START UNIT or GET EVENT STATUS the drive is left alone, as after other faults.
- A disc whose key file is unreadable, or whose drive handshake failed, stops an all-titles rip at the first title.
- The log says when a supported drive could not be unlocked, why a returned drive could not be reopened, and when the tray could not be unlocked.
- Network folders on the Linux kernel's AFS client are treated as network folders.
- A build from a vendored copy no longer carries the surrounding repository's commit in its version.
- **Good sectors of an unencrypted Blu-ray title that is stored in several parts are no longer blanked when it is ripped without keys.**
- A whole-disc copy never writes the encrypted start of a unit that is split between two parts of a file as good data.
- **An extracted folder with a clear leader clip is no longer taken for decrypted when the film itself is still encrypted.** A folder that is only partly decrypted can now be refused when there is no key.
- **Discs with one subtitle track or two cuts of the film keep the disc's own SDH, forced and commentary labels.** Labels go to every title with the same tracks as the one they were written for.
- **A failed rescan no longer leaves the previous disc's data in place.**
- Descriptive audio that a disc marks as "descriptive service" is shown as descriptive.
- A disc language name we do not know, or an "undetermined" stream language, no longer makes the disc's track labels go missing.
- Criterion discs that reuse ids for audio and subtitles get the right labels on the right tracks.
- Warner menus: a subtitle button that also names an audio track is read correctly. Menu files that are not UTF-8 are read instead of ignored.
- Deluxe discs with many subtitles and few audio tracks keep their audio labels, and purposes follow the disc's own names. Pixelogic labels no longer shift when a track names only its language.
- Menu jars over 64 MB, or stored in two pieces on the disc, are read for labels.
- The disc's own "this is the feature" hint is used even when another label source is chosen, and is no longer read from the wrong element, a wrong duration, or a partly unreadable menu.
- Disc-supplied label text is limited in length and cannot send control codes to a terminal. A disc title with a line break keeps the space between its words.
- Crafted discs can no longer make label reading use very large amounts of memory or time.
- Opening "any drive" now says why a drive could not be opened, and Stop works while drives are being searched.
- The disc can be ejected or unlocked after a mux was refused, and progress keeps moving when it is attached late.
- A drive that stops answering during identification is sent nothing more and the log says so. Drive names no longer contain NUL characters.
- Label diagnostics: damaged clip files, unreadable jars and lost classes are reported instead of skipped silently, and codec hints no longer claim 5.1 where the disc does not say so.
- **MKV to MKV keeps the picture size.** A 1920x800 or 1280x544 video was declared as 1920x1080 or 720x576.
- **MKV to MKV keeps the default audio track of the source** instead of always flagging the first one, which could be a commentary.
- MKV to MKV keeps the field order of interlaced video.
- Checking a cut-short or unfinished MKV reports a damaged source (E9053) instead of a bare end-of-file error.
- Checking a crafted MKV with millions of empty elements no longer takes for ever.
- 3D: a crafted file whose two views never pair can no longer exhaust memory.
- Reading an MKV no longer counts extra data of tracks that are left out anyway as a loss.
- MKV: when a late AAC configuration cannot be written, the file is reported as failed instead of finished.
- Reading an MKV: a crafted compressed block can no longer cost gigabytes of decompression.
- MKV chapters that are too large or too many to read are reported in the log.
- **DVD: a decrypted ISO or folder copy no longer stops when the key of a title set other than the main movie can only be taken from a higher-numbered title set or a menu.** As before, a key is used only once it verifies on the set's own sectors.
- **DVD: a clear disc with stray scramble bits in a few packs can be copied and converted, and so can a loose `.vob` or `.mpg` file**, when each such pack can be shown to read as it is. It was refused as scrambled with no key. A stray pack no longer lets a scrambled one read with it through as clear.
- DVD: a resumed copy that first meets scrambled data near the end of a title set also looks for the key in the part just before it.
- DVD: when damage keeps freemkv from looking for a late CSS key, the log says so and the search is repeated after the damaged part.
- **DVD: a title whose cell list is cut short in the IFO is read from the BUP copy when that one is whole.** The end of the movie was missing.
- DVD: titles lost from a damaged title table are reported in the log and taken from the BUP copy when it lists more.
- Blu-ray: a disc that picks its main movie by the player's country is ranked like one that picks by region or language, and unreadable navigation files are named in the log.
- Blu-ray: playlist stream entries that name no stream are reported in the log, and control characters are removed from clip names.
- `dir://.`, `dir://..`, `demux://.` and the other folder outputs accept a folder named by dots.
- `m2ts://` opens files whose freemkv header is larger than 1 MiB (very many chapters or streams).
- `network://` refuses a second sender at once instead of leaving it waiting.
- Program streams that end in the middle of a packet are reported.
- DVD: a damaged navigation pack next to a cut no longer leaves the cut's time as a hole in the output.
- Transport streams: the track list is found when it follows another table or is split across packets.
- Transport streams: a Blu-ray picture-in-picture video is marked secondary. Writing an MKV header waits up to 5 seconds of the source for that video's decoder configuration.
- M2TS output: memory stays bounded when a stream sends very many empty frames at the start.
- M2TS output: its warnings now appear under the `mux` log target.
- demux:// and sub://: subtitle files now start at the first picture, like the video and the audio delay; subtitles from .m2ts files and DVD episodes no longer come out late.
- demux://, video://, audio://, sub://: writing to slow or network folders no longer builds up gigabytes of unwritten data, and a slow finish is no longer mistaken for a hang.
- demux://: very long disc or file titles are shortened in file names instead of failing the export.
- demux://: H.264/HEVC files put the access unit delimiter before the parameter sets.
- demux://: an AV1 track is now reported as not delivered in a playable form.
- mp4:// output: one damaged audio or video timestamp no longer shifts the rest of the track or adds an hour to the file.
- mp4:// output: audio timing is rounded, not cut, which keeps the index small.
- mp4:// output: audio languages are written with the codes players expect (fra, deu).
- mp4:// input: damaged files that lose a track, its samples or its keyframe list are now reported as damaged.
- mp4:// input: AAC sound in QuickTime .mov files is read with its settings.
- mp4:// input: crafted files can no longer stall the open.
- chapters:// (.vtt): chapters less than a millisecond apart are no longer lost.
- A decrypted Blu-ray that keeps its AACS folder and its encryption flags now rips without a key, and its video is no longer blanked or garbled.
- A clear disc that keeps its AACS folder is no longer refused because of one unreadable or damaged sector.
- A title is no longer refused because a clear clip in it holds one damaged unit.
- A file with only a few encrypted units among clear ones, under a key nobody holds, no longer refuses the title up front: a title rip stops with E7022 at that unit, and an image copy blanks and counts it.
- One unreadable sector no longer makes key lookup read every stream file again, and each answer from a key source costs fewer reads.
- Key lookup on a disc with very many small files is faster and can be stopped.
- FMTS discs: a title outside the forensic clip finds its key, and blank areas in an image no longer end in "forensic key missing".
- HD DVD: encrypted content with no key always fails with E7013 and is never blanked as damage. On an HD DVD read as clear, one stray scrambled pack now stops the read with E7013.
- A keyless whole-disc copy fails with the read error when the file list cannot be read, instead of copying encrypted files as they are.
- Damaged units right after the first decrypted unit of a file are blanked and counted instead of stopping the rip.
- Reading a disc's AACS key files from a drive no longer uses the bus key of the disc scanned before it.
- `SampleRate::hz()` now returns the extension's rate (96 or 192 kHz) for the 48/96 and 48/192 combos, so those DTS-HD tracks are declared, and reported in JSON `sample_rate`, at the rate they play at.
- A DVD subtitle track is no longer marked forced when some of its packs could not be descrambled.
- The DVD forced-subtitle check stays within its time limit on discs whose decoy titles are cut slightly differently.
- A crafted DVD can no longer overflow a title's size.
- Stopping a folder extraction while it is being planned takes effect at once and creates no folders.
- Extraction progress reaches 100% when the last file is shorter on the disc than it claims.
- An HD DVD clip with a damaged start keeps its video track, and MPEG-2 video is no longer taken for VC-1.
- HD DVD: a title with a second (picture-in-picture) video no longer has it mixed into the main picture. The larger video is listed under its own stream id and the other is named in a warning; demuxed file names carry that id.
- HD DVD: if the main video moves to another stream id partway through a title, it is followed after 1 MiB and resumes at the next keyframe. Pictures that could not be decoded are left out and counted, and each move is counted as an error.
- Overlong disc titles are cut to 255 characters.
- Scanning a Blu-ray with many playlists over the same clip no longer re-reads that clip for each one.
- Among otherwise equal titles, one with multichannel DTS-HD, Dolby Digital Plus or TrueHD is preferred over a stereo one.
- One passing drive timeout on an uncached read no longer marks a sector as damaged during a scan.
- A scan stopped at its very end leaves the drive's bus decryption as it was.
- Listing a disc's stream file ranges needs far fewer drive commands.
- HD DVD playlists and Blu-ray disc titles stored as UTF-16 are read.
- HD DVD: the data reported lost to damage is no longer three times too large.
- A damaged unit that falls between two reads is counted once.
- Scanning a disc with very many stream files and unlocated ranges no longer takes minutes.
- After a Stop, or when a network folder stops answering, freemkv no longer hangs while closing the output file.
- Pressing Stop while a finished title is being closed no longer breaks the file: the close completes unless the storage stalls.
- Stop takes effect at once while a local drive is slow to write.
- Stop takes effect at once while a folder copy (`dir://`) is being flushed.
- A folder copy keeps its unfinished file when the storage stops answering or on a Stop.
- Long file names are shortened correctly on network folders that limit names by bytes (macOS, Windows).
- macOS: free space on volumes over 16 TB is read correctly.
- A drive that disconnects during a live rip is reported as a lost drive, not as a damaged disc.
- Space reserved for an output file is released on more Linux filesystems, and a file left with a wrong length is reported as an error.
- H.264 interlaced video stored one field per packet no longer keeps undecodable leading B pictures at a start, a join or after damage.
- An H.264 stream whose stated level is too low for its picture size now gets correct decode times in M2TS and MPG output.
- MPEG-2 pictures lost to damage before a field-coded I frame are now reported as loss.
- An MPG output whose write failed is now reported as failed when it is closed.
- MPG output now reports a video track that was left out because it never had a keyframe.
- MPG output is much faster with many small audio frames or a track that ends early; the files are identical.
- MPEG-1 video in an MPG file is recognised when its stream map says type 2.
- An audio stream of an unsupported type in an MPG file is left out with a warning instead of being listed as MP2.
- A crafted H.264 or HEVC stream with a broken first parameter set can no longer stall the program.
- VC-1 sequence headers sent in their own packet now reach the output with the picture they belong to.
- Subtitle sets left out because of damage or a missing time, and video with no recognisable pictures, are now reported.
- Dolby Digital, DTS, AAC, MP2 and TrueHD: one damaged length near the end of a title or before a damaged spot no longer takes the good sound behind it.
- DTS, AAC and MP2: a damaged length in the middle of a title costs that one frame, not every frame it claims to cover.
- Dolby Digital: a damaged frame no longer takes the good one before it, and the sound after it stays in time.
- Dolby Digital: sound after a damaged spot starts at the right time also when a packet ends inside a frame's first bytes.
- Dolby Digital and DTS: sound lost at the end of a track, before a gap or to a damaged frame start is counted in the log.
- AAC: frames with several blocks keep all their sound when an MKV made by freemkv is turned into M2TS or AAC.
- AAC: a layout that cannot be read, or a channel layout that is missing, is named in the log, and a configuration change is counted once per frame.
- AAC and MP2: a source clock that steps back inside a damaged spot no longer lets a block of noise through.
- AAC: a crafted stream can no longer slow the program down.
- MP2 and MP3: a recording that starts in the middle of a frame no longer begins with a block no player can decode, also when the first packet holds no whole frame.
- Linux: a drive opened as `/dev/sr0` or through a link gets the same second chance on bad sectors as one opened as `/dev/sg0`.
- Linux: in a container with renamed nodes, a second read of a bad sector can no longer come from another drive.
- Linux: a forced re-read of a bad sector no longer returns the copy the system had cached.
- Linux: a drive whose sg node may not be opened is used through its sr node, also after it was unplugged and came back, and a renamed node in a container no longer leads to another drive.
- Linux: the tray unlock at the end is waited for, and the log says when it could not be sent.
- A drive that loses its power right after it was unlocked is unlocked once more, or reported as not unlocked.
- A second `init()` whose unlock fails no longer counts as unlocked, so the disc gets its normal key handshake.
- A bus fault while the disc type is asked or the speed is set is followed by silence before anything else is sent.
- A disc swap is still reported when the drive fails right after announcing it.
- Drive names with control characters in them are shown with `?`.
- macOS: a loaded disc is no longer reported missing just after the drive was released or while it is being opened.
- macOS: another disk that gets the name of the disc being read can be mounted.
- macOS: reopening a drive after a fault keeps to its time limit (an unmount still gets at least 3 s), a failed unmount or claim is logged, and a failed open reports its own error code.
- Windows: a short reply can no longer contain data of an earlier command, and an adapter limit below 64 KiB is respected.
- Windows: the per-command log line moved from debug to trace.
- Errors E9059 and E9069 now print their data after a colon, like all others.
- A folder copy is no longer reported as complete when a blank sector in a directory hides or cuts file names, and zero padding in a directory is no longer reported as damage.
- A disc whose main UDF anchor is unreadable, which already scanned, can now also be copied, staged and keyed. A decrypted image that has only a backup anchor keeps its original names.
- `dir://` DVD folders: when the last VOB part of a title set is missing or cut, that part reads as blank, not as another title's video. Such a title now counts at its full size, so it can rank first and read blank.
- `dir://` DVD folders: an empty or cut IFO is replaced by its BUP, and a BUP that fails to read is reported.
- A drive that stops answering during a scan ends the read-ahead after three failed commands.
- A read error on the UDF metadata mirror is reported as a read error, not as "not a UDF disc".
- A damaged root folder on an AACS image is reported as damage, not as a disc without an AACS folder.
- A superseded UDF volume descriptor no longer replaces the newer one.
- A crafted disc can no longer fill the scan's read-ahead with unrelated data, or keep a copy busy re-reading one descriptor chain.
- 32-bit builds: sizes of 4 GiB and more and crafted UDF offsets are handled correctly.
- ISO images made from a folder now have directory checksums that follow the UDF standard. By Linux's `udf_verify_fi`, current kernels refused the folders of earlier ones (not confirmed by mounting).
- Blu-ray: a disc whose menu program chooses the main title by region and language together, or by something the player sets while it runs, no longer gets a guessed main title from it.
- A Blu-ray whose metadata file entry reads but makes no sense is opened through its mirror.
- One bad sector in a disc's volume descriptors no longer hides what follows it. Only what was lost comes from the reserve copy, so the disc keeps its own name.
- One damaged part of a fragmented metadata partition is reported as damage; wrong sectors are no longer read in its place.
- A disc folder with an entry that cannot be listed (no name, or cut off by the end of the list) is reported as incomplete.
- Preparing the read-ahead or the staging of a failing disc gives up after a few reads without an answer. It could wait for a timeout for every file.
- Deluxe discs: commentary and other track labels go to the right track of each title. Tracks were numbered across all titles of the disc, so most labels were lost and some could land on the wrong track.
- Deluxe discs with many audio tracks and few subtitles keep their subtitle labels.
- An SDH, forced or commentary label of the film no longer goes to a short extra.
- Warner discs with two menu files keep the SDH mark, and a menu entry without its own stream number no longer labels another track.
- A disc folder is checked in every title before it is treated as decrypted, and content that cannot be read no longer counts as decrypted. One bad sector at the start no longer stops the scan. One encrypted extra title now makes the whole folder count as encrypted, and a rip without keys of such a folder is then refused (encrypted, no key) unless it is raw.
- A second scan in one session uses the same key sources as the first.
- A track labelled only "Canadian" or "Brazilian" shows its codec and channels too (TrueHD and LPCM show the codec only).
- Disc titles with `&lt;`, `&gt;` or a line break written as XML references are read.
- Label files that cannot be read are named in the log, and damaged or crafted menus can no longer cause endless reading or fill memory.
- A single damaged audio or subtitle timestamp no longer shifts the rest of that track.
- Damaged video timestamps that jump back, or 3 to 10 seconds ahead, no longer leave a permanent gap in the output when the audio kept time through them.
- Recordings whose clock wraps around (every 26.5 hours) keep the right timing when the video has B-frames.
- At a clip join, audio that runs slightly longer than its video stays in place.
- At a clip join, the first pictures of a self-contained group are no longer dropped.
- The last picture of a clip no longer shares a timestamp with the first picture of the next, and is kept for every clip end time.
- Field-coded MPEG-2 video is written as whole frames, at the right frame rate.
- MKV: a PAL track with lost pictures is no longer declared as 23.976 fps, and film in 59.94 or 60 fps streams is recognised.
- MKV: every keyframe of video with long keyframe intervals can be seeked to.
- MKV: one damaged timestamp no longer inflates the file's duration.
- MKV: an audio track whose channel count is unknown is now reported in the log.
- Folder copies: a crafted over-long file name can no longer write a file next to the chosen folder, or overwrite one there.
- Folder copies with many small files flush each folder once instead of once per file.
- Folder copies: when two disc files map to one name, the log names both.
- Demux to a network share that stops answering ends with the real error (E9056), however many tracks are written, instead of waiting ten minutes.
- DVD subtitles (`demux://`, `sub://`): a subtitle that left exactly 6 bytes free in its last pack no longer gets an invalid padding packet.
- DVD subtitles (`demux://`, `sub://`): the times inside the `.sub` now agree with the `.idx`.
- `demux://`: after a Stop on a slow drive, the other tracks' subtitle times, `.idx` files, DELAY names and chapters are still completed.
- **MP4: one damaged audio timestamp that jumps back no longer delays the rest of the track.**
- MP4: in video with 3:2 pulldown, a picture with a damaged timestamp returns to its own place.
- MP4: replaced damaged timestamps are reported in the log.
- Reading an MP4 whose sample-to-chunk table is cut short counts the damage and leaves out samples whose place is unknown.
- Reading a QuickTime file (`nclc` colour) keeps its HDR and colour information.
- M2TS output: after a few damaged video timestamps, the stream's clock and its program tables recover at once instead of staying wrong for several seconds.
- Blu-ray VC-1: a picture that lost its end to damage is dropped and flagged instead of written as whole.
- `network://`: Stop works while freemkv is looking up or connecting to the receiver, and ends as a Stop, not a connection error.
- Output space is no longer reserved in advance when the title would leave less than 1 GiB free on the disk. On Linux a reservation that fails part-way is given back.
- The limit on data held while waiting for codec headers counts the memory really used.
- An output is no longer finished as a complete title when the program crashes while the title is being read.
- DVD and MPG input: packets hidden behind a damaged header at the end of a title are logged and counted in the log.
- Blu-ray labels: a TrueHD or PCM track with a regional variant is no longer named "5.1" when it has 7.1 channels.
- Warner discs: a track no longer takes the name of a menu button in another language, commented-out menu entries are ignored, and accented names written as `\u00e7` are shown correctly.
- Criterion discs: when the file that maps stream numbers is damaged, tracks whose label would be a guess are left unlabelled instead of possibly swapping the commentary and the main track.
- Deluxe discs: when the first menu jar gives no usable labels the next one is read, and small subtitle lists are found in more cases.
- The CLPI/MPLS audit no longer reports a stream as orphaned when a later clip of a playlist may list it, and no longer reads clip files it does not need.
- **Linux: the second try at bad sectors through /dev/sr0 works again when the disc was not ready at the start.** It was given up for the whole rip.
- **Linux: opening a drive no longer closes an open tray, or locks it.** `Drive::open` locked the tray as a side effect; a caller that needs it locked calls `lock_tray`.
- Linux: closing a drive that no longer answers does not hang on its block device.
- **A disc swapped during a rip is noticed when the drive reports it to a speed or tray-lock command**, and when a recovery read follows the report or finds the drive not ready. Sectors of the new disc could be read as good.
- A drive whose unlock failed on a bus fault is no longer reported as unlocked from an earlier run.
- A Stop right after a drive lost its power during setup no longer leaves it looking unlocked.
- **macOS: with two drives, the one let go first is no longer reported empty while its disc is still hidden by the system.**
- macOS: a disc that appeared only after the drive was opened is no longer reported missing.
- `drive_info` finds a drive by every name `Drive::open` takes, such as `sr0`, `/dev/cdrom`, `/dev/rdisk4` or `E`.
- Linux: SCSI commands go to the head of the queue, as intended.
- A drive that answers INQUIRY too briefly is reported as E9058, not as a bus failure.
- A `dir://` source may hold names one byte longer (up to 254 ASCII characters).
- A decrypted copy that kept its copy-protection flags no longer loses a whole unit to one unread sector, or its last few packets.
- Clear content under a leftover encryption flag with a damaged packet is blanked and counted instead of being turned into noise.
- A clear `.m2ts` file with missing or extra bytes plays on after the slip instead of going blank or asking for a key.
- Forensic keys are asked for with intact samples first, so a damaged image is no longer refused while good samples exist.
- HD DVD: key lookup reads far fewer sectors, sends an online service enough samples or none, and reports a badly damaged disc as a read error.
- A folder that still holds an encrypted title is no longer taken as decrypted because one spot of that title is unreadable.
- Damaged units are counted once when a read is repeated, and skip events name the sector that failed.
- A key-source failure or unreadable file is now logged when the rest of the disc is in the clear.
- The "no key" error names the disc even when its hash was not captured.
- A crafted disc with very many titles and files no longer exhausts memory, and the debug capture of opening frames is limited to 32 MiB.
- **Reading an MKV that was cut short now works wherever the cut falls after the first frame**, not only between two blocks: everything before the cut is written and the missing part is counted.
- An MKV whose header is cut short is reported as an invalid file, not as a storage error.
- Stop takes effect at once while an MKV or MP4 is read, also through long stretches that are not written.
- MKV to MKV: audio with an unusual sample rate (such as 32 or 24 kHz) or more than 8 channels keeps both values. Players took it for 8 kHz or mono.
- MKV: a keyframe with a damaged timestamp no longer leaves a wrong seek point or costs later ones theirs, and damage on a second video track no longer lengthens the title.
- MKV: two pictures at the join of two clips no longer share one timestamp.
- MKV: a DTS or TrueHD track whose channel count is never found is named in the log.
- MKV input: a PCM track without a bit depth that starts with a gap is no longer lost, and a file with padding before its main section opens.
- Crafted MKV files can no longer exhaust memory through seek points, or keep the program busy unpacking track headers.
- H.264 that mixes field and frame pictures no longer loses the B pictures at the start of an open GOP.
- MPEG-2: pictures after a gap between the two fields of an I frame are kept when they can be decoded.
- DTS: a damaged core header no longer shifts the audio after it, and a core with a damaged size is dropped and counted instead of written cut short.
- DTS: a track with no valid audio is reported instead of ending silently.
- E-AC-3: a lost or damaged extension substream no longer shifts later audio or adds a false loss.
- TrueHD: a stream that starts in the middle of an access unit no longer begins with a junk frame that hides the first good ones.
- AC-3: a very large packet can no longer replace audio waiting to be written.
- Damaged or crafted DTS, AC-3, AAC, MPEG audio and video streams made of very small packets no longer take excessive time to read.
- Repeated oversized video parameter sets are warned about once per track.
- A folder with a damaged extent list no longer stops an MKV rip from being staged.
- Fetching a disc's key files from a drive now works when only a backup UDF anchor is readable, as a scan already did.
- Key files are returned when the disc's MKB is missing or unreadable, with an empty MKB.
- A damaged clip is no longer read again for every playlist during the forced-subtitle check.
- Reading near a bad sector no longer repeats the failing command for every sector before it.
- Reading a disc's structure files takes about a third of the commands it did.
- Discs with more than one UDF partition use the one the volume names.
- Directory entries past a directory's stated length are no longer listed, and a directory shorter than its stated length is reported as incomplete.
- The decrypted-name rename accepts padding after a directory's list, and says so when neither the main nor the backup structures mount.
- The layer count is read from the drive for a DVD-Video tree on a Blu-ray medium.
- A DVD subtitle track is no longer called forced when part of its evidence was lost to an undecryptable sector.
- HD DVD: a clip listed twice gives one title, and clips left out of a playlist title or past the clip limit are logged.
- A folder that cannot be read as a disc names the failing path in the log.
- Crafted discs with shared descriptor chains, or very many unreadable stream files, no longer cost unbounded reads, memory or log lines.
- Blu-ray menus: a bit test in the disc's navigation program was evaluated backwards, which could pick the wrong main title. It now follows the corrected rule.
- Blu-ray Java menus: jars named by an application's classpath are now found when looking for the main title.
- A Blu-ray index with only a First Play or Top Menu entry and no numbered titles is read.
- DVD: when the title table of `VIDEO_TS.IFO` is damaged and its backup is used, chapter names and the First-Play title come from the backup too.
- DVD: a backup title table that is whole is used even when it lists no more titles than the damaged one.
- DVD: a title whose cells are missing from the IFO is read from the BUP.
- A damaged clip information file is reported by the clip audit, not treated as having no streams.
- A damaged playlist logs each kind of defect once, not once per play item.
- AACS: an image with a blank `Unit_Key_RO.inf` or MKB now uses the intact copy in `/AACS/DUPLICATE`.
- AACS: recovering a device key's position uses all cores, at most eight, and no longer fails when threads cannot be started.
- AACS 2.1: trying a processing key against an MKB is faster.
- **DVD: a title or copy of an unencrypted disc is no longer refused because of a few stray scramble bits.** They are passed as they are and logged.
- DVD whole-disc copy: a menu or title set whose scrambled sectors are few is keyed with the right key of the disc, not refused.
- **DVD: a key found elsewhere in a file is used only if it fits the sectors in hand**, so they are no longer turned into garbage.
- DVD: when the title key changes near the end of a read, the sectors after the change are decrypted with the new key.
- DVD whole-disc copy: one VOB with a damaged file entry no longer stops the copy of all others.
- DVD whole-disc copy: sectors of a VOB that a damaged folder hides are decrypted when a key fits, else left scrambled and reported. They were decrypted with a wrong key or passed without a word.
- DVD whole-disc copy of a clear disc starts sooner: the search for keys reads about 100 MB in all, not per title set.
- DVD: a very fragmented VOB set is no longer refused at half the intended limit, and a crafted disc can no longer keep the key search busy for hours.
- AACS: the scan log says whether the disc asks for bus encryption, whatever opens the drive.
- AACS: the scan result has the disc's own bus encryption flag (`AacsState::bus_encryption_flag`), or none when its certificate cannot be read.
- Deluxe discs: commentary, descriptive and SDH marks go to the track the disc states, also when the menu lists tracks out of order or leaves some out.
- Deluxe discs: several track lists run together are no longer shown as one, and subtitle lists are no longer mixed with a menu's language buttons.
- Deluxe discs: a label list that no playlist on the disc confirms is no longer rated as certain, and labels that are not used are logged.
- Criterion discs with a damaged track-number file no longer swap commentary and main tracks of one language.
- Warner discs: a subtitle keeps its SDH mark when the menu lists the same slot in another language first.
- DTS Express secondary tracks keep their name, and a plain DTS track is no longer called DTS:X.
- Disc titles and "disc N of M" are read from UTF-16 disc-library files.
- The clip audit reports unlisted subtitles of a main clip that it used to hide.
- Crafted discs can no longer make label reading use excessive time or memory through repeated titles, huge names, or very many jars, playlists or play items.
- A Stop now ends the scan of an image at the next read instead of near the end.
- A Stop while a folder copy is still reading the disc's file system is reported as a Stop, not an error.
- Extracting a disc's files no longer fails as a whole when a file's entry hangs the drive after it was listed: that file is counted lost and the rest is copied.
- The layer break of a dual-layer DVD is reported even when the drive does not tell the disc's size.
- HD DVD: a featurette is no longer joined to the main film.
- HD DVD: tracks are found when the source returns less than was asked for, and a navigation file without a clip table is logged.
- HD DVD: a crafted playlist can no longer stall a scan with huge numbers of attributes or namespaces.
- Blu-ray: a wrong "forced" label is cleared in every playlist that shows the clip, also when the clip was first read only briefly or failed to read.
- Blu-ray: a crafted disc can no longer make the disc-title search read without limit.
- DVD: a damaged cell shared by many titles is tried twice, not once per title, when looking for forced subtitles, and a key search that could not read is tried again instead of being remembered as "not forced".
- DVD: interleaved units that overlap are cut where the next begins, so a crafted disc cannot list the same sectors over and over.
- Linux: closing a wedged drive that was opened by its `/dev/srN` node no longer holds the program up.
- macOS: a drive that is being reopened after a fault is no longer reported as empty.
- A disc changed while an unlocked drive was off the bus is now noticed at the next read.
- A disc change that the drive reports to a status or feature query is no longer lost; the next read reports it.
- The log now says when a drive left the bus and was opened again, and that a disc changed meanwhile may go unnoticed.
- Linux: in a container that maps drives under other names, each drive is listed with its own device node.
- Drives without media events: a loaded disc that is not spun up is reported as present, and a cleaning cartridge as no disc.
- Linux: a command the kernel does not permit is reported as a permission error, not as a lost drive.
- Windows: a drive that another program has locked is reported as locked, not as a lost drive.
- macOS: a drive unplugged while it is being opened is reported as not found, not as locked.
- macOS: a command whose setup fails is no longer sent to the drive.
- Linux: second tries at damaged sectors make the system read far fewer of the sectors around them.
- Folder copies: a second copy started into the same empty folder is refused instead of mixing two discs.
- Folder copies: a forced re-run counts the space it gets back from the files it replaces, so it no longer stops with "not enough space" when it would fit.
- Folder copies work on volumes that do not state their size.
- Folder copies: a file that fails at the very end (full disk, quota, name clash) no longer leaves its `.partial` behind, and a stopped copy gives back the disk space it had reserved.
- Folder copies: a temporary file left by a stopped run is reused by the next one.
- A Stop no longer waits for a destination folder that has stopped answering.
- Extracting no longer refuses for lack of space because of a file that cannot be copied anyway.
- macOS: a finished ISO image is no longer deleted when its folder is on a volume without full-sync support.
- macOS: two outputs in one program whose names differ only by case no longer write one file on a network share.
- Linux: a write error is no longer lost where the kernel refuses `sync_file_range`, or when a flush is tried again after it timed out.
- A mux whose output is its own input file, also through a link or another letter case, is refused (E9002) instead of destroying the input.
- `undelivered_streams` now names a secondary video track whose decoder configuration came too late for the output, a track whose late configuration the output could not take, and a track whose configuration changed partway through.
- DVD: a damaged navigation packet no longer pulls the rest of the title earlier in time.
- DVD: the last picture after a cell join is no longer dropped.
- Blu-ray VC-1: a picture cut short by a read gap is dropped even when its header spans two packets.
- `fvi://`, `chapters://`, `json://` and the `demux://` sidecars are flushed to the disk before the mux reports success, and a Stop ends that wait.
- `demux://`: one file that cannot be finished no longer leaves the other tracks with wrong times or the chapters unwritten.
- `demux://`: a failed start no longer leaves empty track files behind.
- `demux://`: text in a VobSub track's header can no longer add entries to the `.idx`.
- `fvi://` states the coded picture size (for example 1440x1080) for H.264 and HEVC.
- An `.m2ts` cut off inside its FMKV header fails with an error code.
- An FMKV header with very large init data stays readable: the largest is left out, with a warning.
- `mpg://` warns when a subtitle track's palette cannot be carried.
- Program streams: packets hidden behind a damaged padding packet at the end are reported.
- `SchemeInfo::by_name` accepts `disk`.
- The muxing examples in the documentation now produce a playable file.
- AACS: several short clips of one title are put together for a key request. Such a title was refused as having no key.
- HD DVD: one damaged pack no longer drops a good title key on a short title.
- DVD: when one search for a key finds none, later scrambled parts of the title are searched again. They were passed on still scrambled.
- A loose Blu-ray stream with a few bytes missing or added keeps its data past that place, and its last sectors are no longer blanked.
- UHD with forensic segments: a damaged AACS folder that may hide the segment table is named in the log.
- The key trace no longer says "no entry" for a source that knows the disc but has no segment keys for it.
- A live rip of a title whose listed length runs past the end of the disc now finishes. It went on for billions of sectors. The missing part is counted as lost.
- Opening a disc without keys reads the file list with far fewer drive commands, and a clear title of many clips is no longer sampled in hundreds of places.
- A crafted disc with very many titles and extents can no longer keep the key step busy for minutes or fill memory.
- MKV: when a Blu-ray title starts in the middle of a group of pictures, the sound before the first usable picture is kept and stays in sync, and chapters line up.
- MKV: AC-3 and MP2 tracks from `.mpg` and VOB files are written with their real channel count instead of reading as mono.
- MKV input: extra bytes after the end of a complete file (padding, an ID3 tag) no longer fail the read.
- MKV input: a file cut inside an attachment or checksum element ends with the loss counted instead of an error.
- MKV input: files that repeat the track list, or leave elements empty to mean their default, are read correctly.
- MKV input: 8 kHz PCM tracks that leave out the sample rate are no longer dropped.
- MP4 input: DTS-HD Master Audio and High Resolution tracks are recognised as such; `mpg://` leaves them out and says so, as it does from a disc.
- MP4 input: HDR signalling is found when an ICC profile comes before it.
- MP4 input: opening a crafted or damaged file uses far less memory.
- MP4: pictures smaller than their standard size (1600x900, 1440x1080) are written with their own dimensions.
- MP4: E-AC-3 audio labelled as AC-3 is written as E-AC-3.
- MP4: DTS-ES 6.1 tracks state all their channels.
- MP4: long titles with AAC or MPEG audio keep the index at the front of the file, so playback over a network starts at once.
- DVD: when the file list is damaged, packs of a missing VOB are no longer descrambled with a key that belongs to another part of the disc; packs no key can be shown to open are left scrambled and counted.
- DVD: a hidden VOB's key found while looking for another one is kept, and sectors that were never searched are no longer skipped.
- DVD: one unreadable range in an image file no longer stops the search for CSS keys.
- DVD: keying a disc with many title sets reads less.
- Blu-ray: an unreadable AACS file in an image is replaced by its copy in `/AACS/DUPLICATE/`.
- Blu-ray: a content certificate lost to zeros in an image is treated as unreadable, not as proof that the disc has no bus encryption.
- AACS: device keys whose tree position does not fit in 16 bits now work.
- UDF: a disc whose main volume descriptors lost a sector mounts from the reserve copy.
- Folder sources: a file that cannot be read is named in the log, and a folder with more directory data than the reader accepts is refused when it is opened.
- `SegmentKeyTable` no longer prints key data in its debug output.
- MPEG-2: when a damaged disc loses a GOP header, the pictures before and after it keep their own times and order, and pictures that cannot be decoded are left out and counted.
- MPEG-2: after a gap, B-pictures that depend on a lost picture are no longer kept.
- MPEG-2 and HD DVD video: a first GOP without a timestamp is placed from the next one's clock, not at zero.
- MPEG-2: a timestamp in a packet that starts among a picture's headers goes to that picture.
- H.264, HEVC and VC-1: leading pictures are no longer dropped after a picture without a timestamp, or in H.264 after a P/I field pair.
- TrueHD: audio units whose header looks like an AC-3 sync are no longer cut or discarded.
- DTS: packets without a timestamp no longer send the audio back in time.
- HD DVD: subtitles larger than one packet are reassembled.
- AAC: 7350 Hz tracks can be written as ADTS.
- Audio, subtitle and video units lost to damage now count in the run's error total, so a damaged rip is no longer reported as clean.
- New warnings for lost E-AC-3 extensions, cut DTS Express frames, full buffers, odd subtitle sizes, AAC frames with several blocks, and short E-AC-3 frames in MP4; repeated subtitle warnings are now limited.
- VC-1: a damaged header can no longer fill the track header with megabytes of data.
- A changed disc is also reported when the drive's transfer limit drops during the same read.
- Linux: a Stop during a second try on the block device ends as a Stop, not as a read error.
- A Stop while a drive reports that it lost power ends as a Stop, not as a missing drive.
- Eject works on a drive that has several reports pending, and the tray is unlocked first.
- macOS: a drive that is being read is no longer reported as missing, or as another drive, when a newly attached disk gets its old `diskN` name.
- macOS: after a failed open, a disc ejected from another drive is reported as gone at once.
- MKV: video stored at another size than its nominal one, such as 1440x1080, is written with its real size and the right display shape.
- MP4 to MKV: the exact picture size of the MP4 is kept.
- MKV: sound that plays long before a late first picture is kept (up to 64 MiB or 65,536 frames instead of 4096 frames).
- MKV input: padding after the end of the file no longer fails the read, and a second file appended to the first is reported in the log.
- MKV input: one of our own files without a channel count is read as unknown, not as mono.
- MKV input: a crafted file can no longer keep the reader busy unpacking data it then throws away.
- MP4: a track whose table of key frames is empty is no longer lost.
- MP4 input: picture-based subtitle tracks that are not read are now reported.
- FMKV: titles with more than 256 tracks or very long texts can be read back.
- FMKV: control characters in names read from a file header are escaped.
- demux: once the output drive has stopped answering, nothing more is written to it, and a Stop no longer waits for a slow drive to flush.
- demux: a Stop keeps the end and the corrected times of every track file.
- A Stop that leaves an output without its index or end is now logged.
- mpg: one damaged audio or subtitle timestamp no longer shifts the rest of the title.
- mpg: an inconsistent program stream map is no longer reported as a checksum failure.
- Program streams: packets dropped or cut short by damage now count as errors.
- Network and stdin sources: very large frames can no longer fill memory when the output is slow.
- A PCM track the output never carries is no longer reported as lost.
- Folder copies: a disc file named like the copy's own lock file is renamed instead of failing the copy, and two copies can no longer claim one folder through a deleted lock file.
- A volume without file locks no longer keeps an empty `.lock` file.
- A failed flush no longer triggers a truncate on the failing drive.
- Linux: flush progress is read from the topmost of stacked NFS mounts.
- Windows: `nul` is recognised as the null device in any case.
- A Stop during the first reads of a disc image takes effect at once.
- DVD: the drive's CSS unlock is reported only when the drive granted it.
- DVD: a damaged subtitle command no longer marks a subtitle track as forced.
- DVD: an image with no usable CSS key is searched once, not again for every title, so its scan is much faster.
- DVD and HD DVD: a scan no longer reads every extra file on the disc.
- DVD folders: when a VOB part is cut short, the parts after it are still read at the right place.
- Blu-ray: a correct "forced" subtitle label is no longer removed when a clip appears in several playlists, and a wrong one is removed more reliably.
- Blu-ray: an empty 3D file no longer hides the normal video file of the same clip.
- Blu-ray: a crafted disc with thousands of huge playlists can no longer keep a scan busy for hours.
- Progress: the largest gap and the damage list follow the movie, not damage in menus and extras.
- Images on a failing disk: a read error at the volume's first anchor no longer stops the scan when a backup anchor is readable.
- Small disc files are read even when a sector behind their end is damaged.
- Live scans read a Blu-ray's file tables once, not twice, and no longer load the start of a disc whose tables lie elsewhere.
- A blank AACS key block no longer costs up to 124 MiB of extra reads and 64 MiB of memory.
- Folders: an image opened as `.` is named after its folder, a file that cannot be opened is warned about once, and the entry limit holds over all folder levels.
- Library: a codec's display name, such as `AC-3`, parses back to the codec.
- HD DVD: when the first seconds of video carry no timestamp, they are placed right before the first picture that does, not at the start of the title.
- PCM: when a 16-bit track turns to 24-bit, the lost precision is logged, and the end report shows how many packets were kept.
- DTS-HD: a damaged extension shortly before a gap or the end is counted as damage.
- DTS Express: one frame with a damaged size no longer swallows the good frames after it.
- Dolby Digital: after a gap, or a start in the middle of a frame, the sound is no longer one frame late.
- AAC and MP2: damage after a gap without timestamps is counted, and crafted timestamps can no longer inflate the count of lost frames.
- AAC: packets stored before the first frame header are reported in the log.
- TrueHD: damaged restart points behind a gap are counted as lost, and a crafted stream can no longer exhaust memory.
- DVD and HD DVD subtitles: a subtitle cut short by damage is left out and counted as lost; before, it was written and could spoil the next one.
- Blu-ray: a subtitle over the size limit is left out and counted as lost.
- MPEG-2: a crafted or damaged sequence header can no longer bloat the track header or flood the log.
- One oversized audio packet no longer keeps its memory until the end of the title.
- A secondary DTS Express track is named "DTS Express" on every Blu-ray, not "DTS-HD High Resolution".
- Deluxe menus: an "off" audio entry no longer makes the subtitle labels (SDH, forced) disappear.
- Deluxe menus: an empty field in a language or purpose table no longer shifts every label after it by one.
- Deluxe labels are no longer rated fully reliable when a menu jar could not be read, and the log says so.
- A menu jar that cannot be opened and a disc title file that is too large are now named in the log.
- A crafted Blu-ray can no longer make the label scan read the same large file thousands of times, or use hundreds of MB for one menu class or jar.
- Scanning a Blu-ray reads its menu jars from the drive less often.
- The main feature is found from a menu manifest in more cases when another menu jar is damaged.
- A DVD that also carries an AACS folder is ripped as the CSS disc it is, instead of being refused for a missing AACS key.
- Scrambled packs in a DVD title that no key opens are counted as lost, and blanked where a check shows they are encrypted, instead of being written scrambled and unreported. A few of them no longer end the title.
- On an AACS 2.1 disc whose damaged AACS folder hides the forensic segment table, units the unit key does not open are blanked and counted instead of being written as garbage.
- On a Blu-ray whose file list is damaged, clips recorded in several pieces are decrypted whole instead of being blanked as damage after the first piece.
- Stop works during the filesystem and key reads at the start of a rip from an image or folder, and one sector that hangs the drive in those reads no longer ends the rip.
- A device key recovered from one disc works on every disc it opens.
- Lost units at the end of a disc are counted once.
- `mpg://`: several damaged audio timestamps in a row, or one on the first audio frame, no longer shift or zero the times of the rest of the film.
- `mpg://`: a subtitle with a damaged timestamp no longer delays the next one; it is left out and counted in the log.
- `mpg://`: a crafted file can no longer make the muxer hold gigabytes of frames with far timestamps.
- MP4 input: a file that was cut short is read up to the cut, and the missing samples are counted, instead of failing.
- MP4 input: a read error while the audio format is identified is reported.
- `demux://`: chapter times of a Blu-ray title match the exported video when its first picture is not at the start of the title.
- MP4 output: audio tracks are marked as alternatives of one another.
- MP4 output: 1080- and 2160-line video stored as 1088 or 2176 lines is declared with its real height also when the source states a display shape.
- Blu-ray and M2TS: a last picture cut off by damage at the end of the title is left out instead of written broken.
- Blu-ray and M2TS: a complete picture just before a damaged spot is no longer dropped when it ends with two filler bytes.
- DVD and HD DVD subtitles: a subtitle with a damaged length is left out and counted instead of written cut off, and one whose length field is split across packets is kept.
- MPEG-2: a frame-rate change before the first timestamp no longer makes the picture times step back.
- Dolby Digital: a damaged spot one or two bytes into a frame no longer delays the next frame by 32 ms or counts an extra loss (48 and 32 kHz).
- MLP audio: a header bit that only TrueHD uses no longer makes good MLP units look damaged or hides damaged ones.
- MPG, VOB and EVO: packets hidden behind a header with a damaged length are counted and logged.
- Video data given up because no picture start was found, or because a picture passed the size limit, now counts as an error.
- A crafted MPEG-2 stream with millions of tiny pictures in one packet can no longer exhaust memory.
- DTS Express secondary tracks named by the disc's menu show their channels too ("DTS Express 2.0").
- Deluxe labels are no longer rated fully reliable when part of another menu jar could not be read.
- A crafted Blu-ray can no longer keep the label scan reading for hours through many copies of a damaged menu file.
- A crafted menu jar can no longer make the label scan use gigabytes of memory or run for hours.
- dbp labels are no longer rated fully reliable when a menu jar or a class in one could not be read.
- An encrypted disc with no key source configured is refused after a few reads instead of after sampling every stream file.
- Discs that declare more than 256 CPS units can use all the keys a source returns.
- A crafted disc with very long extent, clip or segment lists no longer slows key acquisition down.
- Key samples and the folder encryption check follow each clip's own unit grid, also after a clip of an odd length.
- The tray is locked even when the drive first reports a reset or a changed disc.
- When a drive never gets ready, the log says what it last answered.
- Key status no longer counts keyed files as unproven on AACS 2.1 discs whose segment table is unreadable.
- macOS: a drive held by this process keeps answering to its disk name after it was reopened.
- A folder-copy name collision reports the file name as it is spelled.
- An MKV with no colour information is no longer labelled BT.709 when remuxed; the colour is left unspecified.
- WMV3 video from an MKV is left out of M2TS output and reported, and reported when demuxed, instead of being passed off as playable.
- Debug logging no longer doubles the reported loss on a DVD with unreadable scrambled packs.
- A warning is logged when an MKV header has to be written before any video arrived.
- An MKV cut off before its first frame is reported as a damaged file instead of being skipped as an empty title.
- One damaged block group in an MKV costs only that group, counted as lost; the rest of the file is read. If the damage leaves no sure place to go on from, the file is still refused.
- One MKV block with a bad lacing header costs only that block, counted as lost; the rest of the file is read. If the damage leaves no sure place to go on from, the file is still refused.
- An MKV whose title, track or chapter names are not UTF-8 opens; those names are left out.
- Control characters in MKV titles, track names and chapter names are escaped, so a tab or line break in one shows as visible text.
- flate2 1.1.10 or later is required, so a compressed frame that is cut short is always refused and counted.
- DTS Express tracks keep their type, and DTS-HD tracks with a regional label ("(US) DTS-HD Master Audio 5.1") theirs, when an MKV is read back.
- Writing an FMKV header with many large codec configurations is faster.
- A crafted MKV can no longer make the reader inflate unlimited data that yields almost nothing.
- A whole-disc DVD copy no longer stops over a few damaged or stray scrambled packs: they are counted as lost and the copy goes on.
- A damaged pack no longer costs a DVD file its key, neither its own nor one shared with its title set.
- A DVD title whose key is found goes on past a damaged stretch instead of ending with E7023.
- Clear DVD packs with stray scramble bits are no longer garbled after a damaged pack.
- A whole-disc DVD copy reads less twice while it looks for a key.
- Blanked units near a gap at the end of a disc are counted once.
- A disc whose unit key file is blank in every copy now has that recorded as the cause (E7031 in `Disc::aacs_error`).
- Crafted discs can no longer stall the scan with shared descriptor chains or oversized HD DVD title key files.
- Forced subtitles: a correct "forced" label is no longer cleared when another playlist adds a track to the same clip, and a track listed twice or read twice is counted once.
- Scanning a disc with many near-identical playlists no longer reads the same clips again for each one, and uses bounded memory.
- Blu-ray: a 3D clip with an empty interleaved file and an unreadable normal one is reported as unreadable, not as empty; an empty clip no longer adds to the title size.
- Blu-ray: no episode list is claimed when the playlist folder itself is damaged.
- HD DVD: blank (lost) areas no longer make an encrypted disc look decrypted.
- HD DVD: bitmap subtitle streams that are not copied are now named in the log.
- A drive that hangs on one filesystem sector no longer fails the scan as a lost drive; the backup anchor is used when the first one hangs.
- A DVD that carries an AACS folder is shown and ripped as the DVD it is.
- `UdfFs::metadata_sector_ranges` now covers the folders of discs without a metadata partition (DVD).
- DVD folders: a VOB part cut by 32 sectors or fewer no longer shifts the next part, and a part of which nothing can be read is an error instead of a guess.
- Blu-ray main title: menu programs that check which playlist just played, or compare the language the other way round, are followed correctly.
- Folder copies: a file whose source fails midway no longer leaves its `.partial` behind.
- Blu-ray: the disc title is found when its file states it as `title`, or with another or no namespace prefix. The volume name was shown instead.
- Labels (Deluxe): a stream list stored out of order is read in its own order.
- Labels (Pixelogic): the feature's stream list is found in a project file with very many strings. No labels, or those of a menu list, were used.
- Labels (Warner CTRM): a stream type the parser does not know is named in the log.
- Main feature: when a jar's own playlist manifest cannot be read, the feature is no longer guessed from the menu's code.
- Clip audit: files that a damaged folder list may hide are no longer reported as missing.
- A Blu-ray or UHD whose key file cannot be read no longer yields encrypted video as if it were good: a title stops with the missing-key error, and a copy blanks and counts what it cannot open.
- A UHD disc with a damaged forensic segment table is no longer refused as a whole; the parts that cannot be opened are blanked and counted.
- Damaged forensic samples are no longer mistaken for a wrong key.
- When the key service is down, a rip that needs forensic keys now says so instead of reporting a missing key.
- The read speed is set even when the drive first reports a disc change.
- On older macOS FAT drives, extracting over a folder with empty files no longer fails with a name collision.
- Saving to NFS no longer times out early when a mount point has unusual characters in its name.
- A decrypted folder whose main title could only be partly checked now logs a warning.
- A stopped rip that leaves extra disk space reserved now logs a warning.
- DVD: when a cell entry in a title set's IFO is damaged, the title is now taken from the backup copy instead of losing that part of the film without a word.
- DVD: a disc whose title table is overwritten with garbage is now listed from its backup table.
- DVD: when a title's chapter list in the IFO cannot be read, the backup copy is now tried, and the log says so when neither reads.
- DVD: forced-subtitle detection no longer skips episodes because a play-all title over them was sampled first.
- DVD images: when most of the sampled content cannot be read, the scan now reports the read error even if a few packs look scrambled.
- Blu-ray: a wrong "forced" subtitle label is now corrected when a later playlist reads the same clip more fully.
- Blu-ray: menu programs that check which title or playlist called them now lead to the right main title.
- Blu-ray: one sector that hangs the drive no longer stops an MKV rip while it works out what to read.
- On a live scan, sectors that hang the drive no longer each cost two timeouts.
- Crafted discs with huge subtitle, folder or blank-video lists no longer make a scan or its read plan run away.
- Folder copies: damage past the end of a file is no longer counted as lost bytes, and files with many small unrecorded parts copy much faster.
- A file whose data on the disc is shorter than its stated size is now reported in the log.
- The list of metadata sectors now holds everything a copy needs to mount, and a drive that goes away gives an error instead of a short list.
- A title whose playlist shows less than half of its clip files is no longer refused (E9069) after a complete write.
- Pictures dropped because of a damaged timestamp are reported as damage, not only as playlist trims.
- A clip that a playlist shows again, which is read only once, now counts as a loss in the result.
- Overlapping clips: a picture near the next clip's start no longer moves the video to that clip too early.
- MKV: the channel count of E-AC-3 tracks comes from the audio itself.
- MKV: the blocks of 3D video state their duration, as the specification asks.
- MKV without video: sound before the first subtitle, or beside a silent first track, is kept.
- MKV: a video track of unknown size is reported.
- MKV input: DTS-HD tracks from other tools are recognised as DTS-HD, and so are left out of `mpg://` and reported.
- MKV input: a PCM track without a bit depth that starts late is kept in more cases.
- MKV input: an unreadable language tag gives "und" instead of English.
- MKV input: the warning about laced blocks without durations appears once per file.
- MP4: a picture that really has 1088 lines keeps them and its shape.
- MP4 input: an oversized codec configuration is left out instead of using a lot of memory.
- MPG: one damaged timestamp at the start no longer closes the start-up window early or puts a long gap before the title.
- An input file whose name is not valid UTF-8 can no longer be overwritten by its own output.
- DVD: packs the title's CSS key does not open are blanked and counted as lost, not written as noise. In a whole-disc copy they stay scrambled and are counted. Clear packs with stray scramble bits are no longer garbled.
- Extracting a folder from an image on a failing disk no longer stops at the first bad spot. It is zero-filled and counted; only 64 MiB in a row without a good read ends the copy.
- HD DVD: a damaged navigation pack that is not zero-filled no longer lets the packs after it be decrypted with the wrong key data. They are checked, and blanked and counted when they do not open.
- HD DVD: the log says when packs after a damaged spot could not be checked.
- HD DVD without a key: ciphertext read one sector at a time after a read error is blanked, counted and refused (E7022), not muxed.
- An encrypted HD DVD `.evo` opened as a file or stream is refused for its missing AACS key (E7022), not for a CSS key (E7023).
- DVD whole-disc copy: scrambled packs ahead of proven ciphertext are counted as lost also when damage cut the key search short.
- DVD: when packs of a VOB missing from the file list find no key, the log says whether the search missed unreadable sectors.
- HD DVD: an oversized title key file can no longer be read through a second directory entry of the same name.
- DVD PCM audio: when the disc's tables give the wrong channel count or sample rate, the track is now labelled from the audio itself instead of playing as noise.
- DVD PCM audio: packets with another channel count or rate than the track are left out and counted, no longer written as noise.
- DVD and program streams: a packet with a damaged length no longer puts other packets' bytes into the video or audio; the packets it hid are recovered where possible, and the damage is counted.
- DTS-HD: a damaged core frame is no longer attached to the frame before it; it is left out and counted.
- DTS: long damaged stretches are counted in full.
- TrueHD: audio resumes at the next restart point after damage in more cases, frames overwritten with zeros are noticed, and a cut-off restart frame is no longer written.
- MP2, MP3 and AAC: a title that starts in the middle of a frame no longer begins with a junk frame or the wrong audio settings.
- Blu-ray: a last picture cut off by unreadable sectors at the end of a title is left out.
- DVD subtitles and PCM: data from before and after a cut in the title is no longer joined when the cut falls on an empty packet. MPEG audio and AAC no longer count a false loss after such a gap.
- PGS subtitles: an oversized subtitle is left out and counted wherever its data starts.
- Crafted files can no longer use excessive memory or time through tiny keyframes, huge parameter sets, or floods of tiny AC-3 or MP2 frames.
- The HEVC parser's warnings now appear under the same log target as the other parsers'.
- DVD and HD DVD: a damaged packet length near the end of the input no longer discards the good packets behind it.
- Blu-ray: a complete picture, sound or subtitle packet just before lost data is kept instead of dropped with it.
- DVD and HD DVD: a picture that ends in a split start code no longer takes the next pack header into the video.
- `mpg://` output: a few sound frames with one damaged early time no longer delay the start of the whole title.
- DVD LPCM: sound after a dropped damaged packet keeps the right time.
- DVD LPCM: a damaged first packet no longer turns the sound after it into noise.
- A `.m2ts` file cut in the middle of a picture no longer passes the broken picture on; the loss is reported and counted.
- H.264, HEVC and VC-1: when parameter sets cannot all be repeated at a keyframe, none is, rather than an incomplete set.
- DVD subtitles in `mpg://`: one stray byte in the stored palette no longer loses all the colours.
- A Blu-ray title is no longer dropped because one clip-info file is damaged; its size then comes from the stream file.
- Damaged ranges in a title without chapters now show their time in the movie.
- A DVD title with a damaged cell entry is no longer used as proof of the disc's episode list.
- A folder whose last file name ends in zero bytes at a sector boundary is no longer reported as damaged.
- Collecting structure files for a bug report treats a sector that hangs the drive as damage, not as a lost drive.
- The encrypted-sector map of a disc is refused when the stream folder's own list is cut short, instead of silently missing files.
- Audio and subtitle labels from Deluxe menus are no longer shifted to the wrong track when the menu's list has a gap.
- Deluxe labels that are incomplete or do not line up are rated lower and logged.
- An oversized menu manifest no longer leads to a guessed main feature.
- Crafted discs can no longer make the menu-label scan run for minutes or hold large amounts of memory.
- Log messages about DVD backup files and label parsers now say what was really checked.
- Folder copies of an AACS disc whose title-key file is unreadable: a stream file that could not be located at first is now counted as lost, not copied still encrypted and reported as good.
- HD DVD titles read without keys: packs that cannot be checked are counted as lost beside encrypted ones, and blanked where the disc says they are encrypted; where nothing can be proven the log says so.
- DVD: in a video file missing from a damaged file list, unencrypted packs with a stray encryption mark are no longer garbled.
- UHD (AACS 2.1): a damaged segment table can no longer make a forensic key pass as the disc's unit key, which blanked the whole film.
- DVD: when the drive locks the disc again during a rip, the log says so instead of showing only read damage.
- Drive queries no longer report a feature as unsupported because the drive first announced a disc change or reset.
- A loose encrypted HD DVD file is reported as needing an AACS key (E7022), not a CSS key (E7023), also when its first navigation pack comes late.
- Extract: the run's loss totals agree, and a lost file of unknown size counts as a loss.
- Live rips: one spot no key opens no longer slows the next hundreds of megabytes, and damaged HD DVD spots are re-read less.
- Sound with a codec delay is no longer late in MP4, M2TS, MPG and demuxed files.
- MKV tracks whose language carries a country, such as `fre-ca`, are recognised.
- DTS-HD in an MP4 `mp4a` track is listed as DTS-HD.
- M2TS files made from MKV or MP4 can be played from any keyframe.
- Titles with sound only keep their timing when the clock restarts at a clip join.
- An MKV damaged near its start opens, and gives the frames before the damage.
- 1920x1088 video with square pixels keeps its full height in MKV, as in MP4.
- An MP4 with one impossible sample size is ripped without that sample instead of failing.
- MP4 tracks without a codec configuration or with a cut edit list are reported as damaged.
- Damaged H.264 and HEVC access units are left out of M2TS and demuxed files and counted, not written raw.
- AAC frames too long for M2TS or ADTS are counted and reported once.
- Demuxed H.264/HEVC without parameter sets and FLAC without its header are reported as not usable.
- A damaged byte in a VobSub header no longer loses the size and palette.
- Exporting a subtitle or audio track with nothing inside the playlist's marks gives an empty file, not an error; a mostly lost one is reported.
- Video frames before the first keyframe that an MP4 leaves out are reported.
- A crafted MKV can no longer make the reader inflate data without limit.
- An oversized audio configuration in an MP4 is left out.
- A disc with an unreadable sector in one file's or folder's directory record now opens; only that file or folder is missing, and the copy says so.
- A folder list that names files which cannot be listed is now reported, and the copy is marked incomplete.
- A source folder that disappears during a copy (an unplugged or unmounted drive) now ends the copy with an error instead of filling the rest with blanks.
- An AACS key file with a blank sector inside is replaced by its whole duplicate from the same disc.
- A scratch over a Blu-ray's clip information no longer causes long repeated reads, and each clip is reported once.
- Deluxe menus: no track labels are given where a gap in the list leaves the track numbers in doubt.
- DVD copies: scrambled packs in a file the damaged list hides are now counted as lost when the disc is shown to be scrambled.
- DVD copies: a title set whose sample cannot be read can still use another set's key.
- Blu-ray Java menus: no main-title guess is made from a damaged folder list.
- Disk space reserved for an output and not given back is now reported when the file closes.
- Crafted images with many titles no longer slow down the forced-subtitle check.
- A whole-disc copy no longer stops for good at an encrypted block that a file's layout splits in two places; the block is blanked, counted and reported.
- An HD DVD whose key folder or main film's file record cannot be read is no longer taken for an unencrypted disc.
- Pictures dropped because their timestamp is damaged, and the pictures that depend on them, are now counted as lost, for every file output and also in titles of several clips. Normal trims at clip marks are not.
- mkv:// input: blocks of a later Cluster whose time is missing are left out and counted instead of getting the previous Cluster's time; a block ahead of its Cluster's time gets the right one.
- mkv:// input: a skipped element of unknown ID is now logged.
- mkv:// input with VC-1 video: frames read before a read error are now delivered before the error.
- mkv:// output: a sound or video track whose every frame was left out is named and listed in `undelivered_streams`.
- mkv:// output: a TrueHD unit that cannot be decoded alone is no longer marked as an entry point when a remux stores it with a duration.
- m2ts:// output: a damaged first keyframe no longer lets the undecodable pictures behind it into the file; they are counted.
- m2ts:// input: a loose file cut on a packet boundary inside a packet of stated length is reported as cut, and the half picture is left out.
- mpg:// and m2ts:// output: the number of video frames left out before the first keyframe is logged.
- mpg:// input: damaged packs in the first 4 MiB are no longer counted twice.
- mp4:// input: 3.0 and 3.1 sound is no longer named 2.1 and 4.0.
- DVD LPCM: a damaged first packet no longer turns the whole track into noise.
- Blu-ray: a clip with no data, or with empty marks, no longer stops the title's other clips from being trimmed to their marks and placed exactly; such a title used to be written untrimmed.
- Crafted DTS and AAC/MPEG audio can no longer cause very large memory use or very slow parsing.
- Blu-ray: a picture with a damaged early timestamp no longer leaves broken pictures behind it until the next keyframe.
- MKV: when more than the first 3 seconds of a Blu-ray title cannot be read, chapters stay in step with the picture and the gap is shown.
- MKV: sound with a missing or damaged first timestamp no longer makes the file start hours early.
- M2TS, demux and MP4: a video picture that is zero-filled or too damaged to hold any whole unit is left out and counted, together with the pictures that depend on a lost keyframe.
- MP4: the damaged end of a video picture is no longer stored as if it were good.
- demux: a video track left empty by the clip marks is reported.
- MP4 input: a track that is listed but not read, such as uncompressed (PCM) sound, is reported as not delivered.
- MP4 input: damage that hides the HDR, colour or Dolby Vision data of a video track is counted.
- Network: a sender that is killed in the middle of a title no longer looks like a complete one.
- 3D MKV input: the 2D output no longer claims to be 3D.
- DVD PCM: a damaged track can no longer use up memory.
- DTS: sound lost at the buffer limit is counted.
- MKV input: a crafted file can no longer expand without limit through stripped headers.
- An encrypted disc whose damaged root folder hides its AACS folder is no longer copied as if it were clear.
- HD DVD: a main feature that is damaged or missing from the file list is now looked for and checked before a disc is called unencrypted.
- HD DVD: a feature whose size could not be read at first is no longer ranked last.
- HD DVD: a lost navigation pack no longer makes a correct key look wrong.
- A Unit Key file that lost its last sector is replaced by the disc's own duplicate.
- DVD: a badly damaged VOB no longer refuses the whole disc; scrambled packs left in it are counted.
- DVD: packs left scrambled in VOBs the file list hides are counted in more cases.
- DVD: a damaged title time is replaced by the sum of its cells, and a bad IFO or BUP is logged with its cause.
- Blu-ray: every playlist dropped for a missing clip is named in the log, and play items that end before they start are reported.
- One bad sector in a menu picture no longer loses every track label of the disc.
- Deluxe labels: titles whose lists disagree, or a damaged jar folder, no longer give a high-confidence label.
- A damaged block of folder entries costs those folders, not the whole disc.
- Small files whose entry failed to read once are included in the metadata ranges again.
- FMTS: reused keys that do not cover the disc's segment table are no longer used; the key sources are asked again.
- A clear unit with a stale encryption flag, split between two extents, is kept in an image copy.
- Crafted discs can no longer use excessive time, memory or log space through jars, names or segment tables.
- Separate track files: the DELAY in an audio file's name no longer counts a frame that was left out.
- DTS: sound after a buffer overflow keeps its right time.
- DTS: a crafted end of a stream can no longer keep the program busy.
- H.264: after a damaged keyframe stored as two fields, pictures that need the lost one are no longer written.
- HEVC: a damaged time on the keyframe after a lost one no longer costs the pictures up to the next keyframe.
- MKV: a title without video whose opening is lost keeps its times in step with the chapters. In a subtitle-only file this also holds when the first subtitle comes more than 3 seconds in; it was written at 0.
- MP4: DTS tracks with an unusual speaker layout are declared correctly.
- MP4: DTS 96/24 tracks are declared as 96 kHz.
- MP4: DTS-HD tracks declare their real average bit rate, not that of the core.
- MP4: a Dolby Digital Plus track marked on the disc as commentary or for the hearing impaired keeps that mark.
- MP4: a text subtitle that is left out is no longer called a bitmap subtitle.
- MPG: a sound or video track that the clip marks left empty is reported.
- MKV and M2TS: a title with no track the format can hold no longer empties the file already there.
- AACS discs read over a host certificate: a Stop, a lost drive or a drive reset during a resumed read is reported, no longer hidden behind possibly garbled sectors.
- DVD images: when most of the sample cannot be read, the whole image is no longer refused for a missing key; each title is tried on its own.
- DVD: the log says when a title without a key is damaged rather than empty.
- DVD copies with a damaged file list: scrambled packs that no key opens are counted as lost in more cases.
- HD DVD: a damaged key file, MKB or certificate is read from the disc's `_BAK` folder.
- HD DVD: the log says when a key file is lost and another playlist's is used in its place.
- HD DVD: a damaged encrypted disc is no longer taken for a decrypted one when the feature's first windows are unreadable or its file has a hole.
- Blu-ray: a unit key file that lost the part with its keys is reported as damaged (E7031). Keys proven on the content still open the disc.
- Blu-ray: the main feature is no longer guessed from menu code when the disc's own manifest may be lost, or a damaged playlist may be longer than the one that would be picked.
- Blu-ray: a menu manifest that names the feature but lists no languages is now used to pick the main title.
- Criterion discs: track labels are no longer given with high confidence when a damaged folder may hide their number map.
- The log says when a menu class that may hold the track labels could not be read.
- A crafted menu jar read in place can no longer use hundreds of MB of memory.
- A drive that dies at the start of a scan ends it at once, not after a timeout for every file.
- **TrueHD.** The timestamps of AC-3 packets between the TrueHD ones no longer shift the sound. One wrong, late timestamp no longer leaves the sound late for the rest of the title, and after damage in a stream with few timestamps it returns to its right time. Unusual padding no longer costs good sound. Sound before the first point where a decoder can start is left out, and more kinds of lost sound are reported.
- **Damage in a Blu-ray stream or `.m2ts` file is counted and logged, also when it was in the file before.** Packets lost or cut by it were left out without a word. A file cut in the first four bytes of a packet is reported as cut, a packet with a damaged header marks the next one as following a loss, and padding packets no longer come out as track data.
- **Damage in a DVD, HD DVD or MPG file is counted when it lies between two packets.** Packets hidden by a damaged length are also found when padding or a blank sector follows them. A damaged stream map no longer hides the real video or the languages of the tracks.
- DVD: when a navigation pack cannot be read, a title that shares its area of the disc with another version no longer takes in the other version's pictures and no longer loses its own.
- DVD and HD DVD titles of several clips: the sound at the start of a clip no longer overlaps the end of the clip before it, also when the pictures of a clip come late or are missing. The last sound of a clip on a second track is no longer placed a whole clip too late.
- One damaged timestamp no longer moves the rest of a title (a picture far in the past), drops minutes of a track (a Blu-ray placed by its playlist marks alone), or makes the next seconds of sound arrive late (writing `.m2ts` and `.mpg`). Blu-ray pictures with a damaged time inside the playlist's marks are counted and reported.
- MPEG-2: when pictures are missing inside a group, the ones behind them keep their right times, and the next group no longer loses its first pictures. The frame rate extension of the sequence header is used.
- H.264 and HEVC: parameter sets that came with a picture left out go to the next one kept.
- A video track of which no picture can be decoded reports its pictures as lost, and so does a stream with more than 2 MiB before its first picture.
- VC-1: the track header no longer claims 1920x1080 when the stream states no size.
- AAC: a false header at the start of a track no longer sets its format. Frames without content and frames of an unsupported kind are counted as lost, and a track with no usable frame is reported.
- MPEG audio and AAC: one damaged free-format header no longer joins two frames, and a packet larger than 1 MiB is kept.
- AC-3 and E-AC-3: the sound after a gap has the right time when the first packet behind it is damaged, and the channel count is right when extra substreams repeat channels of the main one.
- DTS Express frames lost at a gap are counted. A dropped packet of Blu-ray LPCM no longer shifts the sound behind it. FLAC frames without a timestamp follow the one before them.
- DVD subtitles without a timestamp are counted as lost. A Blu-ray subtitle that seems to end before it starts is shown for five seconds, not for none.
- Opening an `.m2ts` or `.mpg` file from elsewhere: channels and sample rate come from the sound itself, no longer always 5.1 at 48 kHz, and HEVC video is no longer labelled BT.709.
- Writing `.m2ts`: a damaged time of the first sound or subtitle no longer puts the whole title at zero, and crafted times cannot blow up the file. A track that lies wholly outside the clip marks is reported as missing. In 3D, pictures of the second view whose first view was lost are left out and counted. Ending the file after a failed write is an error.
- Writing `.mpg`: LPCM of 20 or 24 bits that begins with silence keeps its depth when it is read back. Sound and subtitles left out for a damaged time are counted as lost.

### Changed

- **DVD: in a whole-disc copy, packs that no key opens are blanked (zero-filled) and counted as lost, as HD DVD packs already are.** They were counted but left scrambled. The log names the file, the place and the number of packs.
- Log lines of the crates carry the crate's name as their target: `aacs` for the key derivation (was `freemkv::disc`), `css` for the cipher (was `freemkv::css`), `menus` for disc navigation (was `freemkv::scan` or `freemkv::dvdnav`), `drive` for a drive and `drive::scsi` for its commands (was `freemkv::drive` and `freemkv::scsi`), `mkv`, `mp4` and `mpeg` for these formats and `packetizer` for the frames of a stream and the time across clips (all four were `mux`), `titles` for titles, playlists, IFO files and labels (was `freemkv::disc`, `freemkv::scan`, `freemkv::mpls` or `libfreemkv::labels`) and `udf` for the file system and folders read as an image (was `freemkv::udf` or `freemkv::dirimage`). They say what failed (`error`) where they had a `code`. A log filter that names `freemkv` needs these names too, such as `titles=warn`.
- `disc::ContentFormat` may gain formats: a `match` on it outside the library needs a `_` arm.
- The methods of `UdfFs` return `udf::Error`. `libfreemkv::Error` is made from it with `?` or `Error::from`, with the code it always had. They take any `udf::SectorRead`: `dyn SectorSource`, `FileSectorSource` and `DirImage` are ones. Pass a `Drive` as `&mut dyn SectorSource`.
- The methods of `Drive`, `Halt` and `scsi` return `drive::Error` (also `scsi::Error`). `libfreemkv::Error` is made from it with `?` or `Error::from`, with the code it always had. Its text is a sentence, not the code.
- `Drive::init` takes the unlock to run. Call `init_drive`, which runs the one it always ran.
- `aacs::variant::{derive_media_key_variant, media_key_variant_from_kp}` take the key correction data as a last argument (`&[0; 16]` is what they used), as the library holds none.
- `MediaKeyVariantError` and `MkbClassError` have no `code()`: use `aacs::variant_error_code` and `aacs::mkb_class_error_code`. Their text is a sentence, not the code.
- `HostCert` wipes its private keys when it is dropped. So its fields can no longer be moved out of it: clone them, or borrow.
- `keysources`:
  - **`OnlineSource` speaks version 1 of the key service protocol, and no other.** It tells the service which disc it has, sends what the service then asks for, and nothing else, and asks for the keys. The configured URL is the base address of the service. One that ends in `/decode`, as before, works on without a change; one with a `?` or `#` is refused.
  - **A token that the key service does not accept is reported as that (E7029), also when the service answers 404.** A 404 to the request for the keys means that the service has no key for the disc. The test request after a 404 is gone.
  - A key service may answer with Unit Keys only. A VUK in the local `keydb.cfg` still works.
  - The title of the disc is no longer sent to the key service.
  - HTTP 422 from a key service now means that the URL is wrong (E7041).
  - Saving a keydb to a folder that does not answer fails after 4.5 minutes, also on a network folder, where it was 60 seconds without progress.
  - The log of the key sources says in words why a request failed. The number (E7028 to E7041) is in the message that the program shows.
  - **For programs that use this crate: it no longer needs libfreemkv, only its crate `aacs`.** `KeySource` and `ResolveCtx` are traits of this crate, in the module `source`, with an error of its own, `Error`. They were libfreemkv's. `KeydbSource::save` is `write`, and `OnlineSource::test_connection` is `check_service`.

### Removed

- `Drive::{claimed_by, has_profile, platform_name}`: a drive does not know the unlockers any more. Ask `claimed_by(&drive.drive_id)` and `Drive::unlocked_by`.
- Functions nothing calls: `scsi::get_config_010c` (`DriveId::from_drive` keeps the reply in `raw_gc_010c`), `PassProgress::{good_pct, bad_pct, pending_pct}` (divide the byte counters by `bytes_total_disc`), `Heartbeat::tick_cpu`, `Disc::capacity_gb` (use `capacity_bytes`), `VideoStream::label_str` and `AudioStream::label_str` (use `label`), `AacsKeyMap::key_idx_for` (use `entry_for`), and the deprecated `css::crack_key`, `Drive::is_ready` (use `unlocked_by().is_some()`) and `Drive::has_unlocker` (use `claimed_by().is_some()`).
- AACS and CSS items nothing calls: `aacs::{host_certs, index_select}`, `aacs::PATH_MKB_RW`, `aacs::content::ts_packet_total`, `aacs::derive::probe::{mkb_subdiff, mkb_cvalues, mkb_record_body}`, `aacs::inf::{read_mkb_from_drive, read_mkb_pack}`, `ContentCert::cc_id`, `aacs::mkb::{mkb_find_subdiff_records, mkb_find_cvalues, mkb_is_uhd}`, `aacs::segment::{fmts_key_ranges, segment_for_unit, lba_byte_offset}` and the `Segment` range helpers, `SegmentKeyTable::record_payload`, `UnitKey::is_default_index`, `aacs::types::DiscEntry`, `css::{crack_key_outcome, has_scramble_flag_bits}`, `css::keyless::recover_title_key`. `decrypt::decrypt_sectors_in_content` is `decrypt_sectors`, which no longer takes the unit key index it ignored.
- The image writer and block sinks nothing calls: `write_image`, `io::image_writer`, `io::block_sink` (`BlockSink`, `IsoSink`, `NullBlockSink`, `open_block_sink`) and `io::open_tree_sink`. `freemkv_engine::copy` writes an image and `Disc::extract_tree` a folder. `io::{null_device, is_null_device}` stay.
- `PrefetchedSectorSource`, which nothing used since the mux demuxes on its read thread, and `ExtentWalk::total_sectors`.
- Public items no program uses: `PesSink::info` and the title argument of `NullStream` (now a unit struct), `NetworkStream::{listen, listen_with_halt, accept_from, accept_from_with_halt}` and `StdioStream::input` (use `input()`), `Source::{session_mut, into_session, into_image, reader_mut}`, the deprecated `Mp4SkipReason` and `Mp4FitReport`, `Disc::{read_aacs_inputs_from_dir, read_aacs_inputs_from_drive, stream_content_ranges}`, `AacsState::uk_ro_bytes` (use `uk_ro`), `Drive::{set_bus_content_ranges, unlocker_name, is_unlocked, enable_recovered_error_reporting}`, `BusMap::{from_files, from_ranges, covered_ranges}`, `Error::is_marginal_read`, `ScsiSense::{is_marginal, is_medium_error, is_data_protect, is_aborted_command}` (compare `sense_key`), `DriveHolder::{role, is_finished}`, `DriveId::match_key`, `KeyEvidence::{scope, media}`, `DirImage::data_bytes`, `decrypt_sectors` and `css::descramble_region` (the crate `css` has it, without a result).
- `labels::clpi_audit`, a check of clip information against the playlists that no program uses, and `labels::analyze` in normal builds: it needs the feature `test-util` now.
- The setting for the number of decrypt threads: `set_decrypt_threads`, `decrypt_threads`, `decrypt::MAX_THREADS` and the environment variable `FREEMKV_THREADS`. Every disc is decrypted on one thread, as more threads cost CPU and did not make a rip faster, so the setting did nothing for a rip. The search for a device key uses all cores, at most eight, as it did without a setting. Remove the calls; the variable is ignored.
- `labels::DiscMetadata`, with the field of `labels::analyze` that held it, and `diag::fps_str` (`FrameRate` has the same text, and `unknown`).
- From `keysources`:
  - What no program used: `MultiSource` (`KeyRing` of freemkv-engine asks a list of sources in order), `keydb_search_paths`, `check_keyserver_url` and `KeyserverUrlFault` (`KeyserverUrlRejection::is_temporary` tells the two apart), the method `KeydbSource::host_certs()` without an argument (the one of the `KeySource` trait stays), the accessors `find_vuk`, `get_vid`, `get_uk`, `get_uks`, `iter_disc_entries`, `host_certs` and `host_certs_ranked` of `KeyDb` (`find_disc` and its public fields have all of it), and the re-exports `MIN_SAMPLE_UNITS` and `DiscInputs`.

## [1.8.15] — 2026-12-30

### Added

- `KeySource::host_certs_with_halt` and `aacs::host_certs::collect_host_certs_with_halt`: reading host certificates under a Stop. The default calls `host_certs`.
- The log names the firmware revision and date of a drive that is opened.

### Fixed

- **DVD: both versions of an episode list all their tracks.** Some discs hold each episode twice, one version per language, on the same video, and mark in each only that version's audio and subtitles. The tracks the other version marks are stored there too and are now listed after the title's own; `TitleSelectionEvidence::unlisted` names their PIDs (freemkv#127).
- **A slow external drive no longer fails a finished write with E9056.** One flush call may now take 4.5 minutes on a local drive; no system reports progress inside it, and a USB drive emptying its cache can need more than the 60 s it had. A network folder keeps the 60 s.
- **Blu-ray subtitles are no longer shown late.** A PGS subtitle was held until the next one arrived, to learn its length, so it stood in the file seconds after its video. A player that reads little ahead got it too late. It is now written as soon as it is complete, and an MKV gets the length filled in afterwards. The timestamps were right all along, so `ffmpeg -i old.mkv -map 0 -c copy new.mkv` repairs an existing file.
- **MKV: the Segment size is written when the file is finished.** It was left at "unknown", which makes mkvmerge hang.
- **HD DVD: a video file stored in several places on the disc is decrypted correctly.** The first packs of a later part could be opened with another file's key information and come out as garbage, with no error.
- **HD DVD: video after an unreadable hole is no longer written as garbage** when the packs around it show that the key information changed in the hole. It is blanked and counted as damage.
- A Stop while a key source reads its host certificates ends the scan as stopped, not as "no host certificate".

## [1.8.14] — 2026-12-28

### Added

- **A key service that fails says how.** Seven new error codes split E7028: the URL cannot be used (E7035), the token cannot be sent (E7036), the host does not resolve (E7037), the secure connection fails (E7038), no answer in time (E7039), the service answers with an error (E7040) and an unreadable reply (E7041). E7028 is left for a connection that is refused or dropped. `KEY_SERVICE_FAILURES`, `is_key_service_failure`, `key_service_may_recover` and `Error::key_service_failure` classify them.
- The log says which key source failed, with its error code, on every retry and when it is given up.

### Fixed

- **A wrong key in the keydb no longer ends an HD DVD's lookup.** Title Keys that do not open the disc were refused at once (E7013); the next key source, such as the online one, is now asked.
- When the keydb's key opens nothing on a one-unit Blu-ray and the online source then fails, the refusal names that failure instead of a wrong key (E7013).
- **The online key source is asked on a disc with read errors.** On a disc that declares one CPS unit, when damage left fewer than 8 encrypted samples of the main title, a keydb miss was reported as "no key" (E7022) and the online source was never asked. The disc is now sampled unit by unit first.
- **HD DVD: fewer readable packs are lost next to damage.** A read that starts inside a video unit could blank packs whose key information was readable just before it, and a Stop or a lost drive at that moment was counted as disc damage.
- **HD DVD: packs after an unreadable hole** are no longer always decrypted with the key information from before it. Those that can be checked and do not open are blanked and counted.
- HD DVD: with several Title Key Files, the one that belongs to the playlist in use is read.
- A command lost during the drive handshake is reported as a missing bus key (E7025), not as a rejected host certificate (E7015).
- An unreadable MKB is logged as a warning, and the backup copy of the content certificate is used when the first cannot be read.
- **HD DVD Title Keys from several sources are combined.** The first source that opened anything was final. A Title Key the content names and no source holds is now refused before the rip (E7022), and keys are checked on the titles being ripped, not only on the main title.
- **A damaged spot no longer refuses a disc whose key is held.** On a disc with several CPS units one garbled unit per file was enough; the file's next units now decide.
- **Whole-disc copies no longer crawl on a file no key opens.** Each of its units cost an extra read. A copy whose first unit of a file belongs to another key still decrypts the rest.
- The online source is still asked for a disc's other files, and for the forensic keys, after it had no key for one file, and when the title-key file declares no CPS unit. A source that keeps giving the same key, or has no forensic set, is not asked over and over.
- A title in the clear is no longer refused for the main title's missing key.
- A disc too damaged to ask a key source with is refused with the read error (E6000), a drive lost during the lookup with the drive's error, and a Stop as a Stop. One sector that hangs the drive no longer ends the lookup.
- Waiting to ask a silent key service again no longer counts as an idle disc.

## [1.8.13] — 2026-12-25

### Changed

- Built against freemkv-unlock 1.8.13, whose Pioneer Renesas runtime unlock now writes its low-RAM callback pointers with verified 512-byte read-modify-write transfers wherever the drive has room for them, because some USB-SATA bridges hang on 4-byte `WRITE BUFFER` writes. Where there is no room it still uses the 4-byte ones.

### Removed

- `MkvStream::create_with_default_audio` is no longer public; set `MuxOptions::default_audio_language`.

### Fixed

- **16:9 DVDs keep the widescreen subtitles.** 1.8.12 took the letterbox subtitle stream whenever every entry of a title said widescreen stream 0, which is the usual layout of a disc with one subtitle language: the subtitles came out misplaced or empty. Stream 0 is used again, and the letterbox, pan-scan and 4:3 numbers only tell apart languages that would otherwise share it.
- **Blu-ray track labels follow the clip that carries the track.** On a playlist of several clips, a label such as "Commentary" could land on another playlist's track with the same PID, or be lost when the longest clip lists no streams.
- **An unplugged or reset drive is reported as such while keys are resolved (Linux).** A failed `ioctl` during key acquisition is again a drive error (E5000), not an unreadable part of the disc.
- **Stop works while a faulted drive is reopened (macOS).** A command sent before the drive was back could unmount the disc and retry for tens of seconds without listening to Stop. It now makes one quick attempt; the wait for the drive stays, and a Stop ends it.
- **A USB drive that resets during a rip is found again (Linux).** After a disconnect the device was reopened once, at once, by its old name: a drive that needed a second to come back, or came back as another `/dev/sg*`, stayed lost until it was opened again. The next command now waits up to 8 seconds for the drive, a Stop ends the wait, and every later command looks for it once more. The drive is found on its own port, or on another one by its serial number.
- **An unlocked drive that left the bus is not read on as if it were still unlocked (Linux, macOS).** It may have lost its power, and with it the unlock or the AACS session; what it then reads could be bus-encrypted and look good. If its settings do not show that it kept them, its reads fail as those of a lost drive (E1000) until it is initialized and the disc scanned again. A drive without an unlock or a session is read on.
- **A second identical drive is not read in place of a faulted one (Linux, macOS).** While the faulted drive was off the bus, macOS could take another drive of the same model for it, unmount its disc and read from it, and Linux could take whichever drive got the freed device number. Only the drive's own USB port (SATA port on Linux) or a serial number no other drive shares counts now, also for a drive attached during the rip; else the drive counts as lost. Two identical drives without serial numbers must not swap ports while one is away: nothing tells them apart then.
- **A timed-out read of an AACS file falls back to its duplicate again.** Since 1.8.12 one timeout under `Unit_Key_RO.inf` or the MKB skipped the copy in `/AACS/DUPLICATE` and the disc was reported as having an unreadable key file (E7031).
- **A drive that drops off the bus while a disc is scanned is a drive error.** The lost drive was taken for missing or damaged files, and the scan finished with a wrong result: too few titles or none, the wrong disc format, bus encryption, key layout or main title, or another program's sectors in an interleaved DVD title. When a read fails on the bus, the scan now asks the drive for another sector. If that fails too, the scan ends with the drive error; if the drive answers, only the sectors that hung it are damaged and the scan goes on, as before. HD DVD tracks are no longer lost to a single timeout.
- A crafted Blu-ray playlist can no longer stall a scan for minutes, and neither a crafted BD-J jar nor a playlist naming thousands of subtitle tracks can make it use gigabytes of memory.
- **MKV audio tracks state the channel count of their main content.** The count was taken from the first frame that decoded, so a short stereo bumper ahead of the feature left a 5.1 or 7.1 AC-3, DTS or TrueHD track declared as 2 channels. It is now the count most of the track's frames carry, and the layout in a generated TrueHD track name follows it.
- **VC-1 read back from MKV.** Access units without a frame start code (WVC1 from ASF sources) are reordered like the others instead of keeping their decode timestamp as presentation timestamp, and a file whose VC-1 track stalls can no longer make the reader hold gigabytes of other tracks' frames.
- **VC-1 block timestamps in MKV always rise.** The first two pictures of a title, or pictures sharing one timestamp, could be written with the same block timestamp. After a damaged timestamp far ahead, the pictures that follow are back at their own time instead of being ordered by it.
- **A requested default audio language prefers its exact code.** Asking for Cantonese (`yue`) could flag a Mandarin track, and Nynorsk a Bokmål one. The exact code now wins, a track tagged with the general language comes next, and a different specific code never matches.
- `write_image` returns an error, and leaves no empty image behind, when the system refuses its writer thread; it panicked.
- Stream labels in Bokmål, Nynorsk, Mandarin, Cantonese or a withdrawn code (`mol`, `scc`, `scr`) match a stream tagged with the general or current language code; two different specific codes still do not match each other.

## [1.8.12] — 2026-12-18

### Fixed

- **VC-1 in MKV plays in sync at its full frame rate (freemkv#123).** Matroska stores VC-1 as `V_MS/VFW/FOURCC`, whose block timestamps FFmpeg, VLC, GStreamer and mkvmerge all read as decode timestamps. freemkv wrote presentation timestamps, which go backwards at every B-picture. Players then dropped and misplaced frames. VC-1 blocks now carry the decode timestamp, derived as the M2TS and `mpg://` outputs derive theirs. Reading an MKV rebuilds the presentation timestamp of a VC-1 track from those decode timestamps (MakeMKV and mkvmerge files included); a file written by freemkv 1.8.11 or earlier reads back as before.
- **VC-1 entry points are keyframes.** A picture that opens an entry point is a random-access point (SMPTE 421M §6.2) even without a sequence header in front of it. It is now marked as a keyframe and carries the active sequence header and entry point, so seeking and resync land on it.
- **SCSI transport fault classification and USB-disconnect recovery (macOS/Linux/Windows).** On macOS, `GetSCSIServiceResponse` now distinguishes IOKit service-delivery failures (e.g. `DeviceNotPresent` = `4`) from SPC-4 SCSI statuses, and `MacScsiTransport::prepare` performs bounded, `Halt`-cancellable reopen-after-fault matching the re-enumerated drive by identity. `Drive::read` and whole-disc CSS keying now preserve dead-bus transport failures (`E4000`/`E5000`/`E1000`) instead of flattening them into `E6000` ("disc may be dirty or scratched") or grinding unplugged drives. On Linux, `ioctl(SG_IO) < 0` with `ENODEV`/`ENXIO`/`EIO` now triggers fd reopen, and both Linux and Windows guard `DataDirection::None` buffer/transfer lengths.
- **Linux drive detection without the `sg` module (libfreemkv#33) and USB quirk docs (libfreemkv#39).** Optical `/dev/sr*` drives are now listed even when the kernel `sg` module is not loaded, and `TROUBLESHOOTING.md` fixes the Linux `US_FL_IGNORE_RESIDUE` quirk flag from `:i` to `:r`.
- **Blu-ray multi-PlayItem track discovery & DVD 16:9 subtitle recovery (freemkv#122).** MPLS playlists now read every PlayItem's STN table (taking the longest PlayItem as primary and unioning extra tracks from other PlayItems) so a short intro bumper no longer hides feature audio/subtitle tracks. On 16:9 DVDs whose `SPST_CTL` leaves the `wide` ID at 0, non-zero letterbox/4:3 fallback IDs prevent extra subtitle languages from colliding and being dropped.
- **Optional default output audio language (`MuxOptions::default_audio_language`).** Callers may optionally override which primary audio track carries `FlagDefault=1` in the output MKV (`None` keeps the disc's own default).
- The locked serde_json is 1.0.157, for RUSTSEC-2026-0649, -0650 and -0659.

## [1.8.11] — 2026-11-21

### Changed

- Stream languages are held as `Lang` and clip ids as a shared `ClipId`. Generated stream labels, the episode roster, MKB and title-key data, and DVD VobSub palettes are shared instead of copied per title or stream.

### Performance

- Muxing: MKV cluster sizes are patched once at finish, and BlockGroups and SimpleBlock headers are written without scratch copies. Demux parsers work in place, and the TS and PS demuxers no longer copy payloads. Audio framers read through a cursor, and the AC-3, FLAC and TrueHD CRC checks use a table. Per-track MKV state uses slots instead of HashMaps.
- ISO muxing reads 3 MiB batches instead of 16 MiB, and image reads overlap with the previous batch's decrypt.
- Decrypt: AACS, HD DVD and CSS decrypt skip per-read allocations, build each unit key's AES schedule once per read, decrypt CBC batches from the ciphertext, and fan out across the pool only for large buffers.
- Scans read only the CLPI header, read each BD-J jar once, memoize clip extents across playlists and keep the prefetch cache as contiguous runs. Quadratic work in key pieces, title sorts and chapter times is gone.
- Wrong keys in acquisition proofs are rejected without a full decrypt.
- ISO sectors are read with one positioned read and no readahead. `write_image` overlaps reads and writes, and DirImage sectors are written once.

### Testing

- Added decrypt, end-to-end ISO read, demux, MKV write, audio framer and scan benches, plus many pinning tests.

## [1.8.10] — 2026-11-17

### Added

- Structured E9087 errors carry the stream class, requested position and available count.

### Changed

- Updated the locked rustix dependency to 1.1.6.

### Testing

- Guarded encrypted folders with no complete probe unit and MP2 frames with differing prediction modes across subband groups.

## [1.8.9] — 2026-11-11

### Added

- `Disc::layer_map` (`LayerMap`, `TrackPath`): after a live scan, the layer count the drive reports (READ DISC STRUCTURE format 00h) replaces the capacity estimate in `Disc::layers`; a DVD or HD DVD also gives its track path and layer break. Image input, or a drive that refuses or answers nothing parsable, keeps the estimate and leaves it `None`. `disc::parse_dvd_pfi` and `disc::parse_bd_di` parse the answers, and `imgburn_dvd_descriptor` writes an ImgBurn `.dvd` layer-break file (#81).

### Fixed

- An MKV's DTS `Channels` matches the stream (#82). A Blu-ray playlist leaves a DTS-HD track's count unknown, which was omitted and read as 1, and a 7.1 or 6.1 stream from M2TS kept its 5.1 core's 6. The first readable access unit now sets it: the extension substream's total channel count when present, else the core's channels, LFE and DTS-ES rear centre.
- A decrypted DVD ISO or folder copy no longer stops with `CssKeyMissing` (E7023) when a VOB's scrambled sectors carry no crib to crack, as on discs whose `VTS_xx_0.VOB` menu shares its title set's key. Each VOB file set tries, in order: its obvious key (a menu's title-set key), its own cracked key, then every other key recovered on the disc, nearest title set first. A borrowed key is used only once it verifies on the file's own scrambled sectors (decrypted padding-packet, AC-3/DTS sync word and MPEG video start-code structure the clear headers predict). Scrambled sectors no key opens refuse the copy with `WholeDiscKeyMissing` (E7032), and the file is named in the warning log; the same order applies to a scrambled pack met later in a file whose scan saw only clear sectors.
- A decrypted DVD ISO or folder copy no longer stops on a read error when the sectors sampled to key a VOB file set are mostly unreadable. The set is copied like one whose sample was clear: unreadable sectors become counted zero-filled holes and the file is named in a warning, while any scrambled pack read later is still keyed from its own sectors or a verified key, or refused with `WholeDiscKeyMissing` (E7032). A clear DVD with a damaged VOB copies again as it did in 1.8.3.
- CSS key verification no longer lets a wrong key pass on a video start code whose `00 00 01` lies in the clear bytes of the pack (only its value byte is decrypted); such a start code counts only when it lies wholly past byte 0x80. A VOB set within the sample budget is sampled whole, span by span, so a small multi-span set no longer loses the start of each later span.
- `Drive::set_speed` returns after a SET STREAMING that ends on a transport fault, and `init` skips error-recovery reporting then, so no further command goes to a drive that just faulted the bus (#75).
- GET PERFORMANCE is sent with Tolerance 10b (Data Type 10h) instead of a reserved value, so a drive that checks reserved fields no longer refuses it and the scan's read-speed log no longer reads as unsupported.
- `ExtractResult::names` reports the AACS folder rename for every decrypting reader, including a clear Blu-ray copy, which reported no folder before; the host-side rename fallback applies to it too. A raw reader still keeps the disc's names.
- A publish whose re-check open fails after the claim fallback's rename carries `Fault::SizeMismatch` with the OS error as its source, instead of a bare OS error that looked like a publish that never happened.

### Removed

- `DriveInfo::label`, `display` and `list_line`. The library ships no English, and these built a readable line with the word "rev" in it. Front ends format the line from `DriveInfo::name` and the `vendor`, `model` and `firmware` fields (freemkv keeps the 1.8.7 form, `E:  HL-DT-ST BD-RE BU40N (rev 1.04)`).

## [1.8.8] — 2026-11-01

### Fixed

- `Drive::set_speed` also sends SET STREAMING before SET CD SPEED. DVD and BD drives take their read speed from it, and many ignore SET CD SPEED for DVD media, which left video DVDs at the drive's slow default.
- A scan logs the read speed the drive reports (GET PERFORMANCE) after setting it, so a drive that stays slow is visible in the log; a drive that rejects SET STREAMING is logged as a warning.
- Decrypted DVD ISO and folder copies descramble every VOB, menus included. Each VOB file is keyed from its own sectors: `VIDEO_TS.VOB`, each `VTS_xx_0.VOB` menu and each title set's `VTS_xx_1..9.VOB` get their own CSS key. Before, `VIDEO_TS.VOB` from a live drive was copied still scrambled (players needed libdvdcss to open the ISO), and a menu VOB took its title set's key. A VOB whose scrambled sectors yield no key stops the copy with `CssKeyMissing` instead of passing them through. The DVD whole-disc content map now covers every VOB, not just the titles.

## [1.8.7] — 2026-10-31

### Added

- `DriveInfo::name`, `label`, `display` and `list_line`, the one way to name a drive: the OS name (`E:`, `/dev/srN`, `diskN`; the device path when it has none) and `VENDOR MODEL (rev FW)`, as `E:  HL-DT-ST BD-RE BU40N (rev 1.04)`, with control characters replaced. `drive_info(path)` gives the same for an already-open drive.

### Changed

- Decrypted ISO and folder copies rename the root `AACS` folder to `SCAA` instead of renaming `AACS/Unit_Key_RO.inf` to `Unit_Key_RO.bak`; every AACS file stays byte-identical to the disc. With no `AACS` folder, libaacs/libbluray (VLC) no longer treat the decrypted copy as encrypted. `plan_image_names`, `check_image_names`, `ExtractResult::names`, `DecryptedNames` and `NamesKept` keep their shape and now describe the folder: `Renamed` when the root lists `SCAA` and not `AACS`, `Kept { Collision }` when the disc already has an `SCAA` (for a folder, also a host `SCAA` this tool did not write). A copy a 1.8.6 run renamed (`AACS/Unit_Key_RO.bak`) gets the folder rename and keeps its `.bak`.
- A folder copy whose read view could not rename the folder renames it on the host; a forced re-extract replaces an earlier `SCAA` (or a 1.8.6 `AACS`) folder only when it holds nothing but this disc's AACS files. `ExtractResult::files` paths follow a host rename. `UdfFs::find_dir("/")` returns the root.

## [1.8.6] — 2026-10-29

### Added

- `whole_disc::plan_image_names` and `check_image_names`, so an ISO copy can rename `Unit_Key_RO.inf` once after it finishes instead of in each rescue pass: the plan returns the final bytes of every touched sector, reading the mapfile's unfinished ranges as unreadable through `whole_disc::Masked`. `KeyRing::whole_disc_reader_keeping_names` is the whole-disc reader without the rename. `DecryptedNames` (`Renamed { mirror_sectors_restored }`, `Kept { cause }`) and `NamesKept` (`Damaged`, `Collision`, `Unexpected`; `from_plan_error`), both `#[non_exhaustive]`, report the outcome, also as `ExtractResult::names` for a decrypted AACS folder.

### Fixed

- An unreadable, short or blanked UDF metadata mirror sector no longer stops the decrypted-name rename: an ISO plan rebuilds it whole from the main copy, and a folder copy renames `AACS/Unit_Key_RO.inf` on the host after extraction. Two readable copies that differ, or a mirror the host cannot read (an I/O error, a truncated image), still keep the original names. A forced folder re-extract replaces the `Unit_Key_RO.bak` an earlier extract left.

- CLI, GUI and server: folder backups preserve navigation and protection metadata. ISO, folder and title reads share decryption, unit alignment and read recovery; clear MPLS, CLPI and menu assets no longer become false damaged data.
- Decrypted ISO and folder backups rename `/AACS/Unit_Key_RO.inf` to `Unit_Key_RO.bak`. When the disc's UDF metadata or its mirror is damaged or unexpected, the backup is still written with its original names and a warning, as in 1.8.4, instead of failing; a Stop or a dead bus still ends it.
- Malformed DVD navigation command tables and CSS extent collection are bounded; recovered CSS keys survive across whole-disc reads.
- Linux: Stop is observed while waiting for transport recovery. Windows: failed SCSI transfers record the adapter and error.

## [1.8.5] — 2026-10-19

### Added

- `disc_presence_probe` and `PresenceProbe { presence, medium_changed }`: the presence, plus whether the drive reported a medium change (UNIT ATTENTION 28h) while answering it, so a poll loop sees a disc swapped between two polls. `disc_presence` is unchanged on top of it.

### Fixed

- A disc image staged for an MKV rip holds the UDF Metadata File's own File Entry, so it re-scans; images staged by 1.8.0–1.8.4 without it mount too, through the File Set Descriptor (their resume mux failed with E6013, #75).
- `wait_ready` leaves a faulted bus alone: after a transport fault it sends nothing for 5 s, then re-checks once; a second fault in a row is a dead bus (#75).
- `DiscSession` bring-up skips `init` and `probe_disc` when `wait_ready` ends on a transport fault, and `init` sends no SET CD SPEED or MODE SELECT after a transport fault during the unlock (#75).
- Closing a `Drive` sends ALLOW MEDIUM REMOVAL unless the drive already accepted one, so a tray locked by the drive or an earlier handle is left ejectable, as in 1.7; an ALLOW is legal after a Stop whoever locked the tray (#75).
- zip 9, for RUSTSEC-2026-0367, -0368 and -0369; a jar on disc still opens reading only its central directory.

## [1.8.4] — 2026-10-11

### Added

- `DiscTitle::selection_evidence: TitleSelectionEvidence`: what the disc authored about each title, for callers choosing a main feature or episodes. `segments` is the title's content in play order as format-neutral `ContentSegment { unit, start, end }` spans, so titles compare without knowing the disc format: Blu-ray and UHD give one per clip (its in/out ticks); HD DVD one per clip from its `clipTimeBegin` and the title-timeline length (none when a clip lacks it); DVD one per cell extent (its sectors). It is empty when the content can't be described exactly: DVD titles that play in random or shuffle order, chain to another PGC, span several PGCs, are not a one-sequential-PGC title in TT_SRPT or have button commands there (TT_SRPT bit 3), whose PGC VTS_PTT_SRPT does not name (a 1:1 guess) or whose part list there cannot be read, that set the navigation timer (any SetNVTMR, arming or clearing it), have commands that can leave or reorder their cells (pre commands that only choose where to start within the PGC, such as conditional chapter-select ladders, and post commands that return to a menu or stop are fine; an unconditional entry link is fine only to program 1 or cell 1 by number, so even a LinkPTTN to a part starting there is not), have a cell table cut short, or have an interleaved cell read whole; Blu-ray playlists that are random or shuffle, or that lost or dropped PlayItems; HD DVD titles cut at the clip cap, naming a clip with no `.evo`, or with a clip whose title times are missing, unparseable or end at or before they begin. `ContentSegment::from_clips` and `from_cell_extents` build them. `TitleSelectionEvidence` is `#[non_exhaustive]`: build it from `Default`.
- `TitleSelectionEvidence::episodes: EpisodeEvidence` (`#[non_exhaustive]`): `Authored { roster, title_count, ordinal }` when the longest title is exactly the concatenation of other titles (the play-all partition, over clip segments on Blu-ray/UHD and cell sectors on DVD; labels `bd-playall-partition-v1:<playlist>`, `dvd-playall-partition-v1:<title>`), else `Unknown`. Exact duplicates share an ordinal. Every title stays `Unknown` when the cut is ambiguous, nested or competing, when a short recap or shared intro sits inside the play-all, when the only play-all is an extras reel, or when there is none; and when a title that can't be described (no segments) reads sectors the roster uses or can play longer than the play-all, the roster is held. A DVD title is measured by everything it can play (every PGC its parts name and their next-PGC chains), both for its length and for the sectors it reads; one whose length that does not bound (loops, branches, button commands, a guessed PGC, an unreadable or empty part list, over 1024 distinct cells outside its own PGC) holds the roster. A scan that lost a title it should have described (an unreadable, unparseable or unresolvable playlist; a DVD title set whose IFO and BUP both fail, a title whose PGC is missing or unparseable, a TT_SRPT entry naming title set or title 0, a cut TT_SRPT or cell table, a cut playlist) leaves every title `Unknown`. It is not a TV classification: a movie DVD authored as chapter titles plus a full-length title gets a roster too, so Episodes still needs user intent or TV metadata.
- `E_SELECTION_REVIEW_REQUIRED` (E9086) / `Error::SelectionReviewRequired`: a title selection that disc evidence doesn't settle and that needs review (io kind `InvalidInput`).
- `BusRoute` (`HostCert`, `CssAuth`, `Firmware(name)`; `#[non_exhaustive]`, `name()`) and `Disc::bus_route(&Drive)`: how the disc's bus was opened, i.e. the unlocker that did work.
- `Drive::claimed_by()` (the first firmware unlocker that claims the drive by identity; pure lookup, no I/O) and `Drive::unlocked_by()` (the one that unlocked it at `init()`).
- `ProtectionLabel` and `Disc` methods that read the protection fields in one place: `intrinsic_id`, `aacs_volume_id`, `needs_key_lookup`, `keys_per_title`, `protection_label`, `protection_failure`.
- `DiscFormat::{id, layers, ecc_block_sectors, default_region}`: the format's static facts in one place; `id()` returns the slugs a server persists (`"fmts"` for FMTS). `ecc_block_sectors` is 32 for HD DVD (64 KiB, 32 data frames per the HD DVD-ROM format), where freemkv-engine's removed 1.8.3 table said 16 (DVD's size); only DVD is 16.
- `Clip::marks_on_pes_clock`: set by the Blu-ray scanner when the clip's in/out marks are on the PES clock; the timeline and MKV origin read it instead of the content format.
- `StreamUrl::info()` returns the scheme's `SchemeInfo { name, source, sink, target, medium }` from one const table (`SourceKind`, `SinkKind`, `UrlTarget`, all `#[non_exhaustive]`; `SchemeInfo::by_name`, `is_track_output`, `is_scheme_only_sink`), and `StreamUrl::path() -> Option<&Path>`.
- `labels::EvidenceKind` (`Structural`, `Authored`; `#[non_exhaustive]`), `ParseResult::evidence` and `ParseResult::structural()`: gap-fill classifies labels by how they were obtained, not by parser name.
- `io::publish::no_replace(source, target)`: atomic publication that never overwrites an existing target, with `io::publish::Fault` (`#[non_exhaustive]`) naming why the Unix claim fallback refused. Retryable contention there is `ResourceBusy` carrying `ClaimChanged` or `TargetRaced`; `SizeMismatch` is `InvalidData`. `ClaimLeft` means our empty placeholder may remain at the final name, so it is not mistaken for an existing artifact: its kind is `Other` (no retry succeeds while it stays) and its source is the OS error that stopped the publish (errno included), or `EEXIST` when a successful re-check finds a different empty file at the name. The claim is re-checked by a non-blocking, no-follow open that must find our empty file (same device/inode); a target that is not provably ours is never removed. When that re-check itself fails, the placeholder is removed only if lstat shows it is ours, and the error is the OS error, or `ClaimChanged` with the OS error as its source if the claim was found gone; a re-check that finds the claim gone or changed is `ClaimChanged` without a source, except that an empty regular file of another device/inode, which may be our claim where inode numbers are unstable, is `ClaimLeft` (source `EEXIST`) and kept. The Windows NUL-path error carries no prose. `io::artifact_lock::file_identity(path)` gives the (device, inode) / (volume, file index) pair used for alias detection.

### Changed

- **Breaking:** `ParseResult` gains public field `evidence` and `Clip` gains `marks_on_pes_clock`; `DiscTitle` gains `selection_evidence`. Struct-literal builds must name them.
- **Breaking:** `Event::OutputOpened` gains `file: Option<(u64, u64)>`, the identity of the file the sink opened, read from its handle with the new `io::artifact_lock::file_identity_of(&File)` (device/inode on Unix, volume serial/file index on Windows); `None` for a non-file sink (network, stdio, null, demux directories) or when that fstat fails. Consumers no longer need to stat the destination by path. Patterns naming the variant's fields must add `file` or `..`, and literals must set it.
- `Drive::has_unlocker()` and `Drive::platform_name()` follow `Unlocker::claims`: the first firmware unlocker that claims the drive is reported, so a Renesas profile is no longer reported as LD (latent with the bundled catalog). `Drive::unlocked_by()` is what `init()` ran.
- The disc gate refuses an encrypted disc whose AACS state was never read; E7031 (`E_AACS_KEY_FILE_UNREADABLE`) when the key file was unreadable. Discs that key per title are spared, and an ISO's content is re-judged when it is encrypted without AACS state.
- `find_drive` takes its candidates from `scsi::list_drives` on every OS, replacing the per-OS enumeration; unresponsive or non-optical entries still fail the open and are skipped.
- Publishing a finished file falls back to a hard link and then to an exclusive claim when the filesystem rejects the native no-replace rename (macOS smbfs against Samba rejected both, so every delivery failed after the copy). A renameat2 `EINVAL` on Linux is treated as unsupported. The published size is verified afterwards.
- `ArtifactLock` excludes holders within one process: a second lock on the same target waits (halt-aware, same stall window) even where the filesystem lets one process take `flock` twice (smbfs).
- On Unix, `ArtifactLock` acquisition truncates `<final>.lock` and writes a per-acquisition token into it, then reads the token back by path as proof the path names the locked file (inode numbers can follow names on smbfs). The read-back neither follows a symlink nor blocks on a FIFO, and anything but a regular file at the path (a socket included) fails the proof. Where reading the sidecar back is refused while any handle holds its lock (Linux CIFS), the acquirer releases its lock, reads its token by path, retakes the lock only if the token is still there, and re-checks the device/inode match. A failed proof is followed by a random backoff, and a wait that expires because the proof kept failing is logged as such rather than as another holder. When the token cannot be written for lack of space (ENOSPC, EDQUOT, EFBIG) or ftruncate is unsupported (EINVAL, EOPNOTSUPP, ENOSYS, as on FUSE) the acquire uses the device/inode match alone, as 1.8.3 did. Token IO errors typical of a stale handle (EBADF, EACCES, EPERM, ENOTCONN, ETIMEDOUT, EIO) retry, but the same one on five fresh attempts in a row with no other holder seen fails the acquire with `Error::IoError`, as does any other error. The sidecar is opened without following a symlink and must be a regular file with one link; otherwise (a socket that refuses the open included) it is waited out like a holder (E9073) and never written. An fstat failing on it is `Error::IoError` (a gone or stale sidecar retries, and a wait that expires so is logged as a vanishing sidecar).
- A file output (`mkv://`, `mp4://`, `mpg://`, `m2ts://`, `fvi://`, `chapters://`, `json://`) whose sink creates its file and then fails to open removes that file, so no empty or partial file is left at the final name without `OutputOpened`. A file already at that name is never removed, though a failed open may have truncated it (never a title `mpg://` or `mp4://` refuses); nor is a symlink or another file put there meanwhile, nor (logged) a created file whose handle could not give its identity. A second writer that opened the created file by name shares its identity and is not told apart.
- The mp4 plan is container-neutral: `FitReport` / `SkipReason` from `mux`, with the `mp4://` fit and final reports built from them.

### Deprecated

- `Drive::unlocker_name` (use `unlocked_by`), `Drive::is_ready` (use `unlocked_by().is_some()`) and `Drive::has_unlocker` (use `claimed_by().is_some()`). `Drive::is_unlocked` stays deprecated and now means `claimed_by().is_some()`, not `has_unlocker`.
- `Mp4SkipReason` and `Mp4FitReport` are deprecated aliases of `mux::SkipReason` and `mux::FitReport`.

### Removed

- `keys::Detector` (and its re-export): the content container answers how the medium flags encrypted content.
- `sector::bus_removal::BusRemovalSectorSource`: `Drive` is the single de-bus point; the other `bus_removal` items remain.
- `drive::DeviceResolution`, whose resolver was never wired.

### Fixed

- Linux: the command after a transport fault waits for the background reopen of the device (up to its own timeout) instead of failing at once as `DeviceNotFound` (E1000). Transport faults and failed `SG_IO` ioctls are logged at warn.
- A transport fault during the AACS host-certificate handshake no longer aborts the scan: as in 1.7, it is a failed handshake (logged at warn) and a key source may still supply the disc's key. A Stop during the handshake is still `Halted`.
- An unlocker command that fails at the transport is logged at warn with its opcode and the underlying error, and `Drive::init` logs which unlocker aborted.

- Blu-ray/UHD play-all partition: a play-all piece whose out-point sits within one second (45,000 ticks, about a GOP) of the standalone episode's, from the same clip and in-point, is that episode. One pressing trims its first episode 9,384 ticks (~0.21 s) inside the play-all, which left every title `Unknown` and held Episodes as E9086. Out-points that chain wider than the second stay exact; DVD cell sectors still match exactly.

## [1.8.3] — 2026-10-08

### Changed

- Route preinstalled freemkv firmware and Pioneer runtime installation through the shared freemkv unlocker, removing the duplicate Renesas dispatcher entry.

## [1.8.2] — 2026-10-08

- New non-default `keyproof` feature: `aacs::content::unit_key_opens(unit, key, format)` answers whether a key opens an encrypted BD-TS aligned unit (one bit, never plaintext). It is `false` for anything that proves nothing (other formats, short or clear units, fewer than four content packets); a wrong key passes about once in 10^5 units, so confirm a match on several. `test_util::encrypt_unit` builds ciphertext fixtures. The default build is unchanged.
- Key lookup trusts the disc's declared CPS units: samples from each unit instead of 32 reads from every stream file (a 46-file UHD over USB: ~95 s → ~1.5 s). Each source is asked once; a disc no key opens is refused at once. FMTS discs included.
- Key evidence reads the filesystem in batches, not one command per sector (~1 s less).
- The live scan prefetches only the files it parses (~22 MB less on a UHD) and reads the MKB from a 4 MiB prefix, not 16 MiB; the MKB bytes are unchanged.
- macOS: opening a drive no longer waits a fixed 500 ms after unmounting.
- Key acquisition logs its phase timings.
- Windows: a bare drive letter (`E`) opens that drive, as `E:` does; it was opened as `\\.\E`, which does not exist (E1000).
- Linux: a bare node name (`sg3`, `sr0`) opens `/dev/sg3` / `/dev/sr0`; it was opened relative to the current directory.

## [1.8.1] — 2026-10-07

- `DriveInfo::display_name` is the name the OS shows users: the drive letter (`E:`) on Windows, `/dev/srN` on Linux and `diskN` on macOS while a disc is mounted; it equals `path` when the OS has no name. `path` remains the selector to open. Windows lists lettered drives in letter order, then unlettered drives by `CdRomN`.
- Drive listing enumerates instead of guessing device numbers. Windows lists every `CdRomN` from `QueryDosDeviceW` plus optical drive letters (previously only `CdRom0`–`15`), retries INQUIRY with 36 bytes for strict USB bridges, and logs skipped devices. Linux also lists optical `sr` devices that have no `sg` node (the `sg` module is not loaded) and, without sysfs, reads `/dev` instead of probing `sg0`–`15`. macOS no longer stops at 8 drives.
- macOS CLI/GUI/server transport diagnostics include selected IOKit service, plug-in metadata, interface initialization stages, exclusive-access attempts and cleanup results.

- macOS optical-drive enumeration keeps the same IOKit service selector with or without mounted media, so exclusive access during a rip does not turn one drive into two identities.

## [1.8.0] — 2026-10-05

### Breaking

- **AACS keys:** `keys::KeyRing` is the only door to AACS keys. Removed: crate-root `AacsKeyMap`, `DecryptKeys`, `resolve_and_apply`, `KeyFetch`; `resolve_and_apply_traced`, `keysource::{fetch_unit_keys, fetch_fmts_indexes, key_fetch}`, `sector::{KeyFetch, KeyFetchFn}`, `session::{resolve_keys_for, ResolvedKeys}`, `DiscSession::{resolve_keys, key_fetch}`, `Disc::{decrypt_keys, decrypt_keys_for_title, decrypt_with, ensure_decryptable, ensure_decryptable_keys, ensure_title_decryptable}`, `InputOptions::{unit_keys, key_fetch}`, `DiscStream::with_key_map`. `DecryptKeys` is `#[non_exhaustive]`; `AacsKeyMap::from_ranges*`, `DecryptingSectorSource::{with_key_map, set_key_map}` and `aacs::content::{decrypt_unit, decrypt_bus}` are no longer public. Acquire once with `DiscSession::resolve_key_set` / `KeyRing::acquire`.
- **Mux entry point:** `mux_stream` and `MuxInput` are replaced by `mux_with_keys(Source, Option<&KeyRing>, dest_url, opts, ctx)`; a `Source` carries no key material. `InputOptions::keys: Option<KeyRing>` replaces `unit_keys` / `key_fetch`; an AACS image opened without a set is refused before any output. Crate-root `build_iso_pipeline` and `resolve_mux_key_map` are removed.
- **One run context for every stage:** `Ctx { halt, events, stats, diag }` is passed to `input(url, opts, ctx)`, `mux_with_keys(.., ctx)`, `Disc::extract_tree(reader, dest, opts, ctx)`, `write_image(reader, dest, sectors, ctx)` and `PrefetchedSectorSource::new(.., ctx)`. One `Events` trait over one `Event` enum (`BytesRead`, `SectorSkipped`, `UnitBlanked`, `BatchSizeChanged`, `Pass`, `BytesWritten`, `BytesDurable`, `OutputOpened`) replaces `MuxEvents`, `event::{Event, EventKind}`, `progress::Progress`, `EventFn` / `PrefetchedSectorSource::new_with_events`, `DiscStream::{on_event, with_halt}` and `Drive::on_event`; `ExtractOptions::{halt, progress}` are removed (Stop is `ctx.halt`; extract progress is `PassKind::Extract`). `Stats` / `LossReport` count read skips, lost bytes, blanked units and resync drops across the run. `halt::Progress` is renamed `halt::Liveness`. `FREEMKV_SKIP_PARSE` / `FREEMKV_PROFILE` take effect only through `Diag::from_env()` on the caller's `Ctx`.
- **Key acquisition is not bound to a scanned disc:** `ResolvedKeySet` is renamed `KeyRing` and `ResolveKeysOptions` `AcquireOptions` (its `halt` is the run's `Ctx`; `resolve_with_progress` is `AcquireOptions::liveness`). `KeyRing::acquire(&KeyEvidence, &mut Sampler, sources, opts, ctx)` takes what a source can tell (`KeyEvidence`: `MediaId`, AACS structures, `Piece`s in scope, main title, `Detector`), and `KeyRing::acquire_for_disc(disc, reader, scope, sources, opts, ctx)` builds that evidence from a scanned disc (`KeyEvidence::from_disc`). `KeyRing::is_for` takes a `&MediaId` (`Disc::media_id()`), which includes the Volume ID fingerprint. Evidence with no disc hash derives it from the title-key file, so a keydb lookup no longer misses silently. The legacy `aacs::resolve` / `aacs::provider` ladder and `disc::Key` are removed; `KeyOrigin` lives in `aacs::trace` (still re-exported at the crate root).
- **One way to open any input:** `open_source(url, ScanOptions, ctx)` opens every input scheme, `disc://` included (the drive is brought up and scanned; `input("disc://…")` now opens it instead of returning `DiscUrlNotDirect`), and `Source::layout()` is the probe's scanned `Disc` for `disc://`, `iso://` and `dir://`. `MuxSource` is removed: `Source::from_session(&mut DiscSession)`, `Source::from_image(path, ScannedTitle)` (a title scanned elsewhere, never rescanned) and `Source::from_reader(reader, ScannedTitle)` replace `Session`, `Iso` and `Live`, and `mux_url(url, keys, dest, opts, ctx)` replaces `Url`. `MuxOptions` gains `title_index` (it replaces `MuxSource::Session::title_index` and `InputOptions::title_index` for a mux), and `MuxOptions::selection` applies to every source. `scan_iso` / `scan_dir` share the one image probe.
- **Sources and sinks are separate traits:** `pes::Stream` (and the `PesStream` re-export) is replaced by `PesSource` (`read`, `info`, `track_timing`, `codec_private`, `headers_ready`, `config_changes`, `errors`, `lost_bytes`) and `PesSink` (`write`, `finish`, `finish_incomplete`, `info`, `set_track_timing`, `set_codec_private`, `undelivered_streams`). `input()` returns `Box<dyn PesSource>` and `output()` `Box<dyn PesSink>`; a wrong-direction call no longer compiles instead of returning `StreamReadOnly` / `StreamWriteOnly`. `MkvStream`, `StdioStream` and `NetworkStream` implement both (and an inherent `info()`); `CountingStream` wraps a `PesSink`. `SinkCaps::of(&StreamUrl)` (`needs_frames`, `carries_mp2_extensions`) is the one table the mux consults for metadata sinks and MPEG-2 extension tracks.
- **One read loop and one demux for every sector source:** `DiscStream` is removed. A live drive is read by the same prefetch producer and demux as an image, under the drive's Read policy (`sector::read_stage::ReadPolicy::Live`: adaptive batches that shrink on a failing zone and regrow after a clean streak, one ECC recovery read for a unit that still fails, then a zero-filled, counted unit under `skip_errors` or a `DiscRead`); an image keeps fixed batches that stop on the first error (`ReadPolicy::Image`). Live reads now overlap demux and parse on their own thread. Read skips are reported in `MuxOutcome::errors` / `lost_bytes` as before.
- **Stop is the only send bound:** `MuxOptions::send_deadline`, `NO_SEND_DEADLINE` and `halt::POLL_INTERVAL` are removed (use `halt::WAIT_SLICE`); a slow sink blocks the mux until it drains or Stop.
- `Drive::clear_halt`, `Drive::scsi_mut` and `Drive::is_unlocked` and the path-based `platform::fs_type::detect` are removed; use `Drive::attach` / `detach` / `halt` / `token` and `DiscSession::source_mut`.
- **Block sinks:** `io::BlockSink` (`write_at(lba, bytes)`, `finish(Finish::{Complete, Incomplete})`) with `IsoSink` (a sector-exact image) and `NullBlockSink`, opened from a URL by `io::open_block_sink("iso://…" | "null://")`; `write_image` writes through `IsoSink`. `io::null_device()` / `is_null_device()` name the platform's null device (`NUL` on Windows), and `Disc::mapfile_for` keys its private mapfile on it, so a whole-disc copy to `null://` works on Windows.
- **Tree sink:** `io::TreeSink` is the `dir://` output, opened by `io::open_tree_sink("dir://…", force)`: host-safe names, collision refusal, `.partial` then rename, and the AACS/CERTIFICATE directories left out. `Disc::extract_into(reader, &mut TreeSink, keys, ctx)` runs the extraction into it; `Disc::extract_tree` is that chain over a sink it creates.
- **One decryption-stage constructor:** `DecryptingSectorSource::new(inner, keying)` takes `impl Into<sector::Keying>` — `DecryptKeys` (as before), a key ring's view, or the content-detected stage — replacing the crate-internal `detecting` constructor and `with_key_map` / `with_arrival` builders.
- **Removed `io::byte_prefetcher`:** `m2ts://` reads through the one Read stage and `PrefetchedSectorSource` (the same reads, in the same ~1 MiB batches, as before); `BytePrefetcher` and its `PrefetchShell` are gone.
- Error variants no path returns any more are removed with their codes: `DiscUrlNotDirect` (E9009; `disc://` opens through `input()`), `DirImageEncrypted` (E9063; an encrypted folder is keyed like its image) and `MultipassRequiresRaw` (E9082; a multipass recovery may decrypt).
- Unused scaffolding is removed: the `io::sink` module (`SequentialSink`, `RandomAccessSink`, `LocalFileSink`, `SocketSink`, `UdpSocketSink`; `WritebackFile` no longer implements them) and the unfinished `fmp4`, `m2ts_mux` and `HevcMux` muxers.
- `DvdAudioAttr::sub_stream_id` (positional id) is removed.
- `M2tsMeta` gains `timings`, `chapters`, `content_format` and `frame_padding` (all `#[serde(default)]`); a struct-literal build of it must name them.
- `css::CrackOutcome` is `#[non_exhaustive]` and gains `Halted` and `Unreadable(Error)`; it no longer derives `Clone`. `css::crack_key` is deprecated for `crack_key_outcome`.
- `AudioChannels` gains 3.0, 3.1, 4.1, 6.0 and 7.0; `SkipReason` is `#[non_exhaustive]`.
- `scsi::linux::SgIoTransport` `fd` / `fd_recovery` are private; `SptiTransport::reset` (Windows) is removed.
- `freemkv-unlock` is a version dependency resolved by a `[patch.crates-io]` git-tag override; consumers must carry the same patch.

### Output-format changes

- **MPEG-2 video starts on a decodable picture:** pictures before the first I-picture, and the leading B-pictures of an open GOP whose forward reference is not in the output (at the start of a title, after a `broken_link` GOP, or where the timeline jumps at a join), are left out instead of showing as a green or corrupt frame. Every kept frame keeps its PTS, so audio sync is unchanged; a title that opens on a closed GOP is unchanged.
- **H.264, HEVC and VC-1 video start on a decodable picture, and every codec resumes cleanly:** pictures before the first random-access picture are left out, and so are leading pictures that predict from a picture the output does not hold: at the start of a title, at a join (the decode clock or PTS moves at the random-access picture), at a VC-1 `BROKEN_LINK`, and at the keyframe the resync gate resumes on after a gap (MPEG-2 too). These are H.264/VC-1 open-GOP leading B-pictures and HEVC RASL pictures (also after a stream-start CRA, which a conforming decoder discards anyway); an MVC dependent-view unit goes with its base picture, and a CRA at any join is written as BLA (before, only after a PTS step back of over 3 s). Where a clip's IN or OUT mark trims a picture another one predicts from, that one goes too, up to the next keyframe (and its leading pictures). Every kept frame keeps its PTS, so audio sync is unchanged; these are not counted as lost data. A closed-GOP or IDR-only title is unchanged.
- **MKV DefaultDuration of MPEG-2 video** follows the kept frames' measured period when that is another standard rate: a soft-telecined NTSC film title (DVD) declares 23.976 fps instead of the sequence's 29.97, so the frame count agrees with the duration. Video at its sequence rate is unchanged.
- **LPCM** (BD and DVD) is decoded to interleaved big-endian PCM in WAVE_FORMAT_EXTENSIBLE channel order (BD pad channel removed, LFE/surround remapped, DVD 20/24-bit groups unpacked) at the source depth: 16-bit stays 16-bit, 20- and 24-bit sources output 24-bit; MKV `BitDepth` matches, and M2TS/MPG output keeps the depth. BD 20-bit packets are kept (24-bit container); reserved header codes are dropped. On M2TS output LPCM is repacked to the BD layout; LPCM BD cannot carry (e.g. 44.1 kHz) is dropped and reported.
- **M2TS:** reordered video (H.264, HEVC, MPEG-2, VC-1) now carries a DTS (H.222.0 2.7.5); PTS round to the nearest 90 kHz tick (a PTS can be 1 tick later than 1.7.7), the first frame lands one second above zero, PCR never decreases with B-frames; output always declares `bd-ts` in its FMKV header. PGS `.sup` ticks use the same rounding.
- **MKV:** DTS, DTS-HD HRA and DTS-HD MA are all `A_DTS`; streams with no Matroska CodecID (text subtitles, unknown codecs) are omitted rather than declared under another codec; SDR BT.2020 video is tagged with the BT.2020 transfer (14), not PQ; the timeline origin is the earliest sample of any selected track (audio and subtitles before the first video keyframe are kept at their true offsets; video starts at its first keyframe), and Blu-ray clip IN applies only to BD-TS sources, whose frames before the IN are dropped and counted; VobSub cues without a stop command end at the next subtitle (10 s cap) instead of 30 s. **MP4:** a track that starts after the earliest sample keeps its offset through an empty edit, and video before its first keyframe is not stored.
- **One decryption stage for every input:** `mpg://`, `m2ts://`, `mkv://`, `mp4://`, `network://` and `stdio://` pass the same content-detected stage as disc/`iso://`/`dir://`. CSS packs are cracked and descrambled, AACS units are decrypted with `InputOptions.keys`, and clear containers pass untouched. An encrypted loose `.m2ts` is decrypted (keys proven on arrival) or refused with E7022 before any output instead of being muxed as ciphertext; `--raw` passes ciphertext. A clear `.m2ts` whose CPI bits were left set still opens, also when a unit has damaged packets (half of them synced suffices). Encrypted content under a clear container's scheme is refused (E7023/E7022). A file whose start is zero-filled is judged from its first written sector; a file judged clear still refuses a scrambled pack (E7023). On `m2ts://` an unflagged unit with no TS structure is blanked and counted in `errors()`.
- **One CSS pack test for disc and file:** `css::is_scrambled_pack` (so the crack scan, `descramble_sector` and `descramble_region`) reads the scramble bits from the pack's first PES header: past pack stuffing and any system header, map, padding or nav packet, and only from MPEG-2 PES flags. Every DVD-Video pack is judged as before; a stuffed, map-first or MPEG-1-PES pack whose byte 0x14 merely looks flagged is no longer descrambled on the disc path, and a stuffed scrambled pack is descrambled by its own flags.
- **A flagged partial AACS unit that ends the source** (a truncated copy) is blanked and counted as damage instead of failing the read.
- **Decrypted BD-TS units have the Copy_permission_indicator cleared** (top 2 bits of each TP_extra_header), so decrypted output differs from 1.7.7 in those bits. HD DVD and units left as ciphertext are untouched.
- **`json://`** audio `sample_rate` is a number in Hz (`null` when unknown), not a string such as `"48kHz"`; a `sample_rates` array lists every rate a stream carries.
- **FMKV (`network://`, `stdio://`) header version 2** is used when a track carries decoder timing (Opus CodecDelay/SeekPreRoll) and adds per-frame DiscardPadding; streams without timing stay version 1. Headers now also carry display aspect, CICP, stream purpose/qualifier, chapters and content format, and PIDs actually written by M2TS. A header declaring more than 256 streams is refused with E9008. An older receiver omits the MKV Channels element for the new channel-layout strings; keep both ends on one version.
- **`dir://` image bytes:** the PVD declares interchange level 3, Unique IDs start at 16 and the volume id round-trips through the d-string encoder; `dir://` sources are stamped as images in the `fvi://` provenance header.
- **Output title names:** a title read from a drive (`disc://`, a server live rip) is named by the disc's meta title (else its volume id) in every container's title field and in `fvi://` provenance; one read from an image or folder (`iso://`, `dir://`, a staged image) by the disc's meta title, else its own playlist name as in 1.7.7, so an image and its extracted folder name a title alike. 1.7.7 named server-live rips by the MPLS playlist file. `fvi://` provenance of an `iso://`/`dir://` source now carries the volume id.
- **TrueHD 7.1 / Atmos labels on every path:** the playlist labels a 7.1 or Atmos TrueHD track 5.1 at 48 kHz; every mux (live disc, staged image, `iso://`/`dir://`, containers) now completes the track's channels, sample rate and label from its first major sync before the output opens, and `json://` / `chapters://` get the completed title too. 1.7.7 corrected only `iso://`/`dir://` URL rips, so live and staged-image rips now label such tracks 7.1 / Atmos.
- **Track selection applies to container inputs:** `selection` keeps a subset of the tracks of an `mkv://`, `mp4://`, `m2ts://`, `network://` or `stdio://` input (renumbered in order, video always kept), as it already did for disc titles; an unknown PID is refused at open.
- **A live DVD extracted to `dir://` is descrambled:** `Disc::extract_tree` finds and cracks each scrambled VTS from its content on every DVD-Video layout. A live drive scan records no disc-wide CSS key, so a live DVD's title VOBs were written still scrambled.
- **An encrypted disc folder is an ordinary `dir://` source:** a folder whose sampled content units are AACS-encrypted keeps its AACS verdict and is keyed and decrypted like an image of the same disc, instead of being refused with E9063; with no key it is refused before any output with E7022.
- **Frames dropped by the resync gate count as errors** in `MuxOutcome::errors` / `lost_bytes`, together with AACS units blanked as damaged.
- **A failed or stopped `network://` / `stdio://` sender resets the connection** (`Stream::finish_incomplete`), so the receiver errors instead of finishing a truncated title.
- **Key-service 404 / 422 answers are E7022** (no key opens the title), and a key-service outage or unreachable source is a source failure, never "no key for this disc".
- Diagnostics log tags: `tag=clip` is now `tag=bd.clip`; `tag=aacs` no longer logs key_source/vuk/unit_keys. `fvi://` and FMKV video `dar` for SD without a declared aspect is `0:1` (unknown), not 720:576. `Error::ImageTruncated` displays as `E<code>: have/want`.
- DVD audio and subtitles are routed by the title's PGC AST_CTL / SPST_CTL; track order, language and set may differ from 1.7.7 on discs whose physical ids are not ordinal. The mux-time AC-3 channel remap is gone.

### Added

- DVD: the region mask from the VMG (`DvdInfo.region_mask`, `DiscRegion::Unknown`), stream labels from the audio and subpicture code-extension byte, chapter names from the TXTDT text data, and a probe of each title's subpictures for forced-display (`FSTA_DSP`) commands.
- HD DVD: AACS decryption per pack, keyed by each EVOBU's CPI; AACS-wrapped playlists and features split across `PEVOB_n` files.
- AACS: a Class II MKB is reported as an unsupported class (E7109) instead of as a missing key.
- UHD: HDR10 mastering metadata is kept when content light level is absent; `hdr_plus_flag` is read from the HEVC stream attributes; the Dolby Vision enhancement-layer track's `dvcC` carries `bl_present=0`.
- `mpg://` as a source and a destination: a DVD-Video / MPEG-2 program stream file reads through the decryption stage and the DVD sector pipeline (a scrambled `.vob` is cracked once, `--raw` keeps the ciphertext; a clear MPEG-1 or stuffed MPEG-2 stream is no longer read as scrambled, and a scrambled pack with no key fails E7023). `MpgSink` writes an H.222.0 program stream with P-STD pack timing, system header and PSM; `Error::MpgNoVideoTrack` (E9074), `Error::MpgUnpacketized` (E9075). `FileSectorSource::open_padded` zero-pads a partial tail sector.
- `keys` module: `KeyRing::acquire(evidence, sampler, sources, opts, ctx)` (`KeyScope::{None, Titles, WholeDisc}`, `AcquireOptions`, `KeyResolution`) asks the key sources once before any output and proves each held key against the disc's ciphertext per stream file; keys and the Volume ID stay in memory (`Debug` redacts). Also `title_reader`, `whole_disc_reader`, `decrypt_status`, `check_decryptable`, `KeySetStatus`, `ForensicState`, `DecryptStatus`, `ProofCache`. A piece that cannot be proven up front is proven on first read; a unit no held key opens stops a title rip with E7022; in an image or folder it is blanked, warned and counted. `ResolveCtx::halt()` / `progress()` give sources the Stop token; key-service retries back off 1 s to 8 s. `MediaKeyVariantError::code()` returns E7100-E7108.
- `disc_root_of(path)`: the AACS disc folder a loose Blu-ray clip sits in (`<root>/BDMV/STREAM/x.m2ts` with `<root>/AACS`), so a caller can resolve the clip's keys on `dir://<root>`.
- `mux::fit_report` / `FitReport` / `SkipReason` (`Mp2Extension`, `NoStreamId`, `UnmappableSubtitle`): a container-neutral pre-mux plan of which streams a destination carries. `mp4_fit_report` is unchanged.
- `DiscSession::{open_with, scan_with, finish, attach_progress, token, from_drive, source_mut}` and `session::Finish::{Release, Unlock, Eject}`: a session runs under the caller's Stop token and ends on the handle it holds. `Drive::{attach, detach, attach_progress, halt, token}`: every CDB is checked against the op token.
- `halt`: waits re-check every `WAIT_SLICE` (20 ms); `Liveness`, `StallTimer`, `join_within`, `spawn_drive_holder`. `halt` is available with only the `scsi` feature.
- `NetworkStream::listen_with_halt` / `accept_from_with_halt`; `Event::BytesDurable { bytes, total }` while the output flushes; `io::{ArtifactLock, durable_sync_file, FlushProgress}` (`<final>.lock` sidecar; E9073 `TimedOut` after 30 s with no change); `Pipeline::{set_op_token, progress}`, `Sink::close_stopped` (a consumer closing after Stop keeps `*.partial`); `ISO_MUX_BATCH_SECTORS` is public.
- MPEG-2 multichannel extension audio (DVD `0xD0|n`) is a dependent track (`AudioStream::is_mp2_extension`) carried in the IR and over FMKV; sinks with no mapping list it in `MuxOutcome::undelivered_streams`, `mp4://` skips it (`Mp4SkipReason::Mp2Extension`). MPEG-1/2 audio (PES `0xC0|n`) is demuxed on DVD.
- Errors: E9085 `MuxBatchSectorsZero`, E6020 `ImageEndsBeforeRead`, E6021 `BusStreamUnmapped`, E6022 `ImageScoped`, E6023 XPL too large, E7031 `AacsKeyFileUnreadable`, E7032 `WholeDiscKeyMissing`, E7033 `AacsNoUsableHostCert`, E7034 `AacsVidNeedsDisc`, E7100-E7108 MKB variant faults, E9071 `StreamClosed`, E9072 `StreamHeaderWritten`, E9073 `TimedOut { op }`, E9074, E9075, and the remux/preflight set E9077 `RemuxVerifyFailed { kind, path }` (`E9077: <kind> <path>`, or `runtime-mismatch <have>/<want>`), E9078 `MuxIncomplete`, E9079 `RemuxStagingInvalid`, E9080 `StagedCopySizeMismatch`, E9081 `WorkerLost { op }`, E9083 `StreamLanguageUnknown`, E9084 `RemuxTargetExists`.
- `whole_disc::{whole_disc_reader, WholeDiscReader}`: the decrypting reader for whole-disc / image to ISO copies; it keys every stream file no title plays (probed at its first unit and up to 32 across it) and blanks, warns and counts the units of a stream file no held key opens (E7032 only when no file opens at all, a source faults, or no key is held). `ScanOptions::raw_copy` is kept but has no effect: an unreadable `Unit_Key_RO.inf` never fails the scan.
- `sector::bus_removal::{UnmappedStreamFile, ensure_image_debussable}`, `BusMap::unmapped`, `SectorSource::unmapped_stream_files`, `Disc::{mkv_staging_ranges, stream_content_ranges, inputs_with_samples}`, `DecryptingSectorSource::{blanked_units, clear_unit_base}`, `DiscPresence` / `disc_presence(path)`, `Playlist::duration_ticks`.
- `probe_mkv` / `probe_mkv_with_cues` read a Matroska file's Info and Tracks (and last Cues time) without reading a cluster; `parse_freemkv_version`.
- `mkv://` read-back carries display shape (aspect, PixelCrop), colour, frame rate, `LanguageBCP47` and chapters and undoes content encodings (header stripping, zlib); `mkv://` writes `MaxBlockAdditionID` for MVC 3D. `Mp4Reader` reports colour (CICP, HDR10, HLG, Dolby Vision), frame rate, duration, QuickTime v1/v2 and ISO v1 audio entries, `dac3`/`dec3` layouts and DTS `ddts` rate.
- M2TS output accepts DVD (MPEG-PS) sources: PIDs BD-TS cannot carry are remapped into BD PID ranges (a track with no free PID is omitted with a warning).
- `mux::codec::ns_to_ticks`, `CodecParser::config_changes()` / `Stream::config_changes`, `Stream::set_codec_private`. DTS Express (EXSS-only) streams are framed; MPEG-1 video is framed per picture.
- `libfreemkv::spec` (quoted spec text with registry check); `test-util` feature: `test_util` disc/image fixtures and `FakeTransport` for consumers' tests. Labels: large BD-J jars read in place, DRA CodingTypes mapped.

### Changed

- **DVD titles are `ContentFormat::DvdPs`**, set only by the DVD scan; `MpegPs` now means HD DVD or a plain program-stream file. DVD-only steps (cell filter and clock joins, CSS title-key crack, forced-subtitle probe) no longer run on HD DVD or `mpg://`. The `json://` `format` field reads `"DvdPs"` for DVD titles.
- **AACS damage policy (E7013):** a flagged AACS unit no key opens (no TS sync, zero-filled or garbled head, lone FMTS verify failure, off-grid) is zero-filled, warned and counted on every path (ISO mux, live mux, extract, whole-disc reader) instead of failing with E7013, with an end-of-rip "N damaged AACS units blanked" log. A wrong key still fails: E7013 at resolve (or when two or more FMTS units fail under one key with none verifying), E7022 on arrival in a title rip (an image or folder blanks the unit instead).
- A BD-TS mux with no AACS key set fails E7022 on the first AACS-flagged unit instead of writing ciphertext; an AACS HD DVD session with no set fails `NoDiscKey`. A key-set stop (E7022) is never shrunk, recovered or skipped.
- A Stop during a mux is always `completed = false, halted = true` (`MuxOutcome::halted`), whether it lands during the open or the pump: `mux_with_keys` no longer returns `Err(Halted)` from a stopped open. A Stop reaches `iso://` and `dir://` sources inside a blocked read, the image scan and the CSS crack (it was seen only between frames), and `iso://`, `dir://` and `mpg://` URL muxes report read progress like the disc arms. A stopped read is a stop, not a skipped sector. A read error repeats on every later `read()` of the highway stream. A halted `PrefetchedSectorSource` close is `Err(Halted)`, not EOF.
- `Disc::scan` follows the standard AACS order (UDF, `Unit_Key_RO.inf`, certificate, MKB by plain reads, then the handshake, only on a disc with an AACS directory), no longer reads the MKB from the drive, and passes `None` to `KeySource::host_certs`. A live AACS disc whose `Unit_Key_RO.inf` is missing or unreadable is warned and scanned on, with E7031 recorded in `Disc::aacs_error` and every key refused (titles that need keys then fail E7022 on the normal key path); image and folder scans record it the same way. A handshake transport fault fails with `Drive::init`'s error and a Stop returns `Halted`. `DiscSession::scan` returns the key sources on failure so a retry keeps them.
- Host-key (cert-route) bus-encrypted discs: every `/BDMV/STREAM` file is de-bussed (BEE flag and per-unit CPI honoured; CPI 0 passes through). A stream file whose extents cannot be read is re-read with FUA (bounded, 5 s pause a Stop ends), then recorded; `ensure_image_debussable` refuses a whole-disc image with E6021 naming each file and cause, `extract_tree` counts such files lost whole, and `stream_content_ranges` fails E6021.
- `DecryptingSectorSource` has no default AACS unit base: a content read before `set_unit_base` fails `DecryptFailed`, as does a flagged BD-TS unit lacking TS sync at byte 4.
- `read_mkb_from_drive` returns `AacsKeyRead` for a short, over-long or header-only pack; record 0x07 is no longer read as a cvalue table; a content certificate type other than 0x00 / 0x10 no longer parses. AACS 2.1 tries every device key before declaring the MKB underivable; an HD DVD VTKF is parsed by its magic. A CSS crack that read no sector is `Unreadable`, never `Unencrypted`.
- Key-source failures return `Err` (never an empty key set); a read-time answer that opens no sample is skipped, and the key pool and per-answer keys are capped.
- `drive_has_disc` (Linux, Windows) classifies TEST UNIT READY sense: `Ok(false)` only for NOT READY 3Ah and 30/03, 30/07 (cleaning cartridge); 04/01 and other NOT READY states are `Ok(true)`; UNIT ATTENTION is re-polled up to 4 times. `Drive::wait_ready` rides out transport failures (5 s), sends one START UNIT on 04/02, fails at once on 30h, and returns 3Ah after 10 consecutive MEDIUM NOT PRESENT answers.
- `list_drives` on Linux without sysfs keeps an sg node unless INQUIRY says not optical, or open fails with ENOENT/ENXIO/ENODEV/EACCES/EPERM. Dropping a `Drive` or transport unlocks the tray only if it locked it. `DriveId::from_drive` reads firmware date and serial from GET CONFIGURATION features and returns `Halted` on Stop.
- macOS: opening a drive is cancellable, each CDB uses the caller's timeout (`timeout_ms` 0 is 60 s), and `find_drive` releases an empty drive before the next candidate. The shim is built against `MACOSX_DEPLOYMENT_TARGET` (11.0 aarch64, 10.12 x86_64).
- `Pipeline::finish_with_halt` waits on consumer progress (the 600 s join is a stall window). `sync_all` on a `WritebackFile` fails E9056 only after 60 s without flush progress and returns `Halted` on cancel; `WritebackFile` flushes in chunks (64 MiB, down to 4 MiB). Linux `sync_file_range` errors are latched; `write_image` fsyncs the parent directory; reads past EOF of an image return `ImageTruncated`.
- `network://` send and receive accept LAN targets: loopback, private (RFC 1918), link-local, ULA and CGNAT addresses connect. Only unspecified, multicast, broadcast and reserved addresses are refused (E9022); a caller that takes targets from untrusted input must vet them itself.
- `network://`: send connects to each vetted address in turn (10 s timeout); both ends enable TCP keepalive (a rejected option only warns); receive no longer blocks on a vanished sender or a Stop. `stdio://` input fails E9008 on a non-FMKV or damaged header once bytes were consumed.
- Container headers (MKV, fragmented MP4, M2TS, network) wait (5 s of source PTS, 2048 frames or half the header buffer) for the AAC AudioSpecificConfig and BD LPCM layout byte; a later config is back-patched into a seekable MKV. `Event::OutputOpened` lists only the streams the sink writes. A mux with `batch_sectors == 0` fails E9085.
- DVD: titles map through `VTS_PTT_SRPT` (TTN 0 rejected), one angle counted, an unusable IFO falls back to its BUP; MP2 `Channels` follows CRC-verified Layer II frames; the live path shares the file-backed path's access-unit assembly and H.264 second-field merge; unmapped PS streams warn once.
- Codec framing: ADTS and MPEG audio resync only on a header confirmed by the next, so a few KB of garbage no longer poisons a track; MPEG-2 field order follows picture_structure; H.264 1080i I/P field pairs are keyframes; HEVC arms CRA-to-BLA on gaps. TS demux skips duplicate packets, resyncs after a byte slip, honours transport_error_indicator.
- `mp4://` DTS follows ETSI TS 102 114 Annex E (`ddts` carries the stream's maximum rate; 96 kHz DTS-HD MA reads back as 96 kHz); video CTS is rounded to the nearest tick; `Mp4Reader` labels MPEG-audio `mp4a` as Mp3/Mp2.
- UDF: a corrupt directory FID is warned and stops that directory listing (the root keeps the entries before it, a subdirectory lists empty); AD chains are validated (`UdfAdChainTooLong`); fragmented Metadata Files are mapped. Directory images report `DirImagePlacement` / `DirImageFanout`. MPLS: a truncated play-item list keeps the items before the damage (warned; `MplsParse` only when none remain); a CLPI cut short of its 60-byte head still parses with an unknown (0) packet count, sized from the clip's extents. bdnav / dvdnav VM follows libbluray / libdvdnav.
- Labels: BD-J detection reads each jar once under a shared inflate budget and abstains on unreadable evidence; `clpi_audit` keys streams by (clip, PID).
- HD DVD: a title naming an absent or truncated clip is dropped; the `X!` AACS directory gates identify and scan and is stripped from extractions; oversized XPL is E6023.
- `Error::DirNameCollision` and `StreamLanguageUnknown` display with control characters escaped.

### Fixed

- A program-stream PES that opens inside one picture times the next picture commencing in it (ISO/IEC 13818-1 §2.4.3.7), not the one it opens in. A program stream packing pictures back to back gave each picture its successor's PTS, so MPEG-2 GOPs re-locked a frame off and an open GOP's leading B-pictures were dropped as after a join. DVD and HD DVD titles, which open a PES at each timed picture, are unchanged.
- `m2ts://` output of a multi-clip title rides the clip-join timeline like the MKV, MP4 and MPG sinks: the PTS no longer restarts at each join, and reordered video keeps its DTS after the first join instead of falling back to PTS only.
- An image title whose extent ends off the 3-sector AACS unit grid (an HD DVD `.EVO`) no longer fails E9030 at that extent's end: the sub-unit tail is read, passed when clear and refused (E7013) when it is part of an encrypted unit.
- Every AACS format takes one encryption decision in `KeyRing::acquire`: content its own detector reads in the clear needs no key and asks no source, whatever key files the disc declares (an HD DVD copy in the clear declaring several keys, and an FMTS disc whose forensic segments are also clear, no longer ask for or refuse on keys); encrypted content is keyed by the format's rules and refused (E7022 / E7032) when no source has the key.
- A zero read batch (`MuxOptions::default()` carries `batch_sectors` 0) is refused with `Error::MuxBatchSectorsZero` (E9085) on every path (live, session, ISO, URL) instead of spinning until Stop.
- A stopped or failed read can no longer finalise a truncated MKV / M2TS as a complete title; `extract` after a drive Stop leaves the file `.partial` instead of finalising zeros.
- DVDs with MPEG audio (common on PAL) ripped an empty track; anamorphic DVDs got wrong or missing subtitle languages; a partial angle-cell filter dropped cells.
- Blu-ray picture-in-picture PG entries no longer appear in the subtitle list; HD DVD triple-layer layer count and combo audio channel counts are correct; HD DVD XPL timecodes at 60fps timeBase run at 60000/1001.
- TrueHD channel labels keep the LFE split (3.0 was "2.1", 7.0 "6.1").
- A cleaning cartridge reads as no disc, so autorip no longer rips it; a drive becoming ready (04/01) is no longer "no disc".
- `mkv://` writer fails every later write and `finish()` after a frame write error and no longer panics; read-back counts malformed blocks and undecodable frames as lost data, rejects duplicate TrackNumbers and over 512 TrackEntries (`MkvSourceInvalid`), and treats chapters, tags and attachments as best-effort. PCM tracks without BitDepth use bounded read-ahead and a multi-block estimate.
- `Mp4Sink::write` after `finish()` fails E9071; `Mp4Reader` truncated 64-bit box size is E9049 and QuickTime v1 `esds` is found; `mp4://` no longer invents 48 kHz for reserved AC-3 / E-AC-3 / DTS rate codes.
- PGS clear events, durations over 30 s and gap handling; DVD-sub orphan continuations; chapter names escaped in WebVTT; TrueHD, DTS EXSS, MPEG audio free-format and `read_ue` edge cases; a first PES starting mid-frame drops the leading fragment.
- UDF stale cache window after a failed read; Stop is honoured in image scan, the FE re-read pause and READ CAPACITY retries; a `/dev/null` mapfile uses a private per-process temp dir; `extract` sanitises reserved file names and checks extent LBA arithmetic.
- `GET CONFIGURATION` honours Data/Additional Length and feature code; MODE SELECT list length is MDL+2; Windows SPTI timeout/alignment/bounce-buffer fixes; macOS DiskArbitration claim leak.
- Labels: Paramount "feature" matching, Criterion duplicate mappings, B/T language match, bdmt setNumber. Diagnostic opening capture no longer aliases track index 256 and above.
- `m2ts://` output now carries a PAT and an HDMV-registered PMT (PID 0x0100, repeated every 100 ms) declaring each track's stream_type, so FFmpeg and players identify every track: BD LPCM (0x80) decodes as `pcm_bluray` at the source depth instead of "unknown"/`mp3`. AAC is re-framed as ADTS from its AudioSpecificConfig (stream_type 0x0F; a config ADTS cannot signal is dropped and reported), MP2/MP3 are 0x03, and both use the MPEG-audio PES stream_id 0xC0.
- `m2ts://` output now carries a program clock: PCR packets on PID 0x1001 (the PMT's PCR_PID, BD-ROM convention) at most 100 ms apart, and every packet's TP_extra_header arrival time stamp on the same 27 MHz clock, at most 1 s ahead of its PES's DTS (it was 0). A timeline jump of more than 10 s restarts the clock with the discontinuity_indicator; PID 0x1001 is never given to a stream.
- `m2ts://` output keeps every raw_data_block of an AAC access unit taken from a multi-block ADTS frame: the ADTS header declares the block count (from the frame's duration) instead of one, which made decoders play only the first 1024 samples.
- Loose `m2ts://` input keeps AAC, MP2 and MP3 that other m2ts muxers declare as PES private data (stream_type 0x06): an MPEG-audio stream_id plus the ES sync names the codec. `mp4://` carries AAC, MP2 and MP3 (`mp4a` + `esds`) instead of skipping them.

## [1.7.7] — 2026-09-26

### Maintenance

- Replace comment-overflow documentation with concise source contracts and README instructions; enforce the shared comment policy in CI.

### Fixed

- Preserve PGS clear events so forced subtitles disappear and FFmpeg remuxing retains valid timestamps (#52).
- Reassemble AAC/MPEG audio frames, recognize standard transport audio types, retain opening audio and preserve MKV decoder delay/padding.

### Added

- FFmpeg interoperability validation on QA, using generated fixtures and decoded-content/timing comparisons.

## [1.7.6] — 2026-09-26

### Changed

- Version aligned to 1.7.6 for the unified release. No functional changes to this crate; the release is driven by the freemkv 1.7.6 Linux desktop shell (GTK4 + libadwaita) and the rip-finished desktop notification (issue #56).

## [1.7.5] — 2026-09-23

### Changed

- Version aligned to 1.7.5 for the unified release. No functional changes to this crate; the release is driven by freemkv-unlock mirroring the freemkv-firmware 0.9.0 ABI (the drive's `Ake` and `Bus` levers retired into a single `Encryption` lever).

## [1.7.4] — 2026-09-21
### Fixed

- BD-J / Java-menu main-title selection reworked (#45): a chapter-completeness failsafe, a BD-J menu-walk (parses the BDJO objects and jar manifests), and a stream-richness tiebreak now cooperate so discs driven by a Java menu pick the real main feature — keeping the Dolby Vision enhancement layer and all subtitle tracks — instead of a lower-id sibling playlist.
- PGS subtitles now get a synthesized `BlockDuration` on every block, fixing the "Timestamps are unset" mux error, plus a defensive HEVC NAL length-prefix guard (#52).
- keydb "no entry" is de-conflated into a true miss versus matched-but-no-usable-VID, and the disc hash is surfaced; adds `KeyStep.matched_entry` and `KeyStep.store_entries` (#46).

### Maintenance

- CI moved to the central reusable workflows.

## [1.7.3] — 2026-09-19

### Fixed

- MPLS title enumeration: the STN (stream number) table of the first PlayItem is now located past the multi-angle *angle block* instead of at the fixed offset 32. A multi-angle first PlayItem (e.g. a seamless-branch UHD title) carries `number_of_angles` extra 10-byte angle entries before the STN table, so the old fixed offset read the wrong bytes and misparsed the primary title's streams — the root cause behind autorip/CLI picking the wrong (or no) main feature on some UHD discs. Validated against a 92-disc real-media corpus with zero regressions (issue #45).

### Added

- `disc::read_structure_files()` — captures a disc's **structure metadata** (`BDMV/index.bdmv`, `MovieObject.bdmv`, `PLAYLIST/*.mpls`, `CLIPINF/*.clpi`, `BDJO/*.bdjo`, `META/DL/*.xml`, DVD `VIDEO_TS/*.IFO`) over any `SectorSource` (drive, ISO, `dir://`). No audio/video essence and no AACS keys are read, so the result is safe to attach to a bug report (a few hundred KB). Powers `freemkv info … --share` so a reporter can reproduce a title-selection issue without shipping the full ISO.

## [1.7.2] — UNRELEASED

### Fixed

- ISO imaging: the READ CAPACITY (disc-size) query is now retried, with a UDF partition-size fallback, and `image_read_sectors()` hard-errors (`EmptyImage`) when the size is unavailable instead of writing a silent 0-byte ISO reported as success. Fixes an intermittent empty ISO caused by a transient capacity-query transport failure (shared CLI/autorip engine).

### Changed

- Unified release with freemkv-unlock 1.7.2 (firmware ABI v2).

## [1.7.1] — 2026-09-14

### Changed

- Unified release with freemkv-unlock 1.7.1 (LibreDrive profile-match fix). No functional changes to this crate.

## [1.7.0] — 2026-09-02

### Fixed

- `mux/mp4`: the capped child-box scan treated any `size < 8` as a stop, which dropped a 64-bit `largesize` child box (`size == 1`, real length in the following 8 bytes) and every sibling after it; a `size == 0` (run-to-end) box was mishandled too. Both are now honoured, so an MP4/MOV whose boxes use 64-bit sizes is walked fully instead of truncated.

- Linux: `SgIoTransport::raw_command` clamped an over-length CDB with `cdb.len().min(16)` instead of routing it through the shared `checked_cdb_len` guard that `execute()` uses. Under SPC-4 a CDB's length is fixed by its opcode, so truncating one does not shorten the command — it sends a descriptor the drive will read as something else. An empty CDB was likewise unguarded, and went to the sg driver as a zero-length command descriptor. Unreachable — `raw_command` is private and its one caller passes a fixed 6-byte ALLOW MEDIUM REMOVAL — but it was the one transport path that did the thing the guard exists to prevent.
- Linux: the fd hand-off between a background recovery thread and `SgIoTransport::drop` had no release edge, so a recovery thread that published its fd after teardown had drained the slot was not guaranteed to observe `dead == true` and could leave the descriptor unclosed. `Drop`'s claiming `swap` was `Acquire` (a relaxed store, heading no release sequence) and the recovery thread's `compare_exchange` was `Release` (a relaxed load, acquiring nothing) — neither side alone was enough, and upgrading only one still leaks. Both are now `AcqRel`. Worst case was a leaked file descriptor on a transport already being torn down.

- Windows: `scsi::windows::list_drives` reached into the `rip`-gated `drive`/`identity` modules, so a scsi-only consumer (`default-features = false, features = ["scsi"]`) failed to compile — `--all-features` CI never exercised that combination. It now enumerates directly via `scsi::open` + `scsi::inquiry`, like the Linux and macOS backends. Surfaced by freemkv-firmware, which links libfreemkv scsi-only.

### Changed

- The Linux recovery-thread fd hand-off moved to `scsi::fd_handoff`, where it is compiled and unit-tested on every platform (`linux.rs` is built on one host only) and model-checked under `loom`. No public API change.

### Security

- Fixed a soundness bug (GHSA-j8ww-f5fg-9pmh, low severity): `PrefetchedSectorSource::into_channels` handed out a `Sender<Vec<u8>>` recycle channel whose buffers the producer re-exposed with `unsafe { Vec::set_len }` guarded only by capacity, so a downstream caller recycling a `Vec::with_capacity(n)` (len 0) could drive `set_len` over uninitialized memory — undefined behaviour reachable from safe code. The producer now uses `Vec::resize`, removing the `unsafe`; buffer pooling (the real cross-thread alloc/free win) is unchanged. No in-tree caller triggered it.

## [1.6.14] — 2026-08-31

### Changed

- Version aligned to 1.6.14 for the unified release.

## [1.6.13] — 2026-08-28

### Added

- Capture a few additional drive buffers during `info --share` collection on supported drives.

## [1.6.12] — 2026-08-27

### Fixed

- macOS: hold a DiskArbitration claim (plus a mount-approval dissenter) for the SCSI transport's lifetime so `diskarbitrationd` can't remount the disc mid-rip — the cause of the E1000 "disc stolen mid-rip" failure on macOS.

### Changed

- Comment and documentation cleanup.

## [1.6.11] — 2026-08-26

### Added

- Navigation-driven main-feature selection: selection now follows the disc's
  own on-disc menu/navigation logic — a Blu-ray HDMV navigation VM and a DVD
  First-Play resolver — to reach the main feature, instead of guessing by
  title size alone.
- Clip-set composite/decoy detection, so a title assembled from a composite
  or decoy clip set is recognized as such during selection.
- A feature-payload floor, giving main-feature selection a minimum-size
  sanity check.
- Normalized `DiscProfile` output.
- Vendor navigation-label parsing.
- Substantially expanded unit-test coverage across the navigation and
  clip-selection paths.

### Fixed

- Main-feature selection no longer picks an obfuscated decoy playlist over
  the real feature.
- Two rounds of code-audit hardening: navigation VM operand/field-offset
  conformance, navigation now abstains rather than guessing on an
  undecidable system-parameter branch, panic-safety fixes, log-escaping
  fixes, and expanded fuzz/test coverage.
- Direct disc reads (`disc://…`): `DiscStream` now threads a cumulative feed
  base offset into the demuxer (`feed_at`) for both the TS and PS paths and
  forwards it onto each `PesPacket`, so demuxed frames carry byte-exact source
  provenance (`SourcePos`). Without it, `SeamPlan::place` fell back to a PTS
  heuristic that a B-frame PTS reorder dip could misread as a `stepped_back`
  clip transition, dropping all subsequent video frames in multi-clip playlists.

### Changed

- Lowered the minimum supported Rust version (MSRV) from 1.97 to 1.94. This is
  the lowest toolchain on which `cargo build`, `cargo clippy --all-targets
  -D warnings`, and `cargo test --tests` all pass clean; CI toolchain pins were
  moved to match. (The crate's dependencies floor `cargo build` at 1.90, but
  clippy is only warning-clean from 1.94.)

## [1.6.10] — 2026-08-23

### Fixed

- TrueHD/MLP audio: on a source transport-stream discontinuity (lost or gapped
  packets, signalled by a continuity-counter break), the parser now drops forward
  to the next major-sync access unit before resuming, instead of splicing the
  post-gap audio mid-stream. MLP carries predictor + restart state across access
  units, so resuming mid-stream decoded against stale state and produced a
  decoder-choking seam — streaming decoders emitted a burst of "restart header
  sync incorrect" / "Invalid blocksize" errors and could flag the whole track
  corrupt. This mirrors the video path (resync to the next keyframe after a gap)
  and how the independent-frame audio codecs (AC-3, DTS, FLAC, AAC) already
  recover; the fix is guarded so it never arms before a validated major-sync
  baseline exists (no whole-track drop at stream head). The gapped instant itself
  is in the source and cannot be recovered, but the muxed track is now
  decoder-clean.

## [1.6.9] — 2026-08-22

### Changed

- Version aligned to 1.6.9 for the unified release. No functional changes to
  this crate; the release was driven by autorip (automatic per-episode TV
  ripping — each episode named `S{NN}E{MM}`, with TMDB runtime-aligned episode
  numbering across multi-disc seasons — a Manual Rename option, and a unified
  per-disc staging state file — see the autorip 1.6.9 notes).

## [1.6.8] — 2026-08-21

### Changed

- Version aligned to 1.6.8 for the unified release. No functional changes to
  this crate; the release was driven by autorip (webhooks now fire per pipeline
  stage — Rip / Mux / Move — with the Rip hook firing the moment the drive is
  free again, plus a Ripper-tab activity-banner fix so it also shows during
  moves — see the autorip 1.6.8 notes).

## [1.6.7] — 2026-08-21

### Changed

- Version aligned to 1.6.7 for the unified release. No functional changes to
  this crate; the release was driven by autorip (per-webhook event selection,
  a progress bar per moved artifact, and move-queue / webhook-error fixes —
  see the autorip 1.6.7 notes).

## [1.6.6] — 2026-08-20

### Changed

- Version aligned to 1.6.6 for the unified release. No functional changes
  to this crate; the release was driven by autorip (webhooks may now target
  private/LAN addresses — see the autorip 1.6.6 notes).

## [1.6.5] — 2026-08-20

### Fixed

- **On some Blu-ray/UHD titles the picture stopped short of the declared
  end.** When a title is stitched across a clip seam, freemkv drops video
  after the join until it sees a fresh keyframe it can restart decoding
  from. It only recognised one kind of keyframe (an IDR frame), but a
  Blu-ray's final segment can open on a different kind of self-contained
  frame instead — so on those discs the restart point was never
  recognised and every remaining frame to the end of the film was
  dropped, losing up to a group-of-pictures-plus tail of picture. That
  kind of frame is now recognised as a valid restart point, matching how
  the HEVC path already worked, so the tail is kept. HEVC and DVD titles
  were never affected.

- **A split HD-DVD feature could be exported as half the film while still
  claiming the full running time.** A feature stored across parts (for
  example `FEATURE_1.EVO` + `FEATURE_2.EVO`) is composed back into one
  title. If a part resolved with no usable data — a zero-length file, or
  an extent map that yielded nothing — that part was neither used nor
  flagged, so the feature was quietly composed from the surviving parts
  alone, still advertising the whole runtime, and exited success with no
  log. The missing part is now marked unusable and logged under its own
  code (E6019), so half a movie can no longer be presented as a whole one.

- **A Blu-ray title with an unreadable clip could be exported short while
  still reporting the full running time.** A scratched or malformed
  clip-info (`.clpi`) sector, or a clip whose extents could not be
  resolved (a bad sector, a broken allocation chain, an embedded-data
  file), was silently skipped — but the title's duration had already been
  counted from the playlist, so it shipped short of the runtime it claimed
  at exit success, with nothing logged. Previously only one narrow failure
  kind counted; now every unresolvable clip drops the title and warns with
  the read's own error code. A truly absent optional file (such as the 3D
  `.ssif` on a 2D disc) is still treated as benign.

- **Pressing Stop during a disc scan could leave the disc looking like it
  holds fewer titles than it does — or none at all.** Once cancelled,
  every remaining drive command fails, but the Blu-ray and DVD title
  enumerators treated those failures as ordinary skips: the Blu-ray scan
  returned a truncated title list and the DVD scan returned zero titles,
  both at exit success, so a cancelled scan was indistinguishable from a
  disc that simply held that many titles. A cancel is now propagated as an
  error out of every enumerator and at every read site, so it can never be
  cached, displayed, or ripped from as if it were the real disc. HD-DVD
  already behaved this way and is the model the others now follow.

- **A decrypted HD-DVD could be refused with a DVD copy-protection error
  (E7023).** HD-DVD and DVD share the same MPEG program-stream container,
  and the scramble detector mistook an HD-DVD navigation packet for a
  CSS-scrambled sector — so a good, already-decrypted HD-DVD was reported
  as carrying an unrecoverable CSS key and hard-failed, sending anyone
  triaging it hunting for a missing DVD key on a disc that never had one.
  The detector now excludes the structural packet types that CSS never
  scrambles, identified from a field that is readable even on ciphertext,
  so a decrypted HD-DVD scans clean. The DVD CSS crack is unchanged and a
  genuinely scrambled, uncrackable DVD still hard-fails as before, so
  ciphertext can never be muxed as plaintext.

- **A file with an allocated-but-never-written region could splice
  undefined sectors into the rip.** The UDF reader treated an
  allocated-but-unrecorded extent as ordinary content and read whatever
  happened to be on those sectors into the output, and it decoded
  embedded-data files (which store their content inline, not as a sector
  map) as if their bytes were an extent list, pointing the reader at
  unrelated sectors. Such extents are now refused when they actually
  occupy space, and embedded files are handled as their own case; a
  legitimately zero-length file still reads as empty rather than dropping
  its title.

- **Audio and subtitle tracks in many languages were all labelled
  "undefined."** The language mapping recognised only a handful of codes
  and collapsed fifteen others to `und`. Every ISO 639-1 language code is
  now mapped, so those tracks carry their real language. The DVD subtitle
  colour palette, which was written in the wrong order, is also corrected.

- **If the disc read-ahead thread died mid-rip, a whole title could be
  fabricated and reported complete.** A prefetch producer that terminated
  returned an end-of-data signal that the reader legitimately read as a
  short read and zero-filled, so a failed read could be papered over with
  zeros and the pass still reported as successful. It now reports a
  distinct source-terminated error instead. Dead-bus drive faults are
  likewise classified rather than flattened, so the wedged-drive recovery
  path can see them, and the drive now responds to Stop during spin-up and
  spin-down instead of staying deaf for up to ~30 seconds.

- **A holed extraction could climb to a clean 100% on the live progress
  channel.** The progress feed hardcoded its unreadable-byte count to zero
  and counted every zero-filled hole as good data, so a progress-only
  consumer saw a damaged extraction finish spotless — even though the
  authoritative result was already truthful. The real good/unreadable
  split is now threaded through the live channel. Separately, an
  unreadable HD-DVD authored clip order is now logged with its error code
  instead of being silently discarded before falling back to the
  per-clip heuristic.

### Security

- **Bounded several unbounded amplification axes in the HD-DVD and Blu-ray
  scanners.** A crafted disc could drive the playlist nesting depth, the
  title count, and the clips and chapters per title without limit, and
  could force a repeated clip-name fallback probe — each of which alone
  left the worst-case scan unbounded. All now carry positional caps (512
  titles and clips, roughly ten times any retail disc) and the fallback
  probe is memoized. No effect on a well-formed disc.

### Changed

- **How freemkv picks the per-platform drive code was consolidated, with
  no change to reading a disc.** The drive layer chose its
  operating-system-specific module separately inside each entry point; it
  now selects that module once, so a new entry point cannot silently
  forget a platform. Purely internal.

## [1.6.4] — 2026-08-15

### Fixed

- **On a few Blu-ray/UHD titles the sound ran on for half a minute after the
  picture had ended.** A disc stores each part of a film as a clip, and the
  playlist marks exactly where that clip's content begins and ends. Where a
  title is a single clip, freemkv trimmed the picture to those marks but not the
  sound — and some discs leave extra audio in the file past the end mark (a
  quiet fade authored after the last frame of picture). That trailing audio was
  copied through, so the file claimed one running time while carrying up to ~36
  seconds more sound than picture. Measured on `The Bourne Supremacy`: the
  picture ends at 1:48:26 as declared, but every sound track ran to 1:49:02.
  Single-clip titles are now trimmed to their playlist marks the same way
  multi-clip titles already were, so sound and picture end together at the
  declared duration. A title that had no extra material past its marks is
  byte-for-byte unchanged. Multi-clip titles were never affected.

- **A multi-title-set CSS DVD could descramble one title set under another
  set's key.** When a DVD's second title set resisted the keyless title-key
  recovery, the decrypt fell back to the disc-wide key instead of failing —
  writing a corrupt title behind an intact header and reporting success at exit
  0. A failed recovery is now a hard error, the same as every other path in the
  crate already does; ordering makes the recovery more likely to succeed but
  cannot make a failed one safe.

- **A disc whose stream language field was all-zero could abort the whole track
  export.** An all-zero language code (the ordinary "undefined" value on real
  discs) put a NUL byte into a demux output filename and failed file creation
  before a single track opened. Control bytes in that field are now sanitised
  the same way the rest of the name already was.

### Security

- **Bounded the last unbounded attacker-controlled list in the DVD label
  parser.** A crafted IFO could grow the forced-subtitle index list without
  limit; it now carries the same positional cap as the neighbouring command
  lists. No effect on a well-formed disc.

## [1.6.3] — 2026-08-10

### Changed

- **Six crates that were never used have been removed, and nothing about reading
  a disc has changed.** They were declared as dependencies but referenced
  nowhere, so they were compiled into every build for nothing. The rest were
  aligned with the versions the other freemkv crates use.
- **Two complete AES implementations were being built into the product.** Two
  different releases of the cipher crates had been pulled in by different parts
  of the tree and both were compiled. They are now one.

## [1.6.2] — 2026-08-08

### Fixed

- **A stray moment of sound at the end of an HD-DVD title, and a click at every
  chapter break on a DVD.** Both came from the same thing. A disc's sound and
  picture do not arrive in lockstep, and where a title is stitched from
  segments, a few frames of sound can reach the muxer just before or just after
  the picture that marks the join. Those frames were timed against the wrong
  segment. On one HD-DVD title a single trailing sound frame was placed at
  3h33m in a 1h47m film. On a DVD, roughly half a second of sound was squeezed
  into an instant at each of eight chapter breaks — audible as a click, eight
  times in an eight-minute title. Sound is now timed against the segment it
  belongs to. Measured on both discs: the stray frame lands one frame after its
  neighbour, and the DVD's collapsed runs and jumps are gone, with picture
  timing unchanged to the millisecond. Blu-ray was never affected.

## [1.6.1] — 2026-08-07

### Added

- **A disc image can be decrypted without the disc.** `iso://In.iso
  iso://Out.iso` writes a decrypted image from an encrypted one. Ripping from a
  drive is unchanged and still uses the recovery path, because multi-pass retry
  and damage handling exist for media that returns read errors — a file does not.
- **A disc kept as a folder can be read directly.** An extracted `VIDEO_TS` or
  `BDMV` folder works anywhere an image does, as a source or a destination.
  A decrypted backup is judged by its content, not by whether a leftover `AACS`
  directory is present. 3D folders are refused rather than silently mishandled.

### Fixed

- **Blu-ray titles built from several clips ran minutes long, with sound
  drifting ahead of picture.** Such discs store the feature as a chain of clips
  and use the playlist to say which part of each to play. Those marks were never
  read, so skipped stretches became dead time and overlaps put the same moment
  on the timeline twice. One title declared 2h11m and contained 2h13m; the worst
  ran 13 minutes long, with audio adrift from about half an hour in. Every track
  is now placed by the byte offset it was read from, so each clip contributes
  exactly the span the playlist gives it. Measured on four affected titles:
  timelines now land within 12 ms of the declared runtime. Single-clip titles,
  DVDs and HD-DVDs were never affected.
- **A decrypted DVD image could lose most of its title list.** The scrambling
  test read two flag bits and nothing else, which is only meaningful inside an
  MPEG-2 pack. Applied to arbitrary sectors it also matched IFO and filesystem
  structures: on a real disc it destroyed 1912 bytes of the sector carrying
  `TT_SRPT`, so a disc enumerating 38 titles produced an image enumerating 10,
  silently, at exit 0. Descrambling now requires a pack start code.
- **Chapter marks and durations on NTSC DVDs ran about 0.1% short** — some
  3.6 seconds per hour, so a mark near the end of a feature could land seconds
  before the scene it names. DVD times are timecode, and NTSC timecode ticks
  every 30 frames while the video runs at 30000/1001 fps. They are now converted
  through an exact frame count. PAL discs were never affected.

  Reported and fixed by AnimeFN (freemkv#25, libfreemkv#1).

## [1.6.0] — 2026-08-03

### Fixed

- Forced-subtitle labels from one vendor's disc metadata were being read as a
  plain flag instead of the multi-value field they actually are, causing some
  full dialogue tracks to be mislabelled "forced" while the real
  forced-narrative tracks were dropped. The field is now decoded correctly, so
  only genuine forced tracks are flagged.
- Content-based forced-subtitle detection previously only sampled the very
  start of a title, where a feature typically has no subtitles yet, so it
  never contributed a verdict. Sampling is now spread across the whole title,
  so a genuine forced track is reliably found.
- A caching bug could apply a partial read's "no forced subtitles here"
  result to an entire disc region, incorrectly suppressing detection on other
  titles that share the same underlying video. Cache entries are now scoped
  to the coverage they actually observed.
- Content-based forced detection no longer promotes a track to "forced" from
  a single flagged subtitle event; it now requires corroborating evidence,
  reducing false positives on discs where only a fraction of a track's
  subtitles are flagged.
- The muxer previously could only add a "forced" flag from vendor metadata,
  never remove one, so a wrongly-labelled track stayed wrong even after
  content analysis proved otherwise. Content evidence can now clear an
  incorrect forced flag as well as set one.
- A generated `.fvi` sidecar index used to report itself as its own source
  file rather than the disc or file it was generated from; it now records
  the real source.
- Fixed several vendor label-parsing bugs across multiple disc authoring
  formats that could apply the wrong language, forced, SDH, or commentary
  flag to a stream — including labels bleeding across titles on discs with
  differing stream layouts, labels merged in with the wrong numbering, one
  parser reading past the end of a title's label list and picking up
  unrelated menu content, and an unrecognized entry silently shifting every
  later label onto the wrong stream. Streams are now bound by identity rather
  than position, and an unlabelled track is preferred over a mislabelled one
  where the correct binding can't be determined.
- Added a missing vocabulary entry for a forced-narrative subtitle marker
  that was previously dropped silently; an unrecognized marker now produces
  one aggregated warning instead of vanishing.
- A key-service outage was previously indistinguishable from "this disc has
  no key" in the reported error. Separate error codes now distinguish an
  unreachable service, a rejected request, and rate limiting from a genuine
  no-key result.

### Breaking

- `Resolution::pixels()` now returns `Option<(u32, u32)>` instead of a bare
  tuple, so "unresolved" can no longer be mistaken for a real 0×0 value.
  Callers now have to decide what an unresolved resolution means for them.
- `DiscSession::into_drive()` now returns a `Result` instead of panicking
  when called on a session whose drive has already been taken.
- Removed the unused `DiscSession::drive()` / `drive_mut()` accessors.
- Removed an internal, unused clip-info parsing path with no callers
  anywhere in the toolchain.
- Added new error codes **E9055**, **E9056**, **E9057** for unresolved MP4
  resolution and sync timeout/worker-loss conditions. Front-ends rendering
  error strings need entries for all three.

### Added

- A new high-level orchestration API (`mux_stream`, `DiscSession`) drives the
  full read → decrypt → demux → write pipeline behind a single call, so
  front-ends no longer need to hand-roll it.
- Per-title stream selection lets a caller prune which audio/subtitle tracks
  get muxed, by track identity, before the mux runs.
- New typed iterators for a title's audio, subtitle, and video streams.
- `MuxOptions` gained a configurable per-call write-pipeline deadline.

### Changed

- The disc-recovery strategy (retry, patch, damage classification) moved out
  of this library into a new `freemkv-engine` crate; libfreemkv now keeps
  only the raw read/decrypt primitives and leaves recovery policy to callers.
- A handful of internal APIs were made public to support the new engine
  crate as a consumer.
- New typed error-classification helpers are now exported at the crate root.

### Fixed

- An undecryptable CSS DVD previously reported success after silently
  skipping every title; a disc-wide decrypt failure is now a hard error
  instead.
- A corrupt `mkv://` input is no longer treated as a title worth silently
  skipping — malformed input now reports as an error rather than an empty
  result.
- AACS 2.1 forensic key resolution now runs once per disc instead of once
  per title, removing a large number of redundant key-service requests and
  disc reads that were previously repeated on every playlist of a
  multi-title disc.
- An internal correctness audit fixed several mux issues: incorrect DTS
  frame drops, TrueHD channel counts understated on AACS discs, a read fault
  confused with a wrong decryption key, multi-title keying edge cases, and a
  user-initiated stop being reported as an error instead of a clean
  cancellation.
- Fixed several UDF filesystem parsing bugs: deleted files and directories
  could still be read as if present (in the worst case breaking enumeration
  of the whole disc volume); the metadata location is now read from its
  authoritative on-disc field instead of assumed; a transient read glitch
  while locating it is no longer mistaken for "not a valid disc"; file
  locations on fragmented files no longer point at unallocated space; and a
  filesystem-structure fallback now retries based on whether data was
  actually found.
- A disc sector known to need re-decryption is no longer decrypted with a
  stale key that produces silently wrong output; it now fails cleanly
  instead.
- An encrypted unit outside every known key range is no longer silently
  counted as successfully extracted.
- Frames dropped during a video resync, and discards from the oversized-frame
  safety net, are now correctly counted and correctly trigger the following
  unit's resync.
- An MP4 video track with no resolvable resolution is now refused rather
  than written as a broken, unplayable track.
- Subtitle/commentary label selection for one vendor format no longer
  depends on unordered internal iteration, which could otherwise produce
  different labels between runs of the same disc.
- A cancelled rip during the final disk sync is no longer reported as a
  hard I/O failure.

### Tests

- The test suite grew to just under 3,000 tests this cycle, and a rare
  intermittent failure caused by a logging-capture race was fixed.

## [1.5.2] — 2026-07-22

### Fixed

- TrueHD 7.1/Atmos channel correction now works on AACS-encrypted Blu-ray/UHD
  discs; it previously silently failed on every such disc and fell back to
  an understated 5.1 channel count.
- AACS 2.1 discs no longer hard-fail when ripping a menu/extras title that
  carries no forensic key segments; such titles now fall back to the disc's
  base key.
- Multi-key AACS extraction now decrypts each clip with its own key instead
  of one key for the whole disc, which previously produced garbage output
  for secondary content.
- A trailing partial encrypted block now fails loudly instead of being
  silently written out as unencrypted-looking garbage.
- CSS-encrypted DVDs no longer mux to garbage: every read path now resolves
  the correct per-title key at read time, an uncrackable title now fails
  loudly instead of passing through scrambled data, and a user-initiated
  stop during key cracking is reported as a clean stop.

### Changed

- DVD scanning no longer cracks a title key up front, since the key is
  per-title rather than per-disc; this also speeds up scanning a CSS DVD
  from about 25 seconds to about 6.
- The DVD entry in the unlock report is renamed from "CSS" to "DVD".

## [1.5.1] — 2026-07-20

### Fixed

- TrueHD audio was being silently dropped entirely (and could send players
  into a memory spiral) due to a checksum bug that made the parser reject
  every audio frame as corrupt. The checksum is fixed; titles ripped while
  this bug was present need a re-rip.
- HD DVD AACS key files are now found regardless of the authoring studio's
  chosen directory/filename convention, instead of only the most common
  layout.
- HD DVD multi-title decryption now reads keys at the correct record size,
  so discs with more than one protected title decrypt all of them instead of
  just the first.
- A disc with marginal, borderline-readable sectors could previously "rip
  clean" while silently containing corrupted data. Such reads are now
  flagged and retried, so a marginal spot either recovers cleanly or is
  reported as an honest gap.

## [1.5.0] — 2026-07-19

### Added

- MP4 can now be used as a source (`mp4://`), for a frame-exact round trip
  into any other output format.
- Native MP4 output (`mp4://`) — rip straight to a play-everywhere MP4 with
  no external transcoder. It's a compatibility export, not an archival
  format: tracks MP4 can't hold (TrueHD, LPCM, bitmap subtitles) are excluded
  with an explicit itemized report rather than silently dropped.
- Five new extraction destinations for pulling one part of a title out on
  its own: video-only, audio-only, and subtitle-only file exports, a
  chapter-markers sidecar, and a full title-structure JSON export.
- Corrupt audio frames are now dropped instead of muxed as decoder-choking
  glitches, across every supported audio format, while keeping audio/video
  in sync.
- Forced subtitles can now be detected directly from subtitle content, not
  just disc metadata, so discs that don't flag them are handled correctly
  too.

### Changed

- The JSON export now includes the complete resolved title model — video,
  audio, and subtitle details, the clip list, and chapter names.

### Fixed

- TrueHD: brief bursts of stream damage no longer discard an entire track or
  shift the audio that follows.
- Free-format MP2/MP3 audio, a legal but less common encoding mode, is no
  longer rejected.

## [1.4.5] — 2026-07-18

### Fixed

- AACS 2.1 forensic discs now mux to a clean single-variant stream instead
  of interleaving foreign forensic data, which previously caused visible
  playback glitches and dropped good frames around each forensic segment.

### Changed

- Types carrying decryption key material now redact their debug output, so
  a key can no longer end up in a log or crash message.
- Hex parsing is now centralized and case-insensitive (previously an
  uppercase-prefixed key value could be silently dropped).
- Internal-only APIs were narrowed in visibility; no behavior change.

## [1.4.4] — 2026-07-17

### Fixed

- Online key lookups were being silently skipped before ever reaching the
  key service, because too few content samples were gathered. The minimum
  sample count now has a compile-time floor so this can't regress.

### Changed

- The set of samples used to build an online key request is now validated
  at construction time rather than by a runtime check that could be
  forgotten.

## [1.4.3] — 2026-07-17

### Changed

- The minimum sample count required for an online key request now has one
  shared definition across crates.
- The online key-service reply is now parsed as a list, supporting both an
  ordinary single key and a full forensic key set.

### Added

- Forensic-disc online key queries now sample from one consistent,
  deterministic segment instead of an arbitrary one.

## [1.4.2] — 2026-07-15

### Fixed

- Fixed a bug where content that decrypted successfully but didn't parse as
  clean video could cause the mux to null out good video and repeatedly
  re-query the key server for a key it already had.

### Changed

- Decryption is now a single, pure operation with no fallback behavior baked
  in; whether decrypted output "looks like" valid video is now a separate,
  caller-decided concern rather than conflated with decrypt success.
- The pass/fail threshold for judging decrypted output as valid was
  tightened.

## [1.4.1] — 2026-07-14

### Fixed

- The mux no longer discards an entire block of good video over a single
  defective packet; a small minority of bad packets in an otherwise-good
  block is now tolerated instead of blanking the whole block.
- 3D Blu-ray (MVC) track signals are now derived from one shared source, so
  they can no longer disagree with each other, and a track is only flagged
  3D when that data is actually available.

## [1.4.0] — 2026-07-13

### Added

- **Blu-ray 3D (MVC) support.** A 3D disc now rips to a single MKV video
  track preserving both eyes, remuxed with no transcoding or side-by-side
  conversion. Verified against a retail 3D Blu-ray disc, with the base (2D)
  view byte-identical to a standard 2D rip.

## [1.3.2] — 2026-07-10

### Added

- Laid groundwork for AACS 2.1 forensic-variant support: the library can now
  identify a disc's forensic variant and classify each block accordingly,
  ahead of full decrypt support landing.

### Fixed

- Corrected a misread field in the AACS 2.1 segment table that had been
  treated as a segment number when it actually identifies the forensic
  variant.

## [1.3.1] — 2026-07-10

### Licensing

- Relicensed to the MIT License from 1.3.1 onward (releases through 1.3.0
  remain AGPL-3.0).

### Added

- HD-DVD title composition now reads authoritative data from the disc's own
  playlist (clips, duration, name, chapters) instead of guessing from clip
  names, with the old heuristic kept as a fallback when no playlist is
  present.

## [1.3.0] — 2026-07-08

### Added

- AACS 2.1 (FMTS) is now recognized and scanned as its own disc format
  rather than misread as plain UHD; the bulk of a 2.1 disc now rips
  successfully, with only the not-yet-supported forensic segments skipped as
  expected loss.
- The AACS 2.1 media-key derivation chain now runs end to end against
  reference data.
- Initial HD-DVD support: HD-DVD is now detected as its own format and its
  video/audio content muxes through the pipeline. Title composition is
  still heuristic — a disc that authors two features under one naming
  convention may present as a single title.
- Program-stream video formats (H.264, VC-1, HEVC on HD-DVD/older discs) now
  get correctly reconstructed per-frame timestamps instead of colliding
  decode timestamps.
- Stream-label detection is now more robust to differing disc authoring,
  with a last-resort fallback that reads menu-artwork languages.
- Loading and saving a key database no longer drops AACS 2.0 host
  credentials on a round trip.

### Changed

- MPEG-2 parsing now shares the same frame-reassembly code as the other
  video codecs, with no change in output.
- Decrypt-failure handling is now unified across encryption schemes rather
  than handled separately per scheme.
- The internal AACS module was reorganized into smaller, focused modules;
  no behavior change.

### Fixed

- Main-title selection now picks the largest title by physical size rather
  than by clip count, so a disc that splits its main feature across many
  small chapter clips is no longer mis-ranked behind a shorter virtual
  composite.
- A fresh-rip ISO write failure at final sync is no longer silently
  swallowed.
- A transient read failure while parsing one clip's info no longer
  suppresses that clip's data for a different title that references it.
- Reverify downgrades that fail to save are now logged instead of silently
  discarded.
- The CLI now sanitizes on-disc metadata (title, labels) before printing
  it, so a malicious disc can't inject terminal control sequences.
- A key-database entry is now validated with the same rule the parser uses,
  so invalid content can no longer be saved as if it were valid.
- autorip now recovers cleanly from a poisoned lock instead of crashing the
  rip thread, and correctly counts resume passes.
- Several smaller fixes: stream numbering, AACS key-source classification,
  discontinuity flagging on a dropped frame, and early-disconnect detection.

### Performance

- Decrypt thread count is now resolved once and cached, instead of being
  recomputed on every call.

## [1.2.2] — 2026-07-04

### Added

- AACS 2.1 Media Key Variant support is now based on the real record types
  found on variant discs, replacing an earlier placeholder that matched no
  real disc.
- Added a single shared function for deriving any AACS key-ladder rung from
  device/processing/media keys, so every consumer uses one hardened
  implementation instead of re-deriving it themselves.

### Fixed

- Fixed AACS device-key fallback derivation, which had been silently broken
  and unusable for both callers that relied on it.
- autorip no longer reports a down key service as "no key found": it now
  probes for a transient outage, retries with backoff, and reports
  "temporarily unavailable" instead of the permanent no-key state.

### Performance

- AACS processing-key resolution on UHD discs is roughly 15× faster,
  dropping from about 37 seconds to about 2.4 seconds.

### autorip

- Move-queue errors in the System tab can now be dismissed individually or
  cleared/refreshed in bulk, without restarting the container.

## [1.2.1] — 2026-07-02

### Fixed

- DVD DTS audio no longer muxes with non-monotonic timestamps, which some
  strict validators rejected. Each frame's duration is now derived from its
  own header instead of sharing one timestamp across multiple frames packed
  into the same container packet. Genuinely corrupt source audio is still
  passed through rather than dropped or fabricated.

## [1.2.0] — 2026-07-01

### Breaking

- The disc's AACS version is now threaded through the key-resolution API as
  an explicit value, since key layout differs by version. This is a
  source-breaking change for external callers of `DiscInputs`,
  `DiscInputsCtx::new`, `read_aacs_inputs`, and `PassProgress`. In-tree
  consumers are already updated.

### Added

- Pass-N marginal-sector recovery gained a roster of specialized recovery
  techniques (read speed, cache bypass, alternate traversal orders) that are
  automatically re-ranked per rip based on which ones are actually working
  on that disc.
- Added an opt-in flat-pool recovery scheduler as an alternative to the
  tiered recovery ladder, useful for discs with heavily hardened residual
  damage.
- Progress reporting now includes a fully-rendered bad-range drilldown
  (chapter, movie-time offset, at-risk time) computed by the library, so a
  client can render the disc map without parsing internal state itself.
- Added a breadth-first "fast capture" patch mode that grabs all readable
  blocks across every bad range in one pass before falling back to slower
  per-sector recovery.
- Mux loss concealment: a block that genuinely can't be decrypted no longer
  passes ciphertext through or produces a broken frame — it's concealed
  cleanly and the codec layer drops forward to the next keyframe, so the
  loss is logged but the output file still decodes cleanly.
- Added a report of which unlock mechanisms (firmware, AACS, CSS) actually
  ran during a given rip.

### Changed

- All hex parsing (keys, IDs) now goes through one shared parser instead of
  several ad-hoc ones.
- AACS sampling and Media Key Block parsing are now more tolerant of
  unusual disc layouts.
- `Disc::inputs()` is now the single source of a disc's AACS inputs,
  replacing several duplicate readers.
- Pass-N recovery was rebuilt as a bounded handler chain — fast jump-ahead
  scanning, then bisection to find exact bad-block boundaries — that can no
  longer hang indefinitely on a wedged drive, with automatic wedge
  detection and recovery.

### Fixed

- DVD DTS/LPCM audio tracks that weren't the disc's first audio stream no
  longer mux silent; stream routing is now based on position rather than an
  incorrect per-codec assumption.
- ISO muxing no longer drops real video at the end of an encrypted content
  fragment; padding at a fragment's tail is now handled separately from
  genuine decrypt failures.
- ISO online key resolution now correctly sends the Media Key Block with
  the request; previously a large-file read limitation left it empty,
  causing every request to be rejected.
- Read-time key fetches now parse the key file at the correct stride for
  the disc's own AACS version, instead of assuming the newer layout.
- A key-service request that returned nothing for one encrypted unit no
  longer blocks fetching a different unit on a multi-key disc.
- Fixed a potential crash from non-saturating arithmetic on a corrupt-disc
  sector address near the numeric limit.
- Audio decoding no longer corrupts across a stream discontinuity (a
  channel change, dropped data, or a concealed gap); the audio parsers now
  resync the same way the video path already did.
- Drive firmware unlock, which raises read speed to normal, was being
  skipped for all DVDs, so every DVD rip ran at a throttled speed. It's now
  applied to every disc type.

## [1.1.0]

### Added

- Added a post-read decrypt-verify gate: every decrypted unit is now
  checked for validity before being accepted, closing a class of "silent
  bad read" where a sector reads fine but its decrypted content is subtly
  wrong. It only ever downgrades a read it's confident is bad — anything
  uncertain is left untouched.
- Every user-facing error now shows its error code, with a new Error Codes
  reference page listing the cause and next steps for each one, in all
  supported languages.

### Changed

- AACS decryption acceptance is now strict (requires all sync markers
  valid) rather than a majority-vote heuristic, which could let a wrong key
  coincidentally pass and silently corrupt a unit.
- Key-database download/save logic moved out of the core library into the
  keysources crate.

### Fixed

- An AACS content-certificate flag was being read from the wrong bit,
  which could defeat a safety check meant to refuse decrypting
  encrypted-bus content with no bus key.
- DVD rips now start on the actual movie instead of the disc's menu
  screens, correcting a title-start offset that was applied incorrectly.
- Several container-metadata correctness fixes: unspecified color info,
  subtitle wipe behavior, and sidecar byte-offset alignment.
- Multi-part (fragmented) files in the directory-extraction path no longer
  have later fragments silently written as zero-filled holes; the alignment
  base is now recalculated per fragment.
- Distinguished "AACS key material present but Volume ID unavailable" from
  a genuine no-key error, so the two are now reported separately.
- autorip's key-database writes now go to the correct configured path in
  every code path (auto-download, refresh, manual update, startup check).
- Hardened crash-safety of directory extraction and key-database writes.
- Windows-reserved filenames in a disc's file tree are now safely renamed
  on extraction instead of aborting.
- `--version` and the app-name fields written into every MKV now always
  agree, since both derive from one shared value.
- A rare false frame-split in DTS-HD Master Audio decoding is fixed.
- TrueHD decode timestamps no longer step backward under certain
  source-timing conditions.

### Tests

- 58 new tests added across the toolchain this cycle.

## [1.0.0-rc.5.3]

### Added

- `dir://` output: write a decrypted file tree straight from a disc or ISO
  instead of a single muxed file.

### Changed

- Key-source error messages no longer assume a local key database is the
  only possible key source.
- The default key-database location is now next to the executable for the
  CLI (the server keeps its own path).
- Simplified command-line flags (dropped a short flag alias and a redundant
  device flag).

### Fixed

- The tool now fails loudly on missing keys or bad input instead of
  silently writing an undecrypted file.

## [1.0.0-rc.5.2]

### Fixed

- Reverted an experimental interlaced-video timing field that had been
  added to try to fix frame-rate display on Windows; testing showed it made
  things worse (some players reported half the actual frame rate), so it's
  removed. The original interlaced flags remain correct.
- Fixed audio-track selection on DVDs with non-standard sub-stream
  ordering, where the main 5.1 mix could be muxed under the label of a
  quieter down-mix track; each stream's actual channel count is now probed
  from the disc rather than assumed from position.
- Fixed a "decryption failed" error on some large AACS Blu-ray titles,
  caused by measuring encryption alignment from the start of the disc
  instead of from each clip's own start.
- The direct disc-to-MKV path now gives a marginal/transient sector its
  full recovery budget before giving up, matching the more thorough
  multi-pass rip path.
- Fixed 4K decode glitches (dropped reference frames) at non-seamless clip
  joins.

### Changed

- The keysources crate is now a pure key lookup; the disc-reading and
  key-validation logic that used to live there moved into the core library.

### Added

- Diagnostic logging (`--log-level 3`) now dumps actual written track
  metadata and the first ~100 frames of a track, to help diagnose
  player-compatibility issues from a log file alone, without needing the
  original disc.

### Verified

- Confirmed, with no code change needed, that DVD opening-frame and
  still-frame handling was already correct, closing out a suspected bug.

## [1.0.0-rc.5.1]

### Fixed

- CSS-protected DVDs on drives that enforce authentication no longer
  produce an empty file or hang; the drive-unlock handshake now runs before
  any data read.
- Keyless CSS title-key recovery now always runs, instead of being skipped
  on certain drive/disc combinations.
- A CSS disc that authenticates but yields no valid title key now fails
  with a clear error instead of writing an empty output file.
- DVD audio channel count is now read from the actual audio bitstream
  rather than disc metadata, so the reported channel count always matches
  what's really there.
- Interlaced video now emits the field-duration metadata Windows uses to
  determine frame rate, fixing incorrect frame-rate reporting on Windows.
- Per-track bitrate tags are now populated so players and file browsers can
  show them without reading the whole file.
- Fixed interlaced field order (was reporting bottom-field-first when the
  source is top-field-first).
- Fixed a DVD bug where a per-title menu screen (e.g. a ratings notice) was
  being prepended to the start of the movie.

### Changed

- The AACS authentication handshake is no longer attempted on DVDs, since
  it never applied to CSS-encrypted media.

### Added

- Structured disc diagnostics available at `--log-level 3`, giving a
  single-command snapshot of disc structure for troubleshooting.
- Reduced routine per-operation log volume.

### Known issues

- Audio track selection can pick the wrong track on discs with
  non-standard substream ordering (e.g. a stereo track instead of the
  intended 5.1); a workaround is documented, and a fix is tracked for the
  next release.

## [1.0.0-rc.4.2]

### Fixed

- Improved Windows file-durability handling: directory sync is now a no-op
  on Windows instead of logging a spurious warning, and file flushes now
  use a read-write handle so they no longer fail on Windows.

## [1.0.0-rc.4] — UNRELEASED

An audit-driven round of correctness, durability, and Windows-transport
fixes. No API changes.

### Fixed

- Partial decryption failures are now correctly counted as loss instead of
  appearing as a perfect rip.
- Key-database and resume-checkpoint writes are now fully durable (atomic
  write + fsync).
- Several error-classification fixes so the reported cause of a failure
  matches what actually happened (connection error vs. parse error, missing
  directory, preserved underlying I/O errors).
- A failed capacity check no longer silently falls back to treating the
  disc as zero-sized.
- An abandoned pipeline can no longer finalize output for a session that
  was already given up on.
- Several Windows SCSI transport fixes (struct layout, field width,
  oversized batch handling, error surfacing).
- A partially-read title now reports accurate loss in its byte count.

### Changed

- Per-read trace logging was demoted to a lower verbosity level so it
  doesn't flood a debug log.

## [1.0.0-rc.2]

Second release candidate for 1.0. Adds keyless DVD/CSS support and correct
DVD video, on top of security and recovery hardening.

### Added

- Keyless DVD/CSS title-key recovery: a CSS-protected DVD now decrypts with
  no key database at all, with a wrong key detected and rejected rather
  than producing silent garbage.
- A proper MPEG-2 frame reassembler fixes corrupted DVD video, with correct
  timestamps reconstructed from the stream.

### Changed

- Video keyframes are now fully self-contained, fixing corruption when a
  source disc doesn't repeat its parameter sets.
- Timestamps now correctly follow presentation order rather than decode
  order, fixing playback of B-frame video.
- Alignment checks are now aware of which encryption scheme is in use, so
  DVD content is no longer incorrectly rejected.
- Output files now record the producing app version for traceability.
- Subtitle display durations are now correctly scaled for non-default
  timecode precision.
- A stop request now interrupts drive-recovery waits immediately instead of
  blocking shutdown.
- Bounded a decompression step against a malformed or oversized download.

### Fixed

- A drive read that returns a successful status but incomplete data is now
  treated as a failed read rather than committing corrupt data.
- Fixed a false transport-error report on Linux for commands that return
  diagnostic data alongside a normal response.
- A capacity value that overflows 32 bits is now rejected instead of
  silently wrapping to zero.

### Security

- Key material is now redacted from all log output.
- Fixed a command-injection risk in the macOS device-access shim.

## [1.0.0-rc.1]

First release candidate for 1.0 — established the full feature set:
multipass sector recovery, content decryption (CSS, AACS 1.0/2.0), disc
parsing, and the threaded mux pipeline.

## Pre-1.0 development

Versions 0.x were the iterative development series leading up to 1.0.
Highlights, condensed:

- **Multipass recovery engine.** An initial full-disc sweep tolerates bad
  sectors, followed by targeted per-sector retry passes; a resume
  checkpoint lets a rip continue after interruption.
- **Drive and SCSI layer.** Cross-platform SCSI transport with full
  sense-code decoding and drive enumeration.
- **Content decryption.** CSS (DVD) and AACS 1.0/2.0 (Blu-ray/UHD)
  decryption from a local key database, with every resolved key verified
  against real disc content before use.
- **Disc parsing.** UDF, Blu-ray playlist, and DVD IFO parsing for title
  and extent assembly, with bounds-checking on untrusted disc-derived data,
  and correct selection of the real feature over a virtual "play-all"
  title.
- **Mux pipeline.** A threaded read/decrypt/demux/codec pipeline taking
  file-backed muxing from roughly 60 MB/s to several hundred MB/s, with
  codec support for HEVC, H.264, VC-1, MPEG-2, TrueHD, DTS(-HD), and PGS.
- **I/O stack.** Bounded disk-cache writeback and batched checkpoint
  persistence keep long sequential rips fast, including over network
  storage.
- **Library hygiene.** No user-facing English text in the library (every
  error is a numeric code), backed by a large spec-grounded test suite.
