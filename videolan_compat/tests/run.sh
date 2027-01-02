#!/bin/bash
# Compares VideoLAN's libraries with ours in the same programs: run.sh OURS THEIRS WORK
# OURS has our libraries and compat-discs, THEIRS is the prefix that theirs.sh installed to.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$3"
ours=$(cd "$1" && pwd) theirs=$(cd "$2" && pwd) work=$(cd "$3" && pwd)
failed=0

fail() {
    echo "FAILED: $*"
    failed=1
}

# ---- Our libraries under the names that programs look for ----

mkdir -p "$work/lib"
for name in dvdcss.so.2 udfread.so.3 aacs.so.0; do
    built=$ours/lib${name%%.*}.so
    soname=$(objdump -p "$built" | awk '$1 == "SONAME" { print $2 }')
    [ "$soname" = "lib$name" ] || fail "$built calls itself $soname"
    cp "$built" "$work/lib/lib$name"
    ln -sf "lib$name" "$work/lib/lib${name%%.*}.so"
done

# ---- Nothing of the crate that unlocks drives by their firmware is in them ----

for name in dvdcss/css udfread/udf aacs/aacs; do
    for built in "$ours/lib${name%/*}".{so,a}; do
        ! grep -qaE 'freemkv[-_]unlock' "$built" || fail "$built has parts of freemkv-unlock"
    done
    # The name of a crate that is in there is found, so the search would find the other too.
    grep -qa "crates/${name#*/}/src" "$built" || fail "$built does not name its crates"
done

# ---- They export the functions of the headers and nothing else ----

exports() {
    nm -D --defined-only "$1" | awk '{ sub(/@.*/, "", $3); print $3 }' | sort -u
}
exported() { # NAME HEADERS...
    name=$1
    shift
    grep -ohE "\b${name}2?_[a-z0-9_]+ *\(" "$@" | tr -d ' (' | sort -u |
        comm -12 - <(exports "$theirs/lib/lib$name.so") > "$work/$name.theirs"
    exports "$work/lib/lib$name.so" > "$work/$name.ours"
    echo "$name: $(wc -l < "$work/$name.ours") functions"
    [ -s "$work/$name.theirs" ] && diff "$work/$name.theirs" "$work/$name.ours" ||
        fail "lib$name exports other functions"
}
include=$theirs/include
exported dvdcss "$include/dvdcss/dvdcss.h"
exported udfread "$include"/udfread/{udfread,blockinput,udfread-version}.h
exported aacs "$include"/libaacs/{aacs,filesystem}.h

# ---- The headers offer the same, and their programs build with ours ----

"$here/headers.sh" "$theirs" "$work/headers" || failed=1

mkdir -p "$work/own"
touch "$work/own/config.h"
own() { # LIBRARY PROGRAM SOURCES...
    local library=$1 program=$2
    shift 2
    cc -std=gnu11 -O1 -DHAVE_CONFIG_H=0 -I"$here/../$library/include" \
        -I"$here/../$library/include/udfread" -I"$work/own" -I"$theirs/src" \
        "${@/#/$theirs/src/}" -o "$work/own/$program" -L"$work/lib" -l"$library" ||
        fail "$program does not build with our headers"
}
own dvdcss csstest csstest.c
own udfread udfls udfls.c
own udfread udfcat udfcat.c
own udfread test_udfread_api test_udfread_api.c udf_image.c
own udfread test_udf_conformance test_udf_conformance.c udf_image.c
own aacs aacs_info aacs_info.c

# ---- The discs ----

# The film: sound and picture of 62 seconds, as players leave out shorter ones. Its bit rate does not
# change, so the packs of a still picture are filled up with zeros: what CSS can be worked out from.
film() { # FILE OPTIONS...
    local file=$1
    shift
    ffmpeg -nostdin -loglevel error -filter_complex '
        smptebars=s=720x480:r=30000/1001:d=5,format=yuv420p[still];
        testsrc=s=720x480:r=30000/1001:d=57,format=yuv420p[moving];
        [still][moving]concat[picture];sine=r=48000:d=62[sound]' -map '[picture]' -map '[sound]' \
        "$@" -c:v mpeg2video -b:v 2000k -minrate 2000k -maxrate 2000k -bufsize 1835k -g 15 \
        -c:a ac3 -b:a 192k -ac 2 "$work/film/$file"
}
mkdir -p "$work/film"
film film.mpg -target ntsc-dvd
film film.m2ts -f mpegts -mpegts_m2ts_mode 1
export VIDEO_FORMAT=NTSC
dvdauthor -o "$work/film/dvd" -t "$work/film/film.mpg"
dvdauthor -o "$work/film/dvd" -T

"$ours/compat-discs" "$work/discs" "$work/film"
cd "$work/discs"
# genisoimage gives the two copies of the volume descriptors different volume set identifiers.
for disc in dvd bd; do
    genisoimage -quiet -udf -allow-limited-size -input-charset utf-8 -V "Disc $disc" \
        -o "$disc.iso" "$disc"
done
genisoimage -quiet -dvd-video -V FILM -o clean-dvd.iso "$work/film/dvd"
genisoimage -quiet -dvd-video -V FILM -o film-dvd.iso film-dvd

# ---- The programs ----

# LIBRARIES is the whole path to search. The program must end with $status. With $keys it finds the
# key file where a user has it.
status=0 keys=
run() { # LIBRARIES OUT PROGRAM ARGUMENTS...
    local libraries=$1 out=$2 got=0
    shift 2
    mkdir -p "$out.home/config/aacs"
    [ -z "$keys" ] || cp KEYDB.cfg "$out.home/config/aacs"
    env -i PATH="$PATH" HOME="$out.home" XDG_CONFIG_HOME="$out.home/config" \
        XDG_CACHE_HOME="$out.home/cache" DVDCSS_CACHE=off \
        LD_DEBUG=libs LD_DEBUG_OUTPUT="$out.libs" LD_LIBRARY_PATH="$libraries" \
        timeout 300 "$@" > "$out.txt" 2> "$out.err" || got=$?
    [ $got = "$status" ] || {
        fail "$1 with $libraries ends with $got"
        tail -n 50 "$out.txt" "$out.err"
    }
}
# The run did use these libraries of that folder, and no other ones of the name.
used() { # OUT FOLDER LIBRARIES...
    local out=$1 folder=$2 name
    shift 2
    for name in "$@"; do
        { grep -hoE "calling init: .*/lib$name\.so\S*" "$out".libs.* || true; } | sort -u > "$out.$name"
        grep -qF " $folder/lib$name.so" "$out.$name" && [ "$(wc -l < "$out.$name")" = 1 ] ||
            fail "$out did not use lib$name of $folder: $(cat "$out.$name")"
    done
}

# Every range of bytes in which two files differ. What differs less than 64 bytes apart is one range.
differences() { # FILE FILE
    { cmp -l "$1" "$2" 2>&1 || true; } | awk '
        function range() { if (last) print "  bytes " first " to " last; last = 0 }
        $1 !~ /^[0-9]+$/ { print "  " $0; next }
        !last || $1 > last + 64 { range(); first = $1 }
        { last = $1 }
        END { range() }'
}
identical() { # FILE FILE MESSAGE
    local found
    found=$(differences "$1" "$2")
    [ -z "$found" ] || fail "$3"$'\n'"$found"
}

# Where ours answers something else, each such case has its function here. It checks both answers
# and then makes them equal, so that nothing else can hide behind it. `known` names the one of the
# next comparison, with its disc.
known=

# The volume set identifier is that of the main descriptors; the reserve is for when those are damaged
# (ECMA-167 3/8.4.2). genisoimage writes another one there. Test: the_names_are_those_of_the_main_copy.
volume_set() { # IMAGE THEIRS OURS
    local place at=()
    # The places of both copies in the anchor, and the field in the first descriptor of each.
    for place in 20 28; do
        at+=($(($(od -An -t u4 -j $((256 * 2048 + place)) -N 4 "$1") * 2048 + 72)))
    done
    ! cmp -s -n 128 "$2" "$3" || fail "volume_set: there is no difference any more"
    # udfread.c opens the image twice and writes the same each time, this first.
    for place in 0 $(($(wc -c < "$2") / 2)); do
        cmp -n 128 -i "${at[0]}:$place" "$1" "$3" ||
            fail "not the volume set of the main descriptors"
        cmp -n 128 -i "${at[1]}:$place" "$1" "$2" || fail "volume_set: theirs answers something new"
        dd if="$3" of="$2" bs=1 skip="$place" seek="$place" count=128 conv=notrunc status=none
    done
}

# Compares the run `name.$2` with the one that used their library.
same() { # NAME WHICH
    diff "$work/$1.theirs.txt" "$work/$1.$2.txt" || fail "$1 prints something else ($2)"
    identical "$work/$1.theirs.data" "$work/$1.$2.data" "$1 reads something else ($2)"
}

# The libraries of the three that another one loads.
declare -A loads=([dvdread]=dvdcss [bluray]='aacs udfread')

# Each program with their library, the same program with ours in its place, and the program built
# with our header and library where we have them.
compare() { # NAME SOURCE LIBRARY ARGUMENTS...  (OUT stands for the file to write)
    local name=$1 source=$2 library=$3 which
    shift 3
    local flags=(-std=gnu11 -O1 -Wall -Wextra -Werror "$here/$source.c")
    cc -isystem "$include" "${flags[@]}" -o "$work/$source.theirs" -L"$theirs/lib" \
        -Wl,-rpath-link,"$theirs/lib" -l"$library" || {
        fail "$source.c does not build with their library"
        return 0
    }
    for which in theirs swapped; do
        local libraries=$work/lib
        [ $which = theirs ] && libraries=$theirs/lib
        run "$libraries:$theirs/lib" "$work/$name.$which" "$work/$source.theirs" \
            "${@/#OUT/$work/$name.$which.data}"
        used "$work/$name.$which" "$libraries" ${loads[$library]:-$library}
    done
    # shellcheck disable=SC2086
    [ -z "$known" ] || $known "$work/$name."{theirs,swapped}.data
    same "$name" swapped
    if [ -d "$here/../$library" ]; then
        cc -I"$here/../$library/include" "${flags[@]}" -o "$work/$source.ours" \
            -L"$work/lib" -l"$library" || {
            fail "$source.c does not build with our library"
            return 0
        }
        run "$work/lib:$theirs/lib" "$work/$name.ours" "$work/$source.ours" "${@/#OUT/$work/$name.ours.data}"
        same "$name" ours
    fi
    echo "$name: $(wc -c < "$work/$name.swapped.data") bytes"
}

# What was read must also be right, not only the same.
right() { # NAME FILES...
    local name=$1
    shift
    cat "$@" > "$work/$name.right"
    identical "$work/$name.right" "$work/$name.swapped.data" "$name reads something wrong"
}

compare dvdcss dvdcss dvdcss css.img OUT
right dvdcss plain/css.img plain/css.img

known='volume_set dvd.iso'
compare udfread-dvd udfread udfread dvd.iso OUT
known='volume_set bd.iso'
compare udfread-bd udfread udfread bd.iso OUT
known=
compare udfread-250 udfread udfread bd250.iso OUT

compare aacs-bd aacs aacs bd KEYDB.cfg bd/BDMV/STREAM/00001.m2ts OUT
right aacs-bd plain/00001.m2ts plain/00001.m2ts

compare aacs-hd aacs aacs hd KEYDB.cfg hd/stream.evo OUT hd/menu.aca
right aacs-hd plain/stream.evo plain/menu.aca plain/stream.evo

compare libdvdread dvd dvdread dvd.iso OUT
right libdvdread plain/VTS_0{1,2,3}_1.VOB

compare libbluray bluray bluray bd.iso KEYDB.cfg OUT
right libbluray plain/0000{1,2}.m2ts bd/AACS/Unit_Key_RO.inf

compare libbluray-250 bluray bluray bd250.iso KEYDB.cfg OUT
right libbluray-250 plain/0000{1,2}.m2ts bd/AACS/Unit_Key_RO.inf

# ---- VideoLAN's own tests and programs ----

# One of them with their library, with ours in its place, and built with our header where that is
# possible. It prints the same, and writes the same.
program() { # NAME LIBRARIES PROGRAM ARGUMENTS...  (OUT stands for the file to write)
    local name=$1 libraries=$2 program=$3 which folder
    shift 3
    for which in theirs swapped ours; do
        folder=$work/lib
        [ $which != theirs ] || folder=$theirs/lib
        if [ $which = ours ]; then
            program=$work/own/${program##*/}
            [ -e "$program" ] || continue
        fi
        run "$folder:$theirs/lib" "$work/$name.$which" "$program" \
            "${@/#OUT/$work/$name.$which.data}"
        # shellcheck disable=SC2086
        used "$work/$name.$which" "$folder" $libraries
        # A number that libaacs makes up anew each time.
        sed -i '/^Device binding ID:/d' "$work/$name.$which.txt"
        diff -a "$work/$name.theirs.txt" "$work/$name.$which.txt" ||
            fail "$name prints something else ($which)"
    done
    [ ! -e "$work/$name.theirs.data" ] || identical "$work/$name."{theirs,swapped}.data \
        "$name writes something else"
    echo "$name: $(wc -l < "$work/$name.swapped.txt") lines"
}
bin=$theirs/bin

program udfread-api udfread "$bin/test_udfread_api"
program udf-conformance udfread "$bin/test_udf_conformance"
for name in udfread-api udf-conformance; do
    tests=$(grep -c '^test: ' "$work/$name.swapped.txt") || fail "$name ran nothing"
    echo "$name: $tests tests"
done
for folder in "$theirs/lib" "$work/lib"; do
    bash "$theirs/tests/abi_check.sh" "$folder/libudfread.so.3" "$theirs" | tee "$work/abi.txt"
    # It ends with 0 as well when it could not look.
    grep -q '^abi_check: OK' "$work/abi.txt" || fail "libudfread of $folder exports other functions"
done

for disc in dvd bd bd250 clean-dvd film-bd; do
    status=1 # udfls ends with it when all is well
    program "udfls-$disc" udfread "$bin/udfls" "$disc.iso"
    status=0
done
program udfcat-dvd udfread "$bin/udfcat" dvd.iso /VIDEO_TS/VTS_01_1.VOB
identical dvd/VIDEO_TS/VTS_01_1.VOB "$work/udfcat-dvd.swapped.txt" "udfcat prints another file"
program udfcat-bd250 udfread "$bin/udfcat" bd250.iso /BDMV/STREAM/00002.m2ts
identical bd/BDMV/STREAM/00002.m2ts "$work/udfcat-bd250.swapped.txt" "udfcat prints another file"

for sector in 1000 2000 3000; do
    program "csstest-$sector" dvdcss "$bin/csstest" css.img $sector
done

for disc in bd hd film-bd; do
    program "aacs_info-$disc" aacs "$bin/aacs_info" -r -c "$disc" KEYDB.cfg
    grep -q '^libaacs open succeed' "$work/aacs_info-$disc.swapped.txt" ||
        fail "aacs_info does not open $disc"
done

program bd_info 'aacs udfread' "$bin/bd_info" film-bd.iso KEYDB.cfg
keys=yes
program bd_list_titles 'aacs udfread' "$bin/bd_list_titles" -l -c film-bd.iso
keys=
grep -q '^index:   1 duration: 00:01:04' "$work/bd_list_titles.swapped.txt" ||
    fail "bd_list_titles does not find the film"
program bd_splice 'aacs udfread' "$bin/bd_splice" -t 1 -k KEYDB.cfg film-bd.iso OUT
identical plain/film.m2ts "$work/bd_splice.swapped.data" "bd_splice writes another film"

# ---- VLC, as the system has it, with its own libdvdread and libbluray ----

# Those load our three libraries or theirs, and nothing else of theirs.
mkdir -p "$work/vlc"
for name in dvdcss.so.2 udfread.so.3 aacs.so.0; do
    ln -sf "$theirs/lib/lib$name" "$work/vlc/lib$name"
done

# Plays the encrypted disc with each, and the clean one with what the system has alone. It has no
# screen, so each stream it would decode goes to a file, unchanged. All three runs must give the same.
vlc_plays() { # NAME LIBRARIES ADDRESS
    local name=$1 libraries=$2 address=$3 which disc folder stream
    keys=yes
    for which in clean theirs swapped; do
        disc=film folder=$work/vlc
        [ $which != clean ] || disc=clean folder=$work/none
        [ $which != swapped ] || folder=$work/lib
        mkdir "$work/$name.$which.streams"
        run "$folder" "$work/$name.$which" vlc -I dummy --ignore-config --no-media-library \
            --no-bluray-menu \
            --sout "#es{access=file,mux=dummy,dst=$work/$name.$which.streams/%n-%c}" \
            "${address/DISC/$PWD/$disc}" vlc://quit
        # shellcheck disable=SC2086
        [ $which = clean ] || used "$work/$name.$which" "$folder" $libraries
    done
    keys=
    diff -r "$work/$name."{theirs,swapped}.streams || fail "$name plays something else"
    diff -r "$work/$name."{clean,swapped}.streams || fail "$name does not play the film"
    [ "$(find "$work/$name.swapped.streams" -size +500k | wc -l)" = 2 ] ||
        fail "$name has no picture or no sound"
    for stream in "$work/$name.swapped.streams"/*; do
        echo "$name: ${stream##*/}, $(wc -c < "$stream") bytes"
    done
}
vlc --version | head -n 1
vlc_plays vlc-dvd dvdcss dvdsimple://DISC-dvd.iso
vlc_plays vlc-blu-ray 'aacs udfread' bluray://DISC-bd.iso

exit $failed
