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

# ---- The discs ----

"$ours/compat-discs" "$work/discs"
cd "$work/discs"
# genisoimage gives the two copies of the volume descriptors different volume set identifiers.
for disc in dvd bd; do
    genisoimage -quiet -udf -allow-limited-size -input-charset utf-8 -V "Disc $disc" \
        -o "$disc.iso" "$disc"
done

# ---- The programs ----

run() { # LIBRARIES OUT PROGRAM ARGUMENTS...
    local libraries=$1 out=$2
    shift 2
    mkdir -p "$out.home/config"
    env -i PATH="$PATH" HOME="$out.home" XDG_CONFIG_HOME="$out.home/config" \
        XDG_CACHE_HOME="$out.home/cache" DVDCSS_CACHE=off \
        LD_LIBRARY_PATH="$libraries:$theirs/lib" timeout 300 "$@" > "$out.txt" 2> "$out.err" || {
        fail "$1 with $libraries"
        cat "$out.txt" "$out.err"
    }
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

# Compares the run `name.$2` with the one that used their library.
same() { # NAME WHICH
    diff "$work/$1.theirs.txt" "$work/$1.$2.txt" || fail "$1 prints something else ($2)"
    identical "$work/$1.theirs.data" "$work/$1.$2.data" "$1 reads something else ($2)"
}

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
        run "$libraries" "$work/$name.$which" "$work/$source.theirs" \
            "${@/#OUT/$work/$name.$which.data}"
    done
    same "$name" swapped
    if [ -d "$here/../$library" ]; then
        cc -I"$here/../$library/include" "${flags[@]}" -o "$work/$source.ours" \
            -L"$work/lib" -l"$library" || {
            fail "$source.c does not build with our library"
            return 0
        }
        run "$work/lib" "$work/$name.ours" "$work/$source.ours" "${@/#OUT/$work/$name.ours.data}"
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

compare udfread-dvd udfread udfread dvd.iso OUT
compare udfread-bd udfread udfread bd.iso OUT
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

exit $failed
