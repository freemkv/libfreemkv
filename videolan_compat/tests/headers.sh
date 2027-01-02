#!/bin/bash
# Compares what VideoLAN's headers offer to a program with what ours offer: headers.sh THEIRS WORK
# Every function with its type, every type with its size, offsets and values, every constant.
set -euo pipefail
theirs=$1/include
ours=$(cd "$(dirname "$0")/.." && pwd)
work=$2
failed=0
mkdir -p "$work"

# The functions and types of the headers in the folder INCLUDE, as the compiler sees them.
declared() { # INCLUDE SOURCE OUT
    gcc -std=gnu11 -I"$1" -g -fno-eliminate-unused-debug-types -aux-info "$3.all" -c "$2" -o "$3.o"
    {
        awk -v from="/* $1/" 'index($0, from) == 1 { sub(/^\/\*[^*]*\*\/ /, ""); print }' "$3.all" | sort
        # The names of the types of these headers, then each of them in full.
        gdb -nx -batch -ex 'info types' "$3.o" | awk -v from="File $1/" '
            /^File / { here = index($0, from) == 1; next }
            here && /;$/ {
                sub(/^[0-9]*:?[ \t]*/, ""); sub(/;$/, "")
                if (match($0, /\(\*[A-Za-z0-9_]+\)/)) { $0 = substr($0, RSTART + 2, RLENGTH - 3) }
                if (/^typedef/) { sub(/.*[ *]/, "") }
                print
            }' | sort -u > "$3.types"
        while read -r type; do
            echo "== $type"
            gdb -nx -batch -ex "ptype /o $type" "$3.o"
        done < "$3.types"
    } > "$3.txt"
}

# The constants that the headers THEIRS define, with the values and sizes in the folder INCLUDE.
constants() { # INCLUDE SOURCE OUT HEADERS...
    local include=$1 source=$2 out=$3
    shift 3
    {
        cat "$source"
        cat << 'C'
#include <stdio.h>
static void number(const char *n, long long v) { printf("%s = %lld\n", n, v); }
static void text(const char *n, const char *v) { printf("%s = \"%s\"\n", n, v); }
#define SHOW(x) _Generic((x), char *: text, default: number)(#x, x)
int main(void) {
C
        # Not the ones that only guard a header, or mark what a library exports.
        sed -nE 's/^[ \t]*#[ \t]*define[ \t]+([A-Z0-9_]+)(\([^)]*\))?.*/\1 \2/p' "$@" | sort -u |
            grep -vE '_H_? |_PUBLIC |_EXPORT |_SKIP_ME ' |
            sed -E 's/^(\w+) \(.*\)$/SHOW(\1(1, 2, 3));/; s/^(\w+) $/SHOW(\1);/'
        echo 'return 0; }'
    } > "$out.c"
    gcc -std=gnu11 -I"$include" "$out.c" -o "$out.bin" && "$out.bin" > "$out.txt"
}

headers() { # NAME HEADERS...
    local name=$1 header which out
    shift
    out=$work/$name
    for header in "$@"; do
        echo "#include <$header>"
    done > "$out.c"
    for which in theirs "$name"; do
        local include=$theirs
        [ "$which" = theirs ] || include=$ours/$name/include
        declared "$include" "$out.c" "$out.$which"
        constants "$include" "$out.c" "$out.$which.values" "${@/#/$theirs/}" ||
            echo "a constant is missing" > "$out.$which.values.txt"
    done
    for which in .txt .values.txt; do
        if [ ! -s "$out.theirs$which" ] || ! diff "$out.theirs$which" "$out.$name$which"; then
            echo "FAILED: our headers of $name offer something else"
            failed=1
        fi
    done
    echo "$name: $(grep -c '^extern' "$out.$name.txt") functions," \
        "$(grep -c '^==' "$out.$name.txt") types, $(wc -l < "$out.$name.values.txt") constants"
}

headers dvdcss dvdcss/dvdcss.h
headers udfread udfread/udfread.h udfread/blockinput.h udfread/udfread-version.h
headers aacs libaacs/aacs.h libaacs/filesystem.h libaacs/aacs-version.h libaacs/cci_data.h

exit $failed
