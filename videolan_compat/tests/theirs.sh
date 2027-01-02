#!/bin/sh
# Builds VideoLAN's libraries from fixed versions, for the comparison only: theirs.sh PREFIX WORK
set -eu
prefix=$1
work=$2

fetch() { # NAME COMMIT
    git init -q "$work/$1"
    git -C "$work/$1" fetch -q --depth 1 "https://code.videolan.org/videolan/$1.git" "$2"
    git -C "$work/$1" checkout -q FETCH_HEAD
}

with_meson() { # NAME OPTIONS...
    name=$1
    shift
    meson setup "$work/$name/build" "$work/$name" --prefix "$prefix" --libdir lib \
        --buildtype release "$@"
    meson install -C "$work/$name/build"
}

mkdir -p "$work"
export PKG_CONFIG_PATH="$prefix/lib/pkgconfig"

fetch libdvdcss 7297dc120a213e4e3d13e03001acc54c8eae000b # 1.6.1
with_meson libdvdcss

# Not linked with libdvdcss, so that it loads one at run time as distributions have it.
fetch libdvdread 5185dfa272e9a236b62d813ddcbb0be32b96dc9b # 8.0.0
with_meson libdvdread -Dlibdvdcss=disabled

fetch libudfread 8394f9d70c83138e87a688b65af07f4caa6119ec # 1.3.0
with_meson libudfread

fetch libbluray c0aaaab2150192aa329dd11c5531db545e5d902b # 1.5.2
with_meson libbluray -Dbdj_jar=disabled -Dfontconfig=disabled -Dfreetype=disabled \
    -Dlibxml2=disabled -Denable_tools=false

fetch libaacs 52084b52b2b63aa34898eaeab08e50257c7fb911 # 0.13.0
(
    cd "$work/libaacs"
    ./bootstrap
    ./configure --prefix="$prefix" --libdir="$prefix/lib" --disable-static
    make -j"$(nproc)" install
)
