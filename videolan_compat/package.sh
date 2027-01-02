#!/usr/bin/env bash
# Builds the three C libraries for the system it runs on, checks them and packs them for download:
#   videolan_compat/package.sh FOLDER
# On a Mac for both processors.
set -euo pipefail
sum=sha256sum
mkdir -p "${1:?a folder for the archive}"
out=$(cd "$1" && pwd)
cd "$(dirname "$0")/.."

arch=$(rustc -vV | sed -n 's/^host: \([^-]*\)-.*/\1/p')
case $(uname -s) in
  Linux)
    archive=freemkv-disc-libraries-$arch-linux.tar.gz
    targets=("$arch-unknown-linux-gnu") compilers=(cc) prefix=lib ending=.so
    names=(libdvdcss.so.2 libudfread.so.3 libaacs.so.0) ;;
  Darwin)
    archive=freemkv-disc-libraries-macos.tar.gz
    targets=(aarch64-apple-darwin x86_64-apple-darwin) prefix=lib ending=.dylib
    compilers=("cc -arch arm64" "cc -arch x86_64") sum="shasum -a 256"
    names=(libdvdcss.2.dylib libudfread.3.dylib libaacs.dylib) ;;
  MINGW* | MSYS*)
    archive=freemkv-disc-libraries-$arch-windows.zip
    targets=("$arch-pc-windows-msvc") compilers=(gcc) prefix="" ending=.dll
    names=(libdvdcss-2.dll libudfread-3.dll libaacs.dll)
    # Without it they need Microsoft's runtime installed.
    export RUSTFLAGS="-C target-feature=+crt-static" ;;
  *) echo "no download for $(uname -s)" >&2; exit 1 ;;
esac

# Only these three: with freemkv-compat-tests beside them they would get its test features.
packages=(-p freemkv-compat-dvdcss -p freemkv-compat-udfread -p freemkv-compat-aacs)
tree=$(cargo tree --locked "${packages[@]}" -e normal,build --prefix none --no-dedupe -f '{p} {l} [{f}]')
# Nor a network client: a program that loads one of these must not find it calling somebody.
if grep -E 'test-util|^(freemkv-unlock|libfreemkv|ureq|rustls|native-tls) ' <<<"$tree"; then
  echo "this does not belong in the download" >&2
  exit 1
fi

export CARGO_PROFILE_RELEASE_STRIP=symbols
for target in "${targets[@]}"; do
  cargo build --release --locked --target "$target" "${packages[@]}"
done

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
dir=$work/${archive%%.*}
# The links out of this folder lead to the sources of this build.
web=https://github.com/freemkv/libfreemkv/tree/$(git rev-parse HEAD)
links="s#\]\((\.\./)+crates#](${web}/crates#g; s#\]\(tests\)#](${web}/videolan_compat/tests)#g"
mkdir "$dir"
cp LICENSE "$dir"
sed -E "$links" videolan_compat/README.md >"$dir/README.md"

for i in 0 1 2; do
  name=$(cut -d ' ' -f $((i + 1)) <<<"dvdcss udfread aacs")
  file=$dir/$name/${names[i]}
  mkdir "$dir/$name"
  cp -R "videolan_compat/$name/include" "$dir/$name"
  sed -E "$links" "videolan_compat/$name/README.md" >"$dir/$name/README.md"
  built=()
  for target in "${targets[@]}"; do built+=("target/$target/release/$prefix$name$ending"); done
  if [ "$ending" = .dylib ]; then
    lipo -create -output "$file" "${built[@]}"
    # Without an identity: the linker does so for Apple silicon only.
    codesign --force --sign - "$file"
    codesign --verify --strict "$file"
  else
    cp "${built[0]}" "$file"
  fi
  # A program has to find every function that the headers name.
  functions=$(cat "$dir/$name"/include/*/*.h | grep -oE "${name}2?_[a-z0-9_]+\(" | tr -d '(' | sort -u)
  for compiler in "${compilers[@]}"; do
    # shellcheck disable=SC2086
    $compiler -o "$work/loads" videolan_compat/tests/loads.c && "$work/loads" "$file" $functions
  done
  if [ "$ending" = .so ]; then
    glibc=$(objdump -T "$file" | grep -oE 'GLIBC_[0-9.]+' | sort -Vu | tail -1)
    echo "$name needs $glibc"
    if [ "$(printf '%s\nGLIBC_2.35\n' "$glibc" | sort -V | tail -1)" != GLIBC_2.35 ]; then
      echo "that is newer than Ubuntu 22.04 and Debian 12 have" >&2
      exit 1
    fi
  fi
done

registry=${CARGO_HOME:-$HOME/.cargo}/registry/src
[ "$ending" != .dll ] || registry=$(cygpath -u "$registry")
{
  echo "What the libraries contain besides our own code. The Rust standard library, MIT OR Apache-2.0:"
  echo "https://github.com/rust-lang/rust/blob/master/COPYRIGHT"
  printf "%s\n" "$tree" | sed "s/ \[[^]]*\]\$//" | grep -vE '^$|\((/|[A-Z]:)' | sort -u | while read -r crate version licence; do
    printf '\n==== %s %s: %s\n' "$crate" "$version" "$licence"
    find "$registry"/*/"$crate-${version#v}" -maxdepth 1 -type f \
      \( -iname 'licen*' -o -iname 'copying*' -o -iname 'notice*' \) -exec cat {} +
  done
} >"$dir/third-party-notices.txt"

if [ "$ending" = .dll ]; then
  (cd "$work" && 7z a -bso0 "$out/$archive" "${dir##*/}")
else
  tar -C "$work" -czf "$out/$archive" "${dir##*/}"
fi
cd "$out"
$sum "$archive" | tee "$archive.sha256"
cd "$work"
find "${dir##*/}" -type f | sort
