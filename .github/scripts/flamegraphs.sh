#!/usr/bin/env bash
# Flamegraphs of benches, an old version against a new one:
#   flamegraphs.sh OLD_TREE NEW_TREE OUT_DIR BENCH...
# Both trees are built, and a criterion bench was measured in both (its graph is scaled by that).
# Each group of cases (`group/case`) gets GROUP-old.svg, -new.svg and -diff.svg (new against old,
# red: more time), the folded stacks they are made of, and a list of the widest functions.
# A case a bench does on a thread named `setup`, or outside criterion's iterations, is left out.
# Needs perf, jq, c++filt, inferno, and addr2line of the Rust gimli project (GNU's is too slow).
set -uo pipefail
old_tree=$(cd "$1" && pwd) new_tree=$(cd "$2" && pwd)
mkdir -p "$3" && out=$(cd "$3" && pwd)
shift 3

# DWARF stacks: no second build, and a C library's memcpy keeps its caller. 16 KiB of stack each.
RATE=${RATE:-1999} STACK=${STACK:-16384} SECONDS_PER_CASE=${SECONDS_PER_CASE:-2}
export FREEMKV_BENCH_REPEAT=${FREEMKV_BENCH_REPEAT:-6}
# Where criterion calls the code it measures.
ITERATIONS=criterion::bencher::Bencher

# Code that moved: a pattern of its old path, and its new path. Both sides get the new one, so that
# the graphs compare a function with itself. A step that moves code adds its line here.
moved=$(awk '{ printf "s~\\b%s\\b~%s~g\n", $1, $2 }' <<'MOVED'
libfreemkv::(aacs|css|udf) \1
libfreemkv::dirimage udf::dirimage
libfreemkv::io::file_sector_source udf::file_sector_source
libfreemkv::(drive|halt|identity|scsi) drive::\1
libfreemkv::bdnav menus::bluray
libfreemkv::dvdnav menus::dvd
libfreemkv::(clpi|ifo|labels|mpls) titles::\1
libfreemkv::disc::selection titles::selection
libfreemkv::disc::(DiscTitle|Extent) titles::title::\1
libfreemkv::(drive|halt|identity|scsi) drive::\1
libfreemkv::mux::codec::Frame packetizer::codec::AccessUnit
libfreemkv::mux::ts::PesPacket packetizer::frame::Packet
libfreemkv::pes::PesFrame packetizer::frame::Frame
libfreemkv::pes::Pes(Sink|Source) packetizer::frame::Frame\1
libfreemkv::pes::SourcePos packetizer::frame::SourcePos
libfreemkv::mux::(au_assembly|codec|decode_ts|hevc|picture|resync|timeline) packetizer::\1
libfreemkv::mux::(mpg|ps|ts|tsmux|m2ts) mpeg::\1
libfreemkv::mux::mp4 mp4
libfreemkv::mux::mkv mkv::muxer
libfreemkv::mux::mkvstream mkv::stream
libfreemkv::mux::(ebml|vfw_pts) mkv::\1
MOVED
)

work=$(mktemp -d)
trap 'rm -r "$work"' EXIT
failed=0
warn() {
  echo "::warning title=Flamegraphs::$1"
  failed=1
}

# build TREE BENCH SIDE: its binary as $work/SIDE/main, so both sides' main thread has one name.
build() {
  local bin
  bin=$(cd "$1" && cargo bench --no-run --bench "$2" --message-format=json |
    jq -r 'select(.executable != null) | .executable' | tail -1)
  [ -n "$bin" ] && mkdir -p "$work/$3" && cp "$bin" "$work/$3/main"
}

# median TREE CASE: what criterion measured for the case, in ns; nothing for another bench.
median() {
  local f
  [ -d "$1/target/criterion" ] || return 0
  find "$1/target/criterion" -path '*/new/benchmark.json' | while read -r f; do
    if [ "$(jq -r .full_id "$f")" = "$2" ]; then
      jq .median.point_estimate "${f%benchmark.json}estimates.json"
    fi
  done | head -1
}

# profile TREE SIDE CASE: writes the case's folded stacks, in samples, to $work/SIDE/folded.
profile() {
  local data="$work/$2/perf.data" text="$work/$2/stacks"
  (cd "$1" && perf record -q -e cpu-clock -F "$RATE" -m 8M --call-graph "dwarf,$STACK" -o "$data" \
    "$work/$2/main" --bench --profile-time "$SECONDS_PER_CASE" --exact "$3" </dev/null) >"$work/log" 2>&1 ||
    { tail -20 "$work/log"; return 1; }
  timeout 900 perf script -i "$data" >"$text" 2>"$work/log" || { tail -20 "$work/log"; return 1; }
  rm "$data"
  grep -q '(inlined)' "$text" || warn "$3 ($2): no inlined calls in the stacks"
  inferno-collapse-perf --kernel -q "$text" | c++filt | sed -E -e 's/::h[0-9a-f]{16}//g' -e "$moved" |
    grep -v '^setup;' >"$text.folded"
  if grep -q "$ITERATIONS" "$text.folded"; then
    sed -n "s/^.*;\\(<\\{0,1\\}$ITERATIONS\\)/\\1/p" "$text.folded" >"$work/$2/folded"
  else
    mv "$text.folded" "$work/$2/folded"
  fi
  rm "$text"
  [ -s "$work/$2/folded" ]
}

# scaled SIDE CASE TOTAL: the stacks under a frame of the case's name, scaled to TOTAL if given.
scaled() {
  awk -v name="$2" -v want="$3" '
    { n[NR] = $NF; sub(/ [0-9]+$/, ""); s[NR] = $0; sum += n[NR] }
    END { by = want ? want / sum : 1
      for (i = 1; i <= NR; i++) printf "%s;%s %d\n", name, s[i], n[i] * by + 0.5 }' "$work/$1/folded"
}

# widest OLD NEW: the functions with the most time of their own, in percent of the old total.
widest() {
  awk -v FS=';' '
    { n = $NF; sub(/.* /, "", n); f = $NF; sub(/ [0-9]+$/, "", f)
      if (FNR == NR) { old[f] += n; total += n } else { new[f] += n; now += n }; seen[f] }
    END { if (!total) total = now
      printf "%8s %8s  %s\n%8.2f %8.2f  %s\n", "old %", "new %", "own time of", 100, 100 * now / total, "everything"
      fflush()
      for (f in seen) if (old[f] + new[f] > total / 500)
        printf "%8.2f %8.2f  %s\n", 100 * old[f] / total, 100 * new[f] / total, f | "sort -k2,2nr -k1,1nr" }' "$1" "$2"
}

graph() {
  local group=$1 f
  for f in old new; do
    inferno-flamegraph --colors rust --title "$group: $f" "$out/$group-$f.folded" >"$out/$group-$f.svg"
  done
  inferno-diff-folded "$out/$group-old.folded" "$out/$group-new.folded" |
    inferno-flamegraph --title "$group: new against old (red: more time)" >"$out/$group-diff.svg"
  widest "$out/$group-old.folded" "$out/$group-new.folded" >"$out/$group.txt"
  echo "== $group"
  head -42 "$out/$group.txt"
}

for bench in "$@"; do
  if ! build "$old_tree" "$bench" old || ! build "$new_tree" "$bench" new; then
    warn "$bench: no binary"
    continue
  fi
  groups=()
  while IFS= read -r name; do
    if ! profile "$old_tree" old "$name" || ! profile "$new_tree" new "$name"; then
      warn "$name: no profile"
      continue
    fi
    # Criterion runs each side for the same time: scale to the time of one iteration, a million
    # for the old version. The other benches do the same work on both sides, so samples compare.
    was=$(median "$old_tree" "$name") is=$(median "$new_tree" "$name")
    group=$bench-$(tr -c 'A-Za-z0-9_\n' - <<<"${name%%/*}")
    scaled old "$name" "${was:+1000000}" >>"$out/$group-old.folded"
    scaled new "$name" "${was:+$(jq -n "1000000 * ${is:-0} / $was")}" >>"$out/$group-new.folded"
    case " ${groups[*]-} " in *" $group "*) ;; *) groups+=("$group") ;; esac
  done < <(cd "$new_tree" && "$work/new/main" --bench --list 2>/dev/null | sed -n 's/: benchmark$//p')
  [ ${#groups[@]} -gt 0 ] || warn "$bench: lists no case"
  for group in ${groups[@]+"${groups[@]}"}; do
    graph "$group" || warn "$group: no graph"
  done
done
exit "$failed"
