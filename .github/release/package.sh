#!/bin/sh
# Builds the release archives of one tag: sh package.sh <tag> <out-dir>
# The result is the same on every run: fixed order, times, owners and modes.
set -eu
umask 022
LC_ALL=C
export LC_ALL
unset TAR_OPTIONS GZIP CDPATH

die() {
	echo "package.sh: $*" >&2
	exit 1
}

# The grammar of a tag: vMAJOR.MINOR.PATCH, no leading zero, at most 9 digits each.
valid_tag() {
	case $1 in
	*[!v0-9.]* | '') return 1 ;;
	esac
	printf '%s\n' "$1" | grep -Eqx 'v(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})'
}

size_of() { wc -c <"$1" | tr -d ' '; }

sha256_of() {
	if command -v sha256sum >/dev/null 2>&1; then
		sum=$(sha256sum "$1") || return 1
	else
		sum=$(shasum -a 256 "$1") || return 1
	fi
	printf '%s\n' "${sum%% *}"
}

# The head of macOS refuses to print 0 bytes.
zeros() {
	[ "$1" -gt 0 ] || return 0
	head -c "$1" /dev/zero
}

# entry <file> <name> <mode> prints one USTAR member of root from 1970. GNU tar and bsdtar end
# the numbers in a header differently, and burst upgrade takes only the strict form.
entry() {
	size=$(size_of "$1")
	{
		printf '%s' "$2"
		zeros $((100 - ${#2}))
		printf '%07o\0%07o\0%07o\0%011o\0%011o\0' "$3" 0 0 "$size" 0
	} >"$tmp/before"
	{
		printf '0'
		zeros 100
		printf 'ustar\00000'
		zeros 64
		printf '%07o\0%07o\0' 0 0
		zeros 167
	} >"$tmp/after"
	# The checksum counts its own 8 bytes as spaces.
	sum=$(cat "$tmp/before" "$tmp/after" | od -An -v -tu1 | awk '{ for (i = 1; i <= NF; i++) n += $i } END { print n + 256 }')
	cat "$tmp/before"
	printf '%06o\0 ' "$sum"
	cat "$tmp/after" "$1"
	zeros $(((512 - size % 512) % 512))
}

[ $# -eq 2 ] || die "want: package.sh <tag> <out-dir>"
tag=$1
valid_tag "$tag" || die "the tag must be vMAJOR.MINOR.PATCH"

repo=$(cd "$(dirname "$0")/../.." && pwd -P)
fresh=''
[ -d "$2" ] || { mkdir -p "$2" && fresh=1; }
out=$(cd "$2" && pwd -P)
case $out/ in
"$repo"/*)
	git -C "$repo" check-ignore -q "$out" || {
		[ -z "$fresh" ] || rmdir "$out"
		die "$out is inside the repo and not ignored, use a directory outside"
	}
	;;
esac

tmp=$(mktemp -d "${TMPDIR:-/tmp}/burst-package.XXXXXX")
trap 'rm -rf "$tmp"' 0
trap 'exit 130' HUP INT TERM

printf 'package app\n\nconst releaseTag = "%s"\n' "$tag" >"$tmp/release_tag.go"
case $repo$tmp in
*[\"\\]*) die "the path of the repo or of TMPDIR holds a quote or a backslash" ;;
esac
printf '{"Replace":{"%s":"%s"}}\n' "$repo/internal/app/release_tag.go" "$tmp/release_tag.go" >"$tmp/overlay.json"

for doc in LICENSE README.md; do
	[ "$(size_of "$repo/$doc")" -le 1048576 ] || die "$doc is larger than 1 MiB"
done
mkdir -p "$out/bin"
: >"$tmp/SHA256SUMS"
for target in darwin/amd64 darwin/arm64 linux/amd64 linux/arm64; do
	os=${target%/*}
	arch=${target#*/}
	name=burst_${tag}_${os}_${arch}.tar.gz
	bin=$out/bin/burst_${os}_${arch}
	(cd "$repo" && GOFLAGS='' GOWORK=off CGO_ENABLED=0 GOOS=$os GOARCH=$arch \
		go build -overlay "$tmp/overlay.json" -trimpath -ldflags '-s -w' -o "$bin" ./cmd/burst) || die "build of $target failed"

	size=$(size_of "$bin")
	{ [ "$size" -ge 1 ] && [ "$size" -le 67108864 ]; } || die "the binary for $target has $size bytes, want 1 to 64 MiB"
	{
		entry "$bin" burst 0755
		entry "$repo/LICENSE" LICENSE 0644
		entry "$repo/README.md" README.md 0644
		zeros 1024
	} >"$tmp/archive.tar"
	[ "$(tar -tf "$tmp/archive.tar" | tr '\n' ' ')" = "burst LICENSE README.md " ] || die "tar can't read the archive for $target"
	[ "$(size_of "$tmp/archive.tar")" -le 70254592 ] || die "the tar for $target is larger than 67 MiB"
	gzip -n -9 <"$tmp/archive.tar" >"$tmp/$name"
	[ "$(size_of "$tmp/$name")" -le 33554432 ] || die "$name is larger than 32 MiB"

	sum=$(sha256_of "$tmp/$name") || die "no SHA-256 for $name"
	[ ${#sum} -eq 64 ] || die "no SHA-256 for $name"
	printf '%s  %s\n' "$sum" "$name" >>"$tmp/SHA256SUMS"
	mv -f "$tmp/$name" "$out/$name"
	echo "$out/$name"
done
[ "$(wc -l <"$tmp/SHA256SUMS" | tr -d ' ')" -eq 4 ] || die "SHA256SUMS must have 4 lines"
[ "$(size_of "$tmp/SHA256SUMS")" -le 4096 ] || die "SHA256SUMS is larger than 4 KiB"
mv -f "$tmp/SHA256SUMS" "$out/SHA256SUMS"
echo "$out/SHA256SUMS"
