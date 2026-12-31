#!/bin/sh
# Installs burst: curl -fsSL https://raw.githubusercontent.com/serhii12/burst/main/install.sh | sh
# One version:    curl -fsSL https://raw.githubusercontent.com/serhii12/burst/main/install.sh | BURST_VERSION=v1.2.3 sh
#
# It never calls sudo, checks SHA256SUMS before it unpacks anything, and edits no shell file.
# The last line starts the work, so a download that breaks off does nothing.
set -eu
umask 077
LC_ALL=C
export LC_ALL
unset TAR_OPTIONS GZIP BZIP2 XZ_OPT CDPATH

repo=https://github.com/serhii12/burst
assets=https://release-assets.githubusercontent.com/github-production-release-asset/
stage=''

die() {
	echo "install.sh: $*" >&2
	exit 1
}

cleanup() {
	if [ -n "$stage" ]; then
		rm -rf "$stage"
	fi
}

need() {
	for tool in "$@"; do
		command -v "$tool" >/dev/null 2>&1 || die "this machine has no $tool, install it first"
	done
	command -v sha256sum >/dev/null 2>&1 || command -v shasum >/dev/null 2>&1 ||
		die "this machine has neither sha256sum nor shasum, so nobody can check the download"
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
		sum=$(sha256sum <"$1") || return 1
	else
		sum=$(shasum -a 256 <"$1") || return 1
	fi
	sum=${sum%% *}
	[ ${#sum} -eq 64 ] || return 1
	printf '%s\n' "$sum"
}

platform() {
	case $(uname -s) in
	Darwin) os=darwin ;;
	Linux) os=linux ;;
	*) die "burst runs on macOS and Linux only" ;;
	esac
	case $(uname -m) in
	x86_64 | amd64) arch=amd64 ;;
	arm64 | aarch64) arch=arm64 ;;
	*) die "burst has no build for this processor, only for amd64 and arm64" ;;
	esac
	# A shell under Rosetta says x86_64 on an Apple chip.
	if [ "$os/$arch" = darwin/amd64 ] && [ "$(sysctl -n sysctl.proc_translated 2>/dev/null || true)" = 1 ]; then
		arch=arm64
	fi
}

# Picks the directory and refuses what it can't replace safely. No request was sent yet.
destination() {
	uid=$(id -u)
	if [ "$uid" = 0 ]; then
		dest=/usr/local/bin
	else
		case ${HOME:-} in
		*[[:cntrl:]]*) die "HOME holds a control character" ;;
		/*) ;;
		*) die "HOME must be an absolute path" ;;
		esac
		case $HOME/ in
		*/../*) die "HOME must not hold '..'" ;;
		esac
		dest=$HOME/.local/bin
	fi
	(umask 022 && mkdir -p "$dest") || die "can't create $dest"
	[ ! -L "$dest" ] || die "$dest is a symlink, burst wants a real directory"
	safe=$(find "$dest" -prune -type d -user "$uid" ! -perm -020 ! -perm -002) || die "can't look at $dest"
	[ -n "$safe" ] || die "$dest must be your own directory, and no other user may write to it"

	if [ -L "$dest/burst" ]; then
		case $(readlink "$dest/burst" 2>/dev/null || true) in
		?*/Cellar/burst/* | ?*/opt/burst/*) die "burst appears to be managed by Homebrew; run: brew upgrade burst" ;;
		esac
		die "$dest/burst is a symlink; refusing to replace"
	fi
	if [ -e "$dest/burst" ]; then
		[ -f "$dest/burst" ] || die "$dest/burst is not a regular file; refusing to replace"
		safe=$(find "$dest/burst" -prune -type f -user "$uid") || die "can't look at $dest/burst"
		[ -n "$safe" ] || die "$dest/burst belongs to another user; refusing to replace"
	fi
}

# fetch_once <url> <header file> <body file> <max bytes> sets $status. It follows no redirect.
fetch_once() {
	: >"$2"
	: >"$3"
	status=$(curl -q --proto '=https' --tlsv1.2 --globoff -sS --connect-timeout 15 --max-time 120 \
		--max-filesize "$4" -D "$2" -o "$3" -w '%{http_code}' "$1") || die "the download of ${1%%\?*} failed"
	# A chunked reply names no length up front.
	[ "$(size_of "$3")" -le "$4" ] || die "${1%%\?*} is larger than $4 bytes"
}

# Prints the only Location header of the last reply. A proxy can put its own reply before it.
location() {
	awk '
		{ sub(/\r$/, "") }
		/^HTTP\// { n = 0 }
		tolower($0) ~ /^location:/ { n++; where = substr($0, 10); sub(/^[ \t]+/, "", where) }
		END { if (n != 1 || where == "") exit 1; print where }' "$1"
}

latest_tag() {
	fetch_once "$repo/releases/latest" "$stage/head" "$stage/body" 65536
	case $status in
	302) ;;
	404) die "no release is published yet" ;;
	*) die "GitHub answered HTTP $status when asked for the latest release" ;;
	esac
	where=$(location "$stage/head") || die "GitHub didn't say which release is the latest"
	case $where in
	"$repo/releases") die "no release is published yet" ;;
	"$repo/releases/tag/"*) tag=${where#"$repo/releases/tag/"} ;;
	*) die "GitHub sent the lookup of the latest release somewhere unexpected" ;;
	esac
	valid_tag "$tag" || die "the latest release has an unexpected tag"
}

# download_asset <url> <file> <max bytes> takes the file from GitHub, or from its one asset
# host after exactly one redirect.
download_asset() {
	fetch_once "$1" "$stage/head" "$2" "$3"
	if [ "$status" = 302 ]; then
		where=$(location "$stage/head") || die "GitHub sent the download nowhere"
		case $where in
		*[!!-~]* | *\\* | *'#'*) die "GitHub sent the download somewhere unexpected" ;;
		"$assets"?*) ;;
		*) die "GitHub sent the download somewhere unexpected" ;;
		esac
		case ${where%%\?*}/ in
		*%* | */./* | */../*) die "GitHub sent the download somewhere unexpected" ;;
		esac
		fetch_once "$where" "$stage/head" "$2" "$3"
	fi
	[ "$status" = 200 ] || die "HTTP $status for $1"
}

# Sets $want to the digest of the archive. Writing the 4 rows again and comparing leaves no
# room for an extra, a missing or a doubled row, nor for a CR or a NUL.
expected_digest() {
	want='' row=0
	for pair in darwin_amd64 darwin_arm64 linux_amd64 linux_arm64; do
		row=$((row + 1))
		hex=$(awk -v n="$row" 'NR == n { print substr($0, 1, 64) }' "$stage/SHA256SUMS" | tr -d '\000')
		case $hex in
		*[!0-9a-f]* | '') die "SHA256SUMS is not valid, nothing was installed" ;;
		esac
		[ ${#hex} -eq 64 ] || die "SHA256SUMS is not valid, nothing was installed"
		printf '%s  burst_%s_%s.tar.gz\n' "$hex" "$tag" "$pair"
		[ "$pair" != "${os}_$arch" ] || want=$hex
	done >"$stage/rows"
	left=$(sha256_of "$stage/rows") || die "the hash tool failed, nothing was installed"
	right=$(sha256_of "$stage/SHA256SUMS") || die "the hash tool failed, nothing was installed"
	if [ "$left" != "$right" ] || [ -z "$want" ]; then
		die "SHA256SUMS is not valid, nothing was installed"
	fi
}

unpack() {
	gzip -dc <"$stage/$asset" >"$stage/archive.tar" || die "the archive is damaged, nothing was installed"
	[ "$(size_of "$stage/archive.tar")" -le 70254592 ] || die "the archive is too large, nothing was installed"
	names=$(tar -tf "$stage/archive.tar") || die "the archive is damaged, nothing was installed"
	[ "$names" = "burst
LICENSE
README.md" ] || die "the archive holds unexpected files, nothing was installed"
	tar -tvf "$stage/archive.tar" >"$stage/listing" || die "the archive is damaged, nothing was installed"
	awk '!/^-/ || / -> / || / link to / { bad = 1 } END { exit (bad || NR != 3) }' "$stage/listing" ||
		die "the archive holds more than regular files, nothing was installed"
	# To stdout, so that no name from the archive ever becomes a path here.
	tar -xOf "$stage/archive.tar" burst >"$stage/burst" || die "the archive is damaged, nothing was installed"
	size=$(size_of "$stage/burst")
	{ [ "$size" -ge 1 ] && [ "$size" -le 67108864 ]; } || die "the binary has a wrong size, nothing was installed"
	chmod 0755 "$stage/burst"
}

hint() {
	case ":$PATH:" in
	*":$dest:"*)
		first=$(command -v burst 2>/dev/null || true)
		if [ -n "$first" ] && [ "$first" != "$dest/burst" ]; then
			echo "careful: $first comes first on your PATH and hides this one"
		fi
		;;
	*)
		echo "$dest is not on your PATH. Add it with:"
		# The shell of the user expands both.
		# shellcheck disable=SC2016
		if [ "$uid" = 0 ]; then
			echo '  export PATH="/usr/local/bin:$PATH"'
		else
			echo '  export PATH="$HOME/.local/bin:$PATH"'
		fi
		;;
	esac
}

main() {
	need curl gzip tar mktemp awk grep find id uname chmod mkdir mv rm tr wc
	tag=${BURST_VERSION:-}
	if [ -n "${BURST_VERSION+set}" ]; then
		valid_tag "$tag" || die "BURST_VERSION must look like v1.2.3"
	fi
	platform
	destination

	trap cleanup 0
	trap 'exit 130' HUP INT TERM
	stage=$(mktemp -d "$dest/.burst.XXXXXX") || die "can't write to $dest"

	[ -n "$tag" ] || latest_tag
	asset=burst_${tag}_${os}_${arch}.tar.gz
	echo "downloading burst $tag for $os/$arch"
	download_asset "$repo/releases/download/$tag/SHA256SUMS" "$stage/SHA256SUMS" 4096
	expected_digest
	download_asset "$repo/releases/download/$tag/$asset" "$stage/$asset" 33554432
	got=$(sha256_of "$stage/$asset") || die "the hash tool failed, nothing was installed"
	[ "$got" = "$want" ] || die "checksum mismatch, nothing was installed"

	unpack
	version=$("$stage/burst" version </dev/null) || die "the new binary doesn't run on this machine, nothing was installed"
	mv -f "$stage/burst" "$dest/burst"
	echo "installed $version at $dest/burst"
	hint
	echo "next: burst demo"
}

main "$@"
