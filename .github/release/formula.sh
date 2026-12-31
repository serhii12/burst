#!/bin/sh
# Prints the Homebrew formula of one release: sh formula.sh <tag> < SHA256SUMS
# Anything unexpected in the input stops it before it prints a line.
set -eu
umask 077
LC_ALL=C
export LC_ALL

die() {
	echo "formula.sh: $*" >&2
	exit 1
}

# The grammar of a tag: vMAJOR.MINOR.PATCH, no leading zero, at most 9 digits each.
valid_tag() {
	case $1 in
	*[!v0-9.]* | '') return 1 ;;
	esac
	printf '%s\n' "$1" | grep -Eqx 'v(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})'
}

[ $# -eq 1 ] || die "want: formula.sh <tag> < SHA256SUMS"
tag=$1
valid_tag "$tag" || die "the tag must be vMAJOR.MINOR.PATCH"

tmp=$(mktemp -d "${TMPDIR:-/tmp}/burst-formula.XXXXXX")
trap 'rm -rf "$tmp"' 0
trap 'exit 130' HUP INT TERM
head -c 4097 >"$tmp/sums"
[ "$(wc -c <"$tmp/sums" | tr -d ' ')" -le 4096 ] || die "SHA256SUMS is larger than 4 KiB"

# Writing the 4 rows again and comparing leaves no room for an extra, a missing or a
# doubled row, nor for a CR or a NUL.
sum_of() {
	hex=$(awk -v n="$1" 'NR == n { print substr($0, 1, 64) }' "$tmp/sums" | tr -d '\000')
	case $hex in
	*[!0-9a-f]* | '') die "row $1 of SHA256SUMS has no SHA-256" ;;
	esac
	[ ${#hex} -eq 64 ] || die "row $1 of SHA256SUMS has no SHA-256"
	printf '%s\n' "$hex"
}
darwin_amd64=$(sum_of 1)
darwin_arm64=$(sum_of 2)
linux_amd64=$(sum_of 3)
linux_arm64=$(sum_of 4)
{
	printf '%s  burst_%s_darwin_amd64.tar.gz\n' "$darwin_amd64" "$tag"
	printf '%s  burst_%s_darwin_arm64.tar.gz\n' "$darwin_arm64" "$tag"
	printf '%s  burst_%s_linux_amd64.tar.gz\n' "$linux_amd64" "$tag"
	printf '%s  burst_%s_linux_arm64.tar.gz\n' "$linux_arm64" "$tag"
} >"$tmp/want"
cmp -s "$tmp/want" "$tmp/sums" || die "SHA256SUMS must have exactly the 4 archives of $tag, in order"

url=https://github.com/serhii12/burst/releases/download/$tag/burst_$tag
cat <<FORMULA
class Burst < Formula
  desc "Run jobs in throwaway cloud sandboxes and always clean up"
  homepage "https://github.com/serhii12/burst"
  version "${tag#v}"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "${url}_darwin_arm64.tar.gz"
      sha256 "$darwin_arm64"
    end
    on_intel do
      url "${url}_darwin_amd64.tar.gz"
      sha256 "$darwin_amd64"
    end
  end

  on_linux do
    on_arm do
      url "${url}_linux_arm64.tar.gz"
      sha256 "$linux_arm64"
    end
    on_intel do
      url "${url}_linux_amd64.tar.gz"
      sha256 "$linux_amd64"
    end
  end

  def install
    bin.install "burst"
  end

  test do
    assert_match "burst #{version}", shell_output("#{bin}/burst version")
  end
end
FORMULA
