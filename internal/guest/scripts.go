package guest

// Every script below runs with sh or bash, on GNU and on BSD userland. Values
// arrive as single-quoted assignments from prelude.

const probeScript = `set -u
die() { printf 'P0 %s\n' "$1"; exit 0; }
miss=
for t in bash git tar gzip base64 nohup awk sed tee tr wc head tail df find mkfifo id uname $NEED; do
  command -v "$t" >/dev/null 2>&1 || miss="$miss,$t"
done
command -v sha256sum >/dev/null 2>&1 || command -v shasum >/dev/null 2>&1 || miss="$miss,sha256sum"
[ -z "$miss" ] || die "missing_tools:${miss#,}"
git version | awk '{ split($3, v, "."); exit !(v[1] > 2 || v[1] == 2 && v[2] >= 30) }' || die git_older_than_2.30
U=-
if [ "$(id -u)" = 0 ]; then
  for u in ${GU:-user ubuntu node}; do
    if n=$(id -u "$u" 2>/dev/null) && [ "$n" != 0 ]; then U=$u; break; fi
  done
  [ "$U" != - ] || die no_unprivileged_user
  command -v runuser >/dev/null 2>&1 || command -v su >/dev/null 2>&1 || die "missing_tools:runuser"
fi
h2=
[ "$U" = - ] || eval "h2=~$U"
if [ -z "$W" ]; then
  # The job user works in its own home. The home of root stays closed.
  W=${HOME:-}
  [ "$U" = - ] || W=$h2
  case $W in /?*) W=${W%/}/burst ;; *) die no_home ;; esac
fi
case $W in [!/]*|*[!A-Za-z0-9._/-]*) die bad_work_dir;; esac
[ ! -L "$W" ] || die work_dir_is_a_symlink
as() {
  if [ "$U" = - ]; then sh -c "$1"
  elif command -v runuser >/dev/null 2>&1; then runuser -u "$U" -- sh -c "$1"
  else su -s /bin/sh "$U" -c "$1"; fi
}
for h in "${HOME:-/nonexistent}" "$h2"; do
  [ -n "$h" ] || continue
  for f in .aws/credentials .netrc .git-credentials; do
    [ ! -e "$h/$f" ] || { printf 'TAINT %s\n' "$f"; exit 0; }
  done
  b="$h/.config/ascii/boat/config.json"
  if [ -e "$b" ] || [ -L "$b" ]; then
    # Boat leaves a tokenless api_url/channel file even with noEnv:true; anything else fails closed.
    if [ ! -f "$b" ] || [ -L "$b" ] || [ "$(wc -c < "$b" | tr -d ' ')" -gt 256 ] || \
       ! tr -d ' \t\r\n' < "$b" 2>/dev/null | grep -Eq '^\{("api_url":"https://boat\.dev","channel":"[a-z0-9_-]+"|"channel":"[a-z0-9_-]+","api_url":"https://boat\.dev")\}$'; then
      printf 'TAINT .config/ascii/boat/config.json\n'; exit 0
    fi
  fi
  for f in "$h"/.ssh/id_*; do
    [ ! -e "$f" ] || { printf 'TAINT .ssh/id\n'; exit 0; }
  done
done
mkdir -p "$W" && chmod 700 "$W" || die cannot_create_work_dir
if [ "$U" != - ]; then
  chown "$U" "$W" || die cannot_chown_work_dir
  # Let the job user walk through to its own directory, and nothing more. A
  # home is private, so a work directory below the one of root is refused.
  p=$W
  while [ "$p" != / ] && ! as "test -w '$W'"; do
    p=${p%/*}; [ -n "$p" ] || p=/
    case $p in /root|"${HOME%/}") die work_dir_in_a_private_home ;; esac
    [ "$p" = / ] || chmod o+x "$p"
  done
  as "test -w '$W'" || die work_dir_not_writable
fi
if [ "$DOCKER" = 1 ]; then
  i=0
  until as 'docker info >/dev/null 2>&1'; do
    i=$((i+1)); [ "$i" -lt 30 ] || die docker_not_ready
    sleep 2
  done
fi
free=$(df -Pk "$W" | awk 'NR==2 { print $4 }')
[ "$free" -ge "$MINFREE" ] || die "disk_full:${free}KiB"
ss=0; ! command -v setsid >/dev/null 2>&1 || ss=1
to=0; ! timeout -k 1 5 true >/dev/null 2>&1 || to=1
printf 'P1 %s %s %s %s %s %s\n' "$W" "$U" "$(uname -m)" "$free" "$ss" "$to"
`

// textsProgram prints each text of a JSON file with its path, and nothing for a file that is broken.
const textsProgram = `{ s = s $0 "\n" }
END { value(""); space(); if (bad || s != "") exit 1; printf "%s", out }
function space() { sub(/^[ \t\r\n]+/, "", s) }
function take(  c) { space(); c = substr(s, 1, 1); s = substr(s, 2); return c }
function text(  t, rest) {
  space()
  if (!match(s, /^"([^"\\\001-\037]|\\[^\001-\037])*"/)) { bad = 1; return "" }
  rest = t = substr(s, 2, RLENGTH - 2); s = substr(s, RLENGTH + 1)
  gsub(/\\(["\\bfnrt]|\/|u[0-9A-Fa-f][0-9A-Fa-f][0-9A-Fa-f][0-9A-Fa-f])/, "", rest)
  if (rest ~ /\\/) bad = 1
  return t
}
function value(path,  c, key) {
  space(); c = substr(s, 1, 1)
  if (c == "\"") { out = out path "=" text() "\n"; return }
  if (c != "{" && c != "[") {
    if (match(s, /^(true|false|null|-?(0|[1-9][0-9]*)([.][0-9]+)?([eE][-+]?[0-9]+)?)/)) s = substr(s, RLENGTH + 1)
    else bad = 1
    return
  }
  take(); space()
  if (substr(s, 1, 1) == (c == "{" ? "}" : "]")) { take(); return }
  while (!bad) {
    key = ""
    if (c == "{") { key = text(); gsub(/[^A-Za-z0-9_]/, "?", key); if (take() != ":") bad = 1 }
    if (!bad) value(path "/" key)
    key = take()
    if (key == (c == "{" ? "}" : "]")) return
    if (key != ",") bad = 1
  }
}`

const agentScript = "# shellcheck disable=SC2016\nTEXTS='" + textsProgram + "'\n" + `set -u
taint() { printf 'TAINT %s\n' "$1"; exit 0; }
holds() { # a file that is there and can't be read counts as a hit
  [ -e "$1" ] || return 1
  [ -f "$1" ] && [ -r "$1" ] || return 0
  tr -d ' \t\r' < "$1" | grep -Eq "$2"
}
proves() { # a file that is no valid JSON proves no login
  [ -f "$1" ] && [ -r "$1" ] && [ "$(wc -c < "$1" | tr -d ' ')" -le 65536 ] || return 1
  LC_ALL=C awk "$TEXTS" "$1" 2>/dev/null | LC_ALL=C grep -Eq "^$2\$"
}
is() { printf %s "$1" | tr '\n' ' ' | LC_ALL=C grep -Eq "^($2)\$"; }
cloud='(npm|boat|bxdm?|dtn|fm2)_[A-Za-z0-9]{16}|glpat-|xox[a-z]-|A[KS]IA[A-Z0-9]{12}|tskey-'
model='sk-ant-(oat|ort|api|sid)|sk-proj-'
paid='sk-ant-(api|admin)|sk-proj-|sk-svcacct-|sk-admin-|sk-kimi-|(^|[^A-Za-z0-9])sk-[A-Za-z0-9]{20}'
claude='sk-ant-oat[0-9]*-[A-Za-z0-9_-]{20,}'
jwt='e[wy][A-Za-z0-9_-]{8,}[.][A-Za-z0-9_-]{8,}[.][A-Za-z0-9_-]{8,}'
kimi='[A-Za-z0-9._~+/=-]{20,}'
hosts=.config/gh/hosts.yml
case "$MODE $SECRETS " in
  agent_login*' GH_TOKEN '*) hosts= ;;
  *) cloud="$cloud|gh[opusr]_[A-Za-z0-9]{16}|github_pat_" ;;
esac
h2=
[ -z "$U" ] || eval "h2=~$U"
logged_in() { # as the job user, whose home may differ from the one of this shell
  ! is "${CLAUDE_CODE_OAUTH_TOKEN-}" "$claude" || return 0
  ! is "${KIMI_CODE_ACCESS_TOKEN-}" "$kimi" || return 0
  me=${h2:-${HOME:-/nonexistent}}
  ! proves "$me/.claude/.credentials.json" "/claudeAiOauth/accessToken=$claude" || return 0
  ! proves "$me/.codex/auth.json" "/tokens/(access_token=$jwt|refresh_token=rt_[A-Za-z0-9._-]{20,})" || return 0
  for f in "$me"/.kimi-code/credentials/*; do
    ! proves "$f" "/access_token=$kimi" || return 0
  done
  return 1
}
if [ "$MODE" = agent_login ]; then # Boat writes some logins only soon after the start
  i=0
  until logged_in || [ "$i" -ge "$WAIT" ]; do i=$((i+1)); sleep 1; done
fi
for h in "${HOME:-/nonexistent}" "$h2"; do
  [ -n "$h" ] || continue
  for f in $hosts .pypirc .cargo/credentials .cargo/credentials.toml .terraform.d/credentials.tfrc.json \
    .config/gcloud/credentials.db .config/gcloud/access_tokens.db .config/gcloud/application_default_credentials.json \
    .azure/msal_token_cache.json .azure/accessTokens.json .local/share/tailscale/tailscaled.state; do
    [ ! -s "$h/$f" ] || taint "$f"
  done
  ! holds "$h/.npmrc" '_auth|_password' || taint .npmrc
  ! holds "$h/.docker/config.json" '"auth":"[^"]|"identitytoken":"[^"]|"credsStore":"[^"]' || taint .docker/config.json
  ! holds "$h/.kube/config" '^(-)?(token|password|client-key|client-key-data|exec|auth-provider):' || taint .kube/config
  if [ "$MODE" = agent_login ]; then # Claude Code and Codex take a paid key before a subscription
    for f in .claude/.credentials.json .claude/settings.json .claude.json .codex/auth.json; do
      ! holds "$h/$f" "$paid|\"(OPENAI_API_KEY|ANTHROPIC_API_KEY|ANTHROPIC_AUTH_TOKEN|primaryApiKey)\":\"[^\"]" || taint raw_api_key
    done
    for f in "$h/.claude/.credentials.json" "$h/.codex/auth.json" "$h"/.kimi-code/credentials/*; do
      [ -d "$f" ] || ! holds "$f" "$paid|\"sk-([^a]|a[^n])" || taint raw_api_key
    done
  fi
  [ "$MODE" = agent_proxy ] || continue
  for f in .claude/.credentials.json .codex/auth.json; do
    ! holds "$h/$f" "$model|\"refresh_?[Tt]oken\":\"[^\"]" || taint raw_agent_secret
  done
done
[ ! -s /var/lib/tailscale/tailscaled.state ] || taint tailscaled.state
! env | grep -Eq "(^|[^A-Za-z0-9])($cloud)" || taint cloud_token_in_env
[ "$MODE" != agent_proxy ] || ! env | grep -Eq "(^|[^A-Za-z0-9])($model)" || taint raw_agent_secret
if [ "$MODE" = agent_login ]; then
  [ -z "${ANTHROPIC_API_KEY-}${ANTHROPIC_AUTH_TOKEN-}${OPENAI_API_KEY-}${CODEX_API_KEY-}${MOONSHOT_API_KEY-}${KIMI_API_KEY-}" ] || taint raw_api_key
  case ${KIMI_CODE_ACCESS_TOKEN-} in sk-*) taint raw_api_key ;; esac
  ! env | grep -Eq "(^|[^A-Za-z0-9])($paid)" || taint raw_api_key
fi
# No raw key is no proof of a login. Only the placeholder of the proxy in a credential is one. Its
# value must be one that FileHoldsToken finds in a patch too, whatever the locale says of a letter.
missing() { printf 'P0 agent_auth_missing\n'; exit 0; }
[ "$MODE" != agent_login ] || logged_in || missing
if [ "$MODE" = agent_proxy ]; then
  [ -n "$SECRETS" ] || env | LC_ALL=C grep -Eq '^[A-Za-z_][A-Za-z0-9_]*_(KEY|TOKEN|SECRET)=bxds_[A-Za-z0-9_-]{8}' || missing
  for s in $SECRETS; do # read by its name, because a line of env can be a part of another value
    v=; eval "v=\${$s-}"
    case $v in bxds_*[!A-Za-z0-9_-]*) missing ;; bxds_????????*) ;; *) missing ;; esac
  done
fi
printf 'A1 ok\n'
`

const asUser = `if [ -z "$U" ]; then sh -c "$BODY"
elif command -v runuser >/dev/null 2>&1; then runuser -u "$U" -- sh -c "$BODY"
else su -s /bin/sh "$U" -c "$BODY"; fi
`

const unpackScript = `set -u
cd "$W" || { printf 'U0 no_work_dir\n'; exit 0; }
if command -v sha256sum >/dev/null 2>&1; then got=$(sha256sum < source.tar.gz); else got=$(shasum -a 256 < source.tar.gz); fi
[ "${got%% *}" = "$SHA" ] || { printf 'U0 source_digest_mismatch\n'; exit 0; }
[ -z "$U" ] || chown "$U" source.tar.gz
` + asUser

// hookScript never goes through the job wrapper, which ends whatever its job left running. All
// that the hook prints is lost here, because nobody can say what is in it.
const hookScript = `set -u
umask 077
no() { printf 'H0 %s\n' "$1"; exit 0; }
cd "$W" 2>/dev/null || no no_work_dir
[ -f job.sh ] && [ ! -L job.sh ] && [ ! -L job.env ] || no no_hook
timeout -k 1 5 true >/dev/null 2>&1 || no no_timeout
mkdir hook.once 2>/dev/null || no ran_before
chmod 600 job.sh 2>/dev/null || no setup
[ ! -f job.env ] || chmod 600 job.env 2>/dev/null || no setup
if [ -n "$U" ]; then
  chown "$U" job.sh 2>/dev/null || no setup
  [ ! -f job.env ] || chown "$U" job.env 2>/dev/null || no setup
fi
{ ` + asUser + `} </dev/null >/dev/null 2>&1
rc=$?
case $rc in
  0) ;;
  124|137) no timed_out ;;
  *) no "exit_$rc" ;;
esac
rm -f job.sh job.env 2>/dev/null
[ ! -e job.sh ] && [ ! -e job.env ] || no files_left
printf 'H1 ok\n'
`

const hookBody = `umask 077
unset BASH_ENV ENV ASCII_TOKEN
if [ -n "$U" ]; then
  eval "HOME=~$U"
  USER=$U LOGNAME=$U
  export HOME USER LOGNAME
fi
cd "$W" || exit 125
if [ -f job.env ]; then . ./job.env || exit 125; fi
if [ -d src ]; then cd src || exit 125; fi
exec bash --noprofile --norc -c "$LAUNCH" burst "$LIMIT" "$W/job.sh"
`

const hookLaunch = closeFiles + `exec timeout -k 5 "$1" bash --noprofile --norc "$2"
`

const gitEnv = `unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES
GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_TERMINAL_PROMPT=0 GIT_LITERAL_PATHSPECS=1
export GIT_CONFIG_NOSYSTEM GIT_CONFIG_GLOBAL GIT_TERMINAL_PROMPT GIT_LITERAL_PATHSPECS
g() { git -c core.hooksPath=/dev/null -c core.fsmonitor=false -c core.autocrlf=false -c core.filemode=true -c core.symlinks=true -c core.quotePath=true "$@"; }
`

const unpackTree = `set -eu
umask 022
fail() { printf 'U0 %s\n' "$1"; exit 0; }
` + gitEnv + `cd "$W"
rm -rf src
mkdir src
tar -xzf source.tar.gz -C src --no-same-owner || fail extract
cd src
g -c init.defaultBranch=main init -q --object-format="$FMT" . || fail git_init
mkdir -p .git/info
printf '* -text -filter -ident -working-tree-encoding -eol !diff\n' > .git/info/attributes
g add -A -f . || fail git_add
t=$(g write-tree) || fail write_tree
[ "$t" = "$BASE" ] || fail tree_mismatch
# The job may commit too. Its commits stay in the sandbox.
g config user.name burst && g config user.email burst@invalid && g config commit.gpgsign false || fail git_config
g commit -q --allow-empty --no-verify -m burst || fail git_commit
printf 'U1 %s\n' "$t"
`

// startScript takes started.lock only after a check that it can. A lock without
// a wrapper behind it is an error, never "already started".
const startScript = `set -u
no() { printf 'S0 %s\n' "$1"; exit 0; }
cd "$W" || no no_work_dir
[ -f job.sh ] || no no_job_script
state=started
if mkdir started.lock 2>/dev/null; then
  ok=1
  mkdir -p tmp out && chmod 700 job.sh || ok=0
  [ ! -f job.env ] || chmod 600 job.env || ok=0
  if [ -n "$U" ]; then
    chown "$U" job.sh tmp out || ok=0
    [ ! -f job.env ] || chown "$U" job.env || ok=0
  fi
  # Nothing runs yet, so the next call may try again.
  [ "$ok" = 1 ] || { rmdir started.lock; no setup_failed; }
  bash --noprofile --norc -c "$LAUNCH" burst "$W" "$U" </dev/null >/dev/null 2>&1
elif [ -d started.lock ]; then state=already
else no cannot_create_lock; fi
i=0
until [ -s pid ] || [ -f exit ]; do
  i=$((i+1)); [ "$i" -le "$ACK" ] || no the_job_wrapper_never_started
  sleep 0.1
done
printf 'S1 %s\n' "$state"
`

// closeFiles takes every inherited descriptor from 3 up away, so that the exec
// call can finish while something goes on in the background. It needs bash.
const closeFiles = `for f in /dev/fd/*; do
  n=${f##*/}
  case $n in ''|*[!0-9]*|0|1|2) ;; *) eval "exec $n>&-" ;; esac
done
`

// launchScript detaches the job. Without setsid, job control does it.
const launchScript = closeFiles + `W=$1 U=$2 s=
if command -v setsid >/dev/null 2>&1; then s=setsid; else set -m; fi
if [ -z "$U" ]; then
  nohup $s bash "$W/job.sh" </dev/null >/dev/null 2>&1 &
elif command -v runuser >/dev/null 2>&1; then
  nohup $s runuser -u "$U" -- $s bash "$W/job.sh" </dev/null >/dev/null 2>&1 &
else
  nohup $s su -s /bin/bash "$U" -c "$s bash '$W/job.sh'" </dev/null >/dev/null 2>&1 &
fi
`

// pollScript never shows more than the log limit. drop counts the bytes above
// it: exactly after the end of the job, and at least one while it still runs.
const pollScript = `set -u
cd "$W" || exit 1
alive() {
  kill -0 "$1" 2>/dev/null || return 1
  # Without an init that reaps, a dead wrapper stays a zombie, and kill -0 still finds it.
  st=$(cat "/proc/$1/stat" 2>/dev/null) || return 0
  case ${st##*) } in Z*) return 1 ;; esac
}
ex=-
if [ -f exit ]; then ex=$(cat exit)
elif [ ! -s pid ]; then ex=none
elif ! alive "$(cat pid)"; then
  # The wrapper is gone. Look again, because it may just have finished.
  if [ -f exit ]; then ex=$(cat exit); else ex=lost; fi
fi
sz=0 n=0 drop=0
if [ -f out.log ]; then sz=$(wc -c < out.log | tr -d ' '); fi
if [ -s maxlog ]; then
  m=$(cat maxlog)
  if [ "$sz" -gt "$m" ]; then drop=$((sz-m)) sz=$m; fi
fi
if [ -s dropped ]; then drop=$(cat dropped); fi
if [ "$sz" -gt "$O" ]; then n=$((sz-O)); [ "$n" -le "$MAX" ] || n=$MAX; fi
printf 'B1 %s %s %s %s\n' "$sz" "$ex" "$n" "$drop"
[ "$n" -eq 0 ] || tail -c "+$((O+1))" out.log | head -c "$n" | base64 | tr -d '\n'
`

const stopScript = `set -u
cd "$W" || exit 1
num() { v=$(cat "$1" 2>/dev/null) || v=; case $v in ''|*[!0-9]*|0|1) v=;; esac; printf %s "$v"; }
gone() { i=0; while [ ! -f exit ]; do i=$((i+1)); [ "$i" -le "$1" ] || return 1; sleep 0.1; done; }
c=$(num cpid) p=$(num pid)
if [ -n "$p" ] && [ ! -f exit ]; then
  [ -z "$c" ] || kill -TERM -- "-$c" 2>/dev/null
  if ! gone 50; then
    [ -z "$c" ] || kill -KILL -- "-$c" 2>/dev/null
    gone 60 || kill -KILL -- "-$p" 2>/dev/null || kill -KILL "$p" 2>/dev/null
  fi
fi
printf 'K1 ok\n'
`

const exportScript = `set -u
cd "$W" || { printf 'E0 no_work_dir\n'; exit 0; }
` + asUser

const exportTree = `set -u
fail() { printf 'E0 %s\n' "$1"; exit 0; }
` + gitEnv + `O=$W/out
mkdir -p "$O"
cd "$W/src" || fail source_tree_is_gone
rm -f "$O/patch" "$O/report.tar" "$O/index" "$O/index.lock" "$O/skipped"
: > "$O/skipped"
sha=- size=0 over=0 rsize=0
swap() { tr '\n\000' '\000\n'; }
T=$(printf '\t')
if [ "$PATCH" = 1 ]; then
  [ "$(g rev-parse --show-toplevel 2>/dev/null)" = "$(pwd -P)" ] || fail repo_is_damaged
  # Files that the job added by force although they are ignored.
  g ls-files -z -c -i --exclude-standard > "$O/forced" 2>/dev/null || : > "$O/forced"
  GIT_INDEX_FILE=$O/index; export GIT_INDEX_FILE
  g read-tree "$BASE" || fail read_tree
  g add -A --ignore-errors -- . 2> "$O/add.err"; added=$?
  [ ! -s "$O/forced" ] || g update-index --add --remove -z --stdin < "$O/forced" 2>/dev/null || :
  back() { # put the paths in $1 back to the baseline and report them as $2
    [ -s "$1" ] || return 0
    g reset -q --pathspec-from-file="$1" --pathspec-file-nul "$BASE" >/dev/null 2>&1 || fail "reset_$2"
    swap < "$1" | sed "s/^/$2:/" | swap >> "$O/skipped"
  }
  g ls-files -s -z | swap | sed -n "s/^160000 [0-9a-f]* 0$T//p" | swap > "$O/list"
  back "$O/list" nested
  if [ "$added" != 0 ]; then
    # git refuses a nested repo without a commit. Any other reason is reported.
    find . -mindepth 2 -name .git -prune -exec sh -c 'for p; do p=${p%/.git}; git check-ignore -q "$p" || printf "%s\000" "${p#./}"; done' sh {} + > "$O/list"
    back "$O/list" nested
    if grep -v -e 'does not have a commit checked out' -e 'adding files failed' -e '^hint:' -e '^warning:' "$O/add.err" >/dev/null; then
      printf 'unreadable:\000' >> "$O/skipped"
    fi
  fi
  bin=
  if [ "$BIN" = 1 ]; then bin=--binary; else
    g diff-index --cached --numstat -z --no-renames --no-ext-diff --no-textconv "$BASE" | swap | sed -n "s/^-$T-$T//p" | swap > "$O/list"
    back "$O/list" binary
  fi
  g diff-index --cached -p $bin --full-index --no-renames --no-ext-diff --no-textconv --no-color --unified=3 --inter-hunk-context=0 \
    --diff-algorithm=myers --src-prefix=a/ --dst-prefix=b/ "$BASE" > "$O/patch.tmp" || fail diff
  size=$(wc -c < "$O/patch.tmp" | tr -d ' ')
  if command -v sha256sum >/dev/null 2>&1; then sha=$(sha256sum < "$O/patch.tmp"); else sha=$(shasum -a 256 < "$O/patch.tmp"); fi
  sha=${sha%% *}
  if [ "$size" -gt "$MAXP" ]; then over=1; rm -f "$O/patch.tmp"; else mv "$O/patch.tmp" "$O/patch"; fi
fi
if [ $# -gt 0 ]; then
  : > "$O/list"
  for r in "$@"; do
    # Refuse a symlink in any element, so that a report can't reach out of the tree.
    rest=$r cur=. bad=0
    while [ -n "$rest" ]; do
      cur=$cur/${rest%%/*}
      [ ! -L "$cur" ] || bad=1
      case $rest in */*) rest=${rest#*/} ;; *) rest= ;; esac
    done
    if [ "$bad" = 1 ]; then printf 'symlink:%s\000' "$r" >> "$O/skipped"; continue; fi
    [ -e "./$r" ] || { printf 'missing:%s\000' "$r" >> "$O/skipped"; continue; }
    find "./$r" -type f -print0 >> "$O/list"
  done
  if [ -s "$O/list" ]; then
    COPYFILE_DISABLE=1 tar -cf "$O/report.tar" --null -T "$O/list" || fail report
    rsize=$(wc -c < "$O/report.tar" | tr -d ' ')
    if [ "$rsize" -gt "$MAXR" ]; then rsize=-1; rm -f "$O/report.tar"; fi
  fi
fi
sk=-
if [ -s "$O/skipped" ]; then sk=$(head -c 16384 "$O/skipped" | base64 | tr -d '\n'); fi
printf 'E1 %s %s %s %s %s\n' "$sha" "$size" "$over" "$rsize" "$sk"
`

// jobScript is the wrapper around the job. The caller puts five assignments in
// front of it: W, LIMIT, MAXLOG, HAS_TIMEOUT and the base64 payloads.
const jobScript = `set -u
umask 022
# ASCII_TOKEN opens ports of a Boat sandbox to the internet, even with noEnv. No job or log needs it.
unset BASH_ENV ENV ASCII_TOKEN
if [ "${1:-}" = inner ]; then
  cd "$W/src" || exit 126
  if [ -f "$W/job.env" ]; then . "$W/job.env" || exit 126; fi
  if [ -s "$W/job.setup" ]; then bash "$W/job.setup" || exit $?; fi
  if [ -s "$W/job.argv" ]; then
    argv=()
    while IFS= read -r -d '' a; do argv+=("$a"); done < "$W/job.argv"
    # Bash 3.2 returns 126 instead of POSIX 127 when exec misses a path.
    case "${argv[0]}" in */*) [ -e "${argv[0]}" ] || { printf '%s: not found\n' "${argv[0]}" >&2; exit 127; } ;; *) command -v "${argv[0]}" >/dev/null 2>&1 || { printf '%s: not found\n' "${argv[0]}" >&2; exit 127; } ;; esac
    exec "${argv[@]}"
  fi
  exec bash "$W/job.cmd"
fi
put() { printf %s "$1" > "$W/$2.tmp" && mv "$W/$2.tmp" "$W/$2"; }
put $$ pid
if printf YQ== | base64 -d >/dev/null 2>&1; then D=-d; else D=-D; fi
printf %s "$ARGV64" | base64 $D > "$W/job.argv"
printf %s "$SETUP64" | base64 $D > "$W/job.setup"
printf %s "$CMD64" | base64 $D > "$W/job.cmd"
# After a drop from root, HOME still points at the home of root.
if [ ! -O "${HOME:-/nonexistent}" ]; then
  me=$(id -un)
  eval "HOME=~$me"
  USER=$me LOGNAME=$me
  export HOME USER LOGNAME
fi
export TMPDIR="$W/tmp" CI=1 BURST=1
mkdir -p "$W/tmp" "$W/out"
rm -f "$W/log.pipe"
mkfifo "$W/log.pipe"
set -m # each background job gets its own process group
# tee writes each read at once, so a slow job can be watched, and it goes on when
# its file is full, so the job never gets SIGPIPE. The file limit (1 KiB units in
# bash) is always above MAXLOG: a longer file means that something was cut.
put "$MAXLOG" maxlog
: > "$W/out.log"
{
  trap '' XFSZ
  all=$( ( ulimit -f $((MAXLOG/1024+1)); exec tee -a "$W/out.log" ) | wc -c )
  over=$((all-MAXLOG))
  [ "$over" -gt 0 ] || over=0
  put "$over" dropped
} < "$W/log.pipe" 2>/dev/null &
drain=$!
watch=
if [ "$HAS_TIMEOUT" = 1 ]; then
  timeout -k 5 "$LIMIT" bash --noprofile --norc "$W/job.sh" inner </dev/null > "$W/log.pipe" 2>&1 &
  child=$!
else
  bash --noprofile --norc "$W/job.sh" inner </dev/null > "$W/log.pipe" 2>&1 &
  child=$!
  # A sleep that was killed is no timeout: the job had ended and the watch goes.
  ( sleep "$LIMIT" && : > "$W/timedout" && kill -TERM -- "-$child" && sleep 5 && kill -KILL -- "-$child" ) </dev/null >/dev/null 2>&1 &
  watch=$!
fi
set +m
trap 'kill -TERM -- "-$child" 2>/dev/null' TERM INT HUP
put "$child" cpid
while :; do
  wait "$child"; rc=$?
  kill -0 "$child" 2>/dev/null || break # a trap ended the wait early
done
[ -z "$watch" ] || kill -KILL -- "-$watch" 2>/dev/null
[ ! -f "$W/timedout" ] || rc=124
kill -KILL -- "-$child" 2>/dev/null # leftovers that would hold the log open
i=0
while kill -0 "$drain" 2>/dev/null && [ "$i" -lt 50 ]; do sleep 0.1; i=$((i+1)); done
kill -KILL -- "-$drain" 2>/dev/null
put "$rc" exit
`
