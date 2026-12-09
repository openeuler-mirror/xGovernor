#!/bin/sh
# Install the xGovernor bundles beside this release script.
set -eu

version='@XG_VERSION@'
mode=
location=
packages=xg-go
agent=default
no_viewer=

fail() {
    printf '%s\n' "install.sh: $*" >&2
    exit 1
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --from|--base-url)
            [ "$#" -ge 2 ] && [ -n "$2" ] || fail "$1 requires a value"
            [ -z "$mode" ] || fail "choose exactly one of --from and --base-url"
            mode=$1
            location=$2
            shift
            ;;
        --no-plugin)
            [ "$agent" = default ] || [ "$agent" = skip ] || fail "choose either --no-plugin or --agent"
            agent=skip
            ;;
        --agent)
            [ "$#" -ge 2 ] || fail "--agent requires a value"
            case "$2" in
                opencode|xiaoo) ;;
                *) fail "unknown agent: $2 (choose opencode or xiaoo)" ;;
            esac
            case "$agent" in
                default|"$2") agent=$2 ;;
                skip) fail "choose either --no-plugin or --agent" ;;
                *) fail "choose one agent with --agent" ;;
            esac
            shift
            ;;
        --with-server) packages='xg-go xg-server' ;;
        --no-viewer) no_viewer=--no-viewer ;;
        -h|--help)
            printf '%s\n' 'Usage: sh install.sh (--from DIR | --base-url URL) [--agent opencode|xiaoo] [--no-plugin] [--with-server] [--no-viewer]'
            exit 0
            ;;
        *) fail "unknown option: $1" ;;
    esac
    shift
done
case "$mode" in
    --from) [ -d "$location" ] || fail "release directory not found: $location" ;;
    --base-url)
        case "$location" in
            https://*) protocols='=https' ;;
            http://*)
                authority=${location#http://}
                authority=${authority%%/*}
                case "$authority" in
                    127.0.0.1|localhost|'[::1]') ;;
                    127.0.0.1:*|localhost:*|'[::1]':*)
                        case "${authority##*:}" in
                            ''|*[!0-9]*) fail "invalid loopback port" ;;
                        esac
                        case "${authority%:*}" in
                            127.0.0.1|localhost|'[::1]') ;;
                            *) fail "invalid loopback authority" ;;
                        esac
                        ;;
                    *) fail "--base-url allows HTTP only for 127.0.0.1, localhost or [::1]" ;;
                esac
                protocols='=http,https'
                ;;
            *) fail "--base-url requires HTTPS or a loopback HTTP URL" ;;
        esac
        ;;
    *) fail "specify --from DIR or --base-url URL" ;;
esac
case "$version" in
    ''|*[!a-zA-Z0-9.+-]*) fail "use install.sh from a built release" ;;
esac
os=$(uname -s)
arch=$(uname -m)
case "$os/$arch" in
    Linux/aarch64|Linux/x86_64) platform=linux ;;
    Darwin/arm64|Darwin/x86_64) platform=darwin ;;
    *) fail "unsupported host: $os $arch" ;;
esac
: "${HOME:?Set HOME to your home directory}"
work=$(mktemp -d) || fail "cannot create a temporary directory"
log=$(mktemp "${TMPDIR:-/tmp}/xg-install.log.XXXXXXXX") || {
    rm -rf -- "$work"
    fail "cannot create an installation log"
}
rollback=
cleanup() {
    status=$?
    trap - 0 HUP INT TERM
    if [ "$status" -ne 0 ]; then
        case " $rollback " in
            *" xg-go "*)
                for target in $(sed -n 's/^Registered agent plugin: \(opencode\|xiaoo\)$/\1/p' "$log"); do
                    PYTHONDONTWRITEBYTECODE=1 "$prefix/xg-go/bin/xg-go" --config "$config" install --target "$target" --uninstall >>"$log" 2>&1 ||
                        printf '%s\n' "install.sh: could not remove the $target plugin" >&2
                done
                ;;
        esac
        for name in $rollback; do
            if [ "$(deployment_state "$name" 2>>"$log")" = new ]; then
                continue
            fi
            python3 "$work/$name/install.py" --uninstall >>"$log" 2>&1 ||
                printf '%s\n' "install.sh: could not roll back $name; rerun this command to resume" >&2
        done
    fi
    if [ "$status" -eq 0 ]; then rm -f -- "$log"; fi
    rm -rf -- "$work" || printf '%s\n' "install.sh: could not remove $work" >&2
    exit "$status"
}
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

fetch() {
    if [ "$mode" = --from ]; then
        cp -- "$location/$1" "$work/$1"
    else
        asset=$1
        shift
        if [ "$protocols" = '=http,https' ]; then
            set -- --noproxy '*'
        fi
        curl --disable -fsSL --proto "$protocols" --proto-redir '=https' "$@" \
            -o "$work/$asset" -- "${location%/}/$asset"
    fi
}

show_failure() {
    printf '  %s ... failed\n' "$1" >&2
    tail -n 3 "$log" >&2
    printf 'Installation log: %s\n' "$log" >&2
    exit 1
}

step() {
    label=$1
    shift
    if ("$@") >>"$log" 2>&1; then
        printf '  %s ... done\n' "$label"
    else
        show_failure "$label"
    fi
}

verify_package() {
    name=$1
    archive="$name-$version-$platform-$arch.tar.gz"
    fetch "$archive" || fail "could not obtain $archive"
    fetch "$archive.sha256" || fail "could not obtain $archive.sha256"
    checksum=$(cat "$work/$archive.sha256") || fail "could not read $archive.sha256"
    digest=${checksum%% *}
    [ "$checksum" = "$digest  $archive" ] || fail "invalid checksum file for $archive"
    python3 -I - "$work" "$archive" "$name" "$version" "$arch" "$platform" "$digest" <<'PY' || fail "could not verify or unpack $archive"
import hashlib
import json
from pathlib import Path
import sys
import tarfile

root, filename, name, version, arch, platform, digest = sys.argv[1:]
root = Path(root)
if not (3, 11) <= sys.version_info[:2] <= (3, 14):
    sys.exit("Use Python 3.11–3.14 matching the bundle")
with (root / filename).open("rb") as stream:
    if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
        sys.exit("Checksum verification failed")
with tarfile.open(root / filename, "r:gz") as archive:
    members = archive.getmembers()
    if any(Path(member.name).parts[:1] != (name,) for member in members):
        sys.exit("Unexpected top-level archive member")
    if hasattr(tarfile, "data_filter"):
        archive.extractall(root, members=members, filter="data")
    else:
        # CPython before 3.11.4 (for example Debian 12): apply the data filter's rules.
        base = root.resolve()
        def inside(name):
            return (base / name).resolve().is_relative_to(base)
        for member in members:
            link = str(Path(member.name).parent / member.linkname) if member.issym() else member.linkname
            if (Path(member.name).is_absolute() or not inside(member.name)
                    or (member.issym() or member.islnk()) and (Path(member.linkname).is_absolute() or not inside(link))
                    or not (member.isreg() or member.isdir() or member.issym() or member.islnk())):
                sys.exit("Unsafe archive member")
            member.uid = member.gid = 0
            member.uname = member.gname = ""
            member.mode &= 0o755
        archive.extractall(root, members=members)
info = json.loads((root / name / "distribution.json").read_bytes())
if (info["name"], info["version"], info["machine"], info.get("platform", "linux")) != (name, version, arch, platform):
    sys.exit("Archive identity does not match the release")
PY
}

printf 'Installing xg-go %s (%s-%s)\n' "$version" "$platform" "$arch"
# Verify and extract every selected package before making any installation changes.
for name in $packages; do
    step "Verifying $name package" verify_package "$name"
done

deployment_state() {
    python3 -I - "$work/$1/install.py" "$prefix/$1" <<'PY'
import os
from pathlib import Path
import runpy
import sys

installer = runpy.run_path(sys.argv[1])
prefix = Path(sys.argv[2]).absolute()
paths = (prefix / installer["DEPLOYMENT"], *installer["journal_paths"](prefix))
print("existing" if any(os.path.lexists(path) for path in paths) else "new")
PY
}

prefix="$HOME/.local/share"
for name in $packages; do
    state=$(deployment_state "$name" 2>>"$log") || show_failure "Inspecting $name deployment"
    if [ "$state" = new ]; then
        rollback="$name $rollback"
    fi
    set -- "$work/$name/install.py"
    if [ "$name" = xg-go ] && [ -n "$no_viewer" ]; then
        set -- "$@" "$no_viewer"
    fi
    step "Installing $name" python3 -I -c '
import runpy
import sys

sys.argv[0] = sys.argv.pop(1)
runpy.run_path(sys.argv[0])["main"](upgrade_existing=True)
' "$@"
    if [ "$name" = xg-go ]; then
        go_state=$state
        sed -n '/^Removed deprecated field /p' "$log"
    fi
done
config=$(python3 -I - "$work/xg-go/install.py" "$prefix/xg-go" 2>>"$log" <<'PYTHON'
from pathlib import Path
import runpy
import sys

installer = runpy.run_path(sys.argv[1])
print(installer["read_deployment"](Path(sys.argv[2]))["paths"]["config"])
PYTHON
) || show_failure "Reading xg-go configuration"
set -- "$config" --install-version "$version" --log "$log"
if [ "$go_state" = existing ]; then
    set -- "$@" --upgrade
fi
if [ "$agent" != default ]; then
    set -- "$@" --agent "$agent"
fi
python3 -IB "$prefix/xg-go/plugins/setup.py" "$@" || show_failure "Setting up agent"
rollback=

printf 'Configuration: %s\n' "$config"
case "$packages" in
    *xg-server*)
        printf 'Installed xg-server in %s\n' "$prefix/xg-server"
        printf '%s\n' 'Optional for xg-server: export PATH="$HOME/.local/share/xg-server/bin:$PATH"'
        ;;
esac
sed -n '/^Upgrading /p; /^Skipping existing file: /p; /^To use xg-go, /p' "$log"
sed -n '/^Replay viewer: /p; /^Find the replay viewer address /p; /Start the viewer with: /p' "$log"
