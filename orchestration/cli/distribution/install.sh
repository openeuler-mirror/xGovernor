#!/bin/sh
# Install the xGovernor bundles beside this release script.
set -eu

version='@XG_VERSION@'
mode=
location=
packages=xg-go
agent=default
no_viewer=

work=
log=
installer_pid=
installer_started=
failure=
conclusion=
operation=Installation
prefix=${HOME:-}/.local/share
manifest="$prefix/xg-go/deployment.json"
if [ -n "${HOME:-}" ] && { [ -e "$manifest" ] || [ -L "$manifest" ]; }; then
    operation=Upgrade
fi

colored() {
    if [ -n "$1" ] && [ -t 1 ]; then
        printf '\033[%sm%s\033[0m\n' "$1" "$2"
    else
        printf '%s\n' "$2"
    fi
}

group() {
    [ -n "$3" ] || return 0
    printf '\n'
    colored "$2" "$1:"
    printf '%s\n' "$3" | sed 's/^/    /'
}

fail() {
    if [ -z "$work" ]; then
        printf 'error: %s\n' "$*" >&2
    fi
    failure=$*
    exit 1
}

create_log() {
    mktemp "${TMPDIR:-/tmp}/xg-install.log.XXXXXXXX"
}

cleanup() {
    status=$?
    trap - 0 HUP INT TERM
    notes=
    errors=
    extra_warning=
    if [ "$status" -ne 0 ]; then
        errors=${failure:-Installer exited with status $status}
        if [ -z "$installer_started" ] || grep -qx 'No installation changes\.' "$log"; then
            if [ "$operation" = Upgrade ]; then
                notes='The previous installation is unchanged.'
            else
                notes='Nothing was installed.'
            fi
        elif grep -q '^error: .*Rollback incomplete' "$log"; then
            notes='Rollback incomplete. Keep the backup and rerun the installer.'
        elif [ -n "$log" ] && grep -q '^Installation changes rolled back' "$log"; then
            notes='Installation changes rolled back.'
        else
            notes='Rerun the installer to recover any unfinished changes.'
        fi
    fi
    if [ -n "$work" ] && ! rm -rf -- "$work" 2>/dev/null; then
        if [ "$status" -eq 0 ]; then
            extra_warning="Could not remove $work."
        else
            errors="$errors
Could not remove $work."
        fi
    fi
    infos=
    warnings=
    if [ -n "$log" ]; then
        infos=$(sed -n 's/^info: //p' "$log" | awk 'NF && !seen[$0]++')
        warnings=$(sed -n 's/^warning: //p; s/^Setup warning: //p' "$log")
    fi
    if [ "$status" -ne 0 ]; then
        warnings=$(printf '%s\n' "$warnings" | awk 'NF && !seen[$0]++')
        if [ -n "$log" ]; then
            printf '%s failed:\n%s\n' "$operation" "$errors" >>"$log" 2>/dev/null || :
        fi
        printf '%s\n' "$notes" "Log: ${log:-Unavailable}" >&2
        group info '' "$infos" >&2
        group warning 33 "$warnings" >&2
        group error 31 "$(printf '%s\n' "$errors" | awk 'NF && !seen[$0]++')" >&2
        printf '\n' >&2
        colored 31 "$operation failed." >&2
    elif [ -n "$conclusion" ]; then
        if ! rm -f -- "$log" 2>/dev/null; then
            extra_warning="$extra_warning
Could not remove $log."
        fi
        warnings=$(printf '%s\n' "$warnings" "$extra_warning" | awk 'NF && !seen[$0]++')
        count=$(printf '%s\n' "$warnings" | awk 'NF { count++ } END { print count+0 }')
        color=33
        case "$count" in
            0) color=32 ;;
            1) conclusion="$conclusion with 1 warning" ;;
            *) conclusion="$conclusion with $count warnings" ;;
        esac
        group info '' "$infos"
        group warning 33 "$warnings"
        printf '\n'
        colored "$color" "$conclusion."
    fi
    exit "$status"
}

interrupt() {
    failure="Installer interrupted"
    if [ -n "$installer_pid" ]; then
        trap '' HUP INT TERM
        kill -TERM "$installer_pid" 2>/dev/null || :
        wait "$installer_pid" || :
        show_failure "$operation"
    fi
    exit "$1"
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
# Before the first write, report missing tools even if Python cannot start.
failed=
transfer=cp
[ "$mode" = --from ] || transfer=curl
for tool in sh uname mktemp cat sed awk grep tail rm "$transfer"; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        printf 'error: install %s on PATH for %s installation.\n' "$tool" "$mode" >&2
        failed=yes
    fi
done
if ! command -v python3 >/dev/null 2>&1; then
    printf 'error: install CPython 3.11–3.14 as python3 on PATH.\n' >&2
    failed=yes
else
    python3 -IBS -c @XG_PREFLIGHT@ || failed=yes
fi
if [ -z "${HOME:-}" ] || [ ! -d "$HOME" ]; then
    printf 'error: set HOME to your home directory.\n' >&2
    failed=yes
fi
[ -z "$failed" ] || exit 1

os=$(uname -s 2>/dev/null) || fail "could not determine the host OS"
arch=$(uname -m 2>/dev/null) || fail "could not determine the host architecture"
case "$os/$arch" in
    Linux/aarch64|Linux/x86_64) platform=linux ;;
    Darwin/arm64|Darwin/x86_64) platform=darwin ;;
    *) fail "unsupported host: $os $arch" ;;
esac

trap cleanup 0
trap 'interrupt 129' HUP
trap 'interrupt 130' INT
trap 'interrupt 143' TERM

work=$(mktemp -d 2>/dev/null) || fail "cannot create a temporary directory"
log=$(create_log 2>/dev/null) || fail "cannot create an installation log"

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
    detail=$(sed -n '/^error: /,$p' "$log" | sed 's/^error: //')
    [ -n "$detail" ] || detail=$(tail -n 1 "$log")
    failure=${detail:-$1 failed}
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
    fetch "$archive" || { printf '%s\n' "could not obtain $archive" >&2; return 1; }
    fetch "$archive.sha256" || { printf '%s\n' "could not obtain $archive.sha256" >&2; return 1; }
    checksum=$(cat "$work/$archive.sha256") || { printf '%s\n' "could not read $archive.sha256" >&2; return 1; }
    digest=${checksum%% *}
    [ "$checksum" = "$digest  $archive" ] || { printf '%s\n' "invalid checksum file for $archive" >&2; return 1; }
    python3 -I - "$work" "$archive" "$name" "$version" "$arch" "$platform" "$digest" <<'PY'
import hashlib
import json
from pathlib import Path
import sys
import tarfile

root, filename, name, version, arch, platform, digest = sys.argv[1:]
root = Path(root)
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
if "platform" not in info:
    sys.exit("Unsupported release manifest (platform); use a bundle from the current release.")
if (info["name"], info["version"], info["machine"], info["platform"]) != (name, version, arch, platform):
    sys.exit("Archive identity does not match the release")
PY
}

if [ "$operation" = Upgrade ]; then
    printf 'Upgrading xg-go %s (%s-%s)\n' "$version" "$platform" "$arch"
else
    printf 'Installing xg-go %s (%s-%s)\n' "$version" "$platform" "$arch"
fi
# Verify and extract every selected package before making any installation changes.
for name in $packages; do
    step "Verifying $name package" verify_package "$name"
done

# Keep the installation lock through both packages and setup. Forward signals
# while waiting, and leave the terminal available for interactive setup.
set -- "$work/xg-go/install.py" "$log" "$agent" "$packages" ${no_viewer:+"$no_viewer"}
python3 -IB -c '
import runpy
import sys

script, log, agent, packages = sys.argv[1:5]
sys.argv[:5] = [script]
runpy.run_path(script)["main"](release=(log, agent, "xg-server" in packages.split()))
' "$@" 3>&1 >>"$log" 2>&1 &
installer_pid=$!
installer_started=yes
wait "$installer_pid" || show_failure "$operation"
installer_pid=
sed -n '/^Configuration: /p; /^To use xg-go, /p; /^Replay viewer: /p;
    /^Find the replay viewer address /p; /^Start the viewer with: /p;
    /^Installed xg-server /p; /^Upgraded xg-server /p; /^Add to your shell: /p' "$log"

upgrade_versions=$(sed -n 's/^xg-go upgrade versions: //p' "$log")
if [ "$operation" = Upgrade ]; then
    conclusion="Upgraded xg-go ${upgrade_versions:-unknown -> $version}"
else
    conclusion="Installed xg-go $version"
fi
