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
rollback=
failure=
conclusion=
existing_attempted=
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
        rolled_back=
        rollback_failed=
        if [ -z "$log" ]; then
            log=$(create_log 2>/dev/null || TMPDIR=/tmp create_log 2>/dev/null) ||
                log=
        fi
        case " $rollback " in
            *" xg-go "*)
                for target in $(sed -n 's/^Registered agent plugin: \(opencode\|xiaoo\)$/\1/p' "$log"); do
                    if ! PYTHONDONTWRITEBYTECODE=1 "$prefix/xg-go/bin/xg-go" --config "$config" install --target "$target" --uninstall >>"$log" 2>&1; then
                        rollback_failed=yes
                        errors="$errors
Could not remove the $target plugin."
                    fi
                done
                ;;
        esac
        for name in $rollback; do
            if [ "$(deployment_state "$name" 2>>"$log")" = new ]; then
                continue
            fi
            if python3 "$work/$name/install.py" --uninstall >>"$log" 2>&1; then
                rolled_back=yes
            else
                rollback_failed=yes
                errors="$errors
Could not roll back $name. Rerun this command to resume."
            fi
        done
        if [ -n "$rollback_failed" ]; then
            notes='Rollback incomplete.'
        elif [ -n "$existing_attempted" ]; then
            # Only newly installed packages are removed by rollback.
            if [ -n "$rolled_back" ]; then
                notes='Rolled back new packages; changes to existing installations may remain.'
            else
                notes='Changes to the existing installation may remain.'
            fi
        elif [ "$operation" = Upgrade ]; then
            notes='The previous installation is unchanged.'
        elif [ -n "$rolled_back" ]; then
            notes='Rolled back; nothing was installed.'
        else
            notes='Nothing was installed.'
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
trap cleanup 0
trap 'failure="Installer interrupted"; exit 129' HUP
trap 'failure="Installer interrupted"; exit 130' INT
trap 'failure="Installer interrupted"; exit 143' TERM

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
os=$(uname -s 2>/dev/null) || fail "could not determine the host OS"
arch=$(uname -m 2>/dev/null) || fail "could not determine the host architecture"
case "$os/$arch" in
    Linux/aarch64|Linux/x86_64) platform=linux ;;
    Darwin/arm64|Darwin/x86_64) platform=darwin ;;
    *) fail "unsupported host: $os $arch" ;;
esac
[ -n "${HOME:-}" ] || fail "set HOME to your home directory"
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
    detail=$(tail -n 1 "$log" | sed 's/^error: //')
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

read_configuration() {
    python3 -I - "$work/xg-go/install.py" "$prefix/xg-go" 2>>"$log" <<'PYTHON'
from pathlib import Path
import runpy
import sys

installer = runpy.run_path(sys.argv[1])
print(installer["read_deployment"](Path(sys.argv[2]))["paths"]["config"])
PYTHON
}

check_configuration() {
    if detail=$("$work/xg-go/bin/xg-go" --config "$config" algorithms 2>&1 >/dev/null); then
        return 0
    fi
    printf '  Checking xg-go configuration ... failed\n' >&2
    case "$detail" in
        "$config is not valid for this version: "*)
            uninstall=$(python3 -c 'import shlex, sys; print(shlex.quote(sys.argv[1]))' "$prefix/xg-go/uninstall.py")
            fail "$detail
Remove the field, or reinstall to reset the configuration:
  python3 $uninstall --uninstall
  then run the install command again
Reinstalling resets saved settings and credentials. Run xg-go setup afterwards."
            ;;
        *) fail "${detail:-Could not check xg-go configuration: $config}" ;;
    esac
}

checked_config=
if [ -f "$manifest" ]; then
    config=$(read_configuration) || show_failure "Reading xg-go configuration"
    check_configuration
    checked_config=$config
fi

for name in $packages; do
    state=$(deployment_state "$name" 2>>"$log") || show_failure "Inspecting $name deployment"
    action=Installing
    if [ "$state" = new ]; then
        rollback="$name $rollback"
    else
        existing_attempted=yes
        if [ -e "$prefix/$name/deployment.json" ] || [ -L "$prefix/$name/deployment.json" ]; then
            action=Upgrading
        fi
    fi
    set -- "$work/$name/install.py"
    if [ "$name" = xg-go ] && [ -n "$no_viewer" ]; then
        set -- "$@" "$no_viewer"
    fi
    step "$action $name" python3 -I -c '
import runpy
import sys

sys.argv[0] = sys.argv.pop(1)
runpy.run_path(sys.argv[0])["main"](upgrade_existing=True)
' "$@"
    if [ "$name" = xg-go ]; then
        go_state=$state
    fi
done
config=$(read_configuration) || show_failure "Reading xg-go configuration"
if [ "$config" != "$checked_config" ]; then
    check_configuration
fi
set -- "$config" --install-version "$version" --log "$log"
if [ "$go_state" = existing ]; then
    set -- "$@" --upgrade
fi
if [ "$agent" != default ]; then
    set -- "$@" --agent "$agent"
fi
python3 -IB "$prefix/xg-go/plugins/setup.py" "$@" || {
    detail=$(sed -n 's/^Setup error: //p' "$log" | tail -n 1)
    fail "${detail:-Could not set up the agent}"
}
rollback=
sed -n '/^Configuration: /p; /^To use xg-go, /p; /^Replay viewer: /p;
    /^Find the replay viewer address /p; /^Start the viewer with: /p;
    /^Installed xg-server /p; /^Upgraded xg-server /p; /^Add to your shell: /p' "$log"

upgrade_versions=$(sed -n 's/^xg-go upgrade versions: //p' "$log")
if [ "$operation" = Upgrade ]; then
    conclusion="Upgraded xg-go ${upgrade_versions:-unknown -> $version}"
else
    conclusion="Installed xg-go $version"
fi
