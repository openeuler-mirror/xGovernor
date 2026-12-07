#!/usr/bin/env bash
set -eo pipefail

bash -n "$1"
source "$1"
for command in run status result cancel list export reconcile-usage setup; do
    grep -q "$command" "$1"
done

xg-go() {
    [[ $* == 'list --ids' ]] || return 1
    printf '%s\n' newest-id older-id
}

COMP_WORDS=(xg-go st)
COMP_CWORD=1
_xg_go_complete xg-go st xg-go
[[ "${COMPREPLY[*]}" == status ]]

COMP_WORDS=(xg-go status '')
COMP_CWORD=2
_xg_go_complete xg-go '' status
[[ "${COMPREPLY[*]}" == 'newest-id older-id' ]]
