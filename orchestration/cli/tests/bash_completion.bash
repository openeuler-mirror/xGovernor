#!/usr/bin/env bash
set -eo pipefail

bash -n "$1"
source "$1"
xg-go() {
    [[ $* == 'list --ids' ]] || return 1
    printf '%s\n' newest-id older-id
}

COMP_WORDS=(xg-go status '')
COMP_CWORD=2
_xg_go_complete xg-go '' status
[[ "${COMPREPLY[*]}" == 'newest-id older-id' ]]
