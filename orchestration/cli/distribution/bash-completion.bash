
_xg_go_complete() {
    local i action= ids id
    local -a config=()
    for ((i = 1; i < COMP_CWORD; i++)); do
        case ${COMP_WORDS[i]} in
            --config|--after-sequence|--after|--from|--limit|--reason|--output)
                ((++i < COMP_CWORD)) || { action=; break; }
                [[ ${COMP_WORDS[i-1]} != --config ]] || config=(--config "${COMP_WORDS[i]}")
                ;;
            --json) ;;
            status|result|cancel|export|reconcile-usage) [[ -z $action ]] || break; action=${COMP_WORDS[i]} ;;
            --) [[ -n $action ]] && ((i + 1 == COMP_CWORD)) || break ;;
            *) break ;;
        esac
    done
    if [[ -n $action && i -eq COMP_CWORD && $2 != -* ]]; then
        COMPREPLY=()
        compopt +o bashdefault +o default 2>/dev/null || :
        ids=$("$1" "${config[@]}" list --ids 2>/dev/null) || return 0
        while IFS= read -r id; do
            [[ -n $id && $id == "$2"* ]] && COMPREPLY+=("$id")
        done <<< "$ids"
        return 0
    fi
    _xg__go "$@"
}
complete -F _xg_go_complete -X worker -o nosort -o bashdefault -o default xg-go
