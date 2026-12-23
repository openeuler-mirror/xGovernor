
_xg_go_complete() {
    local i action= ids id
    local -a config=()
    for ((i = 1; i < COMP_CWORD; i++)); do
        case ${COMP_WORDS[i]} in
            --config|--after-sequence|--after|--limit|--reason|--output|--pending|--candidate)
                ((++i < COMP_CWORD)) || { action=; break; }
                [[ ${COMP_WORDS[i-1]} != --config ]] || config=(--config "${COMP_WORDS[i]}")
                ;;
            --json) ;;
            --algorithm|-a)
                if ((i + 1 == COMP_CWORD)); then
                    local names
                    names=$("$1" "${config[@]}" algorithms 2>/dev/null) || return 0
                    COMPREPLY=()
                    while IFS= read -r id; do
                        COMPREPLY+=("$id")
                    done < <(compgen -W "${names//[\[\]\",]/ }" -- "$2")
                    return 0
                fi
                ((++i))
                ;;
            run|status|result|cancel|export|reconcile-usage) [[ -z $action ]] || break; action=${COMP_WORDS[i]} ;;
            --) [[ -n $action ]] && ((i + 1 == COMP_CWORD)) || break ;;
            *) break ;;
        esac
    done
    if [[ -n $action && $action != run && i -eq COMP_CWORD && $2 != -* ]]; then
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
