#!/bin/bash
# Expande \ir/\i recursivamente (caminhos relativos ao arquivo que inclui).
# Assim o SQL pode ser enviado via stdin para psql local ou dentro do container.
# Um arquivo incluído que não existe é erro (retorno 1), como no \ir do psql.
expand_sql() {
    local file=$1 dir line
    if [[ ! -f "$file" ]]; then
        echo "expand_sql: arquivo não encontrado: $file" >&2
        return 1
    fi
    dir="$(cd "$(dirname "$file")" && pwd)"
    while IFS= read -r line || [[ -n "$line" ]]; do
        line=${line%$'\r'}
        if [[ "$line" =~ ^\\ir[[:space:]]+(.+)$ ]]; then
            expand_sql "$dir/${BASH_REMATCH[1]}" || return 1
        else
            printf '%s\n' "$line"
        fi
    done < "$file"
}
