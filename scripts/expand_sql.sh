#!/bin/bash
# Expande \ir/\i recursivamente (caminhos relativos ao arquivo que inclui).
# Assim o SQL pode ser enviado via stdin para psql local ou dentro do container.
expand_sql() {
    local file=$1 dir line
    dir="$(cd "$(dirname "$file")" && pwd)"
    while IFS= read -r line || [[ -n "$line" ]]; do
        line=${line%$'\r'}
        if [[ "$line" =~ ^\\ir[[:space:]]+(.+)$ ]]; then
            expand_sql "$dir/${BASH_REMATCH[1]}"
        else
            printf '%s\n' "$line"
        fi
    done < "$file"
}
