#!/bin/bash
# direct_psql <comando psql>: no Debian/Ubuntu, `psql` é o pg_wrapper do postgresql-common,
# um script Perl que escolhe a versão e só então executa o binário: ~25 ms a mais por
# chamada, e a suíte de testes faz ~1600 chamadas (cada asserção abre uma sessão). Se o
# comando começa com `psql` e esse psql é um script, troca pelo binário mais novo instalado
# (o cliente mais novo fala com servidores mais antigos). Qualquer outro comando (docker
# exec, caminho absoluto) passa intacto.
direct_psql() {
    local cmd=$1 wrapper bin
    if [[ "$cmd" == psql || "$cmd" == "psql "* ]] && wrapper=$(command -v psql 2>/dev/null) \
       && [[ "$(head -c 2 "$wrapper" 2>/dev/null)" == '#!' ]]; then
        bin=$(ls -d /usr/lib/postgresql/*/bin/psql 2>/dev/null | sort -V | tail -1)
        [[ -n "$bin" ]] && cmd="$bin${cmd#psql}"
    fi
    printf '%s\n' "$cmd"
}
