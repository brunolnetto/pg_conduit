#!/usr/bin/env python3
"""Orçamento de tempo dos testes (#119): compara o JSON de tempos de tests/run.sh
(TIMINGS_JSON) com o de uma base (o último artefato do main, no CI).

    scripts/compare_timings.py <base.json> <head.json> [limites]

Um arquivo de teste regrediu quando ficou mais lento que a base em mais de X% E em
mais de Y segundos (as duas condições: tira o ruído dos testes curtos e dos longos):

    --warn-pct / --warn-seconds   aviso (anotação ::warning; não falha)   padrão 50% e 5 s
    --fail-pct / --fail-seconds   falha (::error, sai 1)                  padrão 200% e 30 s
    --total-budget                a suíte inteira (total_seconds) acima disto falha
                                                                          padrão 360 s

Cada limite também vem de variável de ambiente (TIMING_WARN_PCT, TIMING_WARN_SECONDS,
TIMING_FAIL_PCT, TIMING_FAIL_SECONDS, TIMING_TOTAL_BUDGET); o argumento vence.
Sem base (arquivo ausente, vazio ou inválido: o main ainda não publicou o artefato,
ou ele expirou) só o orçamento da suíte é verificado. Com GITHUB_ACTIONS=true as
mensagens saem como anotações do GitHub e a tabela vai para GITHUB_STEP_SUMMARY.
"""
import argparse
import json
import os
import sys

GH = os.environ.get("GITHUB_ACTIONS") == "true"


def env_float(name, default):
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return float(default)


def load(path):
    if not path or not os.path.isfile(path) or os.path.getsize(path) == 0:
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data.get("files"), dict) else None
    except (OSError, ValueError, AttributeError):
        return None


def annotate(level, message, file=None, title="Orçamento de tempo dos testes"):
    """level: notice | warning | error"""
    if GH:
        loc = f"file=tests/{file}," if file else ""
        print(f"::{level} {loc}title={title}::{message}")
    else:
        label = {"notice": "NOTA", "warning": "AVISO", "error": "FALHA"}[level]
        print(f"{label}: {message}")


def regressed(base, head, pct, seconds):
    return head - base > seconds and (base <= 0 or (head / base - 1) * 100 > pct)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("base")
    ap.add_argument("head")
    ap.add_argument("--warn-pct", type=float, default=env_float("TIMING_WARN_PCT", 50))
    ap.add_argument("--warn-seconds", type=float, default=env_float("TIMING_WARN_SECONDS", 5))
    ap.add_argument("--fail-pct", type=float, default=env_float("TIMING_FAIL_PCT", 200))
    ap.add_argument("--fail-seconds", type=float, default=env_float("TIMING_FAIL_SECONDS", 30))
    ap.add_argument("--total-budget", type=float, default=env_float("TIMING_TOTAL_BUDGET", 360))
    a = ap.parse_args()

    head = load(a.head)
    if head is None:
        annotate("error", f"tempos da execução atual ausentes ou inválidos: {a.head}")
        return 1
    base = load(a.base)
    failed = False

    if base is None:
        annotate("notice", "sem base do main para comparar (artefato ausente ou expirado): "
                           "só o orçamento da suíte é verificado")

    rows = []
    bfiles = (base or {}).get("files", {})
    for name, h in sorted(head["files"].items(), key=lambda kv: -kv[1]["seconds"]):
        hs = float(h["seconds"])
        b = bfiles.get(name)
        if b is None or not b.get("ok", True):
            rows.append((name, None, hs, "sem base" if base else ""))
            continue
        bs = float(b["seconds"])
        delta = hs - bs
        pct = f"{(hs / bs - 1) * 100:+.0f}%" if bs > 0 else "n/a"
        msg = f"{name}: {bs:.1f}s → {hs:.1f}s ({delta:+.1f}s, {pct}) em relação ao main"
        if regressed(bs, hs, a.fail_pct, a.fail_seconds):
            failed = True
            annotate("error", f"{msg}; limite de falha: +{a.fail_pct:g}% e +{a.fail_seconds:g}s", name)
            status = "❌ regressão"
        elif regressed(bs, hs, a.warn_pct, a.warn_seconds):
            annotate("warning", f"{msg}; limite de aviso: +{a.warn_pct:g}% e +{a.warn_seconds:g}s", name)
            status = "⚠️ mais lento"
        else:
            status = "ok"
        rows.append((name, bs, hs, status))

    total = float(head.get("total_seconds", 0))
    total_line = f"suíte: {total:.1f}s (orçamento {a.total_budget:g}s)"
    if base is not None and base.get("full_run") and head.get("full_run"):
        bt = float(base.get("total_seconds", 0))
        total_line += f"; main: {bt:.1f}s"
        if regressed(bt, total, a.warn_pct, a.warn_seconds):
            annotate("warning", f"a suíte ficou mais lenta: {bt:.1f}s → {total:.1f}s")
    if total > a.total_budget:
        failed = True
        annotate("error", f"a suíte passou do orçamento: {total:.1f}s > {a.total_budget:g}s "
                          "(TIMING_TOTAL_BUDGET); rode scripts/profile_suite.sh para achar o gargalo")

    md = ["### Tempo dos testes", "", total_line, "",
          "| arquivo | main (s) | este PR (s) | situação |", "|---|---:|---:|---|"]
    for name, bs, hs, status in rows:
        md.append(f"| `{name}` | {'' if bs is None else f'{bs:.1f}'} | {hs:.1f} | {status} |")
    text = "\n".join(md) + "\n"
    print(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write(text)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
