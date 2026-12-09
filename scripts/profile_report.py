#!/usr/bin/env python3
"""Relatório Markdown do profiling da suíte (#119): chamado por scripts/profile_suite.sh.

Junta os tempos por arquivo (JSON de tests/run.sh), as consultas de pg_stat_statements,
as rotinas de pg_stat_user_functions e os planos do auto_explain lidos do log do servidor
(formato stderr; auto_explain.log_format = json; cada plano traz o Query Identifier,
que casa com o queryid de pg_stat_statements, e a linha CONTEXT seguinte diz de que
rotina PL/pgSQL veio a consulta).
"""
import argparse
import datetime
import json
import re
import sys

HEADER = re.compile(r"(?:\[(\d+)\]\s*)?(?:\S+:\s+)?(?:LOG|INFO|NOTICE):\s+duration: ([\d.]+) ms\s+plan:(.*)$")
CONTEXT = re.compile(r"(?:\[(\d+)\]\s*)?CONTEXT:\s+(.*)$")
PID = re.compile(r"\[(\d+)\]")


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default


def records(lines):
    """Agrupa as linhas do log: uma linha sem tab no início abre um registro, as
    seguintes que começam com tab são a continuação dele."""
    rec = None
    for line in lines:
        line = line.rstrip("\n")
        if line.startswith("\t") and rec is not None:
            rec.append(line[1:])
        else:
            if rec is not None:
                yield rec
            rec = [line]
    if rec is not None:
        yield rec


def parse_plans(path):
    plans = []
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            lines = fh.readlines()
    except OSError:
        return plans
    for rec in records(lines):
        head = rec[0]
        m = HEADER.search(head)
        if m:
            text = "\n".join([m.group(3)] + rec[1:]).strip()
            try:
                doc, _ = json.JSONDecoder().raw_decode(text)
            except ValueError:
                continue
            pm = PID.search(head)
            plans.append({"pid": pm.group(1) if pm else None, "ms": float(m.group(2)),
                          "doc": doc, "context": None})
            continue
        c = CONTEXT.search(head)
        if c and plans and plans[-1]["context"] is None:
            pm = PID.search(head)
            if pm is None or plans[-1]["pid"] in (None, pm.group(1)):
                plans[-1]["context"] = " / ".join([c.group(2)] + rec[1:])
    return plans


def origin_from_context(ctx):
    if not ctx:
        return None
    names = re.findall(r"(?:PL/pgSQL|SQL) function ([\w.]+)\(", ctx)
    return names[0] if names else None


DETAILS = ("Index Cond", "Recheck Cond", "Hash Cond", "Merge Cond", "Join Filter", "Filter",
           "Rows Removed by Filter", "Rows Removed by Join Filter", "Sort Key", "Group Key",
           "Sort Method", "Function Call", "Workers Launched")


def render_node(node, depth, out):
    pad = "  " * depth
    label = node.get("Node Type", "?")
    if node.get("Parent Relationship") == "SubPlan" and node.get("Subplan Name"):
        out.append(f"{pad}{node['Subplan Name']}")
    if "Relation Name" in node:
        rel = node["Relation Name"]
        if node.get("Schema"):
            rel = f"{node['Schema']}.{rel}"
        label += f" on {rel}"
        if node.get("Alias") and node["Alias"] != node["Relation Name"]:
            label += f" {node['Alias']}"
    if "Index Name" in node:
        label += f" using {node['Index Name']}"
    if "CTE Name" in node:
        label += f" ({node['CTE Name']})"
    cost = f"custo={node.get('Startup Cost', 0)}..{node.get('Total Cost', 0)} linhas={node.get('Plan Rows', '?')}"
    actual = ""
    if "Actual Total Time" in node:
        actual = (f" | real {node.get('Actual Startup Time')}..{node['Actual Total Time']} ms"
                  f" linhas={node.get('Actual Rows')} loops={node.get('Actual Loops')}")
    out.append(f"{pad}{'-> ' if depth else ''}{label}  ({cost}{actual})")
    for key in DETAILS:
        if key in node:
            val = node[key]
            if isinstance(val, list):
                val = ", ".join(map(str, val))
            out.append(f"{pad}{'   ' if depth else ''}  {key}: {val}")
    for child in node.get("Plans", []):
        render_node(child, depth + 1, out)


def render_plan(plan):
    doc = plan["doc"]
    out = []
    if "Plan" in doc:
        render_node(doc["Plan"], 0, out)
    jit = doc.get("JIT")
    if jit:
        timing = jit.get("Timing", {})
        total = timing.get("Total") if isinstance(timing, dict) else None
        out.append(f"JIT: {jit.get('Functions', '?')} funções, total {total} ms")
    return "\n".join(out)


def cell(text, limit=160):
    text = re.sub(r"\s+", " ", str(text or "")).strip()
    if len(text) > limit:
        text = text[: limit - 1] + "…"
    return text.replace("|", "\\|").replace("`", "'")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--timings")
    ap.add_argument("--routines")
    ap.add_argument("--statements")
    ap.add_argument("--log")
    ap.add_argument("--notes")
    ap.add_argument("--top", type=int, default=20)
    ap.add_argument("--pgss", default="0")
    ap.add_argument("--auto-explain", default="0")
    ap.add_argument("--log-source", default="")
    ap.add_argument("--min-ms", default="50")
    ap.add_argument("--db", default="")
    a = ap.parse_args()
    pgss, ae = a.pgss == "1", a.auto_explain == "1"

    timings = load_json(a.timings, {})
    routines = load_json(a.routines, [])
    statements = load_json(a.statements, [])
    plans = parse_plans(a.log) if ae and a.log_source else []
    try:
        with open(a.notes, encoding="utf-8") as fh:
            notes = [n.strip() for n in fh if n.strip()]
    except (OSError, TypeError):
        notes = []

    # Plano mais lento de cada Query Identifier
    by_qid = {}
    for p in plans:
        qid = str(p["doc"].get("Query Identifier", ""))
        if qid and (qid not in by_qid or p["ms"] > by_qid[qid]["ms"]):
            by_qid[qid] = p

    md = [f"# Profiling da suíte de testes", "",
          f"- gerado em {datetime.datetime.now().isoformat(timespec='seconds')}, banco `{a.db}`",
          f"- servidor: PostgreSQL {timings.get('server_version', '?')}; instalação: {timings.get('install', '?')}",
          f"- pg_stat_statements: {'sim (track = all; zerado depois da carga do motor)' if pgss else 'não'}; "
          f"auto_explain: {'sim (>= ' + a.min_ms + ' ms, log_analyze)' if ae else 'não'}"
          + (f"; log lido de: {a.log_source}" if a.log_source else ""),
          "- com log_analyze ligado os tempos ficam inflados: compare-os entre si, não com o CI", ""]
    for n in notes:
        md.append(f"> ⚠️ {n}")
    if notes:
        md.append("")

    files = sorted(timings.get("files", {}).items(), key=lambda kv: -kv[1]["seconds"])
    md += ["## Arquivos de teste mais lentos", "",
           f"Suíte: {timings.get('total_seconds', '?')} s ({len(files)} arquivo(s)).", "",
           "| arquivo | segundos | passou |", "|---|---:|---|"]
    for name, f in files[: a.top]:
        md.append(f"| `{name}` | {f['seconds']:.1f} | {'sim' if f.get('ok') else 'não'} |")
    md.append("")

    plan_sections = []
    if pgss:
        md += ["## Consultas por tempo total", "",
               "Origem: rotina do motor cujo corpo contém o trecho mais longo do texto da "
               "consulta (heurística; *nível superior* = enviada pelo teste; vazio = SQL "
               "dinâmico ou de fora do motor). Com plano capturado, a origem vem da linha "
               "CONTEXT do log.", "",
               "| # | consulta | origem | chamadas | total (ms) | média (ms) | máx (ms) | plano |",
               "|---:|---|---|---:|---:|---:|---:|---|"]
        for i, s in enumerate(statements, 1):
            p = by_qid.get(str(s.get("queryid")))
            if s.get("toplevel"):
                origin = "*nível superior*"
            else:
                origin = s.get("origin") or ""
                ctx = origin_from_context(p["context"]) if p else None
                if ctx:   # CONTEXT traz o nome sem schema: fica com o candidato que casa
                    match = [o for o in origin.split(", ") if o.split(".")[-1] == ctx]
                    origin = match[0] if match else ctx
                if s.get("some_toplevel"):
                    origin = (origin + "; " if origin else "") + "*nível superior*"
            link = ""
            if p:
                link = f"[plano](#plano-{i})"
                plan_sections.append((i, s.get("query"), p))
            md.append(f"| {i} | `{cell(s.get('query'))}` | {cell(origin, 80)} | {s.get('calls')} | "
                      f"{s.get('total_ms')} | {s.get('mean_ms')} | {s.get('max_ms')} | {link} |")
        if not statements:
            md.append("| | nenhuma consulta registrada | | | | | | |")
        md.append("")
    else:
        # Sem pg_stat_statements não há queryid para casar: os planos mais lentos
        slowest = sorted(plans, key=lambda p: -p["ms"])[: a.top]
        plan_sections = [(i, p["doc"].get("Query Text"), p) for i, p in enumerate(slowest, 1)]

    md += ["## Rotinas por tempo próprio", "",
           "`pg_stat_user_functions` (track_functions = all): tempo próprio exclui as rotinas "
           "chamadas; funções SQL incorporadas (inlined) pelo planner não aparecem.", "",
           "| rotina | chamadas | próprio (ms) | total (ms) | próprio/chamada (ms) |",
           "|---|---:|---:|---:|---:|"]
    for r in routines:
        md.append(f"| `{r['routine']}` | {r['calls']} | {r['self_ms']} | {r['total_ms']} | {r['mean_self_ms']} |")
    if not routines:
        md.append("| nenhuma rotina registrada | | | | |")
    md.append("")

    if not ae:
        md += ["## Planos não capturados", "", "auto_explain indisponível ou desligado.", ""]
    elif not a.log_source:
        md += ["## Planos não capturados", "",
               "O log do servidor não estava acessível: defina `SERVER_LOG_CMD` (ex.: "
               "`docker logs --since 30m <container>`) ou ligue o logging_collector.", ""]
    else:
        md += ["## Planos capturados (auto_explain)", ""]
        if not plans:
            md += [f"Nenhuma consulta passou de {a.min_ms} ms (ou o log não está no formato "
                   "stderr esperado).", ""]
        elif not plan_sections:
            md += [f"{len(plans)} plano(s) no log, nenhum das consultas acima.", ""]
        for i, query, p in plan_sections:
            origin = origin_from_context(p["context"])
            md += [f"### Plano {i}", "",
                   f"{p['ms']:.1f} ms" + (f", de `{origin}`" if origin else "")
                   + f": `{cell(query, 200)}`", "", "```text", render_plan(p), "```", ""]
    sys.stdout.write("\n".join(md))
    return 0


if __name__ == "__main__":
    sys.exit(main())
