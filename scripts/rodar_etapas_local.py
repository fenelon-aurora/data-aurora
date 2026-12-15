"""Roda fora do Airflow: evidência → etapas 1, gestor, 2 e 3 da nota → Análise da Aurora → Minha Evolução.

Para testar em dev, onde não há Airflow. Usa os mesmos casos de uso das DAGs e a mesma configuração por variável
de ambiente (README, seção Configuração). Por padrão só conta os pendentes (`dry_run`); para chamar o modelo é
preciso passar `--executar`. Não imprime texto de conversa: só ids, contagens, estados e custo estimado.

Exemplo (dev, só contar):
    DATA_ENVIRONMENT=dev PEOPLE_API_URL=... IA_API_URL=... AWS_PROFILE=... \
    IA_RUBRIC_SCORE_LAMBDA=service-lb-ia-pa2-worker-dev \
        python scripts/rodar_etapas_local.py --cycle-id <uuid>

O passo `analise` gera a Análise da Aurora por pessoa, parte da mesma geração em segundo plano da nota (feita quando
a coleta do ciclo fecha; não é sob demanda). Com `--executar`, primeiro pede ao People para enfileirar as
análises ausentes ou vencidas do ciclo e depois gera as da fila; sem `--executar` nada é enfileirado e a contagem é só
do que já está na fila (`enqueue_status: skipped_dry_run`). `--user-ids` restringe a execução a algumas pessoas e só
vale para esse passo: com ele, é preciso passar `--passos analise`.
`--refazer-falhas` (só com `--passos analise` e `--executar`) reenfileira também as análises que falharam.
Desse passo saem só contagens e custo estimado (US$ 0,15 por pessoa, nunca medido).

O passo `evolucao` gera a leitura da Minha Evolução (CA-4 e GE-6), logo depois da análise por pessoa e na mesma
geração do encerramento da coleta (nunca na liberação). Mesmas regras do passo `analise`: com `--executar` enfileira a
visão `minha_evolucao` do ciclo e gera a fila; `--user-ids` e `--refazer-falhas` valem para `analise` e `evolucao`
(sozinhos ou juntos). Custo estimado: US$ 0,20 por pessoa, nunca medido.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

PASSOS = ("evidencia", "etapa_1", "ler_gestor", "etapa_2", "etapa_3", "analise", "evolucao")
# Passos que filtram por pessoa e reabrem falhas (análise da Aurora e Minha Evolução).
PASSOS_DE_ANALISE = frozenset({"analise", "evolucao"})


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--cycle-id", required=True, help="ciclo a processar (obrigatório: nunca roda em todos)")
    p.add_argument("--passos", default=",".join(PASSOS), help=f"lista separada por vírgula, entre {PASSOS}")
    p.add_argument("--limite", type=int, default=20, help="máximo de conversas por passo")
    p.add_argument("--teto-custo-usd", type=float, default=2.0, help="teto de custo da execução inteira")
    p.add_argument("--user-ids", default="",
                   help="ids de pessoas separados por vírgula; só para o passo analise (exige --passos analise)")
    p.add_argument("--refazer-falhas", action="store_true",
                   help="reenfileira também as análises que falharam; só com --passos analise e --executar")
    p.add_argument("--executar", action="store_true", help="chama o modelo e grava; sem isto, só conta")
    args = p.parse_args()

    ambiente = os.environ.get("DATA_ENVIRONMENT", "")
    if ambiente not in ("dev", "demo"):
        print("Recusado: este script só roda com DATA_ENVIRONMENT=dev ou demo (produção roda pelo Airflow).")
        return 2
    pedidos = [x.strip() for x in args.passos.split(",") if x.strip()]
    if any(x not in PASSOS for x in pedidos):
        print(f"Passo desconhecido. Use: {PASSOS}")
        return 2

    user_ids = [x.strip() for x in args.user_ids.split(",") if x.strip()]
    so_analise = bool(pedidos) and set(pedidos) <= PASSOS_DE_ANALISE
    if user_ids and not so_analise:
        # Os outros passos não filtram por pessoa: rodariam no ciclo inteiro.
        print("Recusado: --user-ids só vale para o passo analise. Use --passos analise.")
        return 2

    if args.refazer_falhas and (not so_analise or not args.executar):
        # Refazer falhas é do enfileiramento da análise, que só acontece com --executar.
        print("Recusado: --refazer-falhas só vale com --passos analise e --executar.")
        return 2

    if args.executar and not os.environ.get("IA_RUBRIC_SCORE_LAMBDA", "").strip():
        # Pela rota HTTP a IA tem 24 s por conversa e as facetas que não cabem voltam em erro por prazo.
        print("Recusado: para executar, defina IA_RUBRIC_SCORE_LAMBDA (ex.: service-lb-ia-pa2-worker-dev).")
        return 2

    from data_aurora.container import build_container
    from data_aurora.people.services.facet_rubric_stages import manager_reading_summary, stage_summary
    from data_aurora.people.services.generate_result_analysis import result_analysis_summary

    container = build_container()
    dry_run = not args.executar
    gasto = 0.0
    for passo in [x for x in PASSOS if x in pedidos]:
        teto = max(args.teto_custo_usd - gasto, 0.0)
        if teto <= 0 and not dry_run:
            print(json.dumps({"passo": passo, "situacao": "teto_de_custo_atingido"}, ensure_ascii=False))
            continue
        comum = dict(cycle_id=args.cycle_id, limit=args.limite, max_cost_usd=max(teto, 0.01), dry_run=dry_run)
        if passo == "evidencia":
            # A extração não tem teto de custo próprio; o limite de conversas é o que segura o gasto.
            r = container.generate_facet_evidence.execute(cycle_id=args.cycle_id, limit=args.limite, dry_run=dry_run)
            resumo = {"extraction_version": r.extraction_version, "pending_total": r.pending_total,
                      "listed": list(r.listed), "created": list(r.created), "replaced": list(r.replaced),
                      "unchanged": list(r.unchanged), "conflicts": list(r.conflicts), "skipped": list(r.skipped),
                      "errors": list(r.errors), "dry_run": r.dry_run}
        elif passo in PASSOS_DE_ANALISE:
            # Só contagens: nada de texto de análise, de entrada, nome ou e-mail.
            caso = container.generate_result_analysis if passo == "analise" else container.generate_minha_evolucao
            resumo = result_analysis_summary(
                caso.execute(**comum, user_ids=user_ids, retry_failed=args.refazer_falhas),
                args.cycle_id, teto)
        elif passo == "ler_gestor":
            resumo = manager_reading_summary(container.generate_manager_reading.execute(**comum), args.cycle_id, teto)
        else:
            etapa = int(passo[-1])
            resumo = stage_summary(container.generate_facet_rubric_score.execute(**comum, stage=etapa),
                                   args.cycle_id, teto)
        gasto += float(resumo.get("estimated_cost_usd") or 0.0)
        print(json.dumps({"passo": passo, **resumo}, ensure_ascii=False, default=str))
    print(json.dumps({"ambiente": ambiente, "dry_run": dry_run, "custo_estimado_usd": round(gasto, 4)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
