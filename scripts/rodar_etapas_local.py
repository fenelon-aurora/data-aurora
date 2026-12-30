"""Roda fora do Airflow a esteira de geração de um ciclo (evidência → conhecimento da hard skill → etapas 1, gestor, 2
e 3 da nota → referência e faixa das hard skills → Análise da Aurora → Minha Evolução).

Um comando só: sem `--passos`, roda todos os passos de `data_aurora.esteira.PASSOS`, na ordem, para o ciclo dado (é o
que a DAG `people_generate_cycle_results` faz depois do encerramento da coleta). Para testar em dev, onde não há
Airflow, e para rodar à mão um ciclo já encerrado. Usa os mesmos casos de uso das DAGs e a mesma configuração por
variável de ambiente (README, seção Configuração). Por padrão só conta os pendentes (`dry_run`); para chamar o modelo é
preciso passar `--executar`. Não imprime texto de conversa: só ids, contagens, estados e custo estimado.

Exemplo (dev, só contar):
    DATA_ENVIRONMENT=dev PEOPLE_API_URL=... IA_API_URL=... AWS_PROFILE=... \
    IA_RUBRIC_SCORE_LAMBDA=service-lb-ia-pa2-worker-dev \
        python scripts/rodar_etapas_local.py --cycle-id <uuid>

O passo `analise` gera a Análise da Aurora por pessoa, parte da mesma geração em segundo plano da nota (feita quando
a coleta do ciclo fecha; não é sob demanda). Com `--executar`, primeiro pede ao People para enfileirar as
análises ausentes ou vencidas do ciclo e depois gera as da fila; sem `--executar` nada é enfileirado e a contagem é só
do que já está na fila (`enqueue_status: skipped_dry_run`). `--user-ids` restringe a execução a algumas pessoas e só
vale para os passos `analise` e `evolucao`: com ele, é preciso passar `--passos` só com eles.
`--refazer-falhas` (só com `--passos analise` e/ou `evolucao` e `--executar`) reenfileira também as análises que
falharam.
Desse passo saem só contagens e custo estimado (US$ 0,30 por pessoa, estimativa medida por consumo em dev).

O passo `evolucao` gera a leitura da Minha Evolução (CA-4 e GE-6), logo depois da análise por pessoa e na mesma
geração do encerramento da coleta (nunca na liberação). Mesmas regras do passo `analise`: com `--executar` enfileira a
visão `minha_evolucao` do ciclo e gera a fila; `--user-ids` e `--refazer-falhas` valem para `analise` e `evolucao`
(sozinhos ou juntos). Custo estimado: US$ 0,20 por pessoa, nunca medido.

Regras da execução (as da DAG, `data_aurora.esteira`): passo cuja dependência falhou é pulado e os outros seguem;
passo sem nada a fazer não impede os seguintes; o teto `--teto-custo-usd` é da execução inteira, repartido entre os
passos pelo peso de cada um (o que um passo não gasta passa para os seguintes). Saída: uma linha JSON por passo e, no
fim, uma linha com `resumo_da_execucao` (por passo: situação, pendentes, gerados, pulados, falhas, chamadas, custo
estimado e tokens informados pela IA; e o total). Código de saída 1 quando algum passo falhou.

Hard skill por faixa (pacote HARD, ia-aurora `docs/contracts/hard-skill-band-internal.md`): `referencia_hard` (tempo 1)
escreve uma referência por hard skill do perfil-alvo, com busca na internet quando o conhecimento é público (US$ 0,10
por hard skill, nunca medido); `faixa_hard` (tempo 2) classifica cada pessoa × hard skill que já tem linha da etapa 1 e
referência atual (US$ 0,02 por item, nunca medido). Sem `--executar`, os dois só contam os pendentes; no tempo 2 a
contagem mostra também quantos itens esperam a referência (`waiting_reference`). Os dois rodam depois da etapa 3 e
antes da análise; `faixa_hard` depende de `referencia_hard` (referência em falha pula a faixa; sem nada a fazer, não).
A análise e a Minha Evolução nunca esperam pelos passos de hard skill.

`conhecimento_hard` (sempre na lista, logo depois de `evidencia`): o conhecimento observado em cada hard skill, passo
próprio desde que saiu da etapa 1 (que agora só avalia facetas). Lotes de até 8 hard skills por conversa; conversa sem
hard skill no perfil não chama a IA. US$ 0,05 por chamada, estimativa. `faixa_hard` depende dele e de
`referencia_hard`. Só contar os pendentes dele: `--passos conhecimento_hard` (sem `--executar`).

`ESTEIRA_NOTA_INDICADORES=1` acrescenta a extração de indicadores (LLM; grava só os graus, nenhuma nota; rotas só em
dev): `indicadores_1`, logo depois de `etapa_1`; e, depois de `etapa_3`, `indicadores_2` (+ conversa do gestor; depende
de `indicadores_1` e `ler_gestor`) e `indicadores_3` (+ validação do gestor; depende de `indicadores_2`). US$ 0,01 por
faceta, nunca medido. Se uma faceta da conversa falhar, nada dela é gravado e ela volta como pendente. Depois das três
vem `calcular_notas`: as notas A, C, D, F e G saem dos graus gravados, sem LLM (custo zero), no ciclo inteiro, em
voltas de até 500 linhas (`--limite` não vale para ele). Só contar os pendentes dos quatro:
    ESTEIRA_NOTA_INDICADORES=1 ... python scripts/rodar_etapas_local.py --cycle-id <uuid> \
        --passos indicadores_1,indicadores_2,indicadores_3,calcular_notas
Recalcular as notas sem extrair nada (mudou calibração, constante ou parâmetro): `--passos calcular_notas --executar`.

`modelo_h` (logo depois de `calcular_notas`, de que depende): o Modelo H em sombra, pelo worker da IA, que escolhe
entre as notas F e G e só chama o modelo onde elas divergem (cerca de 13% das facetas; perto de US$ 0,05 cada). Roda
no ciclo inteiro, em voltas de 50 linhas, até não faltar nada ou acabar o teto (`--limite` não vale para ele). Também a
contagem vai pelo worker: sem `IA_RUBRIC_SCORE_LAMBDA`, ou sem a rota no People, é passo sem trabalho. A contagem mostra
`pending_total` e, entre as primeiras 500 linhas, quantas precisariam do modelo (`with_judge`):
    ESTEIRA_NOTA_INDICADORES=1 IA_RUBRIC_SCORE_LAMBDA=service-lb-ia-pa2-worker-dev ... \
        python scripts/rodar_etapas_local.py --cycle-id <uuid> --passos modelo_h
Para decidir e gravar: `--passos modelo_h --executar --teto-custo-usd 2`.

Com a mesma variável entra o Modelo E em sombra (`CONTRATO-MODELOS-EFG.md`): `etapa_1_e` (logo depois de
`indicadores_1`), `etapa_2_e` (depende de `ler_gestor` e `etapa_1_e`) e `etapa_3_e` (depende de `etapa_2_e`), o
avaliador de rubrica com `resultModel=e` (US$ 0,05 por chamada, como o B). Rota ainda não publicada na IA ou no People =
passo sem trabalho. Só contar os pendentes dele:
    ESTEIRA_NOTA_INDICADORES=1 ... python scripts/rodar_etapas_local.py --cycle-id <uuid> \
        --passos etapa_1_e,etapa_2_e,etapa_3_e
`ESTEIRA_ANALISE_MODELOS` (ex.: `a,c,d,e,f,g`) escolhe os modelos cujas análises o passo `analise` enfileira.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

# A ordem e a lista dos passos vêm de `data_aurora.esteira.PASSOS` (a mesma da DAG orquestradora).
from data_aurora.esteira import NOMES as PASSOS  # noqa: E402

# Passos que filtram por pessoa e reabrem falhas (análise da Aurora e Minha Evolução).
PASSOS_DE_ANALISE = frozenset({"analise", "evolucao"})


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--cycle-id", required=True, help="ciclo a processar (obrigatório: nunca roda em todos)")
    p.add_argument("--passos", default=",".join(PASSOS), help=f"lista separada por vírgula, entre {PASSOS}")
    p.add_argument("--limite", type=int, default=20, help="máximo de conversas por passo")
    p.add_argument("--teto-custo-usd", type=float, default=2.0, help="teto de custo da execução inteira")
    p.add_argument("--user-ids", default="",
                   help="ids de pessoas separados por vírgula; só para analise/evolucao (exige --passos entre eles)")
    p.add_argument("--refazer-falhas", action="store_true",
                   help="reenfileira também as análises que falharam; só com --passos analise/evolucao e --executar")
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
        print("Recusado: --user-ids só vale para os passos analise e evolucao. Use --passos analise,evolucao.")
        return 2

    if args.refazer_falhas and (not so_analise or not args.executar):
        # Refazer falhas é do enfileiramento da análise, que só acontece com --executar.
        print("Recusado: --refazer-falhas só vale com --passos analise e/ou evolucao e --executar.")
        return 2

    if args.executar and not os.environ.get("IA_RUBRIC_SCORE_LAMBDA", "").strip():
        # Pela rota HTTP a IA tem 24 s por conversa e as facetas que não cabem voltam em erro por prazo.
        print("Recusado: para executar, defina IA_RUBRIC_SCORE_LAMBDA (ex.: service-lb-ia-pa2-worker-dev).")
        return 2

    from data_aurora.container import build_container
    from data_aurora.esteira import ContextoPasso, rodar_esteira

    container = build_container()
    dry_run = not args.executar
    base = ContextoPasso(cycle_id=args.cycle_id, limit=args.limite, max_cost_usd=args.teto_custo_usd, dry_run=dry_run,
                         user_ids=tuple(user_ids), retry_failed=args.refazer_falhas)

    def imprimir(passo: str, resumo: dict | None, linha: dict) -> None:
        # Resumo do caso de uso quando o passo rodou; senão, a linha padrão (pulado, teto atingido, falha).
        print(json.dumps({"passo": passo, **(resumo or linha)}, ensure_ascii=False, default=str))

    execucao = rodar_esteira(container, base, pedidos, ao_terminar_passo=imprimir)
    custo = execucao["total"]["custo_estimado_usd"]
    # Resumo final único: por passo, pendentes, gerados, pulados, falhas e custo estimado; e o total.
    print(json.dumps({"ambiente": ambiente, "dry_run": dry_run, "custo_estimado_usd": round(custo, 4),
                      "resumo_da_execucao": execucao}, ensure_ascii=False, default=str))
    return 1 if execucao["total"]["passos_com_falha"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
