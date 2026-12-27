"""Esteira de geração de um ciclo: a lista única de passos, rodada depois do encerramento da coleta.

O encerramento da coleta do ciclo é o momento único de geração (`docs/plan-resultados-v4.md` §9, Q1/Q2/Q10). Esta
lista é a única fonte da ordem: o script local (`scripts/rodar_etapas_local.py`) e a DAG orquestradora
(`dags/people_generate_cycle_results.py`) rodam os passos de `PASSOS`, nesta ordem, para **um** ciclo.

**Acrescentar um passo = uma linha em `PASSOS`** (`Passo(nome, executar, depende_de, peso)`); o script e a DAG o
pegam sem outra mudança. `executar(container, ctx)` chama o caso de uso e devolve o resumo do passo (dicionário com
`pending_total`, listas ou contagens de `created`/`generated`/`skipped`/`errors`..., `llm_calls`,
`estimated_cost_usd`; só ids, contagens, códigos e custo). Escreva a função no módulo da sua frente e importe-a aqui.

Regras da execução (iguais no script e na DAG):

- **Ordem e dependência.** Os passos rodam na ordem da lista. Um passo cuja dependência falhou ou foi pulada é pulado
  (`dependencia_falhou`); os outros rodam. Passo sem nada a fazer (`sem_trabalho`) nunca impede os seguintes.
- **Teto de custo da execução inteira**, repartido por `peso`: cada passo recebe a sua parte do que sobrou, entre ele e
  os passos que ainda vão rodar (o que um passo não gasta passa para os seguintes). Peso 0 = passo sem teto próprio
  (a extração de evidência é limitada só pelo número de conversas).
- **Idempotente.** Cada passo pergunta ao People os próprios pendentes (o que mudou desde a última geração); rodar duas
  vezes para o mesmo ciclo não refaz nem paga de novo o que está atual.
- **Modo contagem** (`dry_run`): todos os passos só listam e contam, sem chamar o modelo nem escrever.
- **Consumo** (D-07): quando o adaptador da IA vem envolvido pelo medidor (`container.consumo_ia`), o resumo de cada
  passo traz os tokens que a IA informou nas respostas (`consumo_ia`).

Nada aqui importa Airflow.
"""
from __future__ import annotations

import logging
import os
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

from data_aurora.people.services.facet_rubric_stages import (
    budget_exhausted_summary,
    count_of,
    manager_reading_summary,
    stage_summary,
)
from data_aurora.people.services.generate_facet_indicator_score import facet_indicator_score_summary
from data_aurora.people.services.generate_facet_indicator_stage_score import facet_indicator_stage_score_summary
from data_aurora.people.services.generate_hard_skill_band import hard_skill_band_summary
from data_aurora.people.services.generate_hard_skill_knowledge import hard_skill_knowledge_summary
from data_aurora.people.services.generate_hard_skill_reference import hard_skill_reference_summary
from data_aurora.people.services.generate_result_analysis import result_analysis_summary
from data_aurora.people.services.recalculate_facet_score_fg import recalc_fg_summary
from data_aurora.shared.logging import get_logger, log_event

logger = get_logger(__name__)

# Situação de cada passo no resumo final.
OK = "ok"
SEM_TRABALHO = "sem_trabalho"
TETO = "teto_de_custo"
FALHOU = "falhou"
PULADO = "pulado"
# Situações que pulam os passos que dependem deste.
BLOQUEIAM = (FALHOU, PULADO)


@dataclass(frozen=True)
class ContextoPasso:
    """Parâmetros de um passo. `user_ids` e `retry_failed` só valem para `analise` e `evolucao` (script local)."""

    cycle_id: str
    limit: int
    max_cost_usd: float
    dry_run: bool
    user_ids: tuple[str, ...] = ()
    retry_failed: bool = False


@dataclass(frozen=True)
class Passo:
    nome: str
    executar: Callable[[Any, ContextoPasso], dict]
    depende_de: tuple[str, ...] = ()
    peso: float = 1.0


# --- passos ------------------------------------------------------------------------------------------------------


def _evidencia(container: Any, ctx: ContextoPasso) -> dict:
    # A extração não tem teto de custo próprio; o limite de conversas é o que segura o gasto.
    r = container.generate_facet_evidence.execute(cycle_id=ctx.cycle_id, limit=ctx.limit, dry_run=ctx.dry_run)
    return {"step": "facet_evidence", "cycle_id": ctx.cycle_id, "extraction_version": r.extraction_version,
            "pending_total": r.pending_total, "listed": list(r.listed), "created": list(r.created),
            "replaced": list(r.replaced), "unchanged": list(r.unchanged), "conflicts": list(r.conflicts),
            "skipped": list(r.skipped), "errors": list(r.errors), "dry_run": r.dry_run, "changed": r.changed}


def _etapa(stage: int) -> Callable[[Any, ContextoPasso], dict]:
    def executar(container: Any, ctx: ContextoPasso) -> dict:
        r = container.generate_facet_rubric_score.execute(cycle_id=ctx.cycle_id, limit=ctx.limit,
                                                           max_cost_usd=ctx.max_cost_usd, dry_run=ctx.dry_run,
                                                           stage=stage)
        return stage_summary(r, ctx.cycle_id, ctx.max_cost_usd)

    return executar


def _nota_indicadores(container: Any, ctx: ContextoPasso) -> dict:
    # Modelo A com indicadores (nota em sombra na `facet_score`): só com `ESTEIRA_NOTA_INDICADORES=1`.
    r = container.generate_facet_indicator_score.execute(cycle_id=ctx.cycle_id, limit=ctx.limit,
                                                         max_cost_usd=ctx.max_cost_usd, dry_run=ctx.dry_run)
    return facet_indicator_score_summary(r, ctx.cycle_id, ctx.max_cost_usd)


def _nota_indicadores_etapa(stage: int) -> Callable[[Any, ContextoPasso], dict]:
    # Etapas 2 e 3 da nota com indicadores (`CONTRATO-ETAPAS-INDICADORES.md`): só com `ESTEIRA_NOTA_INDICADORES=1`.
    def executar(container: Any, ctx: ContextoPasso) -> dict:
        r = container.generate_facet_indicator_stage_score.execute(stage=stage, cycle_id=ctx.cycle_id,
                                                                   limit=ctx.limit, max_cost_usd=ctx.max_cost_usd,
                                                                   dry_run=ctx.dry_run)
        return facet_indicator_stage_score_summary(r, ctx.cycle_id, ctx.max_cost_usd)

    return executar


def _etapa_e(stage: int) -> Callable[[Any, ContextoPasso], dict]:
    # Modelo E em sombra (`CONTRATO-MODELOS-EFG.md` §1.5): o caso de uso do B com `result_model="e"`; só com
    # `ESTEIRA_NOTA_INDICADORES=1`.
    def executar(container: Any, ctx: ContextoPasso) -> dict:
        r = container.generate_facet_rubric_score_e.execute(cycle_id=ctx.cycle_id, limit=ctx.limit,
                                                             max_cost_usd=ctx.max_cost_usd, dry_run=ctx.dry_run,
                                                             stage=stage)
        return stage_summary(r, ctx.cycle_id, ctx.max_cost_usd)

    return executar


def _recalcular_fg(container: Any, ctx: ContextoPasso) -> dict:
    # Modelos F e G (§2.6): recálculo sem LLM das linhas da nota com indicadores; só com `ESTEIRA_NOTA_INDICADORES=1`.
    r = container.recalculate_facet_score_fg.execute(cycle_id=ctx.cycle_id, dry_run=ctx.dry_run)
    return recalc_fg_summary(r, ctx.cycle_id, ctx.max_cost_usd)


def _conhecimento_hard(container: Any, ctx: ContextoPasso) -> dict:
    # Conhecimento observado em cada hard skill (fora da nota de rubrica): é a linha que a faixa da hard skill usa.
    r = container.generate_hard_skill_knowledge.execute(cycle_id=ctx.cycle_id, limit=ctx.limit,
                                                        max_cost_usd=ctx.max_cost_usd, dry_run=ctx.dry_run)
    return hard_skill_knowledge_summary(r, ctx.cycle_id, ctx.max_cost_usd)


def _ler_gestor(container: Any, ctx: ContextoPasso) -> dict:
    r = container.generate_manager_reading.execute(cycle_id=ctx.cycle_id, limit=ctx.limit,
                                                   max_cost_usd=ctx.max_cost_usd, dry_run=ctx.dry_run)
    return manager_reading_summary(r, ctx.cycle_id, ctx.max_cost_usd)


def _referencia_hard(container: Any, ctx: ContextoPasso) -> dict:
    # Tempo 1 da hard skill por faixa (HARD): uma referência por hard skill do perfil-alvo.
    r = container.generate_hard_skill_reference.execute(cycle_id=ctx.cycle_id, limit=ctx.limit,
                                                        max_cost_usd=ctx.max_cost_usd, dry_run=ctx.dry_run)
    return hard_skill_reference_summary(r, ctx.cycle_id, ctx.max_cost_usd)


def _faixa_hard(container: Any, ctx: ContextoPasso) -> dict:
    # Tempo 2 (HARD): faixa de cada pessoa × hard skill com linha da etapa 1 e referência atual (`waiting_reference`
    # conta as que esperam a referência).
    r = container.generate_hard_skill_band.execute(cycle_id=ctx.cycle_id, limit=ctx.limit,
                                                   max_cost_usd=ctx.max_cost_usd, dry_run=ctx.dry_run)
    return hard_skill_band_summary(r, ctx.cycle_id, ctx.max_cost_usd)


def _analise(container: Any, ctx: ContextoPasso) -> dict:
    r = container.generate_result_analysis.execute(cycle_id=ctx.cycle_id, limit=ctx.limit,
                                                   max_cost_usd=ctx.max_cost_usd, dry_run=ctx.dry_run,
                                                   user_ids=list(ctx.user_ids), retry_failed=ctx.retry_failed)
    return result_analysis_summary(r, ctx.cycle_id, ctx.max_cost_usd)


def _evolucao(container: Any, ctx: ContextoPasso) -> dict:
    # Minha Evolução (contrato EVOL): mesmo caso de uso da análise, instância com a visão `minha_evolucao`.
    r = container.generate_minha_evolucao.execute(cycle_id=ctx.cycle_id, limit=ctx.limit,
                                                  max_cost_usd=ctx.max_cost_usd, dry_run=ctx.dry_run,
                                                  user_ids=list(ctx.user_ids), retry_failed=ctx.retry_failed)
    return result_analysis_summary(r, ctx.cycle_id, ctx.max_cost_usd)


# Ordem (README, "Esteira de geração"): evidencia → conhecimento_hard → etapa_1 → ler_gestor → etapa_2 → etapa_3 →
# (com `ESTEIRA_NOTA_INDICADORES=1`: nota_indicadores e etapa_1_e logo depois de etapa_1; nota_indicadores_etapa2,
# _etapa3, recalcular_fg, etapa_2_e e etapa_3_e depois de etapa_3) →
# referencia_hard → faixa_hard → analise (por_pessoa e visões do ciclo) → evolucao (Minha Evolução). Passo novo = uma
# linha aqui.
# Pesos: o conhecimento da hard skill saiu da etapa 1 (antes ia junto das facetas, como `hard_conhecimento:*`). Com
# cerca de 3 hard skills para 15 a 20 facetas por perfil, são ~15% das chamadas da etapa 1: etapa_1 passa de 1,0 a
# 0,85 e conhecimento_hard fica com 0,15 (a soma da execução não muda).
PESO_CONHECIMENTO_HARD = 0.15
# Modelo A com indicadores: a rota da IA só existe em dev por enquanto, então o passo só entra na lista com
# `ESTEIRA_NOTA_INDICADORES=1` (lido do ambiente ao importar; desligado, a lista é a de sempre). Peso 0,2: cerca de um
# quinto do custo por faceta da etapa 1.
VARIAVEL_NOTA_INDICADORES = "ESTEIRA_NOTA_INDICADORES"
PASSO_NOTA_INDICADORES = Passo("nota_indicadores", _nota_indicadores, depende_de=("evidencia",), peso=0.2)
# Etapas 2 e 3 com indicadores, depois de `nota_indicadores` e da leitura do gestor (insumo comum, não do avaliador de
# rubrica). Peso 0,2 cada, a mesma razão da etapa 1 (US$ 0,01 por faceta contra US$ 0,05 do avaliador, cujas etapas 2
# e 3 têm peso 1): uma chamada por faceta com material novo, poucas facetas por conversa.
PESO_NOTA_INDICADORES_ETAPA = 0.2
PASSOS_NOTA_INDICADORES_ETAPAS = (
    Passo("nota_indicadores_etapa2", _nota_indicadores_etapa(2), depende_de=("nota_indicadores", "ler_gestor"),
          peso=PESO_NOTA_INDICADORES_ETAPA),
    Passo("nota_indicadores_etapa3", _nota_indicadores_etapa(3), depende_de=("nota_indicadores_etapa2",),
          peso=PESO_NOTA_INDICADORES_ETAPA),
)


# Modelo E (§1.5): o avaliador de rubrica com outro prompt, mesmo custo por chamada do B, então os mesmos pesos das
# etapas do B (a etapa 1 do E também não avalia hard skill). Etapa 1 logo depois de `nota_indicadores`; 2 e 3 depois
# de `nota_indicadores_etapa3`.
PASSO_ETAPA_1_E = Passo("etapa_1_e", _etapa_e(1), depende_de=("evidencia",), peso=1.0 - PESO_CONHECIMENTO_HARD)
PASSOS_ETAPAS_E = (
    Passo("etapa_2_e", _etapa_e(2), depende_de=("ler_gestor", "etapa_1_e")),
    Passo("etapa_3_e", _etapa_e(3), depende_de=("etapa_2_e",)),
)
# Modelos F e G (§2.6): depois de `nota_indicadores_etapa3`, sem depender dela (recalcula o que já está gravado; o que
# a etapa gravar depois volta como pendente). Peso 0: custo de LLM zero, sem teto próprio.
PASSO_RECALCULAR_FG = Passo("recalcular_fg", _recalcular_fg, peso=0)


def nota_indicadores_ligada(ambiente: Mapping[str, str] | None = None) -> bool:
    valor = (os.environ if ambiente is None else ambiente).get(VARIAVEL_NOTA_INDICADORES, "")
    return valor.strip().lower() in ("1", "true", "sim")


def passos_da_esteira(com_nota_indicadores: bool) -> tuple[Passo, ...]:
    extra = (PASSO_NOTA_INDICADORES, PASSO_ETAPA_1_E) if com_nota_indicadores else ()
    extra_etapas = (
        (*PASSOS_NOTA_INDICADORES_ETAPAS, PASSO_RECALCULAR_FG, *PASSOS_ETAPAS_E) if com_nota_indicadores else ()
    )
    return (
        Passo("evidencia", _evidencia, peso=0),
        Passo("conhecimento_hard", _conhecimento_hard, depende_de=("evidencia",), peso=PESO_CONHECIMENTO_HARD),
        Passo("etapa_1", _etapa(1), depende_de=("evidencia",), peso=1.0 - PESO_CONHECIMENTO_HARD),
        *extra,
        Passo("ler_gestor", _ler_gestor),
        Passo("etapa_2", _etapa(2), depende_de=("etapa_1", "ler_gestor")),
        Passo("etapa_3", _etapa(3), depende_de=("etapa_2",)),
        *extra_etapas,
        # Hard skill por faixa (frente HARD). A faixa precisa da referência atual e do conhecimento observado
        # (`conhecimento_hard`, não mais a etapa 1): um dos dois em falha pula a faixa; sem nada a fazer, não. A
        # análise e a Minha Evolução nunca esperam por elas.
        Passo("referencia_hard", _referencia_hard),
        Passo("faixa_hard", _faixa_hard, depende_de=("referencia_hard", "conhecimento_hard")),
        # A nota já gravada (a da etapa 1 basta) é entrada válida: a análise roda mesmo com etapa anterior em falha.
        Passo("analise", _analise),
        # Minha Evolução (frente EVOL): depois da análise por pessoa, na mesma geração; pulada se a análise falhar.
        Passo("evolucao", _evolucao, depende_de=("analise",)),
    )


# Modelos cujas análises da Aurora entram na fila junto com as do oficial (§3). `ESTEIRA_ANALISE_MODELOS`: lista
# separada por vírgula entre `MODELOS_ANALISE_SOMBRA`; valor inválido é ignorado com aviso. Sem a variável (ou vazia):
# `a,c,d` com a nota com indicadores ligada, nenhum com ela desligada.
VARIAVEL_ANALISE_MODELOS = "ESTEIRA_ANALISE_MODELOS"
MODELOS_ANALISE_SOMBRA = ("a", "c", "d", "e", "f", "g")
MODELOS_ANALISE_PADRAO = ("a", "c", "d")


def modelos_da_analise(ambiente: Mapping[str, str] | None = None) -> tuple[str, ...]:
    ambiente = os.environ if ambiente is None else ambiente
    bruto = (ambiente.get(VARIAVEL_ANALISE_MODELOS) or "").strip()
    if not bruto:
        return MODELOS_ANALISE_PADRAO if nota_indicadores_ligada(ambiente) else ()
    modelos: list[str] = []
    invalidos = 0
    for item in bruto.split(","):
        modelo = item.strip().lower()
        if not modelo:
            continue
        if modelo not in MODELOS_ANALISE_SOMBRA:
            invalidos += 1
        elif modelo not in modelos:
            modelos.append(modelo)
    if invalidos:
        log_event(logger, "esteira.modelos_da_analise", logging.WARNING, variavel=VARIAVEL_ANALISE_MODELOS,
                  invalidos=invalidos, validos=modelos)
    return tuple(modelos)


PASSOS: tuple[Passo, ...] = passos_da_esteira(nota_indicadores_ligada())
NOMES: tuple[str, ...] = tuple(p.nome for p in PASSOS)


def passo(nome: str) -> Passo:
    for p in PASSOS:
        if p.nome == nome:
            return p
    raise KeyError(nome)


# --- regras da execução (puras) ----------------------------------------------------------------------------------


def teto_do_passo(teto_execucao: float, gasto: float, atual: Passo, seguintes: Iterable[Passo]) -> float:
    """Parte do teto que cabe a `atual`: o que sobrou, repartido por peso entre ele e os passos que ainda vão rodar."""
    restante = max(0.0, float(teto_execucao) - float(gasto))
    if atual.peso <= 0:
        return round(restante, 2)
    pesos = atual.peso + sum(p.peso for p in seguintes if p.peso > 0)
    return round(restante * atual.peso / pesos, 2)


def motivo_para_pular(atual: Passo, situacoes: Mapping[str, str]) -> str | None:
    """Dependência que falhou ou foi pulada nesta execução. Dependência fora da execução não conta."""
    for dep in atual.depende_de:
        if situacoes.get(dep) in BLOQUEIAM:
            return f"dependencia_{situacoes[dep]}:{dep}"
    return None


def situacao_do_resumo(resumo: Mapping[str, Any]) -> str:
    if resumo.get("budget_exhausted") or count_of(resumo.get("not_reached")):
        return TETO
    feito = sum(count_of(resumo.get(k)) for k in ("listed", "created", "replaced", "merged", "generated", "ready",
                                                  "failed", "errors", "skipped", "conflicts"))
    if not resumo.get("pending_total") and not feito:
        return SEM_TRABALHO
    return OK


def resumo_padrao(nome: str, resumo: Mapping[str, Any] | None, situacao: str | None = None,
                  motivo: str | None = None) -> dict:
    """Linha do resumo final: a mesma forma para todo passo (só contagens, custo e consumo)."""
    resumo = resumo or {}
    consumo = resumo.get("consumo_ia") if isinstance(resumo.get("consumo_ia"), dict) else None
    chamadas = int(resumo.get("llm_calls") or 0)
    if "estimated_cost_usd" not in resumo:
        fonte = "sem_estimativa"
    elif consumo and consumo.get("informado"):
        fonte = "tentativas_informadas_pela_ia"
    else:
        fonte = "estimativa_por_chamada"
    linha = {
        "passo": nome,
        "situacao": situacao or situacao_do_resumo(resumo),
        "pendentes": int(resumo.get("pending_total") or 0),
        # `ready`: resumos da hard skill (HARD).
        "gerados": sum(count_of(resumo.get(k)) for k in ("created", "replaced", "merged", "generated", "ready")),
        "sem_mudanca": count_of(resumo.get("unchanged")),
        "pulados": sum(count_of(resumo.get(k)) for k in ("skipped", "not_reached", "conflicts")),
        "falhas": sum(count_of(resumo.get(k)) for k in ("errors", "failed")),
        "chamadas_llm": chamadas,
        "custo_estimado_usd": round(float(resumo.get("estimated_cost_usd") or 0.0), 4),
        "fonte_custo": fonte,
        "tokens_entrada": consumo.get("tokens_entrada") if consumo and consumo.get("informado") else None,
        "tokens_saida": consumo.get("tokens_saida") if consumo and consumo.get("informado") else None,
    }
    if motivo:
        linha["motivo"] = motivo
    return linha


def resumo_da_execucao(linhas: Sequence[Mapping[str, Any]], *, cycle_id: str, dry_run: bool,
                       teto_custo_usd: float) -> dict:
    """Resumo único da execução: uma linha por passo e o total."""
    tokens_in = [ln["tokens_entrada"] for ln in linhas if ln.get("tokens_entrada") is not None]
    tokens_out = [ln["tokens_saida"] for ln in linhas if ln.get("tokens_saida") is not None]
    total = {
        "pendentes": sum(int(ln.get("pendentes") or 0) for ln in linhas),
        "gerados": sum(int(ln.get("gerados") or 0) for ln in linhas),
        "pulados": sum(int(ln.get("pulados") or 0) for ln in linhas),
        "falhas": sum(int(ln.get("falhas") or 0) for ln in linhas),
        "chamadas_llm": sum(int(ln.get("chamadas_llm") or 0) for ln in linhas),
        "custo_estimado_usd": round(sum(float(ln.get("custo_estimado_usd") or 0.0) for ln in linhas), 4),
        # Só a soma do que a IA informou; passos sem consumo informado ficam de fora (ver `fonte_custo`).
        "tokens_entrada_informados": sum(tokens_in) if tokens_in else None,
        "tokens_saida_informados": sum(tokens_out) if tokens_out else None,
        "passos_com_falha": [ln["passo"] for ln in linhas if ln.get("situacao") == FALHOU],
        "passos_pulados": [ln["passo"] for ln in linhas if ln.get("situacao") == PULADO],
    }
    return {"cycle_id": cycle_id, "dry_run": dry_run, "teto_custo_usd": teto_custo_usd,
            "passos": [dict(ln) for ln in linhas], "total": total}


# --- execução ----------------------------------------------------------------------------------------------------


def executar_passo(container: Any, atual: Passo, ctx: ContextoPasso) -> dict:
    """Roda um passo e devolve o resumo dele, com o consumo informado pela IA. Exceção do caso de uso sobe."""
    medidor = getattr(container, "consumo_ia", None)
    if medidor is None:
        return atual.executar(container, ctx)
    with medidor.medir() as consumo:
        resumo = atual.executar(container, ctx)
    resumo["consumo_ia"] = consumo.json()
    return resumo


def preparar_passo(atual: Passo, base: ContextoPasso, gasto: float, seguintes: Iterable[Passo],
                   situacoes: Mapping[str, str]) -> tuple[ContextoPasso | None, dict | None, str | None]:
    """Decide se o passo roda.

    Devolve (contexto com o teto do passo, None, None) quando roda; (None, resumo de teto atingido, None) quando o teto
    da execução acabou; (None, None, motivo) quando uma dependência falhou ou foi pulada."""
    motivo = motivo_para_pular(atual, situacoes)
    if motivo:
        return None, None, motivo
    teto = teto_do_passo(base.max_cost_usd, gasto, atual, seguintes)
    if teto <= 0 and atual.peso > 0 and not base.dry_run:
        return None, budget_exhausted_summary(atual.nome, base.cycle_id, base.dry_run, base.max_cost_usd), None
    # Em dry_run nada é gasto; os casos de uso exigem teto > 0.
    return replace(base, max_cost_usd=max(teto, 0.01)), None, None


def situacao_da_tarefa(estado: str | None, resumo: object) -> str:
    """Situação de um passo a partir do estado da tarefa no Airflow e do resumo que ela deixou (XCom)."""
    if estado in ("failed", "upstream_failed"):
        return FALHOU
    if estado != "success" or not isinstance(resumo, dict):
        return PULADO
    return situacao_do_resumo(resumo)


def rodar_esteira(container: Any, base: ContextoPasso, nomes: Iterable[str] | None = None,
                  ao_terminar_passo: Callable[[str, dict | None, dict], None] | None = None) -> dict:
    """Roda os passos pedidos (todos, por padrão) na ordem de `PASSOS`, para um ciclo. Usado pelo script local.

    Um passo que levanta exceção vira `falhou` e a execução segue com os que não dependem dele.
    `ao_terminar_passo(nome, resumo_bruto, linha)` recebe cada passo (o script imprime)."""
    pedidos = set(nomes) if nomes is not None else set(NOMES)
    selecionados = [p for p in PASSOS if p.nome in pedidos]
    situacoes: dict[str, str] = {}
    linhas: list[dict] = []
    gasto = 0.0
    for i, atual in enumerate(selecionados):
        ctx, resumo, motivo = preparar_passo(atual, base, gasto, selecionados[i + 1:], situacoes)
        if motivo:
            linha = resumo_padrao(atual.nome, None, PULADO, motivo)
        elif resumo is not None:
            linha = resumo_padrao(atual.nome, resumo, TETO, "teto_de_custo_atingido")
        else:
            try:
                resumo = executar_passo(container, atual, ctx)
            except Exception as exc:  # noqa: BLE001 - um passo em falha não derruba os que não dependem dele
                linha = resumo_padrao(atual.nome, None, FALHOU, f"{type(exc).__name__}: {str(exc)[:160]}")
            else:
                gasto += float(resumo.get("estimated_cost_usd") or 0.0)
                linha = resumo_padrao(atual.nome, resumo)
        situacoes[atual.nome] = linha["situacao"]
        linhas.append(linha)
        if ao_terminar_passo:
            ao_terminar_passo(atual.nome, resumo, linha)
    return resumo_da_execucao(linhas, cycle_id=base.cycle_id, dry_run=base.dry_run, teto_custo_usd=base.max_cost_usd)
