"""Caso de uso: Modelo H em lote. Passo `modelo_h` da esteira (ia-aurora `docs/contracts/facet-model-h-worker.md`).

O trabalho é do worker da IA: cada invocação lista no People as linhas pendentes do ciclo, decide as divergentes com o
modelo e grava. Aqui só se repete a invocação, com o que sobrou do teto de custo, até não faltar nada, o teto acabar ou
uma volta não avançar (as linhas que sobram estão em erro e voltariam iguais). Em `dry_run`, uma invocação que só conta.

Lambda da IA não configurada, ou rota ausente no People (404/405/501): passo sem trabalho, com aviso. Invocação que
falha para a execução; sem nada gravado, o passo falha. Sem texto: só contagens, códigos e a versão.
"""
from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass, field

from data_aurora.people.domain.ports import FacetModelHPort
from data_aurora.shared.domain.errors import ConfigError, UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

ROWS_PER_CALL = 50
ROWS_PER_COUNT = 500  # o máximo do evento
MAX_ROUNDS = 500  # proteção: 25 mil linhas
_ROUTE_UNAVAILABLE_STATUSES = (404, 405, 501)
_SOMADOS = ("processed", "semJuiz", "comJuiz", "escolhaF", "escolhaG", "revisao", "semEvidencia", "llmCalls")


@dataclass
class GenerateFacetModelHResult:
    h_version: str = ""
    pending_total: int = 0
    remaining: int = 0
    # Soma das voltas; em `dry_run`, o que as linhas listadas seriam.
    counts: Counter = field(default_factory=Counter)
    # Ocorrências por motivo: a linha em erro que volta na volta seguinte conta de novo.
    failures: Counter = field(default_factory=Counter)
    # Linhas em erro na última volta, mais a invocação que falhou.
    errors: int = 0
    # Linhas que não dão para calcular, na última volta: ficam pendentes, sem ser erro.
    not_scorable: int = 0
    rounds: int = 0
    estimated_cost_usd: float = 0.0
    budget_exhausted: bool = False
    no_progress: bool = False
    dry_run: bool = False
    route_unavailable: bool = False


def facet_model_h_summary(result: GenerateFacetModelHResult, cycle_id: str | None, max_cost_usd: float) -> dict:
    """Resumo do passo `modelo_h`: só contagens, códigos e versão."""
    c = result.counts
    return {
        "step": "facet_model_h",
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "h_version": result.h_version,
        "route_unavailable": result.route_unavailable,
        "pending_total": result.pending_total,
        "remaining": result.remaining,
        # Em `dry_run`, entre as linhas listadas (até 500).
        "without_judge": c["semJuiz"],
        "with_judge": c["comJuiz"],
        "no_evidence": c["semEvidencia"],
        "not_scorable": result.not_scorable,
        "chose_f": c["escolhaF"],
        "chose_g": c["escolhaG"],
        "review": c["revisao"],
        "failure_reasons": dict(sorted(result.failures.items())),
        "rounds": result.rounds,
        "no_progress": result.no_progress,
        "budget_exhausted": result.budget_exhausted,
        # Linha padrão da esteira: gerados = `generated`; falhas = `errors`.
        "generated": c["processed"],
        "errors": result.errors,
        "llm_calls": c["llmCalls"],
        "estimated_cost_usd": round(result.estimated_cost_usd, 4),
        "max_cost_usd": max_cost_usd,
        "changed": bool(c["processed"] or result.errors),
    }


def _inteiro(saida: dict, campo: str) -> int:
    valor = saida.get(campo)
    if isinstance(valor, bool) or not isinstance(valor, int) or valor < 0:
        raise UpstreamError("ia", f"facet_model_h sem {campo}")
    return valor


class GenerateFacetModelH:
    def __init__(
        self, ia: FacetModelHPort, *, rows_per_call: int = ROWS_PER_CALL, max_rounds: int = MAX_ROUNDS
    ) -> None:
        self._ia = ia
        self._rows_per_call = rows_per_call
        self._max_rounds = max(1, int(max_rounds))

    def execute(self, *, cycle_id: str | None = None, max_cost_usd: float = 1.0,
                dry_run: bool = False) -> GenerateFacetModelHResult:
        if max_cost_usd <= 0:
            raise ValueError("max_cost_usd deve ser maior que zero")
        cycle_id = (cycle_id or "").strip() or None
        result = GenerateFacetModelHResult(dry_run=dry_run)
        with etapa(logger, "generate_facet_model_h", ciclo_id=cycle_id, dry_run=dry_run) as fim:
            if cycle_id is None:
                log_event(logger, "generate_facet_model_h.sem_ciclo", logging.WARNING)
                fim.update(pendentes=0, situacao="sem_ciclo")
                return result
            self._voltas(result, cycle_id, max_cost_usd)
            fim.update(pendentes=result.pending_total, restam=result.remaining, gravadas=result.counts["processed"],
                       erros=result.errors, voltas=result.rounds, custo_usd=round(result.estimated_cost_usd, 4))
        if result.errors and not result.counts["processed"] and not dry_run:
            raise UpstreamError("facet_model_h", f"nenhuma linha gravada ({result.errors} em erro)")
        return result

    def _voltas(self, result: GenerateFacetModelHResult, cycle_id: str, max_cost_usd: float) -> None:
        anterior: int | None = None
        while result.rounds < self._max_rounds:
            teto = max(round(max_cost_usd - result.estimated_cost_usd, 4), 0.0001)  # o evento recusa zero
            try:
                saida = self._ia.facet_model_h({
                    "cycleId": cycle_id, "limit": ROWS_PER_COUNT if result.dry_run else self._rows_per_call,
                    "dryRun": result.dry_run, "maxCostUsd": teto})
                pendentes, processadas = _inteiro(saida, "pendingTotal"), _inteiro(saida, "processed")
                restam, erros = _inteiro(saida, "remaining"), _inteiro(saida, "erros")
            except ConfigError as exc:
                log_event(logger, "generate_facet_model_h.nao_configurado", logging.WARNING, erro=str(exc))
                result.route_unavailable = True
                return
            except UpstreamError as exc:
                if not result.rounds and exc.status in _ROUTE_UNAVAILABLE_STATUSES:
                    log_event(logger, "generate_facet_model_h.rota_indisponivel", logging.WARNING, status=exc.status)
                    result.route_unavailable = True
                    return
                if not result.counts["processed"]:
                    raise
                result.errors += 1
                log_event(logger, "generate_facet_model_h.volta", logging.ERROR, volta=result.rounds + 1,
                          status=exc.status, erro=type(exc).__name__)
                return
            if not result.rounds:
                result.pending_total = pendentes
            result.rounds += 1
            result.h_version = str(saida.get("hVersion") or "")
            result.remaining, result.errors = restam, erros
            result.not_scorable = int(saida.get("semAvaliacao") or 0)
            for campo in _SOMADOS:
                result.counts[campo] += int(saida.get(campo) or 0)
            result.failures.update({str(k): int(v) for k, v in (saida.get("falhas") or {}).items()})
            result.estimated_cost_usd += float(saida.get("estimatedCostUsd") or 0.0)
            parou = str(saida.get("stoppedBy") or "")
            log_event(logger, "generate_facet_model_h.volta", volta=result.rounds, pendentes=pendentes,
                      gravadas=processadas, restam=restam, erros=erros, parou=parou)
            if result.dry_run or restam <= result.not_scorable:
                return
            if parou == "cost" or result.estimated_cost_usd >= max_cost_usd:
                result.budget_exhausted = True
                return
            # Nada gravado, ou o People não tirou da lista o que foi gravado.
            if not processadas or (anterior is not None and pendentes >= anterior):
                result.no_progress = True
                log_event(logger, "generate_facet_model_h.sem_progresso", logging.WARNING, restam=restam, erros=erros)
                return
            anterior = pendentes
        log_event(logger, "generate_facet_model_h.teto_voltas", logging.WARNING, voltas=self._max_rounds)
