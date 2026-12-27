"""Caso de uso: cálculo, sem LLM, das notas dos Modelos A, C, D, F e G a partir dos indicadores já extraídos. Passo
`calcular_notas` da esteira (people-aurora `docs/contrato-resultados-v4.md`, SEP.3; ia-aurora
`docs/contracts/facet-indicators-internal.md`, "Cálculo").

1. pergunta à IA a `calcVersion` (`GET .../facet-indicator-score/calculate/version`);
2. em voltas de até 500 linhas: lista no People o que falta calcular, refletir ou retirar no ciclo, todas as etapas
   juntas (`GET /internal/cycles/:cycleId/facet-score/calc-pending`) → manda à IA só as linhas com `indicadores`
   (`POST .../facet-indicator-score/calculate`) → grava (`PUT /internal/cycles/:cycleId/facet-score/calc`) cada linha da
   IA com o `positionLevel` que veio na lista, e as linhas sem graus só como `{key}` (o People reflete o estado sem nota
   ou retira a nota).

Para quando não há linha nova a tratar ou quando uma volta não grava nada (`updated + created + retired = 0`); há
também um teto de voltas. Custo de LLM zero: o teto de custo não se aplica. Em `dry_run` só conta.

Rota de versão (IA) ou de pendentes (People) ausente (404/405/501): passo sem trabalho, com aviso.
Volta que falha na IA ou no People conta as linhas como erro e para a execução (as mesmas voltariam na volta seguinte);
falha sem nada gravado levanta `UpstreamError` (o passo falha). Chave recusada sobe.
Sem texto: só ids, contagens e a versão.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.facet_indicators import (
    CALC_BATCH_SIZE,
    CalculateFacetScoresResult,
    PendingFacetScoreCalc,
)
from data_aurora.people.domain.ports import FacetScoreCalcPeoplePort, FacetScoreCalculatorPort
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

_AUTH_STATUSES = (401, 403)
_ROUTE_UNAVAILABLE_STATUSES = (404, 405, 501)
# Teto de voltas por execução (500 linhas cada): protege contra pendentes que nunca saem da lista.
MAX_ROUNDS = 200
_CONTAGENS = ("updated", "created", "retired", "ignored")


class _RotaIndisponivel(Exception):
    def __init__(self, servico: str, status: int | None) -> None:
        super().__init__(servico)
        self.servico = servico
        self.status = status


def calculate_facet_scores_summary(
    result: CalculateFacetScoresResult, cycle_id: str | None, max_cost_usd: float
) -> dict:
    """Resumo do passo `calcular_notas`: só contagens e versão."""
    return {
        "step": "facet_score_calc",
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "budget_exhausted": False,
        "calc_version": result.calc_version,
        "route_unavailable": result.route_unavailable,
        "pending_total": result.pending_total,
        "updated": result.updated,
        "created": result.created,
        "retired": result.retired,
        "ignored": result.ignored,
        # O `skipped` do People: linhas fora da lista, que não são calculadas.
        "people_skipped": {"otherModel": result.other_model, "withoutGrades": result.without_grades},
        "without_position_level": result.without_position_level,
        "batches": result.batches,
        # Linha padrão da esteira: gerados = `created` + `generated`; pulados = `skipped`; falhas = `errors`.
        "generated": result.updated + result.retired,
        "skipped": result.ignored,
        "errors": result.errors,
        "llm_calls": 0,
        "estimated_cost_usd": 0.0,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
    }


class CalculateFacetScores:
    def __init__(
        self,
        people: FacetScoreCalcPeoplePort,
        calculator: FacetScoreCalculatorPort,
        *,
        batch_size: int = CALC_BATCH_SIZE,
        max_rounds: int = MAX_ROUNDS,
    ) -> None:
        if not 1 <= batch_size <= CALC_BATCH_SIZE:
            raise ValueError(f"lote deve ter entre 1 e {CALC_BATCH_SIZE} linhas")
        self._people = people
        self._calculator = calculator
        self._batch_size = batch_size
        self._max_rounds = max(1, int(max_rounds))

    def execute(self, *, cycle_id: str | None = None, dry_run: bool = False) -> CalculateFacetScoresResult:
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "calculate_facet_scores", ciclo_id=cycle_id, dry_run=dry_run) as fim:
            if cycle_id is None:
                # As rotas do People são por ciclo.
                log_event(logger, "calculate_facet_scores.sem_ciclo", logging.WARNING)
                fim.update(pendentes=0, situacao="sem_ciclo")
                return CalculateFacetScoresResult("", 0, dry_run=dry_run)
            try:
                version = self._chamar("ia", self._calculator.facet_scores_calc_version)
                pending = self._listar(cycle_id, version)
            except _RotaIndisponivel as exc:
                log_event(logger, "calculate_facet_scores.rota_indisponivel", logging.WARNING,
                          servico=exc.servico, status=exc.status)
                fim.update(pendentes=0, situacao="rota_indisponivel")
                return CalculateFacetScoresResult("", 0, dry_run=dry_run, route_unavailable=True)
            log_event(logger, "calculate_facet_scores.pendentes", calc_version=version, total=pending.total,
                      listadas=len(pending.rows), outro_modelo=pending.other_model, sem_graus=pending.without_grades)
            if dry_run:
                fim.update(pendentes=pending.total)
                return CalculateFacetScoresResult(version, pending.total, other_model=pending.other_model,
                                                  without_grades=pending.without_grades, dry_run=True)
            return self._run(cycle_id, version, pending, fim)

    @staticmethod
    def _chamar(servico: str, funcao, *args, **kwargs):
        try:
            return funcao(*args, **kwargs)
        except UpstreamError as exc:
            if exc.status in _ROUTE_UNAVAILABLE_STATUSES:
                raise _RotaIndisponivel(servico, exc.status) from exc
            raise

    def _listar(self, cycle_id: str, version: str) -> PendingFacetScoreCalc:
        return self._chamar("people", self._people.list_pending_facet_score_calc, cycle_id, calc_version=version,
                            limit=self._batch_size)

    def _run(
        self, cycle_id: str, version: str, pending: PendingFacetScoreCalc, fim: dict
    ) -> CalculateFacetScoresResult:
        n = dict.fromkeys(_CONTAGENS, 0)
        without_level = errors = batches = 0
        vistas: set[str] = set()
        rows = pending.rows
        for volta in range(self._max_rounds):
            novas: list[dict] = []
            try:
                if volta:
                    rows = self._people.list_pending_facet_score_calc(cycle_id, calc_version=version,
                                                                      limit=self._batch_size).rows
                # Linha já tratada nesta execução que o People não tirou da lista (ignorada, sem resposta) não volta.
                novas = [r for r in rows if r["key"] not in vistas]
                if not novas:
                    break
                vistas.update(r["key"] for r in novas)
                batches += 1
                gravar = self._calcular(version, novas)
                errors += len(novas) - len(gravar)
                without_level += sum(1 for r in gravar if "nota" in r and r["positionLevel"] is None)
                if not gravar:
                    break
                gravado = self._people.save_facet_score_calc(cycle_id, {"calcVersion": version, "rows": gravar})
            except UpstreamError as exc:
                if exc.status in _AUTH_STATUSES:
                    raise
                errors += len(novas) or 1
                log_event(logger, "calculate_facet_scores.volta", logging.ERROR, linhas=len(novas),
                          servico=exc.service, status=exc.status, erro=type(exc).__name__)
                break
            for k in _CONTAGENS:
                n[k] += getattr(gravado, k)
            log_event(logger, "calculate_facet_scores.volta", linhas=len(novas), erros=errors, **n)
            if not gravado.written:
                log_event(logger, "calculate_facet_scores.sem_progresso", logging.WARNING, linhas=len(novas))
                break
        else:
            log_event(logger, "calculate_facet_scores.teto_voltas", logging.WARNING, voltas=self._max_rounds)

        result = CalculateFacetScoresResult(
            calc_version=version, pending_total=pending.total, other_model=pending.other_model,
            without_grades=pending.without_grades, without_position_level=without_level, errors=errors,
            batches=batches, **n,
        )
        fim.update(pendentes=pending.total, sem_nivel_cargo=without_level, erros=errors, voltas=batches, **n)
        if errors and not result.written:
            raise UpstreamError("facet_score_calc", f"nenhuma linha gravada ({errors} em erro)")
        return result

    def _calcular(self, version: str, linhas: list[dict]) -> list[dict]:
        """Linhas do PUT, na ordem da lista. Linha com graus que a IA não devolveu fica de fora (conta como erro)."""
        com_graus = [r for r in linhas if r["indicadores"] is not None]
        por_chave: dict[str, dict] = {}
        if com_graus:
            saida = self._calculator.calculate_facet_scores({"calcVersion": version, "rows": com_graus})
            por_chave = {str(r["key"]): r for r in saida.get("rows") or [] if isinstance(r, dict) and r.get("key")}
        gravar: list[dict] = []
        for r in linhas:
            if r["indicadores"] is None:
                gravar.append({"key": r["key"]})
            elif "nota" in por_chave.get(r["key"], {}):
                gravar.append({**por_chave[r["key"]], "positionLevel": r["positionLevel"]})
        return gravar
