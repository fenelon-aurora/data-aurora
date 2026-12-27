"""Caso de uso: recálculo sem LLM dos Modelos F e G (C e D com parâmetros treinados) nas linhas da `facet_score`
(`CONTRATO-MODELOS-EFG.md` §2.4 a §2.6). Passo `recalcular_fg` da esteira.

1. pergunta à IA a versão do cálculo (`GET .../facet-indicator-score/recalculate/version` → `calcVersion`);
2. lista no People as linhas ativas `com_nota` do ciclo cujo `details.calcVersion` é outro
   (`GET /internal/cycles/:cycleId/facet-score/recalc-pending?calcVersion=&limit=`), em lotes de até 500;
3. por lote: IA (`POST .../facet-indicator-score/recalculate`, até 500 linhas) → People
   (`PUT /internal/cycles/:cycleId/facet-score/recalc`, `{calcVersion, rows: [{key, modeloF, modeloG}]}`).

Cada lote gravado sai dos pendentes; o passo repete até não haver pendentes (com um teto de voltas). Linha sem nível de
cargo volta da IA com `null` e é gravada assim (com a versão), para não voltar como pendente. Custo de LLM zero: o
teto de custo não se aplica e o resumo traz `llm_calls: 0`. Em `dry_run` só conta (versão e total de pendentes).

Rota ausente na IA ou no People (404/405/501): passo sem trabalho, com aviso. Lote que falha na IA ou no People: conta
as linhas como erro e para a execução (o mesmo lote voltaria na próxima volta); falha sem nenhuma linha gravada levanta
`UpstreamError` (o passo falha). Chave recusada sobe. Sem texto: só ids, contagens e a versão.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.facet_recalc import RECALC_BATCH_SIZE, RecalcFacetScoreResult
from data_aurora.people.domain.ports import FacetScoreRecalcPeoplePort, FacetScoreRecalculatorPort
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

_AUTH_STATUSES = (401, 403)
_ROUTE_UNAVAILABLE_STATUSES = (404, 405, 501)
# Teto de voltas por execução (500 linhas cada): protege contra pendentes que nunca saem da lista.
MAX_ROUNDS = 200


class _RotaIndisponivel(Exception):
    def __init__(self, servico: str, status: int | None) -> None:
        super().__init__(servico)
        self.servico = servico
        self.status = status


def recalc_fg_summary(result: RecalcFacetScoreResult, cycle_id: str | None, max_cost_usd: float) -> dict:
    """Resumo do passo `recalcular_fg`: só contagens e versão. `generated`/`skipped`/`errors` alimentam a linha padrão
    da esteira (gerados = recalculadas, pulados = ignoradas pelo People, falhas = linhas em erro)."""
    return {
        "step": "facet_score_recalc_fg",
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "budget_exhausted": False,
        "calc_version": result.calc_version,
        "route_unavailable": result.route_unavailable,
        "pending_total": result.pending_total,
        "recalculated": result.recalculated,
        "without_position_level": result.without_position_level,
        "without_result": result.without_result,
        "ignored": result.ignored,
        "batches": result.batches,
        "generated": result.recalculated,
        "skipped": result.ignored,
        "errors": result.errors,
        "llm_calls": 0,
        "estimated_cost_usd": 0.0,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
    }


class RecalculateFacetScoreFG:
    def __init__(
        self,
        people: FacetScoreRecalcPeoplePort,
        calculator: FacetScoreRecalculatorPort,
        *,
        batch_size: int = RECALC_BATCH_SIZE,
        max_rounds: int = MAX_ROUNDS,
    ) -> None:
        if not 1 <= batch_size <= RECALC_BATCH_SIZE:
            raise ValueError(f"lote deve ter entre 1 e {RECALC_BATCH_SIZE} linhas")
        self._people = people
        self._calculator = calculator
        self._batch_size = batch_size
        self._max_rounds = max(1, int(max_rounds))

    def execute(self, *, cycle_id: str | None = None, dry_run: bool = False) -> RecalcFacetScoreResult:
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "recalculate_facet_score_fg", ciclo_id=cycle_id, dry_run=dry_run) as fim:
            if cycle_id is None:
                # As rotas do People são por ciclo.
                log_event(logger, "recalculate_facet_score_fg.sem_ciclo", logging.WARNING)
                fim.update(pendentes=0, situacao="sem_ciclo")
                return RecalcFacetScoreResult("", 0, dry_run=dry_run)
            try:
                return self._run(cycle_id, dry_run, fim)
            except _RotaIndisponivel as exc:
                log_event(logger, "recalculate_facet_score_fg.rota_indisponivel", logging.WARNING,
                          servico=exc.servico, status=exc.status)
                fim.update(pendentes=0, situacao="rota_indisponivel")
                return RecalcFacetScoreResult("", 0, dry_run=dry_run, route_unavailable=True)

    @staticmethod
    def _chamar(servico: str, funcao, *args, **kwargs):
        try:
            return funcao(*args, **kwargs)
        except UpstreamError as exc:
            if exc.status in _ROUTE_UNAVAILABLE_STATUSES:
                raise _RotaIndisponivel(servico, exc.status) from exc
            raise

    def _run(self, cycle_id: str, dry_run: bool, fim: dict) -> RecalcFacetScoreResult:
        version = self._chamar("ia", self._calculator.facet_indicator_recalc_version)
        log_event(logger, "recalculate_facet_score_fg.versao", calc_version=version)
        pending = self._chamar("people", self._people.list_pending_facet_score_recalc, cycle_id,
                               calc_version=version, limit=self._batch_size)
        total = pending.total
        log_event(logger, "recalculate_facet_score_fg.pendentes", total=total, listadas=len(pending.rows))
        if dry_run:
            fim.update(pendentes=total)
            return RecalcFacetScoreResult(version, total, dry_run=True)

        recalculated = without_level = without_result = ignored = errors = batches = 0
        vistas: set[str] = set()
        rows = pending.rows
        for volta in range(self._max_rounds):
            if volta:
                rows = self._chamar("people", self._people.list_pending_facet_score_recalc, cycle_id,
                                    calc_version=version, limit=self._batch_size).rows
            novas = [r for r in rows if r["key"] not in vistas]
            if not novas:
                # Sem pendentes, ou só linhas já tratadas nesta execução (que o People não tirou da lista).
                break
            vistas.update(r["key"] for r in novas)
            batches += 1
            without_level += sum(1 for r in novas if r.get("positionLevel") is None)
            try:
                saida = self._chamar("ia", self._calculator.facet_indicator_recalculate,
                                     {"calcVersion": version, "rows": novas})
                por_chave = {str(r.get("key")): r for r in saida.get("rows") or []
                             if isinstance(r, dict) and r.get("key")}
                calc_version = str(saida.get("calcVersion") or version)
                gravar = []
                for r in novas:
                    resposta = por_chave.get(r["key"])
                    if resposta is None:
                        errors += 1
                        continue
                    modelo_f, modelo_g = resposta.get("modeloF"), resposta.get("modeloG")
                    if modelo_f is None and modelo_g is None and r.get("positionLevel") is not None:
                        without_result += 1
                    gravar.append({"key": r["key"], "modeloF": modelo_f, "modeloG": modelo_g})
                if gravar:
                    gravado = self._chamar("people", self._people.save_facet_score_recalc, cycle_id,
                                           {"calcVersion": calc_version, "rows": gravar})
                    recalculated += gravado.updated
                    ignored += gravado.ignored
            except UpstreamError as exc:
                if exc.status in _AUTH_STATUSES:
                    raise
                errors += len(novas)
                log_event(logger, "recalculate_facet_score_fg.lote", logging.ERROR, linhas=len(novas),
                          servico=exc.service, status=exc.status, erro=type(exc).__name__)
                break
            log_event(logger, "recalculate_facet_score_fg.lote", linhas=len(novas), recalculadas=recalculated,
                      ignoradas=ignored, erros=errors)
        else:
            log_event(logger, "recalculate_facet_score_fg.teto_voltas", logging.WARNING, voltas=self._max_rounds)

        result = RecalcFacetScoreResult(
            calc_version=version, pending_total=total, recalculated=recalculated,
            without_position_level=without_level, without_result=without_result, ignored=ignored, errors=errors,
            batches=batches,
        )
        fim.update(pendentes=total, recalculadas=recalculated, sem_nivel_cargo=without_level,
                   sem_resultado=without_result, ignoradas=ignored, erros=errors, lotes=batches)
        if errors and not recalculated:
            raise UpstreamError("facet_score_recalc", f"nenhuma linha recalculada ({errors} em erro)")
        return result
