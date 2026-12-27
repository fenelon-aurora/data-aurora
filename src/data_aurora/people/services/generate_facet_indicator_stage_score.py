"""Caso de uso: etapas 2 e 3 da nota com indicadores (Modelos A, C e D em sombra; wt-v4/indicadores
`CONTRATO-ETAPAS-INDICADORES.md`). A etapa 1 é `generate_facet_indicator_score` e não muda.

Por etapa (`stage` 2 = + conversa do gestor; 3 = + validação do gestor):

1. lê a `scoreVersion` da etapa na IA (`GET .../facet-indicator-score/version?stage=N`);
2. lista no People as conversas pendentes da etapa (`GET /internal/facet-score/pending?scoreVersion=&cycleId=&limit=
   &stage=N`; o People olha só a `facet_score`, nunca a nota do avaliador de rubrica);
3. por conversa: entrada da etapa (`GET /internal/conversations/:id/facet-score-input?scoreVersion=&stage=N`, que já
   traz `facetIds`, `previous`, `managerExcerpts`, `managerValidation` e `positionLevel`; 409 `not_eligible` = nada a
   fazer, conta como ignorada) → IA em lotes de `facetIds` do mesmo tamanho da etapa 1, com o corpo da entrada sem
   mudança mais `scoreVersion` da etapa e `stage` → uma gravação (`PUT /internal/conversations/:id/facet-score` com
   `stage`).

Linhas `sem_insumo` (o material novo não fala da faceta, ou a etapa anterior não tem graus) nunca vão como nota: o PUT
leva só as outras linhas. Mesmo com todas `sem_insumo` o PUT é feito (com `rows` vazio), para o People registrar a
execução da etapa (`facet_score_runs`) e a conversa sair dos pendentes; 409 `not_eligible` na gravação conta como
ignorada.

Mesmas regras da etapa 1: erro numa conversa não para as outras; faceta com extração em falha não deixa a conversa ser
gravada pela metade; param a versão que mudou no meio, a chave recusada e o caso em que todas as conversas falharam.
Nunca registra texto: só ids, contagens e custo. Custo: a mesma estimativa por faceta levada ao LLM da etapa 1
(US$ 0,01, nunca medida); passou do teto, nenhuma conversa nova é começada.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.entities import INDICATOR_STAGES, GenerateFacetIndicatorStageScoreResult
from data_aurora.people.domain.ports import FacetIndicatorStagePeoplePort, FacetIndicatorStageScorerPort
from data_aurora.people.services.generate_facet_indicator_score import (
    _AUTH_STATUSES,
    COST_PER_FACET_USD,
    DEFAULT_LIMIT,
    DEFAULT_MAX_COST_USD,
    MAX_LIMIT,
    GenerateFacetIndicatorScore,
    _LoteFalhou,
)
from data_aurora.people.services.generate_facet_rubric_score import BATCH_SIZE, HARD_SKILL_PREFIX
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

SEM_INSUMO = "sem_insumo"
_BUCKETS = ("created", "replaced", "unchanged", "conflict", "skipped", "error")


def _stage_facets_of(body: dict) -> list[str]:
    """As facetas de `facetIds` da entrada (o People só manda as que têm material novo), na ordem e sem repetição."""
    seen: dict[str, None] = {}
    for facet_id in body.get("facetIds") or []:
        if facet_id and not str(facet_id).startswith(HARD_SKILL_PREFIX):
            seen.setdefault(str(facet_id), None)
    return list(seen)


def facet_indicator_stage_score_summary(
    result: GenerateFacetIndicatorStageScoreResult, cycle_id: str | None, max_cost_usd: float
) -> dict:
    """Resumo dos passos `nota_indicadores_etapa2|3` da esteira: só ids, contagens, versão e custo."""
    return {
        "step": f"facet_indicator_score_stage_{result.stage}",
        "stage": result.stage,
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "budget_exhausted": False,
        "score_version": result.score_version,
        "pending_total": result.pending_total,
        "listed": list(result.listed),
        "created": list(result.created),
        "replaced": list(result.replaced),
        "unchanged": list(result.unchanged),
        "conflicts": list(result.conflicts),
        # Inclui o 409 `not_eligible` (entrada ou gravação): sem material novo nesta etapa.
        "skipped": list(result.skipped),
        "not_reached": list(result.not_reached),
        "errors": list(result.errors),
        "failed_facets": result.failed_facets,
        "scored_rows": result.scored_rows,
        "sem_insumo_rows": result.sem_insumo_rows,
        "team_lock_rows": result.team_lock_rows,
        "llm_calls": result.llm_calls,
        "estimated_cost_usd": result.estimated_cost_usd,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
    }


class GenerateFacetIndicatorStageScore(GenerateFacetIndicatorScore):
    """Etapas 2 e 3. Reaproveita da etapa 1 a chamada em lotes (`_score_batch`) e a conta de chamadas e custo."""

    def __init__(
        self,
        people: FacetIndicatorStagePeoplePort,
        scorer: FacetIndicatorStageScorerPort,
        *,
        cost_per_facet_usd: float = COST_PER_FACET_USD,
        batch_size: int = BATCH_SIZE,
    ) -> None:
        super().__init__(people, scorer, cost_per_facet_usd=cost_per_facet_usd,  # type: ignore[arg-type]
                         batch_size=batch_size)

    def execute(  # type: ignore[override]
        self,
        *,
        stage: int,
        cycle_id: str | None = None,
        limit: int = DEFAULT_LIMIT,
        max_cost_usd: float = DEFAULT_MAX_COST_USD,
        dry_run: bool = False,
    ) -> GenerateFacetIndicatorStageScoreResult:
        if isinstance(stage, bool) or stage not in INDICATOR_STAGES:
            raise ValueError(f"etapa deve ser uma de {INDICATOR_STAGES}")
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        if not float(max_cost_usd) > 0:
            raise ValueError("teto de custo deve ser maior que zero")
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "generate_facet_indicator_stage_score", ciclo_id=cycle_id, limite=limit,
                   teto_custo_usd=max_cost_usd, dry_run=dry_run, etapa=stage) as fim:
            version = self._scorer.facet_indicator_score_version(stage=stage)
            log_event(logger, "generate_facet_indicator_stage_score.versao", score_version=version, etapa=stage)
            pending = self._people.list_pending_facet_score(score_version=version, cycle_id=cycle_id,
                                                            limit=int(limit), stage=stage)
            listed = tuple(c.conversation_id for c in pending.conversations)
            log_event(logger, "generate_facet_indicator_stage_score.pendentes", total=pending.total,
                      listadas=len(listed), conversas=listed, etapa=stage)
            if dry_run:
                fim.update(pendentes=pending.total, listadas=len(listed))
                return GenerateFacetIndicatorStageScoreResult(stage, version, pending.total, listed, dry_run=True)

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            not_reached: list[str] = []
            calls = facets_charged = failed_facets = scored = sem_insumo = trava = 0
            for conversation_id in listed:
                if facets_charged * self._cost_per_facet >= max_cost_usd:
                    not_reached.append(conversation_id)
                    continue
                outcome, n = self._process_stage(conversation_id, version, stage)
                calls += n["calls"]
                facets_charged += n["charged"]
                failed_facets += n["failed"]
                scored += n["scored"]
                sem_insumo += n["sem_insumo"]
                trava += n["trava"]
                buckets[outcome].append(conversation_id)
            cost = round(facets_charged * self._cost_per_facet, 2)
            if not_reached:
                log_event(logger, "generate_facet_indicator_stage_score.teto_custo", logging.WARNING,
                          teto_custo_usd=max_cost_usd, custo_estimado_usd=cost, nao_iniciadas=len(not_reached),
                          etapa=stage)
            result = GenerateFacetIndicatorStageScoreResult(
                stage=stage, score_version=version, pending_total=pending.total, listed=listed,
                created=tuple(buckets["created"]), replaced=tuple(buckets["replaced"]),
                unchanged=tuple(buckets["unchanged"]), conflicts=tuple(buckets["conflict"]),
                skipped=tuple(buckets["skipped"]), errors=tuple(buckets["error"]),
                not_reached=tuple(not_reached), failed_facets=failed_facets, scored_rows=scored,
                sem_insumo_rows=sem_insumo, team_lock_rows=trava, llm_calls=calls, estimated_cost_usd=cost,
            )
            fim.update(pendentes=pending.total, listadas=len(listed), processadas=len(result.processed),
                       sem_mudanca=len(result.unchanged), conflitos=len(result.conflicts),
                       ignoradas=len(result.skipped), erros=len(result.errors), facetas_em_falha=failed_facets,
                       linhas_com_nota=scored, linhas_sem_insumo=sem_insumo, linhas_trava_equipe=trava,
                       nao_iniciadas=len(not_reached), chamadas_llm=calls, custo_estimado_usd=cost)
            started = len(listed) - len(not_reached)
            if result.errors and len(result.errors) == started:
                raise UpstreamError("facet_indicator_score", f"etapa {stage}: todas as {started} conversas falharam")
            return result

    def _process_stage(self, conversation_id: str, score_version: str, stage: int) -> tuple[str, dict]:
        """Devolve (resultado, contadores: chamadas, facetas levadas ao LLM, em falha, linhas com nota, `sem_insumo`
        e com `travaEquipe`)."""
        n = {"calls": 0, "charged": 0, "failed": 0, "scored": 0, "sem_insumo": 0, "trava": 0}
        try:
            entrada = self._people.get_facet_score_input(conversation_id, score_version=score_version, stage=stage)
            if entrada.body is None:
                # 409 `not_eligible`: sem material novo nesta etapa (nada a fazer).
                return self._skip_stage(conversation_id, entrada.reason, stage), n
            facets = _stage_facets_of(entrada.body)
            if not facets:
                return self._skip_stage(conversation_id, "sem_facetas", stage), n
            # Os textos (falas do colaborador, perguntas, itens e trechos com origem) vêm da mesma entrada que a etapa 1
            # usa: a entrada da etapa só traz o material novo e os graus anteriores. Por cima dela vão os campos da
            # etapa (menos `rows`, que na IA são os trechos da evidência), a versão da etapa e a etapa.
            textos = self._people.get_facet_rubric_score_input(conversation_id, rubric_score_version=score_version)
            if textos.body is None:
                return self._skip_stage(conversation_id, textos.reason, stage), n
            body = {k: v for k, v in textos.body.items() if k != "rubricScoreVersion"}
            body.update({k: v for k, v in entrada.body.items() if k != "rows"})
            body.update({"scoreVersion": score_version, "stage": stage})

            rows: list[dict] = []
            meta: dict = {}
            for i in range(0, len(facets), self._batch_size):
                batch = facets[i:i + self._batch_size]
                batch_rows, batch_meta, b_calls, b_charged = self._score_batch(conversation_id, body, batch)
                n["calls"] += b_calls
                n["charged"] += b_charged
                meta = meta or batch_meta
                rows.extend(batch_rows)

            com_nota = [r for r in rows if r.get("status") != SEM_INSUMO]
            n["sem_insumo"] = len(rows) - len(com_nota)
            n["scored"] = sum(1 for r in com_nota if r.get("status") == "com_nota")
            n["trava"] = sum(1 for r in rows if r.get("travaEquipe") is True)
            corpo = {
                "conversationId": conversation_id,
                "stage": stage,
                "extractionVersion": str(meta.get("extractionVersion") or entrada.body.get("extractionVersion") or ""),
                "scoreVersion": str(meta.get("scoreVersion") or score_version),
                "scoreModel": str(meta.get("scoreModel") or ""),
                "rubricDigest": str(meta.get("rubricDigest") or ""),
                # Só as linhas com nota (ou outro estado gravável): `sem_insumo` nunca é gravado como nota. Vazio
                # também vai, para o People registrar a execução da etapa.
                "rows": com_nota,
                "evidenceDigest": entrada.body.get("evidenceDigest"),
            }
            # Digest da entrada da etapa, quando o People o manda (confere na gravação se o insumo mudou).
            if entrada.body.get("inputDigest"):
                corpo["inputDigest"] = entrada.body.get("inputDigest")
            gravacao = self._people.save_facet_score(conversation_id, corpo)
        except _LoteFalhou as exc:
            n["calls"] += exc.calls
            n["charged"] += exc.charged
            n["failed"] = len(exc.facetas)
            log_event(logger, "generate_facet_indicator_stage_score.conversa", logging.ERROR,
                      conversa_id=conversation_id, etapa=stage, acao="erro", motivo=exc.motivo,
                      facetas_em_falha=exc.facetas, chamadas_llm=n["calls"])
            return "error", n
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_facet_indicator_stage_score.conversa", logging.ERROR,
                      conversa_id=conversation_id, etapa=stage, acao="erro", servico=exc.service, status=exc.status,
                      erro=type(exc).__name__, chamadas_llm=n["calls"])
            return "error", n
        if gravacao.conflict:
            log_event(logger, "generate_facet_indicator_stage_score.conversa", logging.WARNING,
                      conversa_id=conversation_id, etapa=stage, acao="conflito", motivo="evidence_changed",
                      chamadas_llm=n["calls"])
            return "conflict", n
        if gravacao.action == "not_eligible":
            log_event(logger, "generate_facet_indicator_stage_score.conversa", logging.WARNING,
                      conversa_id=conversation_id, etapa=stage, acao="ignorada", motivo="not_eligible",
                      chamadas_llm=n["calls"])
            return "skipped", n
        log_event(logger, "generate_facet_indicator_stage_score.conversa", conversa_id=conversation_id, etapa=stage,
                  acao=gravacao.action, facetas=len(rows), linhas=gravacao.rows, sem_insumo=n["sem_insumo"],
                  trava_equipe=n["trava"], chamadas_llm=n["calls"])
        return gravacao.action, n

    @staticmethod
    def _skip_stage(conversation_id: str, motivo: str, stage: int) -> str:
        log_event(logger, "generate_facet_indicator_stage_score.conversa", logging.WARNING,
                  conversa_id=conversation_id, etapa=stage, acao="ignorada", motivo=motivo)
        return "skipped"
