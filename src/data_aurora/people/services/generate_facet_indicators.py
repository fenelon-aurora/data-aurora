"""Caso de uso: extração de indicadores por faceta (LLM), passos `indicadores_1`, `indicadores_2` e `indicadores_3` da
esteira (ia-aurora `docs/contracts/facet-indicators-internal.md`; people-aurora `docs/contrato-resultados-v4.md`,
SEP.2).

Só lê o material e grava os graus 0, 1 ou 2 por indicador. Não conhece cargo, calibração nem nota: as notas A, C, D, F
e G saem depois, sem LLM, em `calculate_facet_scores` (passo `calcular_notas`).

Por etapa (`stage` 1 = colaborador; 2 = + conversa do gestor; 3 = + validação do gestor):

1. lê a `indicatorVersion` da etapa na IA;
2. lista no People as conversas do ciclo pendentes da etapa;
3. por conversa: entrada da etapa (`facet-indicators-input`: digest, versão da evidência e, nas etapas 2 e 3,
   `facetIds`, `previous`, `managerExcerpts` e `managerValidation`) + os textos do colaborador (a entrada da etapa 1 do
   avaliador de rubrica: `responses`, `questions`, `items` e `rows` com `origin`) → IA em lotes de `facetIds` → uma
   gravação no People com todas as facetas.

Só facetas: hard skill (`kind: hard`, `hard_conhecimento:*`) nunca é pedida nem gravada aqui.

**Falha por conversa:** o PUT substitui a etapa inteira (faceta que não vier perde os graus e, no cálculo, a nota). Por
isso, se alguma faceta falhar (`falhas` da IA, faceta sem linha na resposta ou lote recusado), nada da conversa é
gravado: o que estava gravado continua valendo, a conversa conta como erro e volta como pendente na próxima execução.

Erro numa conversa não para as outras; param a execução a versão que mudou no meio (409 `indicator_version_mismatch`),
a chave recusada e o caso em que todas as conversas falharam. Nunca registra texto: só ids, contagens e custo.

Custo: estimativa de US$ 0,01 por faceta levada ao LLM (nunca medida). Quando a soma estimada passa do teto, nenhuma
conversa nova é começada (a que está em curso termina).
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.facet_indicators import INDICATOR_STAGES, GenerateFacetIndicatorsResult
from data_aurora.people.domain.ports import FacetIndicatorsExtractorPort, FacetIndicatorsPeoplePort
from data_aurora.people.services.generate_facet_rubric_score import BATCH_SIZE, HARD_SKILL_PREFIX, _rubric_facets_of
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 20
DEFAULT_MAX_COST_USD = 5.0
# Estimativa nunca medida: uma chamada curta ao LLM por faceta (cerca de 1,8 mil tokens de entrada e 60 de saída).
COST_PER_FACET_USD = 0.01
COM_GRAUS = "com_nota"
SEM_INSUMO = "sem_insumo"
# Estados em que a IA não chama o LLM.
_SEM_CHAMADA = ("sem_evidencia", "sem_modelo")
# Faceta que falhou na extração: o contrato tenta de novo uma vez.
_TENTATIVAS_DA_FALHA = 2
_AUTH_STATUSES = (401, 403)
_BUCKETS = ("created", "replaced", "unchanged", "conflict", "skipped", "error")
# Campos das entradas do People que não vão à IA: a versão do avaliador de rubrica e o cargo (a extração não o usa).
_FORA_DO_CORPO = ("rubricScoreVersion", "positionLevel")


class _LoteFalhou(Exception):
    """Lote recusado ou com facetas que falharam: a conversa não é gravada. Leva o que o lote gastou."""

    def __init__(self, motivo: str, facetas: list[str], calls: int, charged: int) -> None:
        super().__init__(motivo)
        self.motivo = motivo
        self.facetas = facetas
        self.calls = calls
        self.charged = charged


def _row_calls(row: dict) -> tuple[int, int]:
    """(chamadas ao LLM, facetas levadas ao LLM) de uma linha da resposta."""
    if row.get("status") in _SEM_CHAMADA:
        return 0, 0
    tentativas = row.get("tentativas")
    if isinstance(tentativas, int) and not isinstance(tentativas, bool) and tentativas >= 0:
        return tentativas, 1 if tentativas else 0
    return 1, 1


def _stage_facets_of(body: dict) -> list[str]:
    """Etapas 2 e 3: as facetas de `facetIds` da entrada (só as com material novo), na ordem e sem repetição."""
    return list(dict.fromkeys(
        str(f) for f in body.get("facetIds") or [] if f and not str(f).startswith(HARD_SKILL_PREFIX)))


def facet_indicators_summary(
    result: GenerateFacetIndicatorsResult, cycle_id: str | None, max_cost_usd: float
) -> dict:
    """Resumo dos passos `indicadores_1|2|3` da esteira: só ids, contagens, versão e custo."""
    return {
        "step": f"facet_indicators_stage_{result.stage}",
        "stage": result.stage,
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "budget_exhausted": False,
        "indicator_version": result.indicator_version,
        "pending_total": result.pending_total,
        "listed": list(result.listed),
        "created": list(result.created),
        "replaced": list(result.replaced),
        "unchanged": list(result.unchanged),
        "conflicts": list(result.conflicts),
        # Inclui o 409 `not_eligible` (entrada ou gravação): nada a fazer nesta etapa.
        "skipped": list(result.skipped),
        "not_reached": list(result.not_reached),
        "errors": list(result.errors),
        "failed_facets": result.failed_facets,
        "graded_rows": result.graded_rows,
        "sem_insumo_rows": result.sem_insumo_rows,
        "llm_calls": result.llm_calls,
        "estimated_cost_usd": result.estimated_cost_usd,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
    }


class GenerateFacetIndicators:
    def __init__(
        self,
        people: FacetIndicatorsPeoplePort,
        extractor: FacetIndicatorsExtractorPort,
        *,
        cost_per_facet_usd: float = COST_PER_FACET_USD,
        batch_size: int = BATCH_SIZE,
    ) -> None:
        if not 1 <= batch_size <= BATCH_SIZE:
            raise ValueError(f"lote deve ter entre 1 e {BATCH_SIZE} facetas")
        self._people = people
        self._extractor = extractor
        self._cost_per_facet = cost_per_facet_usd
        self._batch_size = batch_size

    def execute(
        self,
        *,
        stage: int,
        cycle_id: str | None = None,
        limit: int = DEFAULT_LIMIT,
        max_cost_usd: float = DEFAULT_MAX_COST_USD,
        dry_run: bool = False,
    ) -> GenerateFacetIndicatorsResult:
        if isinstance(stage, bool) or stage not in INDICATOR_STAGES:
            raise ValueError(f"etapa deve ser uma de {INDICATOR_STAGES}")
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        if not float(max_cost_usd) > 0:
            raise ValueError("teto de custo deve ser maior que zero")
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "generate_facet_indicators", ciclo_id=cycle_id, limite=limit,
                   teto_custo_usd=max_cost_usd, dry_run=dry_run, etapa=stage) as fim:
            if cycle_id is None:
                # A lista de pendentes do People é por ciclo.
                log_event(logger, "generate_facet_indicators.sem_ciclo", logging.WARNING, etapa=stage)
                fim.update(pendentes=0, situacao="sem_ciclo")
                return GenerateFacetIndicatorsResult(stage, "", 0, dry_run=dry_run)
            version = self._extractor.facet_indicators_version(stage=stage)
            log_event(logger, "generate_facet_indicators.versao", indicator_version=version, etapa=stage)
            pending = self._people.list_pending_facet_indicators(cycle_id, indicator_version=version,
                                                                 limit=int(limit), stage=stage)
            listed = tuple(c.conversation_id for c in pending.conversations)
            log_event(logger, "generate_facet_indicators.pendentes", total=pending.total, listadas=len(listed),
                      conversas=listed, etapa=stage)
            if dry_run:
                fim.update(pendentes=pending.total, listadas=len(listed))
                return GenerateFacetIndicatorsResult(stage, version, pending.total, listed, dry_run=True)

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            not_reached: list[str] = []
            total = {"calls": 0, "charged": 0, "failed": 0, "graded": 0, "sem_insumo": 0}
            for conversation_id in listed:
                if total["charged"] * self._cost_per_facet >= max_cost_usd:
                    not_reached.append(conversation_id)
                    continue
                n = dict.fromkeys(total, 0)
                outcome = self._process(conversation_id, version, stage, n)
                for k in total:
                    total[k] += n[k]
                buckets["skipped" if outcome == "not_eligible" else outcome].append(conversation_id)
            cost = round(total["charged"] * self._cost_per_facet, 2)
            if not_reached:
                log_event(logger, "generate_facet_indicators.teto_custo", logging.WARNING, etapa=stage,
                          teto_custo_usd=max_cost_usd, custo_estimado_usd=cost, nao_iniciadas=len(not_reached))
            result = GenerateFacetIndicatorsResult(
                stage=stage, indicator_version=version, pending_total=pending.total, listed=listed,
                created=tuple(buckets["created"]), replaced=tuple(buckets["replaced"]),
                unchanged=tuple(buckets["unchanged"]), conflicts=tuple(buckets["conflict"]),
                skipped=tuple(buckets["skipped"]), errors=tuple(buckets["error"]), not_reached=tuple(not_reached),
                failed_facets=total["failed"], graded_rows=total["graded"], sem_insumo_rows=total["sem_insumo"],
                llm_calls=total["calls"], estimated_cost_usd=cost,
            )
            fim.update(pendentes=pending.total, listadas=len(listed), processadas=len(result.processed),
                       sem_mudanca=len(result.unchanged), conflitos=len(result.conflicts),
                       ignoradas=len(result.skipped), erros=len(result.errors),
                       facetas_em_falha=result.failed_facets, linhas_com_graus=result.graded_rows,
                       linhas_sem_insumo=result.sem_insumo_rows, nao_iniciadas=len(not_reached),
                       chamadas_llm=result.llm_calls, custo_estimado_usd=cost)
            started = len(listed) - len(not_reached)
            if result.errors and len(result.errors) == started:
                raise UpstreamError("facet_indicators", f"etapa {stage}: todas as {started} conversas falharam")
            return result

    def _process(self, conversation_id: str, version: str, stage: int, n: dict[str, int]) -> str:
        """Devolve o resultado da conversa e soma em `n` as chamadas, as facetas levadas ao LLM, as em falha, as
        linhas com graus e as `sem_insumo`."""

        def registrar(acao: str, nivel: int = logging.INFO, **campos) -> None:
            log_event(logger, "generate_facet_indicators.conversa", nivel, conversa_id=conversation_id, etapa=stage,
                      acao=acao, chamadas_llm=n["calls"], **campos)

        try:
            entrada = self._people.get_facet_indicators_input(conversation_id, indicator_version=version, stage=stage)
            if entrada.body is None:
                registrar("ignorada", logging.WARNING, motivo=entrada.reason)
                return "skipped"
            digest = str(entrada.body.get("evidenceDigest") or "")
            if not digest:
                raise UpstreamError("people", "entrada sem evidenceDigest")
            # Os textos: a entrada da etapa 1 do avaliador de rubrica, como o People a monta. A versão só é ecoada no
            # corpo (a etapa 1 não a confere). Por cima vão os campos da entrada da etapa, menos `rows`: para a IA,
            # `rows` são os trechos com `origin` que vêm com os textos.
            textos = self._people.get_facet_rubric_score_input(conversation_id, rubric_score_version=version)
            if textos.body is None:
                registrar("ignorada", logging.WARNING, motivo=textos.reason)
                return "skipped"
            body = {**textos.body, **{k: v for k, v in entrada.body.items() if k != "rows"},
                    "indicatorVersion": version, "stage": stage}
            for campo in _FORA_DO_CORPO:
                body.pop(campo, None)
            facets = _rubric_facets_of(body) if stage == 1 else _stage_facets_of(entrada.body)
            if not facets:
                registrar("ignorada", logging.WARNING, motivo="sem_facetas")
                return "skipped"

            rows: list[dict] = []
            model = ""
            for i in range(0, len(facets), self._batch_size):
                batch_rows, batch_model, calls, charged = self._extract_batch(
                    conversation_id, body, facets[i:i + self._batch_size])
                n["calls"] += calls
                n["charged"] += charged
                model = model or batch_model
                rows.extend(batch_rows)
            n["graded"] = sum(1 for r in rows if r.get("status") == COM_GRAUS)
            n["sem_insumo"] = sum(1 for r in rows if r.get("status") == SEM_INSUMO)
            # As linhas `sem_insumo` vão junto: o People registra a execução da etapa e não as grava como linha.
            gravacao = self._people.save_facet_indicators(conversation_id, {
                "conversationId": conversation_id, "stage": stage, "evidenceDigest": digest,
                "indicatorVersion": version, "model": model, "rows": rows,
            })
        except _LoteFalhou as exc:
            n["calls"] += exc.calls
            n["charged"] += exc.charged
            n["failed"] = len(exc.facetas)
            registrar("erro", logging.ERROR, motivo=exc.motivo, facetas_em_falha=exc.facetas)
            return "error"
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            registrar("erro", logging.ERROR, servico=exc.service, status=exc.status, erro=type(exc).__name__)
            return "error"
        if gravacao.conflict:
            registrar("conflito", logging.WARNING, motivo="evidence_changed")
        elif gravacao.action == "not_eligible":
            registrar("ignorada", logging.WARNING, motivo="not_eligible")
        else:
            registrar(gravacao.action, facetas=len(rows), linhas=gravacao.rows, sem_insumo=n["sem_insumo"])
        return gravacao.action

    def _extract_batch(self, conversation_id: str, body: dict, batch: list[str]) -> tuple[list[dict], str, int, int]:
        """Linhas do lote, id do LLM, chamadas e facetas levadas ao LLM.

        Lote recusado (rede, 5xx, 502 `extraction_failed`) ou com faceta em falha levanta `_LoteFalhou` (com o que
        foi gasto até ali); a versão que mudou (`ExtractionVersionMismatchError`) e a chave recusada sobem."""
        try:
            saida = self._extractor.facet_indicators({**body, "facetIds": batch})
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            # Sem resposta não há como saber o que foi gasto: conta o lote inteiro.
            raise _LoteFalhou(f"chamada falhou (HTTP {exc.status})" if exc.status else "chamada falhou", batch,
                              len(batch), len(batch)) from exc
        if str(saida.get("conversationId") or "") != str(conversation_id):
            raise UpstreamError("ia", "resposta de outra conversa")
        by_facet = {
            str(r.get("facetId")): r for r in saida.get("rows") or [] if isinstance(r, dict) and r.get("facetId")
        }
        falhas = [str(f) for f in saida.get("falhas") or [] if f]
        faltando = [f for f in batch if f not in by_facet and f not in falhas]
        calls = charged = 0
        for f in batch:
            if f in by_facet:
                c, levada = _row_calls(by_facet[f])
                calls, charged = calls + c, charged + levada
        calls += _TENTATIVAS_DA_FALHA * len(falhas)
        charged += len(falhas)
        if falhas or faltando:
            raise _LoteFalhou("extracao_falhou" if falhas else "sem_linha_na_resposta", falhas + faltando,
                              calls, charged)
        return [by_facet[f] for f in batch], str(saida.get("model") or ""), calls, charged
