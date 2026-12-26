"""Caso de uso: nota por faceta do Modelo A com indicadores (ia-aurora
`docs/contracts/facet-indicator-score-internal.md`). Grava na mesma `facet_score` do People que o Modelo A de vetores,
com `scoreModel: "modelo_a_indicadores"`; nenhuma tela de produção lê essa tabela.

1. lê a `scoreVersion` na IA (`GET .../facet-indicator-score/version`);
2. lista no People as conversas pendentes do Modelo A com essa versão (as rotas de `generate_facet_score`);
3. por conversa: entrada do Modelo A (só `evidenceDigest` e `extractionVersion`) + entrada da etapa 1 do avaliador
   de rubrica (os textos: `responses`, `questions`, `items` e `rows` com `origin`, montados pelo People) → IA em lotes
   de `facetIds`, como o avaliador → uma gravação no People (`PUT .../facet-score`, com o `evidenceDigest`).

Mesmas regras do Modelo A antigo: erro numa conversa não para as outras; param a execução a versão que mudou no meio
(409 `score_version_mismatch`), a chave recusada e o caso em que todas as conversas falharam. Faceta cuja extração
falhou (`falhas` da IA, ou faceta pedida sem linha) não deixa a conversa ser gravada pela metade: a conversa conta
como erro e só os ids das facetas vão para o log. Nunca registra texto: só ids, contagens e custo.

Custo: estimativa de US$ 0,01 por faceta levada ao LLM (nunca medida). Quando a soma estimada passa do teto, nenhuma
conversa nova é começada (a que está em curso termina).
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.entities import GenerateFacetIndicatorScoreResult
from data_aurora.people.domain.ports import FacetIndicatorScorePeoplePort, FacetIndicatorScorerPort
from data_aurora.people.services.generate_facet_rubric_score import BATCH_SIZE, _facets_of
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 20
DEFAULT_MAX_COST_USD = 5.0
# Estimativa nunca medida: uma chamada curta ao LLM por faceta (cerca de 1,8 mil tokens de entrada e 60 de saída).
COST_PER_FACET_USD = 0.01
# Estados em que a IA não chama o LLM.
_SEM_CHAMADA = ("sem_evidencia", "sem_modelo")
# Faceta que falhou na extração: o contrato tenta de novo uma vez.
_TENTATIVAS_DA_FALHA = 2
_AUTH_STATUSES = (401, 403)
_BUCKETS = ("created", "replaced", "unchanged", "conflict", "skipped", "error")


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
        return tentativas, 1
    return 1, 1


def facet_indicator_score_summary(
    result: GenerateFacetIndicatorScoreResult, cycle_id: str | None, max_cost_usd: float
) -> dict:
    """Resumo do passo `nota_indicadores` da esteira: só ids, contagens, versão e custo."""
    return {
        "step": "facet_indicator_score",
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
        "skipped": list(result.skipped),
        "not_reached": list(result.not_reached),
        "errors": list(result.errors),
        "failed_facets": result.failed_facets,
        "llm_calls": result.llm_calls,
        "estimated_cost_usd": result.estimated_cost_usd,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
    }


class GenerateFacetIndicatorScore:
    def __init__(
        self,
        people: FacetIndicatorScorePeoplePort,
        scorer: FacetIndicatorScorerPort,
        *,
        cost_per_facet_usd: float = COST_PER_FACET_USD,
        batch_size: int = BATCH_SIZE,
    ) -> None:
        if not 1 <= batch_size <= BATCH_SIZE:
            raise ValueError(f"lote deve ter entre 1 e {BATCH_SIZE} facetas")
        self._people = people
        self._scorer = scorer
        self._cost_per_facet = cost_per_facet_usd
        self._batch_size = batch_size

    def execute(
        self,
        *,
        cycle_id: str | None = None,
        limit: int = DEFAULT_LIMIT,
        max_cost_usd: float = DEFAULT_MAX_COST_USD,
        dry_run: bool = False,
    ) -> GenerateFacetIndicatorScoreResult:
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        if not float(max_cost_usd) > 0:
            raise ValueError("teto de custo deve ser maior que zero")
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "generate_facet_indicator_score", ciclo_id=cycle_id, limite=limit,
                   teto_custo_usd=max_cost_usd, dry_run=dry_run) as fim:
            version = self._scorer.facet_indicator_score_version()
            log_event(logger, "generate_facet_indicator_score.versao", score_version=version)
            pending = self._people.list_pending_facet_score(score_version=version, cycle_id=cycle_id, limit=int(limit))
            listed = tuple(c.conversation_id for c in pending.conversations)
            log_event(logger, "generate_facet_indicator_score.pendentes", total=pending.total, listadas=len(listed),
                      conversas=listed)
            if dry_run:
                fim.update(pendentes=pending.total, listadas=len(listed))
                return GenerateFacetIndicatorScoreResult(version, pending.total, listed, dry_run=True)

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            not_reached: list[str] = []
            calls = facets_charged = failed_facets = 0
            for conversation_id in listed:
                if facets_charged * self._cost_per_facet >= max_cost_usd:
                    not_reached.append(conversation_id)
                    continue
                outcome, c_calls, c_facets, c_failed = self._process(conversation_id, version)
                calls += c_calls
                facets_charged += c_facets
                failed_facets += c_failed
                buckets[outcome].append(conversation_id)
            cost = round(facets_charged * self._cost_per_facet, 2)
            if not_reached:
                log_event(logger, "generate_facet_indicator_score.teto_custo", logging.WARNING,
                          teto_custo_usd=max_cost_usd, custo_estimado_usd=cost, nao_iniciadas=len(not_reached))
            result = GenerateFacetIndicatorScoreResult(
                score_version=version, pending_total=pending.total, listed=listed,
                created=tuple(buckets["created"]), replaced=tuple(buckets["replaced"]),
                unchanged=tuple(buckets["unchanged"]), conflicts=tuple(buckets["conflict"]),
                skipped=tuple(buckets["skipped"]), errors=tuple(buckets["error"]),
                not_reached=tuple(not_reached), failed_facets=failed_facets, llm_calls=calls,
                estimated_cost_usd=cost,
            )
            fim.update(pendentes=pending.total, listadas=len(listed), processadas=len(result.processed),
                       sem_mudanca=len(result.unchanged), conflitos=len(result.conflicts),
                       ignoradas=len(result.skipped), erros=len(result.errors), facetas_em_falha=failed_facets,
                       nao_iniciadas=len(not_reached), chamadas_llm=calls, custo_estimado_usd=cost)
            started = len(listed) - len(not_reached)
            if result.errors and len(result.errors) == started:
                raise UpstreamError("facet_indicator_score", f"todas as {started} conversas falharam")
            return result

    def _process(self, conversation_id: str, score_version: str) -> tuple[str, int, int, int]:
        """Devolve (resultado, chamadas ao LLM, facetas levadas ao LLM, facetas que falharam)."""
        calls = charged = 0
        try:
            entrada = self._people.get_facet_score_input(conversation_id, score_version=score_version)
            if entrada.body is None:
                return self._skip(conversation_id, entrada.reason)
            # Os textos: a entrada da etapa 1 do avaliador de rubrica, como o People a monta. A versão só é ecoada no
            # corpo (a etapa 1 não a confere); a IA recebe `scoreVersion` no lugar de `rubricScoreVersion`.
            textos = self._people.get_facet_rubric_score_input(conversation_id, rubric_score_version=score_version)
            if textos.body is None:
                return self._skip(conversation_id, textos.reason)
            extraction_version = str(entrada.body.get("extractionVersion") or "")
            body = {k: v for k, v in textos.body.items() if k != "rubricScoreVersion"}
            body["scoreVersion"] = score_version
            if extraction_version:
                body["extractionVersion"] = extraction_version
            # Nível de cargo da pessoa (1 a 6), quando o People o informa: a IA calcula com ele a nota do Modelo C.
            position_level = entrada.body.get("positionLevel")
            if isinstance(position_level, int) and not isinstance(position_level, bool) and 1 <= position_level <= 6:
                body["positionLevel"] = position_level
            facets = _facets_of(body)
            if not facets:
                return self._skip(conversation_id, "sem_facetas")

            rows: list[dict] = []
            meta: dict = {}
            for i in range(0, len(facets), self._batch_size):
                batch = facets[i:i + self._batch_size]
                batch_rows, batch_meta, b_calls, b_charged = self._score_batch(conversation_id, body, batch)
                calls += b_calls
                charged += b_charged
                meta = meta or batch_meta
                rows.extend(batch_rows)

            corpo = {
                "conversationId": conversation_id,
                "extractionVersion": str(meta.get("extractionVersion") or extraction_version),
                "scoreVersion": str(meta.get("scoreVersion") or score_version),
                "scoreModel": str(meta.get("scoreModel") or ""),
                "rubricDigest": str(meta.get("rubricDigest") or ""),
                "rows": rows,
                # O digest da evidência vem da entrada do Modelo A: a gravação o confere (409 se a evidência mudou).
                "evidenceDigest": entrada.body.get("evidenceDigest"),
            }
            gravacao = self._people.save_facet_score(conversation_id, corpo)
        except _LoteFalhou as exc:
            calls, charged = calls + exc.calls, charged + exc.charged
            log_event(logger, "generate_facet_indicator_score.conversa", logging.ERROR, conversa_id=conversation_id,
                      acao="erro", motivo=exc.motivo, facetas_em_falha=exc.facetas, chamadas_llm=calls)
            return "error", calls, charged, len(exc.facetas)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_facet_indicator_score.conversa", logging.ERROR, conversa_id=conversation_id,
                      acao="erro", servico=exc.service, status=exc.status, erro=type(exc).__name__,
                      chamadas_llm=calls)
            return "error", calls, charged, 0
        if gravacao.conflict:
            log_event(logger, "generate_facet_indicator_score.conversa", logging.WARNING, conversa_id=conversation_id,
                      acao="conflito", motivo="evidence_changed", chamadas_llm=calls)
            return "conflict", calls, charged, 0
        log_event(logger, "generate_facet_indicator_score.conversa", conversa_id=conversation_id,
                  acao=gravacao.action, facetas=len(rows), linhas=gravacao.rows, chamadas_llm=calls)
        return gravacao.action, calls, charged, 0

    @staticmethod
    def _skip(conversation_id: str, motivo: str) -> tuple[str, int, int, int]:
        log_event(logger, "generate_facet_indicator_score.conversa", logging.WARNING, conversa_id=conversation_id,
                  acao="ignorada", motivo=motivo)
        return "skipped", 0, 0, 0

    def _score_batch(self, conversation_id: str, body: dict, batch: list[str]) -> tuple[list[dict], dict, int, int]:
        """Linhas do lote, metadados da IA, chamadas e facetas levadas ao LLM.

        Lote recusado (rede, 5xx, 502 `extraction_failed`) ou com faceta em falha levanta `_LoteFalhou` (com o que
        foi gasto até ali); a versão que mudou (`ExtractionVersionMismatchError`) e a chave recusada sobem."""
        try:
            saida = self._scorer.facet_indicator_score({**body, "facetIds": batch})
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
                c, n = _row_calls(by_facet[f])
                calls, charged = calls + c, charged + n
        calls += _TENTATIVAS_DA_FALHA * len(falhas)
        charged += len(falhas)
        if falhas or faltando:
            raise _LoteFalhou("extracao_falhou" if falhas else "sem_linha_na_resposta", falhas + faltando,
                              calls, charged)
        return [by_facet[f] for f in batch], saida, calls, charged
