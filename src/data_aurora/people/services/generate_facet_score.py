"""Caso de uso: nota por faceta em modo sombra das conversas pendentes (ia-aurora
`docs/plan-nota-por-faceta-dag-sombra.md`, contrato `docs/contracts/facet-score-internal.md`).

1. lê a `scoreVersion` atual da IA;
2. lista no People as conversas cuja evidência ativa mudou desde a última nota, ou com nota de outra versão;
3. por conversa: entrada no People (linhas ativas da `facet_evidence`) → nota na IA → gravação no People.

A nota não aparece em tela nenhuma. Mesmas regras da evidência: erro numa conversa não para as outras; param a
execução a versão que mudou no meio (409 `score_version_mismatch`), a chave recusada e o caso em que todas
falharam. Nunca registra trecho: só ids e contagens.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.entities import GenerateFacetScoreResult
from data_aurora.people.domain.ports import FacetScorePeoplePort, FacetScorerPort
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 50
_AUTH_STATUSES = (401, 403)


class GenerateFacetScore:
    def __init__(self, people: FacetScorePeoplePort, scorer: FacetScorerPort) -> None:
        self._people = people
        self._scorer = scorer

    def execute(
        self, *, cycle_id: str | None = None, limit: int = DEFAULT_LIMIT, dry_run: bool = False
    ) -> GenerateFacetScoreResult:
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "generate_facet_score", ciclo_id=cycle_id, limite=limit, dry_run=dry_run) as fim:
            version = self._scorer.score_version()
            log_event(logger, "generate_facet_score.versao", score_version=version)
            pending = self._people.list_pending_facet_score(score_version=version, cycle_id=cycle_id, limit=int(limit))
            listed = tuple(c.conversation_id for c in pending.conversations)
            log_event(logger, "generate_facet_score.pendentes", total=pending.total, listadas=len(listed),
                      conversas=listed)
            if dry_run:
                fim.update(pendentes=pending.total, listadas=len(listed))
                return GenerateFacetScoreResult(version, pending.total, listed, dry_run=True)

            buckets: dict[str, list[str]] = {
                k: [] for k in ("created", "replaced", "unchanged", "conflict", "skipped", "error")
            }
            for conversation_id in listed:
                buckets[self._process(conversation_id, version)].append(conversation_id)
            result = GenerateFacetScoreResult(
                score_version=version, pending_total=pending.total, listed=listed,
                created=tuple(buckets["created"]), replaced=tuple(buckets["replaced"]),
                unchanged=tuple(buckets["unchanged"]), conflicts=tuple(buckets["conflict"]),
                skipped=tuple(buckets["skipped"]), errors=tuple(buckets["error"]),
            )
            fim.update(pendentes=pending.total, listadas=len(listed), processadas=len(result.processed),
                       sem_mudanca=len(result.unchanged), conflitos=len(result.conflicts),
                       ignoradas=len(result.skipped), erros=len(result.errors))
            if result.errors and len(result.errors) == len(listed):
                raise UpstreamError("facet_score", f"todas as {len(listed)} conversas falharam")
            return result

    def _process(self, conversation_id: str, score_version: str) -> str:
        try:
            entrada = self._people.get_facet_score_input(conversation_id, score_version=score_version)
            if entrada.body is None:
                log_event(logger, "generate_facet_score.conversa", logging.WARNING,
                          conversa_id=conversation_id, acao="ignorada", motivo=entrada.reason)
                return "skipped"
            saida = self._scorer.score(entrada.body)
            if str(saida.get("conversationId") or "") != str(conversation_id):
                raise UpstreamError("ia", "resposta de outra conversa")
            # O digest da evidência vem da entrada do People: a gravação o confere (409 se a evidência mudou).
            corpo = {**saida, "evidenceDigest": entrada.body.get("evidenceDigest")}
            gravacao = self._people.save_facet_score(conversation_id, corpo)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_facet_score.conversa", logging.ERROR, conversa_id=conversation_id,
                      acao="erro", servico=exc.service, status=exc.status, erro=type(exc).__name__)
            return "error"
        if gravacao.conflict:
            log_event(logger, "generate_facet_score.conversa", logging.WARNING, conversa_id=conversation_id,
                      acao="conflito", motivo="evidence_changed")
            return "conflict"
        log_event(logger, "generate_facet_score.conversa", conversa_id=conversation_id, acao=gravacao.action,
                  linhas=gravacao.rows)
        return gravacao.action
