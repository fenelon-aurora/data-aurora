"""Caso de uso: gera a evidência por faceta das conversas pendentes (F6 do plano de evidências por faceta).

Fluxo (contrato `ia-aurora/docs/contracts/facet-evidence-internal.md`):

1. lê a `extractionVersion` atual da IA;
2. lista no People as conversas pendentes nessa versão (opcionalmente de um ciclo, até `limit`);
3. por conversa: entrada no People → extração na IA → gravação no People.

Idempotente: quem decide o que é pendente é o People (pelo `inputDigest`), e a gravação de uma entrada já
gravada devolve `unchanged`. Erro numa conversa não para as outras: ela fica no resumo e volta na próxima
execução. Param a execução: versão da IA que ficou velha no meio (409 `extraction_version_mismatch`), chave
recusada (401/403, vale para todas) e o caso em que todas as conversas tentadas falharam.

Nunca registra texto de resposta nem trecho: só ids e contagens.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.entities import GenerateFacetEvidenceResult
from data_aurora.people.domain.ports import FacetEvidenceExtractorPort, FacetEvidencePeoplePort
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 50
_AUTH_STATUSES = (401, 403)


class GenerateFacetEvidence:
    def __init__(self, people: FacetEvidencePeoplePort, extractor: FacetEvidenceExtractorPort) -> None:
        self._people = people
        self._extractor = extractor

    def execute(
        self, *, cycle_id: str | None = None, limit: int = DEFAULT_LIMIT, dry_run: bool = False
    ) -> GenerateFacetEvidenceResult:
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "generate_facet_evidence", ciclo_id=cycle_id, limite=limit, dry_run=dry_run) as fim:
            version = self._extractor.extraction_version()
            log_event(logger, "generate_facet_evidence.versao", extraction_version=version.extraction_version,
                      rubric_digest=version.rubric_digest or None, model_version=version.model_version or None)
            pending = self._people.list_pending_facet_evidence(
                extraction_version=version.extraction_version, cycle_id=cycle_id, limit=int(limit)
            )
            listed = tuple(c.conversation_id for c in pending.conversations)
            log_event(logger, "generate_facet_evidence.pendentes", total=pending.total, listadas=len(listed),
                      conversas=listed)
            if dry_run:
                result = GenerateFacetEvidenceResult(version.extraction_version, pending.total, listed, dry_run=True)
                fim.update(pendentes=pending.total, listadas=len(listed))
                return result

            buckets: dict[str, list[str]] = {
                k: [] for k in ("created", "replaced", "unchanged", "conflict", "skipped", "error")
            }
            for conversation_id in listed:
                buckets[self._process(conversation_id, version.extraction_version)].append(conversation_id)

            result = GenerateFacetEvidenceResult(
                extraction_version=version.extraction_version,
                pending_total=pending.total,
                listed=listed,
                created=tuple(buckets["created"]),
                replaced=tuple(buckets["replaced"]),
                unchanged=tuple(buckets["unchanged"]),
                conflicts=tuple(buckets["conflict"]),
                skipped=tuple(buckets["skipped"]),
                errors=tuple(buckets["error"]),
            )
            fim.update(pendentes=pending.total, listadas=len(listed), processadas=len(result.processed),
                       criadas=len(result.created), substituidas=len(result.replaced),
                       sem_mudanca=len(result.unchanged), conflitos=len(result.conflicts),
                       ignoradas=len(result.skipped), erros=len(result.errors))
            if result.errors and len(result.errors) == len(listed):
                # Nenhuma conversa passou: é o serviço, não a conversa. Falha para o Airflow tentar de novo e avisar.
                raise UpstreamError("facet_evidence", f"todas as {len(listed)} conversas falharam")
            return result

    def _process(self, conversation_id: str, extraction_version: str) -> str:
        """Uma conversa. Devolve o balde do resumo; só deixa escapar o que vale para a execução inteira."""
        try:
            entrada = self._people.get_facet_evidence_input(conversation_id, extraction_version=extraction_version)
            if entrada.body is None:
                log_event(logger, "generate_facet_evidence.conversa", logging.WARNING,
                          conversa_id=conversation_id, acao="ignorada", motivo=entrada.reason)
                return "skipped"
            saida = self._extractor.extract(entrada.body)
            if str(saida.get("conversationId") or "") != str(conversation_id):
                raise UpstreamError("ia", "resposta de outra conversa")
            gravacao = self._people.save_facet_evidence(conversation_id, saida)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_facet_evidence.conversa", logging.ERROR, conversa_id=conversation_id,
                      acao="erro", servico=exc.service, status=exc.status, erro=type(exc).__name__)
            return "error"
        if gravacao.conflict:
            log_event(logger, "generate_facet_evidence.conversa", logging.WARNING, conversa_id=conversation_id,
                      acao="conflito", motivo="input_digest_changed")
            return "conflict"
        log_event(logger, "generate_facet_evidence.conversa", conversa_id=conversation_id, acao=gravacao.action,
                  linhas=gravacao.rows)
        return gravacao.action
