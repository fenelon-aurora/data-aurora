"""Caso de uso: conhecimento observado em cada hard skill das conversas pendentes (passo `conhecimento_hard`).

Passo próprio, separado da nota de rubrica (que agora só avalia facetas, `kind: facet`):

1. lê na IA a `knowledgeVersion` (`GET .../hard-skill-knowledge/version`) e a `extractionVersion` da evidência;
2. lista no People as conversas pendentes do ciclo (`GET /internal/cycles/:cycleId/hard-skill-knowledge/pending`);
3. por conversa: `facet-evidence-input` do People (sem mudança) → IA em lotes de até 8 hard skills (`competencyIds`,
   + `knowledgeVersion`; invocação direta `ia.hard_skill.knowledge` quando há Lambda de worker, senão HTTP) → um PUT
   no People com `inputDigest` (o da entrada), `knowledgeVersion`, `model` e as linhas da IA.

Mesmas regras do avaliador de rubrica: conversa sem hard skill no perfil não chama a IA (fica em `skipped` e em
`without_hard_skill`); lote que falha na chamada vira linhas `estado: erro` das suas hard skills e, se todos os lotes da
conversa falharem, nada é gravado; erro numa conversa não para as outras; 409 da IA (versão que mudou no meio), chave
recusada e todas as conversas falhando param a execução. Motivo `erro` com `competencyIds`: só essas são repetidas.

Custo: estimativa de US$ 0,05 por chamada ao LLM (a do avaliador de rubrica, de onde a hard skill saiu; nunca medida
isolada). Quando a soma estimada passa do teto, nenhuma conversa nova é começada (a que está em curso termina).
Nunca registra texto: só ids, contagens, estados (códigos) e custo.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.hard_skill_knowledge import (
    GenerateHardSkillKnowledgeResult,
    HardSkillKnowledgeIaPort,
    HardSkillKnowledgePeoplePort,
    HardSkillKnowledgeVersion,
    PendingHardSkillKnowledgeConversation,
)
from data_aurora.people.services.generate_facet_rubric_score import BATCH_SIZE, COST_PER_LLM_CALL_USD, _llm_calls
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 20
DEFAULT_MAX_COST_USD = 5.0
_AUTH_STATUSES = (401, 403)
_BUCKETS = ("created", "replaced", "merged", "unchanged", "conflict", "skipped", "error")
_ROW_ERRORS = ("erro", "erro_validacao")


def hard_skills_of(body: dict) -> list[str]:
    """`competencyId` dos itens `kind: hard` da entrada, na ordem e sem repetição."""
    seen: dict[str, None] = {}
    for item in body.get("items") or []:
        if isinstance(item, dict) and item.get("kind") == "hard" and item.get("competencyId"):
            seen.setdefault(str(item["competencyId"]), None)
    return list(seen)


def _error_row(competency_id: str, motivo: str) -> dict:
    return {"competencyId": competency_id, "estado": "erro", "motivoErro": motivo}


def hard_skill_knowledge_summary(
    result: GenerateHardSkillKnowledgeResult, cycle_id: str | None, max_cost_usd: float
) -> dict:
    """Resumo do passo `conhecimento_hard`: só contadores, versão e custo (o consumo a esteira acrescenta)."""
    return {
        "step": "hard_skill_knowledge",
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "budget_exhausted": False,
        "knowledge_version": result.knowledge_version,
        "pending_total": result.pending_total,
        "listed": len(result.listed),
        "created": len(result.created),
        "replaced": len(result.replaced),
        "merged": len(result.merged),
        "unchanged": len(result.unchanged),
        "conflicts": len(result.conflicts),
        "skipped": len(result.skipped),
        "without_hard_skill": len(result.without_hard_skill),
        "with_row_errors": len(result.with_row_errors),
        "not_reached": len(result.not_reached),
        "errors": len(result.errors),
        "rows_by_state": dict(result.rows_by_state),
        "llm_calls": result.llm_calls,
        "estimated_cost_usd": result.estimated_cost_usd,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
    }


class GenerateHardSkillKnowledge:
    def __init__(
        self,
        people: HardSkillKnowledgePeoplePort,
        ia: HardSkillKnowledgeIaPort,
        *,
        cost_per_call_usd: float = COST_PER_LLM_CALL_USD,
        batch_size: int = BATCH_SIZE,
    ) -> None:
        if not 1 <= batch_size <= BATCH_SIZE:
            raise ValueError(f"lote deve ter entre 1 e {BATCH_SIZE} hard skills")
        self._people = people
        self._ia = ia
        self._cost_per_call = cost_per_call_usd
        self._batch_size = batch_size

    def execute(
        self,
        *,
        cycle_id: str | None = None,
        limit: int = DEFAULT_LIMIT,
        max_cost_usd: float = DEFAULT_MAX_COST_USD,
        dry_run: bool = False,
    ) -> GenerateHardSkillKnowledgeResult:
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        if not float(max_cost_usd) > 0:
            raise ValueError("teto de custo deve ser maior que zero")
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "generate_hard_skill_knowledge", ciclo_id=cycle_id, limite=limit,
                   teto_custo_usd=max_cost_usd, dry_run=dry_run) as fim:
            if cycle_id is None:
                # A rota de pendentes do People é por ciclo: sem ciclo não há o que listar.
                log_event(logger, "generate_hard_skill_knowledge.sem_ciclo", logging.WARNING)
                fim.update(pendentes=0, listadas=0)
                return GenerateHardSkillKnowledgeResult("", 0, dry_run=dry_run)
            version = self._ia.hard_skill_knowledge_version()
            extraction_version = self._ia.extraction_version().extraction_version
            log_event(logger, "generate_hard_skill_knowledge.versao", knowledge_version=version.knowledge_version,
                      modelo=version.model, extraction_version=extraction_version)
            pending = self._people.list_pending_hard_skill_knowledge(
                knowledge_version=version.knowledge_version, cycle_id=cycle_id, limit=int(limit))
            listed = tuple(c.conversation_id for c in pending.conversations)
            motivos: dict[str, int] = {}
            for c in pending.conversations:
                motivos[c.motivo] = motivos.get(c.motivo, 0) + 1
            log_event(logger, "generate_hard_skill_knowledge.pendentes", total=pending.total, listadas=len(listed),
                      motivos=motivos, conversas=listed)
            if dry_run:
                fim.update(pendentes=pending.total, listadas=len(listed))
                return GenerateHardSkillKnowledgeResult(version.knowledge_version, pending.total, listed,
                                                        dry_run=True)

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            without_hard: list[str] = []
            with_row_errors: list[str] = []
            not_reached: list[str] = []
            by_state: dict[str, int] = {}
            calls = 0
            for conversation in pending.conversations:
                if calls * self._cost_per_call >= max_cost_usd:
                    not_reached.append(conversation.conversation_id)
                    continue
                outcome, c_calls, rows = self._process(conversation, version, extraction_version)
                calls += c_calls
                buckets[outcome].append(conversation.conversation_id)
                if outcome == "skipped" and rows is None:
                    without_hard.append(conversation.conversation_id)
                if outcome in ("created", "replaced", "merged", "unchanged") and rows:
                    for r in rows:
                        estado = str(r.get("estado") or "")[:40]
                        by_state[estado] = by_state.get(estado, 0) + 1
                    if any(r.get("estado") in _ROW_ERRORS for r in rows):
                        with_row_errors.append(conversation.conversation_id)
            cost = round(calls * self._cost_per_call, 2)
            if not_reached:
                log_event(logger, "generate_hard_skill_knowledge.teto_custo", logging.WARNING,
                          teto_custo_usd=max_cost_usd, custo_estimado_usd=cost, nao_iniciadas=len(not_reached))
            result = GenerateHardSkillKnowledgeResult(
                knowledge_version=version.knowledge_version, pending_total=pending.total, listed=listed,
                created=tuple(buckets["created"]), replaced=tuple(buckets["replaced"]),
                merged=tuple(buckets["merged"]), unchanged=tuple(buckets["unchanged"]),
                conflicts=tuple(buckets["conflict"]), skipped=tuple(buckets["skipped"]),
                errors=tuple(buckets["error"]), without_hard_skill=tuple(without_hard),
                with_row_errors=tuple(with_row_errors), not_reached=tuple(not_reached), rows_by_state=by_state,
                llm_calls=calls, estimated_cost_usd=cost,
            )
            fim.update(pendentes=pending.total, listadas=len(listed), processadas=len(result.processed),
                       sem_mudanca=len(result.unchanged), conflitos=len(result.conflicts),
                       ignoradas=len(result.skipped), sem_hard_skill=len(without_hard), erros=len(result.errors),
                       com_linhas_em_erro=len(with_row_errors), nao_iniciadas=len(not_reached),
                       linhas_por_estado=by_state, chamadas_llm=calls, custo_estimado_usd=cost)
            # Conversas sem hard skill não contam como iniciadas: não chamaram ninguém.
            started = len(listed) - len(not_reached) - len(without_hard)
            if result.errors and len(result.errors) == started:
                raise UpstreamError("hard_skill_knowledge", f"todas as {started} conversas falharam")
            return result

    def _process(
        self,
        conversation: PendingHardSkillKnowledgeConversation,
        version: HardSkillKnowledgeVersion,
        extraction_version: str,
    ) -> tuple[str, int, list[dict] | None]:
        """Devolve (resultado, chamadas ao LLM estimadas, linhas gravadas). Linhas `None` com `skipped` = sem hard
        skill no perfil."""
        conversation_id = conversation.conversation_id
        calls = 0
        try:
            entrada = self._people.get_facet_evidence_input(conversation_id, extraction_version=extraction_version)
            if entrada.body is None:
                log_event(logger, "generate_hard_skill_knowledge.conversa", logging.WARNING,
                          conversa_id=conversation_id, acao="ignorada", motivo=entrada.reason)
                return "skipped", 0, []
            competencies = hard_skills_of(entrada.body)
            if conversation.motivo == "erro" and conversation.competency_ids is not None:
                wanted = set(conversation.competency_ids)
                competencies = [c for c in competencies if c in wanted]
            if not competencies:
                log_event(logger, "generate_hard_skill_knowledge.conversa", conversa_id=conversation_id,
                          acao="ignorada", motivo="sem_hard_skill")
                return "skipped", 0, None
            # O People confere o digest da entrada da conversa (o mesmo da etapa 1 da nota, `rubricInputDigest`), não o
            # `inputDigest` da evidência que vem no mesmo corpo. Na falta dele, vale o que veio na lista de pendentes.
            digest = str(entrada.body.get("rubricInputDigest") or conversation.input_digest or "")
            if not digest:
                raise UpstreamError("people", "entrada sem rubricInputDigest")

            rows: list[dict] = []
            meta: dict = {}
            failed_batches = 0
            batches = [competencies[i:i + self._batch_size]
                       for i in range(0, len(competencies), self._batch_size)]
            for batch in batches:
                batch_rows, batch_meta, batch_calls = self._batch(conversation_id, entrada.body, batch, version)
                calls += batch_calls
                if batch_meta is None:
                    failed_batches += 1
                else:
                    meta = meta or batch_meta
                rows.extend(batch_rows)
            if failed_batches == len(batches):
                log_event(logger, "generate_hard_skill_knowledge.conversa", logging.ERROR,
                          conversa_id=conversation_id, acao="erro", motivo="todos_os_lotes_falharam",
                          lotes=len(batches), chamadas_llm=calls)
                return "error", calls, []
            corpo = {
                "conversationId": conversation_id,
                "inputDigest": digest,
                "knowledgeVersion": str(meta.get("knowledgeVersion") or version.knowledge_version),
                "model": str(meta.get("model") or version.model),
                "rows": rows,
            }
            gravacao = self._people.save_hard_skill_knowledge(conversation_id, corpo)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_hard_skill_knowledge.conversa", logging.ERROR, conversa_id=conversation_id,
                      acao="erro", servico=exc.service, status=exc.status, erro=type(exc).__name__,
                      chamadas_llm=calls)
            return "error", calls, []
        if gravacao.action == "conflict":
            log_event(logger, "generate_hard_skill_knowledge.conversa", logging.WARNING, conversa_id=conversation_id,
                      acao="conflito", motivo="input_changed", chamadas_llm=calls)
            return "conflict", calls, []
        if gravacao.action == "not_eligible":
            log_event(logger, "generate_hard_skill_knowledge.conversa", logging.WARNING, conversa_id=conversation_id,
                      acao="ignorada", motivo="not_eligible", chamadas_llm=calls)
            return "skipped", calls, []
        row_errors = sum(1 for r in rows if r.get("estado") in _ROW_ERRORS)
        log_event(logger, "generate_hard_skill_knowledge.conversa", conversa_id=conversation_id,
                  acao=gravacao.action, motivo=conversation.motivo, hard_skills=len(rows),
                  hard_skills_em_erro=row_errors, lotes_com_falha=failed_batches, linhas=gravacao.rows,
                  chamadas_llm=calls)
        return gravacao.action, calls, rows

    def _batch(
        self, conversation_id: str, body: dict, batch: list[str], version: HardSkillKnowledgeVersion
    ) -> tuple[list[dict], dict | None, int]:
        """Linhas do lote (uma por hard skill pedida), metadados da IA (None se a chamada falhou) e chamadas.

        Falha da chamada (rede, 5xx, prazo) vira linhas `erro`; corpo recusado (400) e chave recusada sobem; a versão
        que mudou (409, `ExtractionVersionMismatchError`) para a execução."""
        try:
            saida = self._ia.hard_skill_knowledge(
                {**body, "knowledgeVersion": version.knowledge_version, "competencyIds": batch})
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES or exc.status == 400:
                raise
            log_event(logger, "generate_hard_skill_knowledge.lote", logging.ERROR, conversa_id=conversation_id,
                      hard_skills=len(batch), servico=exc.service, status=exc.status, erro=type(exc).__name__)
            motivo = f"chamada falhou (HTTP {exc.status})" if exc.status else "chamada falhou"
            # Sem resposta não há como saber o que foi gasto: conta o lote inteiro.
            return [_error_row(c, motivo) for c in batch], None, len(batch)
        if str(saida.get("conversationId") or "") != str(conversation_id):
            raise UpstreamError("ia", "resposta de outra conversa")
        devolvida = str(saida.get("knowledgeVersion") or version.knowledge_version)
        if devolvida != version.knowledge_version:
            raise UpstreamError("ia", "resposta com outra knowledgeVersion")
        by_competency = {
            str(r.get("competencyId")): r
            for r in saida.get("rows") or [] if isinstance(r, dict) and r.get("competencyId")
        }
        rows = [by_competency.get(c) or _error_row(c, "sem linha na resposta da IA") for c in batch]
        calls = sum(_llm_calls(by_competency[c]) for c in batch if c in by_competency)
        return rows, saida, calls
