"""Caso de uso: leitura das conversas de gestor pendentes (ia-aurora `docs/plan-nota-tres-etapas.md`, Fase 4;
contrato `docs/contracts/facet-rubric-score-stages.md` §2).

1. lê a versão da leitura na IA;
2. lista no People as conversas de gestor concluídas sem leitura, com outra `readingVersion` ou outro `inputDigest`;
3. por conversa: entrada no People → IA (invocação direta `ia.manager.reading`) → um PUT no People.

A leitura marca, por faceta, os trechos da conversa do gestor que falam da pessoa (`person`) ou da equipe (`team`);
a etapa 2 do avaliador usa esses trechos. Uma chamada da IA por conversa (a IA lê todas as facetas de uma vez).

Entrada 404 ou 409 `not_eligible` (conversa não concluída): pula. Chamada da IA que falha: a conversa fica com erro e
nada é gravado (volta na próxima execução). PUT 409: conflito ou não elegível, volta na próxima. Param a execução a
chave recusada (401/403) e o caso em que todas as conversas falharam.

Custo: cada chamada ao LLM custa cerca de US$ 0,05 (`consumo.tentativas` quando a IA informa). Quando a soma estimada
passa do teto, nenhuma conversa nova é começada. Nunca registra texto: só ids, contagens, estados e custo.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.entities import GenerateManagerReadingResult, PendingConversation
from data_aurora.people.domain.ports import ManagerReaderPort, ManagerReadingPeoplePort
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 50
DEFAULT_MAX_COST_USD = 10.0
COST_PER_LLM_CALL_USD = 0.05
READING_STATES = ("com_trechos", "sem_trechos", "erro")
_AUTH_STATUSES = (401, 403)
_BUCKETS = ("created", "replaced", "unchanged", "conflict", "skipped", "error")


def _llm_calls(saida: dict) -> int:
    """Chamadas ao LLM da leitura: `consumo.tentativas` quando a IA informa, senão uma."""
    consumo = saida.get("consumo")
    if isinstance(consumo, dict) and isinstance(consumo.get("tentativas"), int):
        return max(0, consumo["tentativas"])
    return 1


class GenerateManagerReading:
    def __init__(
        self,
        people: ManagerReadingPeoplePort,
        reader: ManagerReaderPort,
        *,
        cost_per_call_usd: float = COST_PER_LLM_CALL_USD,
    ) -> None:
        self._people = people
        self._reader = reader
        self._cost_per_call = cost_per_call_usd

    def execute(
        self,
        *,
        cycle_id: str | None = None,
        limit: int = DEFAULT_LIMIT,
        max_cost_usd: float = DEFAULT_MAX_COST_USD,
        dry_run: bool = False,
    ) -> GenerateManagerReadingResult:
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        if not float(max_cost_usd) > 0:
            raise ValueError("teto de custo deve ser maior que zero")
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "generate_manager_reading", ciclo_id=cycle_id, limite=limit, teto_custo_usd=max_cost_usd,
                   dry_run=dry_run) as fim:
            version = self._reader.manager_reading_version()
            log_event(logger, "generate_manager_reading.versao", reading_version=version)
            pending = self._people.list_pending_manager_readings(
                reading_version=version, cycle_id=cycle_id, limit=int(limit)
            )
            listed = tuple(c.conversation_id for c in pending.conversations)
            log_event(logger, "generate_manager_reading.pendentes", total=pending.total, listadas=len(listed),
                      conversas=listed)
            if dry_run:
                fim.update(pendentes=pending.total, listadas=len(listed))
                return GenerateManagerReadingResult(version, pending.total, listed, dry_run=True)

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            with_facet_errors: list[str] = []
            not_reached: list[str] = []
            rows_by_state: dict[str, int] = {}
            excerpts_by_scope: dict[str, int] = {}
            calls = 0
            for conversation in pending.conversations:
                if calls * self._cost_per_call >= max_cost_usd:
                    not_reached.append(conversation.conversation_id)
                    continue
                outcome, conversation_calls, estados, escopos = self._process(conversation, version)
                calls += conversation_calls
                buckets[outcome].append(conversation.conversation_id)
                if outcome in ("created", "replaced", "unchanged"):
                    for k, v in estados.items():
                        rows_by_state[k] = rows_by_state.get(k, 0) + v
                    for k, v in escopos.items():
                        excerpts_by_scope[k] = excerpts_by_scope.get(k, 0) + v
                    if estados.get("erro"):
                        with_facet_errors.append(conversation.conversation_id)
            cost = round(calls * self._cost_per_call, 2)
            if not_reached:
                log_event(logger, "generate_manager_reading.teto_custo", logging.WARNING, teto_custo_usd=max_cost_usd,
                          custo_estimado_usd=cost, nao_iniciadas=len(not_reached))
            result = GenerateManagerReadingResult(
                reading_version=version, pending_total=pending.total, listed=listed,
                created=tuple(buckets["created"]), replaced=tuple(buckets["replaced"]),
                unchanged=tuple(buckets["unchanged"]), conflicts=tuple(buckets["conflict"]),
                skipped=tuple(buckets["skipped"]), errors=tuple(buckets["error"]),
                with_facet_errors=tuple(with_facet_errors), not_reached=tuple(not_reached),
                rows_by_state=rows_by_state, excerpts_by_scope=excerpts_by_scope,
                llm_calls=calls, estimated_cost_usd=cost,
            )
            fim.update(pendentes=pending.total, listadas=len(listed), processadas=len(result.processed),
                       sem_mudanca=len(result.unchanged), conflitos=len(result.conflicts),
                       ignoradas=len(result.skipped), erros=len(result.errors),
                       com_facetas_em_erro=len(result.with_facet_errors), nao_iniciadas=len(result.not_reached),
                       linhas_por_estado=rows_by_state, trechos_por_escopo=excerpts_by_scope,
                       chamadas_llm=calls, custo_estimado_usd=cost)
            started = len(listed) - len(not_reached)
            if result.errors and len(result.errors) == started:
                raise UpstreamError("manager_reading", f"todas as {started} conversas falharam")
            return result

    def _process(
        self, conversation: PendingConversation, version: str
    ) -> tuple[str, int, dict[str, int], dict[str, int]]:
        """Devolve (resultado, chamadas ao LLM estimadas, linhas por estado, trechos por escopo)."""
        conversation_id = conversation.conversation_id
        calls = 0
        try:
            entrada = self._people.get_manager_reading_input(conversation_id)
            if entrada.body is None:
                log_event(logger, "generate_manager_reading.conversa", logging.WARNING, conversa_id=conversation_id,
                          acao="ignorada", motivo=entrada.reason)
                return "skipped", 0, {}, {}
            digest = str(entrada.body.get("inputDigest") or "")
            if not digest:
                raise UpstreamError("people", "entrada sem inputDigest")
            try:
                saida = self._reader.manager_reading(entrada.body)
            except UpstreamError:
                # Sem resposta não há como saber o que foi gasto: conta uma chamada (o erro segue para baixo).
                calls = 1
                raise
            calls = _llm_calls(saida)
            if str(saida.get("conversationId") or "") != str(conversation_id):
                raise UpstreamError("ia", "resposta de outra conversa")
            if str(saida.get("inputDigest") or "") != digest:
                raise UpstreamError("ia", "resposta com outro inputDigest")
            if not str(saida.get("readingVersion") or ""):
                raise UpstreamError("ia", "resposta sem readingVersion")
            rows = [r for r in saida.get("rows") or [] if isinstance(r, dict) and r.get("facetId")]
            estados: dict[str, int] = {}
            escopos: dict[str, int] = {}
            for r in rows:
                estado = str(r.get("estado") or "")
                if estado not in READING_STATES:
                    raise UpstreamError("ia", f"estado desconhecido na leitura: {estado[:40]}")
                estados[estado] = estados.get(estado, 0) + 1
                for t in r.get("excerpts") or []:
                    if isinstance(t, dict):
                        escopo = str(t.get("scope") or "")
                        escopos[escopo] = escopos.get(escopo, 0) + 1
            # Corpo do PUT = a saída da IA (`ManagerReadingOutput`), sem mudança.
            gravacao = self._people.save_manager_reading(conversation_id, saida)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_manager_reading.conversa", logging.ERROR, conversa_id=conversation_id,
                      acao="erro", servico=exc.service, status=exc.status, erro=type(exc).__name__,
                      chamadas_llm=calls)
            return "error", calls, {}, {}
        if gravacao.action == "conflict":
            log_event(logger, "generate_manager_reading.conversa", logging.WARNING, conversa_id=conversation_id,
                      acao="conflito", motivo="input_changed", chamadas_llm=calls)
            return "conflict", calls, {}, {}
        if gravacao.action == "not_eligible":
            log_event(logger, "generate_manager_reading.conversa", logging.WARNING, conversa_id=conversation_id,
                      acao="ignorada", motivo="not_eligible", chamadas_llm=calls)
            return "skipped", calls, {}, {}
        log_event(logger, "generate_manager_reading.conversa", conversa_id=conversation_id, acao=gravacao.action,
                  facetas=len(rows), linhas_por_estado=estados, trechos_por_escopo=escopos, linhas=gravacao.rows,
                  chamadas_llm=calls)
        return gravacao.action, calls, estados, escopos
