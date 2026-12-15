"""Caso de uso: tempo 1 da hard skill por faixa — a referência de cada hard skill do perfil-alvo (passo
`referencia_hard`; contratos ia-aurora `docs/contracts/hard-skill-band-internal.md` e people-aurora
`docs/contrato-resultados-v4.md` §5).

1. lê a versão da referência na IA (`referenceVersion`; muda com prompt, modelo e configuração de busca);
2. lista no People as hard skills de perfis-alvo de ciclos com a coleta encerrada sem referência atual;
3. por hard skill: entrada no People → IA (invocação direta `ia.hard_skill.reference`, ou HTTP) → PUT no People.

Uma chamada por hard skill, não por pessoa: a pergunta é a mesma para todo o perfil, então a busca na internet (só
para conhecimento público, até 5 buscas por chamada) é feita uma vez e reaproveitada pelo tempo 2. Conhecimento
interno da empresa sai sem busca, marcado "sem fonte pública"; provedor sem busca (Bedrock) também, nunca como erro.

Entrada 404/409: pula (a hard skill continua pendente). Resposta `failed` da IA: é gravada (com o motivo), e o People
não a devolve de novo com a mesma entrada, salvo `retry_failed`. PUT 409 `input_changed`: conflito, volta na próxima.
Chamada que falha: a hard skill fica com erro e nada é gravado. Param a execução a chave recusada (401/403) e o caso
em que todas as iniciadas falharam.

Custo: `COST_PER_REFERENCE_USD` por hard skill é estimativa, **nunca medida**. Quando a soma estimada passa do teto,
nenhuma referência nova é começada. Nunca registra texto (referência, descrição, pergunta): só ids, contagens, códigos
e custo.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.hard_skill import (
    HARD_SKILL_STATUSES,
    GenerateHardSkillResult,
    HardSkillIaPort,
    HardSkillPeoplePort,
    PendingHardSkillReference,
)
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 50
DEFAULT_MAX_COST_USD = 5.0
# Estimativa, nunca medida: uma chamada ao Sonnet (entrada e saída curtas) com até 5 buscas na internet, a US$ 10 por
# mil buscas (US$ 0,05) mais os tokens dos resultados de busca lidos pelo modelo.
COST_PER_REFERENCE_USD = 0.10
_AUTH_STATUSES = (401, 403)
_BUCKETS = ("ready", "failed", "conflict", "skipped", "error")


def llm_calls_of(saida: dict) -> int:
    """Chamadas ao modelo: `consumption.attempts` quando a IA informa, senão uma."""
    consumo = saida.get("consumption")
    if isinstance(consumo, dict) and isinstance(consumo.get("attempts"), int) and not isinstance(
            consumo.get("attempts"), bool):
        return max(0, consumo["attempts"])
    return 1


def _int(valor) -> int:
    return valor if isinstance(valor, int) and not isinstance(valor, bool) and valor > 0 else 0


class GenerateHardSkillReference:
    def __init__(
        self, people: HardSkillPeoplePort, ia: HardSkillIaPort, *,
        cost_per_reference_usd: float = COST_PER_REFERENCE_USD,
    ) -> None:
        self._people = people
        self._ia = ia
        self._cost = cost_per_reference_usd

    def execute(
        self,
        *,
        cycle_id: str | None = None,
        limit: int = DEFAULT_LIMIT,
        max_cost_usd: float = DEFAULT_MAX_COST_USD,
        dry_run: bool = False,
        retry_failed: bool = False,
    ) -> GenerateHardSkillResult:
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        if not float(max_cost_usd) > 0:
            raise ValueError("teto de custo deve ser maior que zero")
        cycle_id = (cycle_id or "").strip() or None
        retry_failed = bool(retry_failed)
        with etapa(logger, "generate_hard_skill_reference", ciclo_id=cycle_id, limite=limit,
                   teto_custo_usd=max_cost_usd, dry_run=dry_run, refazer_falhas=retry_failed) as fim:
            version = self._ia.hard_skill_reference_version()
            log_event(logger, "generate_hard_skill_reference.versao", reference_version=version.reference_version,
                      modelo=version.model, busca=version.web_search)
            pending = self._people.list_pending_hard_skill_references(
                reference_version=version.reference_version, cycle_id=cycle_id, limit=int(limit),
                retry_failed=retry_failed)
            listed = tuple(r.key for r in pending.references)
            log_event(logger, "generate_hard_skill_reference.pendentes", total=pending.total, listadas=len(listed),
                      referencias=listed)
            if dry_run:
                previsto = round(len(listed) * self._cost, 2)
                fim.update(pendentes=pending.total, listadas=len(listed), custo_previsto_usd=previsto)
                return GenerateHardSkillResult(version.reference_version, pending.total, listed,
                                               projected_cost_usd=previsto, dry_run=True, retry_failed=retry_failed)

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            not_reached: list[str] = []
            motivos: dict[str, int] = {}
            calls = searches = sem_fonte = 0
            for ref in pending.references:
                if calls * self._cost >= max_cost_usd:
                    not_reached.append(ref.key)
                    continue
                outcome, ref_calls, motivo, saida = self._process(ref, version.reference_version)
                calls += ref_calls
                buckets[outcome].append(ref.key)
                if outcome == "failed":
                    motivos[motivo] = motivos.get(motivo, 0) + 1
                if saida:
                    searches += _int(saida.get("searches"))
                    sem_fonte += int(outcome == "ready" and bool(saida.get("noPublicSource")))
            cost = round(calls * self._cost, 2)
            if not_reached:
                log_event(logger, "generate_hard_skill_reference.teto_custo", logging.WARNING,
                          teto_custo_usd=max_cost_usd, custo_estimado_usd=cost, nao_iniciadas=len(not_reached))
            result = GenerateHardSkillResult(
                version=version.reference_version, pending_total=pending.total, listed=listed,
                ready=tuple(buckets["ready"]), failed=tuple(buckets["failed"]),
                conflicts=tuple(buckets["conflict"]), skipped=tuple(buckets["skipped"]),
                errors=tuple(buckets["error"]), not_reached=tuple(not_reached), failure_reasons=motivos,
                searches=searches, no_public_source=sem_fonte, llm_calls=calls, estimated_cost_usd=cost,
                retry_failed=retry_failed)
            fim.update(pendentes=pending.total, listadas=len(listed), prontas=len(result.ready),
                       falhas_gravadas=len(result.failed), motivos_de_falha=motivos,
                       conflitos=len(result.conflicts), ignoradas=len(result.skipped), erros=len(result.errors),
                       nao_iniciadas=len(not_reached), buscas=searches, sem_fonte_publica=sem_fonte,
                       chamadas_ia=calls, custo_estimado_usd=cost)
            started = len(listed) - len(not_reached)
            if result.errors and len(result.errors) == started:
                raise UpstreamError("hard_skill_reference", f"todas as {started} referências falharam")
            return result

    def _process(self, ref: PendingHardSkillReference, version: str) -> tuple[str, int, str, dict]:
        """Devolve (resultado, chamadas ao modelo, motivo da falha gravada, saída da IA)."""
        calls = 0
        try:
            entrada = self._people.get_hard_skill_reference_input(ref)
            if entrada.body is None:
                log_event(logger, "generate_hard_skill_reference.item", logging.WARNING, referencia=ref.key,
                          acao="ignorada", motivo=entrada.reason)
                return "skipped", 0, "", {}
            digest = str(entrada.body.get("inputDigest") or "")
            if not digest:
                raise UpstreamError("people", "entrada sem inputDigest")
            # Sem resposta não há como saber o que foi gasto: a chamada conta mesmo quando falha.
            calls = 1
            saida = self._ia.hard_skill_reference(entrada.body)
            calls = llm_calls_of(saida)
            status = str(saida.get("status") or "")
            if status not in HARD_SKILL_STATUSES:
                raise UpstreamError("ia", f"status desconhecido na referência: {status[:40]}")
            if str(saida.get("competencyId") or ref.competency_id) != ref.competency_id:
                raise UpstreamError("ia", "resposta de outra hard skill")
            if str(saida.get("targetProfileVersionId") or ref.target_profile_version_id) != \
                    ref.target_profile_version_id:
                raise UpstreamError("ia", "resposta de outra versão do perfil-alvo")
            if str(saida.get("referenceVersion") or version) != version:
                raise UpstreamError("ia", "resposta com outra referenceVersion")
            if status == "ready" and str(saida.get("inputDigest") or "") != digest:
                raise UpstreamError("ia", "resposta com outro inputDigest")
            motivo = str(saida.get("failureReason") or "")[:60] if status == "failed" else ""
            # Sempre a impressão digital lida no People (também no `failed`): é ela que diz se a entrada mudou.
            gravacao = self._people.save_hard_skill_reference(ref, {**saida, "inputDigest": digest})
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_hard_skill_reference.item", logging.ERROR, referencia=ref.key, acao="erro",
                      servico=exc.service, status=exc.status, erro=type(exc).__name__, chamadas_ia=calls)
            return "error", calls, "", {}
        if gravacao.action != "saved":
            log_event(logger, "generate_hard_skill_reference.item", logging.WARNING, referencia=ref.key,
                      acao=gravacao.action, chamadas_ia=calls)
            return ("conflict" if gravacao.action == "conflict" else "skipped"), calls, "", saida
        log_event(logger, "generate_hard_skill_reference.item", referencia=ref.key, acao=status,
                  motivo=motivo or None, conhecimento=saida.get("knowledge"),
                  sem_fonte_publica=bool(saida.get("noPublicSource")),
                  motivo_sem_fonte=saida.get("noPublicSourceReason"),
                  fontes=len(saida.get("sources") or []) if isinstance(saida.get("sources"), list) else 0,
                  buscas=_int(saida.get("searches")), chamadas_ia=calls)
        return status, calls, motivo, saida


def hard_skill_summary(step: str, result: GenerateHardSkillResult, cycle_id: str | None, max_cost_usd: float) -> dict:
    """Resumo comum dos dois tempos para o script local, o XCom e o e-mail: só contagens, códigos e custo."""
    return {
        "step": step,
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "budget_exhausted": False,
        "version": result.version,
        "retry_failed": result.retry_failed,
        "pending_total": result.pending_total,
        "listed": list(result.listed),
        "ready": len(result.ready),
        "failed": len(result.failed),
        "failure_reasons": dict(result.failure_reasons),
        "conflicts": list(result.conflicts),
        "skipped": list(result.skipped),
        "errors": list(result.errors),
        "not_reached": list(result.not_reached),
        "bands": dict(result.bands),
        "searches": result.searches,
        "no_public_source": result.no_public_source,
        "waiting_reference": result.waiting_reference,
        "llm_calls": result.llm_calls,
        "estimated_cost_usd": result.estimated_cost_usd,
        "projected_cost_usd": result.projected_cost_usd,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
    }


def hard_skill_reference_summary(result: GenerateHardSkillResult, cycle_id: str | None, max_cost_usd: float) -> dict:
    return hard_skill_summary("hard_skill_reference", result, cycle_id, max_cost_usd)
