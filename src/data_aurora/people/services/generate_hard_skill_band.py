"""Caso de uso: tempo 2 da hard skill por faixa — a faixa de cada pessoa × hard skill (passo `faixa_hard`; contratos
ia-aurora `docs/contracts/hard-skill-band-internal.md` e people-aurora `docs/contrato-resultados-v4.md` §5).

1. lê na IA a versão da faixa (`bandVersion`) e a da referência (`referenceVersion`, que o People usa para saber se a
   referência da hard skill está atual);
2. lista no People as pessoas × hard skill com linha `hard_conhecimento:<id>` da etapa 1 e referência atual, sem
   faixa ou com faixa de outra versão ou entrada (as que esperam a referência só são contadas: `waitingReference`);
3. por item: entrada no People → IA (invocação direta `ia.hard_skill.band`, ou HTTP; sem busca) → PUT no People.

Roda depois da etapa 1 (precisa da linha da hard skill) e antes da Análise da Aurora (a entrada da análise leva as
hard skills do resultado oficial). Entrada 404/409: pula. Resposta `failed` da IA: é gravada com o motivo e só volta
com `retry_failed`. PUT 409 `input_changed`: conflito, volta na próxima. Chamada que falha: o item fica com erro e nada
é gravado. Param a execução a chave recusada (401/403) e o caso em que todos os iniciados falharam.

Custo: `COST_PER_BAND_USD` por pessoa × hard skill é estimativa, **nunca medida**. Pessoa sem resposta à pergunta da
hard skill não chama o modelo (a IA informa `consumption.attempts = 0`). Nunca registra texto: só ids, contagens,
faixas (códigos) e custo.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.hard_skill import (
    HARD_SKILL_STATUSES,
    GenerateHardSkillResult,
    HardSkillIaPort,
    HardSkillPeoplePort,
    PendingHardSkillBand,
)
from data_aurora.people.services.generate_hard_skill_reference import hard_skill_summary, llm_calls_of
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 50
DEFAULT_MAX_COST_USD = 5.0
# Estimativa, nunca medida: uma chamada curta ao Sonnet sem busca (referência + resposta da pessoa).
COST_PER_BAND_USD = 0.02
BANDS = ("with_support", "autonomous", "advanced")
_AUTH_STATUSES = (401, 403)
_BUCKETS = ("ready", "failed", "conflict", "skipped", "error")


class GenerateHardSkillBand:
    def __init__(
        self, people: HardSkillPeoplePort, ia: HardSkillIaPort, *, cost_per_band_usd: float = COST_PER_BAND_USD
    ) -> None:
        self._people = people
        self._ia = ia
        self._cost = cost_per_band_usd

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
        with etapa(logger, "generate_hard_skill_band", ciclo_id=cycle_id, limite=limit, teto_custo_usd=max_cost_usd,
                   dry_run=dry_run, refazer_falhas=retry_failed) as fim:
            band_version = self._ia.hard_skill_band_version()
            reference_version = self._ia.hard_skill_reference_version().reference_version
            log_event(logger, "generate_hard_skill_band.versao", band_version=band_version.band_version,
                      reference_version=reference_version, modelo=band_version.model)
            pending = self._people.list_pending_hard_skill_bands(
                band_version=band_version.band_version, reference_version=reference_version, cycle_id=cycle_id,
                limit=int(limit), retry_failed=retry_failed)
            listed = tuple(i.key for i in pending.items)
            log_event(logger, "generate_hard_skill_band.pendentes", total=pending.total, listadas=len(listed),
                      esperando_referencia=pending.waiting_reference, itens=listed)
            if dry_run:
                previsto = round(len(listed) * self._cost, 2)
                fim.update(pendentes=pending.total, listadas=len(listed),
                           esperando_referencia=pending.waiting_reference, custo_previsto_usd=previsto)
                return GenerateHardSkillResult(band_version.band_version, pending.total, listed,
                                               waiting_reference=pending.waiting_reference,
                                               projected_cost_usd=previsto, dry_run=True, retry_failed=retry_failed)

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            not_reached: list[str] = []
            motivos: dict[str, int] = {}
            faixas: dict[str, int] = {}
            calls = 0
            for item in pending.items:
                if calls * self._cost >= max_cost_usd:
                    not_reached.append(item.key)
                    continue
                outcome, item_calls, motivo, faixa = self._process(
                    item, band_version.band_version, reference_version)
                calls += item_calls
                buckets[outcome].append(item.key)
                if outcome == "failed":
                    motivos[motivo] = motivos.get(motivo, 0) + 1
                if outcome == "ready":
                    faixas[faixa] = faixas.get(faixa, 0) + 1
            cost = round(calls * self._cost, 2)
            if not_reached:
                log_event(logger, "generate_hard_skill_band.teto_custo", logging.WARNING, teto_custo_usd=max_cost_usd,
                          custo_estimado_usd=cost, nao_iniciadas=len(not_reached))
            result = GenerateHardSkillResult(
                version=band_version.band_version, pending_total=pending.total, listed=listed,
                ready=tuple(buckets["ready"]), failed=tuple(buckets["failed"]),
                conflicts=tuple(buckets["conflict"]), skipped=tuple(buckets["skipped"]),
                errors=tuple(buckets["error"]), not_reached=tuple(not_reached), failure_reasons=motivos,
                bands=faixas, waiting_reference=pending.waiting_reference, llm_calls=calls,
                estimated_cost_usd=cost, retry_failed=retry_failed)
            fim.update(pendentes=pending.total, listadas=len(listed), prontas=len(result.ready),
                       falhas_gravadas=len(result.failed), motivos_de_falha=motivos, faixas=faixas,
                       conflitos=len(result.conflicts), ignoradas=len(result.skipped), erros=len(result.errors),
                       nao_iniciadas=len(not_reached), esperando_referencia=pending.waiting_reference,
                       chamadas_ia=calls, custo_estimado_usd=cost)
            started = len(listed) - len(not_reached)
            if result.errors and len(result.errors) == started:
                raise UpstreamError("hard_skill_band", f"todos os {started} itens falharam")
            return result

    def _process(
        self, item: PendingHardSkillBand, band_version: str, reference_version: str
    ) -> tuple[str, int, str, str]:
        """Devolve (resultado, chamadas ao modelo, motivo da falha gravada, faixa gravada ou `none`)."""
        calls = 0
        try:
            entrada = self._people.get_hard_skill_band_input(
                item, band_version=band_version, reference_version=reference_version)
            if entrada.body is None:
                log_event(logger, "generate_hard_skill_band.item", logging.WARNING, item=item.key, acao="ignorado",
                          motivo=entrada.reason)
                return "skipped", 0, "", ""
            digest = str(entrada.body.get("inputDigest") or "")
            if not digest:
                raise UpstreamError("people", "entrada sem inputDigest")
            calls = 1
            saida = self._ia.hard_skill_band(entrada.body)
            calls = llm_calls_of(saida)
            status = str(saida.get("status") or "")
            if status not in HARD_SKILL_STATUSES:
                raise UpstreamError("ia", f"status desconhecido na faixa: {status[:40]}")
            if str(saida.get("conversationId") or item.conversation_id) != item.conversation_id:
                raise UpstreamError("ia", "resposta de outra conversa")
            if str(saida.get("competencyId") or item.competency_id) != item.competency_id:
                raise UpstreamError("ia", "resposta de outra hard skill")
            if str(saida.get("bandVersion") or band_version) != band_version:
                raise UpstreamError("ia", "resposta com outra bandVersion")
            if status == "ready" and str(saida.get("inputDigest") or "") != digest:
                raise UpstreamError("ia", "resposta com outro inputDigest")
            faixa = saida.get("faixaIndicativa")
            if status == "ready" and faixa is not None and faixa not in BANDS:
                raise UpstreamError("ia", "faixa desconhecida")
            motivo = str(saida.get("failureReason") or "")[:60] if status == "failed" else ""
            gravacao = self._people.save_hard_skill_band(item, {**saida, "inputDigest": digest})
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_hard_skill_band.item", logging.ERROR, item=item.key, acao="erro",
                      servico=exc.service, status=exc.status, erro=type(exc).__name__, chamadas_ia=calls)
            return "error", calls, "", ""
        if gravacao.action != "saved":
            log_event(logger, "generate_hard_skill_band.item", logging.WARNING, item=item.key, acao=gravacao.action,
                      chamadas_ia=calls)
            return ("conflict" if gravacao.action == "conflict" else "skipped"), calls, "", ""
        rotulo = str(faixa) if faixa else "none"
        log_event(logger, "generate_hard_skill_band.item", item=item.key, acao=status, motivo=motivo or None,
                  faixa=rotulo if status == "ready" else None,
                  trechos=len(saida.get("trechos") or []) if isinstance(saida.get("trechos"), list) else 0,
                  chamadas_ia=calls)
        return status, calls, motivo, rotulo


def hard_skill_band_summary(result: GenerateHardSkillResult, cycle_id: str | None, max_cost_usd: float) -> dict:
    return hard_skill_summary("hard_skill_band", result, cycle_id, max_cost_usd)
