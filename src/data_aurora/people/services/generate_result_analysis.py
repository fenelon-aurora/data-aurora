"""Caso de uso: gera a Análise da Aurora por pessoa (`docs/plan-resultados-v4.md`, D-05; contrato
`people-aurora/docs/contrato-resultados-v4.md` §3.3 a §3.5).

Faz parte da mesma geração em segundo plano da nota: notas e análises são geradas quando o período de coleta do ciclo
fecha (que é também a liberação dos resultados). Não é um passo sob demanda.

0. com um ciclo informado, pede ao People para enfileirar (`POST .../result-analyses/enqueue`) toda pessoa do ciclo
   sem análise por pessoa ou com análise de outra impressão digital (ninguém precisa abrir a tela);
1. lê a fila de pedidos pendentes no People (a tela de resultado individual também grava o pedido como `pending`);
2. filtra aqui por ciclo e por pessoas (a rota da fila só aceita `limit`) e aplica o limite da execução;
3. por pedido: entrada no People → IA (invocação direta `ia.result.analysis`, ou HTTP) → um PUT no People com o
   `ResultAnalysis` devolvido (`ready`, ou `failed` com `failureReason`).

O escopo do PUT (`view`, `userId`, `userIds`, `targetLevel`) é o do pedido, não o da resposta: a IA devolve
`targetLevel` nulo, e com outro escopo o People gravaria outra linha e o pedido continuaria pendente.

O enfileiramento escreve no People, então não é chamado em `dry_run` (a contagem reflete só o que já está na fila),
nem sem ciclo: o People não tem rota que liste ciclos e os resumos das etapas da nota não trazem o ciclo das
conversas, então sem `cycle_id` a execução só consome a fila que já existe. Rota ainda não publicada (404/405/501) ou
erro ao enfileirar: aviso no log e a execução segue com a fila que há. `enqueue.status` no resumo diz qual foi o caso.

Entrada não elegível (404 sem ciclo, perfil-alvo, participação ou resultado oficial; 501 visão sem entrada; 409) e
visão que não é `por_pessoa`: o pedido é ignorado e contado, sem chamar a IA; continua pendente no People. Chamada
que falha (IA ou People): o pedido fica com erro, nada é gravado e ele volta na próxima execução. Um pedido com erro
não para os outros. Param a execução a chave recusada (401/403) e o caso em que todos os pedidos iniciados falharam.

Custo: `COST_PER_ANALYSIS_USD` por pessoa é estimativa medida por consumo em dev (15/12/2026), com preço não
conferido (a IA faz até duas tentativas por análise e não devolve o consumo na resposta; ver a constante).
Quando a soma estimada passa do teto, nenhum pedido novo
é começado. Nunca registra texto de análise, de evidência, nome ou e-mail: só ids, contagens, estados e custo.
"""
from __future__ import annotations

import logging
from collections.abc import Iterable

from data_aurora.people.domain.entities import (
    ENQUEUE_DONE,
    ENQUEUE_FAILED,
    ENQUEUE_SKIPPED_DRY_RUN,
    ENQUEUE_SKIPPED_NO_CYCLE,
    RESULT_ANALYSIS_STATUSES,
    RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO,
    RESULT_ANALYSIS_VIEW_POR_PESSOA,
    EnqueueResultAnalysesResult,
    GenerateResultAnalysisResult,
    PendingResultAnalysis,
)
from data_aurora.people.domain.ports import ResultAnalysisPeoplePort, ResultAnalystPort
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 50
DEFAULT_MAX_COST_USD = 10.0
# Por análise de uma pessoa (I-12). Estimativa medida por consumo, preço não conferido. Medido em dev em 15/12/2026:
# ~40 mil tokens de entrada por chamada (parte em cache de prompt), 4,6 mil a 6 mil+ de saída, até duas tentativas por
# análise; três pessoas custaram quatro chamadas (~1,33 por pessoa). O ia-aurora não tem tabela de preço do
# claude-sonnet-5-5 (só o preço da leitura de cache, US$ 0,30/M, em `docs/plan-pa2-qualidade-selecao.md`); US$ 0,30
# é a estimativa do coordenador e é coerente com o consumo. Era 0,15 (estimativa do plano, nunca medida).
COST_PER_ANALYSIS_USD = 0.30
# Minha Evolução (contrato EVOL), por pessoa: estimativa, **nunca medida**. Entrada menor que a de Por pessoa (sem
# números nem perfil inteiro), saída proporcional ao número de facetas, até duas tentativas.
COST_PER_EVOLUTION_USD = 0.20
# A fila do People devolve no máximo 500 pedidos, os mais antigos primeiro, e não filtra: lê-se o máximo e filtra-se
# aqui. Com mais de 500 pendentes, os pedidos além disso não são vistos nesta execução (`queue_truncated`).
QUEUE_READ_LIMIT = 500
_AUTH_STATUSES = (401, 403)
_BUCKETS = ("ready", "failed", "skipped", "error")


def _clean_ids(user_ids: Iterable[str] | None) -> frozenset[str]:
    return frozenset(str(u).strip() for u in (user_ids or ()) if str(u).strip())


class GenerateResultAnalysis:
    def __init__(
        self,
        people: ResultAnalysisPeoplePort,
        analyst: ResultAnalystPort,
        *,
        cost_per_analysis_usd: float = COST_PER_ANALYSIS_USD,
        views: tuple[str, ...] = (RESULT_ANALYSIS_VIEW_POR_PESSOA,),
    ) -> None:
        self._people = people
        self._analyst = analyst
        self._cost_per_analysis = cost_per_analysis_usd
        # Visões que esta instância gera. A padrão (por pessoa) segue como antes e só deixa de listar a Minha
        # Evolução, que tem passo próprio; a instância da Minha Evolução lista só a visão dela.
        self._views = tuple(views)
        self._default = self._views == (RESULT_ANALYSIS_VIEW_POR_PESSOA,)

    def _listavel(self, pedido: PendingResultAnalysis) -> bool:
        if self._default:
            return pedido.view != RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO
        return pedido.view in self._views

    def execute(
        self,
        *,
        cycle_id: str | None = None,
        user_ids: Iterable[str] | None = None,
        limit: int = DEFAULT_LIMIT,
        max_cost_usd: float = DEFAULT_MAX_COST_USD,
        dry_run: bool = False,
        retry_failed: bool = False,
    ) -> GenerateResultAnalysisResult:
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        if not float(max_cost_usd) > 0:
            raise ValueError("teto de custo deve ser maior que zero")
        cycle_id = (cycle_id or "").strip() or None
        pessoas = _clean_ids(user_ids)
        with etapa(logger, "generate_result_analysis", ciclo_id=cycle_id, pessoas_filtradas=len(pessoas),
                   limite=limit, teto_custo_usd=max_cost_usd, dry_run=dry_run) as fim:
            retry_failed = bool(retry_failed)
            enfileiramento = self._enqueue(cycle_id, pessoas, dry_run, retry_failed)
            fila = self._people.list_pending_result_analyses(limit=QUEUE_READ_LIMIT)
            truncada = len(fila) >= QUEUE_READ_LIMIT
            do_escopo = [
                p for p in fila
                if (cycle_id is None or p.cycle_id == cycle_id) and (not pessoas or p.user_id in pessoas)
                and self._listavel(p)
            ]
            pedidos = do_escopo[: int(limit)]
            listed = tuple(p.key for p in pedidos)
            log_event(logger, "generate_result_analysis.pendentes", total=len(fila), fila_truncada=truncada,
                      no_escopo=len(do_escopo), listadas=len(listed), pedidos=listed)
            if truncada:
                log_event(logger, "generate_result_analysis.fila_truncada", logging.WARNING, lidos=len(fila))
            sem_entrada = tuple(p.key for p in pedidos if p.view not in self._views)
            if dry_run:
                previsto = round((len(listed) - len(sem_entrada)) * self._cost_per_analysis, 2)
                fim.update(pendentes=len(fila), listadas=len(listed), ignoradas=len(sem_entrada),
                           custo_previsto_usd=previsto, enfileiramento=enfileiramento.status)
                return GenerateResultAnalysisResult(len(fila), truncada, listed, skipped=sem_entrada,
                                                    projected_cost_usd=previsto, dry_run=True,
                                                    enqueue=enfileiramento, retry_failed=retry_failed,
                                                    views=self._views, by_view=_por_visao(pedidos, {}))

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            not_reached: list[str] = []
            stale: list[str] = []
            motivos: dict[str, int] = {}
            calls = 0
            desfecho: dict[str, str] = {}
            for pedido in pedidos:
                if calls * self._cost_per_analysis >= max_cost_usd:
                    not_reached.append(pedido.key)
                    desfecho[pedido.key] = "not_reached"
                    continue
                outcome, pedido_calls, motivo, vencida = self._process(pedido)
                calls += pedido_calls
                buckets[outcome].append(pedido.key)
                desfecho[pedido.key] = outcome
                if outcome == "failed":
                    motivos[motivo] = motivos.get(motivo, 0) + 1
                if vencida:
                    stale.append(pedido.key)
            cost = round(calls * self._cost_per_analysis, 2)
            if not_reached:
                log_event(logger, "generate_result_analysis.teto_custo", logging.WARNING, teto_custo_usd=max_cost_usd,
                          custo_estimado_usd=cost, nao_iniciadas=len(not_reached))
            result = GenerateResultAnalysisResult(
                pending_total=len(fila), queue_truncated=truncada, listed=listed,
                ready=tuple(buckets["ready"]), failed=tuple(buckets["failed"]), skipped=tuple(buckets["skipped"]),
                errors=tuple(buckets["error"]), not_reached=tuple(not_reached), stale=tuple(stale),
                failure_reasons=motivos, llm_calls=calls, estimated_cost_usd=cost, enqueue=enfileiramento,
                retry_failed=retry_failed, views=self._views, by_view=_por_visao(pedidos, desfecho),
            )
            fim.update(enfileiramento=enfileiramento.status, enfileiradas=enfileiramento.enqueued,
                       pendentes=len(fila), listadas=len(listed), geradas=len(result.ready),
                       falhas_gravadas=len(result.failed), motivos_de_falha=motivos, ignoradas=len(result.skipped),
                       erros=len(result.errors), nao_iniciadas=len(result.not_reached), vencidas=len(result.stale),
                       chamadas_ia=calls, custo_estimado_usd=cost)
            started = len(listed) - len(not_reached) - len(result.skipped)
            if result.errors and len(result.errors) == started:
                raise UpstreamError("result_analysis", f"todos os {started} pedidos falharam")
            return result

    def _enqueue(
        self, cycle_id: str | None, pessoas: frozenset[str], dry_run: bool, retry_failed: bool = False
    ) -> EnqueueResultAnalysesResult:
        """Enfileira as análises ausentes ou vencidas do ciclo (e as `failed`, com `retry_failed`). Nunca derruba a
        execução, salvo chave recusada."""
        if dry_run:
            # Enfileirar escreve no People: em `dry_run` a contagem é só do que já está na fila.
            log_event(logger, "generate_result_analysis.enfileirar", situacao=ENQUEUE_SKIPPED_DRY_RUN)
            return EnqueueResultAnalysesResult(ENQUEUE_SKIPPED_DRY_RUN)
        if cycle_id is None:
            log_event(logger, "generate_result_analysis.enfileirar", logging.WARNING,
                      situacao=ENQUEUE_SKIPPED_NO_CYCLE)
            return EnqueueResultAnalysesResult(ENQUEUE_SKIPPED_NO_CYCLE)
        try:
            extra = {} if self._default else {"views": self._views}
            r = self._people.enqueue_result_analyses(cycle_id, user_ids=tuple(sorted(pessoas)),
                                                     retry_failed=retry_failed, **extra)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_result_analysis.enfileirar", logging.WARNING, ciclo_id=cycle_id,
                      situacao=ENQUEUE_FAILED, status=exc.status, erro=type(exc).__name__)
            return EnqueueResultAnalysesResult(ENQUEUE_FAILED)
        log_event(logger, "generate_result_analysis.enfileirar",
                  logging.INFO if r.status == ENQUEUE_DONE else logging.WARNING, ciclo_id=cycle_id,
                  situacao=r.status, refazer_falhas=retry_failed,
                  enfileiradas=r.enqueued, ja_pendentes=r.already_pending,
                  ja_em_dia=r.already_fresh, nao_elegiveis=r.not_eligible, falhas_mantidas=r.failed_kept,
                  total=r.total)
        return r

    def _process(self, pedido: PendingResultAnalysis) -> tuple[str, int, str, bool]:
        """Devolve (resultado, chamadas à IA, motivo da falha gravada, vencida ao gravar)."""
        chave = pedido.key
        if pedido.view not in self._views:
            log_event(logger, "generate_result_analysis.pedido", logging.WARNING, pedido=chave, visao=pedido.view,
                      acao="ignorada", motivo="view_not_implemented")
            return "skipped", 0, "", False
        calls = 0
        try:
            entrada = self._people.get_result_analysis_input(pedido)
            if entrada.body is None:
                log_event(logger, "generate_result_analysis.pedido", logging.WARNING, pedido=chave, acao="ignorada",
                          motivo=entrada.reason)
                return "skipped", 0, "", False
            digest = str(entrada.body.get("inputDigest") or "")
            if not digest:
                raise UpstreamError("people", "entrada sem inputDigest")
            # Sem resposta não há como saber o que foi gasto: a chamada conta mesmo quando falha.
            calls = 1
            saida = self._analyst.result_analysis(entrada.body)
            status = str(saida.get("status") or "")
            if status not in RESULT_ANALYSIS_STATUSES:
                raise UpstreamError("ia", f"status desconhecido na análise: {status[:40]}")
            if str(saida.get("cycleId") or pedido.cycle_id) != pedido.cycle_id:
                raise UpstreamError("ia", "resposta de outro ciclo")
            if str(saida.get("userId") or pedido.user_id) != pedido.user_id:
                raise UpstreamError("ia", "resposta de outra pessoa")
            if status == "ready" and str(saida.get("inputDigest") or "") != digest:
                raise UpstreamError("ia", "resposta com outro inputDigest")
            motivo = str(saida.get("failureReason") or "")[:60] if status == "failed" else ""
            # Corpo do PUT = a saída da IA com o escopo do pedido (a IA devolve `targetLevel` nulo) e sempre com o
            # `inputDigest` da entrada lida no People (nunca calculado aqui), também no `failed`: o People só volta
            # a enfileirar uma análise que falhou quando a impressão digital guardada difere da atual.
            corpo = {
                **saida,
                "view": pedido.view,
                "userId": pedido.user_id or None,
                "userIds": list(pedido.user_ids) or None,
                "targetLevel": pedido.target_level or None,
                "inputDigest": digest,
            }
            gravacao = self._people.save_result_analysis(pedido.cycle_id, corpo)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_result_analysis.pedido", logging.ERROR, pedido=chave, acao="erro",
                      servico=exc.service, status=exc.status, erro=type(exc).__name__, chamadas_ia=calls)
            return "error", calls, "", False
        if gravacao.action != "saved":
            log_event(logger, "generate_result_analysis.pedido", logging.WARNING, pedido=chave, acao="ignorada",
                      motivo=gravacao.action, chamadas_ia=calls)
            return "skipped", calls, "", False
        achados = sum(len(b.get("findings") or []) for b in saida.get("blocks") or [] if isinstance(b, dict))
        log_event(logger, "generate_result_analysis.pedido", pedido=chave, acao=status, motivo=motivo or None,
                  achados=achados, vencida=gravacao.stale, chamadas_ia=calls)
        return status, calls, motivo, gravacao.stale


_DESFECHOS = {"ready": "generated", "failed": "failed", "skipped": "skipped", "error": "errors",
              "not_reached": "not_reached"}


def _por_visao(pedidos: list[PendingResultAnalysis], desfecho: dict[str, str]) -> dict[str, dict[str, int]]:
    """Contagens por visão (só números): listadas e, na execução, o desfecho de cada pedido."""
    saida: dict[str, dict[str, int]] = {}
    for p in pedidos:
        c = saida.setdefault(p.view, {"listed": 0, **{v: 0 for v in _DESFECHOS.values()}})
        c["listed"] += 1
        if p.key in desfecho:
            c[_DESFECHOS[desfecho[p.key]]] += 1
    return saida


def result_analysis_summary(
    result: GenerateResultAnalysisResult, cycle_id: str | None, max_cost_usd: float
) -> dict:
    """Resumo para o script local, o XCom e o e-mail: só contagens, motivos de falha (códigos) e custo."""
    return {
        "step": "result_analysis",
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "budget_exhausted": False,
        # Enfileiramento: `done` = o People marcou as análises ausentes ou vencidas do ciclo antes da leitura da fila.
        # Qualquer outro valor (`queue_only`) = a execução só viu o que já estava na fila.
        "enqueue_status": result.enqueue.status,
        "retry_failed": result.retry_failed,
        "queue_only": result.enqueue.status != ENQUEUE_DONE,
        "enqueued": result.enqueue.enqueued,
        "already_pending": result.enqueue.already_pending,
        "already_fresh": result.enqueue.already_fresh,
        "enqueue_not_eligible": result.enqueue.not_eligible,
        "failed_kept": result.enqueue.failed_kept,
        "enqueue_total": result.enqueue.total,
        "pending_total": result.pending_total,
        "queue_truncated": result.queue_truncated,
        "listed": len(result.listed),
        "skipped": len(result.skipped),
        "generated": len(result.ready),
        "failed": len(result.failed),
        "failure_reasons": dict(result.failure_reasons),
        "errors": len(result.errors),
        "not_reached": len(result.not_reached),
        "stale": len(result.stale),
        "llm_calls": result.llm_calls,
        "estimated_cost_usd": result.estimated_cost_usd,
        "projected_cost_usd": result.projected_cost_usd,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
        # Visões desta execução e contagens por visão (Minha Evolução tem passo próprio, contrato EVOL).
        "views": list(result.views),
        "by_view": {v: dict(c) for v, c in result.by_view.items()},
    }
