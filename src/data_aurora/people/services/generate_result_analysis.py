"""Caso de uso: gera a Análise da Aurora por pessoa (`docs/plan-resultados-v4.md`, D-05; contrato
`people-aurora/docs/contrato-resultados-v4.md` §3.3 a §3.5).

Faz parte da mesma geração em segundo plano da nota: notas e análises são geradas quando o período de coleta do ciclo
fecha (que é também a liberação dos resultados). Não é um passo sob demanda.

0. com um ciclo informado, pergunta à IA a versão atual do prompt (`GET .../result-analysis/version`) e pede ao
   People para enfileirar (`POST .../result-analyses/enqueue`, com `promptVersion`) toda pessoa do ciclo sem análise
   por pessoa, com análise de outra impressão digital ou de outra versão de prompt (ninguém precisa abrir a tela);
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

CICLO: as visões de ciclo (Visão geral, Entre competências e Entre pessoas) passam pelo mesmo caminho, com entrada no
People e análise na IA. Sem filtro de pessoas, o enfileiramento pede também Visão geral e Entre competências do
ciclo (`cycleViews`). Entre pessoas só entra na fila pelo pedido da tela (a combinação de pessoas é escolha do RH) e é
processada aqui como as demais. A fila é processada com as análises por pessoa primeiro e as de ciclo depois (ordem
da geração única: por pessoa, depois os outros textos). A Minha Evolução tem instância e passo próprios
(`evolucao`, EVOL) e não é listada pela instância padrão; visão desconhecida é ignorada e contada. O resumo traz as
contagens por visão (`by_view`).

Modelo de nota (contrato da análise por modelo): cada pedido traz `resultModel` (`b`, o oficial, quando o People não
manda). Ele vai na leitura da entrada e no corpo da gravação, para a análise cair na linha daquele modelo; com `b` o
campo não vai em lugar nenhum e as chamadas ficam como antes. Modelo desconhecido: o pedido é ignorado e contado, sem
chamar a IA (gravá-lo sem o campo escreveria na linha do `b`). O resumo traz as geradas por modelo
(`generated_by_model`).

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
    RESULT_ANALYSIS_CYCLE_VIEWS,
    RESULT_ANALYSIS_STATUSES,
    RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO,
    RESULT_ANALYSIS_VIEW_POR_PESSOA,
    RESULT_MODEL_OFFICIAL,
    RESULT_MODELS,
    EnqueueResultAnalysesResult,
    GenerateResultAnalysisResult,
    PendingResultAnalysis,
)
from data_aurora.people.domain.ports import ResultAnalysisPeoplePort, ResultAnalystPort
from data_aurora.shared.domain.errors import ConfigError, UpstreamError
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
# CICLO: custo estimado por análise de cada visão de ciclo; **nunca medido**. Entrada menor que a da por pessoa (sem
# as evidências de uma pessoa inteira; em Entre pessoas, evidências recortadas na IA), saída de até 4 ou 5 achados.
COST_PER_ANALYSIS_USD_BY_VIEW: dict[str, float] = {
    "visao_geral": 0.10,  # nunca medida
    "entre_competencias": 0.10,  # nunca medida
    "entre_pessoas": 0.12,  # nunca medida
}
# Visões que a IA sabe analisar; as outras são ignoradas e contadas, sem chamar a IA.
VIEWS_WITH_ANALYSIS = (RESULT_ANALYSIS_VIEW_POR_PESSOA, *RESULT_ANALYSIS_CYCLE_VIEWS)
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
        views: tuple[str, ...] = VIEWS_WITH_ANALYSIS,
        cost_per_view_usd: dict[str, float] | None = None,
        shadow_models: tuple[str, ...] = (),
    ) -> None:
        # Modelos de nota em sombra (a, c, d) cujas análises esta instância também enfileira, junto com as do oficial:
        # nada depende de alguém abrir a tela do modelo. Vazio = só o oficial.
        self._shadow_models = tuple(m for m in shadow_models if m in RESULT_MODELS and m != RESULT_MODEL_OFFICIAL)
        self._people = people
        self._analyst = analyst
        self._cost_per_analysis = cost_per_analysis_usd
        # Visões que esta instância gera. A padrão (por pessoa e as de ciclo, CICLO) lista tudo menos a Minha Evolução,
        # que tem passo próprio; a instância da Minha Evolução (EVOL) lista só a visão dela.
        self._views = tuple(views)
        self._default = RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO not in self._views
        self._cost_per_view = dict(COST_PER_ANALYSIS_USD_BY_VIEW if cost_per_view_usd is None else cost_per_view_usd)

    def _listavel(self, pedido: PendingResultAnalysis) -> bool:
        if self._default:
            return pedido.view != RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO
        return pedido.view in self._views

    def _cost(self, view: str) -> float:
        """Custo estimado de uma análise da visão (por pessoa e Minha Evolução: `cost_per_analysis_usd`)."""
        return self._cost_per_view.get(view, self._cost_per_analysis)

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
            enfileiramento, versao = self._enqueue(cycle_id, pessoas, dry_run, retry_failed)
            fila = self._people.list_pending_result_analyses(limit=QUEUE_READ_LIMIT)
            truncada = len(fila) >= QUEUE_READ_LIMIT
            do_escopo = [
                p for p in fila
                if (cycle_id is None or p.cycle_id == cycle_id) and (not pessoas or p.user_id in pessoas)
                and self._listavel(p)
            ]
            # Por pessoa primeiro, visões de ciclo depois; dentro de cada grupo, a ordem da fila.
            do_escopo.sort(key=lambda p: p.view != RESULT_ANALYSIS_VIEW_POR_PESSOA)
            pedidos = do_escopo[: int(limit)]
            listed = tuple(p.key for p in pedidos)
            log_event(logger, "generate_result_analysis.pendentes", total=len(fila), fila_truncada=truncada,
                      no_escopo=len(do_escopo), listadas=len(listed), pedidos=listed)
            if truncada:
                log_event(logger, "generate_result_analysis.fila_truncada", logging.WARNING, lidos=len(fila))
            sem_entrada = tuple(p.key for p in pedidos if p.view not in self._views)
            if dry_run:
                previsto = round(sum(self._cost(p.view) for p in pedidos if p.view in self._views), 2)
                fim.update(pendentes=len(fila), listadas=len(listed), ignoradas=len(sem_entrada),
                           custo_previsto_usd=previsto, enfileiramento=enfileiramento.status)
                return GenerateResultAnalysisResult(len(fila), truncada, listed, skipped=sem_entrada,
                                                    projected_cost_usd=previsto, dry_run=True,
                                                    enqueue=enfileiramento, retry_failed=retry_failed,
                                                    prompt_version=versao,
                                                    views=self._views,
                                                    by_view=_por_visao(pedidos, dict.fromkeys(sem_entrada, "skipped")),
                                                    generated_by_model=_geradas_por_modelo(pedidos, {}))

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            not_reached: list[str] = []
            stale: list[str] = []
            motivos: dict[str, int] = {}
            calls = 0
            desfecho: dict[str, str] = {}
            gasto = 0.0
            for pedido in pedidos:
                if gasto >= max_cost_usd:
                    not_reached.append(pedido.key)
                    desfecho[pedido.key] = "not_reached"
                    continue
                outcome, pedido_calls, motivo, vencida = self._process(pedido)
                calls += pedido_calls
                gasto += pedido_calls * self._cost(pedido.view)
                buckets[outcome].append(pedido.key)
                desfecho[pedido.key] = outcome
                if outcome == "failed":
                    motivos[motivo] = motivos.get(motivo, 0) + 1
                if vencida:
                    stale.append(pedido.key)
            cost = round(gasto, 2)
            if not_reached:
                log_event(logger, "generate_result_analysis.teto_custo", logging.WARNING, teto_custo_usd=max_cost_usd,
                          custo_estimado_usd=cost, nao_iniciadas=len(not_reached))
            result = GenerateResultAnalysisResult(
                pending_total=len(fila), queue_truncated=truncada, listed=listed,
                ready=tuple(buckets["ready"]), failed=tuple(buckets["failed"]), skipped=tuple(buckets["skipped"]),
                errors=tuple(buckets["error"]), not_reached=tuple(not_reached), stale=tuple(stale),
                failure_reasons=motivos, llm_calls=calls, estimated_cost_usd=cost, enqueue=enfileiramento,
                prompt_version=versao,
                retry_failed=retry_failed, views=self._views, by_view=_por_visao(pedidos, desfecho),
                generated_by_model=_geradas_por_modelo(pedidos, desfecho),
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
    ) -> tuple[EnqueueResultAnalysesResult, dict[str, str] | None]:
        """Enfileira as análises ausentes ou vencidas do ciclo (e as `failed`, com `retry_failed`, e as escritas com
        outra versão de prompt). Devolve o resultado e a versão mandada. Nunca derruba a execução, salvo chave
        recusada."""
        if dry_run:
            # Enfileirar escreve no People: em `dry_run` a contagem é só do que já está na fila.
            log_event(logger, "generate_result_analysis.enfileirar", situacao=ENQUEUE_SKIPPED_DRY_RUN)
            return EnqueueResultAnalysesResult(ENQUEUE_SKIPPED_DRY_RUN), None
        if cycle_id is None:
            log_event(logger, "generate_result_analysis.enfileirar", logging.WARNING,
                      situacao=ENQUEUE_SKIPPED_NO_CYCLE)
            return EnqueueResultAnalysesResult(ENQUEUE_SKIPPED_NO_CYCLE), None
        versao = self._prompt_version()
        try:
            # EVOL: a instância da Minha Evolução pede só a visão dela (`views`). CICLO: a padrão, sem filtro de
            # pessoas, pede também Visão geral e Entre competências do ciclo (`cycleViews`).
            extra: dict = {"cycle_views": not pessoas} if self._default else {"views": self._views}
            if versao is not None:
                extra["prompt_version"] = versao
            r = self._people.enqueue_result_analyses(cycle_id, user_ids=tuple(sorted(pessoas)),
                                                     retry_failed=retry_failed, **extra)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_result_analysis.enfileirar", logging.WARNING, ciclo_id=cycle_id,
                      situacao=ENQUEUE_FAILED, status=exc.status, erro=type(exc).__name__)
            return EnqueueResultAnalysesResult(ENQUEUE_FAILED), versao
        log_event(logger, "generate_result_analysis.enfileirar",
                  logging.INFO if r.status == ENQUEUE_DONE else logging.WARNING, ciclo_id=cycle_id,
                  situacao=r.status, refazer_falhas=retry_failed, versao_prompt=versao,
                  enfileiradas=r.enqueued, ja_pendentes=r.already_pending,
                  ja_em_dia=r.already_fresh, nao_elegiveis=r.not_eligible, falhas_mantidas=r.failed_kept,
                  total=r.total, visoes_de_ciclo_enfileiradas=r.cycle_views.enqueued if r.cycle_views else None)
        if r.status == ENQUEUE_DONE and self._default:
            self._enqueue_shadow(cycle_id, pessoas, retry_failed, extra)
        return r, versao

    def _enqueue_shadow(self, cycle_id: str, pessoas: frozenset[str], retry_failed: bool, extra: dict) -> None:
        """Enfileira também as análises dos modelos em sombra, com os mesmos parâmetros do oficial. Falha num modelo
        não derruba a execução nem os outros (salvo chave recusada): aviso no log e segue."""
        for modelo in self._shadow_models:
            try:
                s = self._people.enqueue_result_analyses(cycle_id, user_ids=tuple(sorted(pessoas)),
                                                         retry_failed=retry_failed, result_model=modelo, **extra)
            except UpstreamError as exc:
                if exc.status in _AUTH_STATUSES:
                    raise
                log_event(logger, "generate_result_analysis.enfileirar_modelo", logging.WARNING, ciclo_id=cycle_id,
                          modelo_nota=modelo, situacao=ENQUEUE_FAILED, status=exc.status, erro=type(exc).__name__)
                continue
            log_event(logger, "generate_result_analysis.enfileirar_modelo",
                      logging.INFO if s.status == ENQUEUE_DONE else logging.WARNING, ciclo_id=cycle_id,
                      modelo_nota=modelo, situacao=s.status, enfileiradas=s.enqueued, ja_pendentes=s.already_pending,
                      ja_em_dia=s.already_fresh, nao_elegiveis=s.not_eligible,
                      visoes_de_ciclo_enfileiradas=s.cycle_views.enqueued if s.cycle_views else None)

    def _prompt_version(self) -> dict[str, str] | None:
        """Versão atual do prompt das visões desta instância, perguntada à IA antes de enfileirar: uma análise escrita
        com outra versão volta à fila (People, `promptVersion`), sem ninguém abrir tela.

        Vai sempre como objeto `{visão: versão}` (contrato People, seção INTEGRAÇÃO), com cada visão desta instância
        que a IA informou (hoje, só `por_pessoa`). Visão sem versão informada não vai (o People não compara versão
        nela); visão que esta instância não gera também não (chave desconhecida no People seria 400).
        IA sem a rota (404/405/501), sem configuração ou com erro: aviso no log e enfileira sem versão. Chave recusada
        (401/403) sobe, como nas outras chamadas."""
        perguntar = getattr(self._analyst, "result_analysis_prompt_versions", None)
        if perguntar is None:
            return None
        try:
            versoes = perguntar()
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_result_analysis.versao_prompt", logging.WARNING, situacao="erro",
                      status=exc.status, erro=type(exc).__name__)
            return None
        except ConfigError as exc:
            log_event(logger, "generate_result_analysis.versao_prompt", logging.WARNING, situacao="sem_configuracao",
                      erro=type(exc).__name__)
            return None
        if versoes is None:
            log_event(logger, "generate_result_analysis.versao_prompt", logging.WARNING,
                      situacao="rota_indisponivel")
            return None
        minhas = {v: versoes[v] for v in self._views if v in versoes}
        return minhas or None

    def _process(self, pedido: PendingResultAnalysis) -> tuple[str, int, str, bool]:
        """Devolve (resultado, chamadas à IA, motivo da falha gravada, vencida ao gravar)."""
        chave = pedido.key
        if pedido.view not in self._views:
            log_event(logger, "generate_result_analysis.pedido", logging.WARNING, pedido=chave, visao=pedido.view,
                      acao="ignorada", motivo="view_not_implemented")
            return "skipped", 0, "", False
        if pedido.result_model not in RESULT_MODELS:
            log_event(logger, "generate_result_analysis.pedido", logging.WARNING, pedido=chave, acao="ignorada",
                      motivo="result_model_unknown")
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
            # Modelo de nota: grava na linha do modelo do pedido. Com `b` o corpo fica como antes (sem o campo).
            corpo.pop("resultModel", None)
            if pedido.result_model != RESULT_MODEL_OFFICIAL:
                corpo["resultModel"] = pedido.result_model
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
                  modelo_nota=pedido.result_model, achados=achados, vencida=gravacao.stale, chamadas_ia=calls)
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


def _geradas_por_modelo(pedidos: list[PendingResultAnalysis], desfecho: dict[str, str]) -> dict[str, int]:
    """Geradas (`ready`) por modelo de nota, com cada modelo dos pedidos listados (só números)."""
    saida: dict[str, int] = {}
    for p in pedidos:
        saida[p.result_model] = saida.get(p.result_model, 0) + (desfecho.get(p.key) == "ready")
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
        # Versão do prompt mandada no enfileiramento (None = não mandada; ver `_prompt_version`).
        "prompt_version": result.prompt_version,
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
        # Visões desta execução e contagens por visão (EVOL e CICLO) e do enfileiramento das visões de ciclo (None =
        # não pedido ou rota antiga).
        "views": list(result.views),
        "by_view": {v: dict(c) for v, c in sorted(result.by_view.items())},
        # Geradas por modelo de nota (`b` é o oficial; `a`, `c`, `d` só fora de produção).
        "generated_by_model": dict(sorted(result.generated_by_model.items())),
        "cycle_views_enqueue": None if result.enqueue.cycle_views is None else {
            "enqueued": result.enqueue.cycle_views.enqueued,
            "already_pending": result.enqueue.cycle_views.already_pending,
            "already_fresh": result.enqueue.cycle_views.already_fresh,
            "not_eligible": result.enqueue.cycle_views.not_eligible,
            "failed_kept": result.enqueue.cycle_views.failed_kept,
            "total": result.enqueue.cycle_views.total,
        },
    }
