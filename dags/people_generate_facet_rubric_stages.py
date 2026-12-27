"""Nota por faceta em três etapas acumuladas, ia-aurora `docs/plan-nota-tres-etapas.md`, Fase 4.

Contrato: `ia-aurora/docs/contracts/facet-rubric-score-stages.md` (§4; rotas em §2 e §3). Ordem por ciclo:
evidência → etapa 1 (`people_generate_facet_rubric_score`, sem mudança) → **esta DAG**: leitura da conversa do
gestor → etapa 2 (+ conversa do gestor) → etapa 3 (+ validação do gestor) → Análise da Aurora por pessoa. Cada passo
lê os pendentes no People, chama a IA por invocação direta (`ia.manager.reading`, `ia.facet.rubric_score` com `stage`
e `ia.result.analysis`) e grava no People.

Análise da Aurora (`analise`, `docs/plan-resultados-v4.md` D-05): parte da mesma geração em segundo plano da nota,
feita quando o período de coleta do ciclo fecha (que é também a liberação dos resultados); não depende de alguém
abrir a tela de resultado. Com `cycle_id`, pede ao People para enfileirar as análises ausentes ou vencidas
do ciclo e gera as da fila; sem `cycle_id` não há como saber os ciclos (os resumos das etapas não trazem o ciclo e o
People não lista ciclos), então só consome a fila que já existe. Regra de disparo `all_done`: roda mesmo quando um
passo anterior não teve o que fazer ou falhou, porque a nota já gravada (a da etapa 1 basta) é entrada válida. Com um
passo anterior em falha, o aviso de falha daquele passo sai normalmente e a execução termina verde se a análise passar.

Hard skill por faixa (pacote HARD, ia-aurora `docs/contracts/hard-skill-band-internal.md`): antes da leitura do
gestor, `referencia_hard` (tempo 1: uma referência por hard skill do perfil-alvo, com busca na internet quando o
conhecimento é público) e `faixa_hard` (tempo 2: a faixa de cada pessoa × hard skill, que precisa do conhecimento
observado). Antes delas, `conhecimento_hard`: o conhecimento observado em cada hard skill, passo próprio desde que saiu
da etapa 1 (que agora só avalia facetas). Ficam antes da análise porque a entrada dela leva as hard skills do resultado
oficial. Regra `all_done` em `faixa_hard` e em `ler_gestor`: falha na hard skill nunca segura a nota.

Agenda: só disparo manual por enquanto. O gatilho pelo Dataset da etapa 1 rodaria no modo real mesmo depois de um
`dry_run` da etapa 1, porque o Dataset não carrega os parâmetros. É uma DAG irmã (e não tasks novas na DAG da etapa
1), o que deixa a etapa 1 intacta, com o próprio teto e a própria retentativa.

Teto de custo: `teto_custo_usd` vale para a execução inteira; cada passo recebe o que sobrou depois dos anteriores
(US$ 0,05 por chamada ao LLM). `dry_run` só lista e conta os pendentes de cada passo, sem chamar o LLM. Uma etapa que
falha para as seguintes (a ordem é do contrato). 409 `not_eligible` na entrada de uma etapa = nada a fazer: conta
como ignorada. Idempotente: o People só lista o que mudou. Nasce pausada: ativar depois de publicar as rotas da IA
e do People em dev. Log e XCom só com ids, contagens, estados e custo.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from airflow.datasets import Dataset  # noqa: E402
from airflow.decorators import dag, task  # noqa: E402
from airflow.models.param import Param  # noqa: E402

FACET_RUBRIC_SCORE_DATASET = Dataset("aurora://people/facet_rubric_score")
FACET_RUBRIC_STAGES_DATASET = Dataset("aurora://people/facet_rubric_stages")
TASKS = ("conhecimento_hard", "referencia_hard", "faixa_hard", "ler_gestor", "etapa_2", "etapa_3", "analise")
# Nome do passo no resumo (XCom), igual ao que os resumos dos casos de uso usam.
STEPS = {"conhecimento_hard": "hard_skill_knowledge",
         "referencia_hard": "hard_skill_reference", "faixa_hard": "hard_skill_band",
         "ler_gestor": "manager_reading", "etapa_2": "stage_2", "etapa_3": "stage_3", "analise": "result_analysis"}


def _contexto_execucao() -> dict:
    """Identificação da execução para a primeira linha do log da task."""
    from airflow.operators.python import get_current_context

    ctx = get_current_context()
    ti = ctx["ti"]
    return {
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": ctx["run_id"],
        "data_logica": ctx["logical_date"].isoformat(),
        "tentativa": ti.try_number,
        "max_tentativas": ti.max_tries + 1,
    }


def _resumos_anteriores(task_id: str) -> list[dict | None]:
    """XCom dos passos anteriores desta execução (para o teto de custo da execução)."""
    from airflow.operators.python import get_current_context

    ti = get_current_context()["ti"]
    anteriores = TASKS[: TASKS.index(task_id)]
    return [ti.xcom_pull(task_ids=t) for t in anteriores]


def _n(resumo: dict, chave: str) -> int | str:
    valor = resumo.get(chave)
    return len(valor) if isinstance(valor, list) else "—"


def _qtd(valor) -> int:
    """Os passos da nota guardam listas de ids no resumo; a análise da Aurora guarda contagens."""
    if isinstance(valor, list):
        return len(valor)
    return valor if isinstance(valor, int) and not isinstance(valor, bool) else 0


def _linhas_analise(nome: str, resumo: dict | None) -> dict:
    """Linhas do e-mail para a Análise da Aurora: só contagens, códigos e custo."""
    if not isinstance(resumo, dict):
        return {f"{nome}: situação": "sem resumo"}
    if resumo.get("budget_exhausted"):
        return {f"{nome}: situação": "não começou (teto de custo da execução atingido)"}
    return {
        f"{nome}: enfileiramento": resumo.get("enqueue_status", "—"),
        f"{nome}: enfileiradas agora": resumo.get("enqueued", "—"),
        f"{nome}: já pendentes": resumo.get("already_pending", "—"),
        f"{nome}: já em dia": resumo.get("already_fresh", "—"),
        f"{nome}: não elegíveis ao enfileirar": resumo.get("enqueue_not_eligible", "—"),
        f"{nome}: pedidos pendentes na fila": resumo.get("pending_total", "—"),
        f"{nome}: listados": resumo.get("listed", "—"),
        f"{nome}: geradas": resumo.get("generated", "—"),
        f"{nome}: falhas gravadas (a IA não gerou)": resumo.get("failed", "—"),
        f"{nome}: motivos de falha": resumo.get("failure_reasons") or "—",
        f"{nome}: ignorados (não elegível)": resumo.get("skipped", "—"),
        f"{nome}: não iniciados (teto de custo)": resumo.get("not_reached", "—"),
        f"{nome}: com erro (voltam na próxima)": resumo.get("errors", "—"),
        f"{nome}: chamadas à IA": resumo.get("llm_calls", "—"),
        f"{nome}: custo estimado (US$)": resumo.get("estimated_cost_usd", "—"),
    }


def _linhas_passo(nome: str, resumo: dict | None) -> dict:
    if not isinstance(resumo, dict):
        return {f"{nome}: situação": "sem resumo"}
    if resumo.get("budget_exhausted"):
        return {f"{nome}: situação": "não começou (teto de custo da execução atingido)"}
    linhas = {
        f"{nome}: versão": resumo.get("reading_version") or resumo.get("rubric_score_version") or "—",
        f"{nome}: pendentes no People": resumo.get("pending_total", "—"),
        f"{nome}: listadas": _n(resumo, "listed"),
        f"{nome}: gravadas (criadas/substituídas/mescladas)": sum(
            len(resumo.get(k) or []) for k in ("created", "replaced", "merged")),
        f"{nome}: sem mudança": _n(resumo, "unchanged"),
        f"{nome}: com facetas em erro": _n(resumo, "with_facet_errors"),
        f"{nome}: conflito (409, volta na próxima)": _n(resumo, "conflicts"),
        f"{nome}: ignoradas (sem insumo / não elegível)": _n(resumo, "skipped"),
        f"{nome}: não iniciadas (teto de custo)": _n(resumo, "not_reached"),
        f"{nome}: com erro": _n(resumo, "errors"),
        f"{nome}: chamadas ao LLM (estimadas)": resumo.get("llm_calls", "—"),
        f"{nome}: custo estimado (US$)": resumo.get("estimated_cost_usd", "—"),
    }
    if "rows_by_state" in resumo:
        linhas[f"{nome}: linhas por estado"] = resumo.get("rows_by_state") or "—"
        linhas[f"{nome}: trechos por escopo"] = resumo.get("excerpts_by_scope") or "—"
    erros = resumo.get("errors") or []
    if erros:
        linhas[f"{nome}: conversas com erro"] = ", ".join(erros)
    return linhas


def _linhas_hard(nome: str, resumo: dict | None) -> dict:
    """Linhas do e-mail para os dois tempos da hard skill: só contagens, códigos e custo."""
    if not isinstance(resumo, dict):
        return {f"{nome}: situação": "sem resumo"}
    if resumo.get("budget_exhausted"):
        return {f"{nome}: situação": "não começou (teto de custo da execução atingido)"}
    return {
        f"{nome}: versão": resumo.get("version") or "—",
        f"{nome}: pendentes no People": resumo.get("pending_total", "—"),
        f"{nome}: listados": _n(resumo, "listed"),
        f"{nome}: prontos": resumo.get("ready", "—"),
        f"{nome}: falhas gravadas": resumo.get("failed", "—"),
        f"{nome}: motivos de falha": resumo.get("failure_reasons") or "—",
        f"{nome}: faixas": resumo.get("bands") or "—",
        f"{nome}: buscas na internet": resumo.get("searches", "—"),
        f"{nome}: sem fonte pública": resumo.get("no_public_source", "—"),
        f"{nome}: esperando referência": resumo.get("waiting_reference", "—"),
        f"{nome}: conflito (409, volta na próxima)": _n(resumo, "conflicts"),
        f"{nome}: ignorados (não elegível)": _n(resumo, "skipped"),
        f"{nome}: não iniciados (teto de custo)": _n(resumo, "not_reached"),
        f"{nome}: com erro": _n(resumo, "errors"),
        f"{nome}: chamadas à IA": resumo.get("llm_calls", "—"),
        f"{nome}: custo estimado (US$)": resumo.get("estimated_cost_usd", "—"),
    }


def _linhas_conhecimento(nome: str, resumo: dict | None) -> dict:
    """Linhas do e-mail para o conhecimento observado da hard skill (o resumo já traz só contagens)."""
    if not isinstance(resumo, dict):
        return {f"{nome}: situação": "sem resumo"}
    if resumo.get("budget_exhausted"):
        return {f"{nome}: situação": "não começou (teto de custo da execução atingido)"}
    rotulos = (("versão", "knowledge_version"), ("pendentes no People", "pending_total"), ("listadas", "listed"),
               ("criadas", "created"), ("substituídas", "replaced"), ("mescladas", "merged"),
               ("sem mudança", "unchanged"), ("sem hard skill no perfil", "without_hard_skill"),
               ("com hard skills em erro", "with_row_errors"), ("conflito (409, volta na próxima)", "conflicts"),
               ("ignoradas", "skipped"), ("não iniciadas (teto de custo)", "not_reached"), ("com erro", "errors"),
               ("linhas por estado", "rows_by_state"), ("chamadas ao LLM (estimadas)", "llm_calls"),
               ("custo estimado (US$)", "estimated_cost_usd"))
    return {f"{nome}: {rotulo}": resumo.get(chave, "—") for rotulo, chave in rotulos}


def _avisar(context: dict, status: str) -> None:
    """Callback: e-mail SES para o time (data_aurora_notify_*). Sucesso só no fim (análise), com os quatro passos;
    falha em qualquer passo, depois da última tentativa. Nunca falha a task."""
    try:
        from data_aurora.container import build_notifier
        from data_aurora.people.services.facet_rubric_stages import run_totals
        from data_aurora.shared.run_report import run_report_from_context
        from data_aurora.shared.settings import load_settings

        linhas: dict = {}
        changed = False
        if status == "sucesso":
            ti = context["ti"]
            resumos = [ti.xcom_pull(task_ids=t) for t in TASKS]
            por_task = dict(zip(TASKS, resumos, strict=True))
            totais = run_totals(resumos)
            changed = totais["changed"]
            primeiro = next((r for r in resumos if isinstance(r, dict)), {})
            linhas = {
                "Dry run": primeiro.get("dry_run", "—"),
                "Ciclo": primeiro.get("cycle_id") or "todos",
                "Teto de custo da execução (US$)": primeiro.get("max_cost_usd", "—"),
                "Chamadas ao LLM (estimadas, total)": totais["llm_calls"],
                "Custo estimado (US$, total)": totais["estimated_cost_usd"],
            }
            linhas.update(_linhas_conhecimento("Conhecimento das hard skills", por_task["conhecimento_hard"]))
            linhas.update(_linhas_hard("Referência das hard skills", por_task["referencia_hard"]))
            linhas.update(_linhas_hard("Faixa das hard skills", por_task["faixa_hard"]))
            for nome, task_id in (("Leitura do gestor", "ler_gestor"), ("Etapa 2", "etapa_2"), ("Etapa 3", "etapa_3")):
                linhas.update(_linhas_passo(nome, por_task[task_id]))
            linhas.update(_linhas_analise("Análise da Aurora", por_task["analise"]))
        report = run_report_from_context(context, status, load_settings().airflow_base_url, linhas)
        build_notifier().execute(report, changed=changed)
    except Exception as exc:  # noqa: BLE001
        import logging

        logging.getLogger("airflow.task.data_aurora.dags").error("aviso.erro_callback | erro=%s", type(exc).__name__)


def _avisar_sucesso(context: dict) -> None:
    _avisar(context, "sucesso")


def _avisar_falha(context: dict) -> None:
    _avisar(context, "falha")


DEFAULT_ARGS = {
    "owner": "data-aurora",
    # Cada tentativa recebe o teto que sobrou dos passos anteriores: uma só retentativa limita o gasto do passo.
    "retries": 1,
    # Uma nova tentativa relê a versão da IA e só refaz o que ainda está pendente.
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": _avisar_falha,
}


def _params(params: dict | None) -> tuple[str | None, bool, int, float]:
    params = params or {}
    cycle_id = str(params.get("cycle_id") or "").strip() or None
    dry_run = bool(params.get("dry_run", False))
    limite = int(params.get("limite") or 20)
    teto = float(params.get("teto_custo_usd") or 10.0)
    return cycle_id, dry_run, limite, teto


def _rodar(task_id: str, params: dict | None, passo) -> dict:
    """Corpo comum dos passos: log de execução, teto que sobrou, chamada do caso de uso, resumo."""
    from airflow.exceptions import AirflowFailException

    from data_aurora.people.services.facet_rubric_stages import budget_exhausted_summary, remaining_budget
    from data_aurora.shared.domain.errors import ConfigError
    from data_aurora.shared.logging import get_logger, log_event, log_execucao

    logger = get_logger("dags.people_generate_facet_rubric_stages")
    cycle_id, dry_run, limite, teto_execucao = _params(params)
    teto = remaining_budget(teto_execucao, _resumos_anteriores(task_id))
    log_execucao(logger, {**_contexto_execucao(), "ciclo_id": cycle_id, "dry_run": dry_run, "limite": limite,
                          "teto_custo_execucao_usd": teto_execucao, "teto_custo_passo_usd": teto})
    if teto <= 0 and not dry_run:
        log_event(logger, "resumo", passo=task_id, situacao="teto_de_custo_atingido", teto_custo_usd=teto_execucao)
        return budget_exhausted_summary(STEPS[task_id], cycle_id, dry_run, teto_execucao)
    try:
        # Em dry_run nada é gasto; o caso de uso exige teto > 0.
        resumo = passo(cycle_id=cycle_id, limit=limite, max_cost_usd=max(teto, 0.01), dry_run=dry_run)
    except ConfigError as exc:
        # Configuração não se corrige tentando de novo: falha já, sem retentativa, e avisa.
        log_event(logger, "falha_sem_retentativa", motivo="configuracao", mensagem=str(exc))
        raise AirflowFailException(f"Configuração: {exc}") from exc
    resumo["max_cost_usd"] = teto_execucao
    log_event(logger, "resumo", passo=task_id, pendentes=resumo.get("pending_total"),
              listadas=_qtd(resumo.get("listed")),
              gravadas=sum(_qtd(resumo.get(k)) for k in ("created", "replaced", "merged", "generated", "failed")),
              sem_mudanca=_qtd(resumo.get("unchanged")), conflitos=_qtd(resumo.get("conflicts")),
              ignoradas=_qtd(resumo.get("skipped")), nao_iniciadas=_qtd(resumo.get("not_reached")),
              erros=_qtd(resumo.get("errors")), chamadas_llm=resumo.get("llm_calls"),
              custo_estimado_usd=resumo.get("estimated_cost_usd"), teto_custo_passo_usd=teto,
              dry_run=resumo.get("dry_run"), enfileiramento=resumo.get("enqueue_status"),
              enfileiradas=resumo.get("enqueued"),
              conversas_com_erro=(resumo.get("errors") or None) if isinstance(resumo.get("errors"), list) else None)
    return resumo


@dag(
    dag_id="people_generate_facet_rubric_stages",
    description="Nota por faceta em três etapas (leitura do gestor, etapa 2, etapa 3) e Análise da Aurora por pessoa",
    # Só disparo manual por enquanto: o gatilho por Dataset rodaria no modo real mesmo depois de um `dry_run` da
    # etapa 1 (o Dataset não carrega os parâmetros). Religar o encadeamento quando isso estiver resolvido.
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    params={
        "cycle_id": Param(None, type=["null", "string"], description="Só este ciclo (vazio: todos)"),
        "dry_run": Param(False, type="boolean", description="Só lista e conta os pendentes, sem chamar o LLM"),
        "limite": Param(20, type="integer", minimum=1, maximum=500,
                        description="Máximo de conversas por passo nesta execução"),
        "teto_custo_usd": Param(
            10.0, type="number", exclusiveMinimum=0, maximum=200,
            description="Teto da execução inteira (todos os passos; US$ 0,05 por chamada da nota, 0,30 por análise)",
        ),
    },
    tags=["data-aurora", "people", "ia", "nota", "avaliador-rubrica", "tres-etapas"],
)
def people_generate_facet_rubric_stages():
    @task
    def conhecimento_hard(params: dict | None = None) -> dict:
        def passo(*, cycle_id, limit, max_cost_usd, dry_run):
            from data_aurora.container import build_container
            from data_aurora.people.services.generate_hard_skill_knowledge import hard_skill_knowledge_summary

            result = build_container().generate_hard_skill_knowledge.execute(
                cycle_id=cycle_id, limit=limit, max_cost_usd=max_cost_usd, dry_run=dry_run)
            return hard_skill_knowledge_summary(result, cycle_id, max_cost_usd)

        return _rodar("conhecimento_hard", params, passo)

    # `all_done`: a referência não depende do conhecimento observado (só a faixa depende dos dois).
    @task(trigger_rule="all_done")
    def referencia_hard(params: dict | None = None) -> dict:
        def passo(*, cycle_id, limit, max_cost_usd, dry_run):
            from data_aurora.container import build_container
            from data_aurora.people.services.generate_hard_skill_reference import hard_skill_reference_summary

            result = build_container().generate_hard_skill_reference.execute(
                cycle_id=cycle_id, limit=limit, max_cost_usd=max_cost_usd, dry_run=dry_run)
            return hard_skill_reference_summary(result, cycle_id, max_cost_usd)

        return _rodar("referencia_hard", params, passo)

    # `all_done`: a referência de uma hard skill que falhou não impede a faixa das que têm referência.
    @task(trigger_rule="all_done")
    def faixa_hard(params: dict | None = None) -> dict:
        def passo(*, cycle_id, limit, max_cost_usd, dry_run):
            from data_aurora.container import build_container
            from data_aurora.people.services.generate_hard_skill_band import hard_skill_band_summary

            result = build_container().generate_hard_skill_band.execute(
                cycle_id=cycle_id, limit=limit, max_cost_usd=max_cost_usd, dry_run=dry_run)
            return hard_skill_band_summary(result, cycle_id, max_cost_usd)

        return _rodar("faixa_hard", params, passo)

    # `all_done`: falha na hard skill nunca segura a nota.
    @task(trigger_rule="all_done")
    def ler_gestor(params: dict | None = None) -> dict:
        from data_aurora.container import build_container
        from data_aurora.people.services.facet_rubric_stages import manager_reading_summary

        def passo(*, cycle_id, limit, max_cost_usd, dry_run):
            result = build_container().generate_manager_reading.execute(
                cycle_id=cycle_id, limit=limit, max_cost_usd=max_cost_usd, dry_run=dry_run)
            return manager_reading_summary(result, cycle_id, max_cost_usd)

        return _rodar("ler_gestor", params, passo)

    def _etapa(stage: int):
        def passo(*, cycle_id, limit, max_cost_usd, dry_run):
            from data_aurora.container import build_container
            from data_aurora.people.services.facet_rubric_stages import stage_summary

            result = build_container().generate_facet_rubric_score.execute(
                cycle_id=cycle_id, limit=limit, max_cost_usd=max_cost_usd, dry_run=dry_run, stage=stage)
            return stage_summary(result, cycle_id, max_cost_usd)

        return passo

    @task
    def etapa_2(params: dict | None = None) -> dict:
        return _rodar("etapa_2", params, _etapa(2))

    @task(outlets=[FACET_RUBRIC_STAGES_DATASET])
    def etapa_3(params: dict | None = None) -> dict:
        return _rodar("etapa_3", params, _etapa(3))

    # `all_done`: a análise roda mesmo com passo anterior sem trabalho ou em falha (a nota já gravada é entrada
    # válida). O teto é o que sobrou dos passos que deixaram resumo.
    @task(trigger_rule="all_done", on_success_callback=_avisar_sucesso)
    def analise(params: dict | None = None) -> dict:
        def passo(*, cycle_id, limit, max_cost_usd, dry_run):
            from data_aurora.container import build_container
            from data_aurora.people.services.generate_result_analysis import result_analysis_summary

            result = build_container().generate_result_analysis.execute(
                cycle_id=cycle_id, limit=limit, max_cost_usd=max_cost_usd, dry_run=dry_run)
            return result_analysis_summary(result, cycle_id, max_cost_usd)

        return _rodar("analise", params, passo)

    conhecimento_hard() >> referencia_hard() >> faixa_hard() >> ler_gestor() >> etapa_2() >> etapa_3() >> analise()


people_generate_facet_rubric_stages()
