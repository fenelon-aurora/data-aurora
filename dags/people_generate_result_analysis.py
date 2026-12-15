"""Análise da Aurora por pessoa (Resultados v4), `docs/plan-resultados-v4.md`, D-05.

Notas e análises são geradas em segundo plano quando o período de coleta do ciclo fecha (que é também a liberação
dos resultados): a rotina é o passo `analise` no fim de `people_generate_facet_rubric_stages`. Esta DAG é só para
reexecução manual. Com
`cycle_id`, antes de ler a fila pede ao People para enfileirar as análises ausentes ou vencidas do ciclo (`POST
/internal/cycles/:id/result-analyses/enqueue`, com `user_ids` quando informado); sem `cycle_id` ou em `dry_run` não
enfileira e só vê o que já está na fila (a tela de resultado individual também grava pedidos).
Por pedido pendente: entrada
no People → IA (invocação direta `ia.result.analysis`, quando `IA_RUBRIC_SCORE_LAMBDA` está definida; senão a rota
HTTP, que corta em 24 s) → gravação no People (`ready`, ou `failed` com o código do motivo). Contrato:
`people-aurora/docs/contrato-resultados-v4.md`, §3.3 a §3.5.

Agenda: só disparo manual por enquanto (não há Dataset que avise de um pedido novo, e uma agenda periódica gasta
LLM sem ninguém olhando enquanto o custo por análise não for medido). Idempotente: o People só lista pedido
`pending`; o que foi gravado sai da fila. A fila do People não filtra por ciclo nem por pessoa: `cycle_id` e
`user_ids` são aplicados aqui, sobre os até 500 pedidos mais antigos.

Custo: cerca de US$ 0,30 por pessoa (estimativa medida por consumo em dev, preço não conferido).
A execução para de começar pedidos quando o
custo estimado passa de `teto_custo_usd`. `dry_run` só lê a fila e conta, sem chamar a IA. Pedido não elegível (sem
resultado oficial, participação ou perfil-alvo; visão sem entrada) é ignorado e contado, e continua pendente.
Nasce pausada. Log, XCom e e-mail só com contagens, códigos e custo: nunca texto de análise, nome ou e-mail.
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

RESULT_ANALYSIS_DATASET = Dataset("aurora://people/result_analysis")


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


def _avisar(context: dict, status: str) -> None:
    """Callback de sucesso/falha: e-mail SES para o time (data_aurora_notify_*). Nunca falha a task."""
    try:
        from data_aurora.container import build_notifier
        from data_aurora.shared.run_report import run_report_from_context
        from data_aurora.shared.settings import load_settings

        resumo = context["ti"].xcom_pull(task_ids=context["ti"].task_id) if status == "sucesso" else None
        resumo = resumo if isinstance(resumo, dict) else {}
        linhas = {
            "Dry run": resumo.get("dry_run", "—"),
            "Ciclo": resumo.get("cycle_id") or "todos",
            "Pessoas filtradas": resumo.get("user_ids_filter", "—"),
            "Enfileiramento": resumo.get("enqueue_status", "—"),
            "Refazer falhas": resumo.get("retry_failed", "—"),
            "Enfileiradas agora": resumo.get("enqueued", "—"),
            "Já pendentes": resumo.get("already_pending", "—"),
            "Já em dia": resumo.get("already_fresh", "—"),
            "Não elegíveis ao enfileirar": resumo.get("enqueue_not_eligible", "—"),
            "Pedidos pendentes na fila": resumo.get("pending_total", "—"),
            "Fila truncada (há mais pedidos)": resumo.get("queue_truncated", "—"),
            "Listados nesta execução": resumo.get("listed", "—"),
            "Análises geradas": resumo.get("generated", "—"),
            "Falhas gravadas (a IA não gerou)": resumo.get("failed", "—"),
            "Motivos de falha": resumo.get("failure_reasons") or "—",
            "Ignorados (não elegível)": resumo.get("skipped", "—"),
            "Não iniciados (teto de custo)": resumo.get("not_reached", "—"),
            "Com erro (voltam na próxima)": resumo.get("errors", "—"),
            "Gravadas já vencidas": resumo.get("stale", "—"),
            "Chamadas à IA": resumo.get("llm_calls", "—"),
            "Custo estimado (US$)": resumo.get("estimated_cost_usd", "—"),
            "Custo previsto no dry run (US$)": resumo.get("projected_cost_usd", "—"),
            "Teto de custo (US$)": resumo.get("max_cost_usd", "—"),
        } if status == "sucesso" else {}
        report = run_report_from_context(context, status, load_settings().airflow_base_url, linhas)
        build_notifier().execute(report, changed=bool(resumo.get("changed")))
    except Exception as exc:  # noqa: BLE001
        import logging

        logging.getLogger("airflow.task.data_aurora.dags").error("aviso.erro_callback | erro=%s", type(exc).__name__)


def _avisar_sucesso(context: dict) -> None:
    _avisar(context, "sucesso")


def _avisar_falha(context: dict) -> None:
    _avisar(context, "falha")


DEFAULT_ARGS = {
    "owner": "data-aurora",
    # Cada tentativa tem o próprio teto de custo: uma só nova tentativa limita o gasto a duas vezes o teto.
    "retries": 1,
    # Uma nova tentativa relê a fila e só refaz o que ainda está pendente.
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": _avisar_falha,
    "on_success_callback": _avisar_sucesso,
}


@dag(
    dag_id="people_generate_result_analysis",
    description="Análise da Aurora por pessoa dos pedidos pendentes de Resultados (People + IA)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    params={
        "cycle_id": Param(None, type=["null", "string"], description="Só este ciclo (vazio: todos)"),
        "user_ids": Param(None, type=["null", "string"],
                          description="Só estas pessoas: ids separados por vírgula (vazio: todas)"),
        "retry_failed": Param(False, type="boolean",
                              description="Reenfileira também as análises que falharam (exige cycle_id)"),
        "dry_run": Param(False, type="boolean", description="Só lê a fila e conta os pedidos, sem chamar a IA"),
        "limite": Param(20, type="integer", minimum=1, maximum=500, description="Máximo de pedidos por execução"),
        "teto_custo_usd": Param(
            10.0, type="number", exclusiveMinimum=0, maximum=200,
            description="Para de começar pedidos quando o custo estimado (US$ 0,30 por pessoa, estimado) passa disto",
        ),
    },
    tags=["data-aurora", "people", "ia", "resultados", "analise-aurora"],
)
def people_generate_result_analysis():
    @task(outlets=[RESULT_ANALYSIS_DATASET])
    def gerar(params: dict | None = None) -> dict:
        from data_aurora.container import build_container
        from data_aurora.people.services.generate_result_analysis import result_analysis_summary
        from data_aurora.shared.logging import get_logger, log_event, log_execucao

        logger = get_logger("dags.people_generate_result_analysis")
        params = params or {}
        cycle_id = str(params.get("cycle_id") or "").strip() or None
        user_ids = [u.strip() for u in str(params.get("user_ids") or "").split(",") if u.strip()]
        dry_run = bool(params.get("dry_run", False))
        retry_failed = bool(params.get("retry_failed", False))
        limite = int(params.get("limite") or 20)
        teto = float(params.get("teto_custo_usd") or 10.0)
        log_execucao(logger, {**_contexto_execucao(), "ciclo_id": cycle_id, "pessoas_filtradas": len(user_ids),
                              "refazer_falhas": retry_failed,
                              "dry_run": dry_run, "limite": limite, "teto_custo_usd": teto})
        from airflow.exceptions import AirflowFailException

        from data_aurora.shared.domain.errors import ConfigError

        try:
            result = build_container().generate_result_analysis.execute(
                cycle_id=cycle_id, user_ids=user_ids, limit=limite, max_cost_usd=teto, dry_run=dry_run,
                retry_failed=retry_failed,
            )
        except ConfigError as exc:
            # Configuração não se corrige tentando de novo: falha já, sem retentativa, e avisa.
            log_event(logger, "falha_sem_retentativa", motivo="configuracao", mensagem=str(exc))
            raise AirflowFailException(f"Configuração: {exc}") from exc
        resumo = {**result_analysis_summary(result, cycle_id, teto), "user_ids_filter": len(user_ids)}
        log_event(logger, "resumo", refazer_falhas=resumo["retry_failed"],
                  enfileiramento=resumo["enqueue_status"], enfileiradas=resumo["enqueued"],
                  pendentes=resumo["pending_total"], fila_truncada=resumo["queue_truncated"],
                  listados=resumo["listed"], geradas=resumo["generated"], falhas_gravadas=resumo["failed"],
                  motivos_de_falha=resumo["failure_reasons"], ignorados=resumo["skipped"],
                  nao_iniciados=resumo["not_reached"], erros=resumo["errors"], vencidas=resumo["stale"],
                  chamadas_ia=resumo["llm_calls"], custo_estimado_usd=resumo["estimated_cost_usd"],
                  custo_previsto_usd=resumo["projected_cost_usd"], teto_custo_usd=teto, dry_run=resumo["dry_run"],
                  pedidos_com_erro=result.errors or None)
        return resumo

    gerar()


people_generate_result_analysis()
