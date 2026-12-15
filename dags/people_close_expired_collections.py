"""Encerra no People as coletas de ciclo com prazo vencido (D58, fase 3 do plano de prazo).

Depende da rota interna `POST /internal/cycles/close-expired-collections` do People, que ainda não
existe: a DAG nasce pausada (padrão do Airflow) e só deve ser ativada depois dela.
A operação é idempotente no People; rodar de novo não encerra nada a mais.

Encerramento da coleta = momento único de geração (frente ESTEIRA). Depois de `encerrar`, `ciclos_para_gerar` junta os
ciclos que acabaram de ser encerrados e os encerrados à mão pelo RH nos últimos `dias_varredura` dias
(`GET /internal/cycles/collection-closed`), e `disparar_geracao` dispara uma execução de
`people_generate_cycle_results` por ciclo (`TriggerDagRunOperator`, `conf={"cycle_id": ...}`, sem esperar). As duas
tarefas rodam mesmo se `encerrar` falhar (`all_done`): a varredura não depende do encerramento de hoje. Em `dry_run`
nada é disparado. O id da execução disparada é fixo por (execução desta DAG, ciclo) e uma repetição não dispara de
novo (`skip_when_already_exists`); repetir o mesmo ciclo em dias seguidos só custa leitura (a geração é idempotente)
e conclui o que não coube no teto de uma execução. Encerramento à mão pelo RH é gerado na varredura do dia seguinte.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from airflow.decorators import dag, task  # noqa: E402
from airflow.models.param import Param  # noqa: E402
from airflow.operators.trigger_dagrun import TriggerDagRunOperator  # noqa: E402

GERACAO_DAG_ID = "people_generate_cycle_results"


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
            "Ciclos encerrados": resumo.get("closed", "—"),
            "Dry run": resumo.get("dry_run", "—"),
            "Ciclos": ", ".join(resumo.get("cycle_ids", [])) or "—",
        } if status == "sucesso" else {}
        report = run_report_from_context(context, status, load_settings().airflow_base_url, linhas)
        build_notifier().execute(report, changed=bool(resumo.get("closed")))
    except Exception as exc:  # noqa: BLE001
        import logging

        logging.getLogger("airflow.task.data_aurora.dags").error("aviso.erro_callback | erro=%s", type(exc).__name__)


def _avisar_sucesso(context: dict) -> None:
    _avisar(context, "sucesso")


def _avisar_falha(context: dict) -> None:
    _avisar(context, "falha")


DEFAULT_ARGS = {
    "owner": "data-aurora",
    "retries": 2,
    # Roda uma vez por dia: se falhar, tenta de novo logo, sem esperar o dia seguinte.
    "retry_delay": timedelta(minutes=10),
    # Falha: só depois da última tentativa. Sucesso: conforme data_aurora_notify_success.
    "on_failure_callback": _avisar_falha,
    "on_success_callback": _avisar_sucesso,
}


@dag(
    dag_id="people_close_expired_collections",
    description="Encerra coletas de ciclo com prazo vencido (People, D58)",
    # Todo prazo termina às 23:59:59 de Brasília (D58); só vence algo à meia-noite.
    # 03:05 UTC = 00:05 em Brasília (UTC-3, sem horário de verão).
    schedule="5 3 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    params={
        "dry_run": Param(False, type="boolean", description="Só lista o que seria encerrado (e não dispara a geração)"),
        "dias_varredura": Param(7, type="integer", minimum=0, maximum=60,
                                description="Gera também os encerrados à mão nestes últimos dias (0: só os de hoje)"),
    },
    tags=["data-aurora", "people", "ciclo"],
)
def people_close_expired_collections():
    @task
    def encerrar(params: dict | None = None) -> dict:
        from data_aurora.container import build_container
        from data_aurora.shared.logging import get_logger, log_event, log_execucao

        logger = get_logger("dags.people_close_expired_collections")
        dry_run = bool((params or {}).get("dry_run", False))
        log_execucao(logger, {**_contexto_execucao(), "dry_run": dry_run})
        from airflow.exceptions import AirflowFailException

        from data_aurora.shared.domain.errors import ConfigError

        try:
            result = build_container().close_expired_collections.execute(dry_run=dry_run)
        except ConfigError as exc:
            # Configuração não se corrige tentando de novo: falha já, sem retentativa, e avisa.
            log_event(logger, "falha_sem_retentativa", motivo="configuracao", mensagem=str(exc))
            raise AirflowFailException(f"Configuração: {exc}") from exc
        resumo = {"closed": result.closed, "cycle_ids": list(result.closed_cycle_ids), "dry_run": result.dry_run}
        log_event(logger, "resumo", encerrados=result.closed, ignorados=result.skipped, dry_run=result.dry_run,
                  ciclos=result.closed_cycle_ids)
        return resumo

    @task(trigger_rule="all_done", on_success_callback=None)
    def ciclos_para_gerar(params: dict | None = None) -> list[dict]:
        """Uma entrada por ciclo a gerar: `trigger_run_id` fixo por (esta execução, ciclo) e `conf` com o ciclo."""
        from airflow.operators.python import get_current_context

        from data_aurora.container import build_container
        from data_aurora.shared.logging import get_logger, log_event, log_execucao

        logger = get_logger("dags.people_close_expired_collections")
        params = params or {}
        dry_run = bool(params.get("dry_run", False))
        dias = int(params.get("dias_varredura") if params.get("dias_varredura") is not None else 7)
        log_execucao(logger, {**_contexto_execucao(), "dry_run": dry_run, "dias_varredura": dias})
        if dry_run:
            log_event(logger, "resumo", ciclos=0, situacao="dry_run_nao_dispara")
            return []
        ctx = get_current_context()
        encerrados = ctx["ti"].xcom_pull(task_ids="encerrar")
        encerrados = encerrados.get("cycle_ids", []) if isinstance(encerrados, dict) else []
        result = build_container().cycles_to_generate.execute(just_closed=encerrados, days=dias)
        log_event(logger, "resumo", ciclos=len(result.cycle_ids), encerrados_agora=result.just_closed,
                  listados=result.listed, listagem=result.listing_status, ciclo_ids=result.cycle_ids)
        return [{"trigger_run_id": f"encerramento__{ctx['run_id']}__{cycle_id}", "conf": {"cycle_id": cycle_id}}
                for cycle_id in result.cycle_ids]

    ciclos = ciclos_para_gerar()
    encerrar() >> ciclos
    # Lista vazia: a tarefa mapeada fica `skipped`, sem erro.
    TriggerDagRunOperator.partial(
        task_id="disparar_geracao",
        trigger_dag_id=GERACAO_DAG_ID,
        wait_for_completion=False,
        skip_when_already_exists=True,
        on_success_callback=None,
    ).expand_kwargs(ciclos)


people_close_expired_collections()
