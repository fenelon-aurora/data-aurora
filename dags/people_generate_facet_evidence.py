"""Gera a evidência por faceta das conversas reais (F6 de `ia-aurora/docs/plan-evidencias-por-faceta-dag.md`).

Por conversa pendente: entrada no People → extração na IA → gravação no People. Contrato:
`ia-aurora/docs/contracts/facet-evidence-internal.md`. Depende das rotas internas do People (F5) e da IA (F4):
a DAG nasce pausada e só deve ser ativada depois delas.

Idempotente: o People só lista o que tem evidência ausente ou desatualizada (`inputDigest`) e a gravação de
uma entrada já gravada devolve `unchanged`. Ao terminar com sucesso, publica o Dataset
`aurora://people/facet_evidence` (agenda da nota em sombra, `people_generate_facet_score`).

Agenda: só manual (reexecução). A rotina é a esteira de geração `people_generate_cycle_results`, disparada pelo
encerramento da coleta do ciclo (frente ESTEIRA).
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

FACET_EVIDENCE_DATASET = Dataset("aurora://people/facet_evidence")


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


def _ids(resumo: dict, chave: str) -> str:
    return ", ".join(resumo.get(chave, [])) or "—"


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
            "Versão da extração": resumo.get("extraction_version", "—"),
            "Pendentes no People": resumo.get("pending_total", "—"),
            "Listadas nesta execução": len(resumo.get("listed", [])),
            "Processadas (criadas)": len(resumo.get("created", [])),
            "Processadas (substituídas)": len(resumo.get("replaced", [])),
            "Sem mudança": len(resumo.get("unchanged", [])),
            "Conflito (409, volta na próxima)": len(resumo.get("conflicts", [])),
            "Ignoradas (não elegível)": len(resumo.get("skipped", [])),
            "Com erro": len(resumo.get("errors", [])),
            "Conversas com conflito": _ids(resumo, "conflicts"),
            "Conversas com erro": _ids(resumo, "errors"),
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
    "retries": 2,
    # Uma nova tentativa relê a versão da IA e só refaz o que ainda está pendente.
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": _avisar_falha,
    "on_success_callback": _avisar_sucesso,
}


@dag(
    dag_id="people_generate_facet_evidence",
    description="Gera a evidência por faceta das conversas de ciclos encerrados (People + IA)",
    # Só reexecução manual: a rotina é o passo `evidencia` de `people_generate_cycle_results`, disparada pelo
    # encerramento da coleta (momento único de geração). Agendada, rodaria junto com a esteira e pagaria duas vezes.
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    params={
        "cycle_id": Param(None, type=["null", "string"], description="Só este ciclo (vazio: todos)"),
        "dry_run": Param(False, type="boolean", description="Só lista as conversas pendentes"),
        "limite": Param(50, type="integer", minimum=1, maximum=500, description="Máximo de conversas por execução"),
    },
    tags=["data-aurora", "people", "ia", "evidencia"],
)
def people_generate_facet_evidence():
    @task(outlets=[FACET_EVIDENCE_DATASET])
    def gerar(params: dict | None = None) -> dict:
        from data_aurora.container import build_container
        from data_aurora.shared.logging import get_logger, log_event, log_execucao

        logger = get_logger("dags.people_generate_facet_evidence")
        params = params or {}
        cycle_id = str(params.get("cycle_id") or "").strip() or None
        dry_run = bool(params.get("dry_run", False))
        limite = int(params.get("limite") or 50)
        log_execucao(logger, {**_contexto_execucao(), "ciclo_id": cycle_id, "dry_run": dry_run, "limite": limite})
        from airflow.exceptions import AirflowFailException

        from data_aurora.shared.domain.errors import ConfigError

        try:
            result = build_container().generate_facet_evidence.execute(
                cycle_id=cycle_id, limit=limite, dry_run=dry_run
            )
        except ConfigError as exc:
            # Configuração não se corrige tentando de novo: falha já, sem retentativa, e avisa.
            log_event(logger, "falha_sem_retentativa", motivo="configuracao", mensagem=str(exc))
            raise AirflowFailException(f"Configuração: {exc}") from exc
        resumo = {
            "cycle_id": cycle_id,
            "dry_run": result.dry_run,
            "extraction_version": result.extraction_version,
            "pending_total": result.pending_total,
            "listed": list(result.listed),
            "created": list(result.created),
            "replaced": list(result.replaced),
            "unchanged": list(result.unchanged),
            "conflicts": list(result.conflicts),
            "skipped": list(result.skipped),
            "errors": list(result.errors),
            "changed": result.changed,
        }
        log_event(logger, "resumo", pendentes=result.pending_total, listadas=len(result.listed),
                  processadas=len(result.processed), sem_mudanca=len(result.unchanged),
                  conflitos=len(result.conflicts), ignoradas=len(result.skipped), erros=len(result.errors),
                  dry_run=result.dry_run, conversas_com_erro=result.errors)
        return resumo

    gerar()


people_generate_facet_evidence()
