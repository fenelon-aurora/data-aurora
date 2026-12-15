"""Nota por faceta do avaliador de rubrica (LLM), ia-aurora `docs/plan-nota-faceta-avaliador-rubrica.md`, Etapa 4.

Por conversa pendente: entrada no People → IA em lotes de até 8 facetas → gravação no People (a conversa inteira num
PUT só quando a versão ou a entrada mudaram; só as facetas em erro quando é repetição). Contratos:
`ia-aurora/docs/contracts/facet-rubric-score-internal.md` e as rotas `/internal/facet-rubric-score*` do People.

Agenda: só manual (reexecução). A rotina é o passo `etapa_1` da esteira `people_generate_cycle_results`, disparada
pelo encerramento da coleta (frente ESTEIRA); com o Dataset da evidência, rodaria junto com a esteira.
Idempotente: o People só lista conversa sem nota, com nota de outra versão do avaliador ou de outra entrada, ou com
facetas em erro. Cada faceta custa cerca de US$ 0,05: a execução para de começar conversas quando o custo estimado
passa de `teto_custo_usd`. A DAG de nota do Modelo A (`people_generate_facet_score`) continua à parte.
Nasce pausada: ativar depois de publicar as rotas da IA e do People em dev.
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
FACET_RUBRIC_SCORE_DATASET = Dataset("aurora://people/facet_rubric_score")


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
            "Versão do avaliador": resumo.get("rubric_score_version", "—"),
            "Pendentes no People": resumo.get("pending_total", "—"),
            "Listadas nesta execução": len(resumo.get("listed", [])),
            "Processadas (criadas)": len(resumo.get("created", [])),
            "Processadas (substituídas)": len(resumo.get("replaced", [])),
            "Processadas (repetição de facetas em erro)": len(resumo.get("merged", [])),
            "Sem mudança": len(resumo.get("unchanged", [])),
            "Gravadas com facetas em erro (voltam na próxima)": len(resumo.get("with_facet_errors", [])),
            "Conflito (409, volta na próxima)": len(resumo.get("conflicts", [])),
            "Ignoradas (não elegível)": len(resumo.get("skipped", [])),
            "Não iniciadas (teto de custo)": len(resumo.get("not_reached", [])),
            "Com erro": len(resumo.get("errors", [])),
            "Chamadas ao LLM (estimadas)": resumo.get("llm_calls", "—"),
            "Custo estimado (US$)": resumo.get("estimated_cost_usd", "—"),
            "Teto de custo (US$)": resumo.get("max_cost_usd", "—"),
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
    # Cada tentativa tem o próprio teto de custo: uma só nova tentativa limita o gasto a duas vezes o teto.
    "retries": 1,
    # Uma nova tentativa relê a versão da IA e só refaz o que ainda está pendente.
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": _avisar_falha,
    "on_success_callback": _avisar_sucesso,
}


@dag(
    dag_id="people_generate_facet_rubric_score",
    description="Nota por faceta do avaliador de rubrica (LLM) das conversas com evidência por faceta (People + IA)",
    # Só reexecução manual: a rotina é a esteira `people_generate_cycle_results` (encerramento da coleta).
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    params={
        "cycle_id": Param(None, type=["null", "string"], description="Só este ciclo (vazio: todos)"),
        "dry_run": Param(False, type="boolean", description="Só lista as conversas pendentes, sem chamar o LLM"),
        "limite": Param(20, type="integer", minimum=1, maximum=500, description="Máximo de conversas por execução"),
        "teto_custo_usd": Param(
            10.0, type="number", exclusiveMinimum=0, maximum=200,
            description="Para de começar conversas quando o custo estimado (US$ 0,05 por faceta) passa disto",
        ),
    },
    tags=["data-aurora", "people", "ia", "nota", "avaliador-rubrica"],
)
def people_generate_facet_rubric_score():
    @task(outlets=[FACET_RUBRIC_SCORE_DATASET])
    def gerar(params: dict | None = None) -> dict:
        from data_aurora.container import build_container
        from data_aurora.shared.logging import get_logger, log_event, log_execucao

        logger = get_logger("dags.people_generate_facet_rubric_score")
        params = params or {}
        cycle_id = str(params.get("cycle_id") or "").strip() or None
        dry_run = bool(params.get("dry_run", False))
        limite = int(params.get("limite") or 20)
        teto = float(params.get("teto_custo_usd") or 10.0)
        log_execucao(logger, {**_contexto_execucao(), "ciclo_id": cycle_id, "dry_run": dry_run, "limite": limite,
                              "teto_custo_usd": teto})
        from airflow.exceptions import AirflowFailException

        from data_aurora.shared.domain.errors import ConfigError

        try:
            result = build_container().generate_facet_rubric_score.execute(
                cycle_id=cycle_id, limit=limite, max_cost_usd=teto, dry_run=dry_run
            )
        except ConfigError as exc:
            # Configuração não se corrige tentando de novo: falha já, sem retentativa, e avisa.
            log_event(logger, "falha_sem_retentativa", motivo="configuracao", mensagem=str(exc))
            raise AirflowFailException(f"Configuração: {exc}") from exc
        resumo = {
            "cycle_id": cycle_id,
            "dry_run": result.dry_run,
            "rubric_score_version": result.rubric_score_version,
            "pending_total": result.pending_total,
            "listed": list(result.listed),
            "created": list(result.created),
            "replaced": list(result.replaced),
            "merged": list(result.merged),
            "unchanged": list(result.unchanged),
            "with_facet_errors": list(result.with_facet_errors),
            "conflicts": list(result.conflicts),
            "skipped": list(result.skipped),
            "not_reached": list(result.not_reached),
            "errors": list(result.errors),
            "llm_calls": result.llm_calls,
            "estimated_cost_usd": result.estimated_cost_usd,
            "max_cost_usd": teto,
            "changed": result.changed,
        }
        log_event(logger, "resumo", pendentes=result.pending_total, listadas=len(result.listed),
                  processadas=len(result.processed), sem_mudanca=len(result.unchanged),
                  com_facetas_em_erro=len(result.with_facet_errors), conflitos=len(result.conflicts),
                  ignoradas=len(result.skipped), nao_iniciadas=len(result.not_reached), erros=len(result.errors),
                  chamadas_llm=result.llm_calls, custo_estimado_usd=result.estimated_cost_usd, teto_custo_usd=teto,
                  dry_run=result.dry_run, conversas_com_erro=result.errors)
        return resumo

    gerar()


people_generate_facet_rubric_score()
