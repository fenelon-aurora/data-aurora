"""Hard skill por faixa indicativa em dois tempos (pacote HARD), só para reexecução manual.

Contratos: ia-aurora `docs/contracts/hard-skill-band-internal.md` e people-aurora `docs/contrato-resultados-v4.md` §5.
A rotina são os passos `referencia_hard` e `faixa_hard` no começo de `people_generate_facet_rubric_stages`; esta DAG
refaz só os dois:

- `referencia`: tempo 1, uma referência por hard skill do perfil-alvo (busca na internet só para conhecimento
  público; conhecimento interno e provedor sem busca saem "sem fonte pública");
- `faixa`: tempo 2, uma faixa por pessoa × hard skill com linha da etapa 1 e referência atual, sem busca.

Custo: US$ 0,10 por referência e US$ 0,02 por faixa, estimativas nunca medidas; `teto_custo_usd` vale para as duas
tarefas (a segunda recebe o que sobrou). `dry_run` só lista e conta. `retry_failed` devolve à fila o que a IA gravou
como `failed` com a mesma entrada. Nasce pausada. Log, XCom e e-mail só com contagens, códigos e custo.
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


def _avisar(context: dict, status: str) -> None:
    """Callback: e-mail SES para o time. Nunca falha a task."""
    try:
        from data_aurora.container import build_notifier
        from data_aurora.shared.run_report import run_report_from_context
        from data_aurora.shared.settings import load_settings

        ti = context["ti"]
        linhas: dict = {}
        changed = False
        if status == "sucesso":
            for nome, task_id in (("Referência", "referencia"), ("Faixa", "faixa")):
                resumo = ti.xcom_pull(task_ids=task_id)
                resumo = resumo if isinstance(resumo, dict) else {}
                changed = changed or bool(resumo.get("changed"))
                for chave in ("pending_total", "ready", "failed", "failure_reasons", "bands", "searches",
                              "no_public_source", "waiting_reference", "llm_calls", "estimated_cost_usd"):
                    linhas[f"{nome}: {chave}"] = resumo.get(chave, "—")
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
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": _avisar_falha,
}


def _rodar(task_id: str, params: dict | None, anterior: str | None) -> dict:
    from airflow.exceptions import AirflowFailException
    from airflow.operators.python import get_current_context

    from data_aurora.container import build_container
    from data_aurora.people.services.generate_hard_skill_band import hard_skill_band_summary
    from data_aurora.people.services.generate_hard_skill_reference import hard_skill_reference_summary
    from data_aurora.shared.domain.errors import ConfigError
    from data_aurora.shared.logging import get_logger, log_event, log_execucao

    logger = get_logger("dags.people_generate_hard_skill_bands")
    params = params or {}
    cycle_id = str(params.get("cycle_id") or "").strip() or None
    dry_run = bool(params.get("dry_run", False))
    retry_failed = bool(params.get("retry_failed", False))
    limite = int(params.get("limite") or 50)
    teto_execucao = float(params.get("teto_custo_usd") or 5.0)
    ti = get_current_context()["ti"]
    gasto = 0.0
    if anterior:
        resumo_anterior = ti.xcom_pull(task_ids=anterior)
        gasto = float((resumo_anterior or {}).get("estimated_cost_usd") or 0.0) if isinstance(resumo_anterior, dict) \
            else 0.0
    teto = round(max(teto_execucao - gasto, 0.0), 2)
    log_execucao(logger, {"task_id": task_id, "ciclo_id": cycle_id, "dry_run": dry_run, "limite": limite,
                          "refazer_falhas": retry_failed, "teto_custo_passo_usd": teto})
    if teto <= 0 and not dry_run:
        log_event(logger, "resumo", passo=task_id, situacao="teto_de_custo_atingido")
        return {"step": task_id, "budget_exhausted": True, "llm_calls": 0, "estimated_cost_usd": 0.0,
                "changed": False}
    container = build_container()
    caso, resumir = ((container.generate_hard_skill_reference, hard_skill_reference_summary) if task_id == "referencia"
                     else (container.generate_hard_skill_band, hard_skill_band_summary))
    try:
        result = caso.execute(cycle_id=cycle_id, limit=limite, max_cost_usd=max(teto, 0.01), dry_run=dry_run,
                              retry_failed=retry_failed)
    except ConfigError as exc:
        log_event(logger, "falha_sem_retentativa", motivo="configuracao", mensagem=str(exc))
        raise AirflowFailException(f"Configuração: {exc}") from exc
    resumo = resumir(result, cycle_id, teto_execucao)
    log_event(logger, "resumo", passo=task_id, pendentes=resumo["pending_total"], listados=len(resumo["listed"]),
              prontos=resumo["ready"], falhas_gravadas=resumo["failed"], motivos_de_falha=resumo["failure_reasons"],
              faixas=resumo["bands"], buscas=resumo["searches"], esperando_referencia=resumo["waiting_reference"],
              erros=len(resumo["errors"]), chamadas_ia=resumo["llm_calls"],
              custo_estimado_usd=resumo["estimated_cost_usd"], dry_run=resumo["dry_run"])
    return resumo


@dag(
    dag_id="people_generate_hard_skill_bands",
    description="Hard skill por faixa: referência por hard skill (tempo 1) e faixa por pessoa (tempo 2)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    params={
        "cycle_id": Param(None, type=["null", "string"], description="Só este ciclo (vazio: todos)"),
        "retry_failed": Param(False, type="boolean", description="Refaz também o que a IA gravou como falha"),
        "dry_run": Param(False, type="boolean", description="Só lista e conta os pendentes, sem chamar a IA"),
        "limite": Param(50, type="integer", minimum=1, maximum=500, description="Máximo de itens por tarefa"),
        "teto_custo_usd": Param(
            5.0, type="number", exclusiveMinimum=0, maximum=100,
            description="Teto das duas tarefas (US$ 0,10 por referência, 0,02 por faixa; estimativas não medidas)",
        ),
    },
    tags=["data-aurora", "people", "ia", "hard-skill", "resultados"],
)
def people_generate_hard_skill_bands():
    @task
    def referencia(params: dict | None = None) -> dict:
        return _rodar("referencia", params, None)

    @task(trigger_rule="all_done", on_success_callback=_avisar_sucesso)
    def faixa(params: dict | None = None) -> dict:
        return _rodar("faixa", params, "referencia")

    referencia() >> faixa()


people_generate_hard_skill_bands()
