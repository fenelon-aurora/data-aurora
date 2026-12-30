"""Esteira de geração de um ciclo, disparada pelo encerramento da coleta (frente ESTEIRA, `docs/plan-resultados-v4.md`
§9, Q1/Q2/Q10: o encerramento da coleta é o momento único de geração).

Uma execução = um ciclo (`cycle_id` obrigatório: nunca roda em todos). Uma tarefa por passo de
`data_aurora.esteira.PASSOS`, na ordem da lista (evidência → etapa 1 → leitura do gestor → etapas 2 e 3 → análise por
pessoa → os passos que as outras frentes acrescentarem), mais `resumo` no fim. Acrescentar um passo é uma linha em
`PASSOS`; esta DAG cria a tarefa sozinha. Com `ESTEIRA_NOTA_INDICADORES=1` (lida do ambiente ao importar) entram também
os passos em sombra: `indicadores_1` (extração de indicadores) e `etapa_1_e` depois da etapa 1; `indicadores_2`,
`indicadores_3`, `calcular_notas` (Modelos A, C, D, F e G a partir dos indicadores, sem LLM), `modelo_h`
(Modelo H) e `etapa_2_e`/`etapa_3_e` (Modelo E) depois da etapa 3.
`ESTEIRA_ANALISE_MODELOS` escolhe os modelos em sombra da análise (padrão `a,c,d` com a
nota ligada).

Disparo:
- `people_close_expired_collections` dispara uma execução por ciclo (`TriggerDagRunOperator` com `conf`
  `{"cycle_id": ...}`): os ciclos que ela acabou de encerrar e os encerrados à mão pelo RH nos últimos dias
  (`GET /internal/cycles/collection-closed`);
- à mão, pela tela do Airflow, com `cycle_id` (ex.: um ciclo já encerrado).

Regras (as mesmas do script local, em `data_aurora.esteira`): todas as tarefas têm `trigger_rule="all_done"`, então
um passo sem nada a fazer ou em falha não impede os seguintes; um passo cuja dependência (`depende_de`) falhou ou foi
pulada é pulado (`skipped`). O teto `teto_custo_usd` é da execução inteira, repartido pelo peso de cada passo entre ele
e os que ainda vão rodar (o que um passo não gasta passa para os seguintes). `dry_run` só lista e conta. Idempotente:
cada passo pergunta ao People os próprios pendentes, então repetir um ciclo já gerado só custa leitura.
`max_active_runs=1`: execuções de ciclos diferentes ficam em fila, nunca duas ao mesmo tempo.

`resumo` junta os resumos de todos os passos (só contagens, custo e tokens informados pela IA), manda o e-mail de
sucesso e falha quando algum passo falhou, para a execução não ficar verde com um passo vermelho no meio. Nasce pausada.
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

from data_aurora.esteira import NOMES  # noqa: E402  (puro: não abre conexão no parse)

DAG_ID = "people_generate_cycle_results"


def _contexto_execucao() -> dict:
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


def _params(params: dict | None) -> tuple[str | None, bool, int, float]:
    params = params or {}
    cycle_id = str(params.get("cycle_id") or "").strip() or None
    dry_run = bool(params.get("dry_run", False))
    limite = int(params.get("limite") or 100)
    teto = float(params.get("teto_custo_usd") or 20.0)
    return cycle_id, dry_run, limite, teto


def _estado(instancia) -> str | None:
    """Estado da tarefa como texto (`success`, `failed`, `skipped`...); None se ela não existe ou não rodou."""
    estado = getattr(instancia, "state", None)
    return None if estado is None else str(getattr(estado, "value", estado))


def _anteriores(nome: str) -> list[tuple[str, str | None, object]]:
    """(passo, estado da tarefa, resumo no XCom) dos passos anteriores nesta execução."""
    from airflow.operators.python import get_current_context

    ctx = get_current_context()
    ti, dag_run = ctx["ti"], ctx["dag_run"]
    saida = []
    for anterior in NOMES[: NOMES.index(nome)]:
        instancia = dag_run.get_task_instance(anterior)
        estado = _estado(instancia)
        saida.append((anterior, estado, ti.xcom_pull(task_ids=anterior)))
    return saida


def _rodar_passo(nome: str, params: dict | None) -> dict:
    from airflow.exceptions import AirflowFailException, AirflowSkipException

    from data_aurora.container import build_container
    from data_aurora.esteira import (
        PASSOS,
        ContextoPasso,
        executar_passo,
        passo,
        preparar_passo,
        resumo_padrao,
        situacao_da_tarefa,
    )
    from data_aurora.shared.domain.errors import ConfigError
    from data_aurora.shared.logging import get_logger, log_event, log_execucao

    logger = get_logger(f"dags.{DAG_ID}")
    cycle_id, dry_run, limite, teto = _params(params)
    log_execucao(logger, {**_contexto_execucao(), "ciclo_id": cycle_id, "dry_run": dry_run, "limite": limite,
                          "teto_custo_execucao_usd": teto})
    if not cycle_id:
        raise AirflowFailException("cycle_id é obrigatório: a esteira roda um ciclo por execução")
    situacoes: dict[str, str] = {}
    gasto = 0.0
    for anterior, estado, resumo in _anteriores(nome):
        situacoes[anterior] = situacao_da_tarefa(estado, resumo)
        if isinstance(resumo, dict):
            gasto += float(resumo.get("estimated_cost_usd") or 0.0)
    atual = passo(nome)
    seguintes = PASSOS[NOMES.index(nome) + 1:]
    base = ContextoPasso(cycle_id=cycle_id, limit=limite, max_cost_usd=teto, dry_run=dry_run)
    ctx, esgotado, motivo = preparar_passo(atual, base, gasto, seguintes, situacoes)
    if motivo:
        log_event(logger, "resumo", passo=nome, situacao="pulado", motivo=motivo)
        raise AirflowSkipException(motivo)
    if esgotado is not None:
        log_event(logger, "resumo", passo=nome, situacao="teto_de_custo_atingido", teto_custo_usd=teto)
        return esgotado
    try:
        resumo = executar_passo(build_container(), atual, ctx)
    except ConfigError as exc:
        # Configuração não se corrige tentando de novo: falha já, sem retentativa, e avisa.
        log_event(logger, "falha_sem_retentativa", motivo="configuracao", mensagem=str(exc))
        raise AirflowFailException(f"Configuração: {exc}") from exc
    resumo["max_cost_usd"] = teto
    resumo["step_max_cost_usd"] = ctx.max_cost_usd
    log_event(logger, "resumo", **resumo_padrao(nome, resumo), teto_custo_passo_usd=ctx.max_cost_usd,
              dry_run=dry_run)
    return resumo


def _execucao(context: dict | None = None) -> dict:
    """Resumo único da execução a partir dos estados e XComs de todos os passos."""
    from airflow.operators.python import get_current_context

    from data_aurora.esteira import resumo_da_execucao, resumo_padrao, situacao_da_tarefa

    ctx = context or get_current_context()
    ti, dag_run = ctx["ti"], ctx["dag_run"]
    cycle_id, dry_run, _limite, teto = _params(ctx.get("params"))
    linhas = []
    for nome in NOMES:
        instancia = dag_run.get_task_instance(nome)
        estado = _estado(instancia)
        resumo = ti.xcom_pull(task_ids=nome)
        linhas.append(resumo_padrao(nome, resumo if isinstance(resumo, dict) else None,
                                    situacao_da_tarefa(estado, resumo)))
    return resumo_da_execucao(linhas, cycle_id=cycle_id or "", dry_run=dry_run, teto_custo_usd=teto)


def _avisar(context: dict, status: str) -> None:
    """Callback: e-mail SES para o time. Falha: em cada passo, depois da última tentativa. Sucesso: no `resumo`, com
    uma linha por passo. Nunca falha a task."""
    try:
        from data_aurora.container import build_notifier
        from data_aurora.shared.run_report import run_report_from_context
        from data_aurora.shared.settings import load_settings

        linhas: dict = {}
        changed = False
        if status == "sucesso":
            execucao = context["ti"].xcom_pull(task_ids="resumo") or {}
            total = execucao.get("total") or {}
            changed = bool(total.get("gerados") or total.get("falhas"))
            linhas = {
                "Ciclo": execucao.get("cycle_id") or "—",
                "Dry run": execucao.get("dry_run", "—"),
                "Teto de custo da execução (US$)": execucao.get("teto_custo_usd", "—"),
                "Custo estimado (US$, total)": total.get("custo_estimado_usd", "—"),
                "Chamadas ao LLM (total)": total.get("chamadas_llm", "—"),
                "Tokens informados pela IA (entrada/saída)":
                    f"{total.get('tokens_entrada_informados') or '—'} / {total.get('tokens_saida_informados') or '—'}",
            }
            for ln in execucao.get("passos") or []:
                linhas[f"{ln['passo']}"] = (
                    f"{ln['situacao']}; pendentes {ln['pendentes']}, gerados {ln['gerados']}, pulados {ln['pulados']}, "
                    f"falhas {ln['falhas']}, US$ {ln['custo_estimado_usd']} ({ln['fonte_custo']})")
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
    # Uma nova tentativa recalcula o teto com o que os passos anteriores gastaram e só refaz o que ainda está pendente.
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": _avisar_falha,
}


@dag(
    dag_id=DAG_ID,
    description="Esteira de geração de um ciclo depois do encerramento da coleta (notas, análise e demais textos)",
    # Disparada por `people_close_expired_collections` (uma execução por ciclo) ou à mão, com `cycle_id`.
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    params={
        "cycle_id": Param(None, type=["null", "string"], description="Ciclo a gerar (obrigatório)"),
        "dry_run": Param(False, type="boolean", description="Só lista e conta os pendentes de cada passo"),
        "limite": Param(100, type="integer", minimum=1, maximum=500,
                        description="Máximo de conversas (ou pessoas) por passo nesta execução"),
        "teto_custo_usd": Param(20.0, type="number", exclusiveMinimum=0, maximum=200,
                                description="Teto da execução inteira, repartido entre os passos pelo peso"),
    },
    tags=["data-aurora", "people", "ia", "esteira", "nota", "analise"],
)
def people_generate_cycle_results():
    @task(trigger_rule="all_done")
    def rodar_passo(nome: str, params: dict | None = None) -> dict:
        return _rodar_passo(nome, params)

    # O resumo não tem aviso de falha próprio: cada passo em falha já avisou depois da última tentativa.
    @task(trigger_rule="all_done", retries=0, on_success_callback=_avisar_sucesso, on_failure_callback=None)
    def resumo() -> dict:
        from airflow.exceptions import AirflowFailException

        from data_aurora.shared.logging import get_logger, log_event

        execucao = _execucao()
        total = execucao["total"]
        log_event(get_logger(f"dags.{DAG_ID}"), "resumo", ciclo_id=execucao["cycle_id"], dry_run=execucao["dry_run"],
                  **{k: v for k, v in total.items()})
        if total["passos_com_falha"]:
            raise AirflowFailException(f"passos com falha: {', '.join(total['passos_com_falha'])}")
        return execucao

    anterior = None
    for nome in NOMES:
        atual = rodar_passo.override(task_id=nome)(nome)
        if anterior is not None:
            anterior >> atual
        anterior = atual
    anterior >> resumo()


people_generate_cycle_results()
