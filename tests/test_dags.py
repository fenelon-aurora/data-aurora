"""Carrega as DAGs como o scheduler faz. Só roda onde o Airflow está instalado (CI de deploy)."""
from __future__ import annotations

from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")

DAGS = Path(__file__).resolve().parents[1] / "dags"


def test_dags_carregam_sem_erro():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert bag.import_errors == {}
    assert {
        "data_aurora_healthcheck", "people_close_expired_collections", "people_send_deadline_reminders",
        "people_generate_facet_evidence", "people_generate_facet_score", "people_generate_facet_rubric_score",
        "people_generate_facet_rubric_stages",
    } <= set(bag.dag_ids)
    fechar = bag.get_dag("people_close_expired_collections")
    assert fechar.max_active_runs == 1 and fechar.catchup is False
    tarefa = fechar.get_task("encerrar")
    assert tarefa.on_failure_callback and tarefa.on_success_callback
    lembrete = bag.get_dag("people_send_deadline_reminders")
    assert lembrete.max_active_runs == 1 and lembrete.catchup is False
    assert lembrete.params["days_before"] == 3
    tarefa_lembrete = lembrete.get_task("lembrar")
    # Mesmos avisos SES da outra DAG (mesmos destinatários: data_aurora_notify_recipients).
    assert tarefa_lembrete.on_failure_callback and tarefa_lembrete.on_success_callback


def test_dag_de_evidencia_por_faceta():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    dag = bag.get_dag("people_generate_facet_evidence")
    assert dag.schedule_interval == "35 3 * * *"
    assert dag.catchup is False and dag.max_active_runs == 1 and dag.is_paused_upon_creation is True
    params = dag.params.dump()
    assert params == {"cycle_id": None, "dry_run": False, "limite": 50}
    tarefa = dag.get_task("gerar")
    assert tarefa.on_failure_callback and tarefa.on_success_callback
    assert tarefa.retries == 2
    assert [d.uri for d in tarefa.outlets] == ["aurora://people/facet_evidence"]


def test_dag_de_nota_em_sombra():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    dag = bag.get_dag("people_generate_facet_score")
    # Agendada pelo Dataset que a DAG de evidência publica a cada execução bem-sucedida.
    assert [d.uri for d in dag.dataset_triggers] == ["aurora://people/facet_evidence"]
    assert dag.catchup is False and dag.max_active_runs == 1 and dag.is_paused_upon_creation is True
    assert dag.params.dump() == {"cycle_id": None, "dry_run": False, "limite": 50}
    tarefa = dag.get_task("gerar")
    assert tarefa.on_failure_callback and tarefa.on_success_callback
    assert [d.uri for d in tarefa.outlets] == ["aurora://people/facet_score"]


def test_dag_do_avaliador_de_rubrica():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    dag = bag.get_dag("people_generate_facet_rubric_score")
    assert [d.uri for d in dag.dataset_triggers] == ["aurora://people/facet_evidence"]
    assert dag.catchup is False and dag.max_active_runs == 1 and dag.is_paused_upon_creation is True
    assert dag.params.dump() == {"cycle_id": None, "dry_run": False, "limite": 20, "teto_custo_usd": 10.0}
    tarefa = dag.get_task("gerar")
    assert tarefa.on_failure_callback and tarefa.on_success_callback
    assert tarefa.retries == 1
    assert [d.uri for d in tarefa.outlets] == ["aurora://people/facet_rubric_score"]


def test_dag_das_tres_etapas():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    dag = bag.get_dag("people_generate_facet_rubric_stages")
    # Só disparo manual por enquanto: o Dataset da etapa 1 não carrega `dry_run` e dispararia o modo real.
    assert not dag.dataset_triggers
    assert dag.catchup is False and dag.max_active_runs == 1 and dag.is_paused_upon_creation is True
    assert dag.params.dump() == {"cycle_id": None, "dry_run": False, "limite": 20, "teto_custo_usd": 10.0}
    ler, etapa_2, etapa_3 = (dag.get_task(t) for t in ("ler_gestor", "etapa_2", "etapa_3"))
    assert ler.downstream_task_ids == {"etapa_2"} and etapa_2.downstream_task_ids == {"etapa_3"}
    for tarefa in (ler, etapa_2, etapa_3):
        assert tarefa.on_failure_callback and tarefa.retries == 1
    # Um e-mail de sucesso por execução, no fim, com os três passos.
    assert etapa_3.on_success_callback and not ler.on_success_callback and not etapa_2.on_success_callback
    assert [d.uri for d in etapa_3.outlets] == ["aurora://people/facet_rubric_stages"]
    # A DAG da etapa 1 não muda.
    assert bag.get_dag("people_generate_facet_rubric_score").task_ids == ["gerar"]
