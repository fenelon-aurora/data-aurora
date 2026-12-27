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
        "people_generate_facet_rubric_stages", "people_generate_result_analysis", "people_generate_cycle_results",
        "people_generate_hard_skill_bands",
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
    # Só reexecução manual: a rotina é a esteira de geração disparada pelo encerramento da coleta.
    assert dag.schedule_interval is None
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
    # Só reexecução manual: a rotina é o passo etapa_1 da esteira de geração.
    assert not dag.dataset_triggers and dag.schedule_interval is None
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
    ler, etapa_2, etapa_3, analise = (dag.get_task(t) for t in ("ler_gestor", "etapa_2", "etapa_3", "analise"))
    # Hard skill por faixa (pacote HARD): referência → faixa → leitura do gestor; falha na hard skill não segura a nota.
    referencia, faixa = dag.get_task("referencia_hard"), dag.get_task("faixa_hard")
    assert referencia.downstream_task_ids == {"faixa_hard"} and faixa.downstream_task_ids == {"ler_gestor"}
    assert faixa.trigger_rule == "all_done" and ler.trigger_rule == "all_done"
    # Conhecimento observado da hard skill (passo próprio, fora da etapa 1) antes da referência e da faixa.
    assert dag.get_task("conhecimento_hard").downstream_task_ids == {"referencia_hard"}
    assert referencia.trigger_rule == "all_done"
    assert ler.downstream_task_ids == {"etapa_2"} and etapa_2.downstream_task_ids == {"etapa_3"}
    assert etapa_3.downstream_task_ids == {"analise"} and not analise.downstream_task_ids
    for tarefa in (ler, etapa_2, etapa_3, analise):
        assert tarefa.on_failure_callback and tarefa.retries == 1
    # A análise roda mesmo com passo anterior sem trabalho ou em falha: a nota já gravada é entrada válida.
    assert analise.trigger_rule == "all_done" and etapa_3.trigger_rule == "all_success"
    # Um e-mail de sucesso por execução, no fim (análise), com os quatro passos.
    assert analise.on_success_callback
    assert not ler.on_success_callback and not etapa_2.on_success_callback and not etapa_3.on_success_callback
    assert [d.uri for d in etapa_3.outlets] == ["aurora://people/facet_rubric_stages"]
    # A DAG da etapa 1 não muda.
    assert bag.get_dag("people_generate_facet_rubric_score").task_ids == ["gerar"]


def test_dag_da_analise_da_aurora():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    dag = bag.get_dag("people_generate_result_analysis")
    # Só disparo manual: nenhum Dataset avisa de um pedido novo e o custo por análise ainda não foi medido.
    assert not dag.dataset_triggers
    assert dag.catchup is False and dag.max_active_runs == 1 and dag.is_paused_upon_creation is True
    assert dag.params.dump() == {
        "cycle_id": None, "user_ids": None, "retry_failed": False, "dry_run": False, "limite": 20,
        "teto_custo_usd": 10.0}
    assert dag.task_ids == ["gerar"]
    tarefa = dag.get_task("gerar")
    assert tarefa.on_failure_callback and tarefa.on_success_callback
    assert tarefa.retries == 1
    assert [d.uri for d in tarefa.outlets] == ["aurora://people/result_analysis"]


def test_encerramento_da_coleta_dispara_a_esteira_por_ciclo():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    fechar = bag.get_dag("people_close_expired_collections")
    assert fechar.params.dump() == {"dry_run": False, "dias_varredura": 7}
    ciclos = fechar.get_task("ciclos_para_gerar")
    disparar = fechar.get_task("disparar_geracao")
    assert fechar.get_task("encerrar").downstream_task_ids == {"ciclos_para_gerar"}
    assert ciclos.trigger_rule == "all_done" and not ciclos.on_success_callback
    assert ciclos.downstream_task_ids == {"disparar_geracao"}
    assert disparar.partial_kwargs["trigger_dag_id"] == "people_generate_cycle_results"


def test_esteira_de_geracao_do_ciclo():
    from airflow.models import DagBag

    from data_aurora.esteira import NOMES

    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    dag = bag.get_dag("people_generate_cycle_results")
    assert dag.schedule_interval is None and not dag.dataset_triggers
    assert dag.catchup is False and dag.max_active_runs == 1 and dag.is_paused_upon_creation is True
    assert dag.params.dump() == {"cycle_id": None, "dry_run": False, "limite": 100, "teto_custo_usd": 20.0}
    # Uma tarefa por passo de PASSOS, em cadeia, e o resumo no fim.
    assert set(dag.task_ids) == {*NOMES, "resumo"}
    for anterior, seguinte in zip(NOMES, [*NOMES[1:], "resumo"], strict=True):
        assert dag.get_task(anterior).downstream_task_ids == {seguinte}
    for nome in NOMES:
        tarefa = dag.get_task(nome)
        assert tarefa.trigger_rule == "all_done" and tarefa.retries == 1 and tarefa.on_failure_callback
        assert not tarefa.on_success_callback
    resumo = dag.get_task("resumo")
    assert resumo.trigger_rule == "all_done" and resumo.on_success_callback and not resumo.on_failure_callback
