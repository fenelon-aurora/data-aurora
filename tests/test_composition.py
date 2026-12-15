from __future__ import annotations

import pytest

from data_aurora.container import build_container
from data_aurora.shared.domain.errors import ConfigError
from data_aurora.shared.settings import load_settings


def test_settings_por_ambiente(monkeypatch):
    monkeypatch.setenv("DATA_ENVIRONMENT", "DEV")
    monkeypatch.setenv("PEOPLE_API_URL", " https://people.example/api/v1 ")
    settings = load_settings()
    assert settings.environment == "dev"
    assert settings.people_api_url == "https://people.example/api/v1"
    assert settings.http_timeout_seconds == 30.0


def test_ambiente_invalido(monkeypatch):
    monkeypatch.setenv("DATA_ENVIRONMENT", "staging")
    with pytest.raises(ConfigError):
        load_settings()


def test_container_exige_url_do_people():
    with pytest.raises(ConfigError):
        build_container()


def test_container_monta_sem_ler_segredo(monkeypatch):
    # O segredo só é lido quando a rota interna é chamada, não ao montar o container.
    monkeypatch.setenv("PEOPLE_API_URL", "https://people.example/api/v1")
    container = build_container()
    assert container.settings.people_service_key_secret_id == "grant/prod/people-provisioner"


def test_container_monta_evidencia_sem_exigir_ia(monkeypatch):
    # IA_API_URL só é exigida quando a DAG de evidência chama a IA.
    monkeypatch.setenv("PEOPLE_API_URL", "https://people.example/api/v1")
    monkeypatch.setenv("DATA_ENVIRONMENT", "dev")
    container = build_container()
    assert container.settings.ia_api_url == ""
    assert container.settings.ia_service_key_secret_id == "ia/dev/internal-service-key"
    with pytest.raises(ConfigError, match="ia_api_url"):
        container.generate_facet_evidence.execute()


def test_settings_da_ia(monkeypatch):
    monkeypatch.setenv("IA_API_URL", "https://ia.example/")
    monkeypatch.setenv("IA_SERVICE_KEY_SECRET_ID", "ia/prod/outra")
    settings = load_settings()
    assert settings.ia_api_url == "https://ia.example"
    assert settings.ia_service_key_secret_id == "ia/prod/outra"


def test_container_monta_a_leitura_do_gestor_pela_mesma_lambda(monkeypatch):
    from data_aurora.ia.adapters.ia_lambda import EVENT_MANAGER_READING

    monkeypatch.setenv("PEOPLE_API_URL", "https://people.example/api/v1")
    monkeypatch.setenv("IA_RUBRIC_SCORE_LAMBDA", "worker-dev")
    container = build_container()
    ia = container.generate_manager_reading._reader
    assert ia._manager_reading_invoker._event == EVENT_MANAGER_READING
    assert ia._manager_reading_invoker._function_name == "worker-dev"


def test_container_monta_a_analise_da_aurora_pela_mesma_lambda(monkeypatch):
    from data_aurora.ia.adapters.ia_lambda import EVENT_RESULT_ANALYSIS

    monkeypatch.setenv("PEOPLE_API_URL", "https://people.example/api/v1")
    container = build_container()
    # Sem a Lambda configurada, a análise vai pela rota HTTP.
    assert container.generate_result_analysis._analyst._result_analysis_invoker is None
    monkeypatch.setenv("IA_RUBRIC_SCORE_LAMBDA", "worker-dev")
    load_settings.cache_clear()
    ia = build_container().generate_result_analysis._analyst
    assert ia._result_analysis_invoker._event == EVENT_RESULT_ANALYSIS
    assert ia._result_analysis_invoker._function_name == "worker-dev"
    # Os outros invocadores não mudam de evento.
    assert ia._rubric_invoker._event == "ia.facet.rubric_score"
