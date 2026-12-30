"""Injeção de dependência: único lugar que conhece as implementações concretas."""
from __future__ import annotations

from dataclasses import dataclass

from data_aurora.esteira import modelos_da_analise
from data_aurora.ia.adapters.ia_http import IaHttpAdapter
from data_aurora.ia.adapters.ia_lambda import (
    EVENT_FACET_INDICATORS,
    EVENT_HARD_SKILL_BAND,
    EVENT_HARD_SKILL_KNOWLEDGE,
    EVENT_HARD_SKILL_REFERENCE,
    EVENT_MANAGER_READING,
    EVENT_RESULT_ANALYSIS,
    IaModelHLambdaInvoker,
    IaRubricLambdaInvoker,
)
from data_aurora.people.adapters.people_http import PeopleHttpAdapter
from data_aurora.people.domain.entities import RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO
from data_aurora.people.services.calculate_facet_scores import CalculateFacetScores
from data_aurora.people.services.close_expired_collections import CloseExpiredCollections
from data_aurora.people.services.cycles_to_generate import CyclesToGenerate
from data_aurora.people.services.generate_facet_evidence import GenerateFacetEvidence
from data_aurora.people.services.generate_facet_indicators import GenerateFacetIndicators
from data_aurora.people.services.generate_facet_model_h import GenerateFacetModelH
from data_aurora.people.services.generate_facet_rubric_score import GenerateFacetRubricScore
from data_aurora.people.services.generate_facet_score import GenerateFacetScore
from data_aurora.people.services.generate_hard_skill_band import GenerateHardSkillBand
from data_aurora.people.services.generate_hard_skill_knowledge import GenerateHardSkillKnowledge
from data_aurora.people.services.generate_hard_skill_reference import GenerateHardSkillReference
from data_aurora.people.services.generate_manager_reading import GenerateManagerReading
from data_aurora.people.services.generate_result_analysis import COST_PER_EVOLUTION_USD, GenerateResultAnalysis
from data_aurora.people.services.send_deadline_reminders import SendDeadlineReminders
from data_aurora.shared.adapters.secrets_manager import SecretsManagerAdapter
from data_aurora.shared.adapters.ses_email import SesEmailAdapter
from data_aurora.shared.consumo_ia import MedidorConsumoIA
from data_aurora.shared.domain.errors import ConfigError
from data_aurora.shared.logging import get_logger
from data_aurora.shared.services.healthcheck import HealthCheck
from data_aurora.shared.services.notify_run import NotifyRun
from data_aurora.shared.settings import Settings, load_settings

logger = get_logger(__name__)


@dataclass(frozen=True)
class Container:
    settings: Settings
    healthcheck: HealthCheck
    close_expired_collections: CloseExpiredCollections
    send_deadline_reminders: SendDeadlineReminders
    generate_facet_evidence: GenerateFacetEvidence
    generate_facet_score: GenerateFacetScore
    generate_facet_rubric_score: GenerateFacetRubricScore
    generate_manager_reading: GenerateManagerReading
    generate_result_analysis: GenerateResultAnalysis
    # Esteira de geração (frente ESTEIRA): ciclos a gerar e consumo informado pela IA por passo.
    cycles_to_generate: CyclesToGenerate
    consumo_ia: MedidorConsumoIA
    # Minha Evolução (contrato EVOL): mesma esteira da análise, visão própria, depois da análise por pessoa.
    generate_minha_evolucao: GenerateResultAnalysis | None = None
    # Hard skill por faixa (pacote HARD): tempo 1 (referência) e tempo 2 (faixa da pessoa).
    generate_hard_skill_reference: GenerateHardSkillReference | None = None
    generate_hard_skill_band: GenerateHardSkillBand | None = None
    # Extração de indicadores (passos `indicadores_1|2|3`, opcionais por `ESTEIRA_NOTA_INDICADORES`).
    generate_facet_indicators: GenerateFacetIndicators | None = None
    # Conhecimento observado da hard skill (passo `conhecimento_hard`, fora da nota de rubrica).
    generate_hard_skill_knowledge: GenerateHardSkillKnowledge | None = None
    # Modelo E em sombra (passos `etapa_1_e`/`_2_e`/`_3_e`): o caso de uso do B com `result_model="e"`.
    generate_facet_rubric_score_e: GenerateFacetRubricScore | None = None
    # Notas A, C, D, F e G a partir dos indicadores gravados, sem LLM (passo `calcular_notas`).
    calculate_facet_scores: CalculateFacetScores | None = None
    # Modelo H em lote, pelo worker da IA (passo `modelo_h`).
    generate_facet_model_h: GenerateFacetModelH | None = None


def build_container(settings: Settings | None = None) -> Container:
    logger.info("Starting build_container")
    try:
        settings = settings or load_settings()
        settings.require("people_api_url")
        secrets = SecretsManagerAdapter(settings.aws_region)

        def people_service_key() -> str:
            settings.require("people_service_key_secret_id")
            secret = secrets.get_json(settings.people_service_key_secret_id)
            key = str(secret.get("provisioner_key") or secret.get("key") or "")
            if not key:
                raise ConfigError("segredo da chave de serviço do People sem o campo 'provisioner_key'")
            return key

        people = PeopleHttpAdapter(settings.people_api_url, people_service_key, settings.http_timeout_seconds)

        # A IA só é exigida quando chamada: as outras DAGs não precisam de IA_API_URL.
        def ia_api_url() -> str:
            settings.require("ia_api_url")
            return settings.ia_api_url

        def ia_service_key() -> str:
            settings.require("ia_service_key_secret_id")
            secret = secrets.get_json(settings.ia_service_key_secret_id)
            key = str(secret.get("service_key") or secret.get("key") or "")
            if not key:
                raise ConfigError("segredo da chave de serviço da IA sem o campo 'service_key'")
            return key

        rubric_invoker = (
            IaRubricLambdaInvoker(settings.ia_rubric_score_lambda, settings.aws_region)
            if settings.ia_rubric_score_lambda else None
        )
        # A leitura da conversa do gestor vai pela mesma Lambda de worker, com o evento `ia.manager.reading`.
        manager_reading_invoker = (
            IaRubricLambdaInvoker(settings.ia_rubric_score_lambda, settings.aws_region, event=EVENT_MANAGER_READING)
            if settings.ia_rubric_score_lambda else None
        )
        # A análise da Aurora também: o `worker_handler` da IA atende `ia.result.analysis` na mesma função.
        result_analysis_invoker = (
            IaRubricLambdaInvoker(settings.ia_rubric_score_lambda, settings.aws_region, event=EVENT_RESULT_ANALYSIS)
            if settings.ia_rubric_score_lambda else None
        )
        # Hard skill por faixa: os dois tempos também pela mesma Lambda de worker.
        hard_reference_invoker, hard_band_invoker = (
            (IaRubricLambdaInvoker(settings.ia_rubric_score_lambda, settings.aws_region,
                                   event=EVENT_HARD_SKILL_REFERENCE),
             IaRubricLambdaInvoker(settings.ia_rubric_score_lambda, settings.aws_region,
                                   event=EVENT_HARD_SKILL_BAND))
            if settings.ia_rubric_score_lambda else (None, None)
        )
        # Extração de indicadores: também pela mesma Lambda de worker, com o evento `ia.facet.indicators`.
        indicators_invoker = (
            IaRubricLambdaInvoker(settings.ia_rubric_score_lambda, settings.aws_region,
                                  event=EVENT_FACET_INDICATORS)
            if settings.ia_rubric_score_lambda else None
        )
        # Conhecimento observado da hard skill: também pela mesma Lambda de worker (`ia.hard_skill.knowledge`).
        knowledge_invoker = (
            IaRubricLambdaInvoker(settings.ia_rubric_score_lambda, settings.aws_region,
                                  event=EVENT_HARD_SKILL_KNOWLEDGE)
            if settings.ia_rubric_score_lambda else None
        )
        # Modelo H em lote: também pela mesma Lambda de worker (`kind: facet_model_h`); não existe rota HTTP.
        model_h_invoker = (
            IaModelHLambdaInvoker(settings.ia_rubric_score_lambda, settings.aws_region)
            if settings.ia_rubric_score_lambda else None
        )
        ia = IaHttpAdapter(ia_api_url, ia_service_key, settings.http_timeout_seconds, rubric_invoker=rubric_invoker,
                           manager_reading_invoker=manager_reading_invoker,
                           result_analysis_invoker=result_analysis_invoker,
                           hard_skill_reference_invoker=hard_reference_invoker,
                           hard_skill_band_invoker=hard_band_invoker,
                           facet_indicators_invoker=indicators_invoker,
                           hard_skill_knowledge_invoker=knowledge_invoker,
                           facet_model_h_invoker=model_h_invoker)
        # Soma o consumo que a IA informa nas respostas, por passo da esteira (D-07); não muda nenhuma chamada.
        ia = MedidorConsumoIA(ia)
        container = Container(
            settings=settings,
            healthcheck=HealthCheck([people]),
            close_expired_collections=CloseExpiredCollections(people),
            send_deadline_reminders=SendDeadlineReminders(people),
            generate_facet_evidence=GenerateFacetEvidence(people, ia),
            generate_facet_score=GenerateFacetScore(people, ia),
            generate_facet_rubric_score=GenerateFacetRubricScore(people, ia),
            generate_manager_reading=GenerateManagerReading(people, ia),
            # Onde a nota com indicadores está ligada (Modelos A, C e D), as análises desses modelos entram na fila
            # junto com as do oficial: nada depende de alguém abrir a tela do modelo. `ESTEIRA_ANALISE_MODELOS`
            # escolhe outros (E, F e G só entram se listados).
            generate_result_analysis=GenerateResultAnalysis(people, ia, shadow_models=modelos_da_analise()),
            cycles_to_generate=CyclesToGenerate(people),
            consumo_ia=ia,
            generate_minha_evolucao=GenerateResultAnalysis(
                people, ia, views=(RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO,), cost_per_analysis_usd=COST_PER_EVOLUTION_USD),
            generate_hard_skill_reference=GenerateHardSkillReference(people, ia),
            generate_hard_skill_band=GenerateHardSkillBand(people, ia),
            generate_facet_indicators=GenerateFacetIndicators(people, ia),
            generate_hard_skill_knowledge=GenerateHardSkillKnowledge(people, ia),
            generate_facet_rubric_score_e=GenerateFacetRubricScore(people, ia, result_model="e"),
            calculate_facet_scores=CalculateFacetScores(people, ia),
            generate_facet_model_h=GenerateFacetModelH(ia),
        )
        logger.info("Completed build_container")
        return container
    except Exception as exc:
        logger.error("Error in build_container: %s", exc)
        raise


def build_notifier(settings: Settings | None = None) -> NotifyRun:
    """Só o aviso por e-mail: não exige a configuração do People (usado nos callbacks da DAG)."""
    settings = settings or load_settings()
    return NotifyRun(
        SesEmailAdapter(settings.aws_region, settings.notify_sender),
        settings.notify_recipients,
        settings.notify_success,
        settings.environment,
    )
