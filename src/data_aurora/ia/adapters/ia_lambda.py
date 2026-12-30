"""Invocação direta da Lambda de worker da IA para o avaliador de rubrica e a leitura da conversa do gestor.

A rota HTTP da IA corta em 24 s (API Gateway e Lambda de 30 s) e a avaliação de uma resposta longa passa disso.
O worker tem 300 s. A autorização é o IAM de quem invoca; nenhum texto vai para o log.
"""
from __future__ import annotations

import json
import logging
import time

from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import get_logger, log_event

logger = get_logger(__name__)

SERVICE = "ia"
EVENT_FACET_RUBRIC_SCORE = "ia.facet.rubric_score"
# Leitura da conversa do gestor (ia-aurora `docs/contracts/facet-rubric-score-stages.md` §2.2).
EVENT_MANAGER_READING = "ia.manager.reading"
# Análise da Aurora por pessoa (people-aurora `docs/contrato-resultados-v4.md` §3.5): mesma Lambda de worker.
EVENT_RESULT_ANALYSIS = "ia.result.analysis"
# Hard skill por faixa (ia-aurora `docs/contracts/hard-skill-band-internal.md`): tempo 1 (referência, com busca na
# internet) e tempo 2 (faixa da pessoa), na mesma Lambda de worker.
EVENT_HARD_SKILL_REFERENCE = "ia.hard_skill.reference"
EVENT_HARD_SKILL_BAND = "ia.hard_skill.band"
# Extração de indicadores (ia-aurora `docs/contracts/facet-indicators-internal.md`): mesma Lambda de worker.
EVENT_FACET_INDICATORS = "ia.facet.indicators"
# Conhecimento observado da hard skill (passo `conhecimento_hard`): mesma Lambda de worker.
EVENT_HARD_SKILL_KNOWLEDGE = "ia.hard_skill.knowledge"
# Modelo H em lote (ia-aurora `docs/contracts/facet-model-h-worker.md`): mesma Lambda, outro formato de evento.
KIND_FACET_MODEL_H = "facet_model_h"
READ_TIMEOUT_SECONDS = 310.0


class IaRubricLambdaInvoker:
    def __init__(
        self, function_name: str, region: str, client: object | None = None, *, event: str = EVENT_FACET_RUBRIC_SCORE
    ) -> None:
        self._function_name = function_name
        self._event = event
        self._region = region
        self._client = client

    def _lambda(self):
        if self._client is None:
            import boto3
            from botocore.config import Config

            # Sem nova tentativa automática: repetir a invocação repetiria as chamadas ao LLM.
            self._client = boto3.client("lambda", region_name=self._region, config=Config(
                read_timeout=READ_TIMEOUT_SECONDS, connect_timeout=10, retries={"max_attempts": 0}))
        return self._client

    def _payload(self, body: dict) -> dict:
        return {"evento": self._event, "body": body}

    def __call__(self, body: dict) -> tuple[int, dict]:
        """Devolve `(status, corpo)` no mesmo formato que a rota HTTP devolveria."""
        inicio = time.monotonic()
        payload = json.dumps(self._payload(body)).encode("utf-8")
        try:
            resp = self._lambda().invoke(FunctionName=self._function_name, InvocationType="RequestResponse",
                                         Payload=payload)
            bruto = resp["Payload"].read()
            falha = resp.get("FunctionError")
        except Exception as exc:  # noqa: BLE001 - falha de rede ou de permissão vira erro de upstream
            log_event(logger, "ia.lambda", logging.ERROR, funcao=self._function_name, evento_ia=self._event,
                      erro=type(exc).__name__,
                      latencia_ms=(time.monotonic() - inicio) * 1000)
            raise UpstreamError(SERVICE, f"lambda {self._function_name} {type(exc).__name__}") from exc
        latencia = (time.monotonic() - inicio) * 1000
        if falha:
            log_event(logger, "ia.lambda", logging.ERROR, funcao=self._function_name, evento_ia=self._event,
                      erro=str(falha),
                      latencia_ms=latencia)
            raise UpstreamError(SERVICE, f"lambda {self._function_name} {falha}")
        try:
            saida = json.loads(bruto)
        except ValueError as exc:
            raise UpstreamError(SERVICE, f"lambda {self._function_name} resposta não é JSON") from exc
        if not isinstance(saida, dict) or not isinstance(saida.get("body"), dict) or "statusCode" not in saida:
            # O worker antigo responde `batchItemFailures` a um evento que não conhece.
            raise UpstreamError(SERVICE, f"lambda {self._function_name} não reconhece o evento {self._event}")
        status = int(saida["statusCode"])
        log_event(logger, "ia.lambda", logging.INFO if status < 400 else logging.ERROR,
                  funcao=self._function_name, evento_ia=self._event, status=status, latencia_ms=latencia)
        return status, saida["body"]


class IaModelHLambdaInvoker(IaRubricLambdaInvoker):
    """Evento `facet_model_h`: os campos vão no próprio evento, com `kind`, sem `body`."""

    def __init__(self, function_name: str, region: str, client: object | None = None) -> None:
        super().__init__(function_name, region, client, event=KIND_FACET_MODEL_H)

    def _payload(self, body: dict) -> dict:
        return {**body, "kind": self._event}
