from __future__ import annotations

import io
import json

import pytest

from data_aurora.ia.adapters.ia_http import IaHttpAdapter
from data_aurora.ia.adapters.ia_lambda import EVENT_FACET_RUBRIC_SCORE, IaRubricLambdaInvoker
from data_aurora.shared.domain.errors import ExtractionVersionMismatchError, UpstreamError


class FakeLambda:
    def __init__(self, saida=None, function_error: str | None = None, exc: Exception | None = None) -> None:
        self.saida, self.function_error, self.exc = saida, function_error, exc
        self.calls: list[dict] = []

    def invoke(self, **kwargs):
        self.calls.append(kwargs)
        if self.exc:
            raise self.exc
        resp = {"Payload": io.BytesIO(json.dumps(self.saida).encode("utf-8"))}
        if self.function_error:
            resp["FunctionError"] = self.function_error
        return resp


def _adapter(fake: FakeLambda) -> IaHttpAdapter:
    def sem_http() -> str:
        raise AssertionError("a nota de rubrica não deveria passar pela rota HTTP")

    invoker = IaRubricLambdaInvoker("worker-dev", "us-east-1", fake)
    return IaHttpAdapter(sem_http, lambda: "chave", rubric_invoker=invoker)


def test_invoca_o_worker_com_o_evento_e_devolve_o_corpo():
    fake = FakeLambda({"statusCode": 200, "body": {"conversationId": "c-1", "rows": []}})
    assert _adapter(fake).rubric_score({"conversationId": "c-1"}) == {"conversationId": "c-1", "rows": []}
    chamada = fake.calls[0]
    assert chamada["FunctionName"] == "worker-dev"
    assert chamada["InvocationType"] == "RequestResponse"
    assert json.loads(chamada["Payload"]) == {"evento": EVENT_FACET_RUBRIC_SCORE, "body": {"conversationId": "c-1"}}


def test_versao_divergente_vira_o_mesmo_erro_da_rota_http():
    fake = FakeLambda({"statusCode": 409, "body": {"detail": "x", "code": "rubric_score_version_mismatch"}})
    with pytest.raises(ExtractionVersionMismatchError):
        _adapter(fake).rubric_score({"rubricScoreVersion": "v1"})


def test_outro_erro_do_worker_vira_upstream_com_o_status():
    fake = FakeLambda({"statusCode": 400, "body": {"detail": "x", "code": "invalid_input"}})
    with pytest.raises(UpstreamError) as erro:
        _adapter(fake).rubric_score({})
    assert erro.value.status == 400


def test_falha_da_funcao_ou_da_invocacao_vira_upstream():
    with pytest.raises(UpstreamError):
        _adapter(FakeLambda({"errorMessage": "timeout"}, function_error="Unhandled")).rubric_score({})
    with pytest.raises(UpstreamError):
        _adapter(FakeLambda(exc=RuntimeError("sem permissão"))).rubric_score({})


def test_worker_que_nao_conhece_o_evento_e_recusado():
    with pytest.raises(UpstreamError):
        _adapter(FakeLambda({"batchItemFailures": []})).rubric_score({})
