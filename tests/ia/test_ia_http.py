from __future__ import annotations

import pytest
import requests

from data_aurora.ia.adapters.ia_http import (
    FACET_EVIDENCE_PATH,
    FACET_EVIDENCE_VERSION_PATH,
    SERVICE_KEY_HEADER,
    IaHttpAdapter,
)
from data_aurora.shared.domain.errors import ConfigError, ExtractionVersionMismatchError, UpstreamError


class FakeResponse:
    def __init__(self, status: int, body=None) -> None:
        self.status_code = status
        self._body = body

    def json(self):
        if self._body is None:
            raise ValueError("sem json")
        return self._body


class FakeSession:
    def __init__(self, response) -> None:
        self.response = response
        self.calls: list[tuple[str, str, dict]] = []

    def _reply(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        if isinstance(self.response, Exception):
            raise self.response
        return self.response

    def get(self, url, **kwargs):
        return self._reply("GET", url, **kwargs)

    def post(self, url, **kwargs):
        return self._reply("POST", url, **kwargs)


def adapter(session, base_url="https://ia.example/") -> IaHttpAdapter:
    return IaHttpAdapter(base_url, lambda: "chave-ia", 7, session=session)


def test_versao_envia_chave_e_le_campos():
    session = FakeSession(FakeResponse(200, {"extractionVersion": "v1", "rubricDigest": "r", "modelVersion": "m"}))
    version = adapter(session).extraction_version()
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("GET", f"https://ia.example{FACET_EVIDENCE_VERSION_PATH}")
    assert kwargs["headers"] == {SERVICE_KEY_HEADER: "chave-ia"} and kwargs["timeout"] == 7
    assert (version.extraction_version, version.rubric_digest, version.model_version) == ("v1", "r", "m")


def test_versao_sem_campo_ou_401_vira_upstream_error():
    with pytest.raises(UpstreamError):
        adapter(FakeSession(FakeResponse(200, {}))).extraction_version()
    with pytest.raises(UpstreamError) as err:
        adapter(FakeSession(FakeResponse(401, {"code": "unauthorized"}))).extraction_version()
    assert err.value.status == 401


def test_extracao_envia_corpo_sem_mudanca():
    corpo = {"conversationId": "c1", "extractionVersion": "v1", "responses": []}
    session = FakeSession(FakeResponse(200, {"conversationId": "c1", "rows": []}))
    assert adapter(session).extract(corpo) == {"conversationId": "c1", "rows": []}
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("POST", f"https://ia.example{FACET_EVIDENCE_PATH}")
    assert kwargs["json"] is corpo and kwargs["headers"] == {SERVICE_KEY_HEADER: "chave-ia"}


def test_extracao_409_versao_e_erro_proprio():
    session = FakeSession(FakeResponse(409, {"code": "extraction_version_mismatch", "detail": "x"}))
    with pytest.raises(ExtractionVersionMismatchError) as err:
        adapter(session).extract({"conversationId": "c1", "extractionVersion": "v-velha"})
    assert err.value.extraction_version == "v-velha"


def test_extracao_400_e_rede_viram_upstream_error():
    with pytest.raises(UpstreamError) as err:
        adapter(FakeSession(FakeResponse(400, {"code": "invalid_input"}))).extract({})
    assert err.value.status == 400 and "invalid_input" in str(err.value)
    with pytest.raises(UpstreamError):
        adapter(FakeSession(requests.Timeout("x"))).extract({})
    with pytest.raises(UpstreamError):
        adapter(FakeSession(FakeResponse(200))).extract({})  # corpo não-JSON


def test_url_so_e_exigida_na_chamada():
    def sem_url() -> str:
        raise ConfigError("configuração ausente: ia_api_url")

    session = FakeSession(FakeResponse(200, {}))
    ia = adapter(session, base_url=sem_url)
    with pytest.raises(ConfigError):
        ia.extraction_version()
    assert session.calls == []
