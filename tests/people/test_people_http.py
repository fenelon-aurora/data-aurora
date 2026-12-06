from __future__ import annotations

import pytest
import requests

from data_aurora.people.adapters.people_http import (
    CLOSE_EXPIRED_PATH,
    DEADLINE_REMINDERS_PATH,
    FACET_EVIDENCE_PENDING_PATH,
    SERVICE_KEY_HEADER,
    PeopleHttpAdapter,
)
from data_aurora.shared.domain.errors import UpstreamError


class FakeResponse:
    def __init__(self, status: int, body: dict | None = None, raw: bool = False) -> None:
        self.status_code = status
        self._body = body or {}
        self._raw = raw  # corpo que não é JSON

    def json(self) -> dict:
        if self._raw:
            raise ValueError("não é JSON")
        return self._body


class FakeSession:
    def __init__(self, response: FakeResponse | Exception) -> None:
        self.response = response
        self.calls: list[tuple[str, str, dict]] = []

    def _reply(self, method: str, url: str, **kwargs):
        self.calls.append((method, url, kwargs))
        if isinstance(self.response, Exception):
            raise self.response
        return self.response

    def get(self, url, **kwargs):
        return self._reply("GET", url, **kwargs)

    def post(self, url, **kwargs):
        return self._reply("POST", url, **kwargs)

    def put(self, url, **kwargs):
        return self._reply("PUT", url, **kwargs)


def adapter(session: FakeSession) -> PeopleHttpAdapter:
    return PeopleHttpAdapter("https://people.example/api/v1/", lambda: "segredo", 5, session=session)


def test_close_expired_envia_chave_e_le_resultado():
    session = FakeSession(FakeResponse(200, {"closed_cycle_ids": ["c1", "c2"], "skipped": 3, "dry_run": True}))
    result = adapter(session).close_expired_collections(dry_run=True)
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("POST", f"https://people.example/api/v1{CLOSE_EXPIRED_PATH}")
    assert kwargs["headers"] == {SERVICE_KEY_HEADER: "segredo"}
    assert kwargs["json"] == {"dry_run": True}
    assert result.closed == 2 and result.skipped == 3 and result.dry_run is True


def test_close_due_campaigns_envia_chave_e_le_resultado():
    session = FakeSession(FakeResponse(200, {"closed_campaign_ids": ["k1"], "skipped": 2, "dry_run": False}))
    result = adapter(session).close_due_validation_campaigns(dry_run=False)
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("POST", "https://people.example/api/v1/internal/validation-campaigns/close-due")
    assert kwargs["headers"] == {SERVICE_KEY_HEADER: "segredo"}
    assert kwargs["json"] == {"dry_run": False}
    assert result.closed == 1 and result.closed_campaign_ids == ("k1",) and result.skipped == 2


def test_close_due_campaigns_erro_vira_upstream_error():
    with pytest.raises(UpstreamError) as err:
        adapter(FakeSession(FakeResponse(404))).close_due_validation_campaigns(dry_run=False)
    assert err.value.status == 404
    with pytest.raises(UpstreamError):
        adapter(FakeSession(requests.ConnectionError("x"))).close_due_validation_campaigns(dry_run=False)


def test_close_expired_erro_http_vira_upstream_error():
    with pytest.raises(UpstreamError) as err:
        adapter(FakeSession(FakeResponse(404))).close_expired_collections(dry_run=False)
    assert err.value.status == 404


def test_close_expired_falha_de_rede_vira_upstream_error():
    with pytest.raises(UpstreamError):
        adapter(FakeSession(requests.ConnectionError("x"))).close_expired_collections(dry_run=False)


def test_health_nao_lanca_e_informa_falha():
    assert adapter(FakeSession(FakeResponse(200))).health().ok is True
    falha = adapter(FakeSession(requests.Timeout("x"))).health()
    assert falha.ok is False and falha.detail == "Timeout"


def test_lembrete_de_prazo_envia_parametros_e_le_ciclos():
    body = {
        "cycles": [{
            "cycle_id": "c1", "company_id": "e1", "deadline_at": "2026-11-25T02:59:59.999Z",
            "collaborators": 2, "managers": 1, "sent": 3, "skipped": 0, "already_reminded": False,
        }],
        "days_before": 3, "dry_run": False,
    }
    session = FakeSession(FakeResponse(200, body))
    result = adapter(session).send_deadline_reminders(dry_run=False, days_before=3)
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("POST", f"https://people.example/api/v1{DEADLINE_REMINDERS_PATH}")
    assert kwargs["headers"] == {SERVICE_KEY_HEADER: "segredo"}
    assert kwargs["json"] == {"dry_run": False, "days_before": 3}
    assert result.sent == 3 and result.cycles[0].managers == 1 and result.dry_run is False


def test_lembrete_de_prazo_erro_http_vira_upstream_error():
    with pytest.raises(UpstreamError) as err:
        adapter(FakeSession(FakeResponse(500))).send_deadline_reminders(dry_run=False, days_before=3)
    assert err.value.status == 500
BASE = "https://people.example/api/v1"


def test_pendentes_envia_query_e_le_conversas():
    session = FakeSession(FakeResponse(200, {
        "extractionVersion": "v1", "total": 12,
        "conversations": [{"conversationId": "c1", "cycleId": "y1", "companyId": "e1", "inputDigest": "d1"}],
    }))
    result = adapter(session).list_pending_facet_evidence(extraction_version="v1", cycle_id="y1", limit=20)
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("GET", f"{BASE}{FACET_EVIDENCE_PENDING_PATH}")
    assert kwargs["params"] == {"extractionVersion": "v1", "cycleId": "y1", "limit": 20}
    assert kwargs["headers"] == {SERVICE_KEY_HEADER: "segredo"}
    assert result.total == 12 and result.conversations[0].conversation_id == "c1"
    assert result.conversations[0].input_digest == "d1"


def test_pendentes_sem_ciclo_nao_manda_cycle_id():
    session = FakeSession(FakeResponse(200, {"extractionVersion": "v1", "total": 0, "conversations": []}))
    adapter(session).list_pending_facet_evidence(extraction_version="v1")
    assert session.calls[0][2]["params"] == {"extractionVersion": "v1", "limit": 50}


def test_pendentes_erro_vira_upstream_error():
    with pytest.raises(UpstreamError) as err:
        adapter(FakeSession(FakeResponse(403))).list_pending_facet_evidence(extraction_version="v1")
    assert err.value.status == 403
    with pytest.raises(UpstreamError):
        adapter(FakeSession(requests.Timeout("x"))).list_pending_facet_evidence(extraction_version="v1")


def test_entrada_devolve_corpo_e_escapa_o_id():
    corpo = {"conversationId": "c/1", "responses": []}
    session = FakeSession(FakeResponse(200, corpo))
    result = adapter(session).get_facet_evidence_input("c/1", extraction_version="v1")
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("GET", f"{BASE}/internal/conversations/c%2F1/facet-evidence-input")
    assert kwargs["params"] == {"extractionVersion": "v1"}
    assert result.body == corpo and result.reason == ""


@pytest.mark.parametrize(("status", "code"), [(404, "not_found"), (409, "not_eligible")])
def test_entrada_nao_elegivel_e_resultado(status, code):
    result = adapter(FakeSession(FakeResponse(status, {"code": code}))).get_facet_evidence_input(
        "c1", extraction_version="v1"
    )
    assert result.body is None and result.reason == code


def test_entrada_outro_erro_vira_upstream_error():
    with pytest.raises(UpstreamError) as err:
        adapter(FakeSession(FakeResponse(500, raw=True))).get_facet_evidence_input("c1", extraction_version="v1")
    assert err.value.status == 500


@pytest.mark.parametrize("action", ["created", "replaced", "unchanged"])
def test_gravacao_le_acao(action):
    corpo = {"conversationId": "c1", "rows": []}
    session = FakeSession(FakeResponse(200, {"action": action, "rows": 13}))
    result = adapter(session).save_facet_evidence("c1", corpo)
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("PUT", f"{BASE}/internal/conversations/c1/facet-evidence")
    assert kwargs["json"] is corpo and kwargs["headers"] == {SERVICE_KEY_HEADER: "segredo"}
    assert result.action == action and result.rows == 13 and result.conflict is False


def test_gravacao_409_digest_e_resultado_tipado():
    session = FakeSession(FakeResponse(409, {"code": "input_digest_changed", "currentDigest": "novo"}))
    result = adapter(session).save_facet_evidence("c1", {})
    assert result.conflict is True and result.current_digest == "novo"


@pytest.mark.parametrize("resposta", [
    FakeResponse(409, {"code": "outro"}), FakeResponse(400, {"code": "invalid_body"}),
    FakeResponse(200, {"action": "talvez"}), FakeResponse(200, raw=True),
])
def test_gravacao_erros_viram_upstream_error(resposta):
    with pytest.raises(UpstreamError):
        adapter(FakeSession(resposta)).save_facet_evidence("c1", {})
