from __future__ import annotations

import pytest
import requests

from data_aurora.ia.adapters.ia_http import FACET_SCORE_PATH, FACET_SCORE_VERSION_PATH, IaHttpAdapter
from data_aurora.people.adapters.people_http import (
    FACET_SCORE_PENDING_PATH,
    FACET_SCORE_SAVE_PATH,
    PeopleHttpAdapter,
)
from data_aurora.people.domain.entities import (
    FacetEvidenceInput,
    PendingConversation,
    PendingFacetScore,
    SaveFacetEvidenceResult,
)
from data_aurora.people.services.generate_facet_score import GenerateFacetScore
from data_aurora.shared.domain.errors import ExtractionVersionMismatchError, UpstreamError

VERSAO = "00c7f9a692c5aa0f"


class FakePeople:
    def __init__(self, conversas: list[str]) -> None:
        self.conversas = conversas
        self.ativas: dict[str, tuple[str, str]] = {}
        self.nao_elegiveis: set[str] = set()
        self.evidencia_mudou: set[str] = set()
        self.gravados: list[dict] = []

    def list_pending_facet_score(self, *, score_version, cycle_id=None, limit=50):
        pend = [c for c in self.conversas if self.ativas.get(c) != (f"d-{c}", score_version)]
        return PendingFacetScore(score_version, len(pend),
                                 tuple(PendingConversation(c, "ciclo", "empresa", f"d-{c}") for c in pend[:limit]))

    def get_facet_score_input(self, conversation_id, *, score_version):
        if conversation_id in self.nao_elegiveis:
            return FacetEvidenceInput(conversation_id, reason="not_eligible")
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "companyId": "empresa", "scoreVersion": score_version,
            "extractionVersion": "x", "evidenceDigest": f"d-{conversation_id}", "rows": [],
        })

    def save_facet_score(self, conversation_id, body):
        self.gravados.append(body)
        if conversation_id in self.evidencia_mudou:
            return SaveFacetEvidenceResult("conflict", current_digest="outro")
        atual = (body["evidenceDigest"], body["scoreVersion"])
        if self.ativas.get(conversation_id) == atual:
            return SaveFacetEvidenceResult("unchanged", rows=1)
        acao = "replaced" if conversation_id in self.ativas else "created"
        self.ativas[conversation_id] = atual
        return SaveFacetEvidenceResult(acao, rows=1)


class FakeIa:
    def __init__(self, versao: str = VERSAO) -> None:
        self.versao = versao
        self.falhar: dict[str, Exception] = {}

    def score_version(self) -> str:
        return self.versao

    def score(self, body: dict) -> dict:
        if body["conversationId"] in self.falhar:
            raise self.falhar[body["conversationId"]]
        if body["scoreVersion"] != self.versao:
            raise ExtractionVersionMismatchError("ia", body["scoreVersion"])
        return {"conversationId": body["conversationId"], "extractionVersion": "x", "scoreVersion": self.versao,
                "scoreModel": "modelo_a", "rows": [{"facetId": "f", "status": "sem_evidencia"}]}


def test_gera_grava_e_repete_sem_mudanca():
    people, ia = FakePeople(["c1", "c2", "c3"]), FakeIa()
    people.nao_elegiveis.add("c3")
    r = GenerateFacetScore(people, ia).execute()
    assert r.score_version == VERSAO and r.created == ("c1", "c2") and r.skipped == ("c3",)
    assert people.gravados[0]["evidenceDigest"] == "d-c1"
    r2 = GenerateFacetScore(people, ia).execute()
    assert r2.listed == ("c3",) and r2.processed == ()


def test_dry_run_nao_grava():
    people = FakePeople(["c1"])
    r = GenerateFacetScore(people, FakeIa()).execute(dry_run=True)
    assert r.dry_run and r.listed == ("c1",) and people.gravados == []


def test_conflito_e_erro_por_conversa():
    people, ia = FakePeople(["c1", "c2", "c3"]), FakeIa()
    people.evidencia_mudou.add("c1")
    ia.falhar["c2"] = UpstreamError("ia", "window_vectors_missing", 409)
    r = GenerateFacetScore(people, ia).execute()
    assert r.conflicts == ("c1",) and r.errors == ("c2",) and r.created == ("c3",)


def test_todas_falham_ou_chave_recusada_param():
    people, ia = FakePeople(["c1"]), FakeIa()
    ia.falhar["c1"] = UpstreamError("ia", "x", 500)
    with pytest.raises(UpstreamError):
        GenerateFacetScore(people, ia).execute()
    ia.falhar["c1"] = UpstreamError("ia", "x", 401)
    with pytest.raises(UpstreamError):
        GenerateFacetScore(people, ia).execute()


class Resp:
    def __init__(self, status: int, body: dict | None = None) -> None:
        self.status_code, self._body = status, body or {}

    def json(self) -> dict:
        return self._body


class Sessao:
    def __init__(self, *respostas: Resp) -> None:
        self.respostas, self.calls = list(respostas), []

    def _r(self, method, url, **kw):
        self.calls.append((method, url, kw))
        return self.respostas.pop(0)

    def get(self, url, **kw):
        return self._r("GET", url, **kw)

    def post(self, url, **kw):
        return self._r("POST", url, **kw)

    def put(self, url, **kw):
        return self._r("PUT", url, **kw)


def test_adaptador_ia():
    s = Sessao(Resp(200, {"scoreVersion": VERSAO}), Resp(409, {"code": "score_version_mismatch"}),
               Resp(409, {"code": "window_vectors_missing"}))
    ia = IaHttpAdapter("https://ia.example", lambda: "k", 5, session=s)
    assert ia.score_version() == VERSAO
    assert s.calls[0][1] == f"https://ia.example{FACET_SCORE_VERSION_PATH}"
    with pytest.raises(ExtractionVersionMismatchError):
        ia.score({"scoreVersion": "velha"})
    with pytest.raises(UpstreamError) as e:
        ia.score({"scoreVersion": VERSAO})
    assert e.value.status == 409 and s.calls[2][1].endswith(FACET_SCORE_PATH)


def test_adaptador_people():
    base = "https://people.example/api/v1"
    s = Sessao(
        Resp(200, {"scoreVersion": VERSAO, "total": 3,
                   "conversations": [
                       {"conversationId": "c1", "cycleId": "y", "companyId": "e", "evidenceDigest": "d1"}]}),
        Resp(409, {"code": "evidence_changed", "currentDigest": "d2"}),
        Resp(200, {"action": "created", "rows": 4}),
    )
    p = PeopleHttpAdapter(base + "/", lambda: "k", 5, session=s)
    pend = p.list_pending_facet_score(score_version=VERSAO, limit=10)
    assert s.calls[0][1] == f"{base}{FACET_SCORE_PENDING_PATH}"
    assert s.calls[0][2]["params"] == {"scoreVersion": VERSAO, "limit": 10}
    assert pend.total == 3 and pend.conversations[0].input_digest == "d1"
    assert p.save_facet_score("c1", {}).conflict
    ok = p.save_facet_score("c1", {})
    assert (ok.action, ok.rows) == ("created", 4)
    assert s.calls[2][1] == base + FACET_SCORE_SAVE_PATH.format(id="c1")


def test_adaptador_people_rede():
    class Quebrada(Sessao):
        def get(self, url, **kw):
            raise requests.ConnectionError("x")

    with pytest.raises(UpstreamError):
        PeopleHttpAdapter("https://p", lambda: "k", 5, session=Quebrada()).list_pending_facet_score(score_version="v")
