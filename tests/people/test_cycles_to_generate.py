"""Ciclos que a esteira de geração roda depois do encerramento das coletas (frente ESTEIRA)."""
from __future__ import annotations

from datetime import UTC, datetime

import pytest

from data_aurora.people.adapters.people_http import PeopleHttpAdapter
from data_aurora.people.domain.closed_collections import (
    LISTING_DONE,
    LISTING_ROUTE_UNAVAILABLE,
    ClosedCollection,
    ClosedCollectionsListing,
)
from data_aurora.people.services.cycles_to_generate import CyclesToGenerate
from data_aurora.shared.domain.errors import UpstreamError

AGORA = datetime(2026, 12, 15, 3, 5, tzinfo=UTC)


class FakeResponse:
    def __init__(self, status: int, body: dict | None = None) -> None:
        self.status_code = status
        self._body = body or {}

    def json(self) -> dict:
        return self._body


class FakeSession:
    def __init__(self, response: FakeResponse) -> None:
        self.response = response
        self.calls: list[tuple[str, str, dict]] = []

    def get(self, url, **kwargs):
        self.calls.append(("GET", url, kwargs))
        return self.response


def adapter(session: FakeSession) -> PeopleHttpAdapter:
    return PeopleHttpAdapter("https://people.example/api/v1/", lambda: "segredo", 5, session=session)


class FakePeople:
    def __init__(self, resposta: ClosedCollectionsListing | Exception) -> None:
        self.resposta = resposta
        self.pedidos: list[str | None] = []

    def list_closed_collections(self, *, closed_since: str | None = None) -> ClosedCollectionsListing:
        self.pedidos.append(closed_since)
        if isinstance(self.resposta, Exception):
            raise self.resposta
        return self.resposta


def test_junta_os_encerrados_agora_e_os_encerrados_a_mao_sem_repetir():
    people = FakePeople(ClosedCollectionsListing(LISTING_DONE, (
        ClosedCollection("manual", "2026-12-14T15:00:00Z"), ClosedCollection("c-hoje", "2026-12-15T03:05:00Z"))))
    r = CyclesToGenerate(people).execute(just_closed=["c-hoje", " "], days=3, now=AGORA)
    assert r.cycle_ids == ("manual", "c-hoje") and r.just_closed == 1 and r.listed == 2
    assert r.listing_status == LISTING_DONE
    assert people.pedidos == ["2026-12-12T03:05:00Z"]


def test_rota_nao_publicada_ou_com_erro_segue_com_os_encerrados_agora():
    r = CyclesToGenerate(FakePeople(ClosedCollectionsListing(LISTING_ROUTE_UNAVAILABLE))).execute(
        just_closed=["c1"], now=AGORA)
    assert r.cycle_ids == ("c1",) and r.listing_status == LISTING_ROUTE_UNAVAILABLE
    r = CyclesToGenerate(FakePeople(UpstreamError("people", "erro", 500))).execute(just_closed=["c1"], now=AGORA)
    assert r.cycle_ids == ("c1",) and r.listing_status == "failed"


def test_chave_recusada_derruba_e_dias_zero_nao_consulta():
    with pytest.raises(UpstreamError):
        CyclesToGenerate(FakePeople(UpstreamError("people", "chave", 401))).execute(now=AGORA)
    people = FakePeople(UpstreamError("people", "não deveria", 500))
    assert CyclesToGenerate(people).execute(just_closed=["c1"], days=0).cycle_ids == ("c1",)
    assert people.pedidos == []
    with pytest.raises(ValueError):
        CyclesToGenerate(people).execute(days=61)


def test_adaptador_http_da_listagem():
    session = FakeSession(FakeResponse(200, {"cycles": [{"cycle_id": "c1", "company_id": "e", "closed_at": "x"},
                                                        {"company_id": "sem-id"}], "checked_at": "y"}))
    r = adapter(session).list_closed_collections(closed_since="2026-12-12T03:05:00Z")
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("GET", "https://people.example/api/v1/internal/cycles/collection-closed")
    assert kwargs["params"] == {"closed_since": "2026-12-12T03:05:00Z"}
    assert r.status == LISTING_DONE and r.cycles == (ClosedCollection("c1", "x"),)
    for status in (404, 405, 501):
        r = adapter(FakeSession(FakeResponse(status))).list_closed_collections()
        assert r.status == LISTING_ROUTE_UNAVAILABLE and r.cycles == ()
    with pytest.raises(UpstreamError):
        adapter(FakeSession(FakeResponse(401))).list_closed_collections()
