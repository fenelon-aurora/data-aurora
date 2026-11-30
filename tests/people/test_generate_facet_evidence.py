from __future__ import annotations

import logging

import pytest

from data_aurora.people.domain.entities import (
    FacetEvidenceInput,
    PendingConversation,
    PendingFacetEvidence,
    SaveFacetEvidenceResult,
)
from data_aurora.people.services.generate_facet_evidence import GenerateFacetEvidence
from data_aurora.shared.domain.entities import ExtractionVersion
from data_aurora.shared.domain.errors import ExtractionVersionMismatchError, UpstreamError

VERSAO = "3c9a000000000016"
TEXTO = "texto sigiloso do colaborador"


class FakePeople:
    """People em memória: pendente = sem linha ativa com o digest atual na versão pedida."""

    def __init__(self, conversas: list[str], digests: dict[str, str] | None = None) -> None:
        self.conversas = conversas
        self.digests = digests or {c: f"d-{c}" for c in conversas}
        self.ativas: dict[str, tuple[str, str]] = {}  # conversa -> (digest, versão)
        self.falhar_entrada: dict[str, UpstreamError] = {}
        self.nao_elegiveis: set[str] = set()
        self.mudar_digest_antes_de_gravar: set[str] = set()
        self.chamadas: list[tuple] = []

    def list_pending_facet_evidence(self, *, extraction_version, cycle_id=None, limit=50):
        self.chamadas.append(("pending", extraction_version, cycle_id, limit))
        pend = [c for c in self.conversas if self.ativas.get(c) != (self.digests[c], extraction_version)]
        return PendingFacetEvidence(
            extraction_version, len(pend),
            tuple(PendingConversation(c, "ciclo-1", "empresa-1", self.digests[c]) for c in pend[:limit]),
        )

    def get_facet_evidence_input(self, conversation_id, *, extraction_version):
        self.chamadas.append(("input", conversation_id))
        if conversation_id in self.falhar_entrada:
            raise self.falhar_entrada[conversation_id]
        if conversation_id in self.nao_elegiveis:
            return FacetEvidenceInput(conversation_id, reason="not_eligible")
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "extractionVersion": extraction_version,
            "inputDigest": self.digests[conversation_id], "responses": [{"text": TEXTO}],
        })

    def save_facet_evidence(self, conversation_id, body):
        self.chamadas.append(("put", conversation_id))
        if conversation_id in self.mudar_digest_antes_de_gravar:
            return SaveFacetEvidenceResult("conflict", current_digest="outro")
        atual = (body["inputDigest"], body["extractionVersion"])
        anterior = self.ativas.get(conversation_id)
        if anterior == atual:
            return SaveFacetEvidenceResult("unchanged", rows=len(body["rows"]))
        self.ativas[conversation_id] = atual
        return SaveFacetEvidenceResult("replaced" if anterior else "created", rows=len(body["rows"]))


class FakeIa:
    def __init__(self, versao: str = VERSAO) -> None:
        self.versao = versao
        self.extraidas: list[str] = []
        self.falhar: dict[str, Exception] = {}
        self.mudar_versao_apos = None  # mudar a versão depois de N extrações

    def extraction_version(self):
        return ExtractionVersion(self.versao, "3f6f300bb65a8018", "titan|1024")

    def extract(self, body):
        cid = body["conversationId"]
        if cid in self.falhar:
            raise self.falhar[cid]
        if self.mudar_versao_apos is not None and len(self.extraidas) >= self.mudar_versao_apos:
            raise ExtractionVersionMismatchError("ia", body["extractionVersion"])
        self.extraidas.append(cid)
        return {"conversationId": cid, "inputDigest": body["inputDigest"],
                "extractionVersion": body["extractionVersion"], "rows": [{"facetId": "f1"}, {"facetId": "f2"}]}


def test_processa_pendentes_e_segunda_execucao_nao_faz_nada():
    people, ia = FakePeople(["a", "b", "c"]), FakeIa()
    caso = GenerateFacetEvidence(people, ia)
    primeira = caso.execute(cycle_id=" ciclo-1 ", limit=10)
    assert primeira.created == ("a", "b", "c") and primeira.processed == ("a", "b", "c")
    assert primeira.extraction_version == VERSAO and primeira.changed is True
    assert people.chamadas[0] == ("pending", VERSAO, "ciclo-1", 10)

    segunda = caso.execute()
    assert segunda.listed == () and segunda.processed == () and segunda.changed is False
    assert ia.extraidas == ["a", "b", "c"]  # a IA não é chamada de novo


def test_rerun_com_tudo_igual_conta_sem_mudanca():
    # O People listou de novo (por exemplo, tentativa do Airflow antes de ver a gravação): o PUT diz unchanged.
    people, ia = FakePeople(["a", "b"]), FakeIa()
    GenerateFacetEvidence(people, ia).execute()
    people.list_pending_facet_evidence = lambda **kw: PendingFacetEvidence(
        VERSAO, 2, (PendingConversation("a"), PendingConversation("b"))
    )
    result = GenerateFacetEvidence(people, ia).execute()
    assert result.unchanged == ("a", "b") and result.processed == () and result.changed is False


def test_digest_mudou_substitui():
    people, ia = FakePeople(["a"]), FakeIa()
    GenerateFacetEvidence(people, ia).execute()
    people.digests["a"] = "novo"
    assert GenerateFacetEvidence(people, ia).execute().replaced == ("a",)


def test_conflito_409_e_contado_e_nao_para_as_outras():
    people = FakePeople(["a", "b"])
    people.mudar_digest_antes_de_gravar = {"a"}
    result = GenerateFacetEvidence(people, FakeIa()).execute()
    assert result.conflicts == ("a",) and result.created == ("b",) and result.changed is True


def test_erro_parcial_nao_para_as_outras(caplog):
    caplog.set_level(logging.INFO, logger="airflow.task.data_aurora")
    people, ia = FakePeople(["a", "b", "c", "d"]), FakeIa()
    people.falhar_entrada["a"] = UpstreamError("people", "timeout")
    ia.falhar["b"] = UpstreamError("ia", "recusado invalid_input", 400)
    people.nao_elegiveis = {"c"}
    result = GenerateFacetEvidence(people, ia).execute()
    assert result.errors == ("a", "b") and result.skipped == ("c",) and result.created == ("d",)
    # Nunca loga texto de colaborador.
    assert all(TEXTO not in r.getMessage() for r in caplog.records)
    assert any("conversa_id=a acao=erro" in r.getMessage() for r in caplog.records)


def test_todas_falharam_falha_a_execucao():
    people, ia = FakePeople(["a", "b"]), FakeIa()
    ia.falhar = {"a": UpstreamError("ia", "x", 502), "b": UpstreamError("ia", "x", 502)}
    with pytest.raises(UpstreamError, match="todas as 2"):
        GenerateFacetEvidence(people, ia).execute()


def test_chave_recusada_para_na_hora():
    people, ia = FakePeople(["a", "b"]), FakeIa()
    ia.falhar["a"] = UpstreamError("ia", "recusado unauthorized", 401)
    with pytest.raises(UpstreamError):
        GenerateFacetEvidence(people, ia).execute()
    assert ("input", "b") not in people.chamadas


def test_versao_mudou_no_meio_falha_na_hora():
    people, ia = FakePeople(["a", "b", "c"]), FakeIa()
    ia.mudar_versao_apos = 1
    with pytest.raises(ExtractionVersionMismatchError):
        GenerateFacetEvidence(people, ia).execute()
    assert ia.extraidas == ["a"]
    assert ("input", "c") not in people.chamadas


def test_dry_run_so_lista():
    people, ia = FakePeople(["a", "b"]), FakeIa()
    result = GenerateFacetEvidence(people, ia).execute(dry_run=True, limit=1)
    assert result.dry_run is True and result.listed == ("a",) and result.pending_total == 2
    assert [c[0] for c in people.chamadas] == ["pending"] and ia.extraidas == []
    assert result.changed is False


def test_resposta_de_outra_conversa_conta_como_erro():
    people, ia = FakePeople(["a", "b"]), FakeIa()
    original = ia.extract
    ia.extract = lambda body: {**original(body), "conversationId": "x"} if body["conversationId"] == "a" \
        else original(body)
    result = GenerateFacetEvidence(people, ia).execute()
    assert result.errors == ("a",) and result.created == ("b",)
    assert ("put", "a") not in people.chamadas


@pytest.mark.parametrize("limite", [0, 501])
def test_limite_fora_da_faixa(limite):
    with pytest.raises(ValueError):
        GenerateFacetEvidence(FakePeople([]), FakeIa()).execute(limit=limite)
