"""Hard skill por faixa em dois tempos (pacote HARD): referência por hard skill e faixa por pessoa, com fakes."""
from __future__ import annotations

import io
import json

import pytest

from data_aurora.ia.adapters.ia_http import (
    HARD_SKILL_BAND_PATH,
    HARD_SKILL_REFERENCE_PATH,
    HARD_SKILL_REFERENCE_VERSION_PATH,
    IaHttpAdapter,
)
from data_aurora.ia.adapters.ia_lambda import EVENT_HARD_SKILL_BAND, IaRubricLambdaInvoker
from data_aurora.people.adapters.people_http import (
    HARD_SKILL_BAND_PENDING_PATH,
    HARD_SKILL_REFERENCE_SAVE_PATH,
    PeopleHttpAdapter,
)
from data_aurora.people.domain.hard_skill import (
    HardSkillBandVersion,
    HardSkillInput,
    HardSkillReferenceVersion,
    PendingHardSkillBand,
    PendingHardSkillBands,
    PendingHardSkillReference,
    PendingHardSkillReferences,
    SaveHardSkillResult,
)
from data_aurora.people.services.generate_hard_skill_band import COST_PER_BAND_USD, GenerateHardSkillBand
from data_aurora.people.services.generate_hard_skill_reference import (
    COST_PER_REFERENCE_USD,
    GenerateHardSkillReference,
    hard_skill_reference_summary,
)
from data_aurora.shared.domain.errors import UpstreamError

SEGREDO = "TEXTO-SENSIVEL-DA-RESPOSTA"
RV, BV = "referencia_hard.1:aaa", "faixa_hard.1:bbb"


def ref(c: str, v: str = "v1") -> PendingHardSkillReference:
    return PendingHardSkillReference(v, c, ("ciclo",), f"d-{c}", "nova")


def item(conv: str, c: str = "sql") -> PendingHardSkillBand:
    return PendingHardSkillBand(conv, c, "ciclo", f"u-{conv}", f"d-{conv}", "nova")


class FakePeople:
    def __init__(self, refs=(), itens=(), espera: int = 0) -> None:
        self.refs, self.itens, self.espera = list(refs), list(itens), espera
        self.nao_elegivel: set[str] = set()
        self.conflito: set[str] = set()
        self.puts: list[tuple[str, dict]] = []
        self.pedidos: list[dict] = []

    def list_pending_hard_skill_references(self, *, reference_version, cycle_id=None, limit=50, retry_failed=False):
        self.pedidos.append({"v": reference_version, "ciclo": cycle_id, "limite": limit, "refazer": retry_failed})
        return PendingHardSkillReferences(reference_version, len(self.refs), tuple(self.refs[:limit]))

    def get_hard_skill_reference_input(self, pending):
        if pending.key in self.nao_elegivel:
            return HardSkillInput(pending.key, reason="not_found")
        return HardSkillInput(pending.key, body={"competencyId": pending.competency_id,
                                                  "inputDigest": pending.input_digest,
                                                  "targetProfileVersionId": pending.target_profile_version_id,
                                                  "description": SEGREDO})

    def save_hard_skill_reference(self, pending, body):
        if pending.key in self.conflito:
            return SaveHardSkillResult("conflict", "outro")
        self.puts.append((pending.key, body))
        return SaveHardSkillResult("saved")

    def list_pending_hard_skill_bands(self, *, band_version, reference_version, cycle_id=None, limit=50,
                                      retry_failed=False):
        self.pedidos.append({"v": band_version, "rv": reference_version, "ciclo": cycle_id, "refazer": retry_failed})
        return PendingHardSkillBands(band_version, len(self.itens), self.espera, tuple(self.itens[:limit]))

    def get_hard_skill_band_input(self, pending, *, band_version, reference_version):
        if pending.key in self.nao_elegivel:
            return HardSkillInput(pending.key, reason="not_eligible")
        return HardSkillInput(pending.key, body={"conversationId": pending.conversation_id,
                                                  "competencyId": pending.competency_id,
                                                  "inputDigest": pending.input_digest,
                                                  "responses": [{"text": SEGREDO}]})

    def save_hard_skill_band(self, pending, body):
        if pending.key in self.conflito:
            return SaveHardSkillResult("conflict", "outro")
        self.puts.append((pending.key, body))
        return SaveHardSkillResult("saved")


class FakeIa:
    def __init__(self) -> None:
        self.saidas: dict[str, dict | Exception] = {}
        self.chamadas = 0

    def hard_skill_reference_version(self):
        return HardSkillReferenceVersion(RV, "m", True)

    def hard_skill_band_version(self):
        return HardSkillBandVersion(BV, "m")

    def _saida(self, chave, padrao):
        self.chamadas += 1
        s = self.saidas.get(chave, padrao)
        if isinstance(s, Exception):
            raise s
        return s

    def hard_skill_reference(self, body):
        padrao = {"status": "ready", "competencyId": body["competencyId"], "inputDigest": body["inputDigest"],
                  "referenceVersion": RV, "knowledge": "public", "noPublicSource": False, "searches": 3,
                  "sources": [{"url": "https://exemplo.org"}], "consumption": {"attempts": 1}}
        return self._saida(body["competencyId"], padrao)

    def hard_skill_band(self, body):
        padrao = {"status": "ready", "conversationId": body["conversationId"], "competencyId": body["competencyId"],
                  "inputDigest": body["inputDigest"], "bandVersion": BV, "faixaIndicativa": "autonomous",
                  "trechos": [{"evidenceId": "e", "inicio": 0, "fim": 3}], "consumption": {"attempts": 1}}
        return self._saida(body["conversationId"], padrao)


# ---------------------------------------------------------------- tempo 1


def test_referencia_sem_pendentes():
    people, ia = FakePeople(), FakeIa()
    r = GenerateHardSkillReference(people, ia).execute(cycle_id="ciclo")
    assert r.pending_total == 0 and not r.listed and ia.chamadas == 0 and not r.errors
    assert people.pedidos[0]["v"] == RV and people.pedidos[0]["ciclo"] == "ciclo"


def test_referencia_dry_run_conta_e_preve_custo_sem_chamar():
    people, ia = FakePeople([ref("a"), ref("b"), ref("c")]), FakeIa()
    r = GenerateHardSkillReference(people, ia).execute(dry_run=True, retry_failed=True)
    assert r.dry_run and len(r.listed) == 3 and ia.chamadas == 0 and not people.puts
    assert r.projected_cost_usd == round(3 * COST_PER_REFERENCE_USD, 2)
    assert people.pedidos[0]["refazer"] is True


def test_referencia_caminho_feliz_grava_com_digest_do_people_e_conta_buscas(caplog):
    people, ia = FakePeople([ref("a"), ref("b")]), FakeIa()
    ia.saidas["b"] = {"status": "ready", "competencyId": "b", "inputDigest": "d-b", "knowledge": "internal",
                      "noPublicSource": True, "noPublicSourceReason": "internal_knowledge", "searches": 0}
    r = GenerateHardSkillReference(people, ia).execute()
    assert r.ready == ("v1:a", "v1:b") and r.searches == 3 and r.no_public_source == 1
    assert [p[1]["inputDigest"] for p in people.puts] == ["d-a", "d-b"]
    assert r.llm_calls == 2 and r.estimated_cost_usd == round(2 * COST_PER_REFERENCE_USD, 2)
    assert SEGREDO not in caplog.text
    resumo = hard_skill_reference_summary(r, "ciclo", 5.0)
    assert resumo["ready"] == 2 and resumo["searches"] == 3 and resumo["changed"]
    assert SEGREDO not in json.dumps(resumo)


def test_referencia_failed_da_ia_e_gravada_com_motivo():
    people, ia = FakePeople([ref("a")]), FakeIa()
    ia.saidas["a"] = {"status": "failed", "failureReason": "invalid_schema", "consumption": {"attempts": 2}}
    r = GenerateHardSkillReference(people, ia).execute()
    assert r.failed == ("v1:a",) and r.failure_reasons == {"invalid_schema": 1} and r.llm_calls == 2
    assert people.puts[0][1]["inputDigest"] == "d-a"


def test_referencia_entrada_nao_elegivel_e_conflito():
    people, ia = FakePeople([ref("a"), ref("b")]), FakeIa()
    people.nao_elegivel.add("v1:a")
    people.conflito.add("v1:b")
    r = GenerateHardSkillReference(people, ia).execute()
    assert r.skipped == ("v1:a",) and r.conflicts == ("v1:b",) and ia.chamadas == 1


def test_referencia_teto_de_custo():
    people, ia = FakePeople([ref("a"), ref("b"), ref("c")]), FakeIa()
    r = GenerateHardSkillReference(people, ia, cost_per_reference_usd=0.10).execute(max_cost_usd=0.15)
    assert r.ready == ("v1:a", "v1:b") and r.not_reached == ("v1:c",)


def test_referencia_erro_em_uma_nao_para_as_outras():
    people, ia = FakePeople([ref("a"), ref("b")]), FakeIa()
    ia.saidas["a"] = UpstreamError("ia", "falhou", 500)
    r = GenerateHardSkillReference(people, ia).execute()
    assert r.errors == ("v1:a",) and r.ready == ("v1:b",) and r.llm_calls == 2


def test_referencia_todas_com_erro_levanta():
    people, ia = FakePeople([ref("a")]), FakeIa()
    ia.saidas["a"] = UpstreamError("ia", "falhou", 500)
    with pytest.raises(UpstreamError):
        GenerateHardSkillReference(people, ia).execute()


def test_referencia_chave_recusada_para_a_execucao():
    people, ia = FakePeople([ref("a"), ref("b")]), FakeIa()
    ia.saidas["a"] = UpstreamError("ia", "chave", 401)
    with pytest.raises(UpstreamError):
        GenerateHardSkillReference(people, ia).execute()
    assert not people.puts


@pytest.mark.parametrize("campo,valor", [("referenceVersion", "outra"), ("inputDigest", "outro"),
                                         ("competencyId", "outra")])
def test_referencia_eco_divergente_e_erro_sem_gravar(campo, valor):
    people, ia = FakePeople([ref("a"), ref("b")]), FakeIa()
    saida = {"status": "ready", "competencyId": "a", "inputDigest": "d-a", "referenceVersion": RV}
    ia.saidas["a"] = {**saida, campo: valor}
    r = GenerateHardSkillReference(people, ia).execute()
    assert r.errors == ("v1:a",) and [p[0] for p in people.puts] == ["v1:b"]


# ---------------------------------------------------------------- tempo 2


def test_faixa_sem_pendentes_conta_espera_de_referencia():
    people, ia = FakePeople(espera=4), FakeIa()
    r = GenerateHardSkillBand(people, ia).execute(cycle_id="ciclo")
    assert r.pending_total == 0 and r.waiting_reference == 4 and ia.chamadas == 0
    assert people.pedidos[0] == {"v": BV, "rv": RV, "ciclo": "ciclo", "refazer": False}


def test_faixa_dry_run():
    people, ia = FakePeople(itens=[item("p1"), item("p2")], espera=1), FakeIa()
    r = GenerateHardSkillBand(people, ia).execute(dry_run=True)
    assert r.dry_run and len(r.listed) == 2 and r.waiting_reference == 1 and ia.chamadas == 0 and not people.puts
    assert r.projected_cost_usd == round(2 * COST_PER_BAND_USD, 2)


def test_faixa_caminho_feliz_conta_faixas_e_silencio_sem_chamada(caplog):
    people, ia = FakePeople(itens=[item("p1"), item("p2")]), FakeIa()
    ia.saidas["p2"] = {"status": "ready", "conversationId": "p2", "competencyId": "sql", "inputDigest": "d-p2",
                       "faixaIndicativa": None, "trechos": [], "consumption": {"attempts": 0}}
    r = GenerateHardSkillBand(people, ia).execute()
    assert r.ready == ("p1:sql", "p2:sql") and r.bands == {"autonomous": 1, "none": 1} and r.llm_calls == 1
    assert [p[1]["inputDigest"] for p in people.puts] == ["d-p1", "d-p2"]
    assert SEGREDO not in caplog.text


def test_faixa_failed_e_gravada():
    people, ia = FakePeople(itens=[item("p1")]), FakeIa()
    ia.saidas["p1"] = {"status": "failed", "failureReason": "no_valid_excerpt", "consumption": {"attempts": 2}}
    r = GenerateHardSkillBand(people, ia).execute()
    assert r.failed == ("p1:sql",) and r.failure_reasons == {"no_valid_excerpt": 1} and len(people.puts) == 1


def test_faixa_entrada_409_ignorada_e_erro_nao_para_os_outros():
    people, ia = FakePeople(itens=[item("p1"), item("p2"), item("p3")]), FakeIa()
    people.nao_elegivel.add("p1:sql")
    ia.saidas["p2"] = UpstreamError("ia", "falhou", 502)
    r = GenerateHardSkillBand(people, ia).execute()
    assert r.skipped == ("p1:sql",) and r.errors == ("p2:sql",) and r.ready == ("p3:sql",)


def test_faixa_teto_e_todas_com_erro():
    people, ia = FakePeople(itens=[item("p1"), item("p2")]), FakeIa()
    r = GenerateHardSkillBand(people, ia, cost_per_band_usd=1.0).execute(max_cost_usd=0.5)
    assert r.ready == ("p1:sql",) and r.not_reached == ("p2:sql",)
    ia.saidas["p1"] = UpstreamError("ia", "falhou", 500)
    with pytest.raises(UpstreamError):
        GenerateHardSkillBand(FakePeople(itens=[item("p1")]), ia).execute()


@pytest.mark.parametrize("campo,valor", [("bandVersion", "outra"), ("inputDigest", "outro"),
                                         ("faixaIndicativa", "expert"), ("conversationId", "outra")])
def test_faixa_eco_ou_faixa_invalida_e_erro(campo, valor):
    people, ia = FakePeople(itens=[item("p1"), item("p2")]), FakeIa()
    ia.saidas["p1"] = {"status": "ready", "conversationId": "p1", "competencyId": "sql", "inputDigest": "d-p1",
                       "bandVersion": BV, "faixaIndicativa": "advanced", campo: valor}
    r = GenerateHardSkillBand(people, ia).execute()
    assert r.errors == ("p1:sql",) and [p[0] for p in people.puts] == ["p2:sql"]


# ---------------------------------------------------------------- adaptadores


class Resp:
    def __init__(self, status: int, body) -> None:
        self.status_code, self._body = status, body

    def json(self):
        return self._body


class Sessao:
    def __init__(self, respostas: dict) -> None:
        self.respostas, self.chamadas = respostas, []

    def _ir(self, metodo, url, **kw):
        self.chamadas.append((metodo, url, kw))
        for caminho, resp in self.respostas.items():
            if url.endswith(caminho) or caminho in url:
                return resp
        return Resp(404, {"code": "not_found"})

    def get(self, url, **kw):
        return self._ir("GET", url, **kw)

    def put(self, url, **kw):
        return self._ir("PUT", url, **kw)

    def post(self, url, **kw):
        return self._ir("POST", url, **kw)


def test_people_http_lista_faixas_e_trata_conflito_da_referencia():
    sessao = Sessao({
        HARD_SKILL_BAND_PENDING_PATH: Resp(200, {"bandVersion": BV, "total": 1, "waitingReference": 2, "items": [
            {"conversationId": "c1", "competencyId": "sql", "cycleId": "k", "userId": "u", "inputDigest": "d"}]}),
        HARD_SKILL_REFERENCE_SAVE_PATH.format(v="v1", c="sql"): Resp(409, {"code": "input_changed",
                                                                          "currentDigest": "novo"}),
    })
    people = PeopleHttpAdapter("http://people", lambda: "k", session=sessao)
    p = people.list_pending_hard_skill_bands(band_version=BV, reference_version=RV, cycle_id="k", retry_failed=True)
    assert p.waiting_reference == 2 and p.items[0].key == "c1:sql"
    assert sessao.chamadas[0][2]["params"] == {"bandVersion": BV, "referenceVersion": RV, "limit": 50,
                                                "cycleId": "k", "retryFailed": "true"}
    s = people.save_hard_skill_reference(PendingHardSkillReference("v1", "sql"), {})
    assert s.action == "conflict" and s.current_digest == "novo"


def test_ia_http_versao_e_referencia_por_http():
    sessao = Sessao({
        HARD_SKILL_REFERENCE_VERSION_PATH: Resp(200, {"referenceVersion": RV, "model": "m", "webSearch": True}),
        HARD_SKILL_REFERENCE_PATH: Resp(200, {"status": "ready"}),
    })
    ia = IaHttpAdapter("http://ia", lambda: "k", session=sessao)
    v = ia.hard_skill_reference_version()
    assert v.reference_version == RV and v.web_search is True
    assert ia.hard_skill_reference({"x": 1}) == {"status": "ready"}


def test_ia_faixa_pela_lambda_com_o_evento_proprio():
    class Cliente:
        def invoke(self, **kw):
            self.payload = json.loads(kw["Payload"])
            return {"Payload": io.BytesIO(json.dumps({"statusCode": 200, "body": {"status": "ready"}}).encode())}

    cliente = Cliente()
    invoker = IaRubricLambdaInvoker("worker", "us-east-1", client=cliente, event=EVENT_HARD_SKILL_BAND)
    ia = IaHttpAdapter("http://ia", lambda: "k", session=Sessao({}), hard_skill_band_invoker=invoker)
    assert ia.hard_skill_band({"a": 1}) == {"status": "ready"}
    assert cliente.payload["evento"] == "ia.hard_skill.band"
    assert HARD_SKILL_BAND_PATH.endswith("/hard-skill-band")
