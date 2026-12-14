from __future__ import annotations

import io
import json

import pytest

from data_aurora.ia.adapters.ia_http import MANAGER_READING_PATH, MANAGER_READING_VERSION_PATH, IaHttpAdapter
from data_aurora.ia.adapters.ia_lambda import EVENT_MANAGER_READING, IaRubricLambdaInvoker
from data_aurora.people.adapters.people_http import (
    MANAGER_READING_INPUT_PATH,
    MANAGER_READING_PENDING_PATH,
    MANAGER_READING_SAVE_PATH,
    PeopleHttpAdapter,
)
from data_aurora.people.domain.entities import (
    FacetEvidenceInput,
    PendingConversation,
    PendingManagerReading,
    SaveManagerReadingResult,
)
from data_aurora.people.services.generate_manager_reading import GenerateManagerReading
from data_aurora.shared.domain.errors import UpstreamError

VERSAO = "leitura-v1"
SEGREDO = "TEXTO-SENSIVEL-DO-GESTOR"


class FakePeople:
    """Pendentes = conversa de gestor sem leitura, com outra versão ou outro digest; PUT por digest."""

    def __init__(self, conversas: list[str]) -> None:
        self.digest = {c: f"d-{c}" for c in conversas}
        self.gravado: dict[str, tuple[str, str]] = {}  # conversa -> (versão, digest)
        self.nao_concluidas: set[str] = set()  # 409 not_eligible na entrada
        self.mudar_na_gravacao: set[str] = set()  # 409 input_changed no PUT
        self.puts: list[dict] = []
        self.ciclos_pedidos: list[str | None] = []

    def list_pending_manager_readings(self, *, reading_version, cycle_id=None, limit=50):
        self.ciclos_pedidos.append(cycle_id)
        pend = [PendingConversation(c, "ciclo", "empresa", d) for c, d in self.digest.items()
                if self.gravado.get(c) != (reading_version, d)]
        return PendingManagerReading(reading_version, len(pend), tuple(pend[:limit]))

    def get_manager_reading_input(self, conversation_id):
        if conversation_id in self.nao_concluidas:
            return FacetEvidenceInput(conversation_id, reason="not_eligible")
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "cycleId": "ciclo", "companyId": "empresa", "managerUserId": "g1",
            "team": [{"userId": "u1", "name": "Ana"}, {"userId": "u2", "name": "Bia"}],
            "items": [{"facetId": "f1", "competencyId": "k1"}, {"facetId": "f2", "competencyId": "k1"}],
            "responses": [{"evidenceId": "e1", "questionId": "q1", "questionText": "Q", "text": SEGREDO}],
            "inputDigest": self.digest[conversation_id],
        })

    def save_manager_reading(self, conversation_id, body):
        self.puts.append(body)
        if conversation_id in self.mudar_na_gravacao or body["inputDigest"] != self.digest[conversation_id]:
            return SaveManagerReadingResult("conflict", current_digest="outro")
        chave = (body["readingVersion"], body["inputDigest"])
        anterior = self.gravado.get(conversation_id)
        if anterior == chave:
            return SaveManagerReadingResult("unchanged")
        self.gravado[conversation_id] = chave
        return SaveManagerReadingResult("replaced" if anterior else "created", rows=len(body["rows"]))


class FakeIa:
    def __init__(self) -> None:
        self.versao = VERSAO
        self.chamadas: list[str] = []
        self.falhar: dict[str, Exception] = {}
        self.estado_f2 = "sem_trechos"
        self.tentativas: int | None = 1

    def manager_reading_version(self) -> str:
        return self.versao

    def manager_reading(self, body: dict) -> dict:
        c = body["conversationId"]
        self.chamadas.append(c)
        if c in self.falhar:
            raise self.falhar[c]
        return {
            "conversationId": c, "inputDigest": body["inputDigest"], "readingVersion": self.versao,
            "rows": [
                {"facetId": "f1", "estado": "com_trechos", "motivoErro": "", "excerpts": [
                    {"evidenceId": "e1", "inicio": 0, "fim": 5, "scope": "person", "userId": "u1",
                     "sense": "supports"},
                    {"evidenceId": "e1", "inicio": 6, "fim": 9, "scope": "team", "userId": None,
                     "sense": "supports"},
                ]},
                {"facetId": "f2", "estado": self.estado_f2, "excerpts": [], "motivoErro": ""},
            ],
            "consumo": {"tentativas": self.tentativas} if self.tentativas is not None else None,
        }


def test_le_grava_e_na_segunda_execucao_nao_ha_pendentes():
    people, ia = FakePeople(["g1", "g2"]), FakeIa()
    r = GenerateManagerReading(people, ia).execute(cycle_id=" ciclo ")
    assert r.reading_version == VERSAO and r.created == ("g1", "g2") and r.errors == ()
    assert people.ciclos_pedidos == ["ciclo"]
    assert r.rows_by_state == {"com_trechos": 2, "sem_trechos": 2}
    assert r.excerpts_by_scope == {"person": 2, "team": 2}
    assert r.llm_calls == 2 and r.estimated_cost_usd == pytest.approx(0.10)
    # O PUT leva a saída da IA sem mudança.
    assert people.puts[0]["readingVersion"] == VERSAO and people.puts[0]["inputDigest"] == "d-g1"
    r2 = GenerateManagerReading(people, ia).execute()
    assert r2.listed == () and ia.chamadas == ["g1", "g2"]
    # Versão nova da leitura: substitui.
    ia.versao = "leitura-v2"
    r3 = GenerateManagerReading(people, ia).execute()
    assert r3.replaced == ("g1", "g2")


def test_conversa_nao_concluida_conflito_e_erro_da_ia_nao_derrubam_as_outras():
    people, ia = FakePeople(["g1", "g2", "g3", "g4"]), FakeIa()
    people.nao_concluidas.add("g1")
    people.mudar_na_gravacao.add("g2")
    ia.falhar["g3"] = UpstreamError("ia", "timeout", 504)
    r = GenerateManagerReading(people, ia).execute()
    assert r.skipped == ("g1",) and r.conflicts == ("g2",) and r.errors == ("g3",) and r.created == ("g4",)
    assert "g1" not in ia.chamadas
    assert [p["conversationId"] for p in people.puts] == ["g2", "g4"]
    assert r.llm_calls == 3  # g2, g3 (sem resposta: conta uma) e g4


def test_linha_em_erro_e_contada_e_resposta_incoerente_vira_erro_sem_gravar():
    people, ia = FakePeople(["g1"]), FakeIa()
    ia.estado_f2 = "erro"
    r = GenerateManagerReading(people, ia).execute()
    assert r.created == ("g1",) and r.with_facet_errors == ("g1",) and r.rows_by_state["erro"] == 1

    class IaOutroDigest(FakeIa):
        def manager_reading(self, body):
            return {**super().manager_reading(body), "inputDigest": "outro"}

    people2 = FakePeople(["g1", "g2"])
    with pytest.raises(UpstreamError, match="todas as 2"):
        GenerateManagerReading(people2, IaOutroDigest()).execute()
    assert people2.puts == []


def test_teto_de_custo_dry_run_e_parametros():
    people, ia = FakePeople([f"g{i}" for i in range(5)]), FakeIa()
    ia.tentativas = 4  # US$ 0,20 por conversa
    r = GenerateManagerReading(people, ia).execute(max_cost_usd=0.3)
    assert r.created == ("g0", "g1") and r.not_reached == ("g2", "g3", "g4") and r.budget_reached
    assert r.estimated_cost_usd == pytest.approx(0.4)
    seco = GenerateManagerReading(people, ia).execute(dry_run=True, limit=2)
    assert seco.dry_run and seco.listed == ("g2", "g3") and seco.pending_total == 3 and seco.llm_calls == 0
    assert len(ia.chamadas) == 2
    with pytest.raises(ValueError):
        GenerateManagerReading(people, ia).execute(limit=0)
    with pytest.raises(ValueError):
        GenerateManagerReading(people, ia).execute(max_cost_usd=0)


def test_chave_recusada_para_a_execucao():
    people, ia = FakePeople(["g1", "g2"]), FakeIa()
    ia.falhar["g1"] = UpstreamError("ia", "chave", 403)
    with pytest.raises(UpstreamError):
        GenerateManagerReading(people, ia).execute()
    assert ia.chamadas == ["g1"]


def test_nenhum_texto_de_conversa_no_log(caplog):
    people, ia = FakePeople(["g1", "g2"]), FakeIa()
    ia.falhar["g2"] = UpstreamError("ia", "x", 503)
    with caplog.at_level("DEBUG"):
        GenerateManagerReading(people, ia).execute()
    assert SEGREDO not in caplog.text and "Ana" not in caplog.text


# ---- adaptadores ----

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


def test_adaptador_people_leitura_do_gestor():
    base = "https://people.example/api/v1"
    s = Sessao(
        Resp(200, {"readingVersion": VERSAO, "total": 2, "conversations": [
            {"conversationId": "g1", "cycleId": "y", "companyId": "e", "inputDigest": "d1"}, {"x": 1}]}),
        Resp(200, {"conversationId": "g1", "inputDigest": "d1"}),
        Resp(404, {"code": "not_found"}),
        Resp(409, {"code": "not_eligible"}),
        Resp(409, {"code": "input_changed", "currentDigest": "d9"}),
        Resp(409, {"code": "not_eligible"}),
        Resp(200, {"action": "created", "rows": 3}),
        Resp(200, {"action": "merged"}),
        Resp(500, {}),
    )
    p = PeopleHttpAdapter(base, lambda: "k", 5, session=s)
    pend = p.list_pending_manager_readings(reading_version=VERSAO, cycle_id="y", limit=7)
    assert s.calls[0][1] == base + MANAGER_READING_PENDING_PATH
    assert s.calls[0][2]["params"] == {"readingVersion": VERSAO, "limit": 7, "cycleId": "y"}
    assert pend.total == 2 and pend.conversations == (PendingConversation("g1", "y", "e", "d1"),)
    assert p.get_manager_reading_input("g1").body == {"conversationId": "g1", "inputDigest": "d1"}
    assert s.calls[1][1] == base + MANAGER_READING_INPUT_PATH.format(id="g1")
    assert s.calls[1][2]["headers"] == {"x-aurora-provisioner-key": "k"}
    assert p.get_manager_reading_input("g1").reason == "not_found"
    assert p.get_manager_reading_input("g1").reason == "not_eligible"
    assert p.save_manager_reading("g1", {}) == SaveManagerReadingResult("conflict", current_digest="d9")
    assert p.save_manager_reading("g1", {}).action == "not_eligible"
    assert p.save_manager_reading("g1", {}) == SaveManagerReadingResult("created", rows=3)
    assert s.calls[6][0] == "PUT" and s.calls[6][1] == base + MANAGER_READING_SAVE_PATH.format(id="g1")
    with pytest.raises(UpstreamError):
        p.save_manager_reading("g1", {})  # ação desconhecida
    with pytest.raises(UpstreamError):
        p.save_manager_reading("g1", {})  # 500


def test_adaptador_ia_leitura_do_gestor_por_http():
    s = Sessao(Resp(200, {"readingVersion": VERSAO}), Resp(200, {"conversationId": "g1"}), Resp(400, {"code": "x"}),
               Resp(200, {}))
    ia = IaHttpAdapter("https://ia.example", lambda: "k", 5, session=s)
    assert ia.manager_reading_version() == VERSAO
    assert s.calls[0][1] == "https://ia.example" + MANAGER_READING_VERSION_PATH
    assert ia.manager_reading({"conversationId": "g1"}) == {"conversationId": "g1"}
    assert s.calls[1][0] == "POST" and s.calls[1][1].endswith(MANAGER_READING_PATH)
    with pytest.raises(UpstreamError) as e:
        ia.manager_reading({})
    assert e.value.status == 400
    with pytest.raises(UpstreamError):
        ia.manager_reading_version()  # 200 sem readingVersion


class FakeLambda:
    def __init__(self, saida) -> None:
        self.saida, self.calls = saida, []

    def invoke(self, **kwargs):
        self.calls.append(kwargs)
        return {"Payload": io.BytesIO(json.dumps(self.saida).encode("utf-8"))}


def test_adaptador_ia_leitura_do_gestor_por_invocacao_direta():
    def sem_http() -> str:
        raise AssertionError("a leitura do gestor não deveria passar pela rota HTTP")

    fake = FakeLambda({"statusCode": 200, "body": {"conversationId": "g1", "rows": []}})
    invoker = IaRubricLambdaInvoker("worker-dev", "us-east-1", fake, event=EVENT_MANAGER_READING)
    ia = IaHttpAdapter(sem_http, lambda: "k", manager_reading_invoker=invoker)
    assert ia.manager_reading({"conversationId": "g1"}) == {"conversationId": "g1", "rows": []}
    payload = json.loads(fake.calls[0]["Payload"])
    assert payload == {"evento": "ia.manager.reading", "body": {"conversationId": "g1"}}
    fake.saida = {"statusCode": 422, "body": {"code": "invalid"}}
    with pytest.raises(UpstreamError) as e:
        ia.manager_reading({"conversationId": "g1"})
    assert e.value.status == 422
    fake.saida = {"batchItemFailures": []}  # worker antigo, sem o evento
    with pytest.raises(UpstreamError, match="ia.manager.reading"):
        ia.manager_reading({"conversationId": "g1"})
