"""Conhecimento observado da hard skill, passo próprio da esteira (`conhecimento_hard`), com fakes do People e da IA."""
from __future__ import annotations

import pytest

from data_aurora.ia.adapters.ia_http import (
    HARD_SKILL_KNOWLEDGE_PATH,
    HARD_SKILL_KNOWLEDGE_VERSION_PATH,
    IaHttpAdapter,
)
from data_aurora.people.adapters.people_http import PeopleHttpAdapter
from data_aurora.people.domain.entities import FacetEvidenceInput
from data_aurora.people.domain.hard_skill_knowledge import (
    HardSkillKnowledgeVersion,
    PendingHardSkillKnowledge,
    PendingHardSkillKnowledgeConversation,
    SaveHardSkillKnowledgeResult,
)
from data_aurora.people.services.generate_hard_skill_knowledge import (
    GenerateHardSkillKnowledge,
    hard_skill_knowledge_summary,
)
from data_aurora.shared.domain.entities import ExtractionVersion
from data_aurora.shared.domain.errors import ExtractionVersionMismatchError, UpstreamError

CICLO = "ciclo-1"
VERSAO = "kv-1"
EXTRACAO = "ev-1"
SEGREDO = "TEXTO-SENSIVEL-DO-COLABORADOR"


class FakePeople:
    def __init__(self, hards: dict[str, list[str]]) -> None:
        self.hards = hards  # conversa -> hard skills (competencyId) do perfil
        self.motivo: dict[str, tuple[str, tuple[str, ...] | None]] = {}
        self.atrasadas: set[str] = set()
        self.mudar_na_gravacao: set[str] = set()
        self.pendentes_pedidos: list[dict] = []
        self.entradas_pedidas: list[tuple[str, str]] = []
        self.puts: list[dict] = []

    def list_pending_hard_skill_knowledge(self, *, knowledge_version, cycle_id, limit=50):
        self.pendentes_pedidos.append({"knowledge_version": knowledge_version, "cycle_id": cycle_id, "limit": limit})
        pend = [PendingHardSkillKnowledgeConversation(c, cycle_id, "empresa", f"d-{c}", *self.motivo.get(c, ("nova",
                                                                                                           None)))
                for c in self.hards]
        return PendingHardSkillKnowledge(knowledge_version, len(pend), tuple(pend[:limit]))

    def get_facet_evidence_input(self, conversation_id, *, extraction_version):
        self.entradas_pedidas.append((conversation_id, extraction_version))
        if conversation_id in self.atrasadas:
            return FacetEvidenceInput(conversation_id, reason="not_eligible")
        items = [{"kind": "facet", "facetId": "f1", "competencyId": "soft"}]
        items += [{"kind": "hard", "competencyId": h, "name": "x"} for h in self.hards[conversation_id]]
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "cycleId": CICLO, "extractionVersion": extraction_version,
            "inputDigest": f"ev-{conversation_id}", "rubricInputDigest": f"d-{conversation_id}", "items": items,
            "responses": [{"evidenceId": "e1", "text": SEGREDO}], "questions": [], "coverage": [],
        })

    def save_hard_skill_knowledge(self, conversation_id, body):
        self.puts.append(body)
        if conversation_id in self.mudar_na_gravacao:
            return SaveHardSkillKnowledgeResult("conflict", current_digest="outro")
        return SaveHardSkillKnowledgeResult("created", rows=len(body["rows"]))


class FakeIa:
    def __init__(self, versao: str = VERSAO) -> None:
        self.versao = versao
        self.corpos: list[dict] = []
        self.falhar: dict[str, Exception] = {}  # competencyId -> erro da chamada inteira
        self.estado: dict[str, str] = {}

    def extraction_version(self) -> ExtractionVersion:
        return ExtractionVersion(EXTRACAO)

    def hard_skill_knowledge_version(self) -> HardSkillKnowledgeVersion:
        return HardSkillKnowledgeVersion(self.versao, "modelo-x")

    def hard_skill_knowledge(self, body: dict) -> dict:
        ids = list(body["competencyIds"])
        assert 1 <= len(ids) <= 8
        self.corpos.append(body)
        for c in ids:
            if c in self.falhar:
                raise self.falhar[c]
        if body["knowledgeVersion"] != self.versao:
            raise ExtractionVersionMismatchError("ia", body["knowledgeVersion"])
        rows = [{"competencyId": c, "estado": self.estado.get(c, "observado"), "justificativa": SEGREDO,
                 "faltou": "", "trechos": [{"evidenceId": "e1", "inicio": 0, "fim": 3}], "inputDigest": "x",
                 "motivoErro": None, "consumo": {"tentativas": 1, "tokensEntrada": 10, "tokensSaida": 2,
                                                 "segundos": 1.0}}
                for c in ids]
        return {"conversationId": body["conversationId"], "knowledgeVersion": self.versao, "model": "modelo-x",
                "rows": rows}


def _hards(n: int) -> list[str]:
    return [f"h{i:02d}" for i in range(n)]


def _rodar(people, ia, **kw):
    return GenerateHardSkillKnowledge(people, ia).execute(cycle_id=CICLO, **kw)


def test_pendentes_do_ciclo_lotes_de_8_e_um_put_por_conversa():
    people, ia = FakePeople({"c1": _hards(10)}), FakeIa()
    r = _rodar(people, ia)
    assert people.pendentes_pedidos == [{"knowledge_version": VERSAO, "cycle_id": CICLO, "limit": 20}]
    assert people.entradas_pedidas == [("c1", EXTRACAO)]
    assert [len(b["competencyIds"]) for b in ia.corpos] == [8, 2]
    corpo = ia.corpos[0]
    # A entrada do People vai sem mudança, mais `knowledgeVersion` e `competencyIds`.
    assert corpo["knowledgeVersion"] == VERSAO and corpo["inputDigest"] == "ev-c1"
    assert corpo["items"][0]["kind"] == "facet"
    assert len(people.puts) == 1
    put = people.puts[0]
    assert set(put) == {"conversationId", "inputDigest", "knowledgeVersion", "model", "rows"}
    assert (put["conversationId"], put["inputDigest"], put["knowledgeVersion"], put["model"]) == (
        "c1", "d-c1", VERSAO, "modelo-x")
    assert [row["competencyId"] for row in put["rows"]] == _hards(10)
    assert r.created == ("c1",) and r.llm_calls == 10 and r.estimated_cost_usd == 0.5
    assert r.rows_by_state == {"observado": 10}


def test_modo_contagem_nao_chama_a_ia_nem_grava():
    people, ia = FakePeople({"c1": ["sql"], "c2": ["sql"]}), FakeIa()
    r = _rodar(people, ia, dry_run=True)
    assert r.dry_run and r.pending_total == 2 and r.listed == ("c1", "c2")
    assert ia.corpos == [] and people.puts == [] and people.entradas_pedidas == []
    resumo = hard_skill_knowledge_summary(r, CICLO, 1.0)
    assert resumo["listed"] == 2 and resumo["llm_calls"] == 0


def test_conversa_sem_hard_skill_nao_chama_a_ia():
    people, ia = FakePeople({"c1": [], "c2": ["sql"]}), FakeIa()
    r = _rodar(people, ia)
    assert r.skipped == ("c1",) and r.without_hard_skill == ("c1",) and r.created == ("c2",)
    assert [b["conversationId"] for b in ia.corpos] == ["c2"] and len(people.puts) == 1


def test_so_conversas_sem_hard_skill_nao_e_falha():
    people, ia = FakePeople({"c1": [], "c2": []}), FakeIa()
    r = _rodar(people, ia)
    assert r.without_hard_skill == ("c1", "c2") and ia.corpos == [] and not r.errors


def test_409_da_ia_para_a_execucao():
    people, ia = FakePeople({"c1": ["sql"], "c2": ["sql"]}), FakeIa()
    ia.versao = "outra"  # a versão lida no começo ficou velha
    ia.hard_skill_knowledge_version = lambda: HardSkillKnowledgeVersion(VERSAO, "m")
    with pytest.raises(ExtractionVersionMismatchError):
        _rodar(people, ia)
    assert people.puts == []


def test_lote_que_falha_vira_erro_e_conversa_que_falha_nao_derruba_as_outras():
    people, ia = FakePeople({"c1": _hards(10), "c2": ["quebra"], "c3": ["sql"]}), FakeIa()
    ia.falhar["h09"] = UpstreamError("ia", "x", 503)  # segundo lote de c1
    ia.falhar["quebra"] = UpstreamError("ia", "x", 502)  # o único lote de c2
    r = _rodar(people, ia)
    assert r.created == ("c1", "c3") and r.errors == ("c2",) and r.with_row_errors == ("c1",)
    linhas = {row["competencyId"]: row for row in people.puts[0]["rows"]}
    assert linhas["h08"]["estado"] == "erro" and linhas["h08"]["motivoErro"] == "chamada falhou (HTTP 503)"
    assert linhas["h00"]["estado"] == "observado"
    assert [p["conversationId"] for p in people.puts] == ["c1", "c3"]
    assert r.rows_by_state == {"observado": 9, "erro": 2}


def test_entrada_nao_elegivel_e_conflito_no_put_seguem():
    people, ia = FakePeople({"c1": ["sql"], "c2": ["sql"], "c3": ["sql"]}), FakeIa()
    people.atrasadas.add("c1")
    people.mudar_na_gravacao.add("c2")
    r = _rodar(people, ia)
    assert r.skipped == ("c1",) and r.conflicts == ("c2",) and r.created == ("c3",)
    assert r.without_hard_skill == ()


def test_motivo_erro_repete_so_as_hard_skills_pedidas():
    people, ia = FakePeople({"c1": ["a", "b", "c"]}), FakeIa()
    people.motivo["c1"] = ("erro", ("b",))
    _rodar(people, ia)
    assert [b["competencyIds"] for b in ia.corpos] == [["b"]]


def test_teto_de_custo_para_de_pegar_conversas_novas():
    people, ia = FakePeople({"c1": _hards(3), "c2": _hards(3), "c3": _hards(3)}), FakeIa()
    r = _rodar(people, ia, max_cost_usd=0.15)
    # c1 gasta 3 × 0,05 = 0,15: o teto é atingido e nenhuma conversa nova começa.
    assert r.created == ("c1",) and r.not_reached == ("c2", "c3")
    assert hard_skill_knowledge_summary(r, CICLO, 0.15)["not_reached"] == 2


def test_todas_falhando_e_chave_recusada_param():
    people, ia = FakePeople({"c1": ["x"], "c2": ["x"]}), FakeIa()
    ia.falhar["x"] = UpstreamError("ia", "x", 500)
    with pytest.raises(UpstreamError, match="todas as 2"):
        _rodar(people, ia)
    ia.falhar["x"] = UpstreamError("ia", "x", 403)
    with pytest.raises(UpstreamError) as e:
        _rodar(people, ia)
    assert e.value.status == 403


def test_sem_ciclo_nada_a_fazer_e_parametros_invalidos():
    people, ia = FakePeople({"c1": ["sql"]}), FakeIa()
    r = GenerateHardSkillKnowledge(people, ia).execute(cycle_id=None)
    assert r.pending_total == 0 and people.pendentes_pedidos == [] and ia.corpos == []
    with pytest.raises(ValueError):
        _rodar(people, ia, limit=0)
    with pytest.raises(ValueError):
        _rodar(people, ia, max_cost_usd=0)
    with pytest.raises(ValueError):
        GenerateHardSkillKnowledge(people, ia, batch_size=9)


def test_nenhum_texto_no_log_nem_no_resumo(caplog):
    people, ia = FakePeople({"c1": ["sql"]}), FakeIa()
    with caplog.at_level("DEBUG"):
        r = _rodar(people, ia)
    assert SEGREDO not in caplog.text
    resumo = hard_skill_knowledge_summary(r, CICLO, 1.0)
    assert SEGREDO not in str(resumo)
    assert all(not isinstance(v, (list, tuple)) for v in resumo.values())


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


def test_adaptador_ia_http_e_lambda():
    s = Sessao(Resp(200, {"knowledgeVersion": VERSAO, "model": "m"}), Resp(200, {"conversationId": "c1", "rows": []}),
               Resp(409, {"code": "knowledge_version_mismatch"}), Resp(400, {"code": "too_many_competencies"}),
               Resp(200, {}))
    ia = IaHttpAdapter("https://ia.example", lambda: "k", 5, session=s)
    assert ia.hard_skill_knowledge_version() == HardSkillKnowledgeVersion(VERSAO, "m")
    assert s.calls[0][1] == f"https://ia.example{HARD_SKILL_KNOWLEDGE_VERSION_PATH}"
    assert ia.hard_skill_knowledge({"knowledgeVersion": VERSAO})["conversationId"] == "c1"
    assert s.calls[1][0] == "POST" and s.calls[1][1].endswith(HARD_SKILL_KNOWLEDGE_PATH)
    with pytest.raises(ExtractionVersionMismatchError):
        ia.hard_skill_knowledge({"knowledgeVersion": "velha"})
    with pytest.raises(UpstreamError) as e:
        ia.hard_skill_knowledge({"knowledgeVersion": VERSAO})
    assert e.value.status == 400
    with pytest.raises(UpstreamError):
        ia.hard_skill_knowledge_version()  # 200 sem knowledgeVersion

    corpos = []
    respostas = [(200, {"conversationId": "c1", "rows": []}), (409, {"code": "knowledge_version_mismatch"})]

    def invocar(body):
        corpos.append(body)
        return respostas.pop(0)

    pela_lambda = IaHttpAdapter("https://ia.example", lambda: "k", 5, session=Sessao(),
                                hard_skill_knowledge_invoker=invocar)
    assert pela_lambda.hard_skill_knowledge({"knowledgeVersion": VERSAO})["conversationId"] == "c1"
    with pytest.raises(ExtractionVersionMismatchError):
        pela_lambda.hard_skill_knowledge({"knowledgeVersion": VERSAO})
    assert len(corpos) == 2


def test_adaptador_people():
    s = Sessao(
        Resp(200, {"knowledgeVersion": VERSAO, "total": 3, "conversations": [
            {"conversationId": "c1", "cycleId": CICLO, "companyId": "e", "inputDigest": "d1", "motivo": "nova"},
            {"conversationId": "c2", "inputDigest": "d2", "motivo": "erro", "competencyIds": ["sql"]},
            {"sem": "id"},
        ]}),
        Resp(200, {"action": "created", "rows": 2}),
        Resp(409, {"code": "input_changed", "currentDigest": "novo"}),
        Resp(409, {"code": "not_eligible"}),
        Resp(200, {"action": "estranha"}),
    )
    people = PeopleHttpAdapter("https://p", lambda: "k", 5, session=s)
    pend = people.list_pending_hard_skill_knowledge(knowledge_version=VERSAO, cycle_id=CICLO, limit=10)
    assert s.calls[0][1] == f"https://p/internal/cycles/{CICLO}/hard-skill-knowledge/pending"
    assert s.calls[0][2]["params"] == {"knowledgeVersion": VERSAO, "limit": 10}
    assert s.calls[0][2]["headers"] == {"x-aurora-provisioner-key": "k"}
    assert pend.total == 3 and [c.conversation_id for c in pend.conversations] == ["c1", "c2"]
    assert pend.conversations[0].competency_ids is None and pend.conversations[1].competency_ids == ("sql",)
    assert pend.conversations[1].cycle_id == CICLO and pend.conversations[1].motivo == "erro"
    assert people.save_hard_skill_knowledge("c1", {}) == SaveHardSkillKnowledgeResult("created", rows=2)
    assert s.calls[1][0] == "PUT" and s.calls[1][1] == "https://p/internal/conversations/c1/hard-skill-knowledge"
    assert people.save_hard_skill_knowledge("c1", {}).action == "conflict"
    assert people.save_hard_skill_knowledge("c1", {}).action == "not_eligible"
    with pytest.raises(UpstreamError):
        people.save_hard_skill_knowledge("c1", {})


def test_container_monta_o_passo_pela_mesma_lambda(monkeypatch):
    from data_aurora.container import build_container
    from data_aurora.ia.adapters.ia_lambda import EVENT_HARD_SKILL_KNOWLEDGE
    from data_aurora.shared.settings import load_settings

    monkeypatch.setenv("PEOPLE_API_URL", "https://people.example/api/v1")
    monkeypatch.setenv("IA_RUBRIC_SCORE_LAMBDA", "worker-dev")
    load_settings.cache_clear()
    container = build_container()
    ia = container.generate_hard_skill_knowledge._ia
    assert EVENT_HARD_SKILL_KNOWLEDGE == "ia.hard_skill.knowledge"
    assert ia._hard_skill_knowledge_invoker._event == EVENT_HARD_SKILL_KNOWLEDGE
    assert ia._hard_skill_knowledge_invoker._function_name == "worker-dev"
    assert ia._rubric_invoker._event == "ia.facet.rubric_score"
    load_settings.cache_clear()
