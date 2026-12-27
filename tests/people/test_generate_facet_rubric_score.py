from __future__ import annotations

import pytest

from data_aurora.ia.adapters.ia_http import FACET_RUBRIC_SCORE_PATH, FACET_RUBRIC_SCORE_VERSION_PATH, IaHttpAdapter
from data_aurora.people.adapters.people_http import (
    FACET_RUBRIC_INPUT_PATH,
    FACET_RUBRIC_PENDING_PATH,
    FACET_RUBRIC_SAVE_PATH,
    PeopleHttpAdapter,
)
from data_aurora.people.domain.entities import (
    FacetEvidenceInput,
    PendingFacetRubricScore,
    PendingRubricConversation,
    SaveFacetRubricResult,
)
from data_aurora.people.services.generate_facet_rubric_score import GenerateFacetRubricScore
from data_aurora.shared.domain.entities import RubricScorerVersion
from data_aurora.shared.domain.errors import ExtractionVersionMismatchError, UpstreamError

VERSAO = "9aa9e6fcaec25836"
SEGREDO = "TEXTO-SENSIVEL-DO-COLABORADOR"


class FakePeople:
    """Reproduz as regras do People: pendentes por motivo, 409 de entrada e gravação que substitui ou mescla."""

    def __init__(self, facetas: dict[str, list[str]]) -> None:
        self.facetas = facetas  # conversa -> facetas de `items`
        self.hards: dict[str, list[str]] = {}  # conversa -> hard skills de `items` (competencyId)
        self.digest = {c: f"d-{c}" for c in facetas}
        self.gravado: dict[str, dict] = {}  # conversa -> {"versao", "digest", "linhas": {faceta: estado}}
        self.atrasadas: set[str] = set()  # 409 not_eligible na entrada
        self.mudar_na_gravacao: set[str] = set()  # 409 input_changed no PUT
        self.puts: list[dict] = []

    def list_pending_facet_rubric_score(self, *, rubric_score_version, cycle_id=None, limit=50):
        pend = []
        for c in self.facetas:
            g = self.gravado.get(c)
            erros = [f for f, e in (g or {}).get("linhas", {}).items() if e in ("erro", "erro_validacao")]
            if not g:
                motivo, ids = "nova", None
            elif g["versao"] != rubric_score_version:
                motivo, ids = "versao", None
            elif g["digest"] != self.digest[c]:
                motivo, ids = "entrada", None
            elif erros:
                motivo, ids = "erro", tuple(erros)
            else:
                continue
            pend.append(PendingRubricConversation(c, "ciclo", "empresa", self.digest[c], motivo, ids))
        return PendingFacetRubricScore(rubric_score_version, len(pend), tuple(pend[:limit]))

    def get_facet_rubric_score_input(self, conversation_id, *, rubric_score_version):
        if conversation_id in self.atrasadas:
            return FacetEvidenceInput(conversation_id, reason="not_eligible")
        items = [{"kind": "facet", "facetId": f} for f in self.facetas[conversation_id]]
        # Uma faceta com id de hard skill é ignorada; a hard skill de verdade (kind `hard`) entra só onde o teste pede.
        items += [{"kind": "facet", "facetId": "hard_conhecimento:y"}]
        items += [{"kind": "hard", "competencyId": h} for h in self.hards.get(conversation_id, [])]
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "rubricScoreVersion": rubric_score_version,
            "rubricInputDigest": self.digest[conversation_id], "items": items,
            "responses": [{"evidenceId": "e1", "source": "collaborator", "text": SEGREDO}], "questions": [],
            "rows": [],
        })

    def save_facet_rubric_score(self, conversation_id, body):
        self.puts.append(body)
        if conversation_id in self.mudar_na_gravacao or body["inputDigest"] != self.digest[conversation_id]:
            return SaveFacetRubricResult("conflict", current_digest="outro")
        g = self.gravado.get(conversation_id)
        novas = {r["facetId"]: r["estado"] for r in body["rows"]}
        if g and g["versao"] == body["rubricScoreVersion"] and g["digest"] == body["inputDigest"]:
            alvo = {f: e for f, e in novas.items()
                    if f not in g["linhas"] or g["linhas"][f] in ("erro", "erro_validacao")}
            if not alvo:
                return SaveFacetRubricResult("unchanged")
            g["linhas"].update(alvo)
            return SaveFacetRubricResult("merged", rows=len(alvo))
        acao = "replaced" if g else "created"
        self.gravado[conversation_id] = {"versao": body["rubricScoreVersion"], "digest": body["inputDigest"],
                                         "linhas": novas}
        return SaveFacetRubricResult(acao, rows=len(novas))


class FakeIa:
    def __init__(self, versao: str = VERSAO) -> None:
        self.versao = versao
        self.lotes: list[tuple[str, tuple[str, ...]]] = []
        self.estado: dict[str, str] = {}  # faceta -> estado forçado
        self.falhar_lote_com: dict[str, Exception] = {}  # faceta -> erro da chamada inteira

    def rubric_score_version(self) -> RubricScorerVersion:
        return RubricScorerVersion(self.versao, "avaliador_rubrica", "com_exemplos", "claude-sonnet-5-5", "rd")

    def rubric_score(self, body: dict) -> dict:
        ids = tuple(body["facetIds"])
        # A hard skill tem passo próprio (`conhecimento_hard`): nenhum `hard_conhecimento:*` sai do avaliador.
        assert 1 <= len(ids) <= 8 and not any(f.startswith("hard_conhecimento:") for f in ids)
        self.lotes.append((body["conversationId"], ids))
        for f in ids:
            if f in self.falhar_lote_com:
                raise self.falhar_lote_com[f]
        if body["rubricScoreVersion"] != self.versao:
            raise ExtractionVersionMismatchError("ia", body["rubricScoreVersion"])
        rows = []
        for f in ids:
            estado = self.estado.get(f, "com_evidencia")
            tentativas = 0 if estado == "nao_avaliada" else 1
            rows.append({"facetId": f, "estado": estado, "consumo": {"tentativas": tentativas}})
        return {"conversationId": body["conversationId"], "rubricScoreVersion": self.versao,
                "scorer": "avaliador_rubrica", "variant": "com_exemplos", "model": "claude-sonnet-5-5",
                "rubricDigest": "rd", "rows": rows}


def _facetas(n: int, prefixo: str = "f") -> list[str]:
    return [f"{prefixo}{i:02d}" for i in range(n)]


def test_conversa_nova_vai_inteira_num_put_so_em_lotes_de_8():
    people, ia = FakePeople({"c1": _facetas(19)}), FakeIa()
    r = GenerateFacetRubricScore(people, ia).execute()
    assert r.rubric_score_version == VERSAO and r.created == ("c1",)
    assert [len(ids) for _, ids in ia.lotes] == [8, 8, 3]
    assert len(people.puts) == 1 and len(people.puts[0]["rows"]) == 19
    put = people.puts[0]
    assert put["inputDigest"] == "d-c1" and put["rubricScoreVersion"] == VERSAO
    assert (put["scorer"], put["variant"], put["model"], put["rubricDigest"]) == (
        "avaliador_rubrica", "com_exemplos", "claude-sonnet-5-5", "rd")
    assert r.llm_calls == 19 and r.estimated_cost_usd == pytest.approx(0.95)
    # Segunda execução: nada pendente, nenhuma chamada.
    r2 = GenerateFacetRubricScore(people, ia).execute()
    assert r2.listed == () and len(ia.lotes) == 3


def test_erro_anterior_repete_so_as_facetas_em_erro():
    people, ia = FakePeople({"c1": _facetas(10)}), FakeIa()
    ia.estado.update({"f02": "erro", "f07": "erro_validacao", "f09": "nao_avaliada"})
    r = GenerateFacetRubricScore(people, ia).execute()
    assert r.created == ("c1",) and r.with_facet_errors == ("c1",)
    assert r.llm_calls == 9  # nao_avaliada não chamou o LLM
    ia.estado.clear()
    ia.lotes.clear()
    r2 = GenerateFacetRubricScore(people, ia).execute()
    assert ia.lotes == [("c1", ("f02", "f07"))]
    assert r2.merged == ("c1",) and r2.with_facet_errors == ()
    assert [x["facetId"] for x in people.puts[-1]["rows"]] == ["f02", "f07"]
    assert people.gravado["c1"]["linhas"]["f02"] == "com_evidencia"


def test_versao_ou_entrada_mudada_substitui_a_conversa_inteira():
    people, ia = FakePeople({"c1": _facetas(3)}), FakeIa()
    ia.estado["f01"] = "erro"
    GenerateFacetRubricScore(people, ia).execute()
    ia.estado.clear()
    ia.versao = "nova"
    ia.lotes.clear()
    r = GenerateFacetRubricScore(people, ia).execute()
    assert r.replaced == ("c1",) and ia.lotes == [("c1", ("f00", "f01", "f02"))]
    people.digest["c1"] = "d-outra"
    r2 = GenerateFacetRubricScore(people, ia).execute()
    assert r2.replaced == ("c1",) and len(people.puts[-1]["rows"]) == 3


def test_lote_que_falha_vira_erro_e_volta_na_proxima():
    people, ia = FakePeople({"c1": _facetas(12)}), FakeIa()
    ia.falhar_lote_com["f09"] = UpstreamError("ia", "timeout", 504)
    r = GenerateFacetRubricScore(people, ia).execute()
    assert r.created == ("c1",) and r.with_facet_errors == ("c1",) and r.errors == ()
    linhas = {x["facetId"]: x for x in people.puts[0]["rows"]}
    assert len(linhas) == 12 and linhas["f08"]["estado"] == "erro"
    assert linhas["f08"]["motivoErro"] == "chamada falhou (HTTP 504)"
    del ia.falhar_lote_com["f09"]
    ia.lotes.clear()
    r2 = GenerateFacetRubricScore(people, ia).execute()
    assert ia.lotes == [("c1", tuple(_facetas(12)[8:]))] and r2.merged == ("c1",)


def test_todos_os_lotes_falham_nao_grava_e_nao_derruba_as_outras():
    people, ia = FakePeople({"c1": _facetas(2, "a"), "c2": _facetas(2, "b")}), FakeIa()
    ia.falhar_lote_com["a00"] = UpstreamError("ia", "x", 502)
    r = GenerateFacetRubricScore(people, ia).execute()
    assert r.errors == ("c1",) and r.created == ("c2",)
    assert [p["conversationId"] for p in people.puts] == ["c2"]


def test_409_de_entrada_mudada_ou_evidencia_atrasada_pula_e_segue():
    people, ia = FakePeople({"c1": ["f"], "c2": ["f"], "c3": ["f"]}), FakeIa()
    people.atrasadas.add("c1")
    people.mudar_na_gravacao.add("c2")
    r = GenerateFacetRubricScore(people, ia).execute()
    assert r.skipped == ("c1",) and r.conflicts == ("c2",) and r.created == ("c3",)
    assert [c for c, _ in ia.lotes] == ["c2", "c3"]  # c1 nem chegou à IA


def test_teto_de_custo_para_de_pegar_conversas_novas():
    people, ia = FakePeople({f"c{i}": _facetas(10) for i in range(4)}), FakeIa()
    # 10 facetas x US$ 0,05 = US$ 0,50 por conversa; teto de 0,90 deixa começar só a segunda.
    r = GenerateFacetRubricScore(people, ia).execute(max_cost_usd=0.9)
    assert r.created == ("c0", "c1") and r.not_reached == ("c2", "c3") and r.budget_reached
    assert r.llm_calls == 20 and r.estimated_cost_usd == pytest.approx(1.0)
    assert {c for c, _ in ia.lotes} == {"c0", "c1"}


def test_limite_de_conversas_e_dry_run():
    people, ia = FakePeople({f"c{i}": ["f"] for i in range(5)}), FakeIa()
    r = GenerateFacetRubricScore(people, ia).execute(dry_run=True, limit=3)
    assert r.dry_run and r.listed == ("c0", "c1", "c2") and r.pending_total == 5
    assert people.puts == [] and ia.lotes == []
    r2 = GenerateFacetRubricScore(people, ia).execute(limit=2)
    assert r2.created == ("c0", "c1")
    with pytest.raises(ValueError):
        GenerateFacetRubricScore(people, ia).execute(limit=0)
    with pytest.raises(ValueError):
        GenerateFacetRubricScore(people, ia).execute(max_cost_usd=0)


def test_versao_mudada_no_meio_chave_recusada_e_todas_falhando_param():
    people, ia = FakePeople({"c1": ["f"], "c2": ["g"]}), FakeIa()
    ia.falhar_lote_com["f"] = ExtractionVersionMismatchError("ia", VERSAO)
    with pytest.raises(ExtractionVersionMismatchError):
        GenerateFacetRubricScore(people, ia).execute()
    ia.falhar_lote_com["f"] = UpstreamError("ia", "x", 401)
    with pytest.raises(UpstreamError):
        GenerateFacetRubricScore(people, ia).execute()
    ia.falhar_lote_com = {"f": UpstreamError("ia", "x", 500), "g": UpstreamError("ia", "x", 500)}
    with pytest.raises(UpstreamError, match="todas as 2"):
        GenerateFacetRubricScore(people, ia).execute()


def test_400_da_ia_vira_erro_da_conversa_sem_gravar():
    people, ia = FakePeople({"c1": _facetas(9), "c2": ["g"]}), FakeIa()
    ia.falhar_lote_com["f08"] = UpstreamError("ia", "too_many_facets", 400)
    r = GenerateFacetRubricScore(people, ia).execute()
    assert r.errors == ("c1",) and r.created == ("c2",)
    assert [p["conversationId"] for p in people.puts] == ["c2"]


def test_resposta_sem_a_linha_de_uma_faceta_vira_erro():
    class IaIncompleta(FakeIa):
        def rubric_score(self, body):
            out = super().rubric_score(body)
            return {**out, "rows": out["rows"][:-1]}

    people = FakePeople({"c1": ["a", "b"]})
    r = GenerateFacetRubricScore(people, IaIncompleta()).execute()
    assert r.with_facet_errors == ("c1",)
    assert people.puts[0]["rows"][1] == {"facetId": "b", "estado": "erro", "motivoErro": "sem linha na resposta da IA"}


def test_nenhum_texto_de_conversa_no_log(caplog):
    people, ia = FakePeople({"c1": ["f"], "c2": ["g"]}), FakeIa()
    people.mudar_na_gravacao.add("c2")
    ia.falhar_lote_com["f"] = UpstreamError("ia", "x", 503)
    with caplog.at_level("DEBUG"):
        GenerateFacetRubricScore(people, ia).execute()
    assert SEGREDO not in caplog.text


# ---- adaptadores HTTP ----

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
    s = Sessao(
        Resp(200, {"rubricScoreVersion": VERSAO, "scorer": "avaliador_rubrica", "variant": "com_exemplos",
                   "model": "m", "rubricDigest": "rd"}),
        Resp(200, {"conversationId": "c1", "rows": []}),
        Resp(409, {"code": "rubric_score_version_mismatch"}),
        Resp(400, {"code": "too_many_facets"}),
        Resp(200, {}),
    )
    ia = IaHttpAdapter("https://ia.example", lambda: "k", 5, session=s)
    v = ia.rubric_score_version()
    assert v == RubricScorerVersion(VERSAO, "avaliador_rubrica", "com_exemplos", "m", "rd")
    assert s.calls[0][1] == f"https://ia.example{FACET_RUBRIC_SCORE_VERSION_PATH}"
    assert ia.rubric_score({"rubricScoreVersion": VERSAO})["conversationId"] == "c1"
    assert s.calls[1][0] == "POST" and s.calls[1][1].endswith(FACET_RUBRIC_SCORE_PATH)
    assert s.calls[1][2]["headers"] == {"x-aurora-service-key": "k"}
    with pytest.raises(ExtractionVersionMismatchError):
        ia.rubric_score({"rubricScoreVersion": "velha"})
    with pytest.raises(UpstreamError) as e:
        ia.rubric_score({"rubricScoreVersion": VERSAO})
    assert e.value.status == 400
    with pytest.raises(UpstreamError):
        ia.rubric_score_version()  # 200 sem rubricScoreVersion


def test_adaptador_people():
    base = "https://people.example/api/v1"
    s = Sessao(
        Resp(200, {"rubricScoreVersion": VERSAO, "total": 3, "conversations": [
            {"conversationId": "c1", "cycleId": "y", "companyId": "e", "inputDigest": "d1", "motivo": "nova",
             "facetIds": None},
            {"conversationId": "c2", "inputDigest": "d2", "motivo": "erro", "facetIds": ["a", "b"]},
        ]}),
        Resp(200, {"conversationId": "c1", "rubricInputDigest": "d1"}),
        Resp(409, {"code": "not_eligible", "detail": "evidência atrasada"}),
        Resp(409, {"code": "input_changed", "currentDigest": "d9"}),
        Resp(409, {"code": "not_eligible"}),
        Resp(200, {"action": "merged", "rows": 2}),
        Resp(200, {"action": "outra"}),
    )
    p = PeopleHttpAdapter(base + "/", lambda: "k", 5, session=s)
    pend = p.list_pending_facet_rubric_score(rubric_score_version=VERSAO, cycle_id="y", limit=10)
    assert s.calls[0][1] == f"{base}{FACET_RUBRIC_PENDING_PATH}"
    assert s.calls[0][2]["params"] == {"rubricScoreVersion": VERSAO, "limit": 10, "cycleId": "y"}
    assert pend.total == 3
    assert pend.conversations[0] == PendingRubricConversation("c1", "y", "e", "d1", "nova", None)
    assert pend.conversations[1].motivo == "erro" and pend.conversations[1].facet_ids == ("a", "b")
    entrada = p.get_facet_rubric_score_input("c1", rubric_score_version=VERSAO)
    assert entrada.body == {"conversationId": "c1", "rubricInputDigest": "d1"}
    assert s.calls[1][1] == base + FACET_RUBRIC_INPUT_PATH.format(id="c1")
    assert s.calls[1][2]["params"] == {"rubricScoreVersion": VERSAO}
    assert p.get_facet_rubric_score_input("c1", rubric_score_version=VERSAO).reason == "not_eligible"
    conflito = p.save_facet_rubric_score("c1", {})
    assert (conflito.action, conflito.current_digest) == ("conflict", "d9")
    assert p.save_facet_rubric_score("c1", {}).action == "not_eligible"
    ok = p.save_facet_rubric_score("c1", {})
    assert (ok.action, ok.rows) == ("merged", 2)
    assert s.calls[5][0] == "PUT" and s.calls[5][1] == base + FACET_RUBRIC_SAVE_PATH.format(id="c1")
    with pytest.raises(UpstreamError):
        p.save_facet_rubric_score("c1", {})  # ação desconhecida


def test_adaptador_people_motivo_desconhecido():
    s = Sessao(Resp(200, {"conversations": [{"conversationId": "c1", "motivo": "outro"}]}))
    with pytest.raises(UpstreamError):
        PeopleHttpAdapter("https://p", lambda: "k", 5, session=s).list_pending_facet_rubric_score(
            rubric_score_version="v")


def test_hard_skill_nao_vai_para_a_ia_nem_para_o_put_da_rubrica():
    """Os itens `kind: hard` continuam na entrada, mas a nota de rubrica só avalia facetas (`kind: facet`)."""
    people, ia = FakePeople({"c1": ["a"], "c2": []}), FakeIa()
    people.hards["c1"] = ["sql", "python"]
    people.hards["c2"] = ["sql"]
    r = GenerateFacetRubricScore(people, ia).execute()
    assert ia.lotes == [("c1", ("a",))]
    assert [row["facetId"] for row in people.puts[0]["rows"]] == ["a"]
    # Conversa só com hard skill: nada para a rubrica, sem chamada à IA.
    assert r.skipped == ("c2",) and len(people.puts) == 1
    enviados = [f for _, lote in ia.lotes for f in lote] + [row["facetId"] for p in people.puts for row in p["rows"]]
    assert not any(f.startswith("hard_conhecimento:") for f in enviados)


def test_erro_anterior_de_hard_skill_nao_volta_para_a_rubrica():
    people, ia = FakePeople({"c1": ["a"]}), FakeIa()
    people.hards["c1"] = ["sql"]
    # Linha antiga gravada quando a hard skill ia junto: o pendente `erro` pede a faceta e a hard skill.
    people.gravado["c1"] = {"versao": VERSAO, "digest": "d-c1",
                            "linhas": {"a": "erro", "hard_conhecimento:sql": "erro"}}
    GenerateFacetRubricScore(people, ia).execute()
    assert ia.lotes == [("c1", ("a",))]
