"""Etapas 2 e 3 do avaliador (ia-aurora `docs/contracts/facet-rubric-score-stages.md` §3) e as partes da DAG
`people_generate_facet_rubric_stages` que não dependem do Airflow."""
from __future__ import annotations

import pytest

from data_aurora.ia.adapters.ia_http import FACET_RUBRIC_SCORE_VERSION_PATH, IaHttpAdapter
from data_aurora.people.adapters.people_http import (
    FACET_RUBRIC_INPUT_PATH,
    FACET_RUBRIC_PENDING_PATH,
    PeopleHttpAdapter,
)
from data_aurora.people.domain.entities import (
    FacetEvidenceInput,
    GenerateFacetRubricScoreResult,
    GenerateManagerReadingResult,
    PendingFacetRubricScore,
    PendingRubricConversation,
    SaveFacetRubricResult,
)
from data_aurora.people.services.facet_rubric_stages import (
    budget_exhausted_summary,
    manager_reading_summary,
    remaining_budget,
    run_totals,
    stage_summary,
)
from data_aurora.people.services.generate_facet_rubric_score import GenerateFacetRubricScore
from data_aurora.shared.domain.entities import RubricScorerVersion

SEGREDO = "TEXTO-SENSIVEL-DA-VALIDACAO"


class FakePeople:
    """Por etapa: pendentes, entrada com `facetIds` (só as com insumo novo; vazia = 409 `not_eligible`) e PUT."""

    def __init__(self, facetas_por_etapa: dict[int, dict[str, list[str]]]) -> None:
        self.facetas = facetas_por_etapa  # etapa -> conversa -> facetas com insumo novo
        self.gravado: dict[tuple[str, int], str] = {}  # (conversa, etapa) -> versão
        self.pedidos: list[tuple[str, str, int | None]] = []  # (rota, conversa, stage recebido)
        self.puts: list[dict] = []

    def list_pending_facet_rubric_score(self, *, rubric_score_version, cycle_id=None, limit=50, **kw):
        etapa = kw.get("stage", 1)
        self.pedidos.append(("pending", "", kw.get("stage")))
        pend = [PendingRubricConversation(c, "ciclo", "empresa", f"d{etapa}-{c}", "nova")
                for c in self.facetas.get(etapa, {}) if self.gravado.get((c, etapa)) != rubric_score_version]
        return PendingFacetRubricScore(rubric_score_version, len(pend), tuple(pend[:limit]))

    def get_facet_rubric_score_input(self, conversation_id, *, rubric_score_version, **kw):
        etapa = kw.get("stage", 1)
        self.pedidos.append(("input", conversation_id, kw.get("stage")))
        facetas = self.facetas[etapa][conversation_id]
        if not facetas:
            return FacetEvidenceInput(conversation_id, reason="not_eligible")
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "rubricScoreVersion": rubric_score_version,
            **({"stage": etapa} if etapa != 1 else {}),  # a entrada da etapa 1 não muda de formato
            "rubricInputDigest": f"d{etapa}-{conversation_id}",
            "items": [{"kind": "facet", "facetId": f} for f in ("x", "y", "z")],
            "previousScores": [{"facetId": f, "stage": etapa - 1, "nota": 3} for f in facetas],
            "managerExcerpts": [{"facetId": facetas[0], "evidenceId": "e", "text": SEGREDO, "scope": "team",
                                 "sense": "supports", "questionText": "Q"}],
            "managerValidation": [{"facetId": facetas[0], "evidenceId": "v", "text": SEGREDO, "action": "disagree",
                                   "stance": "contradicts"}] if etapa == 3 else [],
            "facetIds": facetas,
            "responses": [{"evidenceId": "e1", "text": SEGREDO}],
        })

    def save_facet_rubric_score(self, conversation_id, body):
        self.puts.append(body)
        etapa = body.get("stage", 1)
        anterior = self.gravado.get((conversation_id, etapa))
        self.gravado[(conversation_id, etapa)] = body["rubricScoreVersion"]
        return SaveFacetRubricResult("replaced" if anterior else "created", rows=len(body["rows"]))


class FakeIa:
    def __init__(self) -> None:
        self.versoes_pedidas: list[int | None] = []
        self.corpos: list[dict] = []

    def rubric_score_version(self, **kw) -> RubricScorerVersion:
        self.versoes_pedidas.append(kw.get("stage"))
        return RubricScorerVersion(f"v-etapa{kw.get('stage', 1)}", "avaliador_rubrica", "com_exemplos", "m", "rd")

    def rubric_score(self, body: dict) -> dict:
        self.corpos.append({k: v for k, v in body.items() if k in ("stage", "facetIds", "conversationId")})
        etapa = body.get("stage", 1)
        rows = []
        for f in body["facetIds"]:
            row = {"facetId": f, "estado": "com_evidencia", "stage": etapa, "travaEquipe": etapa == 2,
                   "textoRelevante": None, "relacao": None, "trechosGestor": [{"evidenceId": "e", "scope": "team"}],
                   "consumo": {"tentativas": 1}}
            if etapa == 3:
                relevante = f != "z"
                row.update(textoRelevante=relevante, relacao="contraria" if relevante else None)
                if not relevante:
                    row["estado"] = "sem_insumo"
            rows.append(row)
        return {"conversationId": body["conversationId"], "rubricScoreVersion": body["rubricScoreVersion"],
                "scorer": "avaliador_rubrica", "variant": "com_exemplos", "model": "m", "rubricDigest": "rd",
                "rows": rows}


def test_etapa_2_avalia_so_as_facetas_com_insumo_novo_e_leva_stage_em_tudo():
    people = FakePeople({2: {"c1": ["y"], "c2": []}})
    ia = FakeIa()
    r = GenerateFacetRubricScore(people, ia).execute(stage=2)
    assert r.stage == 2 and r.rubric_score_version == "v-etapa2"
    assert r.created == ("c1",) and r.skipped == ("c2",) and r.errors == ()  # c2: 409 not_eligible, sem falhar
    assert ia.versoes_pedidas == [2]
    assert {p[2] for p in people.pedidos} == {2}
    assert ia.corpos == [{"conversationId": "c1", "facetIds": ["y"], "stage": 2}]
    put = people.puts[0]
    assert put["stage"] == 2 and put["inputDigest"] == "d2-c1" and [x["facetId"] for x in put["rows"]] == ["y"]
    assert put["rows"][0]["travaEquipe"] is True
    assert r.llm_calls == 1


def test_etapa_3_sem_texto_relevante_volta_sem_insumo_e_vai_no_put():
    people = FakePeople({3: {"c1": ["x", "z"]}})
    ia = FakeIa()
    r = GenerateFacetRubricScore(people, ia).execute(stage=3)
    assert r.created == ("c1",) and r.with_facet_errors == ()
    estados = {x["facetId"]: (x["estado"], x["relacao"]) for x in people.puts[0]["rows"]}
    assert estados == {"x": ("com_evidencia", "contraria"), "z": ("sem_insumo", None)}
    # Segunda execução: nada pendente.
    assert GenerateFacetRubricScore(people, ia).execute(stage=3).listed == ()


def test_so_409_not_eligible_em_todas_nao_falha():
    people = FakePeople({2: {"c1": [], "c2": []}})
    r = GenerateFacetRubricScore(people, FakeIa()).execute(stage=2)
    assert r.skipped == ("c1", "c2") and r.llm_calls == 0 and not r.changed


def test_etapa_1_continua_sem_stage_em_nenhuma_chamada():
    people = FakePeople({1: {"c1": ["x"]}})
    ia = FakeIa()
    r = GenerateFacetRubricScore(people, ia).execute()
    assert r.stage == 1 and ia.versoes_pedidas == [None]
    assert {p[2] for p in people.pedidos} == {None}
    # Etapa 1 usa `items`, não `facetIds`, e o corpo da IA e o PUT não levam `stage`.
    assert ia.corpos == [{"conversationId": "c1", "facetIds": ["x", "y", "z"]}]
    assert "stage" not in people.puts[0]


def test_teto_dry_run_e_etapa_invalida():
    people = FakePeople({2: {f"c{i}": ["x", "y"] for i in range(4)}})
    ia = FakeIa()
    seco = GenerateFacetRubricScore(people, ia).execute(stage=2, dry_run=True)
    assert seco.dry_run and seco.stage == 2 and seco.pending_total == 4 and ia.corpos == []
    r = GenerateFacetRubricScore(people, ia).execute(stage=2, max_cost_usd=0.15)
    assert r.created == ("c0", "c1") and r.not_reached == ("c2", "c3")
    with pytest.raises(ValueError):
        GenerateFacetRubricScore(people, ia).execute(stage=4)


def test_nenhum_texto_de_conversa_ou_validacao_no_log(caplog):
    people = FakePeople({2: {"c1": ["x"]}, 3: {"c1": ["x", "z"]}})
    with caplog.at_level("DEBUG"):
        GenerateFacetRubricScore(people, FakeIa()).execute(stage=2)
        GenerateFacetRubricScore(people, FakeIa()).execute(stage=3)
    assert SEGREDO not in caplog.text
    assert "trava_equipe=1" in caplog.text and "sem_insumo=1" in caplog.text


# ---- adaptadores com `stage` ----

class Resp:
    def __init__(self, status: int, body: dict | None = None) -> None:
        self.status_code, self._body = status, body or {}

    def json(self) -> dict:
        return self._body


class Sessao:
    def __init__(self, *respostas: Resp) -> None:
        self.respostas, self.calls = list(respostas), []

    def get(self, url, **kw):
        self.calls.append(("GET", url, kw))
        return self.respostas.pop(0)


def test_adaptador_people_manda_stage_so_nas_etapas_2_e_3():
    s = Sessao(
        Resp(200, {"conversations": [{"conversationId": "c1", "motivo": "leitura_gestor"}]}),
        Resp(409, {"code": "not_eligible"}),
        Resp(200, {"conversations": []}),
    )
    p = PeopleHttpAdapter("https://p", lambda: "k", 5, session=s)
    pend = p.list_pending_facet_rubric_score(rubric_score_version="v2", limit=5, stage=2)
    assert s.calls[0][1] == "https://p" + FACET_RUBRIC_PENDING_PATH
    assert s.calls[0][2]["params"] == {"rubricScoreVersion": "v2", "limit": 5, "stage": 2}
    # Motivo fora da lista da etapa 1 é aceito nas etapas 2 e 3 (o contrato não fixa os motivos).
    assert pend.conversations[0].motivo == "leitura_gestor"
    entrada = p.get_facet_rubric_score_input("c1", rubric_score_version="v3", stage=3)
    assert entrada.reason == "not_eligible"
    assert s.calls[1][1] == "https://p" + FACET_RUBRIC_INPUT_PATH.format(id="c1")
    assert s.calls[1][2]["params"] == {"rubricScoreVersion": "v3", "stage": 3}
    p.list_pending_facet_rubric_score(rubric_score_version="v1")
    assert s.calls[2][2]["params"] == {"rubricScoreVersion": "v1", "limit": 50}


def test_adaptador_ia_pede_a_versao_da_etapa():
    s = Sessao(Resp(200, {"rubricScoreVersion": "v-2"}), Resp(200, {"rubricScoreVersion": "v-1"}))
    ia = IaHttpAdapter("https://ia", lambda: "k", 5, session=s)
    assert ia.rubric_score_version(stage=2).rubric_score_version == "v-2"
    assert s.calls[0][1] == "https://ia" + FACET_RUBRIC_SCORE_VERSION_PATH and s.calls[0][2]["params"] == {"stage": 2}
    ia.rubric_score_version()
    assert "params" not in s.calls[1][2]


# ---- partes da DAG ----

def test_teto_da_execucao_e_dividido_entre_os_passos():
    assert remaining_budget(10, []) == 10
    assert remaining_budget(10, [{"estimated_cost_usd": 2.5}, None, {"estimated_cost_usd": 3}]) == 4.5
    assert remaining_budget(1, [{"estimated_cost_usd": 1.4}]) == 0
    seco = budget_exhausted_summary("etapa_3", None, False, 10)
    assert seco["budget_exhausted"] and seco["estimated_cost_usd"] == 0 and not seco["changed"]


def test_resumos_so_com_ids_contagens_e_custo():
    leitura = manager_reading_summary(GenerateManagerReadingResult(
        "lv", 3, ("g1", "g2"), created=("g1",), errors=("g2",), rows_by_state={"com_trechos": 2},
        excerpts_by_scope={"team": 1}, llm_calls=2, estimated_cost_usd=0.1), "ciclo", 5.0)
    etapa = stage_summary(GenerateFacetRubricScoreResult(
        "v2", 1, ("c1",), skipped=("c1",), stage=2), None, 4.9)
    assert leitura["step"] == "manager_reading" and leitura["changed"] and leitura["errors"] == ["g2"]
    assert etapa["step"] == "stage_2" and etapa["skipped"] == ["c1"] and not etapa["changed"]
    totais = run_totals([leitura, etapa, None])
    assert totais == {"llm_calls": 2, "estimated_cost_usd": 0.1, "changed": True, "errors": 1,
                      "budget_exhausted": False}
    assert run_totals([budget_exhausted_summary("etapa_3", None, False, 1)])["budget_exhausted"] is True
