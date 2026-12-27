"""Etapas 2 e 3 da nota com indicadores (`generate_facet_indicator_stage_score`), com fakes do People e da IA."""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from data_aurora import esteira
from data_aurora.esteira import ContextoPasso, passos_da_esteira, rodar_esteira
from data_aurora.ia.adapters.ia_http import FACET_INDICATOR_SCORE_VERSION_PATH, IaHttpAdapter
from data_aurora.people.adapters.people_http import (
    FACET_SCORE_INPUT_PATH,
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
from data_aurora.people.services.generate_facet_indicator_stage_score import (
    GenerateFacetIndicatorStageScore,
    facet_indicator_stage_score_summary,
)
from data_aurora.shared.domain.errors import ExtractionVersionMismatchError, UpstreamError

FACETAS = [f"f{i}" for i in range(10)]  # dois lotes (8 + 2)
TEXTO = "fala sigilosa do gestor"


def versao(stage: int) -> str:
    return f"ind-s{stage}"


class FakePeople:
    def __init__(self, conversas: list[str], facetas: list[str] | None = None) -> None:
        self.conversas = conversas
        self.facetas = FACETAS if facetas is None else facetas
        self.ativas: dict[tuple[str, int], str] = {}
        self.nao_elegiveis: set[str] = set()
        self.gravacao_nao_elegivel: set[str] = set()
        self.gravados: list[dict] = []
        self.pedidos_pendentes: list[dict] = []
        self.pedidos_entrada: list[tuple[str, str, int]] = []

    def list_pending_facet_score(self, *, score_version, cycle_id=None, limit=50, stage=1):
        self.pedidos_pendentes.append({"score_version": score_version, "cycle_id": cycle_id, "limit": limit,
                                       "stage": stage})
        pend = [c for c in self.conversas if self.ativas.get((c, stage)) != score_version]
        return PendingFacetScore(score_version, len(pend),
                                 tuple(PendingConversation(c, "ciclo", "empresa", f"d-{c}") for c in pend[:limit]))

    def get_facet_score_input(self, conversation_id, *, score_version, stage=1):
        self.pedidos_entrada.append((conversation_id, score_version, stage))
        if conversation_id in self.nao_elegiveis:
            return FacetEvidenceInput(conversation_id, reason="not_eligible")
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "scoreVersion": score_version, "stage": stage,
            "extractionVersion": "ext-1", "evidenceDigest": f"d-{conversation_id}", "positionLevel": 3,
            "facetIds": list(self.facetas),
            "previous": [{"facetId": f, "stage": stage - 1, "indicadores": {"k2_a": 1}} for f in self.facetas],
            "managerExcerpts": [{"facetId": "f0", "evidenceId": "g1", "text": TEXTO, "scope": "person",
                                 "sense": "supports", "questionText": "?"}],
            "managerValidation": [],
        })

    def get_facet_rubric_score_input(self, conversation_id, *, rubric_score_version, stage=1):
        # Os textos da conversa do colaborador (a mesma entrada que a etapa 1 da nota com indicadores usa).
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "rubricScoreVersion": rubric_score_version,
            "responses": [{"evidenceId": "e1", "source": "collaborator", "text": TEXTO}],
            "questions": [{"questionId": "q1", "text": "?", "facetIds": list(self.facetas)}],
            "items": [{"kind": "facet", "facetId": f} for f in self.facetas],
            "rows": [{"facetId": f, "status": "com_evidencia", "excerpts": []} for f in self.facetas],
        })

    def save_facet_score(self, conversation_id, body):
        self.gravados.append(body)
        if conversation_id in self.gravacao_nao_elegivel:
            return SaveFacetEvidenceResult("not_eligible")
        chave = (conversation_id, body["stage"])
        acao = "replaced" if chave in self.ativas else "created"
        self.ativas[chave] = body["scoreVersion"]
        return SaveFacetEvidenceResult(acao, rows=len(body["rows"]))


class FakeIa:
    def __init__(self) -> None:
        self.corpos: list[dict] = []
        self.pedidos_versao: list[int] = []
        self.sem_insumo: set[str] = set()
        self.trava: set[str] = set()
        self.falhas: dict[str, list[str]] = {}
        self.erro: dict[str, Exception] = {}

    def facet_indicator_score_version(self, stage: int = 1) -> str:
        self.pedidos_versao.append(stage)
        return versao(stage)

    def facet_indicator_score(self, body: dict) -> dict:
        self.corpos.append(body)
        cid = body["conversationId"]
        if cid in self.erro:
            raise self.erro[cid]
        if body["scoreVersion"] != versao(body["stage"]):
            raise ExtractionVersionMismatchError("ia", body["scoreVersion"])
        falhas = [f for f in body["facetIds"] if f in self.falhas.get(cid, [])]
        rows = []
        for f in body["facetIds"]:
            if f in falhas:
                continue
            if f in self.sem_insumo:
                rows.append({"facetId": f, "stage": body["stage"], "status": "sem_insumo", "nota": None,
                             "nivel": None, "textoRelevante": False, "travaEquipe": False, "tentativas": 1})
            else:
                rows.append({"facetId": f, "stage": body["stage"], "status": "com_nota", "nota": 3.0, "nivel": 3,
                             "indicadores": {"k2_a": 2}, "indicadoresNovos": {"k2_a": 2}, "contrariados": [],
                             "textoRelevante": True, "relacao": "confirma" if body["stage"] == 3 else None,
                             "travaEquipe": f in self.trava, "trechosGestor": [{"evidenceId": "g1", "scope": "person"}],
                             "tentativas": 1, "tokensEntrada": 100, "tokensSaida": 10})
        saida = {"conversationId": cid, "stage": body["stage"], "extractionVersion": "ext-1",
                 "scoreVersion": body["scoreVersion"], "scoreModel": "modelo_a_indicadores", "rubricDigest": "rd",
                 "rows": rows}
        if falhas:
            saida["falhas"] = falhas
        return saida


@pytest.mark.parametrize("stage", [2, 3])
def test_contagem_pede_versao_e_pendentes_da_etapa_sem_escrever(stage):
    people, ia = FakePeople(["c1", "c2", "c3"]), FakeIa()
    r = GenerateFacetIndicatorStageScore(people, ia).execute(stage=stage, cycle_id=" ciclo-1 ", limit=2,
                                                             dry_run=True)
    assert r.dry_run and r.stage == stage and r.score_version == versao(stage)
    assert r.pending_total == 3 and r.listed == ("c1", "c2")
    assert ia.pedidos_versao == [stage]
    assert people.pedidos_pendentes == [{"score_version": versao(stage), "cycle_id": "ciclo-1", "limit": 2,
                                         "stage": stage}]
    assert people.pedidos_entrada == [] and people.gravados == [] and ia.corpos == []
    assert r.llm_calls == 0 and r.estimated_cost_usd == 0


@pytest.mark.parametrize("stage", [1, 4, True])
def test_etapa_invalida(stage):
    with pytest.raises(ValueError):
        GenerateFacetIndicatorStageScore(FakePeople([]), FakeIa()).execute(stage=stage)


def test_lotes_corpo_da_entrada_sem_mudanca_e_gravacao_com_stage():
    people, ia = FakePeople(["c1"]), FakeIa()
    r = GenerateFacetIndicatorStageScore(people, ia).execute(stage=2)
    assert r.created == ("c1",) and r.errors == ()
    assert people.pedidos_entrada == [("c1", versao(2), 2)]
    assert [b["facetIds"] for b in ia.corpos] == [FACETAS[:8], FACETAS[8:]]
    corpo = ia.corpos[0]
    assert corpo["stage"] == 2 and corpo["scoreVersion"] == versao(2) and corpo["positionLevel"] == 3
    assert corpo["managerExcerpts"][0]["text"] == TEXTO and len(corpo["previous"]) == 10
    gravado = people.gravados[0]
    assert gravado["stage"] == 2 and gravado["scoreVersion"] == versao(2) and gravado["evidenceDigest"] == "d-c1"
    assert gravado["scoreModel"] == "modelo_a_indicadores" and gravado["extractionVersion"] == "ext-1"
    assert len(gravado["rows"]) == 10 and r.scored_rows == 10
    assert r.llm_calls == 10 and r.estimated_cost_usd == 0.1
    # Segunda execução: nada pendente na etapa, nada é chamado.
    ia2 = FakeIa()
    r2 = GenerateFacetIndicatorStageScore(people, ia2).execute(stage=2)
    assert r2.listed == () and ia2.corpos == []


def test_nao_elegivel_na_entrada_e_na_gravacao_conta_como_ignorada():
    people, ia = FakePeople(["c1", "c2", "c3"]), FakeIa()
    people.nao_elegiveis.add("c1")
    people.gravacao_nao_elegivel.add("c2")
    r = GenerateFacetIndicatorStageScore(people, ia).execute(stage=3)
    assert r.skipped == ("c1", "c2") and r.created == ("c3",) and r.errors == ()
    assert {b["conversationId"] for b in ia.corpos} == {"c2", "c3"}


def test_sem_insumo_nao_vai_como_nota_e_trava_equipe_e_contada():
    people, ia = FakePeople(["c1"]), FakeIa()
    ia.sem_insumo = {"f1", "f2"}
    ia.trava = {"f3"}
    r = GenerateFacetIndicatorStageScore(people, ia).execute(stage=2)
    gravado = people.gravados[0]
    assert {row["facetId"] for row in gravado["rows"]} == set(FACETAS) - {"f1", "f2"}
    assert r.sem_insumo_rows == 2 and r.team_lock_rows == 1 and r.scored_rows == 8
    resumo = facet_indicator_stage_score_summary(r, "ciclo", 1.0)
    assert resumo["sem_insumo_rows"] == 2 and resumo["team_lock_rows"] == 1 and resumo["stage"] == 2


def test_todas_sem_insumo_gravam_rows_vazio_para_registrar_a_execucao():
    people, ia = FakePeople(["c1"], facetas=["f0", "f1"]), FakeIa()
    ia.sem_insumo = {"f0", "f1"}
    r = GenerateFacetIndicatorStageScore(people, ia).execute(stage=3)
    assert people.gravados[0]["rows"] == [] and people.gravados[0]["stage"] == 3
    assert r.created == ("c1",) and r.sem_insumo_rows == 2 and r.scored_rows == 0


def test_sem_facetas_na_entrada_e_ignorada_sem_chamar_a_ia():
    people, ia = FakePeople(["c1"], facetas=[]), FakeIa()
    r = GenerateFacetIndicatorStageScore(people, ia).execute(stage=2)
    assert r.skipped == ("c1",) and ia.corpos == [] and people.gravados == []


def test_erro_num_item_nao_derruba_os_outros_e_nao_loga_texto(caplog):
    people, ia = FakePeople(["c1", "c2", "c3"]), FakeIa()
    ia.erro["c1"] = UpstreamError("ia", "x", 500)
    ia.falhas["c2"] = ["f9"]
    r = GenerateFacetIndicatorStageScore(people, ia).execute(stage=2)
    # c1: o primeiro lote (8 facetas) falhou na chamada; c2: uma faceta falhou na extração.
    assert r.errors == ("c1", "c2") and r.created == ("c3",) and r.failed_facets == 8 + 1
    assert [g["conversationId"] for g in people.gravados] == ["c3"]
    assert TEXTO not in caplog.text


def test_todas_falharem_versao_que_muda_e_chave_recusada_param():
    people, ia = FakePeople(["c1"]), FakeIa()
    ia.erro["c1"] = UpstreamError("ia", "x", 500)
    with pytest.raises(UpstreamError):
        GenerateFacetIndicatorStageScore(people, ia).execute(stage=2)
    ia.erro["c1"] = UpstreamError("ia", "x", 401)
    with pytest.raises(UpstreamError):
        GenerateFacetIndicatorStageScore(people, ia).execute(stage=2)
    ia.erro["c1"] = ExtractionVersionMismatchError("ia", "velha")
    with pytest.raises(ExtractionVersionMismatchError):
        GenerateFacetIndicatorStageScore(people, ia).execute(stage=2)


def test_teto_de_custo_nao_comeca_conversa_nova():
    people, ia = FakePeople(["c1", "c2", "c3"]), FakeIa()
    r = GenerateFacetIndicatorStageScore(people, ia).execute(stage=2, max_cost_usd=0.15)
    assert r.created == ("c1", "c2") and r.not_reached == ("c3",) and r.estimated_cost_usd == 0.2
    with pytest.raises(ValueError):
        GenerateFacetIndicatorStageScore(people, ia).execute(stage=2, max_cost_usd=0)


# --- adaptadores ---------------------------------------------------------------------------------------------------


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

    def request(self, method, url, **kw):
        return self._r(method, url, **kw)


def test_adaptador_ia_pede_versao_com_stage_so_nas_etapas_2_e_3():
    s = Sessao(Resp(200, {"scoreVersion": "v1"}), Resp(200, {"scoreVersion": "v2"}))
    ia = IaHttpAdapter("https://ia.example", lambda: "k", 5, session=s)
    assert ia.facet_indicator_score_version() == "v1" and ia.facet_indicator_score_version(stage=2) == "v2"
    assert s.calls[0][1].endswith(FACET_INDICATOR_SCORE_VERSION_PATH) and "stage" not in (s.calls[0][2].get("params")
                                                                                          or {})
    assert s.calls[1][2]["params"] == {"stage": 2}


def _people(sessao: Sessao) -> PeopleHttpAdapter:
    return PeopleHttpAdapter("https://people.example/api/v1", lambda: "k", 5, session=sessao)


def test_adaptador_people_manda_stage_e_trata_409_da_gravacao():
    s = Sessao(Resp(200, {"scoreVersion": "v2", "total": 1, "conversations": [{"conversationId": "c1"}]}),
               Resp(409, {"code": "not_eligible"}),
               Resp(409, {"code": "not_eligible"}),
               Resp(409, {"code": "not_eligible"}),
               Resp(200, {}),
               Resp(200, {}))
    people = _people(s)
    pend = people.list_pending_facet_score(score_version="v2", cycle_id="ciclo", limit=5, stage=2)
    assert pend.total == 1 and s.calls[0][1].endswith(FACET_SCORE_PENDING_PATH)
    assert s.calls[0][2]["params"] == {"scoreVersion": "v2", "limit": 5, "cycleId": "ciclo", "stage": 2}
    entrada = people.get_facet_score_input("c1", score_version="v2", stage=2)
    assert entrada.body is None and entrada.reason == "not_eligible"
    assert s.calls[1][1].endswith(FACET_SCORE_INPUT_PATH.format(id="c1"))
    assert s.calls[1][2]["params"] == {"scoreVersion": "v2", "stage": 2}
    assert people.save_facet_score("c1", {"stage": 3, "rows": []}).action == "not_eligible"
    assert s.calls[2][1].endswith(FACET_SCORE_SAVE_PATH.format(id="c1"))
    # Etapa 1 continua como antes: 409 `not_eligible` na gravação é erro.
    with pytest.raises(UpstreamError):
        people.save_facet_score("c1", {"rows": []})
    # Etapa 1 sem `stage` nos parâmetros.
    people.list_pending_facet_score(score_version="v1")
    assert "stage" not in s.calls[4][2]["params"]
    people.get_facet_score_input("c1", score_version="v1")
    assert s.calls[5][2]["params"] == {"scoreVersion": "v1"}


# --- passos da esteira ---------------------------------------------------------------------------------------------


def test_passos_das_etapas_so_com_a_variavel_depois_da_etapa_3_e_do_gestor():
    desligada = [p.nome for p in passos_da_esteira(False)]
    ligada = [p.nome for p in passos_da_esteira(True)]
    assert "nota_indicadores_etapa2" not in desligada and "nota_indicadores_etapa3" not in desligada
    i2, i3 = ligada.index("nota_indicadores_etapa2"), ligada.index("nota_indicadores_etapa3")
    assert ligada.index("nota_indicadores") < i2 and ligada.index("ler_gestor") < i2 and i3 == i2 + 1
    passos = {p.nome: p for p in passos_da_esteira(True)}
    assert passos["nota_indicadores_etapa2"].depende_de == ("nota_indicadores", "ler_gestor")
    assert passos["nota_indicadores_etapa3"].depende_de == ("nota_indicadores_etapa2",)
    assert passos["nota_indicadores_etapa2"].peso == passos["nota_indicadores_etapa3"].peso == pytest.approx(0.2)


def test_variavel_no_import_poe_os_passos_novos_no_script():
    src = Path(__file__).resolve().parents[2] / "src"
    env = {**os.environ, "PYTHONPATH": str(src), "ESTEIRA_NOTA_INDICADORES": "1"}
    saida = subprocess.run(
        [sys.executable, "-c", "from data_aurora import esteira; "
         "print('nota_indicadores_etapa2' in esteira.NOMES, 'nota_indicadores_etapa3' in esteira.NOMES)"],
        env=env, capture_output=True, text=True, check=True,
    ).stdout.split()
    assert saida == ["True", "True"]


def test_passos_rodam_na_esteira_e_etapa_3_pula_quando_a_2_falha(monkeypatch):
    people, ia = FakePeople(["c1"], facetas=["f0", "f1"]), FakeIa()
    ia.sem_insumo = {"f1"}
    container = SimpleNamespace(generate_facet_indicator_stage_score=GenerateFacetIndicatorStageScore(people, ia))
    monkeypatch.setattr(esteira, "PASSOS", passos_da_esteira(True))
    base = ContextoPasso(cycle_id="ciclo", limit=10, max_cost_usd=1.0, dry_run=False)
    execucao = rodar_esteira(container, base, ["nota_indicadores_etapa2", "nota_indicadores_etapa3"])
    linhas = {ln["passo"]: ln for ln in execucao["passos"]}
    assert linhas["nota_indicadores_etapa2"]["situacao"] == "ok" and linhas["nota_indicadores_etapa2"]["gerados"] == 1
    assert linhas["nota_indicadores_etapa3"]["situacao"] == "ok"
    assert [g["stage"] for g in people.gravados] == [2, 3]
    # Etapa 2 em falha: a 3 é pulada.
    ia.erro["c1"] = UpstreamError("ia", "x", 500)
    people.ativas.clear()
    execucao = rodar_esteira(container, base, ["nota_indicadores_etapa2", "nota_indicadores_etapa3"])
    linhas = {ln["passo"]: ln for ln in execucao["passos"]}
    assert linhas["nota_indicadores_etapa2"]["situacao"] == "falhou"
    assert linhas["nota_indicadores_etapa3"]["situacao"] == "pulado"
    # Em contagem não escreve nada.
    ia.erro.clear()
    antes = len(people.gravados)
    rodar_esteira(container, ContextoPasso(cycle_id="ciclo", limit=10, max_cost_usd=1.0, dry_run=True),
                  ["nota_indicadores_etapa2", "nota_indicadores_etapa3"])
    assert len(people.gravados) == antes


def test_corpo_da_ia_leva_os_textos_do_colaborador_e_os_campos_da_etapa():
    people, ia = FakePeople(["c1"]), FakeIa()
    GenerateFacetIndicatorStageScore(people, ia).execute(stage=2, cycle_id="ciclo-1")
    corpo = ia.corpos[0]
    assert corpo["stage"] == 2 and corpo["responses"] and corpo["questions"] and corpo["items"]
    assert "rubricScoreVersion" not in corpo and corpo["previous"] and corpo["managerExcerpts"]
    # `rows` são os trechos da evidência (dos textos), não as linhas da entrada da etapa.
    assert all("excerpts" in r for r in corpo["rows"])
