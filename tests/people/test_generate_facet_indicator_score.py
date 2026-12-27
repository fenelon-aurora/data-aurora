from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from data_aurora import esteira
from data_aurora.esteira import ContextoPasso, nota_indicadores_ligada, passos_da_esteira
from data_aurora.ia.adapters.ia_http import (
    FACET_INDICATOR_SCORE_PATH,
    FACET_INDICATOR_SCORE_VERSION_PATH,
    IaHttpAdapter,
)
from data_aurora.ia.adapters.ia_lambda import EVENT_FACET_INDICATOR_SCORE
from data_aurora.people.domain.entities import (
    FacetEvidenceInput,
    PendingConversation,
    PendingFacetScore,
    SaveFacetEvidenceResult,
)
from data_aurora.people.services.generate_facet_indicator_score import (
    COST_PER_FACET_USD,
    GenerateFacetIndicatorScore,
)
from data_aurora.shared.domain.errors import ExtractionVersionMismatchError, UpstreamError

VERSAO = "ind-1"
FACETAS = [f"f{i}" for i in range(10)]  # 10 facetas: dois lotes (8 + 2)


class FakePeople:
    def __init__(self, conversas: list[str]) -> None:
        self.conversas = conversas
        self.ativas: dict[str, tuple[str, str]] = {}
        self.nao_elegiveis: set[str] = set()
        self.evidencia_mudou: set[str] = set()
        self.gravados: list[dict] = []
        self.pedidos_pendentes: list[dict] = []

    def list_pending_facet_score(self, *, score_version, cycle_id=None, limit=50):
        self.pedidos_pendentes.append({"score_version": score_version, "cycle_id": cycle_id, "limit": limit})
        pend = [c for c in self.conversas if self.ativas.get(c) != (f"d-{c}", score_version)]
        return PendingFacetScore(score_version, len(pend),
                                 tuple(PendingConversation(c, "ciclo", "empresa", f"d-{c}") for c in pend[:limit]))

    def get_facet_score_input(self, conversation_id, *, score_version):
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "scoreVersion": score_version, "extractionVersion": "ext-1",
            "positionLevel": 2,
            "evidenceDigest": f"d-{conversation_id}", "rows": [],
        })

    def get_facet_rubric_score_input(self, conversation_id, *, rubric_score_version, stage=1):
        assert stage == 1
        if conversation_id in self.nao_elegiveis:
            return FacetEvidenceInput(conversation_id, reason="not_eligible")
        return FacetEvidenceInput(conversation_id, body={
            "conversationId": conversation_id, "rubricScoreVersion": rubric_score_version,
            "rubricInputDigest": "r-dig",
            "responses": [{"evidenceId": "e1", "questionId": "q-1", "text": "texto do colaborador"}],
            "questions": [{"questionId": "q-1", "text": "?", "facetIds": FACETAS}],
            "items": [{"kind": "facet", "facetId": f} for f in FACETAS] + [{"kind": "hard", "competencyId": "h1"}],
            "rows": [{"facetId": "f0", "status": "com_evidencia",
                      "excerpts": [{"evidenceId": "e1", "inicio": 0, "fim": 5, "origin": "achado"}]}],
        })

    def save_facet_score(self, conversation_id, body):
        self.gravados.append(body)
        if conversation_id in self.evidencia_mudou:
            return SaveFacetEvidenceResult("conflict", current_digest="outro")
        atual = (body["evidenceDigest"], body["scoreVersion"])
        if self.ativas.get(conversation_id) == atual:
            return SaveFacetEvidenceResult("unchanged", rows=len(body["rows"]))
        acao = "replaced" if conversation_id in self.ativas else "created"
        self.ativas[conversation_id] = atual
        return SaveFacetEvidenceResult(acao, rows=len(body["rows"]))


class FakeIa:
    def __init__(self, versao: str = VERSAO) -> None:
        self.versao = versao
        self.corpos: list[dict] = []
        self.falhas: dict[str, list[str]] = {}
        self.erro: dict[str, Exception] = {}
        # Muda a versão da IA depois de N chamadas.
        self.mudar_versao_apos: int | None = None

    def facet_indicator_score_version(self) -> str:
        return self.versao

    def facet_indicator_score(self, body: dict) -> dict:
        self.corpos.append(body)
        if self.mudar_versao_apos is not None and len(self.corpos) > self.mudar_versao_apos:
            self.versao = "ind-2"
        cid = body["conversationId"]
        if cid in self.erro:
            raise self.erro[cid]
        if body["scoreVersion"] != self.versao:
            raise ExtractionVersionMismatchError("ia", body["scoreVersion"])
        falhas = [f for f in body["facetIds"] if f in self.falhas.get(cid, [])]
        rows = []
        for f in body["facetIds"]:
            if f in falhas:
                continue
            if f.startswith("hard_conhecimento:"):
                rows.append({"facetId": f, "status": "sem_modelo"})
            else:
                rows.append({"facetId": f, "status": "com_nota", "nota": 2.5, "nivel": 2, "liberada": True,
                             "casosRotulados": 5, "indicadores": {"k2_a": 1}, "soma": 0.5, "calibracao": "faceta",
                             "falas": 1, "tentativas": 1, "tokensEntrada": 100, "tokensSaida": 10})
        saida = {"conversationId": cid, "extractionVersion": body.get("extractionVersion"),
                 "scoreVersion": self.versao, "scoreModel": "modelo_a_indicadores", "rubricDigest": "rd", "rows": rows}
        if falhas:
            saida["falhas"] = falhas
        return saida


def test_dry_run_so_lista_e_respeita_ciclo_e_limite():
    people, ia = FakePeople(["c1", "c2", "c3"]), FakeIa()
    r = GenerateFacetIndicatorScore(people, ia).execute(cycle_id=" ciclo-1 ", limit=2, dry_run=True)
    assert r.dry_run and r.score_version == VERSAO and r.pending_total == 3 and r.listed == ("c1", "c2")
    assert people.pedidos_pendentes == [{"score_version": VERSAO, "cycle_id": "ciclo-1", "limit": 2}]
    assert people.gravados == [] and ia.corpos == [] and r.llm_calls == 0 and r.estimated_cost_usd == 0


def test_cria_com_o_corpo_da_etapa_1_em_lotes_e_grava_com_o_digest_da_evidencia():
    people, ia = FakePeople(["c1"]), FakeIa()
    r = GenerateFacetIndicatorScore(people, ia).execute()
    assert r.created == ("c1",) and r.errors == ()
    # 10 facetas + 1 hard skill = 11, em lotes de 8 e 3, como o avaliador de rubrica.
    assert [len(b["facetIds"]) for b in ia.corpos] == [8, 3]
    corpo = ia.corpos[0]
    assert "rubricScoreVersion" not in corpo and corpo["scoreVersion"] == VERSAO
    assert corpo["positionLevel"] == 2  # nível de cargo vindo da entrada do Modelo A, para a nota do Modelo C
    assert corpo["extractionVersion"] == "ext-1" and corpo["responses"][0]["text"] == "texto do colaborador"
    assert corpo["rows"][0]["excerpts"][0]["origin"] == "achado"
    assert ia.corpos[1]["facetIds"][-1] == "hard_conhecimento:h1"
    gravado = people.gravados[0]
    assert gravado["evidenceDigest"] == "d-c1" and gravado["scoreModel"] == "modelo_a_indicadores"
    assert gravado["extractionVersion"] == "ext-1" and gravado["scoreVersion"] == VERSAO
    assert len(gravado["rows"]) == 11 and "falhas" not in gravado
    # 10 facetas com nota (1 tentativa cada); a hard skill (`sem_modelo`) não chama o LLM.
    assert r.llm_calls == 10 and r.estimated_cost_usd == round(10 * COST_PER_FACET_USD, 2)


def test_substitui_quando_a_versao_muda_e_repete_sem_mudanca():
    people = FakePeople(["c1"])
    GenerateFacetIndicatorScore(people, FakeIa()).execute()
    r = GenerateFacetIndicatorScore(people, FakeIa("ind-2")).execute()
    assert r.replaced == ("c1",)
    # Nada pendente na mesma versão: não chama a IA.
    ia = FakeIa("ind-2")
    r2 = GenerateFacetIndicatorScore(people, ia).execute()
    assert r2.listed == () and ia.corpos == []


def test_conflito_de_evidencia_e_conversa_nao_elegivel():
    people, ia = FakePeople(["c1", "c2", "c3"]), FakeIa()
    people.evidencia_mudou.add("c1")
    people.nao_elegiveis.add("c2")
    r = GenerateFacetIndicatorScore(people, ia).execute()
    assert r.conflicts == ("c1",) and r.skipped == ("c2",) and r.created == ("c3",)


def test_versao_que_muda_no_meio_para_a_execucao():
    people, ia = FakePeople(["c1", "c2"]), FakeIa()
    ia.mudar_versao_apos = 2  # os dois lotes de c1 passam; o primeiro de c2 vê a versão nova
    with pytest.raises(ExtractionVersionMismatchError):
        GenerateFacetIndicatorScore(people, ia).execute()
    assert [g["conversationId"] for g in people.gravados] == ["c1"]


def test_falha_parcial_da_ia_nao_grava_a_conversa_e_conta_erro(caplog):
    people, ia = FakePeople(["c1", "c2"]), FakeIa()
    ia.falhas["c1"] = ["f9"]  # segundo lote
    r = GenerateFacetIndicatorScore(people, ia).execute()
    assert r.errors == ("c1",) and r.created == ("c2",) and r.failed_facets == 1
    assert [g["conversationId"] for g in people.gravados] == ["c2"]
    # c1: 9 facetas com nota + f9 com duas tentativas; c2: 10 facetas.
    assert r.llm_calls == 9 + 2 + 10
    texto = caplog.text
    assert "f9" in texto and "texto do colaborador" not in texto


def test_erro_numa_conversa_nao_para_as_outras_mas_todas_falharem_e_chave_recusada_param():
    people, ia = FakePeople(["c1", "c2"]), FakeIa()
    ia.erro["c1"] = UpstreamError("ia", "extraction_failed", 502)
    r = GenerateFacetIndicatorScore(people, ia).execute()
    assert r.errors == ("c1",) and r.created == ("c2",)
    people, ia = FakePeople(["c1"]), FakeIa()
    ia.erro["c1"] = UpstreamError("ia", "x", 500)
    with pytest.raises(UpstreamError):
        GenerateFacetIndicatorScore(people, ia).execute()
    ia.erro["c1"] = UpstreamError("ia", "x", 401)
    with pytest.raises(UpstreamError):
        GenerateFacetIndicatorScore(people, ia).execute()


def test_teto_de_custo_nao_comeca_conversa_nova():
    people, ia = FakePeople(["c1", "c2", "c3"]), FakeIa()
    # Cada conversa custa 10 × 0,01 = 0,10: com teto 0,15, c1 e c2 começam (c2 começa com 0,10 < 0,15) e c3 não.
    r = GenerateFacetIndicatorScore(people, ia).execute(max_cost_usd=0.15)
    assert r.created == ("c1", "c2") and r.not_reached == ("c3",) and r.estimated_cost_usd == 0.2
    with pytest.raises(ValueError):
        GenerateFacetIndicatorScore(people, ia).execute(max_cost_usd=0)


# --- adaptador da IA ---------------------------------------------------------------------------------------------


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


def test_adaptador_ia_http_e_lambda():
    s = Sessao(Resp(200, {"scoreVersion": VERSAO, "scoreModel": "modelo_a_indicadores"}),
               Resp(200, {"conversationId": "c1", "rows": []}),
               Resp(409, {"code": "score_version_mismatch"}), Resp(502, {"code": "extraction_failed"}))
    ia = IaHttpAdapter("https://ia.example", lambda: "k", 5, session=s)
    assert ia.facet_indicator_score_version() == VERSAO
    assert s.calls[0][1] == f"https://ia.example{FACET_INDICATOR_SCORE_VERSION_PATH}"
    assert ia.facet_indicator_score({"scoreVersion": VERSAO})["conversationId"] == "c1"
    assert s.calls[1][1].endswith(FACET_INDICATOR_SCORE_PATH)
    with pytest.raises(ExtractionVersionMismatchError):
        ia.facet_indicator_score({"scoreVersion": "velha"})
    with pytest.raises(UpstreamError) as e:
        ia.facet_indicator_score({"scoreVersion": VERSAO})
    assert e.value.status == 502

    invocados = []

    def invocador(body):
        invocados.append(body)
        return 200, {"conversationId": "c1", "rows": []}

    ia = IaHttpAdapter("https://ia.example", lambda: "k", 5, session=Sessao(),
                       facet_indicator_score_invoker=invocador)
    assert ia.facet_indicator_score({"scoreVersion": VERSAO})["conversationId"] == "c1" and len(invocados) == 1


def test_container_monta_o_caso_de_uso_e_o_evento_da_lambda(monkeypatch):
    from data_aurora.container import build_container
    from data_aurora.shared.settings import load_settings

    monkeypatch.setenv("PEOPLE_API_URL", "https://people.example/api/v1")
    load_settings.cache_clear()
    assert build_container().generate_facet_indicator_score._scorer._facet_indicator_score_invoker is None
    monkeypatch.setenv("IA_RUBRIC_SCORE_LAMBDA", "worker-dev")
    load_settings.cache_clear()
    ia = build_container().generate_facet_indicator_score._scorer
    assert ia._facet_indicator_score_invoker._event == EVENT_FACET_INDICATOR_SCORE
    assert ia._facet_indicator_score_invoker._function_name == "worker-dev"
    assert ia._rubric_invoker._event == "ia.facet.rubric_score"
    load_settings.cache_clear()


# --- passo da esteira ligado/desligado ---------------------------------------------------------------------------


def test_variavel_liga_o_passo_logo_depois_da_etapa_1():
    assert not nota_indicadores_ligada({}) and not nota_indicadores_ligada({"ESTEIRA_NOTA_INDICADORES": "0"})
    assert nota_indicadores_ligada({"ESTEIRA_NOTA_INDICADORES": "1"})
    desligada = tuple(p.nome for p in passos_da_esteira(False))
    ligada = [p.nome for p in passos_da_esteira(True)]
    assert "nota_indicadores" not in desligada
    assert ligada[0] == "evidencia" and ligada[ligada.index("etapa_1") + 1] == "nota_indicadores"
    # Os passos dos Modelos E, F e G (em sombra) também só entram com a variável.
    sombra = ("nota_indicadores", "etapa_1_e", "etapa_2_e", "etapa_3_e", "recalcular_fg")
    assert [n for n in ligada if not n.startswith(sombra)] == list(desligada)
    passo = next(p for p in passos_da_esteira(True) if p.nome == "nota_indicadores")
    assert passo.depende_de == ("evidencia",)
    # Sem a variável (ambiente dos testes), a lista importada é a de sempre.
    if not nota_indicadores_ligada():
        assert esteira.NOMES == desligada


@pytest.mark.parametrize("valor,esperado", [("", False), ("1", True)])
def test_variavel_no_import_decide_passos_e_nomes(valor, esperado):
    src = Path(__file__).resolve().parents[2] / "src"
    env = {**os.environ, "PYTHONPATH": str(src), "ESTEIRA_NOTA_INDICADORES": valor}
    saida = subprocess.run(
        [sys.executable, "-c", "from data_aurora import esteira; "
         "print('nota_indicadores' in esteira.NOMES, [p.nome for p in esteira.PASSOS] == list(esteira.NOMES))"],
        env=env, capture_output=True, text=True, check=True,
    ).stdout.split()
    assert saida == [str(esperado), "True"]


def test_passo_roda_na_esteira_com_resumo_padrao():
    people, ia = FakePeople(["c1"]), FakeIa()
    container = SimpleNamespace(generate_facet_indicator_score=GenerateFacetIndicatorScore(people, ia))
    passo = next(p for p in passos_da_esteira(True) if p.nome == "nota_indicadores")
    base = ContextoPasso(cycle_id="ciclo", limit=10, max_cost_usd=1.0, dry_run=False)
    resumo = passo.executar(container, base)
    assert resumo["created"] == ["c1"] and resumo["llm_calls"] == 10 and resumo["estimated_cost_usd"] == 0.1
    linha = esteira.resumo_padrao("nota_indicadores", resumo)
    assert linha["situacao"] == "ok" and linha["gerados"] == 1 and linha["custo_estimado_usd"] == 0.1
