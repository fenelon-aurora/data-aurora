"""Modelo E em sombra e análise por modelo na esteira (`CONTRATO-MODELOS-EFG.md` §1.5 e §3).

E: o caso de uso do B com `result_model="e"`; para o B nenhuma chamada muda (consulta e corpo idênticos).
Análise: modelos em sombra configuráveis por `ESTEIRA_ANALISE_MODELOS`. F e G: `test_indicadores_separados_esteira.py`.
Nenhum texto real.
"""
from __future__ import annotations

import json
import logging
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest

from data_aurora import esteira
from data_aurora.esteira import ContextoPasso, modelos_da_analise, passos_da_esteira, rodar_esteira
from data_aurora.ia.adapters.ia_http import (
    FACET_RUBRIC_SCORE_PATH,
    FACET_RUBRIC_SCORE_VERSION_PATH,
    IaHttpAdapter,
)
from data_aurora.people.adapters.people_http import FACET_RUBRIC_PENDING_PATH, PeopleHttpAdapter
from data_aurora.people.services.generate_facet_rubric_score import GenerateFacetRubricScore
from data_aurora.shared.domain.errors import UpstreamError

SEGREDO = "TEXTO-SINTETICO-DO-COLABORADOR"
IA_URL = "https://ia.example"
PEOPLE_URL = "https://people.example/api/v1"


class Resp:
    def __init__(self, status: int, body: dict | None = None) -> None:
        self.status_code, self._body = status, body if body is not None else {}

    def json(self) -> dict:
        return self._body


class Servidor:
    """IA e People falsos atrás de uma sessão HTTP: registra cada chamada (método, rota, consulta, corpo)."""

    def __init__(self, *, conhece_e: bool = True, people_conhece_e: bool = True) -> None:
        self.conhece_e = conhece_e
        self.people_conhece_e = people_conhece_e
        self.ausentes: set[str] = set()  # rotas que respondem 404
        self.chamadas: list[tuple[str, str, dict, dict | None]] = []

    def _versao(self, params: dict) -> str:
        modelo = params.get("resultModel", "b") if self.conhece_e else "b"
        return f"v{modelo}{params.get('stage', 1)}"

    def responder(self, method: str, url: str, **kw) -> Resp:
        path = urlparse(url).path.removeprefix("/api/v1") if url.startswith(PEOPLE_URL) else urlparse(url).path
        params, corpo = dict(kw.get("params") or {}), kw.get("json")
        self.chamadas.append((method, path, params, json.loads(json.dumps(corpo)) if corpo is not None else None))
        if path in self.ausentes:
            return Resp(404, {"code": "not_found"})
        if path == FACET_RUBRIC_SCORE_VERSION_PATH:
            return Resp(200, {"rubricScoreVersion": self._versao(params), "scorer": "avaliador_rubrica",
                              "variant": "var", "model": "m", "rubricDigest": "rd"})
        if path == FACET_RUBRIC_PENDING_PATH:
            return Resp(200, {"rubricScoreVersion": params["rubricScoreVersion"], "total": 1,
                              "conversations": [{"conversationId": "c1", "cycleId": "ciclo", "motivo": "nova"}]})
        if path.endswith("/facet-rubric-score-input"):
            corpo_entrada = {"conversationId": "c1", "rubricInputDigest": "d1",
                             "items": [{"kind": "facet", "facetId": "f1"}, {"kind": "hard", "competencyId": "h"}],
                             "facetIds": ["f1"],
                             "responses": [{"evidenceId": "e1", "source": "collaborator", "text": SEGREDO}]}
            if params.get("resultModel") == "e" and self.people_conhece_e:
                corpo_entrada.update(resultModel="e", positionLevel=3, profile={}, collaboratorContext=[])
            return Resp(200, corpo_entrada)
        if path == FACET_RUBRIC_SCORE_PATH:
            return Resp(200, {"conversationId": corpo["conversationId"], "rubricScoreVersion": "x",
                              "rows": [{"facetId": f, "estado": "com_evidencia", "consumo": {"tentativas": 1}}
                                       for f in corpo["facetIds"]]})
        if path.endswith("/facet-rubric-score"):
            return Resp(200, {"action": "created", "rows": len(corpo["rows"])})
        raise AssertionError(f"rota inesperada {method} {path}")

    def get(self, url, **kw):
        return self.responder("GET", url, **kw)

    def post(self, url, **kw):
        return self.responder("POST", url, **kw)

    def put(self, url, **kw):
        return self.responder("PUT", url, **kw)


def _caso(servidor: Servidor, **kw) -> GenerateFacetRubricScore:
    people = PeopleHttpAdapter(PEOPLE_URL, lambda: "k", 5, session=servidor)
    ia = IaHttpAdapter(IA_URL, lambda: "k", 5, session=servidor)
    return GenerateFacetRubricScore(people, ia, **kw)


# --- Modelo E -----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("stage", [1, 2, 3])
def test_b_chama_exatamente_como_antes_sem_result_model(stage):
    padrao, explicito = Servidor(), Servidor()
    _caso(padrao).execute(cycle_id="ciclo", stage=stage)
    _caso(explicito, result_model="b").execute(cycle_id="ciclo", stage=stage)
    assert padrao.chamadas == explicito.chamadas
    assert "resultModel" not in json.dumps(padrao.chamadas)
    por_etapa = {"stage": stage} if stage != 1 else {}
    versao = f"vb{stage}"
    assert [(m, p) for m, p, _, _ in padrao.chamadas] == [
        ("GET", FACET_RUBRIC_SCORE_VERSION_PATH), ("GET", FACET_RUBRIC_PENDING_PATH),
        ("GET", "/internal/conversations/c1/facet-rubric-score-input"), ("POST", FACET_RUBRIC_SCORE_PATH),
        ("PUT", "/internal/conversations/c1/facet-rubric-score")]
    assert padrao.chamadas[0][2] == por_etapa
    assert padrao.chamadas[1][2] == {"rubricScoreVersion": versao, "limit": 20, "cycleId": "ciclo", **por_etapa}
    assert padrao.chamadas[2][2] == {"rubricScoreVersion": versao, **por_etapa}
    assert set(padrao.chamadas[3][3]) == {"conversationId", "rubricInputDigest", "items", "facetIds", "responses",
                                          *por_etapa}
    assert set(padrao.chamadas[4][3]) == {"conversationId", "inputDigest", "rubricScoreVersion", "scorer", "variant",
                                          "model", "rubricDigest", "rows", *por_etapa}


@pytest.mark.parametrize("stage", [1, 2, 3])
def test_e_leva_o_modelo_na_consulta_e_nos_corpos(stage, caplog):
    s = Servidor()
    with caplog.at_level(logging.INFO):
        r = _caso(s, result_model="e").execute(cycle_id="ciclo", stage=stage)
    assert r.created == ("c1",) and r.result_model == "e" and r.llm_calls == 1
    por_etapa = {"stage": stage} if stage != 1 else {}
    versoes = [c for c in s.chamadas if c[1] == FACET_RUBRIC_SCORE_VERSION_PATH]
    # A versão do E e a do B (para saber se a IA já conhece o E).
    assert [c[2] for c in versoes] == [{**por_etapa, "resultModel": "e"}, por_etapa]
    pend = next(c for c in s.chamadas if c[1] == FACET_RUBRIC_PENDING_PATH)
    assert pend[2] == {"rubricScoreVersion": f"ve{stage}", "limit": 20, "cycleId": "ciclo", **por_etapa,
                       "resultModel": "e"}
    entrada = next(c for c in s.chamadas if c[1].endswith("-input"))
    assert entrada[2] == {"rubricScoreVersion": f"ve{stage}", **por_etapa, "resultModel": "e"}
    ia = next(c for c in s.chamadas if c[1] == FACET_RUBRIC_SCORE_PATH)
    assert ia[3]["resultModel"] == "e" and ia[3]["positionLevel"] == 3 and ia[3]["facetIds"] == ["f1"]
    put = next(c for c in s.chamadas if c[0] == "PUT")
    assert put[3]["resultModel"] == "e" and put[3]["rubricScoreVersion"] == "x"
    assert SEGREDO not in caplog.text


def test_e_sem_rota_ou_ia_que_nao_conhece_o_modelo_e_sem_trabalho():
    # IA que ignora `resultModel` devolve a versão do B: nada é listado nem chamado.
    s = Servidor(conhece_e=False)
    r = _caso(s, result_model="e").execute(cycle_id="ciclo")
    assert r.route_unavailable and r.pending_total == 0
    assert {c[1] for c in s.chamadas} == {FACET_RUBRIC_SCORE_VERSION_PATH}
    # Rota de versão ausente na IA.
    s = Servidor()
    s.ausentes.add(FACET_RUBRIC_SCORE_VERSION_PATH)
    assert _caso(s, result_model="e").execute(cycle_id="ciclo").route_unavailable
    # Rota de pendentes ausente no People.
    s = Servidor()
    s.ausentes.add(FACET_RUBRIC_PENDING_PATH)
    r = _caso(s, result_model="e").execute(cycle_id="ciclo", stage=2)
    assert r.route_unavailable and not any(c[1] == FACET_RUBRIC_SCORE_PATH for c in s.chamadas)
    # No B a mesma rota ausente continua sendo erro.
    with pytest.raises(UpstreamError):
        _caso(s).execute(cycle_id="ciclo")


def test_e_com_entrada_do_b_nao_chama_a_ia_nem_grava():
    s = Servidor(people_conhece_e=False)
    r = _caso(s, result_model="e").execute(cycle_id="ciclo")
    assert r.skipped == ("c1",)
    assert not any(c[1] == FACET_RUBRIC_SCORE_PATH or c[0] == "PUT" for c in s.chamadas)


def test_resumo_do_e_traz_o_modelo_e_o_do_b_fica_igual():
    s = Servidor(conhece_e=False)
    passos = {p.nome: p for p in passos_da_esteira(True)}
    container = SimpleNamespace(generate_facet_rubric_score_e=_caso(s, result_model="e"),
                                generate_facet_rubric_score=_caso(Servidor()))
    base = ContextoPasso(cycle_id="ciclo", limit=20, max_cost_usd=1.0, dry_run=False)
    resumo_e = passos["etapa_1_e"].executar(container, base)
    assert resumo_e["result_model"] == "e" and resumo_e["route_unavailable"] is True
    assert esteira.resumo_padrao("etapa_1_e", resumo_e)["situacao"] == esteira.SEM_TRABALHO
    resumo_b = passos["etapa_1"].executar(container, base)
    assert "result_model" not in resumo_b and "route_unavailable" not in resumo_b


def test_e_rejeita_modelo_desconhecido():
    with pytest.raises(ValueError):
        GenerateFacetRubricScore(None, None, result_model="c")


# --- passos ---------------------------------------------------------------------------------------------------------


def test_passos_novos_so_com_a_variavel_e_com_as_dependencias_do_contrato():
    desligada = [p.nome for p in passos_da_esteira(False)]
    for nome in ("etapa_1_e", "etapa_2_e", "etapa_3_e"):
        assert nome not in desligada
    ligada = [p.nome for p in passos_da_esteira(True)]
    passos = {p.nome: p for p in passos_da_esteira(True)}
    assert passos["etapa_1_e"].depende_de == ("evidencia",)
    assert passos["etapa_2_e"].depende_de == ("ler_gestor", "etapa_1_e")
    assert passos["etapa_3_e"].depende_de == ("etapa_2_e",)
    # Mesmo custo por chamada do B: mesmos pesos das etapas do B.
    assert passos["etapa_1_e"].peso == passos["etapa_1"].peso
    assert passos["etapa_2_e"].peso == passos["etapa_3_e"].peso == passos["etapa_2"].peso
    assert ligada.index("etapa_1") < ligada.index("etapa_1_e") < ligada.index("ler_gestor")
    assert ligada.index("etapa_3") < ligada.index("etapa_2_e") < ligada.index("etapa_3_e") < ligada.index("analise")


def test_etapa_2_e_em_falha_pula_a_3_e_nao_o_b(monkeypatch):
    class Falha:
        def execute(self, **kw):
            if kw["stage"] == 2:
                raise UpstreamError("ia", "x", 500)
            raise AssertionError("etapa 3 do E não deveria rodar")

    monkeypatch.setattr(esteira, "PASSOS", passos_da_esteira(True))
    container = SimpleNamespace(generate_facet_rubric_score_e=Falha())
    base = ContextoPasso(cycle_id="ciclo", limit=5, max_cost_usd=1.0, dry_run=False)
    linhas = {ln["passo"]: ln for ln in rodar_esteira(container, base, ["etapa_2_e", "etapa_3_e"])["passos"]}
    assert linhas["etapa_2_e"]["situacao"] == esteira.FALHOU
    assert linhas["etapa_3_e"]["situacao"] == esteira.PULADO


# --- análise por modelo -------------------------------------------------------------------------------------------


def test_modelos_da_analise_por_ambiente(caplog):
    assert modelos_da_analise({}) == ()
    assert modelos_da_analise({"ESTEIRA_NOTA_INDICADORES": "1"}) == ("a", "c", "d")
    assert modelos_da_analise({"ESTEIRA_NOTA_INDICADORES": "1", "ESTEIRA_ANALISE_MODELOS": " "}) == ("a", "c", "d")
    assert modelos_da_analise({"ESTEIRA_ANALISE_MODELOS": "a,e, F ,g"}) == ("a", "e", "f", "g")
    with caplog.at_level(logging.WARNING):
        assert modelos_da_analise({"ESTEIRA_ANALISE_MODELOS": "c,b,x,c,,d"}) == ("c", "d")
    assert "invalidos=2" in caplog.text


def test_container_monta_o_e_e_a_analise_pelo_ambiente(monkeypatch):
    from data_aurora.container import build_container
    from data_aurora.shared.settings import load_settings

    monkeypatch.setenv("PEOPLE_API_URL", PEOPLE_URL)
    monkeypatch.setenv("ESTEIRA_ANALISE_MODELOS", "a,e,f,g")
    load_settings.cache_clear()
    container = build_container()
    assert container.generate_facet_rubric_score_e._result_model == "e"
    assert container.generate_facet_rubric_score._result_model == "b"
    assert container.generate_result_analysis._shadow_models == ("a", "e", "f", "g")
    monkeypatch.delenv("ESTEIRA_ANALISE_MODELOS")
    monkeypatch.setenv("ESTEIRA_NOTA_INDICADORES", "1")
    assert build_container().generate_result_analysis._shadow_models == ("a", "c", "d")
    load_settings.cache_clear()
