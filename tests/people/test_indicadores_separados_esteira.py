"""Extração de indicadores (`indicadores_1|2|3`) e cálculo das notas (`calcular_notas`), separados (people-aurora
`docs/contrato-resultados-v4.md`, INDICADORES SEPARADOS; ia-aurora `docs/contracts/facet-indicators-internal.md`).

IA e People falsos atrás da sessão HTTP, com os adaptadores reais: qualquer rota fora das novas quebra o teste, então
nenhum passo chama `facet-score`/`recalc` antigos. Nenhum texto real.
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest

from data_aurora import esteira
from data_aurora.esteira import ContextoPasso, nota_indicadores_ligada, passos_da_esteira, rodar_esteira
from data_aurora.ia.adapters.ia_http import (
    FACET_INDICATORS_PATH,
    FACET_INDICATORS_VERSION_PATH,
    FACET_SCORES_CALC_PATH,
    FACET_SCORES_CALC_VERSION_PATH,
    IaHttpAdapter,
)
from data_aurora.ia.adapters.ia_lambda import EVENT_FACET_INDICATORS
from data_aurora.people.adapters.people_http import PeopleHttpAdapter
from data_aurora.people.services.calculate_facet_scores import CalculateFacetScores, calculate_facet_scores_summary
from data_aurora.people.services.generate_facet_indicators import GenerateFacetIndicators
from data_aurora.shared.consumo_ia import MedidorConsumoIA
from data_aurora.shared.domain.errors import ExtractionVersionMismatchError, UpstreamError

SEGREDO = "TEXTO-SINTETICO"
IA_URL = "https://ia.example"
PEOPLE_URL = "https://people.example/api/v1"
FACETAS = [f"f{i}" for i in range(10)]  # dois lotes (8 + 2)
GRAUS = {"k2_a": 2, "k3_a": 1}
PENDENTES = "/internal/cycles/ciclo/facet-indicators/pending"
CALC_PENDENTES = "/internal/cycles/ciclo/facet-score/calc-pending"
CALC = "/internal/cycles/ciclo/facet-score/calc"


class Resp:
    def __init__(self, status: int, body: dict | None = None) -> None:
        self.status_code, self._body = status, body if body is not None else {}

    def json(self) -> dict:
        return self._body


class Servidor:
    """IA e People falsos: guarda o que foi extraído por conversa e etapa, e as linhas a calcular."""

    def __init__(self, conversas: list[str] | None = None, linhas: list[dict] | None = None) -> None:
        self.conversas = conversas or []
        self.linhas = {r["key"]: r for r in linhas or []}
        self.extraidas: dict[tuple[str, int], dict] = {}
        self.falhas: dict[str, list[str]] = {}
        self.sem_insumo: set[str] = set()
        self.sem_resposta: set[str] = set()  # chaves que a IA não devolve no cálculo
        self.presas: set[str] = set()  # chaves que o People ignora e mantém na lista
        self.respostas: dict[tuple[str, str], Resp] = {}  # resposta fixa por (método, rota)
        self.chamadas: list[tuple[str, str, dict, dict | None]] = []

    def das(self, method: str, path: str) -> list[tuple[dict, dict | None]]:
        return [(p, c) for m, r, p, c in self.chamadas if (m, r) == (method, path)]

    def gravacoes(self) -> list[dict]:
        return [c for m, r, _, c in self.chamadas if m == "PUT" and r.endswith("/facet-indicators")]

    def responder(self, method: str, url: str, **kw) -> Resp:
        path = urlparse(url).path.removeprefix("/api/v1") if url.startswith(PEOPLE_URL) else urlparse(url).path
        params, corpo = dict(kw.get("params") or {}), kw.get("json")
        self.chamadas.append((method, path, params, json.loads(json.dumps(corpo)) if corpo is not None else None))
        if (method, path) in self.respostas:
            return self.respostas[(method, path)]
        rota = (method, path)
        if rota == ("GET", FACET_INDICATORS_VERSION_PATH):
            return Resp(200, {"indicatorVersion": f"iv{params['stage']}", "raciocinio": "x"})
        if rota == ("GET", PENDENTES):
            pend = [c for c in self.conversas if (c, params["stage"]) not in self.extraidas]
            return Resp(200, {"indicatorVersion": params["indicatorVersion"], "stage": params["stage"],
                              "total": len(pend),
                              "conversations": [{"conversationId": c, "evidenceDigest": f"d-{c}", "motivo": "nova"}
                                                for c in pend[:params["limit"]]]})
        if method == "GET" and path.endswith("/facet-indicators-input"):
            return Resp(200, self._entrada(path.split("/")[3], params["stage"]))
        if method == "GET" and path.endswith("/facet-rubric-score-input"):
            return Resp(200, {
                "conversationId": path.split("/")[3], "rubricScoreVersion": params["rubricScoreVersion"],
                "positionLevel": 3,
                "responses": [{"evidenceId": "e1", "source": "collaborator", "text": SEGREDO}],
                "questions": [{"questionId": "q1", "text": "?", "facetIds": FACETAS}],
                "items": [{"kind": "facet", "facetId": f} for f in FACETAS] + [{"kind": "hard", "competencyId": "h"}],
                "rows": [{"facetId": "f0", "excerpts": [{"evidenceId": "e1", "origin": "achado"}]}]})
        if rota == ("POST", FACET_INDICATORS_PATH):
            return self._extrair(corpo)
        if method == "PUT" and path.endswith("/facet-indicators"):
            self.extraidas[(corpo["conversationId"], corpo["stage"])] = corpo
            return Resp(200, {"action": "created", "rows": len(corpo["rows"])})
        if rota == ("GET", FACET_SCORES_CALC_VERSION_PATH):
            return Resp(200, {"calcVersion": "cv1", "raciocinio": "x"})
        if rota == ("GET", CALC_PENDENTES):
            rows = sorted(self.linhas.values(), key=lambda r: r["key"])
            return Resp(200, {"calcVersion": params["calcVersion"], "total": len(rows), "rows": rows[:params["limit"]],
                              "skipped": {"otherModel": 1, "withoutGrades": 2}})
        if rota == ("POST", FACET_SCORES_CALC_PATH):
            return Resp(200, {"calcVersion": corpo["calcVersion"], "raciocinio": "x", "rows": [
                {"key": r["key"], "soma": 1.5, "nota": 2.95, "nivel": 2, "calibracao": "faceta", "casosRotulados": 7,
                 "liberada": True,
                 **{f"modelo{m}": {"nota": 3.6, "nivelPosicao": r["positionLevel"]} if r["positionLevel"] else None
                    for m in "CDFG"}}
                for r in corpo["rows"] if r["key"] not in self.sem_resposta]})
        if rota == ("PUT", CALC):
            return self._gravar_calculo(corpo)
        raise AssertionError(f"rota inesperada {method} {path}")

    @staticmethod
    def _entrada(cid: str, stage: int) -> dict:
        body = {"conversationId": cid, "stage": stage, "extractionVersion": "ext-1", "evidenceDigest": f"d-{cid}",
                "indicatorVersion": f"iv{stage}", "rows": [{"facetId": "f0", "status": "com_evidencia"}]}
        if stage != 1:
            body.update(facetIds=["f0", "f1", "hard_conhecimento:h"],
                        previous=[{"facetId": "f0", "stage": stage - 1, "indicadores": GRAUS}],
                        managerExcerpts=[{"facetId": "f0", "evidenceId": "g1", "text": SEGREDO, "scope": "team"}],
                        managerValidation=[])
        return body

    def _extrair(self, corpo: dict) -> Resp:
        falhas = [f for f in corpo["facetIds"] if f in self.falhas.get(corpo["conversationId"], [])]
        rows = [{"facetId": f, "status": "sem_insumo" if f in self.sem_insumo else "com_nota",
                 "indicadores": None if f in self.sem_insumo else GRAUS, "falas": 1,
                 "tentativas": 0 if f in self.sem_insumo else 1}
                for f in corpo["facetIds"] if f not in falhas]
        n = len(corpo["facetIds"])
        return Resp(200, {"conversationId": corpo["conversationId"], "indicatorVersion": corpo["indicatorVersion"],
                          "model": "llm-1", "stage": corpo["stage"], "rows": rows, "falhas": falhas,
                          "consumo": {"tentativas": n, "tokensEntrada": 100 * n, "tokensSaida": n},
                          "raciocinio": "x"})

    def _gravar_calculo(self, corpo: dict) -> Resp:
        n = {"updated": 0, "created": 0, "retired": 0, "ignored": 0}
        for r in corpo["rows"]:
            if r["key"] in self.presas:
                n["ignored"] += 1
                continue
            motivo = self.linhas.pop(r["key"])["motivo"]
            n[{"nova": "created", "retirada": "retired"}.get(motivo, "updated")] += 1
        return Resp(200, n)

    def get(self, url, **kw):
        return self.responder("GET", url, **kw)

    def post(self, url, **kw):
        return self.responder("POST", url, **kw)

    def put(self, url, **kw):
        return self.responder("PUT", url, **kw)


def _adaptadores(s: Servidor) -> tuple[PeopleHttpAdapter, IaHttpAdapter]:
    return (PeopleHttpAdapter(PEOPLE_URL, lambda: "k", 5, session=s),
            IaHttpAdapter(IA_URL, lambda: "k", 5, session=s))


def _extracao(s: Servidor) -> GenerateFacetIndicators:
    return GenerateFacetIndicators(*_adaptadores(s))


def _calculo(s: Servidor, **kw) -> CalculateFacetScores:
    return CalculateFacetScores(*_adaptadores(s), **kw)


def _linha(key: str, nivel: int | None = 3, graus: dict | None = GRAUS, motivo: str = "nova") -> dict:
    return {"key": key, "facetId": "f0", "stage": 1, "motivo": motivo, "status": "com_nota" if graus else None,
            "positionLevel": nivel, "indicadores": graus}


# --- extração -------------------------------------------------------------------------------------------------------


def test_etapa_1_extrai_em_lotes_sem_cargo_nem_hard_skill_e_grava_uma_vez(caplog):
    s = Servidor(["c1"])
    with caplog.at_level(logging.INFO):
        r = _extracao(s).execute(stage=1, cycle_id=" ciclo ")
    assert s.das("GET", FACET_INDICATORS_VERSION_PATH)[0][0] == {"stage": 1}
    assert s.das("GET", PENDENTES)[0][0] == {"stage": 1, "indicatorVersion": "iv1", "limit": 20}
    assert s.das("GET", "/internal/conversations/c1/facet-indicators-input")[0][0] == {"stage": 1,
                                                                                      "indicatorVersion": "iv1"}
    corpos = [c for _, c in s.das("POST", FACET_INDICATORS_PATH)]
    assert [c["facetIds"] for c in corpos] == [FACETAS[:8], FACETAS[8:]]
    assert corpos[0]["indicatorVersion"] == "iv1" and corpos[0]["stage"] == 1
    assert corpos[0]["extractionVersion"] == "ext-1" and corpos[0]["responses"][0]["text"] == SEGREDO
    # `rows` são os trechos com origem (dos textos), não as linhas da entrada da extração.
    assert corpos[0]["rows"][0]["excerpts"][0]["origin"] == "achado"
    assert not {"positionLevel", "rubricScoreVersion", "scoreVersion"} & set(corpos[0])
    (gravado,) = s.gravacoes()
    assert set(gravado) == {"conversationId", "stage", "evidenceDigest", "indicatorVersion", "model", "rows"}
    assert gravado["evidenceDigest"] == "d-c1" and gravado["model"] == "llm-1"
    assert [x["facetId"] for x in gravado["rows"]] == FACETAS
    assert r.created == ("c1",) and r.graded_rows == 10 and r.llm_calls == 10 and r.estimated_cost_usd == 0.1
    assert SEGREDO not in caplog.text
    # De novo: nada pendente, nada chamado.
    assert _extracao(s).execute(stage=1, cycle_id="ciclo").listed == () and len(s.gravacoes()) == 1


@pytest.mark.parametrize("stage", [2, 3])
def test_etapas_2_e_3_levam_so_as_facetas_da_entrada_com_o_material_do_gestor(stage):
    s = Servidor(["c1"])
    s.sem_insumo = {"f1"}
    r = _extracao(s).execute(stage=stage, cycle_id="ciclo")
    ((_, corpo),) = s.das("POST", FACET_INDICATORS_PATH)
    assert corpo["facetIds"] == ["f0", "f1"] and corpo["stage"] == stage and corpo["indicatorVersion"] == f"iv{stage}"
    assert corpo["previous"][0]["indicadores"] == GRAUS and corpo["managerExcerpts"] and corpo["responses"]
    assert corpo["managerValidation"] == [] and "positionLevel" not in corpo
    (gravado,) = s.gravacoes()
    assert gravado["stage"] == stage and [x["status"] for x in gravado["rows"]] == ["com_nota", "sem_insumo"]
    # `sem_insumo` sem chamada ao LLM não custa.
    assert (r.graded_rows, r.sem_insumo_rows, r.llm_calls, r.estimated_cost_usd) == (1, 1, 1, 0.01)


@pytest.mark.parametrize("stage", [1, 2, 3])
def test_conversa_com_faceta_em_falha_nao_e_gravada_e_volta_como_pendente(stage, caplog):
    s = Servidor(["c1", "c2"])
    s.falhas["c1"] = ["f1"]
    r = _extracao(s).execute(stage=stage, cycle_id="ciclo")
    assert r.errors == ("c1",) and r.created == ("c2",) and r.failed_facets == 1
    assert [g["conversationId"] for g in s.gravacoes()] == ["c2"]
    assert "f1" in caplog.text and SEGREDO not in caplog.text
    s.falhas.clear()
    assert _extracao(s).execute(stage=stage, cycle_id="ciclo").created == ("c1",)


def test_todas_em_falha_versao_que_mudou_e_chave_recusada_param():
    s = Servidor(["c1"])
    s.falhas["c1"] = ["f1"]
    with pytest.raises(UpstreamError):
        _extracao(s).execute(stage=1, cycle_id="ciclo")
    s = Servidor(["c1", "c2"])
    s.respostas[("POST", FACET_INDICATORS_PATH)] = Resp(409, {"code": "indicator_version_mismatch"})
    with pytest.raises(ExtractionVersionMismatchError):
        _extracao(s).execute(stage=2, cycle_id="ciclo")
    s.respostas[("POST", FACET_INDICATORS_PATH)] = Resp(401, {"code": "unauthorized"})
    with pytest.raises(UpstreamError):
        _extracao(s).execute(stage=2, cycle_id="ciclo")
    assert s.gravacoes() == [] and len(s.das("POST", FACET_INDICATORS_PATH)) == 2


def test_409_da_entrada_e_da_gravacao():
    s = Servidor(["c1", "c2", "c3", "c4"])
    s.respostas[("GET", "/internal/conversations/c1/facet-indicators-input")] = Resp(409, {"code": "not_eligible"})
    s.respostas[("PUT", "/internal/conversations/c2/facet-indicators")] = Resp(409, {"code": "not_eligible"})
    s.respostas[("PUT", "/internal/conversations/c3/facet-indicators")] = Resp(
        409, {"code": "evidence_changed", "currentDigest": "outro"})
    r = _extracao(s).execute(stage=2, cycle_id="ciclo")
    assert r.skipped == ("c1", "c2") and r.conflicts == ("c3",) and r.created == ("c4",) and r.errors == ()


def test_teto_de_custo_contagem_e_parametros():
    s = Servidor(["c1", "c2", "c3"])
    r = _extracao(s).execute(stage=1, cycle_id="ciclo", limit=2, dry_run=True)
    assert r.dry_run and r.pending_total == 3 and r.listed == ("c1", "c2")
    assert {c[1] for c in s.chamadas} == {FACET_INDICATORS_VERSION_PATH, PENDENTES}
    # Cada conversa custa 10 × 0,01: com teto 0,15 a terceira não começa.
    r = _extracao(s).execute(stage=1, cycle_id="ciclo", max_cost_usd=0.15)
    assert r.created == ("c1", "c2") and r.not_reached == ("c3",) and r.estimated_cost_usd == 0.2
    for kw in ({"stage": 4}, {"stage": True}, {"stage": 1, "limit": 0}, {"stage": 1, "max_cost_usd": 0}):
        with pytest.raises(ValueError):
            _extracao(s).execute(cycle_id="ciclo", **kw)
    s = Servidor(["c1"])
    assert _extracao(s).execute(stage=1).pending_total == 0 and s.chamadas == []


def test_extracao_pela_lambda_quando_configurada():
    corpos = []

    def invocador(body):
        corpos.append(body)
        return 409, {"code": "indicator_version_mismatch"}

    ia = IaHttpAdapter(IA_URL, lambda: "k", 5, session=Servidor(), facet_indicators_invoker=invocador)
    with pytest.raises(ExtractionVersionMismatchError):
        ia.facet_indicators({"indicatorVersion": "velha"})
    assert corpos == [{"indicatorVersion": "velha"}]


# --- cálculo --------------------------------------------------------------------------------------------------------


def test_calculo_manda_a_ia_so_as_linhas_com_graus_e_grava_todas():
    s = Servidor(linhas=[_linha("k1", motivo="versao"), _linha("k2", nivel=None),
                         _linha("k3", nivel=None, graus=None), _linha("k4", nivel=None, graus=None, motivo="retirada")])
    r = _calculo(s).execute(cycle_id="ciclo")
    ((_, corpo),) = s.das("POST", FACET_SCORES_CALC_PATH)
    assert corpo == {"calcVersion": "cv1", "rows": [
        {"key": "k1", "facetId": "f0", "positionLevel": 3, "indicadores": GRAUS},
        {"key": "k2", "facetId": "f0", "positionLevel": None, "indicadores": GRAUS}]}
    ((_, gravado),) = s.das("PUT", CALC)
    assert gravado["calcVersion"] == "cv1" and set(gravado) == {"calcVersion", "rows"}
    k1, k2, k3, k4 = gravado["rows"]
    assert k1["positionLevel"] == 3 and k1["nota"] == 2.95 and k1["modeloG"]["nivelPosicao"] == 3
    # Sem cargo: `positionLevel` vai, com `null` (obrigatório na linha calculada).
    assert "positionLevel" in k2 and k2["positionLevel"] is None and k2["modeloC"] is None
    assert k3 == {"key": "k3"} and k4 == {"key": "k4"}
    assert (r.updated, r.created, r.retired, r.ignored, r.errors) == (1, 2, 1, 0, 0)
    assert r.pending_total == 4 and r.without_position_level == 1
    resumo = calculate_facet_scores_summary(r, "ciclo", 1.0)
    assert resumo["people_skipped"] == {"otherModel": 1, "withoutGrades": 2}
    assert resumo["llm_calls"] == 0 and resumo["estimated_cost_usd"] == 0.0
    linha = esteira.resumo_padrao("calcular_notas", resumo)
    assert (linha["situacao"], linha["gerados"], linha["pulados"], linha["falhas"]) == (esteira.OK, 4, 0, 0)


def test_calculo_so_com_linhas_sem_graus_nao_chama_a_ia():
    s = Servidor(linhas=[_linha("k1", nivel=None, graus=None)])
    r = _calculo(s).execute(cycle_id="ciclo")
    assert r.created == 1 and s.das("POST", FACET_SCORES_CALC_PATH) == []


def test_calculo_em_voltas_ate_esvaziar_e_contagem_sem_escrever():
    s = Servidor(linhas=[_linha(f"k{i}") for i in range(7)])
    r = _calculo(s).execute(cycle_id="ciclo", dry_run=True)
    assert r.dry_run and r.pending_total == 7 and s.das("PUT", CALC) == []
    assert s.das("GET", CALC_PENDENTES)[0][0] == {"calcVersion": "cv1", "limit": 500}
    r = _calculo(s, batch_size=3).execute(cycle_id="ciclo")
    assert [len(c["rows"]) for _, c in s.das("PUT", CALC)] == [3, 3, 1]
    assert r.created == 7 and r.batches == 3 and s.linhas == {}
    r = _calculo(s).execute(cycle_id="ciclo")
    linha = esteira.resumo_padrao("calcular_notas", calculate_facet_scores_summary(r, "ciclo", 1.0))
    assert linha["situacao"] == esteira.SEM_TRABALHO


def test_calculo_para_quando_uma_volta_nao_grava_nada():
    s = Servidor(linhas=[_linha(f"k{i}") for i in range(9)])
    s.presas = {f"k{i}" for i in range(9)}
    r = _calculo(s, batch_size=3).execute(cycle_id="ciclo")
    assert len(s.das("PUT", CALC)) == 1 and r.ignored == 3 and r.written == 0 and r.errors == 0
    # Linha ignorada que continua na lista não é mandada de novo nas voltas seguintes.
    s = Servidor(linhas=[_linha(f"k{i}") for i in range(4)])
    s.presas = {"k0"}
    r = _calculo(s, batch_size=2).execute(cycle_id="ciclo")
    assert [[x["key"] for x in c["rows"]] for _, c in s.das("PUT", CALC)] == [["k0", "k1"], ["k2"], ["k3"]]
    assert (r.created, r.ignored) == (3, 1)


def test_calculo_linha_sem_resposta_da_ia_conta_erro_e_nao_e_gravada():
    s = Servidor(linhas=[_linha("k1"), _linha("k2")])
    s.sem_resposta = {"k1"}
    r = _calculo(s).execute(cycle_id="ciclo")
    assert [x["key"] for x in s.das("PUT", CALC)[0][1]["rows"]] == ["k2"]
    assert (r.created, r.errors) == (1, 1) and set(s.linhas) == {"k1"}


def test_calculo_rota_ausente_e_sem_trabalho_e_falha_sem_gravar_derruba_o_passo():
    for rota in (("GET", FACET_SCORES_CALC_VERSION_PATH), ("GET", CALC_PENDENTES)):
        s = Servidor(linhas=[_linha("k1")])
        s.respostas[rota] = Resp(404, {"code": "not_found"})
        r = _calculo(s).execute(cycle_id="ciclo")
        assert r.route_unavailable and s.das("PUT", CALC) == []
    for rota, status in ((("POST", FACET_SCORES_CALC_PATH), 500), (("PUT", CALC), 400), (("GET", CALC_PENDENTES), 403)):
        s = Servidor(linhas=[_linha("k1")])
        s.respostas[rota] = Resp(status, {"code": "x"})
        with pytest.raises(UpstreamError):
            _calculo(s).execute(cycle_id="ciclo")
    s = Servidor()
    assert _calculo(s).execute().pending_total == 0 and s.chamadas == []


# --- passos da esteira -----------------------------------------------------------------------------------------------


def test_ordem_dependencias_e_pesos_dos_passos():
    assert not nota_indicadores_ligada({}) and not nota_indicadores_ligada({"ESTEIRA_NOTA_INDICADORES": "0"})
    assert nota_indicadores_ligada({"ESTEIRA_NOTA_INDICADORES": "1"})
    ligada = passos_da_esteira(True)
    assert [p.nome for p in ligada] == [
        "evidencia", "conhecimento_hard", "etapa_1", "indicadores_1", "etapa_1_e", "ler_gestor", "etapa_2", "etapa_3",
        "indicadores_2", "indicadores_3", "calcular_notas", "modelo_h", "etapa_2_e", "etapa_3_e", "referencia_hard",
        "faixa_hard", "analise", "evolucao"]
    sombra = {"indicadores_1", "indicadores_2", "indicadores_3", "calcular_notas", "modelo_h", "etapa_1_e",
              "etapa_2_e", "etapa_3_e"}
    assert [p.nome for p in passos_da_esteira(False)] == [p.nome for p in ligada if p.nome not in sombra]
    passos = {p.nome: p for p in ligada}
    assert passos["indicadores_1"].depende_de == ("evidencia",)
    assert passos["indicadores_2"].depende_de == ("indicadores_1", "ler_gestor")
    assert passos["indicadores_3"].depende_de == ("indicadores_2",)
    assert passos["calcular_notas"].depende_de == () and passos["calcular_notas"].peso == 0
    assert {passos[f"indicadores_{i}"].peso for i in (1, 2, 3)} == {0.2}


@pytest.mark.parametrize("valor,esperado", [("", "False"), ("1", "True")])
def test_variavel_no_import_decide_os_passos(valor, esperado):
    src = Path(__file__).resolve().parents[2] / "src"
    env = {**os.environ, "PYTHONPATH": str(src), "ESTEIRA_NOTA_INDICADORES": valor}
    saida = subprocess.run(
        [sys.executable, "-c", "from data_aurora import esteira; "
         "print({'indicadores_1', 'indicadores_2', 'indicadores_3', 'calcular_notas'} <= set(esteira.NOMES))"],
        env=env, capture_output=True, text=True, check=True,
    ).stdout.strip()
    assert saida == esperado


def test_os_quatro_passos_na_esteira_so_chamam_as_rotas_novas(monkeypatch):
    monkeypatch.setattr(esteira, "PASSOS", passos_da_esteira(True))
    s = Servidor(["c1"], linhas=[_linha("k1")])
    people, ia = _adaptadores(s)
    ia = MedidorConsumoIA(ia)
    container = SimpleNamespace(consumo_ia=ia, generate_facet_indicators=GenerateFacetIndicators(people, ia),
                                calculate_facet_scores=CalculateFacetScores(people, ia))
    base = ContextoPasso(cycle_id="ciclo", limit=5, max_cost_usd=1.0, dry_run=False)
    nomes = ["indicadores_1", "indicadores_2", "indicadores_3", "calcular_notas"]
    linhas = rodar_esteira(container, base, nomes)["passos"]
    assert [(ln["passo"], ln["situacao"], ln["gerados"]) for ln in linhas] == [(n, esteira.OK, 1) for n in nomes]
    assert [ln["custo_estimado_usd"] for ln in linhas] == [0.1, 0.02, 0.02, 0.0]
    assert [ln["tokens_entrada"] for ln in linhas] == [1000, 200, 200, None]
    assert {(m, r.replace("/c1/", "/:id/").replace("/ciclo/", "/:id/")) for m, r, _, _ in s.chamadas} == {
        ("GET", FACET_INDICATORS_VERSION_PATH), ("POST", FACET_INDICATORS_PATH),
        ("GET", "/internal/cycles/:id/facet-indicators/pending"),
        ("GET", "/internal/conversations/:id/facet-indicators-input"),
        ("GET", "/internal/conversations/:id/facet-rubric-score-input"),
        ("PUT", "/internal/conversations/:id/facet-indicators"),
        ("GET", FACET_SCORES_CALC_VERSION_PATH), ("POST", FACET_SCORES_CALC_PATH),
        ("GET", "/internal/cycles/:id/facet-score/calc-pending"), ("PUT", "/internal/cycles/:id/facet-score/calc")}


def test_etapa_em_falha_pula_a_seguinte_mas_o_calculo_roda(monkeypatch):
    monkeypatch.setattr(esteira, "PASSOS", passos_da_esteira(True))
    s = Servidor(["c1"], linhas=[_linha("k1")])
    s.falhas["c1"] = ["f0"]
    container = SimpleNamespace(generate_facet_indicators=_extracao(s), calculate_facet_scores=_calculo(s))
    base = ContextoPasso(cycle_id="ciclo", limit=5, max_cost_usd=1.0, dry_run=False)
    linhas = rodar_esteira(container, base, ["indicadores_2", "indicadores_3", "calcular_notas"])["passos"]
    assert [ln["situacao"] for ln in linhas] == [esteira.FALHOU, esteira.PULADO, esteira.OK]


def test_container_monta_os_casos_de_uso_e_o_evento_da_lambda(monkeypatch):
    from data_aurora.container import build_container
    from data_aurora.shared.settings import load_settings

    monkeypatch.setenv("PEOPLE_API_URL", PEOPLE_URL)
    load_settings.cache_clear()
    container = build_container()
    assert container.generate_facet_indicators._extractor._facet_indicators_invoker is None
    assert container.calculate_facet_scores is not None
    monkeypatch.setenv("IA_RUBRIC_SCORE_LAMBDA", "worker-dev")
    load_settings.cache_clear()
    invocador = build_container().generate_facet_indicators._extractor._facet_indicators_invoker
    assert invocador._event == EVENT_FACET_INDICATORS == "ia.facet.indicators"
    assert invocador._function_name == "worker-dev"
    load_settings.cache_clear()
