"""Passo `modelo_h` da esteira (ia-aurora `docs/contracts/facet-model-h-worker.md`). O worker da IA é um cliente Lambda
falso atrás do invocador e do adaptador reais; nenhuma rota HTTP é chamada."""
from __future__ import annotations

import io
import json
from types import SimpleNamespace

import pytest

from data_aurora import esteira
from data_aurora.esteira import ContextoPasso, passos_da_esteira, rodar_esteira
from data_aurora.ia.adapters.ia_http import IaHttpAdapter
from data_aurora.ia.adapters.ia_lambda import IaModelHLambdaInvoker
from data_aurora.people.services.generate_facet_model_h import GenerateFacetModelH, facet_model_h_summary
from data_aurora.shared.consumo_ia import MedidorConsumoIA
from data_aurora.shared.domain.errors import UpstreamError


class Worker:
    """Worker falso: `linhas` pendentes, das quais `presas` nunca são gravadas; cada volta custa `custo`."""

    def __init__(self, linhas: int = 0, *, presas: int = 0, custo: float = 0.1, falhar_na: dict | None = None,
                 nao_tira: bool = False, parou: str | None = None) -> None:
        self.linhas, self.presas, self.custo, self.nao_tira, self.parou = linhas, presas, custo, nao_tira, parou
        self.falhar_na = falhar_na or {}
        self.eventos: list[dict] = []

    def invoke(self, *, FunctionName, InvocationType, Payload):  # noqa: N803 - assinatura do boto3
        assert (FunctionName, InvocationType) == ("worker-dev", "RequestResponse")
        evento = json.loads(Payload)
        self.eventos.append(evento)
        saida = self.falhar_na.get(len(self.eventos)) or {"statusCode": 200, "body": self._lote(evento)}
        if isinstance(saida, Exception):
            raise saida
        return {"Payload": io.BytesIO(json.dumps(saida).encode())}

    def _lote(self, evento: dict) -> dict:
        total, listadas = self.linhas, min(self.linhas, evento["limit"])
        erros = min(self.presas, listadas)
        n = 0 if evento["dryRun"] else listadas - erros
        com_juiz = 1 if listadas > erros else 0
        contadas = listadas if evento["dryRun"] else n
        if not self.nao_tira:
            self.linhas -= n
        gasto = 0.0 if evento["dryRun"] else self.custo
        return {"hVersion": "hv1", "pendingTotal": total, "processed": n, "semJuiz": contadas - com_juiz,
                "comJuiz": com_juiz, "escolhaF": min(n, 1), "escolhaG": max(n - 1, 0), "revisao": 0,
                "falhas": {"people_input_error": erros} if erros else {}, "erros": erros, "semEvidencia": 0,
                "llmCalls": 0 if evento["dryRun"] else 2, "tokensEntrada": int(gasto * 1000), "tokensSaida": 1,
                "estimatedCostUsd": gasto, "remaining": total - n,
                "stoppedBy": self.parou or ("dry_run" if evento["dryRun"] else "limit" if total > n else "done")}


def _ia(worker: Worker | None) -> IaHttpAdapter:
    def sem_http() -> str:
        raise AssertionError("o Modelo H não tem rota HTTP")

    invocador = IaModelHLambdaInvoker("worker-dev", "us-east-1", worker) if worker else None
    return IaHttpAdapter(sem_http, lambda: "k", facet_model_h_invoker=invocador)


def _caso(worker: Worker | None, **kw) -> GenerateFacetModelH:
    return GenerateFacetModelH(_ia(worker), **kw)


def test_voltas_ate_esvaziar_com_o_que_sobrou_do_teto():
    w = Worker(120)
    r = _caso(w).execute(cycle_id=" ciclo ", max_cost_usd=1.0)
    assert w.eventos == [{"kind": "facet_model_h", "cycleId": "ciclo", "limit": 50, "dryRun": False, "maxCostUsd": teto}
                         for teto in (1.0, 0.9, 0.8)]
    resumo = facet_model_h_summary(r, "ciclo", 1.0)
    assert {k: resumo[k] for k in ("pending_total", "generated", "remaining", "with_judge", "without_judge", "chose_f",
                                   "chose_g", "errors", "rounds", "llm_calls", "estimated_cost_usd",
                                   "budget_exhausted", "no_progress")} == {
        "pending_total": 120, "generated": 120, "remaining": 0, "with_judge": 3, "without_judge": 117, "chose_f": 3,
        "chose_g": 117, "errors": 0, "rounds": 3, "llm_calls": 6, "estimated_cost_usd": 0.3,
        "budget_exhausted": False, "no_progress": False}


def test_contagem_e_uma_invocacao_so():
    w = Worker(700)
    r = _caso(w).execute(cycle_id="ciclo", dry_run=True)
    assert [(e["dryRun"], e["limit"]) for e in w.eventos] == [(True, 500)]
    resumo = facet_model_h_summary(r, "ciclo", 1.0)
    assert (resumo["pending_total"], resumo["generated"], resumo["with_judge"], resumo["without_judge"]) == (
        700, 0, 1, 499)
    assert resumo["estimated_cost_usd"] == 0 and not resumo["changed"]
    # Linha em erro na contagem não derruba o passo.
    assert _caso(Worker(2, presas=2)).execute(cycle_id="ciclo", dry_run=True).errors == 2


def test_para_no_teto_de_custo():
    w = Worker(200, custo=0.6)
    r = _caso(w).execute(cycle_id="ciclo", max_cost_usd=1.0)
    assert r.rounds == 2 and r.budget_exhausted and r.remaining == 100
    linha = esteira.resumo_padrao("modelo_h", facet_model_h_summary(r, "ciclo", 1.0))
    assert linha["situacao"] == esteira.TETO and linha["custo_estimado_usd"] == 1.2
    w = Worker(200, custo=0.01, parou="cost")
    assert _caso(w).execute(cycle_id="ciclo").budget_exhausted and len(w.eventos) == 1


def test_linhas_em_erro_nao_seguram_as_outras_nem_prendem_o_laco():
    w = Worker(60, presas=2)
    r = _caso(w).execute(cycle_id="ciclo")
    # 48, depois 10, depois só as presas: para sem avançar; os erros são os da última volta.
    assert (r.rounds, r.counts["processed"], r.remaining, r.errors, r.no_progress) == (3, 58, 2, 2, True)
    assert r.failures == {"people_input_error": 6}
    w = Worker(5, nao_tira=True)
    w._lote_original = w._lote
    w._lote = lambda e: {**w._lote_original(e), "remaining": 1}
    r = _caso(w).execute(cycle_id="ciclo")
    assert r.no_progress and r.rounds == 2
    with pytest.raises(UpstreamError):
        _caso(Worker(2, presas=2)).execute(cycle_id="ciclo")


def test_linhas_sem_avaliacao_encerram_sem_erro_nem_volta_extra():
    w = Worker(3)
    original = w._lote
    w._lote = lambda e: {**original(e), "pendingTotal": 7, "remaining": 4, "semAvaliacao": 4}
    r = _caso(w).execute(cycle_id="ciclo")
    assert (r.rounds, r.remaining, r.errors, r.no_progress) == (1, 4, 0, False)
    assert facet_model_h_summary(r, "ciclo", 1.0)["not_scorable"] == 4


def test_invocacao_que_falha_para_e_so_derruba_o_passo_sem_nada_gravado():
    erro = {"statusCode": 502, "body": {"code": "people_pending_error"}}
    for falha in (erro, RuntimeError("sem permissão"), {"batchItemFailures": []}, {"statusCode": 200, "body": {}}):
        with pytest.raises(UpstreamError):
            _caso(Worker(5, falhar_na={1: falha})).execute(cycle_id="ciclo")
        w = Worker(200, falhar_na={2: falha})
        r = _caso(w).execute(cycle_id="ciclo")
        assert (r.counts["processed"], r.errors, r.remaining, len(w.eventos)) == (50, 1, 150, 2)


def test_sem_lambda_ou_sem_rota_e_sem_trabalho():
    for caso in (_caso(None), _caso(Worker(falhar_na={1: {"statusCode": 404, "body": {"code": "x"}}}))):
        r = caso.execute(cycle_id="ciclo", dry_run=True)
        assert r.route_unavailable
        linha = esteira.resumo_padrao("modelo_h", facet_model_h_summary(r, "ciclo", 1.0))
        assert linha["situacao"] == esteira.SEM_TRABALHO
    w = Worker(5)
    assert _caso(w).execute().pending_total == 0 and w.eventos == []
    with pytest.raises(ValueError):
        _caso(w).execute(cycle_id="ciclo", max_cost_usd=0)


def test_passo_na_esteira(monkeypatch):
    assert "modelo_h" not in [p.nome for p in passos_da_esteira(False)]
    passos = {p.nome: p for p in passos_da_esteira(True)}
    nomes = list(passos)
    assert nomes[nomes.index("calcular_notas") + 1] == "modelo_h"
    assert passos["modelo_h"].depende_de == ("calcular_notas",) and passos["modelo_h"].peso == 0.4
    monkeypatch.setattr(esteira, "PASSOS", passos_da_esteira(True))
    ia = MedidorConsumoIA(_ia(Worker(60)))
    container = SimpleNamespace(consumo_ia=ia, generate_facet_model_h=GenerateFacetModelH(ia))
    base = ContextoPasso(cycle_id="ciclo", limit=5, max_cost_usd=1.0, dry_run=False)
    (linha,) = rodar_esteira(container, base, ["modelo_h"])["passos"]
    assert (linha["situacao"], linha["pendentes"], linha["gerados"], linha["falhas"]) == (esteira.OK, 60, 60, 0)
    assert (linha["chamadas_llm"], linha["tokens_entrada"], linha["custo_estimado_usd"]) == (4, 200, 0.2)
    assert linha["fonte_custo"] == "tentativas_informadas_pela_ia"


def test_calculo_em_falha_pula_o_modelo_h(monkeypatch):
    class Falha:
        def execute(self, **_kw):
            raise UpstreamError("ia", "x", 500)

    monkeypatch.setattr(esteira, "PASSOS", passos_da_esteira(True))
    w = Worker(5)
    container = SimpleNamespace(calculate_facet_scores=Falha(), generate_facet_model_h=_caso(w))
    base = ContextoPasso(cycle_id="ciclo", limit=5, max_cost_usd=1.0, dry_run=False)
    linhas = rodar_esteira(container, base, ["calcular_notas", "modelo_h"])["passos"]
    assert [ln["situacao"] for ln in linhas] == [esteira.FALHOU, esteira.PULADO] and w.eventos == []


def test_container_monta_o_passo_pela_mesma_lambda(monkeypatch):
    from data_aurora.container import build_container
    from data_aurora.shared.settings import load_settings

    monkeypatch.setenv("PEOPLE_API_URL", "https://people.example/api/v1")
    monkeypatch.delenv("IA_RUBRIC_SCORE_LAMBDA", raising=False)
    load_settings.cache_clear()
    assert build_container().generate_facet_model_h._ia._facet_model_h_invoker is None
    monkeypatch.setenv("IA_RUBRIC_SCORE_LAMBDA", "worker-dev")
    load_settings.cache_clear()
    invocador = build_container().generate_facet_model_h._ia._facet_model_h_invoker
    assert isinstance(invocador, IaModelHLambdaInvoker) and invocador._function_name == "worker-dev"
    load_settings.cache_clear()
