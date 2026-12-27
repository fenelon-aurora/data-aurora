from __future__ import annotations

import ast
import importlib.util
import io
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from data_aurora.ia.adapters.ia_http import RESULT_ANALYSIS_PATH, IaHttpAdapter
from data_aurora.ia.adapters.ia_lambda import EVENT_RESULT_ANALYSIS, IaRubricLambdaInvoker
from data_aurora.people.adapters.people_http import (
    RESULT_ANALYSIS_ENQUEUE_PATH,
    RESULT_ANALYSIS_INPUT_PATH,
    RESULT_ANALYSIS_PENDING_PATH,
    RESULT_ANALYSIS_SAVE_PATH,
    PeopleHttpAdapter,
)
from data_aurora.people.domain.entities import (
    EnqueueResultAnalysesResult,
    FacetEvidenceInput,
    GenerateResultAnalysisResult,
    PendingResultAnalysis,
    SaveResultAnalysisResult,
)
from data_aurora.people.services.generate_result_analysis import (
    COST_PER_ANALYSIS_USD,
    QUEUE_READ_LIMIT,
    GenerateResultAnalysis,
    result_analysis_summary,
)
from data_aurora.shared.domain.errors import UpstreamError

RAIZ = Path(__file__).resolve().parents[2]
SEGREDO = "TEXTO-SENSIVEL-DA-EVIDENCIA"
ANALISE = "TEXTO-SENSIVEL-DA-ANALISE"
NOME = "Fulana de Tal"


def pedido(user: str, ciclo: str = "c1", view: str = "por_pessoa", nivel: str = "") -> PendingResultAnalysis:
    return PendingResultAnalysis(ciclo, view, user_id=user, target_level=nivel)


class FakePeople:
    """Fila = pedidos ainda não gravados; o PUT tira o pedido da fila (como o `pending` que vira `ready`/`failed`)."""

    def __init__(self, fila: list[PendingResultAnalysis]) -> None:
        self.fila = list(fila)
        self.nao_elegiveis: dict[str, str] = {}  # pessoa -> código (entrada 404/409/501)
        self.vencer_na_gravacao: set[str] = set()
        self.ciclo_sumiu: set[str] = set()
        self.puts: list[tuple[str, dict]] = []
        self.entradas_pedidas: list[str] = []
        self.limites: list[int] = []
        # Enfileiramento: pessoas do ciclo com análise ausente ou vencida (viram pedidos), ou o que a rota devolve.
        self.a_enfileirar: dict[str, list[str]] = {}
        self.enfileirar_devolve: EnqueueResultAnalysesResult | Exception | None = None
        self.enfileiramentos: list[tuple[str, tuple[str, ...]]] = []
        self.refazer: list[bool] = []
        self.ordem: list[str] = []
        self.visoes_de_ciclo: list[bool] = []
        self.versoes_de_prompt: list[object] = []

    def enqueue_result_analyses(self, cycle_id, *, user_ids=(), retry_failed=False, views=(), cycle_views=False,
                                prompt_version=None):
        self.refazer.append(retry_failed)
        self.visoes_de_ciclo.append(cycle_views)
        self.versoes_de_prompt.append(prompt_version)
        self.enfileiramentos.append((cycle_id, tuple(user_ids)))
        self.ordem.append("enqueue")
        if isinstance(self.enfileirar_devolve, Exception):
            raise self.enfileirar_devolve
        if self.enfileirar_devolve is not None:
            return self.enfileirar_devolve
        novos = [u for u in self.a_enfileirar.get(cycle_id, []) if not user_ids or u in user_ids]
        ja = {p.user_id for p in self.fila if p.cycle_id == cycle_id}
        criados = [u for u in novos if u not in ja]
        self.fila += [PendingResultAnalysis(cycle_id, "por_pessoa", user_id=u) for u in criados]
        return EnqueueResultAnalysesResult("done", enqueued=len(criados), already_pending=len(novos) - len(criados),
                                           total=len(novos))

    def list_pending_result_analyses(self, *, limit=50):
        self.limites.append(limit)
        self.ordem.append("fila")
        return tuple(self.fila[:limit])

    def get_result_analysis_input(self, pending):
        self.entradas_pedidas.append(pending.key)
        if pending.user_id in self.nao_elegiveis:
            return FacetEvidenceInput(pending.key, reason=self.nao_elegiveis[pending.user_id])
        return FacetEvidenceInput(pending.key, body={
            "cycleId": pending.cycle_id, "view": pending.view, "userId": pending.user_id,
            "inputDigest": f"d-{pending.user_id}", "person": {"name": NOME},
            "evidence": [{"evidenceId": "e1", "text": SEGREDO}],
        })

    def save_result_analysis(self, cycle_id, body):
        self.puts.append((cycle_id, body))
        if body["userId"] in self.ciclo_sumiu:
            return SaveResultAnalysisResult("not_found")
        self.fila = [p for p in self.fila if not (p.cycle_id == cycle_id and p.view == body["view"]
                                                  and (p.user_id or None) == body["userId"]
                                                  and (list(p.user_ids) or None) == body["userIds"])]
        return SaveResultAnalysisResult("saved", status=body["status"], stale=body["userId"] in self.vencer_na_gravacao)


class FakeIa:
    def __init__(self) -> None:
        self.chamadas: list[str] = []
        self.falhar: dict[str, Exception] = {}
        self.sem_achado: set[str] = set()

    def result_analysis(self, body: dict) -> dict:
        u = body["userId"]
        self.chamadas.append(u)
        if u in self.falhar:
            raise self.falhar[u]
        base = {"cycleId": body["cycleId"], "view": body["view"], "userId": u, "userIds": None, "targetLevel": None,
                "personCards": [], "promptVersion": "por_pessoa.2", "model": "modelo-x",
                "generatedAt": "2026-12-15T00:00:00Z", "stale": False}
        if u in self.sem_achado:
            return {**base, "status": "failed", "inputDigest": None, "opening": None, "blocks": [],
                    "failureReason": "no_valid_findings"}
        return {**base, "status": "ready", "inputDigest": body["inputDigest"], "opening": ANALISE,
                "failureReason": None,
                "blocks": [{"block": "em_destaque", "findings": [{"title": ANALISE, "insight": ANALISE}]}]}


def test_gera_grava_com_o_escopo_do_pedido_e_esvazia_a_fila():
    people, ia = FakePeople([pedido("u1", nivel="3"), pedido("u2")]), FakeIa()
    r = GenerateResultAnalysis(people, ia).execute(cycle_id=" c1 ")
    assert r.pending_total == 2 and r.listed == ("c1:u1:n3", "c1:u2") and r.ready == r.listed
    assert r.failed == r.skipped == r.errors == r.not_reached == () and not r.queue_truncated
    assert r.llm_calls == 2 and r.estimated_cost_usd == pytest.approx(2 * COST_PER_ANALYSIS_USD)
    assert people.limites == [QUEUE_READ_LIMIT]
    ciclo, corpo = people.puts[0]
    # A IA devolve `targetLevel` nulo: o PUT leva o escopo do pedido, senão o pedido ficaria pendente.
    assert ciclo == "c1" and corpo["targetLevel"] == "3" and corpo["userId"] == "u1" and corpo["userIds"] is None
    assert corpo["status"] == "ready" and corpo["inputDigest"] == "d-u1" and corpo["promptVersion"] == "por_pessoa.2"
    assert people.puts[1][1]["targetLevel"] is None
    r2 = GenerateResultAnalysis(people, ia).execute()
    assert r2.pending_total == 0 and r2.listed == () and ia.chamadas == ["u1", "u2"] and not r2.changed


def test_filtra_por_ciclo_e_por_pessoas_do_lado_de_ca_e_aplica_o_limite():
    fila = [pedido("u1"), pedido("u2"), pedido("u3"), pedido("u1", ciclo="c2"), pedido("u4")]
    people, ia = FakePeople(fila), FakeIa()
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1", user_ids=[" u1 ", "u3", "u4", ""], limit=2)
    assert r.pending_total == 5 and r.listed == ("c1:u1", "c1:u3") and r.ready == r.listed
    assert ia.chamadas == ["u1", "u3"]
    # Os outros continuam na fila: outro ciclo, outra pessoa e o que passou do limite.
    assert [p.key for p in people.fila] == ["c1:u2", "c2:u1", "c1:u4"]
    so_pessoa = GenerateResultAnalysis(people, ia).execute(user_ids=["u1"], dry_run=True)
    assert so_pessoa.listed == ("c2:u1",)


def test_custo_por_analise_e_a_estimativa_medida_em_dev():
    # Medido em dev em 15/12/2026 (I-12): ~1,33 chamada por pessoa, ~40 mil tokens de entrada e 4,6 a 6 mil de saída.
    assert COST_PER_ANALYSIS_USD == 0.30


def test_dry_run_so_le_a_fila():
    people, ia = FakePeople([pedido("u1"), pedido("u2"), PendingResultAnalysis("c1", "outra_visao")]), FakeIa()
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1", dry_run=True)
    assert r.dry_run and r.pending_total == 3 and len(r.listed) == 3 and r.skipped == ("c1:outra_visao",)
    assert r.llm_calls == 0 and r.estimated_cost_usd == 0
    assert r.projected_cost_usd == pytest.approx(2 * COST_PER_ANALYSIS_USD)
    assert ia.chamadas == [] and people.puts == [] and people.entradas_pedidas == []


def test_nao_elegivel_e_ignorado_falha_da_ia_e_gravada_e_erro_nao_para_os_outros():
    fila = [pedido("u1"), pedido("u2"), pedido("u3"), pedido("u4"), pedido("u5"),
            PendingResultAnalysis("c1", "outra_visao", user_ids=("u1", "u2"))]
    people, ia = FakePeople(fila), FakeIa()
    people.nao_elegiveis["u1"] = "not_found"
    ia.sem_achado.add("u2")
    ia.falhar["u3"] = UpstreamError("ia", "timeout", 504)
    people.vencer_na_gravacao.add("u4")
    people.ciclo_sumiu.add("u5")
    r = GenerateResultAnalysis(people, ia).execute()
    assert r.skipped == ("c1:u1", "c1:u5", "c1:u1,u2") and r.failed == ("c1:u2",) and r.errors == ("c1:u3",)
    assert r.ready == ("c1:u4",) and r.stale == ("c1:u4",) and r.failure_reasons == {"no_valid_findings": 1}
    assert ia.chamadas == ["u2", "u3", "u4", "u5"]  # não elegível e outra visão não chegam à IA
    falha = people.puts[0][1]
    assert falha["status"] == "failed" and falha["failureReason"] == "no_valid_findings" and falha["blocks"] == []
    # O `failed` leva a impressão digital da entrada lida (a IA devolveu nula): sem ela o People não reenfileira.
    assert falha["userId"] == "u2" and falha["inputDigest"] == "d-u2"
    assert r.llm_calls == 4 and r.estimated_cost_usd == pytest.approx(4 * COST_PER_ANALYSIS_USD) and r.changed


def test_resposta_incoerente_vira_erro_sem_gravar_e_todos_com_erro_falha_a_execucao():
    class IaOutroDigest(FakeIa):
        def result_analysis(self, body):
            return {**super().result_analysis(body), "inputDigest": "outro"}

    class IaOutraPessoa(FakeIa):
        def result_analysis(self, body):
            return {**super().result_analysis(body), "userId": "intruso"}

    class IaSemStatus(FakeIa):
        def result_analysis(self, body):
            return {**super().result_analysis(body), "status": "pending"}

    for ia in (IaOutroDigest(), IaOutraPessoa(), IaSemStatus()):
        people = FakePeople([pedido("u1"), pedido("u2")])
        with pytest.raises(UpstreamError, match="todos os 2"):
            GenerateResultAnalysis(people, ia).execute()
        assert people.puts == [] and len(people.fila) == 2


def test_teto_de_custo_e_parametros():
    people, ia = FakePeople([pedido(f"u{i}") for i in range(5)]), FakeIa()
    r = GenerateResultAnalysis(people, ia).execute(max_cost_usd=1.5 * COST_PER_ANALYSIS_USD)
    assert r.ready == ("c1:u0", "c1:u1") and r.not_reached == ("c1:u2", "c1:u3", "c1:u4") and r.budget_reached
    assert r.estimated_cost_usd == pytest.approx(2 * COST_PER_ANALYSIS_USD)
    barato = GenerateResultAnalysis(people, ia, cost_per_analysis_usd=0.01).execute(max_cost_usd=0.02)
    assert len(barato.ready) == 2 and len(barato.not_reached) == 1
    with pytest.raises(ValueError):
        GenerateResultAnalysis(people, ia).execute(limit=0)
    with pytest.raises(ValueError):
        GenerateResultAnalysis(people, ia).execute(max_cost_usd=0)


def test_fila_cheia_e_marcada_como_truncada():
    people = FakePeople([pedido(f"u{i}") for i in range(QUEUE_READ_LIMIT)])
    r = GenerateResultAnalysis(people, FakeIa()).execute(dry_run=True, limit=1)
    assert r.queue_truncated and r.pending_total == QUEUE_READ_LIMIT and len(r.listed) == 1


def test_chave_recusada_para_a_execucao():
    people, ia = FakePeople([pedido("u1"), pedido("u2")]), FakeIa()
    ia.falhar["u1"] = UpstreamError("ia", "chave", 403)
    with pytest.raises(UpstreamError):
        GenerateResultAnalysis(people, ia).execute()
    assert ia.chamadas == ["u1"]


def test_nenhum_texto_no_log_nem_no_resumo(caplog):
    people, ia = FakePeople([pedido("u1"), pedido("u2"), pedido("u3")]), FakeIa()
    ia.falhar["u2"] = UpstreamError("ia", "x", 503)
    ia.sem_achado.add("u3")
    with caplog.at_level("DEBUG"):
        r = GenerateResultAnalysis(people, ia).execute()
    resumo = result_analysis_summary(r, "c1", 2.0)
    texto = caplog.text + json.dumps(resumo)
    assert SEGREDO not in texto and ANALISE not in texto and NOME not in texto
    # O resumo é só contagem: nem os ids das pessoas saem.
    assert resumo["generated"] == 1 and resumo["failed"] == 1 and resumo["errors"] == 1 and resumo["listed"] == 3
    assert resumo["pending_total"] == 3 and resumo["skipped"] == 0 and resumo["max_cost_usd"] == 2.0
    assert "u1" not in json.dumps(resumo)


def test_enfileira_o_ciclo_antes_de_ler_a_fila_sem_depender_da_tela():
    people, ia = FakePeople([pedido("u1")]), FakeIa()  # u1 já pedido pela tela; u2 e u3 ninguém abriu
    people.a_enfileirar["c1"] = ["u1", "u2", "u3"]
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
    assert people.ordem[:2] == ["enqueue", "fila"] and people.enfileiramentos == [("c1", ())]
    assert r.enqueue == EnqueueResultAnalysesResult("done", enqueued=2, already_pending=1, total=3)
    assert r.ready == ("c1:u1", "c1:u2", "c1:u3") and people.fila == []
    resumo = result_analysis_summary(r, "c1", 5.0)
    assert (resumo["enqueue_status"], resumo["queue_only"], resumo["enqueued"], resumo["already_pending"],
            resumo["already_fresh"], resumo["enqueue_not_eligible"], resumo["failed_kept"],
            resumo["enqueue_total"]) == ("done", False, 2, 1, 0, 0, 0, 3)
    # O filtro de pessoas vai junto para o People (ordenado) e vale também na leitura da fila.
    people.a_enfileirar["c1"] = ["u4", "u5", "u6"]
    r2 = GenerateResultAnalysis(people, ia).execute(cycle_id="c1", user_ids=["u6", "u4"])
    assert people.enfileiramentos[-1] == ("c1", ("u4", "u6")) and r2.ready == ("c1:u4", "c1:u6")


def test_refazer_falhas_vai_para_o_enfileiramento_e_para_o_resumo():
    people, ia = FakePeople([pedido("u1")]), FakeIa()
    padrao = GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
    assert people.refazer == [False] and padrao.retry_failed is False
    assert result_analysis_summary(padrao, "c1", 1.0)["retry_failed"] is False
    people.fila = [pedido("u2")]
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1", retry_failed=True)
    assert people.refazer == [False, True] and r.retry_failed is True and r.ready == ("c1:u2",)
    assert result_analysis_summary(r, "c1", 1.0)["retry_failed"] is True
    # Em dry_run nada é enfileirado, com ou sem o pedido de refazer.
    GenerateResultAnalysis(people, ia).execute(cycle_id="c1", retry_failed=True, dry_run=True)
    assert people.refazer == [False, True]


def test_dry_run_e_execucao_sem_ciclo_nao_enfileiram():
    people, ia = FakePeople([pedido("u1")]), FakeIa()
    people.a_enfileirar["c1"] = ["u2"]
    seco = GenerateResultAnalysis(people, ia).execute(cycle_id="c1", dry_run=True)
    assert people.enfileiramentos == [] and seco.listed == ("c1:u1",) and seco.enqueue.status == "skipped_dry_run"
    assert result_analysis_summary(seco, "c1", 1.0)["queue_only"] is True
    sem_ciclo = GenerateResultAnalysis(people, ia).execute()
    assert people.enfileiramentos == [] and sem_ciclo.enqueue.status == "skipped_no_cycle"
    assert sem_ciclo.ready == ("c1:u1",)  # só o que já estava na fila


def test_rota_de_enfileirar_indisponivel_ou_com_erro_segue_com_a_fila(caplog):
    for devolve, situacao in ((EnqueueResultAnalysesResult("route_unavailable"), "route_unavailable"),
                              (UpstreamError("people", "enqueue", 500), "failed")):
        people, ia = FakePeople([pedido("u1")]), FakeIa()
        people.enfileirar_devolve = devolve
        with caplog.at_level("WARNING"):
            r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
        assert r.enqueue.status == situacao and r.ready == ("c1:u1",) and r.enqueue.enqueued == 0
        assert f"situacao={situacao}" in caplog.text
    people = FakePeople([pedido("u1")])
    people.enfileirar_devolve = UpstreamError("people", "chave", 401)
    with pytest.raises(UpstreamError):
        GenerateResultAnalysis(people, FakeIa()).execute(cycle_id="c1")
    assert people.limites == []  # chave recusada para antes de ler a fila


def test_adaptador_people_enfileirar():
    base = "https://people.example/api/v1"
    s = Sessao(
        Resp(200, {"cycleId": "c1", "enqueued": 3, "alreadyPending": 1, "alreadyFresh": 4, "notEligible": 2,
                   "failedKept": 1, "total": 11}),
        Resp(200, {"enqueued": "x"}),
        Resp(200, {}), Resp(200, {}),
        Resp(404, {"code": "not_found"}), Resp(405, {}), Resp(501, {}),
        Resp(500, {}),
    )
    p = PeopleHttpAdapter(base, lambda: "k", 5, session=s)
    assert p.enqueue_result_analyses("c1") == EnqueueResultAnalysesResult(
        "done", enqueued=3, already_pending=1, already_fresh=4, not_eligible=2, failed_kept=1, total=11)
    assert s.calls[0][0] == "POST" and s.calls[0][1] == base + RESULT_ANALYSIS_ENQUEUE_PATH.format(id="c1")
    assert s.calls[0][2]["json"] == {} and s.calls[0][2]["headers"] == {"x-aurora-provisioner-key": "k"}
    assert p.enqueue_result_analyses("c1", user_ids=("u1", "u2")) == EnqueueResultAnalysesResult("done")
    assert s.calls[1][2]["json"] == {"userIds": ["u1", "u2"]}
    assert p.enqueue_result_analyses("c1", user_ids=("u1",), retry_failed=True).status == "done"
    assert s.calls[2][2]["json"] == {"userIds": ["u1"], "retryFailed": True}
    assert p.enqueue_result_analyses("c1", retry_failed=True).status == "done"
    assert s.calls[3][2]["json"] == {"retryFailed": True}
    for _ in range(3):  # rota ainda não publicada (ou ciclo inexistente): não levanta
        assert p.enqueue_result_analyses("c1").status == "route_unavailable"
    with pytest.raises(UpstreamError) as e:
        p.enqueue_result_analyses("c1")
    assert e.value.status == 500


# ---- adaptadores ----

class Resp:
    def __init__(self, status: int, body=None) -> None:
        self.status_code, self._body = status, {} if body is None else body

    def json(self):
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


def test_adaptador_people_analise():
    base = "https://people.example/api/v1"
    s = Sessao(
        Resp(200, [{"cycleId": "c1", "view": "por_pessoa", "userId": "u1", "userIds": None, "targetLevel": "3"},
                   {"cycleId": "c1", "view": "entre_pessoas", "userId": None, "userIds": ["u1", "u2"],
                    "targetLevel": None}, {"x": 1}]),
        Resp(200, {"items": []}),
        Resp(200, {"cycleId": "c1", "inputDigest": "d1"}),
        Resp(404, {"code": "not_found"}),
        Resp(501, {"code": "not_implemented"}),
        Resp(409, {}),
        Resp(400, {"code": "invalid_query"}),
        Resp(200, {"status": "ready", "stale": True}),
        Resp(404, {"code": "not_found"}),
        Resp(400, {"code": "invalid_body"}),
        Resp(200, {"status": "pending"}),
    )
    p = PeopleHttpAdapter(base, lambda: "k", 5, session=s)
    fila = p.list_pending_result_analyses(limit=7)
    assert s.calls[0][1] == base + RESULT_ANALYSIS_PENDING_PATH and s.calls[0][2]["params"] == {"limit": 7}
    assert s.calls[0][2]["headers"] == {"x-aurora-provisioner-key": "k"}
    assert fila == (PendingResultAnalysis("c1", "por_pessoa", "u1", (), "3"),
                    PendingResultAnalysis("c1", "entre_pessoas", "", ("u1", "u2"), ""))
    with pytest.raises(UpstreamError):
        p.list_pending_result_analyses()  # 200 que não é lista
    assert p.get_result_analysis_input(fila[0]).body == {"cycleId": "c1", "inputDigest": "d1"}
    assert s.calls[2][1] == base + RESULT_ANALYSIS_INPUT_PATH.format(id="c1")
    assert s.calls[2][2]["params"] == {"view": "por_pessoa", "userId": "u1", "targetLevel": "3"}
    assert p.get_result_analysis_input(fila[0]).reason == "not_found"
    entre = p.get_result_analysis_input(fila[1])
    assert entre.reason == "not_implemented" and entre.body is None
    assert s.calls[4][2]["params"] == {"view": "entre_pessoas", "userIds": "u1,u2"}
    assert p.get_result_analysis_input(fila[0]).reason == "not_eligible"
    with pytest.raises(UpstreamError) as e:
        p.get_result_analysis_input(fila[0])
    assert e.value.status == 400
    assert p.save_result_analysis("c1", {"a": 1}) == SaveResultAnalysisResult("saved", status="ready", stale=True)
    assert s.calls[7][0] == "PUT" and s.calls[7][1] == base + RESULT_ANALYSIS_SAVE_PATH.format(id="c1")
    assert s.calls[7][2]["json"] == {"a": 1}
    assert p.save_result_analysis("c1", {}).action == "not_found"
    with pytest.raises(UpstreamError):
        p.save_result_analysis("c1", {})  # 400 invalid_body
    with pytest.raises(UpstreamError):
        p.save_result_analysis("c1", {})  # status desconhecido


def test_adaptador_ia_analise_por_http():
    s = Sessao(Resp(200, {"status": "ready"}), Resp(422, {"code": "view_not_implemented"}))
    ia = IaHttpAdapter("https://ia.example", lambda: "k", 5, session=s)
    assert ia.result_analysis({"userId": "u1"}) == {"status": "ready"}
    assert s.calls[0][0] == "POST" and s.calls[0][1] == "https://ia.example" + RESULT_ANALYSIS_PATH
    with pytest.raises(UpstreamError) as e:
        ia.result_analysis({})
    assert e.value.status == 422


class FakeLambda:
    def __init__(self, saida) -> None:
        self.saida, self.calls = saida, []

    def invoke(self, **kwargs):
        self.calls.append(kwargs)
        return {"Payload": io.BytesIO(json.dumps(self.saida).encode("utf-8"))}


def test_adaptador_ia_analise_por_invocacao_direta():
    def sem_http() -> str:
        raise AssertionError("a análise não deveria passar pela rota HTTP")

    fake = FakeLambda({"statusCode": 200, "body": {"status": "failed", "failureReason": "timeout"}})
    invoker = IaRubricLambdaInvoker("worker-dev", "us-east-1", fake, event=EVENT_RESULT_ANALYSIS)
    ia = IaHttpAdapter(sem_http, lambda: "k", result_analysis_invoker=invoker)
    assert ia.result_analysis({"userId": "u1"}) == {"status": "failed", "failureReason": "timeout"}
    assert json.loads(fake.calls[0]["Payload"]) == {"evento": "ia.result.analysis", "body": {"userId": "u1"}}
    assert fake.calls[0]["FunctionName"] == "worker-dev"
    fake.saida = {"statusCode": 422, "body": {"code": "view_not_implemented"}}
    with pytest.raises(UpstreamError) as e:
        ia.result_analysis({"userId": "u1"})
    assert e.value.status == 422
    fake.saida = {"batchItemFailures": []}  # worker antigo, sem o evento
    with pytest.raises(UpstreamError, match="ia.result.analysis"):
        ia.result_analysis({"userId": "u1"})


# ---- script local ----

def _script():
    spec = importlib.util.spec_from_file_location("rodar_etapas_local", RAIZ / "scripts" / "rodar_etapas_local.py")
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


class CasoDeUsoFalso:
    def __init__(self) -> None:
        self.chamadas: list[dict] = []

    def execute(self, **kwargs):
        self.chamadas.append(kwargs)
        if kwargs["dry_run"]:
            return GenerateResultAnalysisResult(4, listed=("c1:u1", "c1:u2"), projected_cost_usd=0.3, dry_run=True,
                                                enqueue=EnqueueResultAnalysesResult("skipped_dry_run"))
        return GenerateResultAnalysisResult(
            4, listed=("c1:u1", "c1:u2"), ready=("c1:u1",), failed=("c1:u2",), failure_reasons={"timeout": 1},
            llm_calls=2, estimated_cost_usd=0.3,
            enqueue=EnqueueResultAnalysesResult("done", enqueued=2, already_fresh=5, total=7))


def _rodar(monkeypatch, capsys, *argv: str, ambiente: str = "dev", lambda_nome: str = "worker-dev",
           outros: SimpleNamespace | None = None):
    import data_aurora.container as container_mod

    caso = CasoDeUsoFalso()

    def proibido(**_kwargs):
        raise AssertionError("só o passo analise deveria rodar")

    outro = SimpleNamespace(execute=proibido)
    falso = outros or SimpleNamespace(generate_facet_evidence=outro, generate_manager_reading=outro,
                                      generate_facet_rubric_score=outro)
    falso.generate_result_analysis = caso
    falso.generate_minha_evolucao = caso  # Minha Evolução: mesmo caso de uso, outra instância (passo `evolucao`)
    monkeypatch.setattr(container_mod, "build_container", lambda: falso)
    monkeypatch.setenv("DATA_ENVIRONMENT", ambiente)
    if lambda_nome:
        monkeypatch.setenv("IA_RUBRIC_SCORE_LAMBDA", lambda_nome)
    else:
        monkeypatch.delenv("IA_RUBRIC_SCORE_LAMBDA", raising=False)
    monkeypatch.setattr("sys.argv", ["rodar_etapas_local.py", *argv])
    codigo = _script().main()
    return codigo, caso, capsys.readouterr().out


def test_script_passo_analise_e_o_ultimo_e_so_conta_por_padrao(monkeypatch, capsys):
    assert _script().PASSOS == ("evidencia", "conhecimento_hard", "etapa_1", "ler_gestor", "etapa_2", "etapa_3",
                                "referencia_hard", "faixa_hard", "analise", "evolucao")
    codigo, caso, saida = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--passos", "analise",
                                 "--user-ids", "u1, u2,", "--limite", "5")
    assert codigo == 0
    assert caso.chamadas == [{"cycle_id": "c1", "limit": 5, "max_cost_usd": 2.0, "dry_run": True,
                              "user_ids": ["u1", "u2"], "retry_failed": False}]
    linhas = [json.loads(linha) for linha in saida.strip().splitlines()]
    passo = linhas[0]
    assert passo["passo"] == "analise" and passo["dry_run"] is True
    assert (passo["pending_total"], passo["listed"], passo["skipped"], passo["generated"], passo["failed"]) == (
        4, 2, 0, 0, 0)
    assert passo["estimated_cost_usd"] == 0 and passo["projected_cost_usd"] == 0.3
    # Sem --executar nada é enfileirado: a contagem é só do que já está na fila.
    assert passo["enqueue_status"] == "skipped_dry_run" and passo["queue_only"] is True and passo["enqueued"] == 0
    final = linhas[-1]
    assert {k: final[k] for k in ("ambiente", "dry_run", "custo_estimado_usd")} == {
        "ambiente": "dev", "dry_run": True, "custo_estimado_usd": 0.0}
    assert [p["passo"] for p in final["resumo_da_execucao"]["passos"]] == ["analise"]
    # Só contagens: nenhum id de pessoa na saída.
    assert "u1" not in saida and "u2" not in saida


def test_script_passo_analise_executa_e_soma_o_custo(monkeypatch, capsys):
    codigo, caso, saida = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--passos", "analise", "--executar",
                                 "--teto-custo-usd", "1.5")
    assert codigo == 0 and caso.chamadas[0]["dry_run"] is False and caso.chamadas[0]["max_cost_usd"] == 1.5
    assert caso.chamadas[0]["user_ids"] == []
    linhas = [json.loads(linha) for linha in saida.strip().splitlines()]
    assert linhas[0]["generated"] == 1 and linhas[0]["failed"] == 1 and linhas[0]["failure_reasons"] == {"timeout": 1}
    assert linhas[-1]["custo_estimado_usd"] == 0.3 and linhas[-1]["dry_run"] is False


def test_script_execucao_completa_do_ciclo_termina_na_analise_com_o_teto_que_sobrou(monkeypatch, capsys):
    from data_aurora.people.domain.entities import (
        GenerateFacetEvidenceResult,
        GenerateFacetRubricScoreResult,
        GenerateManagerReadingResult,
    )

    ordem: list[str] = []

    def evidencia(**_kw):
        ordem.append("evidencia")
        return GenerateFacetEvidenceResult("ev1", 0)

    def leitura(**_kw):
        ordem.append("ler_gestor")
        return GenerateManagerReadingResult("lv", 0)

    def nota(**kw):
        ordem.append(f"etapa_{kw['stage']}")
        return GenerateFacetRubricScoreResult("v", 1, ("k1",), created=("k1",), llm_calls=10, estimated_cost_usd=0.5,
                                              stage=kw["stage"])

    from data_aurora.people.domain.hard_skill import GenerateHardSkillResult

    def hard(passo: str):
        def execute(**_kw):
            ordem.append(passo)
            return GenerateHardSkillResult("hv", 0)
        return SimpleNamespace(execute=execute)

    from data_aurora.people.domain.hard_skill_knowledge import GenerateHardSkillKnowledgeResult

    def _conhecimento(**_kw):
        ordem.append("conhecimento_hard")
        return GenerateHardSkillKnowledgeResult("kv", 0)

    conhecimento = SimpleNamespace(execute=_conhecimento)
    outros = SimpleNamespace(generate_facet_evidence=SimpleNamespace(execute=evidencia),
                             generate_manager_reading=SimpleNamespace(execute=leitura),
                             generate_facet_rubric_score=SimpleNamespace(execute=nota),
                             generate_hard_skill_reference=hard("referencia_hard"),
                             generate_hard_skill_band=hard("faixa_hard"),
                             generate_hard_skill_knowledge=conhecimento)
    codigo, caso, saida = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--executar", "--teto-custo-usd", "2",
                                 outros=outros)
    assert codigo == 0 and ordem == ["evidencia", "conhecimento_hard", "etapa_1", "ler_gestor", "etapa_2", "etapa_3",
                                     "referencia_hard", "faixa_hard"]
    # A análise roda depois das etapas e da hard skill, no mesmo ciclo, sem filtro de pessoas, com metade do que sobrou
    # do teto ((2 - 3 x 0,5) / 2: o resto é repartido por peso com a Minha Evolução, `data_aurora.esteira`); a Minha
    # Evolução vem por último, com o que sobrou depois da análise (0,5 - 0,3).
    assert caso.chamadas[0] == {"cycle_id": "c1", "limit": 20, "max_cost_usd": 0.25, "dry_run": False, "user_ids": [],
                                "retry_failed": False}
    assert len(caso.chamadas) == 2 and caso.chamadas[1]["max_cost_usd"] == pytest.approx(0.2)
    linhas = [json.loads(linha) for linha in saida.strip().splitlines()]
    assert [x.get("passo") for x in linhas[:-1]][-2:] == ["analise", "evolucao"]
    assert linhas[-1]["custo_estimado_usd"] == pytest.approx(2.1)
    assert linhas[-3]["enqueue_status"] == "done" and linhas[-3]["enqueued"] == 2


def test_script_recusa_user_ids_com_outros_passos_e_executar_sem_lambda(monkeypatch, capsys):
    codigo, caso, saida = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--user-ids", "u1")
    assert codigo == 2 and caso.chamadas == [] and "--passos analise" in saida
    codigo, caso, saida = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--passos", "etapa_3,analise",
                                 "--user-ids", "u1")
    assert codigo == 2 and caso.chamadas == []
    codigo, caso, saida = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--passos", "analise", "--executar",
                                 lambda_nome="")
    assert codigo == 2 and caso.chamadas == [] and "IA_RUBRIC_SCORE_LAMBDA" in saida
    # --refazer-falhas: só com o passo analise sozinho e com --executar.
    for argv in (("--refazer-falhas",), ("--passos", "analise", "--refazer-falhas"),
                 ("--passos", "etapa_3,analise", "--executar", "--refazer-falhas"), ("--executar", "--refazer-falhas")):
        codigo, caso, saida = _rodar(monkeypatch, capsys, "--cycle-id", "c1", *argv)
        assert codigo == 2 and caso.chamadas == [] and "--refazer-falhas" in saida
    codigo, caso, saida = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--passos", "analise", "--executar",
                                 "--refazer-falhas", "--user-ids", "u1")
    assert codigo == 0 and caso.chamadas[0]["retry_failed"] is True and caso.chamadas[0]["user_ids"] == ["u1"]
    codigo, caso, _ = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--passos", "analise", ambiente="prod")
    assert codigo == 2 and caso.chamadas == []


# ---- DAG (sem Airflow: só a estrutura do arquivo; a carga pelo DagBag está em tests/test_dags.py) ----

def test_dag_da_analise_compila_e_tem_os_parametros():
    fonte = (RAIZ / "dags" / "people_generate_result_analysis.py").read_text(encoding="utf-8")
    arvore = ast.parse(fonte)
    funcoes = {n.name for n in ast.walk(arvore) if isinstance(n, ast.FunctionDef)}
    assert {"people_generate_result_analysis", "gerar", "_avisar"} <= funcoes
    textos = {n.value for n in ast.walk(arvore) if isinstance(n, ast.Constant) and isinstance(n.value, str)}
    assert {"people_generate_result_analysis", "cycle_id", "user_ids", "retry_failed", "dry_run", "limite",
            "teto_custo_usd"} <= textos
    # A esteira das notas nunca pede para refazer falhas.
    assert "retry_failed" not in (RAIZ / "dags" / "people_generate_facet_rubric_stages.py").read_text(encoding="utf-8")
    assert "is_paused_upon_creation=True" in fonte and "schedule=None" in fonte


def test_dag_das_etapas_termina_na_analise_com_all_done():
    fonte = (RAIZ / "dags" / "people_generate_facet_rubric_stages.py").read_text(encoding="utf-8")
    ast.parse(fonte)
    assert ('TASKS = ("conhecimento_hard", "referencia_hard", "faixa_hard", "ler_gestor", "etapa_2", "etapa_3", '
            '"analise")') in fonte
    assert ("conhecimento_hard() >> referencia_hard() >> faixa_hard() >> ler_gestor() >> etapa_2() >> etapa_3() "
            ">> analise()") in fonte
    assert '@task(trigger_rule="all_done", on_success_callback=_avisar_sucesso)' in fonte


def test_totais_e_teto_da_execucao_aceitam_o_resumo_da_analise():
    from data_aurora.people.services.facet_rubric_stages import count_of, remaining_budget, run_totals

    analise = result_analysis_summary(GenerateResultAnalysisResult(
        3, listed=("a", "b", "c"), ready=("a",), errors=("b", "c"), llm_calls=3, estimated_cost_usd=0.45), "c1", 2.0)
    nota = {"llm_calls": 2, "estimated_cost_usd": 0.1, "errors": ["k1"], "changed": False}
    assert run_totals([None, nota, analise]) == {
        "llm_calls": 5, "estimated_cost_usd": 0.55, "changed": True, "errors": 3, "budget_exhausted": False}
    # Passo anterior em falha não deixa resumo: o teto da análise é o que sobrou dos que deixaram.
    assert remaining_budget(1.0, [None, nota, None]) == 0.9
    assert count_of(["x"]) == 1 and count_of(4) == 4 and count_of(None) == 0 and count_of(True) == 0


# ------------------------------------------------------------------ CICLO: visões de ciclo


def test_ciclo_visoes_de_ciclo_processadas_depois_das_por_pessoa_com_custo_e_contagem_por_visao():
    fila = [PendingResultAnalysis("c1", "visao_geral"), pedido("u1"),
            PendingResultAnalysis("c1", "entre_pessoas", user_ids=("u1", "u2")),
            PendingResultAnalysis("c1", "entre_competencias", target_level="3"),
            PendingResultAnalysis("c1", "minha_evolucao", user_id="u1"), PendingResultAnalysis("c1", "outra_visao")]
    people, ia = FakePeople(fila), FakeIa()
    seco = GenerateResultAnalysis(people, ia).execute(cycle_id="c1", dry_run=True)
    assert seco.projected_cost_usd == pytest.approx(COST_PER_ANALYSIS_USD + 0.10 + 0.12 + 0.10)
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
    # por pessoa primeiro; minha_evolucao tem passo próprio (EVOL) e nem é listada; visão desconhecida é ignorada
    assert r.listed == ("c1:u1", "c1:visao_geral", "c1:u1,u2", "c1:entre_competencias:n3", "c1:outra_visao")
    assert r.skipped == ("c1:outra_visao",)
    assert len(r.ready) == 4 and r.llm_calls == 4
    assert r.estimated_cost_usd == pytest.approx(COST_PER_ANALYSIS_USD + 0.10 + 0.12 + 0.10)
    escopos = [(c["view"], c["userId"], c["userIds"], c["targetLevel"]) for _, c in people.puts]
    assert escopos == [("por_pessoa", "u1", None, None), ("visao_geral", None, None, None),
                       ("entre_pessoas", None, ["u1", "u2"], None), ("entre_competencias", None, None, "3")]
    assert [p.view for p in people.fila] == ["minha_evolucao", "outra_visao"]
    resumo = result_analysis_summary(r, "c1", 5.0)
    assert resumo["by_view"]["visao_geral"]["generated"] == 1 and resumo["by_view"]["outra_visao"]["skipped"] == 1
    assert resumo["by_view"]["por_pessoa"] == {"listed": 1, "generated": 1, "failed": 0, "skipped": 0, "errors": 0,
                                               "not_reached": 0}
    assert "u1" not in json.dumps(resumo["by_view"])


def test_ciclo_teto_de_custo_soma_o_custo_de_cada_visao():
    fila = [PendingResultAnalysis("c1", "visao_geral"), PendingResultAnalysis("c1", "entre_competencias")]
    people, ia = FakePeople(fila), FakeIa()
    r = GenerateResultAnalysis(people, ia).execute(max_cost_usd=0.05)
    assert r.ready == ("c1:visao_geral",) and r.not_reached == ("c1:entre_competencias",)
    assert r.by_view["entre_competencias"]["not_reached"] == 1


def test_ciclo_enfileira_visoes_de_ciclo_so_sem_filtro_de_pessoas():
    people, ia = FakePeople([]), FakeIa()
    GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
    GenerateResultAnalysis(people, ia).execute(cycle_id="c1", user_ids=["u1"])
    assert people.visoes_de_ciclo == [True, False]
    people.enfileirar_devolve = EnqueueResultAnalysesResult(
        "done", enqueued=1, total=1, cycle_views=EnqueueResultAnalysesResult("done", enqueued=2, total=2))
    resumo = result_analysis_summary(GenerateResultAnalysis(people, ia).execute(cycle_id="c1"), "c1", 1.0)
    assert resumo["cycle_views_enqueue"] == {"enqueued": 2, "already_pending": 0, "already_fresh": 0,
                                             "not_eligible": 0, "failed_kept": 0, "total": 2}


def test_ciclo_adaptador_people_pede_e_le_cycle_views():
    base = "https://people.example/api/v1"
    s = Sessao(Resp(200, {"enqueued": 1, "total": 1, "cycleViews": {"enqueued": 2, "notEligible": 1, "total": 3}}),
               Resp(200, {"enqueued": 0}))
    p = PeopleHttpAdapter(base, lambda: "k", 5, session=s)
    r = p.enqueue_result_analyses("c1", cycle_views=True)
    assert s.calls[0][2]["json"] == {"cycleViews": True}
    assert r.cycle_views == EnqueueResultAnalysesResult("done", enqueued=2, not_eligible=1, total=3)
    assert p.enqueue_result_analyses("c1").cycle_views is None and s.calls[1][2]["json"] == {}
