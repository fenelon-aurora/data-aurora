"""Análise por modelo de nota (`resultModel`): a esteira repassa o modelo do pedido para a leitura da entrada e para a
gravação; com `b` (o oficial, padrão quando o People não manda) nenhuma chamada leva o campo."""
from __future__ import annotations

import json

from data_aurora.people.adapters.people_http import (
    RESULT_ANALYSIS_INPUT_PATH,
    RESULT_ANALYSIS_SAVE_PATH,
    PeopleHttpAdapter,
)
from data_aurora.people.domain.entities import (
    EnqueueResultAnalysesResult,
    FacetEvidenceInput,
    PendingResultAnalysis,
    SaveResultAnalysisResult,
)
from data_aurora.people.services.generate_result_analysis import GenerateResultAnalysis, result_analysis_summary

SEGREDO = "TEXTO-SENSIVEL-DA-EVIDENCIA"


def pedido(user: str, modelo: str | None = None) -> PendingResultAnalysis:
    if modelo is None:  # como um People antigo: sem o campo
        return PendingResultAnalysis("c1", "por_pessoa", user_id=user)
    return PendingResultAnalysis("c1", "por_pessoa", user_id=user, result_model=modelo)


class FakePeople:
    def __init__(self, fila: list[PendingResultAnalysis]) -> None:
        self.fila = list(fila)
        self.entradas: list[PendingResultAnalysis] = []
        self.puts: list[dict] = []

    def enqueue_result_analyses(self, cycle_id, **_kw):
        return EnqueueResultAnalysesResult("done")

    def list_pending_result_analyses(self, *, limit=50):
        return tuple(self.fila[:limit])

    def get_result_analysis_input(self, pending):
        self.entradas.append(pending)
        corpo = {"cycleId": "c1", "view": "por_pessoa", "userId": pending.user_id,
                 "inputDigest": f"d-{pending.user_id}-{pending.result_model}",
                 "evidence": [{"evidenceId": "e1", "text": SEGREDO}]}
        if pending.result_model != "b":
            corpo["resultModel"] = pending.result_model
        return FacetEvidenceInput(pending.key, body=corpo)

    def save_result_analysis(self, cycle_id, body):
        self.puts.append(body)
        return SaveResultAnalysisResult("saved", status=body["status"])


class FakeIa:
    def __init__(self, ecoar: str | None = None) -> None:
        self.entradas: list[dict] = []
        self.ecoar = ecoar

    def result_analysis(self, body: dict) -> dict:
        self.entradas.append(body)
        saida = {"cycleId": body["cycleId"], "view": body["view"], "userId": body["userId"], "userIds": None,
                 "targetLevel": None, "status": "ready", "inputDigest": body["inputDigest"], "opening": "x",
                 "blocks": [], "failureReason": None, "promptVersion": "por_pessoa.3", "model": "modelo-x"}
        if self.ecoar is not None:
            saida["resultModel"] = self.ecoar
        return saida


def test_repassa_o_modelo_na_entrada_e_na_gravacao_e_conta_por_modelo():
    fila = [pedido("u1"), pedido("u1", "c"), pedido("u1", "a"), pedido("u2", "b"), pedido("u2", "d")]
    people, ia = FakePeople(fila), FakeIa()
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1", dry_run=False)
    # Cada modelo da mesma pessoa é um pedido próprio (a chave do `b` fica como antes).
    assert r.listed == ("c1:u1", "c1:u1:mc", "c1:u1:ma", "c1:u2", "c1:u2:md") and r.ready == r.listed
    assert [p.result_model for p in people.entradas] == ["b", "c", "a", "b", "d"]
    assert [p.get("resultModel") for p in people.puts] == [None, "c", "a", None, "d"]
    assert all("resultModel" not in p for p in (people.puts[0], people.puts[3]))
    # A IA recebe a entrada do People como está.
    assert [e.get("resultModel") for e in ia.entradas] == [None, "c", "a", None, "d"]
    assert r.generated_by_model == {"b": 2, "c": 1, "a": 1, "d": 1}
    resumo = result_analysis_summary(r, "c1", 10.0)
    assert resumo["generated_by_model"] == {"a": 1, "b": 2, "c": 1, "d": 1} and resumo["step"] == "result_analysis"
    assert SEGREDO not in json.dumps(resumo)


def test_b_explicito_e_ausente_gravam_o_mesmo_corpo_sem_o_campo_mesmo_se_a_ia_ecoar():
    corpos = []
    for p in (pedido("u1"), pedido("u1", "b")):
        people = FakePeople([p])
        GenerateResultAnalysis(people, FakeIa(ecoar="c")).execute(cycle_id="c1")
        corpos.append(json.dumps(people.puts[0], sort_keys=False))
    assert corpos[0] == corpos[1] and "resultModel" not in corpos[0]
    # Modelo em sombra: vale o do pedido, nunca o que a IA ecoar.
    people = FakePeople([pedido("u1", "a")])
    GenerateResultAnalysis(people, FakeIa(ecoar="c")).execute(cycle_id="c1")
    assert people.puts[0]["resultModel"] == "a"


def test_modelo_desconhecido_e_ignorado_sem_chamar_a_ia():
    people, ia = FakePeople([pedido("u1", "e"), pedido("u2", "c")]), FakeIa()
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
    assert r.skipped == ("c1:u1:me",) and r.ready == ("c1:u2:mc",)
    assert [e["userId"] for e in ia.entradas] == ["u2"] and len(people.puts) == 1
    assert r.generated_by_model == {"e": 0, "c": 1}


def test_dry_run_conta_os_modelos_listados_sem_gerar():
    people = FakePeople([pedido("u1"), pedido("u1", "c")])
    r = GenerateResultAnalysis(people, FakeIa()).execute(cycle_id="c1", dry_run=True)
    assert r.generated_by_model == {"b": 0, "c": 0} and people.entradas == []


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

    def put(self, url, **kw):
        return self._r("PUT", url, **kw)


def test_adaptador_people_le_e_repassa_o_modelo():
    base = "https://people.example/api/v1"
    s = Sessao(
        Resp(200, [{"cycleId": "c1", "view": "por_pessoa", "userId": "u1"},
                   {"cycleId": "c1", "view": "por_pessoa", "userId": "u1", "resultModel": "b"},
                   {"cycleId": "c1", "view": "por_pessoa", "userId": "u1", "resultModel": "C"}]),
        Resp(200, {"inputDigest": "d1"}), Resp(200, {"inputDigest": "d1"}), Resp(200, {"inputDigest": "d2"}),
        Resp(200, {"status": "ready"}),
    )
    p = PeopleHttpAdapter(base, lambda: "k", 5, session=s)
    antigo, b, c = p.list_pending_result_analyses()
    assert antigo == b == PendingResultAnalysis("c1", "por_pessoa", "u1") and c.result_model == "c"
    for item in (antigo, b, c):
        p.get_result_analysis_input(item)
    assert s.calls[1][1] == base + RESULT_ANALYSIS_INPUT_PATH.format(id="c1")
    # `b`: a consulta fica como antes, sem o campo.
    assert s.calls[1][2]["params"] == s.calls[2][2]["params"] == {"view": "por_pessoa", "userId": "u1"}
    assert s.calls[3][2]["params"] == {"view": "por_pessoa", "userId": "u1", "resultModel": "c"}
    corpo = {"status": "ready", "resultModel": "c"}
    p.save_result_analysis("c1", corpo)
    assert s.calls[4][1] == base + RESULT_ANALYSIS_SAVE_PATH.format(id="c1") and s.calls[4][2]["json"] == corpo


class PeopleQueConta(FakePeople):
    def __init__(self) -> None:
        super().__init__([])
        self.enfileirados: list[dict] = []

    def enqueue_result_analyses(self, cycle_id, **kw):
        self.enfileirados.append({"cycle_id": cycle_id, **kw})
        return EnqueueResultAnalysesResult("done")


def test_modelos_em_sombra_entram_na_fila_junto_com_o_oficial_sem_depender_de_tela():
    people = PeopleQueConta()
    GenerateResultAnalysis(people, FakeIa(), shadow_models=("a", "c", "d", "b", "x")).execute(cycle_id="c1")
    assert [e.get("result_model", "b") for e in people.enfileirados] == ["b", "a", "c", "d"]
    oficial, *sombra = people.enfileirados
    # Mesmos parâmetros do oficial (visões do ciclo incluídas), só o modelo muda.
    assert all({k: v for k, v in e.items() if k != "result_model"} == oficial for e in sombra)
    assert "result_model" not in oficial


def test_sem_modelos_em_sombra_so_o_oficial_e_em_dry_run_nada_e_enfileirado():
    people = PeopleQueConta()
    GenerateResultAnalysis(people, FakeIa()).execute(cycle_id="c1")
    assert len(people.enfileirados) == 1 and "result_model" not in people.enfileirados[0]
    people = PeopleQueConta()
    GenerateResultAnalysis(people, FakeIa(), shadow_models=("a",)).execute(cycle_id="c1", dry_run=True)
    assert people.enfileirados == []


def test_adaptador_manda_resultModel_no_enfileiramento_so_fora_do_oficial(monkeypatch):
    corpos: list[dict] = []

    class Resp:
        status_code = 200

        def json(self):
            return {"enqueued": 0}

    adapter = PeopleHttpAdapter.__new__(PeopleHttpAdapter)
    monkeypatch.setattr(adapter, "_request", lambda metodo, caminho, json=None, **_k: corpos.append(json) or Resp(),
                        raising=False)
    adapter.enqueue_result_analyses("c1")
    adapter.enqueue_result_analyses("c1", result_model="c", cycle_views=True)
    assert corpos == [{}, {"cycleViews": True, "resultModel": "c"}]
