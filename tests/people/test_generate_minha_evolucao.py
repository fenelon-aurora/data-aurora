"""Minha Evolução na esteira da análise (people-aurora `docs/contrato-resultados-v4.md`, seção EVOL). Nada é real."""
from __future__ import annotations

import pytest
from tests.people.test_generate_result_analysis import SEGREDO, FakeIa, FakePeople, Resp, Sessao, _rodar

from data_aurora.people.adapters.people_http import PeopleHttpAdapter
from data_aurora.people.domain.entities import (
    RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO,
    EnqueueResultAnalysesResult,
    PendingResultAnalysis,
)
from data_aurora.people.services.generate_result_analysis import (
    COST_PER_ANALYSIS_USD,
    COST_PER_EVOLUTION_USD,
    GenerateResultAnalysis,
    result_analysis_summary,
)

EVOL = RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO


def p(user: str, view: str = "por_pessoa") -> PendingResultAnalysis:
    return PendingResultAnalysis("c1", view, user_id=user)


class FakePeopleComVisoes(FakePeople):
    """Guarda as visões pedidas no enfileiramento."""

    def __init__(self, fila) -> None:
        super().__init__(fila)
        self.visoes: list[tuple[str, ...]] = []

    def enqueue_result_analyses(self, cycle_id, *, user_ids=(), retry_failed=False, views=(), **outros):
        self.visoes.append(tuple(views))
        return super().enqueue_result_analyses(cycle_id, user_ids=user_ids, retry_failed=retry_failed, **outros)

    def save_result_analysis(self, cycle_id, body):
        self.puts.append((cycle_id, body))
        self.fila = [x for x in self.fila if not (x.user_id == body["userId"] and x.view == body["view"])]
        from data_aurora.people.domain.entities import SaveResultAnalysisResult
        return SaveResultAnalysisResult("saved", status=body["status"])


def evolucao(people, ia):
    return GenerateResultAnalysis(people, ia, views=(EVOL,), cost_per_analysis_usd=COST_PER_EVOLUTION_USD)


def test_passo_da_evolucao_so_lista_a_visao_dele_e_custa_a_constante_propria():
    fila = [p("u1"), p("u1", EVOL), p("u2", EVOL), PendingResultAnalysis("c1", "visao_geral")]
    people, ia = FakePeopleComVisoes(fila), FakeIa()
    r = evolucao(people, ia).execute(cycle_id="c1")
    assert r.listed == ("c1:u1", "c1:u2") and r.ready == r.listed and r.skipped == ()
    assert [c[1]["view"] for c in people.puts] == [EVOL, EVOL]
    assert r.estimated_cost_usd == pytest.approx(2 * COST_PER_EVOLUTION_USD)
    assert people.visoes == [(EVOL,)]  # pede ao People para enfileirar só a visão dela
    assert r.views == (EVOL,) and r.by_view == {EVOL: {"listed": 2, "generated": 2, "failed": 0, "skipped": 0,
                                                       "errors": 0, "not_reached": 0}}
    # a por pessoa continua na fila, para o passo dela
    assert [(x.view, x.user_id) for x in people.fila] == [("por_pessoa", "u1"), ("visao_geral", "")]


def test_passo_da_analise_nao_lista_mais_a_minha_evolucao_e_nao_manda_views():
    fila = [p("u1"), p("u1", EVOL)]
    people, ia = FakePeopleComVisoes(fila), FakeIa()
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1", dry_run=True)
    assert r.listed == ("c1:u1",) and r.skipped == () and r.projected_cost_usd == pytest.approx(COST_PER_ANALYSIS_USD)
    assert r.by_view == {"por_pessoa": {"listed": 1, "generated": 0, "failed": 0, "skipped": 0, "errors": 0,
                                        "not_reached": 0}}
    GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
    assert people.visoes == [()]


def test_resumo_traz_visoes_e_contagem_por_visao_sem_texto():
    people, ia = FakePeopleComVisoes([p("u1", EVOL)]), FakeIa()
    ia.sem_achado.add("u1")
    resumo = result_analysis_summary(evolucao(people, ia).execute(cycle_id="c1"), "c1", 1.0)
    assert resumo["views"] == [EVOL] and resumo["by_view"][EVOL]["failed"] == 1
    assert resumo["failure_reasons"] == {"no_valid_findings": 1}
    assert SEGREDO not in str(resumo) and "u1" not in str(resumo)


def test_teto_de_custo_vale_por_visao():
    people, ia = FakePeopleComVisoes([p("u1", EVOL), p("u2", EVOL)]), FakeIa()
    r = evolucao(people, ia).execute(cycle_id="c1", max_cost_usd=COST_PER_EVOLUTION_USD)
    assert r.ready == ("c1:u1",) and r.not_reached == ("c1:u2",)
    assert r.by_view[EVOL]["not_reached"] == 1


def test_adaptador_people_enfileirar_com_views_le_by_view():
    s = Sessao(Resp(200, {"cycleId": "c1", "enqueued": 0, "total": 0, "byView": {EVOL: {
        "enqueued": 2, "alreadyPending": 1, "alreadyFresh": 3, "notEligible": 1, "failedKept": 0, "total": 7}}}))
    people = PeopleHttpAdapter("https://people.example/api/v1", lambda: "k", 5, session=s)
    r = people.enqueue_result_analyses("c1", user_ids=("u1",), views=(EVOL,))
    assert r == EnqueueResultAnalysesResult("done", enqueued=2, already_pending=1, already_fresh=3, not_eligible=1,
                                            failed_kept=0, total=7)
    assert s.calls[0][2]["json"] == {"userIds": ["u1"], "views": [EVOL]}


def test_script_passo_evolucao_sozinho_aceita_user_ids_e_refazer_falhas(monkeypatch, capsys):
    codigo, caso, _ = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--passos", "evolucao", "--user-ids", "u1")
    assert codigo == 0 and caso.chamadas[0]["user_ids"] == ["u1"] and caso.chamadas[0]["dry_run"] is True
    codigo, caso, _ = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--passos", "analise,evolucao", "--executar",
                             "--refazer-falhas")
    assert codigo == 0 and len(caso.chamadas) == 2 and all(c["retry_failed"] for c in caso.chamadas)
    codigo, caso, _ = _rodar(monkeypatch, capsys, "--cycle-id", "c1", "--passos", "etapa_3,evolucao",
                             "--user-ids", "u1")
    assert codigo == 2 and caso.chamadas == []
