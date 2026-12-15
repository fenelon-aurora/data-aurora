"""Versão do prompt da análise no enfileiramento (integração v4): a esteira pergunta à IA e manda ao People, para uma
troca de prompt regenerar as análises sem ninguém abrir tela. Nada é real."""
from __future__ import annotations

import pytest
from tests.people.test_generate_result_analysis import FakeIa, FakePeople, Resp, Sessao

from data_aurora.ia.adapters.ia_http import RESULT_ANALYSIS_VERSION_PATH, IaHttpAdapter
from data_aurora.people.adapters.people_http import PeopleHttpAdapter
from data_aurora.people.domain.entities import RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO
from data_aurora.people.services.generate_result_analysis import (
    COST_PER_EVOLUTION_USD,
    GenerateResultAnalysis,
    result_analysis_summary,
)
from data_aurora.shared.domain.errors import ConfigError, UpstreamError

EVOL = RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO


class IaComVersao(FakeIa):
    def __init__(self, versoes) -> None:
        super().__init__()
        self.versoes = versoes
        self.perguntas = 0

    def result_analysis_prompt_versions(self):
        self.perguntas += 1
        if isinstance(self.versoes, Exception):
            raise self.versoes
        return self.versoes


def _evolucao(people, ia):
    return GenerateResultAnalysis(people, ia, views=(EVOL,), cost_per_analysis_usd=COST_PER_EVOLUTION_USD)


def test_versao_vai_sempre_como_objeto_e_aparece_no_resumo():
    people, ia = FakePeople([]), IaComVersao({"por_pessoa": "por_pessoa.3"})
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
    assert people.versoes_de_prompt == [{"por_pessoa": "por_pessoa.3"}] and people.visoes_de_ciclo == [True]
    assert r.prompt_version == {"por_pessoa": "por_pessoa.3"}
    assert result_analysis_summary(r, "c1", 1.0)["prompt_version"] == {"por_pessoa": "por_pessoa.3"}


def test_versao_por_visao_vai_como_objeto_so_com_as_visoes_da_instancia():
    versoes = {"por_pessoa": "por_pessoa.3", "visao_geral": "ciclo.1", EVOL: "minha_evolucao.1", "nova": "n.1"}
    people = FakePeople([])
    GenerateResultAnalysis(people, IaComVersao(versoes)).execute(cycle_id="c1")
    _evolucao(people, IaComVersao(versoes)).execute(cycle_id="c1")
    assert people.versoes_de_prompt == [{"por_pessoa": "por_pessoa.3", "visao_geral": "ciclo.1"},
                                        {EVOL: "minha_evolucao.1"}]


def test_minha_evolucao_sem_versao_informada_enfileira_sem_versao():
    people, ia = FakePeople([]), IaComVersao({"por_pessoa": "por_pessoa.3"})
    r = _evolucao(people, ia).execute(cycle_id="c1")
    assert people.versoes_de_prompt == [None] and r.prompt_version is None


@pytest.mark.parametrize("falha", [None, UpstreamError("ia", "x", 500), UpstreamError("ia", "x"), ConfigError("x")])
def test_rota_indisponivel_ou_erro_enfileira_sem_versao(falha):
    people, ia = FakePeople([]), IaComVersao(falha)
    r = GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
    assert people.versoes_de_prompt == [None] and r.enqueue.status == "done" and r.prompt_version is None


def test_chave_recusada_na_versao_para_a_execucao():
    people, ia = FakePeople([]), IaComVersao(UpstreamError("ia", "x", 403))
    with pytest.raises(UpstreamError):
        GenerateResultAnalysis(people, ia).execute(cycle_id="c1")
    assert people.versoes_de_prompt == []


def test_sem_enfileiramento_nao_pergunta_a_versao():
    people, ia = FakePeople([]), IaComVersao({"por_pessoa": "por_pessoa.3"})
    GenerateResultAnalysis(people, ia).execute(cycle_id="c1", dry_run=True)
    GenerateResultAnalysis(people, ia).execute()
    assert ia.perguntas == 0 and people.versoes_de_prompt == []


def test_analista_sem_o_metodo_enfileira_sem_versao():
    people = FakePeople([])
    GenerateResultAnalysis(people, FakeIa()).execute(cycle_id="c1")
    assert people.versoes_de_prompt == [None]


# ---- adaptadores ----

def _ia(*respostas: Resp) -> tuple[IaHttpAdapter, Sessao]:
    s = Sessao(*respostas)
    return IaHttpAdapter("https://ia.example", lambda: "k", 5, session=s), s


def test_ia_le_a_versao_da_rota():
    ia, s = _ia(Resp(200, {"view": "por_pessoa", "promptVersion": "por_pessoa.3"}))
    assert ia.result_analysis_prompt_versions() == {"por_pessoa": "por_pessoa.3"}
    assert s.calls[0][0] == "GET" and s.calls[0][1].endswith(RESULT_ANALYSIS_VERSION_PATH)
    ia, _ = _ia(Resp(200, {"promptVersions": {"por_pessoa": "p.4", EVOL: "m.2", "x": 3}}))
    assert ia.result_analysis_prompt_versions() == {"por_pessoa": "p.4", EVOL: "m.2"}
    ia, _ = _ia(Resp(200, {"promptVersion": "p.5"}))
    assert ia.result_analysis_prompt_versions() == {"por_pessoa": "p.5"}


@pytest.mark.parametrize("status", [404, 405, 501])
def test_ia_rota_nao_publicada_devolve_none(status):
    ia, _ = _ia(Resp(status))
    assert ia.result_analysis_prompt_versions() is None


def test_ia_erro_ou_resposta_sem_versao_levanta():
    ia, _ = _ia(Resp(500))
    with pytest.raises(UpstreamError):
        ia.result_analysis_prompt_versions()
    ia, _ = _ia(Resp(200, {"view": "por_pessoa"}))
    with pytest.raises(UpstreamError):
        ia.result_analysis_prompt_versions()


def test_people_manda_prompt_version_texto_ou_objeto_e_so_quando_informada():
    s = Sessao(Resp(200, {"enqueued": 1}), Resp(200, {"enqueued": 0}), Resp(200, {"enqueued": 0}))
    p = PeopleHttpAdapter("https://people.example/api/v1", lambda: "k", 5, session=s)
    p.enqueue_result_analyses("c1", cycle_views=True, prompt_version="por_pessoa.3")
    p.enqueue_result_analyses("c1", views=(EVOL,), prompt_version={EVOL: "m.1"})
    p.enqueue_result_analyses("c1")
    assert s.calls[0][2]["json"] == {"cycleViews": True, "promptVersion": "por_pessoa.3"}
    assert s.calls[1][2]["json"] == {"views": [EVOL], "promptVersion": {EVOL: "m.1"}}
    assert s.calls[2][2]["json"] == {}
