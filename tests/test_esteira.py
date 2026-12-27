"""Esteira de geração de um ciclo (`data_aurora.esteira`): ordem, dependências, teto repartido, consumo, resumo."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from data_aurora import esteira
from data_aurora.esteira import (
    FALHOU,
    OK,
    PULADO,
    SEM_TRABALHO,
    TETO,
    ContextoPasso,
    Passo,
    motivo_para_pular,
    resumo_padrao,
    rodar_esteira,
    situacao_da_tarefa,
    teto_do_passo,
)
from data_aurora.people.domain.entities import (
    EnqueueResultAnalysesResult,
    GenerateFacetEvidenceResult,
    GenerateFacetRubricScoreResult,
    GenerateManagerReadingResult,
    GenerateResultAnalysisResult,
)
from data_aurora.people.domain.hard_skill import GenerateHardSkillResult
from data_aurora.people.domain.hard_skill_knowledge import GenerateHardSkillKnowledgeResult
from data_aurora.shared.consumo_ia import MedidorConsumoIA, consumo_da_resposta


def test_ordem_dos_passos_e_ponto_de_encaixe():
    assert esteira.NOMES == ("evidencia", "conhecimento_hard", "etapa_1", "ler_gestor", "etapa_2", "etapa_3",
                             "referencia_hard", "faixa_hard", "analise", "evolucao")
    assert esteira.passo("referencia_hard").depende_de == ()
    # A faixa depende do conhecimento observado (passo próprio), não mais da etapa 1.
    assert esteira.passo("faixa_hard").depende_de == ("referencia_hard", "conhecimento_hard")
    assert esteira.passo("conhecimento_hard").depende_de == ("evidencia",)
    # O peso do conhecimento saiu da etapa 1: a soma dos dois continua 1.
    assert esteira.passo("conhecimento_hard").peso + esteira.passo("etapa_1").peso == pytest.approx(1.0)
    assert esteira.passo("conhecimento_hard").peso == pytest.approx(0.15)
    assert esteira.passo("etapa_2").depende_de == ("etapa_1", "ler_gestor")
    assert esteira.passo("analise").depende_de == ()  # a nota já gravada basta
    assert esteira.passo("evolucao").depende_de == ("analise",)
    with pytest.raises(KeyError):
        esteira.passo("minha_evolucao")


def test_teto_repartido_por_peso_entre_o_passo_e_os_seguintes():
    a, b, c = Passo("a", None), Passo("b", None, peso=2), Passo("z", None, peso=0)
    assert teto_do_passo(9.0, 0.0, a, [b, c]) == 3.0
    # O que o passo anterior não gastou passa para os seguintes.
    assert teto_do_passo(9.0, 1.0, b, [c]) == 8.0
    assert teto_do_passo(9.0, 10.0, a, [b]) == 0.0
    # Peso 0: sem teto próprio, recebe o que sobrou.
    assert teto_do_passo(9.0, 0.0, c, [a, b]) == 9.0


def test_dependencia_que_falhou_ou_foi_pulada_pula_o_passo():
    p = Passo("x", None, depende_de=("a", "b"))
    assert motivo_para_pular(p, {"a": OK, "b": SEM_TRABALHO}) is None
    assert motivo_para_pular(p, {"a": TETO}) is None
    assert motivo_para_pular(p, {}) is None  # dependência fora desta execução não conta
    assert motivo_para_pular(p, {"a": OK, "b": FALHOU}) == "dependencia_falhou:b"
    assert motivo_para_pular(p, {"a": PULADO}) == "dependencia_pulado:a"


def test_situacao_da_tarefa_no_airflow():
    assert situacao_da_tarefa("failed", None) == FALHOU
    assert situacao_da_tarefa("upstream_failed", None) == FALHOU
    assert situacao_da_tarefa("skipped", None) == PULADO
    assert situacao_da_tarefa(None, None) == PULADO
    assert situacao_da_tarefa("success", {"pending_total": 0, "listed": []}) == SEM_TRABALHO
    assert situacao_da_tarefa("success", {"pending_total": 2, "created": ["k"]}) == OK
    assert situacao_da_tarefa("success", {"budget_exhausted": True}) == TETO
    assert situacao_da_tarefa("success", {"pending_total": 3, "not_reached": 2}) == TETO


def test_resumo_padrao_aceita_listas_e_contagens():
    nota = {"pending_total": 4, "created": ["a"], "replaced": ["b"], "merged": [], "unchanged": ["c"],
            "skipped": ["d"], "not_reached": ["e"], "conflicts": [], "errors": ["f"], "llm_calls": 6,
            "estimated_cost_usd": 0.3, "consumo_ia": {"informado": True, "tokens_entrada": 10, "tokens_saida": 5}}
    linha = resumo_padrao("etapa_1", nota)
    assert (linha["pendentes"], linha["gerados"], linha["sem_mudanca"], linha["pulados"], linha["falhas"]) == (
        4, 2, 1, 2, 1)
    assert linha["fonte_custo"] == "tentativas_informadas_pela_ia" and linha["tokens_entrada"] == 10
    analise = {"pending_total": 3, "generated": 2, "failed": 1, "errors": 0, "skipped": 0, "llm_calls": 3,
               "estimated_cost_usd": 0.9, "consumo_ia": {"informado": False}}
    linha = resumo_padrao("analise", analise)
    assert (linha["gerados"], linha["falhas"], linha["fonte_custo"], linha["tokens_entrada"]) == (
        2, 1, "estimativa_por_chamada", None)
    assert resumo_padrao("evidencia", {"pending_total": 0})["fonte_custo"] == "sem_estimativa"


# ---- execução com casos de uso falsos ----

class Caso:
    def __init__(self, nome: str, ordem: list[str], resposta, ia=None) -> None:
        self.nome, self.ordem, self.resposta, self.ia = nome, ordem, resposta, ia
        self.chamadas: list[dict] = []

    def execute(self, **kw):
        nome = f"etapa_{kw['stage']}" if "stage" in kw else self.nome
        self.ordem.append(nome)
        self.chamadas.append(kw)
        if self.ia is not None:
            self.ia.rubric_score({})
        r = self.resposta(kw) if callable(self.resposta) else self.resposta
        if isinstance(r, Exception):
            raise r
        return r


def _container(**respostas):
    ordem: list[str] = []
    class IaFalsa:
        def rubric_score(self, body):
            return {"rows": [{"consumo": {"tentativas": 1, "tokensEntrada": 100, "tokensSaida": 20}}]}

    ia = MedidorConsumoIA(IaFalsa())
    ia_ref = ia  # o falso chama a IA para o medidor somar o consumo

    def nota(kw):
        r = respostas.get(f"etapa_{kw['stage']}")
        if r is not None:
            return r
        return GenerateFacetRubricScoreResult("v", 1, ("k",), created=("k",), llm_calls=2,
                                              estimated_cost_usd=0.1, stage=kw["stage"])

    analise = respostas.get("analise") or GenerateResultAnalysisResult(
        2, listed=("c1:u1",), ready=("c1:u1",), llm_calls=1, estimated_cost_usd=0.3,
        enqueue=EnqueueResultAnalysesResult("done", enqueued=1))
    container = SimpleNamespace(
        generate_facet_evidence=Caso("evidencia", ordem, respostas.get("evidencia")
                                     or GenerateFacetEvidenceResult("ev", 0)),
        generate_manager_reading=Caso("ler_gestor", ordem, respostas.get("ler_gestor")
                                      or GenerateManagerReadingResult("lv", 0)),
        generate_facet_rubric_score=Caso("nota", ordem, nota, ia=ia_ref),
        generate_result_analysis=Caso("analise", ordem, analise),
        generate_hard_skill_reference=Caso("referencia_hard", ordem, respostas.get("referencia_hard")
                                           or GenerateHardSkillResult("rv", 0)),
        generate_hard_skill_band=Caso("faixa_hard", ordem, respostas.get("faixa_hard")
                                      or GenerateHardSkillResult("bv", 0)),
        generate_hard_skill_knowledge=Caso("conhecimento_hard", ordem, respostas.get("conhecimento_hard")
                                           or GenerateHardSkillKnowledgeResult("kv", 0)),
        generate_minha_evolucao=Caso("evolucao", ordem, respostas.get("evolucao") or GenerateResultAnalysisResult(
            0, enqueue=EnqueueResultAnalysesResult("done", already_fresh=1, total=1))),
        consumo_ia=ia,
    )
    return container, ordem


BASE = ContextoPasso(cycle_id="c1", limit=20, max_cost_usd=2.0, dry_run=False)


def test_roda_todos_na_ordem_com_o_teto_repartido_e_o_resumo_unico():
    container, ordem = _container()
    execucao = rodar_esteira(container, BASE)
    assert ordem == ["evidencia", "conhecimento_hard", "etapa_1", "ler_gestor", "etapa_2", "etapa_3",
                     "referencia_hard", "faixa_hard", "analise", "evolucao"]
    tetos = [c["max_cost_usd"] for c in container.generate_facet_rubric_score.chamadas]
    # conhecimento_hard: 2 × 0,15/8; etapa_1: 2 × 0,85/7,85; etapa_2: (2 - 0,1)/6; etapa_3: (2 - 0,2)/5; hard sem
    # gasto; análise: (2 - 0,3)/2; evolução: (2 - 0,6)/1.
    assert container.generate_hard_skill_knowledge.chamadas[0]["max_cost_usd"] == 0.04
    assert tetos == [0.22, 0.32, 0.36]
    assert container.generate_result_analysis.chamadas[0]["max_cost_usd"] == pytest.approx(0.85)
    assert container.generate_minha_evolucao.chamadas[0]["max_cost_usd"] == pytest.approx(1.4)
    assert container.generate_result_analysis.chamadas[0]["cycle_id"] == "c1"
    passos = {p["passo"]: p for p in execucao["passos"]}
    assert passos["evidencia"]["situacao"] == SEM_TRABALHO and passos["etapa_1"]["situacao"] == OK
    # Consumo informado pela IA, por passo (D-07): a análise não informa.
    assert passos["etapa_2"]["tokens_entrada"] == 100 and passos["etapa_2"]["tokens_saida"] == 20
    assert passos["analise"]["tokens_entrada"] is None and passos["analise"]["fonte_custo"] == "estimativa_por_chamada"
    total = execucao["total"]
    assert total["custo_estimado_usd"] == pytest.approx(0.6) and total["gerados"] == 4
    assert total["tokens_entrada_informados"] == 300 and total["passos_com_falha"] == []


def test_falha_pula_so_quem_depende_dela():
    container, ordem = _container(etapa_1=RuntimeError("x"))
    execucao = rodar_esteira(container, BASE)
    passos = {p["passo"]: p for p in execucao["passos"]}
    assert passos["etapa_1"]["situacao"] == FALHOU and passos["etapa_1"]["motivo"].startswith("RuntimeError")
    # etapa_2 depende da etapa_1 e etapa_3 da etapa_2: puladas. Leitura do gestor e análise rodam.
    assert passos["etapa_2"]["situacao"] == PULADO and passos["etapa_3"]["situacao"] == PULADO
    assert passos["etapa_2"]["motivo"] == "dependencia_falhou:etapa_1"
    assert ordem == ["evidencia", "conhecimento_hard", "etapa_1", "ler_gestor", "referencia_hard", "faixa_hard",
                     "analise", "evolucao"]
    assert execucao["total"]["passos_com_falha"] == ["etapa_1"]
    assert execucao["total"]["passos_pulados"] == ["etapa_2", "etapa_3"]


def test_falha_da_evidencia_pula_a_cadeia_da_nota_mas_nao_a_analise():
    container, ordem = _container(evidencia=RuntimeError("x"))
    rodar_esteira(container, BASE)
    # Sem evidência, o conhecimento da hard skill é pulado e, com ele, a faixa.
    assert ordem == ["evidencia", "ler_gestor", "referencia_hard", "analise", "evolucao"]


def test_referencia_hard_em_falha_pula_a_faixa_mas_nao_a_analise_nem_a_evolucao():
    container, ordem = _container(referencia_hard=RuntimeError("x"))
    execucao = rodar_esteira(container, BASE)
    passos = {p["passo"]: p for p in execucao["passos"]}
    assert passos["faixa_hard"]["situacao"] == PULADO
    assert passos["faixa_hard"]["motivo"] == "dependencia_falhou:referencia_hard"
    assert ordem[-2:] == ["analise", "evolucao"] and "faixa_hard" not in ordem


def test_hard_sem_trabalho_nao_pula_a_faixa_e_faixa_em_falha_nao_segura_a_analise():
    container, ordem = _container(faixa_hard=RuntimeError("x"))
    execucao = rodar_esteira(container, BASE)
    passos = {p["passo"]: p for p in execucao["passos"]}
    assert passos["referencia_hard"]["situacao"] == SEM_TRABALHO and passos["faixa_hard"]["situacao"] == FALHOU
    assert ordem[-3:] == ["faixa_hard", "analise", "evolucao"]


def test_resumo_da_hard_conta_prontos_como_gerados():
    pronto = GenerateHardSkillResult("rv", 2, listed=("a", "b"), ready=("a", "b"), llm_calls=2,
                                     estimated_cost_usd=0.2)
    container, _ = _container(referencia_hard=pronto)
    passos = {p["passo"]: p for p in rodar_esteira(container, BASE)["passos"]}
    assert passos["referencia_hard"]["situacao"] == OK and passos["referencia_hard"]["gerados"] == 2


def test_falha_da_analise_pula_a_minha_evolucao():
    container, ordem = _container(analise=RuntimeError("x"))
    execucao = rodar_esteira(container, BASE)
    passos = {p["passo"]: p for p in execucao["passos"]}
    assert "evolucao" not in ordem and passos["evolucao"]["motivo"] == "dependencia_falhou:analise"


def test_teto_esgotado_nao_comeca_os_passos_seguintes_mas_em_contagem_roda_tudo():
    caro = GenerateFacetRubricScoreResult("v", 9, ("k",), created=("k",), llm_calls=40, estimated_cost_usd=2.0,
                                          stage=1)
    container, ordem = _container(etapa_1=caro)
    execucao = rodar_esteira(container, BASE)
    passos = {p["passo"]: p for p in execucao["passos"]}
    assert ordem == ["evidencia", "conhecimento_hard", "etapa_1"]
    assert {passos[n]["situacao"] for n in ("ler_gestor", "etapa_2", "etapa_3", "referencia_hard", "faixa_hard",
                                            "analise", "evolucao")} == {TETO}
    container, ordem = _container(etapa_1=caro)
    rodar_esteira(container, ContextoPasso(cycle_id="c1", limit=20, max_cost_usd=2.0, dry_run=True))
    assert len(ordem) == 10
    assert all(c["dry_run"] for c in container.generate_facet_rubric_score.chamadas)


def test_so_os_passos_pedidos_e_dependencia_fora_da_execucao_nao_pula():
    container, ordem = _container()
    execucao = rodar_esteira(container, BASE, ["etapa_3", "analise"])
    assert ordem == ["etapa_3", "analise"] and [p["passo"] for p in execucao["passos"]] == ["etapa_3", "analise"]
    # Com só dois passos, a etapa 3 fica com metade do teto.
    assert container.generate_facet_rubric_score.chamadas[0]["max_cost_usd"] == 1.0


def test_segunda_execucao_sem_pendentes_nao_gasta():
    vazio = GenerateFacetRubricScoreResult("v", 0)
    container, _ = _container(etapa_1=vazio, etapa_2=vazio, etapa_3=vazio, analise=GenerateResultAnalysisResult(
        0, enqueue=EnqueueResultAnalysesResult("done", already_fresh=3, total=3)))
    container.generate_facet_rubric_score.ia = None
    execucao = rodar_esteira(container, BASE)
    assert execucao["total"]["custo_estimado_usd"] == 0 and execucao["total"]["gerados"] == 0
    assert {p["situacao"] for p in execucao["passos"]} == {SEM_TRABALHO}


# ---- medidor de consumo ----

def test_consumo_da_resposta_no_topo_nas_linhas_ou_ausente():
    assert consumo_da_resposta({"consumo": {"tentativas": 2, "tokensEntrada": 5, "tokensSaida": 1}}) == (2, 5, 1)
    assert consumo_da_resposta({"rows": [{"consumo": {"tentativas": 1, "tokensEntrada": 3, "tokensSaida": 2}},
                                         {"consumo": None}, {"consumo": {"tokensEntrada": 4}}]}) == (1, 7, 2)
    assert consumo_da_resposta({"status": "ready", "blocks": []}) is None
    assert consumo_da_resposta(["x"]) is None


def test_medidor_repassa_atributos_internos_e_mede_por_bloco():
    class Ia:
        _invocador = object()

        def manager_reading(self, body):
            return {"consumo": {"tentativas": 1, "tokensEntrada": 10, "tokensSaida": 4}}

        def result_analysis(self, body):
            return {"status": "ready"}

    ia = MedidorConsumoIA(Ia())
    assert ia._invocador is Ia._invocador
    with ia.medir() as parcial:
        ia.manager_reading({})
        ia.result_analysis({})
    assert parcial.json() == {"informado": True, "respostas": 2, "respostas_com_consumo": 1, "tentativas": 1,
                              "tokens_entrada": 10, "tokens_saida": 4}
    with ia.medir() as vazio:
        ia.result_analysis({})
    assert vazio.informado is False and vazio.respostas == 1


# ---- script local ----

def test_script_falha_de_um_passo_segue_e_sai_com_codigo_1(monkeypatch, capsys):
    import importlib.util
    import json
    from pathlib import Path

    import data_aurora.container as container_mod

    container, ordem = _container(ler_gestor=RuntimeError("x"))
    monkeypatch.setattr(container_mod, "build_container", lambda: container)
    monkeypatch.setenv("DATA_ENVIRONMENT", "dev")
    monkeypatch.setenv("IA_RUBRIC_SCORE_LAMBDA", "worker-dev")
    monkeypatch.setattr("sys.argv", ["rodar_etapas_local.py", "--cycle-id", "c1", "--executar"])
    caminho = Path(__file__).resolve().parents[1] / "scripts" / "rodar_etapas_local.py"
    spec = importlib.util.spec_from_file_location("rodar_etapas_local", caminho)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    assert modulo.main() == 1
    linhas = [json.loads(x) for x in capsys.readouterr().out.strip().splitlines()]
    assert [x["passo"] for x in linhas[:-1]] == list(esteira.NOMES)
    final = linhas[-1]["resumo_da_execucao"]
    assert final["total"]["passos_com_falha"] == ["ler_gestor"]
    assert final["total"]["passos_pulados"] == ["etapa_2", "etapa_3"]
    assert ordem == ["evidencia", "conhecimento_hard", "etapa_1", "ler_gestor", "referencia_hard", "faixa_hard",
                     "analise", "evolucao"]


def test_conhecimento_hard_em_falha_pula_a_faixa_mas_nao_a_nota_nem_a_analise():
    container, ordem = _container(conhecimento_hard=RuntimeError("x"))
    execucao = rodar_esteira(container, BASE)
    passos = {p["passo"]: p for p in execucao["passos"]}
    assert passos["conhecimento_hard"]["situacao"] == FALHOU
    assert passos["faixa_hard"]["situacao"] == PULADO
    assert passos["faixa_hard"]["motivo"] == "dependencia_falhou:conhecimento_hard"
    assert "faixa_hard" not in ordem and {"etapa_1", "etapa_3", "analise", "evolucao"} <= set(ordem)


def test_resumo_do_conhecimento_hard_so_com_contadores():
    from data_aurora.people.services.generate_hard_skill_knowledge import hard_skill_knowledge_summary

    feito = GenerateHardSkillKnowledgeResult("kv", 2, listed=("c1", "c2"), created=("c1",), skipped=("c2",),
                                             without_hard_skill=("c2",), rows_by_state={"com_evidencia": 3},
                                             llm_calls=3, estimated_cost_usd=0.15)
    resumo = hard_skill_knowledge_summary(feito, "c", 1.0)
    assert all(not isinstance(v, (list, tuple)) for v in resumo.values())
    container, _ = _container(conhecimento_hard=feito)
    passos = {p["passo"]: p for p in rodar_esteira(container, BASE)["passos"]}
    linha = passos["conhecimento_hard"]
    assert (linha["situacao"], linha["gerados"], linha["pulados"], linha["custo_estimado_usd"]) == (OK, 1, 1, 0.15)
