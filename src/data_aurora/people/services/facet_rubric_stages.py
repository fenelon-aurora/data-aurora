"""Partes da DAG `people_generate_facet_rubric_stages` que não dependem do Airflow (testadas sem ele).

A DAG roda, por execução: leitura da conversa do gestor → etapa 2 → etapa 3 do avaliador (ia-aurora
`docs/contracts/facet-rubric-score-stages.md` §4). O teto de custo é da execução inteira: cada passo recebe o que
sobrou depois dos anteriores. O resumo de cada passo vai para o XCom e para o e-mail: só ids, contagens, estados,
versões e custo; nunca texto de conversa, justificativa ou trecho.
"""
from __future__ import annotations

from collections.abc import Iterable

from data_aurora.people.domain.entities import GenerateFacetRubricScoreResult, GenerateManagerReadingResult


def remaining_budget(max_cost_usd: float, previous: Iterable[dict | None]) -> float:
    """Teto que sobra para o próximo passo: o teto da execução menos o custo estimado dos passos anteriores."""
    gasto = 0.0
    for resumo in previous:
        if isinstance(resumo, dict):
            gasto += float(resumo.get("estimated_cost_usd") or 0.0)
    return round(max(0.0, float(max_cost_usd) - gasto), 2)


def budget_exhausted_summary(step: str, cycle_id: str | None, dry_run: bool, max_cost_usd: float) -> dict:
    """Resumo de um passo que nem começou porque os anteriores já gastaram o teto da execução."""
    return {
        "step": step,
        "cycle_id": cycle_id,
        "dry_run": dry_run,
        "budget_exhausted": True,
        "llm_calls": 0,
        "estimated_cost_usd": 0.0,
        "max_cost_usd": max_cost_usd,
        "changed": False,
    }


def manager_reading_summary(
    result: GenerateManagerReadingResult, cycle_id: str | None, max_cost_usd: float
) -> dict:
    return {
        "step": "manager_reading",
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "budget_exhausted": False,
        "reading_version": result.reading_version,
        "pending_total": result.pending_total,
        "listed": list(result.listed),
        "created": list(result.created),
        "replaced": list(result.replaced),
        "unchanged": list(result.unchanged),
        "with_facet_errors": list(result.with_facet_errors),
        "conflicts": list(result.conflicts),
        "skipped": list(result.skipped),
        "not_reached": list(result.not_reached),
        "errors": list(result.errors),
        "rows_by_state": dict(result.rows_by_state),
        "excerpts_by_scope": dict(result.excerpts_by_scope),
        "llm_calls": result.llm_calls,
        "estimated_cost_usd": result.estimated_cost_usd,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
    }


def stage_summary(result: GenerateFacetRubricScoreResult, cycle_id: str | None, max_cost_usd: float) -> dict:
    return {
        "step": f"stage_{result.stage}",
        "stage": result.stage,
        "cycle_id": cycle_id,
        "dry_run": result.dry_run,
        "budget_exhausted": False,
        "rubric_score_version": result.rubric_score_version,
        "pending_total": result.pending_total,
        "listed": list(result.listed),
        "created": list(result.created),
        "replaced": list(result.replaced),
        "merged": list(result.merged),
        "unchanged": list(result.unchanged),
        "with_facet_errors": list(result.with_facet_errors),
        "conflicts": list(result.conflicts),
        # Inclui o 409 `not_eligible` da entrada: sem insumo novo nesta etapa (nada a fazer).
        "skipped": list(result.skipped),
        "not_reached": list(result.not_reached),
        "errors": list(result.errors),
        "llm_calls": result.llm_calls,
        "estimated_cost_usd": result.estimated_cost_usd,
        "max_cost_usd": max_cost_usd,
        "changed": result.changed,
        # Modelo E em sombra: o modelo e a rota ausente entram no resumo; o do B fica como antes.
        **({"result_model": result.result_model, "route_unavailable": result.route_unavailable}
           if result.result_model != "b" else {}),
    }


def count_of(value: object) -> int:
    """Quantidade de um campo do resumo: os passos da nota guardam listas de ids; a análise da Aurora, contagens."""
    if isinstance(value, (list, tuple)):
        return len(value)
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def run_totals(summaries: Iterable[dict | None]) -> dict:
    """Totais da execução (todos os passos) para o e-mail e a linha final do log."""
    resumos = [r for r in summaries if isinstance(r, dict)]
    return {
        "llm_calls": sum(int(r.get("llm_calls") or 0) for r in resumos),
        "estimated_cost_usd": round(sum(float(r.get("estimated_cost_usd") or 0.0) for r in resumos), 2),
        "changed": any(bool(r.get("changed")) for r in resumos),
        "errors": sum(count_of(r.get("errors")) for r in resumos),
        "budget_exhausted": any(bool(r.get("budget_exhausted") or r.get("not_reached")) for r in resumos),
    }
