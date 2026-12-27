"""Recálculo sem LLM dos Modelos F e G (C e D com parâmetros treinados), `CONTRATO-MODELOS-EFG.md` §2.4 a §2.6.

As linhas são opacas para a esteira: `key` (id da linha no People), `facetId`, `positionLevel` (ou `None`) e
`indicadores` (graus já gravados). Nada aqui carrega texto.
"""
from __future__ import annotations

from dataclasses import dataclass, field

# Máximo de linhas por chamada à IA (`POST .../facet-indicator-score/recalculate`).
RECALC_BATCH_SIZE = 500


@dataclass(frozen=True)
class PendingFacetScoreRecalc:
    """`GET /internal/cycles/:cycleId/facet-score/recalc-pending`: total e um lote de linhas."""

    total: int
    rows: tuple[dict, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class SaveFacetScoreRecalcResult:
    """`PUT /internal/cycles/:cycleId/facet-score/recalc`: linhas gravadas e linhas ignoradas (deixaram de ser
    ativas)."""

    updated: int = 0
    ignored: int = 0


@dataclass(frozen=True)
class RecalcFacetScoreResult:
    """Resumo de uma execução de `recalcular_fg`. Só contagens e a versão do cálculo."""

    calc_version: str
    pending_total: int
    recalculated: int = 0
    without_position_level: int = 0
    # A IA devolveu `null` nos dois modelos com nível de cargo (faceta sem indicadores no artefato).
    without_result: int = 0
    ignored: int = 0
    errors: int = 0
    batches: int = 0
    dry_run: bool = False
    route_unavailable: bool = False

    @property
    def changed(self) -> bool:
        return bool(self.recalculated or self.errors)
