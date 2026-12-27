"""Extração de indicadores por faceta (com LLM) e cálculo das notas A, C, D, F e G (sem LLM), duas etapas separadas
(people-aurora `docs/contrato-resultados-v4.md`, seção INDICADORES SEPARADOS). Só ids, contagens, versões e custo.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from data_aurora.people.domain.entities import PendingConversation

# 1 = só o colaborador; 2 = + conversa do gestor; 3 = + validação do gestor.
INDICATOR_STAGES = (1, 2, 3)
# Máximo de linhas por volta do cálculo (IA e People).
CALC_BATCH_SIZE = 500


@dataclass(frozen=True)
class PendingFacetIndicators:
    """`GET /internal/cycles/:cycleId/facet-indicators/pending`. `input_digest` de cada conversa é o
    `evidenceDigest`."""

    indicator_version: str
    total: int
    conversations: tuple[PendingConversation, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class GenerateFacetIndicatorsResult:
    """Resumo de uma execução de `indicadores_1|2|3`.

    Conversa com faceta cuja extração falhou não é gravada e conta em `errors`; `failed_facets` soma essas facetas.
    `skipped` inclui o 409 `not_eligible` (nada a fazer nesta etapa)."""

    stage: int
    indicator_version: str
    pending_total: int
    listed: tuple[str, ...] = field(default_factory=tuple)
    created: tuple[str, ...] = field(default_factory=tuple)
    replaced: tuple[str, ...] = field(default_factory=tuple)
    unchanged: tuple[str, ...] = field(default_factory=tuple)
    conflicts: tuple[str, ...] = field(default_factory=tuple)
    skipped: tuple[str, ...] = field(default_factory=tuple)
    errors: tuple[str, ...] = field(default_factory=tuple)
    # Listadas e não tocadas porque o teto de custo da execução foi atingido.
    not_reached: tuple[str, ...] = field(default_factory=tuple)
    failed_facets: int = 0
    graded_rows: int = 0
    sem_insumo_rows: int = 0
    llm_calls: int = 0
    estimated_cost_usd: float = 0.0
    dry_run: bool = False

    @property
    def processed(self) -> tuple[str, ...]:
        return self.created + self.replaced

    @property
    def changed(self) -> bool:
        return bool(self.processed or self.conflicts or self.errors)


@dataclass(frozen=True)
class PendingFacetScoreCalc:
    """`GET /internal/cycles/:cycleId/facet-score/calc-pending`: total e um lote de linhas (`key`, `facetId`,
    `positionLevel` ou `None`, `indicadores` ou `None` = nada a mandar à IA). `other_model` e `without_grades` são os
    `skipped` do People: linhas fora da lista, que não serão calculadas."""

    total: int
    rows: tuple[dict, ...] = field(default_factory=tuple)
    other_model: int = 0
    without_grades: int = 0


@dataclass(frozen=True)
class SaveFacetScoreCalcResult:
    """`PUT /internal/cycles/:cycleId/facet-score/calc`."""

    updated: int = 0
    created: int = 0
    retired: int = 0
    ignored: int = 0

    @property
    def written(self) -> int:
        return self.updated + self.created + self.retired


@dataclass(frozen=True)
class CalculateFacetScoresResult:
    """Resumo de uma execução de `calcular_notas`."""

    calc_version: str
    pending_total: int
    updated: int = 0
    created: int = 0
    retired: int = 0
    ignored: int = 0
    # `skipped` do People na primeira lista.
    other_model: int = 0
    without_grades: int = 0
    # Linhas com graus de pessoa sem nível de cargo (só o Modelo A sai).
    without_position_level: int = 0
    errors: int = 0
    batches: int = 0
    dry_run: bool = False
    route_unavailable: bool = False

    @property
    def written(self) -> int:
        return self.updated + self.created + self.retired

    @property
    def changed(self) -> bool:
        return bool(self.written or self.errors)
