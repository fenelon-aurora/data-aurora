"""Portas do People: o que os casos de uso precisam das APIs, sem saber que é HTTP."""
from __future__ import annotations

from typing import Protocol

from data_aurora.people.domain.entities import (
    CloseDueCampaignsResult,
    CloseExpiredResult,
    DeadlineRemindersResult,
    FacetEvidenceInput,
    PendingFacetEvidence,
    PendingFacetRubricScore,
    PendingFacetScore,
    SaveFacetEvidenceResult,
    SaveFacetRubricResult,
)
from data_aurora.shared.domain.entities import ExtractionVersion, RubricScorerVersion, ServiceHealth


class PeoplePort(Protocol):
    def health(self) -> ServiceHealth: ...

    def close_expired_collections(self, *, dry_run: bool) -> CloseExpiredResult: ...

    def close_due_validation_campaigns(self, *, dry_run: bool) -> CloseDueCampaignsResult: ...

    def send_deadline_reminders(self, *, dry_run: bool, days_before: int) -> DeadlineRemindersResult: ...

class FacetEvidencePeoplePort(Protocol):
    def list_pending_facet_evidence(
        self, *, extraction_version: str, cycle_id: str | None = None, limit: int = 50
    ) -> PendingFacetEvidence: ...

    def get_facet_evidence_input(self, conversation_id: str, *, extraction_version: str) -> FacetEvidenceInput: ...

    def save_facet_evidence(self, conversation_id: str, body: dict) -> SaveFacetEvidenceResult: ...


class FacetEvidenceExtractorPort(Protocol):
    """Quem extrai a evidência por faceta (a IA). Implementado por `data_aurora.ia.adapters.ia_http`.

    `extract` levanta `ExtractionVersionMismatchError` quando a versão da entrada não é a atual.
    """

    def extraction_version(self) -> ExtractionVersion: ...

    def extract(self, body: dict) -> dict: ...


class FacetScorePeoplePort(Protocol):
    """Rotas internas da nota por faceta em sombra. A entrada usa `FacetEvidenceInput` (corpo opaco) e a gravação
    `SaveFacetEvidenceResult` (`conflict` = 409 `evidence_changed`)."""

    def list_pending_facet_score(
        self, *, score_version: str, cycle_id: str | None = None, limit: int = 50
    ) -> PendingFacetScore: ...

    def get_facet_score_input(self, conversation_id: str, *, score_version: str) -> FacetEvidenceInput: ...

    def save_facet_score(self, conversation_id: str, body: dict) -> SaveFacetEvidenceResult: ...


class FacetScorerPort(Protocol):
    """Quem dá a nota (a IA). `score` levanta `ExtractionVersionMismatchError` quando a versão do modelo mudou."""

    def score_version(self) -> str: ...

    def score(self, body: dict) -> dict: ...


class FacetRubricPeoplePort(Protocol):
    """Rotas internas da nota do avaliador de rubrica. A entrada usa `FacetEvidenceInput` (corpo opaco; `reason`
    `not_eligible` quando a evidência por faceta está atrasada)."""

    def list_pending_facet_rubric_score(
        self, *, rubric_score_version: str, cycle_id: str | None = None, limit: int = 50
    ) -> PendingFacetRubricScore: ...

    def get_facet_rubric_score_input(
        self, conversation_id: str, *, rubric_score_version: str
    ) -> FacetEvidenceInput: ...

    def save_facet_rubric_score(self, conversation_id: str, body: dict) -> SaveFacetRubricResult: ...


class FacetRubricScorerPort(Protocol):
    """O avaliador de rubrica (a IA). `rubric_score` levanta `ExtractionVersionMismatchError` quando a versão mudou."""

    def rubric_score_version(self) -> RubricScorerVersion: ...

    def rubric_score(self, body: dict) -> dict: ...
