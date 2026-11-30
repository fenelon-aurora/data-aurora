"""Portas do People: o que os casos de uso precisam das APIs, sem saber que é HTTP."""
from __future__ import annotations

from typing import Protocol

from data_aurora.people.domain.entities import CloseExpiredResult, DeadlineRemindersResult
from data_aurora.shared.domain.entities import ServiceHealth
from data_aurora.people.domain.entities import (
    CloseExpiredResult,
    FacetEvidenceInput,
    PendingFacetEvidence,
    SaveFacetEvidenceResult,
)
from data_aurora.shared.domain.entities import ExtractionVersion, ServiceHealth


class PeoplePort(Protocol):
    def health(self) -> ServiceHealth: ...

    def close_expired_collections(self, *, dry_run: bool) -> CloseExpiredResult: ...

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
