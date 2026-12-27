"""Conhecimento observado da hard skill, passo próprio da esteira (`conhecimento_hard`), separado da nota de rubrica.

Antes, os itens `kind: hard` da entrada iam para a IA dentro da etapa 1 do avaliador de rubrica, como
`hard_conhecimento:<competencyId>`. Agora têm rotas próprias na IA (`/api/v1/ia/internal/hard-skill-knowledge`,
evento `ia.hard_skill.knowledge`) e no People (`/internal/cycles/:cycleId/hard-skill-knowledge/pending` e
`PUT /internal/conversations/:id/hard-skill-knowledge`). Entidades e portas num arquivo próprio para não mexer nas das
outras etapas. Só ids, contagens e códigos: nunca texto.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol

from data_aurora.people.domain.entities import FacetEvidenceInput
from data_aurora.shared.domain.entities import ExtractionVersion

# Resultado do PUT no People: as ações da gravação da nota de rubrica, mais os dois 409.
HARD_SKILL_KNOWLEDGE_SAVE_ACTIONS = ("created", "replaced", "merged", "unchanged")


@dataclass(frozen=True)
class HardSkillKnowledgeVersion:
    """`GET /api/v1/ia/internal/hard-skill-knowledge/version`."""

    knowledge_version: str
    model: str = ""


@dataclass(frozen=True)
class PendingHardSkillKnowledgeConversation:
    """Conversa pendente (mesmo formato dos pendentes da nota de rubrica). Em `motivo` `erro`, `competency_ids` traz só
    as hard skills a repetir, quando o People as informa; senão `None` (todas as hard skills da entrada)."""

    conversation_id: str
    cycle_id: str = ""
    company_id: str = ""
    input_digest: str = ""
    motivo: str = "nova"
    competency_ids: tuple[str, ...] | None = None


@dataclass(frozen=True)
class PendingHardSkillKnowledge:
    knowledge_version: str
    total: int
    conversations: tuple[PendingHardSkillKnowledgeConversation, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class SaveHardSkillKnowledgeResult:
    """`action`: `created`, `replaced`, `merged`, `unchanged`, `conflict` (409 `input_changed`) ou `not_eligible`."""

    action: str
    rows: int = 0
    current_digest: str = ""


@dataclass(frozen=True)
class GenerateHardSkillKnowledgeResult:
    """Resumo de uma execução do passo `conhecimento_hard`: só ids, contagens, estados (códigos) e custo."""

    knowledge_version: str
    pending_total: int
    listed: tuple[str, ...] = field(default_factory=tuple)
    created: tuple[str, ...] = field(default_factory=tuple)
    replaced: tuple[str, ...] = field(default_factory=tuple)
    merged: tuple[str, ...] = field(default_factory=tuple)
    unchanged: tuple[str, ...] = field(default_factory=tuple)
    conflicts: tuple[str, ...] = field(default_factory=tuple)
    skipped: tuple[str, ...] = field(default_factory=tuple)
    errors: tuple[str, ...] = field(default_factory=tuple)
    # Conversas listadas sem nenhuma hard skill no perfil: nada a fazer, sem chamada à IA (também em `skipped`).
    without_hard_skill: tuple[str, ...] = field(default_factory=tuple)
    # Gravadas, mas com hard skills em erro: voltam como pendentes `erro`.
    with_row_errors: tuple[str, ...] = field(default_factory=tuple)
    not_reached: tuple[str, ...] = field(default_factory=tuple)
    rows_by_state: dict[str, int] = field(default_factory=dict)
    llm_calls: int = 0
    estimated_cost_usd: float = 0.0
    dry_run: bool = False

    @property
    def processed(self) -> tuple[str, ...]:
        return self.created + self.replaced + self.merged

    @property
    def changed(self) -> bool:
        return bool(self.processed or self.conflicts or self.errors)


class HardSkillKnowledgePeoplePort(Protocol):
    def list_pending_hard_skill_knowledge(
        self, *, knowledge_version: str, cycle_id: str, limit: int = 50
    ) -> PendingHardSkillKnowledge: ...

    def get_facet_evidence_input(self, conversation_id: str, *, extraction_version: str) -> FacetEvidenceInput: ...

    def save_hard_skill_knowledge(self, conversation_id: str, body: dict) -> SaveHardSkillKnowledgeResult: ...


class HardSkillKnowledgeIaPort(Protocol):
    def extraction_version(self) -> ExtractionVersion: ...

    def hard_skill_knowledge_version(self) -> HardSkillKnowledgeVersion: ...

    def hard_skill_knowledge(self, body: dict) -> dict: ...
