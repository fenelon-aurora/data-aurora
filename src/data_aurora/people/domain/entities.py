"""Estruturas do domínio People."""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class CloseExpiredResult:
    """Resultado do encerramento automático de coletas vencidas (fase 3 do plano de prazo, D58)."""

    closed_cycle_ids: tuple[str, ...] = field(default_factory=tuple)
    skipped: int = 0
    dry_run: bool = False

    @property
    def closed(self) -> int:
        return len(self.closed_cycle_ids)


@dataclass(frozen=True)
class DeadlineReminderCycle:
    """Um ciclo (e prazo) com lembrete automático: quantos pendentes e quantos e-mails saíram."""

    cycle_id: str
    company_id: str
    deadline_at: str
    collaborators: int = 0
    managers: int = 0
    sent: int = 0
    skipped: int = 0
    already_reminded: bool = False


@dataclass(frozen=True)
class DeadlineRemindersResult:
    """Resultado do lembrete automático de prazo (N dias antes do fim da coleta)."""

    cycles: tuple[DeadlineReminderCycle, ...] = field(default_factory=tuple)
    days_before: int = 3
    dry_run: bool = False

    @property
    def sent(self) -> int:
        return sum(c.sent for c in self.cycles)

    @property
    def pending(self) -> int:
        return sum(c.collaborators + c.managers for c in self.cycles if not c.already_reminded)


@dataclass(frozen=True)
class PendingConversation:
    """Conversa com evidência por faceta ausente ou desatualizada (`GET /internal/facet-evidence/pending`)."""

    conversation_id: str
    cycle_id: str = ""
    company_id: str = ""
    input_digest: str = ""


@dataclass(frozen=True)
class PendingFacetEvidence:
    extraction_version: str
    total: int
    conversations: tuple[PendingConversation, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class FacetEvidenceInput:
    """Entrada de uma conversa para a IA. `body` é opaco: vai para a IA sem mudança e nunca é logado.

    `body` é None quando o People diz que a conversa não existe (`not_found`) ou deixou de ser elegível
    (`not_eligible`) entre a listagem e a leitura; `reason` traz o código.
    """

    conversation_id: str
    body: dict | None = None
    reason: str = ""


SAVE_ACTIONS = ("created", "replaced", "unchanged")


@dataclass(frozen=True)
class SaveFacetEvidenceResult:
    """Resultado do `PUT /internal/conversations/:id/facet-evidence`.

    `action` é `created`, `replaced`, `unchanged` ou `conflict` (409 `input_digest_changed`: a entrada mudou
    entre a leitura e a gravação; a conversa volta como pendente na próxima execução).
    """

    action: str
    rows: int = 0
    current_digest: str = ""

    @property
    def conflict(self) -> bool:
        return self.action == "conflict"


@dataclass(frozen=True)
class GenerateFacetEvidenceResult:
    """Resumo de uma execução de `people_generate_facet_evidence`. Só ids e contagens."""

    extraction_version: str
    pending_total: int
    listed: tuple[str, ...] = field(default_factory=tuple)
    created: tuple[str, ...] = field(default_factory=tuple)
    replaced: tuple[str, ...] = field(default_factory=tuple)
    unchanged: tuple[str, ...] = field(default_factory=tuple)
    conflicts: tuple[str, ...] = field(default_factory=tuple)
    skipped: tuple[str, ...] = field(default_factory=tuple)
    errors: tuple[str, ...] = field(default_factory=tuple)
    dry_run: bool = False

    @property
    def processed(self) -> tuple[str, ...]:
        return self.created + self.replaced

    @property
    def changed(self) -> bool:
        """Algo para o time ver: gravou, deu conflito ou deu erro."""
        return bool(self.processed or self.conflicts or self.errors)


@dataclass(frozen=True)
class PendingFacetScore:
    """Conversas com nota por faceta (sombra) ausente ou desatualizada (`GET /internal/facet-score/pending`).

    Em cada `PendingConversation`, `input_digest` é o `evidenceDigest` (as linhas ativas da evidência)."""

    score_version: str
    total: int
    conversations: tuple[PendingConversation, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class GenerateFacetScoreResult:
    """Resumo de uma execução de `people_generate_facet_score`. Só ids e contagens."""

    score_version: str
    pending_total: int
    listed: tuple[str, ...] = field(default_factory=tuple)
    created: tuple[str, ...] = field(default_factory=tuple)
    replaced: tuple[str, ...] = field(default_factory=tuple)
    unchanged: tuple[str, ...] = field(default_factory=tuple)
    conflicts: tuple[str, ...] = field(default_factory=tuple)
    skipped: tuple[str, ...] = field(default_factory=tuple)
    errors: tuple[str, ...] = field(default_factory=tuple)
    dry_run: bool = False

    @property
    def processed(self) -> tuple[str, ...]:
        return self.created + self.replaced

    @property
    def changed(self) -> bool:
        return bool(self.processed or self.conflicts or self.errors)


RUBRIC_SAVE_ACTIONS = ("created", "replaced", "merged", "unchanged")
RUBRIC_PENDING_REASONS = ("nova", "versao", "entrada", "erro")


@dataclass(frozen=True)
class PendingRubricConversation:
    """Conversa sem nota do avaliador, com nota de outra versão ou entrada, ou com facetas em erro.

    `motivo` é `nova`, `versao`, `entrada` ou `erro`. Em `erro`, `facet_ids` traz só as facetas a repetir; nos
    outros, `None` (todas as facetas da entrada)."""

    conversation_id: str
    cycle_id: str = ""
    company_id: str = ""
    input_digest: str = ""
    motivo: str = "nova"
    facet_ids: tuple[str, ...] | None = None


@dataclass(frozen=True)
class PendingFacetRubricScore:
    rubric_score_version: str
    total: int
    conversations: tuple[PendingRubricConversation, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class SaveFacetRubricResult:
    """Resultado do `PUT /internal/conversations/:id/facet-rubric-score`.

    `action` é `created`, `replaced`, `merged`, `unchanged`, `conflict` (409 `input_changed`) ou `not_eligible`
    (409 `not_eligible`: a evidência por faceta ficou para trás). Nos dois 409 a conversa volta na próxima execução.
    """

    action: str
    rows: int = 0
    current_digest: str = ""


@dataclass(frozen=True)
class GenerateFacetRubricScoreResult:
    """Resumo de uma execução de `people_generate_facet_rubric_score`. Só ids, contagens e custo estimado."""

    rubric_score_version: str
    pending_total: int
    listed: tuple[str, ...] = field(default_factory=tuple)
    created: tuple[str, ...] = field(default_factory=tuple)
    replaced: tuple[str, ...] = field(default_factory=tuple)
    merged: tuple[str, ...] = field(default_factory=tuple)
    unchanged: tuple[str, ...] = field(default_factory=tuple)
    conflicts: tuple[str, ...] = field(default_factory=tuple)
    skipped: tuple[str, ...] = field(default_factory=tuple)
    errors: tuple[str, ...] = field(default_factory=tuple)
    # Gravadas, mas com facetas em `erro` (da IA ou de lote que falhou): voltam como pendentes `erro`.
    with_facet_errors: tuple[str, ...] = field(default_factory=tuple)
    # Listadas e não tocadas porque o teto de custo da execução foi atingido.
    not_reached: tuple[str, ...] = field(default_factory=tuple)
    llm_calls: int = 0
    estimated_cost_usd: float = 0.0
    dry_run: bool = False
    # 1 = só o colaborador; 2 = + conversa do gestor; 3 = + validação do gestor (`facet-rubric-score-stages.md`).
    stage: int = 1

    @property
    def processed(self) -> tuple[str, ...]:
        return self.created + self.replaced + self.merged

    @property
    def budget_reached(self) -> bool:
        return bool(self.not_reached)

    @property
    def changed(self) -> bool:
        return bool(self.processed or self.conflicts or self.errors)


RUBRIC_STAGES = (1, 2, 3)
MANAGER_READING_SAVE_ACTIONS = ("created", "replaced", "unchanged")


@dataclass(frozen=True)
class PendingManagerReading:
    """Conversas de gestor concluídas sem leitura, com outra `readingVersion` ou outro `inputDigest`
    (`GET /internal/manager-readings/pending`). Cada conversa usa `PendingConversation`."""

    reading_version: str
    total: int
    conversations: tuple[PendingConversation, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class SaveManagerReadingResult:
    """Resultado do `PUT /internal/conversations/:id/manager-reading`.

    `action` é `created`, `replaced`, `unchanged`, `conflict` (409 `input_changed`/`input_digest_changed`: a conversa
    do gestor mudou entre a leitura e a gravação) ou `not_eligible` (409 `not_eligible`). Nos 409 a conversa volta na
    próxima execução."""

    action: str
    rows: int = 0
    current_digest: str = ""


@dataclass(frozen=True)
class GenerateManagerReadingResult:
    """Resumo da leitura das conversas de gestor. Só ids, contagens e custo estimado."""

    reading_version: str
    pending_total: int
    listed: tuple[str, ...] = field(default_factory=tuple)
    created: tuple[str, ...] = field(default_factory=tuple)
    replaced: tuple[str, ...] = field(default_factory=tuple)
    unchanged: tuple[str, ...] = field(default_factory=tuple)
    conflicts: tuple[str, ...] = field(default_factory=tuple)
    skipped: tuple[str, ...] = field(default_factory=tuple)
    errors: tuple[str, ...] = field(default_factory=tuple)
    # Gravadas com facetas `estado: erro`: o People decide se voltam como pendentes.
    with_facet_errors: tuple[str, ...] = field(default_factory=tuple)
    not_reached: tuple[str, ...] = field(default_factory=tuple)
    # Contagem de linhas gravadas por estado (`com_trechos`, `sem_trechos`, `erro`) e de trechos por escopo.
    rows_by_state: dict[str, int] = field(default_factory=dict)
    excerpts_by_scope: dict[str, int] = field(default_factory=dict)
    llm_calls: int = 0
    estimated_cost_usd: float = 0.0
    dry_run: bool = False

    @property
    def processed(self) -> tuple[str, ...]:
        return self.created + self.replaced

    @property
    def budget_reached(self) -> bool:
        return bool(self.not_reached)

    @property
    def changed(self) -> bool:
        return bool(self.processed or self.conflicts or self.errors)
