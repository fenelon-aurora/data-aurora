"""Hard skill por faixa indicativa em dois tempos (pacote HARD; contratos: ia-aurora
`docs/contracts/hard-skill-band-internal.md` e people-aurora `docs/contrato-resultados-v4.md` §5).

Tempo 1 (`referencia_hard`): uma referência por hard skill do perfil-alvo, com busca na internet quando o conhecimento
é público. Tempo 2 (`faixa_hard`): uma faixa por pessoa × hard skill, a partir da referência pronta. Entidades e
portas num arquivo próprio para não mexer nas das outras etapas. Só ids, contagens e códigos: nunca texto.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol

HARD_SKILL_STATUSES = ("ready", "failed")
# Resultado do PUT no People: gravado, conflito (409 `input_changed`) ou não elegível (409 `not_eligible` / 404).
HARD_SKILL_SAVE_ACTIONS = ("saved", "conflict", "not_eligible")


@dataclass(frozen=True)
class HardSkillReferenceVersion:
    """`GET /api/v1/ia/internal/hard-skill-reference/version`. `web_search` = o provedor configurado busca."""

    reference_version: str
    model: str = ""
    web_search: bool = False


@dataclass(frozen=True)
class HardSkillBandVersion:
    """`GET /api/v1/ia/internal/hard-skill-band/version`."""

    band_version: str
    model: str = ""


@dataclass(frozen=True)
class PendingHardSkillReference:
    target_profile_version_id: str
    competency_id: str
    cycle_ids: tuple[str, ...] = field(default_factory=tuple)
    input_digest: str = ""
    motivo: str = ""

    @property
    def key(self) -> str:
        return f"{self.target_profile_version_id}:{self.competency_id}"


@dataclass(frozen=True)
class PendingHardSkillReferences:
    reference_version: str
    total: int
    references: tuple[PendingHardSkillReference, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class PendingHardSkillBand:
    conversation_id: str
    competency_id: str
    cycle_id: str = ""
    user_id: str = ""
    input_digest: str = ""
    motivo: str = ""

    @property
    def key(self) -> str:
        return f"{self.conversation_id}:{self.competency_id}"


@dataclass(frozen=True)
class PendingHardSkillBands:
    band_version: str
    total: int
    # Pessoas × hard skill que esperam a referência da hard skill (não entram na fila do tempo 2).
    waiting_reference: int = 0
    items: tuple[PendingHardSkillBand, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class HardSkillInput:
    """Entrada lida no People (corpo opaco). `body` nulo = não elegível, com o motivo em `reason`."""

    key: str
    body: dict | None = None
    reason: str = ""


@dataclass(frozen=True)
class SaveHardSkillResult:
    action: str
    current_digest: str = ""


@dataclass(frozen=True)
class GenerateHardSkillResult:
    """Resumo de um passo (`referencia_hard` ou `faixa_hard`). Só chaves, contagens, códigos e custo."""

    version: str
    pending_total: int
    listed: tuple[str, ...] = field(default_factory=tuple)
    ready: tuple[str, ...] = field(default_factory=tuple)
    failed: tuple[str, ...] = field(default_factory=tuple)
    conflicts: tuple[str, ...] = field(default_factory=tuple)
    skipped: tuple[str, ...] = field(default_factory=tuple)
    errors: tuple[str, ...] = field(default_factory=tuple)
    not_reached: tuple[str, ...] = field(default_factory=tuple)
    failure_reasons: dict[str, int] = field(default_factory=dict)
    # Só no tempo 2: faixas por valor (`with_support`, `autonomous`, `advanced`, `none` = sem evidência suficiente).
    bands: dict[str, int] = field(default_factory=dict)
    # Só no tempo 1: buscas na internet feitas (o que a IA informa em `searches`) e referências sem fonte pública.
    searches: int = 0
    no_public_source: int = 0
    # Só no tempo 2: pessoas × hard skill esperando a referência.
    waiting_reference: int = 0
    llm_calls: int = 0
    estimated_cost_usd: float = 0.0
    projected_cost_usd: float = 0.0
    dry_run: bool = False
    retry_failed: bool = False

    @property
    def processed(self) -> tuple[str, ...]:
        return self.ready + self.failed

    @property
    def changed(self) -> bool:
        return bool(self.processed or self.errors)


class HardSkillPeoplePort(Protocol):
    """Rotas internas do People do pacote HARD (`contrato-resultados-v4.md` §5.3)."""

    def list_pending_hard_skill_references(
        self, *, reference_version: str, cycle_id: str | None = None, limit: int = 50, retry_failed: bool = False
    ) -> PendingHardSkillReferences: ...

    def get_hard_skill_reference_input(self, pending: PendingHardSkillReference) -> HardSkillInput: ...

    def save_hard_skill_reference(self, pending: PendingHardSkillReference, body: dict) -> SaveHardSkillResult: ...

    def list_pending_hard_skill_bands(
        self, *, band_version: str, reference_version: str, cycle_id: str | None = None, limit: int = 50,
        retry_failed: bool = False,
    ) -> PendingHardSkillBands: ...

    def get_hard_skill_band_input(
        self, pending: PendingHardSkillBand, *, band_version: str, reference_version: str
    ) -> HardSkillInput: ...

    def save_hard_skill_band(self, pending: PendingHardSkillBand, body: dict) -> SaveHardSkillResult: ...


class HardSkillIaPort(Protocol):
    """A IA (invocação direta `ia.hard_skill.reference` / `ia.hard_skill.band`, ou HTTP)."""

    def hard_skill_reference_version(self) -> HardSkillReferenceVersion: ...

    def hard_skill_reference(self, body: dict) -> dict: ...

    def hard_skill_band_version(self) -> HardSkillBandVersion: ...

    def hard_skill_band(self, body: dict) -> dict: ...
