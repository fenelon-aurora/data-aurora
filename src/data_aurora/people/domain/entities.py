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


@dataclass(frozen=True)
class GenerateFacetIndicatorScoreResult:
    """Resumo de uma execução do Modelo A com indicadores (ia-aurora `facet-indicator-score-internal.md`).

    Só ids, contagens e custo estimado. Conversa com faceta cuja extração falhou (`falhas` da IA) não é gravada e
    conta em `errors`; `failed_facets` soma essas facetas."""

    score_version: str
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
    llm_calls: int = 0
    estimated_cost_usd: float = 0.0
    dry_run: bool = False

    @property
    def processed(self) -> tuple[str, ...]:
        return self.created + self.replaced

    @property
    def changed(self) -> bool:
        return bool(self.processed or self.conflicts or self.errors)


# Etapas da nota com indicadores além da 1 (wt-v4/indicadores `CONTRATO-ETAPAS-INDICADORES.md`).
INDICATOR_STAGES = (2, 3)


@dataclass(frozen=True)
class GenerateFacetIndicatorStageScoreResult:
    """Resumo de uma execução das etapas 2 ou 3 da nota com indicadores. Só ids, contagens e custo estimado.

    `skipped` inclui o 409 `not_eligible` da entrada (nada a fazer nesta etapa). `sem_insumo_rows` conta as linhas que
    a IA devolveu `sem_insumo` (nunca gravadas como nota); `team_lock_rows`, as linhas com `travaEquipe`."""

    stage: int
    score_version: str
    pending_total: int
    listed: tuple[str, ...] = field(default_factory=tuple)
    created: tuple[str, ...] = field(default_factory=tuple)
    replaced: tuple[str, ...] = field(default_factory=tuple)
    unchanged: tuple[str, ...] = field(default_factory=tuple)
    conflicts: tuple[str, ...] = field(default_factory=tuple)
    skipped: tuple[str, ...] = field(default_factory=tuple)
    errors: tuple[str, ...] = field(default_factory=tuple)
    not_reached: tuple[str, ...] = field(default_factory=tuple)
    failed_facets: int = 0
    scored_rows: int = 0
    sem_insumo_rows: int = 0
    team_lock_rows: int = 0
    llm_calls: int = 0
    estimated_cost_usd: float = 0.0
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
    # Modelo da nota (`b` = oficial; `e` = Modelo E em sombra, `CONTRATO-MODELOS-EFG.md` §1.5).
    result_model: str = "b"
    # Modelo em sombra sem a rota na IA ou no People (404/405/501), ou IA que ainda não conhece o modelo: sem trabalho.
    route_unavailable: bool = False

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


RESULT_ANALYSIS_VIEW_POR_PESSOA = "por_pessoa"
# Minha Evolução (people-aurora `docs/contrato-resultados-v4.md`, seção EVOL): passo próprio da esteira, depois da
# análise por pessoa.
RESULT_ANALYSIS_VIEW_MINHA_EVOLUCAO = "minha_evolucao"
# CICLO: visões de ciclo com entrada no People e análise na IA (contrato Resultados v4, seção CICLO).
RESULT_ANALYSIS_CYCLE_VIEWS = ("visao_geral", "entre_competencias", "entre_pessoas")
RESULT_ANALYSIS_STATUSES = ("ready", "failed")
# Modelo de nota da análise (`resultModel`; contrato da análise por modelo). `b` é o oficial e o padrão quando o People
# não manda o campo; com `b` nenhuma chamada leva o campo (ficam como antes). Não confundir com `model` da análise, que
# é o modelo de linguagem que a escreveu.
RESULT_MODEL_OFFICIAL = "b"
RESULT_MODELS = ("b", "a", "c", "d", "e", "f", "g")


@dataclass(frozen=True)
class PendingResultAnalysis:
    """Pedido de análise da Aurora na fila do People (`GET /internal/result-analyses/pending`): o escopo da análise
    (people-aurora `docs/contrato-resultados-v4.md` §3.3). Só ids; a fila não traz nome nem texto."""

    cycle_id: str
    view: str
    user_id: str = ""
    user_ids: tuple[str, ...] = field(default_factory=tuple)
    target_level: str = ""
    # Modelo de nota (`resultModel` do item; ausente = `b`).
    result_model: str = RESULT_MODEL_OFFICIAL

    @property
    def key(self) -> str:
        """Identificação do pedido no log e no resumo (`ciclo:pessoa`, com o nível-alvo quando há e o modelo de nota
        quando não é o `b`)."""
        alvo = self.user_id or ",".join(self.user_ids) or self.view
        return (f"{self.cycle_id}:{alvo}" + (f":n{self.target_level}" if self.target_level else "")
                + (f":m{self.result_model}" if self.result_model != RESULT_MODEL_OFFICIAL else ""))


@dataclass(frozen=True)
class SaveResultAnalysisResult:
    """Resultado do `PUT /internal/cycles/:id/result-analyses`. `action` é `saved` ou `not_found` (404: o ciclo
    deixou de existir). `stale` = a entrada mudou entre a leitura e a gravação (o People grava e marca vencida)."""

    action: str
    status: str = ""
    stale: bool = False


ENQUEUE_DONE = "done"
# A rota de enfileirar ainda não existe neste People (404/405/501) ou o ciclo não existe (404).
ENQUEUE_ROUTE_UNAVAILABLE = "route_unavailable"
ENQUEUE_FAILED = "failed"
ENQUEUE_SKIPPED_DRY_RUN = "skipped_dry_run"
ENQUEUE_SKIPPED_NO_CYCLE = "skipped_no_cycle"


@dataclass(frozen=True)
class EnqueueResultAnalysesResult:
    """Resultado do `POST /internal/cycles/:id/result-analyses/enqueue`: o People marca `pending` cada pessoa do
    ciclo sem análise por pessoa ou com análise de outra impressão digital. Só contagens. `status` diz se a rota foi
    chamada (`done`), se não está disponível, se falhou ou por que não foi chamada (`skipped_*`)."""

    status: str
    enqueued: int = 0
    already_pending: int = 0
    already_fresh: int = 0
    not_eligible: int = 0
    failed_kept: int = 0
    total: int = 0
    # CICLO: contagens do enfileiramento de Visão geral e Entre competências (`cycleViews`), quando pedido.
    cycle_views: EnqueueResultAnalysesResult | None = None


@dataclass(frozen=True)
class GenerateResultAnalysisResult:
    """Resumo de uma execução de `people_generate_result_analysis`. Só ids, contagens e custo estimado."""

    # Pedidos pendentes lidos da fila (até o máximo da rota); `queue_truncated` = a fila pode ter mais que isso.
    pending_total: int
    queue_truncated: bool = False
    # Depois dos filtros de ciclo e de pessoas e do limite da execução.
    listed: tuple[str, ...] = field(default_factory=tuple)
    ready: tuple[str, ...] = field(default_factory=tuple)
    # A IA respondeu `failed` (com `failureReason`) e isso foi gravado no People.
    failed: tuple[str, ...] = field(default_factory=tuple)
    # Não elegíveis (entrada 404/409/501 ou visão sem entrada): continuam pendentes no People.
    skipped: tuple[str, ...] = field(default_factory=tuple)
    # Erro na chamada (IA ou People): nada gravado, continuam pendentes.
    errors: tuple[str, ...] = field(default_factory=tuple)
    not_reached: tuple[str, ...] = field(default_factory=tuple)
    # Gravadas que o People já devolveu como vencidas (a entrada mudou durante a geração).
    stale: tuple[str, ...] = field(default_factory=tuple)
    failure_reasons: dict[str, int] = field(default_factory=dict)
    llm_calls: int = 0
    estimated_cost_usd: float = 0.0
    # Em `dry_run`: quanto custaria gerar as listadas (estimativa por pessoa, nunca medida).
    projected_cost_usd: float = 0.0
    dry_run: bool = False
    # O enfileiramento feito antes de ler a fila; sem ele (`status` diferente de `done`) a execução só vê o que já
    # estava na fila.
    enqueue: EnqueueResultAnalysesResult = field(
        default_factory=lambda: EnqueueResultAnalysesResult(ENQUEUE_SKIPPED_NO_CYCLE))
    # Pedido de refazer as análises `failed` (`retryFailed` no enfileiramento); só tem efeito com `enqueue.status`
    # `done`.
    retry_failed: bool = False
    # Visões que esta execução processa e, por visão, as contagens (`listed`, `generated`, `failed`, `skipped`,
    # `errors`, `not_reached`). Só contagens (EVOL e CICLO).
    views: tuple[str, ...] = ("por_pessoa",)
    by_view: dict[str, dict[str, int]] = field(default_factory=dict)
    # Versão do prompt mandada no enfileiramento (`{visão: versão}`). None = não mandada (IA
    # sem a rota de versão, sem versão das visões desta instância, ou enfileiramento não chamado).
    prompt_version: dict[str, str] | None = None
    # Análises geradas (`ready`) por modelo de nota, com cada modelo dos pedidos listados (só contagens).
    generated_by_model: dict[str, int] = field(default_factory=dict)

    @property
    def processed(self) -> tuple[str, ...]:
        return self.ready + self.failed

    @property
    def budget_reached(self) -> bool:
        return bool(self.not_reached)

    @property
    def changed(self) -> bool:
        return bool(self.processed or self.errors)
