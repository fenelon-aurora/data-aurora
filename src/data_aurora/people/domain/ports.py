"""Portas do People: o que os casos de uso precisam das APIs, sem saber que é HTTP."""
from __future__ import annotations

from typing import Protocol

from data_aurora.people.domain.entities import (
    CloseExpiredResult,
    DeadlineRemindersResult,
    EnqueueResultAnalysesResult,
    FacetEvidenceInput,
    PendingFacetEvidence,
    PendingFacetRubricScore,
    PendingFacetScore,
    PendingManagerReading,
    PendingResultAnalysis,
    SaveFacetEvidenceResult,
    SaveFacetRubricResult,
    SaveManagerReadingResult,
    SaveResultAnalysisResult,
)
from data_aurora.people.domain.facet_recalc import PendingFacetScoreRecalc, SaveFacetScoreRecalcResult
from data_aurora.shared.domain.entities import ExtractionVersion, RubricScorerVersion, ServiceHealth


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
    `not_eligible` quando a evidência por faceta está atrasada ou, nas etapas 2 e 3, quando não há insumo novo).

    `stage` 1 chama as rotas sem o parâmetro, como antes das três etapas. `result_model` `b` (padrão) também: só o
    Modelo E em sombra (`e`) leva `resultModel` na consulta (`CONTRATO-MODELOS-EFG.md` §1.4)."""

    def list_pending_facet_rubric_score(
        self, *, rubric_score_version: str, cycle_id: str | None = None, limit: int = 50, stage: int = 1,
        result_model: str = "b",
    ) -> PendingFacetRubricScore: ...

    def get_facet_rubric_score_input(
        self, conversation_id: str, *, rubric_score_version: str, stage: int = 1, result_model: str = "b"
    ) -> FacetEvidenceInput: ...

    def save_facet_rubric_score(self, conversation_id: str, body: dict) -> SaveFacetRubricResult: ...


class FacetRubricScorerPort(Protocol):
    """O avaliador de rubrica (a IA). `rubric_score` levanta `ExtractionVersionMismatchError` quando a versão mudou."""

    def rubric_score_version(self, stage: int = 1, result_model: str = "b") -> RubricScorerVersion: ...

    def rubric_score(self, body: dict) -> dict: ...


class FacetIndicatorScorePeoplePort(FacetScorePeoplePort, Protocol):
    """Modelo A com indicadores: pendentes, entrada (`evidenceDigest`, `extractionVersion`) e gravação são as rotas do
    Modelo A (`facet-score`); os textos vêm da entrada da etapa 1 do avaliador de rubrica (`facet-rubric-score-input`,
    que é o `facet-evidence-input` com as linhas ativas e o `origin` de cada trecho)."""

    def get_facet_rubric_score_input(
        self, conversation_id: str, *, rubric_score_version: str, stage: int = 1
    ) -> FacetEvidenceInput: ...


class FacetIndicatorScorerPort(Protocol):
    """O Modelo A com indicadores (a IA). `facet_indicator_score` levanta `ExtractionVersionMismatchError` quando a
    `scoreVersion` mudou (409 `score_version_mismatch`)."""

    def facet_indicator_score_version(self) -> str: ...

    def facet_indicator_score(self, body: dict) -> dict: ...


class FacetIndicatorStagePeoplePort(Protocol):
    """Etapas 2 e 3 da nota com indicadores: as rotas do Modelo A (`facet-score`) com `stage`. A entrada traz tudo o
    que a IA precisa (`facetIds`, `previous`, `managerExcerpts`, `managerValidation`); `reason` `not_eligible` quando
    não há material novo. A gravação devolve `not_eligible` (409) como ação, sem erro."""

    def list_pending_facet_score(
        self, *, score_version: str, cycle_id: str | None = None, limit: int = 50, stage: int = 1
    ) -> PendingFacetScore: ...

    def get_facet_score_input(
        self, conversation_id: str, *, score_version: str, stage: int = 1
    ) -> FacetEvidenceInput: ...

    def save_facet_score(self, conversation_id: str, body: dict) -> SaveFacetEvidenceResult: ...


class FacetIndicatorStageScorerPort(Protocol):
    """A IA nas etapas 2 e 3: versão por etapa (`?stage=`) e a mesma chamada da etapa 1, com `stage` no corpo."""

    def facet_indicator_score_version(self, stage: int = 1) -> str: ...

    def facet_indicator_score(self, body: dict) -> dict: ...


class ManagerReadingPeoplePort(Protocol):
    """Rotas internas da leitura da conversa do gestor (`facet-rubric-score-stages.md` §2.1 e §2.3). A entrada usa
    `FacetEvidenceInput` (corpo opaco; `reason` `not_found` ou `not_eligible`)."""

    def list_pending_manager_readings(
        self, *, reading_version: str, cycle_id: str | None = None, limit: int = 50
    ) -> PendingManagerReading: ...

    def get_manager_reading_input(self, conversation_id: str) -> FacetEvidenceInput: ...

    def save_manager_reading(self, conversation_id: str, body: dict) -> SaveManagerReadingResult: ...


class ManagerReaderPort(Protocol):
    """Quem lê a conversa do gestor (a IA, por invocação direta `ia.manager.reading` ou HTTP)."""

    def manager_reading_version(self) -> str: ...

    def manager_reading(self, body: dict) -> dict: ...


class ResultAnalysisPeoplePort(Protocol):
    """Rotas internas da análise da Aurora (people-aurora `docs/contrato-resultados-v4.md` §3.3). A fila não filtra
    por ciclo nem por pessoa. A entrada usa `FacetEvidenceInput` (corpo opaco; `reason` quando não é elegível)."""

    def enqueue_result_analyses(
        self, cycle_id: str, *, user_ids: tuple[str, ...] = (), retry_failed: bool = False,
        views: tuple[str, ...] = (), cycle_views: bool = False, prompt_version: str | dict[str, str] | None = None,
        result_model: str = "b",
    ) -> EnqueueResultAnalysesResult: ...
    # `views` (contrato EVOL.4): vazio = só a análise por pessoa, como antes; com valor, as contagens devolvidas são
    # a soma das visões pedidas (`byView`).

    def list_pending_result_analyses(self, *, limit: int = 50) -> tuple[PendingResultAnalysis, ...]: ...

    def get_result_analysis_input(self, pending: PendingResultAnalysis) -> FacetEvidenceInput: ...

    def save_result_analysis(self, cycle_id: str, body: dict) -> SaveResultAnalysisResult: ...


class ResultAnalystPort(Protocol):
    """Quem escreve a análise (a IA, por invocação direta `ia.result.analysis` ou HTTP)."""

    def result_analysis(self, body: dict) -> dict: ...


class ResultAnalysisVersionPort(Protocol):
    """Versão atual do prompt da análise, por visão (`GET .../result-analysis/version` da IA). None = rota ainda não
    publicada. Opcional no analista: sem o método, a esteira enfileira sem versão."""

    def result_analysis_prompt_versions(self) -> dict[str, str] | None: ...


class FacetScoreRecalcPeoplePort(Protocol):
    """Recálculo dos Modelos F e G (`CONTRATO-MODELOS-EFG.md` §2.5): pendentes do ciclo por `calcVersion` e gravação
    de `modeloF`/`modeloG`/`calcVersion` em `details`. Sem texto."""

    def list_pending_facet_score_recalc(
        self, cycle_id: str, *, calc_version: str, limit: int = 500
    ) -> PendingFacetScoreRecalc: ...

    def save_facet_score_recalc(self, cycle_id: str, body: dict) -> SaveFacetScoreRecalcResult: ...


class FacetScoreRecalculatorPort(Protocol):
    """A IA no recálculo de F e G (§2.4): versão do cálculo e recálculo de até 500 linhas, sem LLM."""

    def facet_indicator_recalc_version(self) -> str: ...

    def facet_indicator_recalculate(self, body: dict) -> dict: ...
