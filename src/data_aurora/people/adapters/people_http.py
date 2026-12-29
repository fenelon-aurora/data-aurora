"""Cliente HTTP do People (serviço-a-serviço).

Rotas `/internal/*` do People exigem a chave de serviço no header `x-aurora-provisioner-key` (a mesma
que o Grant usa). A chave vem do Secrets Manager (`grant/<env>/people-provisioner`).
Cada chamada gera uma linha `people.http` com método, rota, status e latência. Nunca se loga corpo de
resposta: as rotas de evidência por faceta trazem texto de colaborador.
"""
from __future__ import annotations

import logging
import time
from collections.abc import Callable
from urllib.parse import quote, urlparse

import requests

from data_aurora.people.domain.closed_collections import (
    LISTING_DONE,
    LISTING_ROUTE_UNAVAILABLE,
    ClosedCollection,
    ClosedCollectionsListing,
)
from data_aurora.people.domain.entities import (
    ENQUEUE_DONE,
    ENQUEUE_ROUTE_UNAVAILABLE,
    MANAGER_READING_SAVE_ACTIONS,
    RESULT_ANALYSIS_STATUSES,
    RESULT_MODEL_OFFICIAL,
    RUBRIC_PENDING_REASONS,
    RUBRIC_SAVE_ACTIONS,
    SAVE_ACTIONS,
    CloseExpiredResult,
    DeadlineReminderCycle,
    DeadlineRemindersResult,
    EnqueueResultAnalysesResult,
    FacetEvidenceInput,
    PendingConversation,
    PendingFacetEvidence,
    PendingFacetRubricScore,
    PendingFacetScore,
    PendingManagerReading,
    PendingResultAnalysis,
    PendingRubricConversation,
    SaveFacetEvidenceResult,
    SaveFacetRubricResult,
    SaveManagerReadingResult,
    SaveResultAnalysisResult,
)
from data_aurora.people.domain.facet_indicators import (
    PendingFacetIndicators,
    PendingFacetScoreCalc,
    SaveFacetScoreCalcResult,
)
from data_aurora.people.domain.hard_skill import (
    HardSkillInput,
    PendingHardSkillBand,
    PendingHardSkillBands,
    PendingHardSkillReference,
    PendingHardSkillReferences,
    SaveHardSkillResult,
)
from data_aurora.people.domain.hard_skill_knowledge import (
    HARD_SKILL_KNOWLEDGE_SAVE_ACTIONS,
    PendingHardSkillKnowledge,
    PendingHardSkillKnowledgeConversation,
    SaveHardSkillKnowledgeResult,
)
from data_aurora.shared.domain.entities import ServiceHealth
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import get_logger, log_event

logger = get_logger(__name__)

SERVICE = "people"
SERVICE_KEY_HEADER = "x-aurora-provisioner-key"
CLOSE_EXPIRED_PATH = "/internal/cycles/close-expired-collections"
DEADLINE_REMINDERS_PATH = "/internal/cycles/send-deadline-reminders"
CLOSED_COLLECTIONS_PATH = "/internal/cycles/collection-closed"
FACET_EVIDENCE_PENDING_PATH = "/internal/facet-evidence/pending"
FACET_EVIDENCE_INPUT_PATH = "/internal/conversations/{id}/facet-evidence-input"
FACET_EVIDENCE_SAVE_PATH = "/internal/conversations/{id}/facet-evidence"
FACET_SCORE_PENDING_PATH = "/internal/facet-score/pending"
FACET_SCORE_INPUT_PATH = "/internal/conversations/{id}/facet-score-input"
FACET_SCORE_SAVE_PATH = "/internal/conversations/{id}/facet-score"
FACET_RUBRIC_PENDING_PATH = "/internal/facet-rubric-score/pending"
FACET_RUBRIC_INPUT_PATH = "/internal/conversations/{id}/facet-rubric-score-input"
FACET_RUBRIC_SAVE_PATH = "/internal/conversations/{id}/facet-rubric-score"
# Etapas 2 e 3 usam as mesmas rotas do avaliador com `?stage=` (`facet-rubric-score-stages.md` §3: "stage ausente =
# 1, o comportamento de hoje"). Leitura da conversa do gestor: §2.1 e §2.3.
MANAGER_READING_PENDING_PATH = "/internal/manager-readings/pending"
MANAGER_READING_INPUT_PATH = "/internal/conversations/{id}/manager-reading-input"
MANAGER_READING_SAVE_PATH = "/internal/conversations/{id}/manager-reading"
# Análise da Aurora sobre o resultado (people-aurora `docs/contrato-resultados-v4.md` §3.3). `{id}` é o ciclo.
RESULT_ANALYSIS_PENDING_PATH = "/internal/result-analyses/pending"
RESULT_ANALYSIS_INPUT_PATH = "/internal/cycles/{id}/result-analysis-input"
RESULT_ANALYSIS_SAVE_PATH = "/internal/cycles/{id}/result-analyses"
RESULT_ANALYSIS_ENQUEUE_PATH = "/internal/cycles/{id}/result-analyses/enqueue"
# Hard skill por faixa (pacote HARD, `docs/contrato-resultados-v4.md` §5.3). `{v}` = versão do perfil-alvo, `{c}` =
# competência (hard skill), `{id}` = conversa.
HARD_SKILL_REFERENCE_PENDING_PATH = "/internal/hard-skill-references/pending"
HARD_SKILL_REFERENCE_INPUT_PATH = "/internal/target-profile-versions/{v}/hard-skills/{c}/reference-input"
HARD_SKILL_REFERENCE_SAVE_PATH = "/internal/target-profile-versions/{v}/hard-skills/{c}/reference"
HARD_SKILL_BAND_PENDING_PATH = "/internal/hard-skill-bands/pending"
HARD_SKILL_BAND_INPUT_PATH = "/internal/conversations/{id}/hard-skill-bands/{c}/input"
HARD_SKILL_BAND_SAVE_PATH = "/internal/conversations/{id}/hard-skill-bands/{c}"
# Conhecimento observado da hard skill (passo `conhecimento_hard`). Pendentes: `{id}` é o ciclo; gravação: a conversa.
HARD_SKILL_KNOWLEDGE_PENDING_PATH = "/internal/cycles/{id}/hard-skill-knowledge/pending"
HARD_SKILL_KNOWLEDGE_SAVE_PATH = "/internal/conversations/{id}/hard-skill-knowledge"
# Extração de indicadores e cálculo das notas, separados (`docs/contrato-resultados-v4.md`, SEP.2 e SEP.3). `{id}` é o
# ciclo nos pendentes e nas duas rotas do cálculo, e a conversa na entrada e na gravação da extração.
FACET_INDICATORS_PENDING_PATH = "/internal/cycles/{id}/facet-indicators/pending"
FACET_INDICATORS_INPUT_PATH = "/internal/conversations/{id}/facet-indicators-input"
FACET_INDICATORS_SAVE_PATH = "/internal/conversations/{id}/facet-indicators"
FACET_SCORE_CALC_PENDING_PATH = "/internal/cycles/{id}/facet-score/calc-pending"
FACET_SCORE_CALC_SAVE_PATH = "/internal/cycles/{id}/facet-score/calc"
# People sem a rota de enfileirar publicada (ou ciclo inexistente): a esteira segue com o que já está na fila.
_ENQUEUE_UNAVAILABLE_STATUSES = (404, 405, 501)
# A entrada não é elegível: ciclo, perfil-alvo, participação ou resultado oficial ausente (404), visão sem
# entrada montada (501) ou 409 (a rota não usa hoje; aceito por ser o código das outras rotas internas).
_RESULT_ANALYSIS_NOT_ELIGIBLE = {404: "not_found", 409: "not_eligible", 501: "not_implemented"}


def _conversation_path(template: str, conversation_id: str) -> str:
    return template.format(id=quote(str(conversation_id), safe=""))


def _json(resp: requests.Response, path: str) -> dict:
    try:
        body = resp.json()
    except ValueError as exc:
        raise UpstreamError(SERVICE, f"{path} resposta não é JSON", resp.status_code) from exc
    if not isinstance(body, dict):
        raise UpstreamError(SERVICE, f"{path} resposta não é um objeto JSON", resp.status_code)
    return body


def _error_code(resp: requests.Response) -> str:
    """Código do erro (`{ "detail", "code" }`) sem levantar; vazio se o corpo não for JSON."""
    try:
        body = resp.json()
    except ValueError:
        return ""
    return str(body.get("code") or "") if isinstance(body, dict) else ""


class PeopleHttpAdapter:
    def __init__(
        self,
        base_url: str,
        service_key: Callable[[], str],
        timeout_seconds: float = 30.0,
        session: requests.Session | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._host = urlparse(self._base_url).netloc or self._base_url
        self._service_key = service_key
        self._timeout = timeout_seconds
        self._session = session or requests.Session()

    def _call(self, method: str, path: str, **kwargs) -> requests.Response:
        inicio = time.monotonic()
        try:
            resp = getattr(self._session, method.lower())(
                f"{self._base_url}{path}", timeout=self._timeout, **kwargs
            )
        except requests.RequestException as exc:
            log_event(
                logger, "people.http", logging.ERROR, metodo=method, host=self._host, rota=path,
                erro=type(exc).__name__, latencia_ms=(time.monotonic() - inicio) * 1000, timeout_s=self._timeout,
            )
            raise
        log_event(
            logger, "people.http", logging.INFO if resp.status_code < 400 else logging.ERROR,
            metodo=method, host=self._host, rota=path, status=resp.status_code,
            latencia_ms=(time.monotonic() - inicio) * 1000,
        )
        return resp

    def health(self) -> ServiceHealth:
        try:
            resp = self._call("GET", "/health")
        except requests.RequestException as exc:
            return ServiceHealth(SERVICE, False, type(exc).__name__)
        ok = resp.status_code == 200
        return ServiceHealth(SERVICE, ok, "" if ok else f"HTTP {resp.status_code}")

    def close_expired_collections(self, *, dry_run: bool) -> CloseExpiredResult:
        try:
            resp = self._call(
                "POST", CLOSE_EXPIRED_PATH, json={"dry_run": dry_run}, headers={SERVICE_KEY_HEADER: self._service_key()}
            )
        except requests.RequestException as exc:
            raise UpstreamError(SERVICE, type(exc).__name__) from exc
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{CLOSE_EXPIRED_PATH} recusado", resp.status_code)
        body = resp.json()
        return CloseExpiredResult(
            closed_cycle_ids=tuple(str(i) for i in body.get("closed_cycle_ids", [])),
            skipped=int(body.get("skipped", 0)),
            dry_run=bool(body.get("dry_run", dry_run)),
        )

    def send_deadline_reminders(self, *, dry_run: bool, days_before: int) -> DeadlineRemindersResult:
        try:
            resp = self._call(
                "POST", DEADLINE_REMINDERS_PATH, json={"dry_run": dry_run, "days_before": days_before},
                headers={SERVICE_KEY_HEADER: self._service_key()},
            )
        except requests.RequestException as exc:
            raise UpstreamError(SERVICE, type(exc).__name__) from exc
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{DEADLINE_REMINDERS_PATH} recusado", resp.status_code)
        body = resp.json()
        return DeadlineRemindersResult(
            cycles=tuple(
                DeadlineReminderCycle(
                    cycle_id=str(c.get("cycle_id", "")),
                    company_id=str(c.get("company_id", "")),
                    deadline_at=str(c.get("deadline_at", "")),
                    collaborators=int(c.get("collaborators", 0)),
                    managers=int(c.get("managers", 0)),
                    sent=int(c.get("sent", 0)),
                    skipped=int(c.get("skipped", 0)),
                    already_reminded=bool(c.get("already_reminded", False)),
                )
                for c in body.get("cycles", [])
            ),
            days_before=int(body.get("days_before", days_before)),
            dry_run=bool(body.get("dry_run", dry_run)),
        )
    def _headers(self) -> dict[str, str]:
        return {SERVICE_KEY_HEADER: self._service_key()}

    def _request(self, method: str, path: str, **kwargs) -> requests.Response:
        try:
            return self._call(method, path, headers=self._headers(), **kwargs)
        except requests.RequestException as exc:
            raise UpstreamError(SERVICE, f"{path} {type(exc).__name__}") from exc

    def list_pending_facet_evidence(
        self, *, extraction_version: str, cycle_id: str | None = None, limit: int = 50
    ) -> PendingFacetEvidence:
        params: dict[str, str | int] = {"extractionVersion": extraction_version, "limit": int(limit)}
        if cycle_id:
            params["cycleId"] = cycle_id
        path = FACET_EVIDENCE_PENDING_PATH
        resp = self._request("GET", path, params=params)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        conversations = tuple(
            PendingConversation(
                conversation_id=str(c["conversationId"]),
                cycle_id=str(c.get("cycleId") or ""),
                company_id=str(c.get("companyId") or ""),
                input_digest=str(c.get("inputDigest") or ""),
            )
            for c in body.get("conversations") or []
            if isinstance(c, dict) and c.get("conversationId")
        )
        return PendingFacetEvidence(
            extraction_version=str(body.get("extractionVersion") or extraction_version),
            total=int(body.get("total", len(conversations)) or 0),
            conversations=conversations,
        )

    def get_facet_evidence_input(self, conversation_id: str, *, extraction_version: str) -> FacetEvidenceInput:
        path = _conversation_path(FACET_EVIDENCE_INPUT_PATH, conversation_id)
        resp = self._request("GET", path, params={"extractionVersion": extraction_version})
        if resp.status_code == 200:
            return FacetEvidenceInput(conversation_id, body=_json(resp, path))
        code = _error_code(resp)
        if resp.status_code == 404:
            return FacetEvidenceInput(conversation_id, reason=code or "not_found")
        if resp.status_code == 409 and code == "not_eligible":
            return FacetEvidenceInput(conversation_id, reason=code)
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), resp.status_code)

    def save_facet_evidence(self, conversation_id: str, body: dict) -> SaveFacetEvidenceResult:
        path = _conversation_path(FACET_EVIDENCE_SAVE_PATH, conversation_id)
        resp = self._request("PUT", path, json=body)
        if resp.status_code == 409:
            code = _error_code(resp)
            if code != "input_digest_changed":
                raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), 409)
            current = _json(resp, path).get("currentDigest")
            return SaveFacetEvidenceResult("conflict", current_digest=str(current or ""))
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        result = _json(resp, path)
        action = str(result.get("action") or "")
        if action not in SAVE_ACTIONS:
            raise UpstreamError(SERVICE, f"{path} ação desconhecida: {action[:40]}", resp.status_code)
        return SaveFacetEvidenceResult(action, rows=int(result.get("rows") or 0))

    def list_pending_facet_score(
        self, *, score_version: str, cycle_id: str | None = None, limit: int = 50
    ) -> PendingFacetScore:
        params: dict[str, str | int] = {"scoreVersion": score_version, "limit": int(limit)}
        if cycle_id:
            params["cycleId"] = cycle_id
        path = FACET_SCORE_PENDING_PATH
        resp = self._request("GET", path, params=params)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        conversations = tuple(
            PendingConversation(
                conversation_id=str(c["conversationId"]),
                cycle_id=str(c.get("cycleId") or ""),
                company_id=str(c.get("companyId") or ""),
                input_digest=str(c.get("evidenceDigest") or ""),
            )
            for c in body.get("conversations") or []
            if isinstance(c, dict) and c.get("conversationId")
        )
        return PendingFacetScore(
            score_version=str(body.get("scoreVersion") or score_version),
            total=int(body.get("total", len(conversations)) or 0),
            conversations=conversations,
        )

    def get_facet_score_input(self, conversation_id: str, *, score_version: str) -> FacetEvidenceInput:
        path = _conversation_path(FACET_SCORE_INPUT_PATH, conversation_id)
        resp = self._request("GET", path, params={"scoreVersion": score_version})
        if resp.status_code == 200:
            return FacetEvidenceInput(conversation_id, body=_json(resp, path))
        code = _error_code(resp)
        if resp.status_code == 404:
            return FacetEvidenceInput(conversation_id, reason=code or "not_found")
        if resp.status_code == 409 and code == "not_eligible":
            return FacetEvidenceInput(conversation_id, reason=code)
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), resp.status_code)

    def save_facet_score(self, conversation_id: str, body: dict) -> SaveFacetEvidenceResult:
        path = _conversation_path(FACET_SCORE_SAVE_PATH, conversation_id)
        resp = self._request("PUT", path, json=body)
        if resp.status_code == 409:
            code = _error_code(resp)
            if code != "evidence_changed":
                raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), 409)
            current = _json(resp, path).get("currentDigest")
            return SaveFacetEvidenceResult("conflict", current_digest=str(current or ""))
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        result = _json(resp, path)
        action = str(result.get("action") or "")
        if action not in SAVE_ACTIONS:
            raise UpstreamError(SERVICE, f"{path} ação desconhecida: {action[:40]}", resp.status_code)
        return SaveFacetEvidenceResult(action, rows=int(result.get("rows") or 0))

    def list_pending_facet_rubric_score(
        self, *, rubric_score_version: str, cycle_id: str | None = None, limit: int = 50, stage: int = 1,
        result_model: str = RESULT_MODEL_OFFICIAL,
    ) -> PendingFacetRubricScore:
        params: dict[str, str | int] = {"rubricScoreVersion": rubric_score_version, "limit": int(limit)}
        if cycle_id:
            params["cycleId"] = cycle_id
        if stage != 1:
            params["stage"] = int(stage)
        # Modelo E em sombra (`CONTRATO-MODELOS-EFG.md` §1.4); o B chama sem o parâmetro, como antes.
        if result_model != RESULT_MODEL_OFFICIAL:
            params["resultModel"] = result_model
        path = FACET_RUBRIC_PENDING_PATH
        resp = self._request("GET", path, params=params)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        conversations = []
        for c in body.get("conversations") or []:
            if not isinstance(c, dict) or not c.get("conversationId"):
                continue
            motivo = str(c.get("motivo") or "nova")
            # O contrato das etapas 2 e 3 não fixa os motivos: só a etapa 1 recusa motivo desconhecido.
            if stage == 1 and motivo not in RUBRIC_PENDING_REASONS:
                raise UpstreamError(SERVICE, f"{path} motivo desconhecido: {motivo[:40]}", resp.status_code)
            raw_facets = c.get("facetIds")
            facet_ids = tuple(str(f) for f in raw_facets if f) if isinstance(raw_facets, list) else None
            conversations.append(PendingRubricConversation(
                conversation_id=str(c["conversationId"]),
                cycle_id=str(c.get("cycleId") or ""),
                company_id=str(c.get("companyId") or ""),
                input_digest=str(c.get("inputDigest") or ""),
                motivo=motivo,
                facet_ids=facet_ids,
            ))
        return PendingFacetRubricScore(
            rubric_score_version=str(body.get("rubricScoreVersion") or rubric_score_version),
            total=int(body.get("total", len(conversations)) or 0),
            conversations=tuple(conversations),
        )

    def get_facet_rubric_score_input(
        self, conversation_id: str, *, rubric_score_version: str, stage: int = 1,
        result_model: str = RESULT_MODEL_OFFICIAL,
    ) -> FacetEvidenceInput:
        path = _conversation_path(FACET_RUBRIC_INPUT_PATH, conversation_id)
        params: dict[str, str | int] = {"rubricScoreVersion": rubric_score_version}
        if stage != 1:
            params["stage"] = int(stage)
        if result_model != RESULT_MODEL_OFFICIAL:
            params["resultModel"] = result_model
        resp = self._request("GET", path, params=params)
        if resp.status_code == 200:
            return FacetEvidenceInput(conversation_id, body=_json(resp, path))
        code = _error_code(resp)
        if resp.status_code == 404:
            return FacetEvidenceInput(conversation_id, reason=code or "not_found")
        if resp.status_code == 409 and code == "not_eligible":
            return FacetEvidenceInput(conversation_id, reason=code)
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), resp.status_code)

    def save_facet_rubric_score(self, conversation_id: str, body: dict) -> SaveFacetRubricResult:
        path = _conversation_path(FACET_RUBRIC_SAVE_PATH, conversation_id)
        resp = self._request("PUT", path, json=body)
        if resp.status_code == 409:
            code = _error_code(resp)
            if code == "input_changed":
                current = _json(resp, path).get("currentDigest")
                return SaveFacetRubricResult("conflict", current_digest=str(current or ""))
            if code == "not_eligible":
                return SaveFacetRubricResult("not_eligible")
            raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), 409)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        result = _json(resp, path)
        action = str(result.get("action") or "")
        if action not in RUBRIC_SAVE_ACTIONS:
            raise UpstreamError(SERVICE, f"{path} ação desconhecida: {action[:40]}", resp.status_code)
        return SaveFacetRubricResult(action, rows=int(result.get("rows") or 0))

    def list_pending_manager_readings(
        self, *, reading_version: str, cycle_id: str | None = None, limit: int = 50
    ) -> PendingManagerReading:
        params: dict[str, str | int] = {"readingVersion": reading_version, "limit": int(limit)}
        if cycle_id:
            params["cycleId"] = cycle_id
        path = MANAGER_READING_PENDING_PATH
        resp = self._request("GET", path, params=params)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        conversations = tuple(
            PendingConversation(
                conversation_id=str(c["conversationId"]),
                cycle_id=str(c.get("cycleId") or ""),
                company_id=str(c.get("companyId") or ""),
                input_digest=str(c.get("inputDigest") or ""),
            )
            for c in body.get("conversations") or []
            if isinstance(c, dict) and c.get("conversationId")
        )
        return PendingManagerReading(
            reading_version=str(body.get("readingVersion") or reading_version),
            total=int(body.get("total", len(conversations)) or 0),
            conversations=conversations,
        )

    def get_manager_reading_input(self, conversation_id: str) -> FacetEvidenceInput:
        path = _conversation_path(MANAGER_READING_INPUT_PATH, conversation_id)
        resp = self._request("GET", path)
        if resp.status_code == 200:
            return FacetEvidenceInput(conversation_id, body=_json(resp, path))
        code = _error_code(resp)
        if resp.status_code == 404:
            return FacetEvidenceInput(conversation_id, reason=code or "not_found")
        if resp.status_code == 409 and code == "not_eligible":
            return FacetEvidenceInput(conversation_id, reason=code)
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), resp.status_code)

    def save_manager_reading(self, conversation_id: str, body: dict) -> SaveManagerReadingResult:
        path = _conversation_path(MANAGER_READING_SAVE_PATH, conversation_id)
        resp = self._request("PUT", path, json=body)
        if resp.status_code == 409:
            code = _error_code(resp)
            # O contrato (§2.3) não fixa o código do 409; aceita os dois nomes usados nas outras rotas.
            if code in ("input_changed", "input_digest_changed"):
                current = _json(resp, path).get("currentDigest")
                return SaveManagerReadingResult("conflict", current_digest=str(current or ""))
            if code == "not_eligible":
                return SaveManagerReadingResult("not_eligible")
            raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), 409)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        result = _json(resp, path)
        action = str(result.get("action") or "")
        if action not in MANAGER_READING_SAVE_ACTIONS:
            raise UpstreamError(SERVICE, f"{path} ação desconhecida: {action[:40]}", resp.status_code)
        return SaveManagerReadingResult(action, rows=int(result.get("rows") or 0))

    def enqueue_result_analyses(
        self, cycle_id: str, *, user_ids: tuple[str, ...] = (), retry_failed: bool = False,
        views: tuple[str, ...] = (), cycle_views: bool = False, prompt_version: str | dict[str, str] | None = None,
        result_model: str = "b",
    ) -> EnqueueResultAnalysesResult:
        """Marca `pending` as análises por pessoa ausentes ou vencidas do ciclo (idempotente). 404/405/501 = rota
        ainda não publicada (ou ciclo inexistente): devolve `route_unavailable` em vez de levantar."""
        path = _conversation_path(RESULT_ANALYSIS_ENQUEUE_PATH, cycle_id)
        # `retryFailed`: as análises `failed` voltam a `pending` mesmo com a mesma impressão digital. Só vai no
        # corpo quando pedido (o padrão do People é false).
        corpo: dict = {"userIds": list(user_ids)} if user_ids else {}
        if retry_failed:
            corpo["retryFailed"] = True
        # `views` (contrato EVOL.4): só vai quando pedido; as contagens passam a ser as de `byView` dessas visões.
        if views:
            corpo["views"] = list(views)
        # CICLO: também Visão geral e Entre competências do ciclo; a resposta ganha `cycleViews` com as contagens.
        if cycle_views:
            corpo["cycleViews"] = True
        # INTEGRAÇÃO: versão do prompt (texto = só `por_pessoa`; objeto = por visão). Pronta ou falha com outra versão
        # guardada volta a `pending`, sem ninguém abrir tela.
        if prompt_version:
            corpo["promptVersion"] = prompt_version if isinstance(prompt_version, str) else dict(prompt_version)
        # Modelo de nota da análise: só vai fora do oficial (`b`), cujo corpo fica como sempre foi.
        if result_model and result_model != "b":
            corpo["resultModel"] = result_model
        resp = self._request("POST", path, json=corpo)
        if resp.status_code in _ENQUEUE_UNAVAILABLE_STATUSES:
            log_event(logger, "people.enfileirar_analises", logging.WARNING, ciclo_id=cycle_id,
                      situacao=ENQUEUE_ROUTE_UNAVAILABLE, status=resp.status_code)
            return EnqueueResultAnalysesResult(ENQUEUE_ROUTE_UNAVAILABLE)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)

        def contagens(origem: dict, visoes: tuple[str, ...] = ()) -> dict[str, int]:
            def n(chave: str) -> int:
                if visoes:
                    # `views` (EVOL.4): as contagens são a soma das de `byView` das visões pedidas.
                    por_visao = origem.get("byView") if isinstance(origem.get("byView"), dict) else {}
                    return sum(
                        v for c in (por_visao.get(x) for x in visoes) if isinstance(c, dict)
                        for v in [c.get(chave)] if isinstance(v, int) and not isinstance(v, bool)
                    )
                valor = origem.get(chave)
                return valor if isinstance(valor, int) and not isinstance(valor, bool) else 0

            return dict(enqueued=n("enqueued"), already_pending=n("alreadyPending"), already_fresh=n("alreadyFresh"),
                        not_eligible=n("notEligible"), failed_kept=n("failedKept"), total=n("total"))

        ciclo = body.get("cycleViews")
        return EnqueueResultAnalysesResult(
            ENQUEUE_DONE, **contagens(body, tuple(views)),
            cycle_views=EnqueueResultAnalysesResult(ENQUEUE_DONE, **contagens(ciclo))
            if isinstance(ciclo, dict) else None,
        )

    def list_pending_result_analyses(self, *, limit: int = 50) -> tuple[PendingResultAnalysis, ...]:
        """Pedidos pendentes, mais antigos primeiro. A rota só aceita `limit` (não filtra por ciclo nem pessoa)."""
        path = RESULT_ANALYSIS_PENDING_PATH
        resp = self._request("GET", path, params={"limit": int(limit)})
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        try:
            body = resp.json()
        except ValueError as exc:
            raise UpstreamError(SERVICE, f"{path} resposta não é JSON", resp.status_code) from exc
        if not isinstance(body, list):
            raise UpstreamError(SERVICE, f"{path} resposta não é uma lista JSON", resp.status_code)
        return tuple(
            PendingResultAnalysis(
                cycle_id=str(i["cycleId"]),
                view=str(i["view"]),
                user_id=str(i.get("userId") or ""),
                user_ids=tuple(str(u) for u in i.get("userIds") or []),
                target_level=str(i.get("targetLevel") or ""),
                # Modelo de nota do pedido; People antigo não manda: `b`.
                result_model=str(i.get("resultModel") or RESULT_MODEL_OFFICIAL).strip().lower(),
            )
            for i in body
            if isinstance(i, dict) and i.get("cycleId") and i.get("view")
        )

    def get_result_analysis_input(self, pending: PendingResultAnalysis) -> FacetEvidenceInput:
        path = _conversation_path(RESULT_ANALYSIS_INPUT_PATH, pending.cycle_id)
        params: dict[str, str] = {"view": pending.view}
        if pending.user_id:
            params["userId"] = pending.user_id
        if pending.user_ids:
            params["userIds"] = ",".join(pending.user_ids)
        if pending.target_level:
            params["targetLevel"] = pending.target_level
        if pending.result_model != RESULT_MODEL_OFFICIAL:  # `b`: a consulta fica como antes, sem o campo
            params["resultModel"] = pending.result_model
        resp = self._request("GET", path, params=params)
        if resp.status_code == 200:
            return FacetEvidenceInput(pending.key, body=_json(resp, path))
        if resp.status_code in _RESULT_ANALYSIS_NOT_ELIGIBLE:
            reason = _error_code(resp) or _RESULT_ANALYSIS_NOT_ELIGIBLE[resp.status_code]
            return FacetEvidenceInput(pending.key, reason=reason)
        raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)

    def save_result_analysis(self, cycle_id: str, body: dict) -> SaveResultAnalysisResult:
        path = _conversation_path(RESULT_ANALYSIS_SAVE_PATH, cycle_id)
        resp = self._request("PUT", path, json=body)
        if resp.status_code == 404:
            return SaveResultAnalysisResult("not_found")
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        saved = _json(resp, path)
        status = str(saved.get("status") or "")
        if status not in RESULT_ANALYSIS_STATUSES:
            raise UpstreamError(SERVICE, f"{path} status desconhecido: {status[:40]}", resp.status_code)
        return SaveResultAnalysisResult("saved", status=status, stale=bool(saved.get("stale")))

    def list_closed_collections(self, *, closed_since: str | None = None) -> ClosedCollectionsListing:
        """Ciclos com a coleta encerrada (frente ESTEIRA). 404/405/501 = rota ainda não publicada no People."""
        path = CLOSED_COLLECTIONS_PATH
        resp = self._request("GET", path, params={"closed_since": closed_since} if closed_since else None)
        if resp.status_code in (404, 405, 501):
            return ClosedCollectionsListing(LISTING_ROUTE_UNAVAILABLE)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        cycles = tuple(
            ClosedCollection(cycle_id=str(c["cycle_id"]), closed_at=str(c.get("closed_at") or ""))
            for c in body.get("cycles") or [] if isinstance(c, dict) and c.get("cycle_id")
        )
        return ClosedCollectionsListing(LISTING_DONE, cycles)

    # ---------------------------------------------------------------- hard skill por faixa (pacote HARD)

    def _hard_skill_input(self, path: str, key: str, params: dict | None = None) -> HardSkillInput:
        resp = self._request("GET", path, params=params) if params else self._request("GET", path)
        if resp.status_code == 200:
            return HardSkillInput(key, body=_json(resp, path))
        code = _error_code(resp)
        if resp.status_code == 404:
            return HardSkillInput(key, reason=code or "not_found")
        if resp.status_code == 409:
            return HardSkillInput(key, reason=code or "not_eligible")
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), resp.status_code)

    def _hard_skill_save(self, path: str, body: dict) -> SaveHardSkillResult:
        resp = self._request("PUT", path, json=body)
        if resp.status_code == 409:
            code = _error_code(resp)
            if code in ("input_changed", "input_digest_changed"):
                return SaveHardSkillResult("conflict", current_digest=str(_json(resp, path).get("currentDigest") or ""))
            if code == "not_eligible":
                return SaveHardSkillResult("not_eligible")
            raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), 409)
        if resp.status_code == 404:
            return SaveHardSkillResult("not_eligible")
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        action = str(_json(resp, path).get("action") or "")
        if action != "saved":
            raise UpstreamError(SERVICE, f"{path} ação desconhecida: {action[:40]}", resp.status_code)
        return SaveHardSkillResult("saved")

    def _pending_params(self, version_params: dict, cycle_id: str | None, limit: int, retry_failed: bool) -> dict:
        params: dict[str, str | int] = {**version_params, "limit": int(limit)}
        if cycle_id:
            params["cycleId"] = cycle_id
        if retry_failed:
            params["retryFailed"] = "true"
        return params

    def list_pending_hard_skill_references(
        self, *, reference_version: str, cycle_id: str | None = None, limit: int = 50, retry_failed: bool = False
    ) -> PendingHardSkillReferences:
        path = HARD_SKILL_REFERENCE_PENDING_PATH
        resp = self._request("GET", path, params=self._pending_params(
            {"referenceVersion": reference_version}, cycle_id, limit, retry_failed))
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        refs = tuple(
            PendingHardSkillReference(
                target_profile_version_id=str(r["targetProfileVersionId"]),
                competency_id=str(r["competencyId"]),
                cycle_ids=tuple(str(c) for c in r.get("cycleIds") or []),
                input_digest=str(r.get("inputDigest") or ""),
                motivo=str(r.get("motivo") or ""),
            )
            for r in body.get("references") or []
            if isinstance(r, dict) and r.get("targetProfileVersionId") and r.get("competencyId")
        )
        return PendingHardSkillReferences(
            reference_version=str(body.get("referenceVersion") or reference_version),
            total=int(body.get("total", len(refs)) or 0), references=refs)

    def _reference_path(self, template: str, ref: PendingHardSkillReference) -> str:
        return template.format(v=quote(ref.target_profile_version_id, safe=""), c=quote(ref.competency_id, safe=""))

    def get_hard_skill_reference_input(self, pending: PendingHardSkillReference) -> HardSkillInput:
        return self._hard_skill_input(self._reference_path(HARD_SKILL_REFERENCE_INPUT_PATH, pending), pending.key)

    def save_hard_skill_reference(self, pending: PendingHardSkillReference, body: dict) -> SaveHardSkillResult:
        return self._hard_skill_save(self._reference_path(HARD_SKILL_REFERENCE_SAVE_PATH, pending), body)

    def list_pending_hard_skill_bands(
        self, *, band_version: str, reference_version: str, cycle_id: str | None = None, limit: int = 50,
        retry_failed: bool = False,
    ) -> PendingHardSkillBands:
        path = HARD_SKILL_BAND_PENDING_PATH
        resp = self._request("GET", path, params=self._pending_params(
            {"bandVersion": band_version, "referenceVersion": reference_version}, cycle_id, limit, retry_failed))
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        items = tuple(
            PendingHardSkillBand(
                conversation_id=str(i["conversationId"]),
                competency_id=str(i["competencyId"]),
                cycle_id=str(i.get("cycleId") or ""),
                user_id=str(i.get("userId") or ""),
                input_digest=str(i.get("inputDigest") or ""),
                motivo=str(i.get("motivo") or ""),
            )
            for i in body.get("items") or []
            if isinstance(i, dict) and i.get("conversationId") and i.get("competencyId")
        )
        espera = body.get("waitingReference")
        return PendingHardSkillBands(
            band_version=str(body.get("bandVersion") or band_version),
            total=int(body.get("total", len(items)) or 0),
            waiting_reference=espera if isinstance(espera, int) and not isinstance(espera, bool) else 0,
            items=items)

    def _band_path(self, template: str, item: PendingHardSkillBand) -> str:
        return template.format(id=quote(item.conversation_id, safe=""), c=quote(item.competency_id, safe=""))

    def get_hard_skill_band_input(
        self, pending: PendingHardSkillBand, *, band_version: str, reference_version: str
    ) -> HardSkillInput:
        return self._hard_skill_input(self._band_path(HARD_SKILL_BAND_INPUT_PATH, pending), pending.key,
                                      {"bandVersion": band_version, "referenceVersion": reference_version})

    def save_hard_skill_band(self, pending: PendingHardSkillBand, body: dict) -> SaveHardSkillResult:
        return self._hard_skill_save(self._band_path(HARD_SKILL_BAND_SAVE_PATH, pending), body)

    # ---------------------------------------------------------------- conhecimento observado da hard skill

    def list_pending_hard_skill_knowledge(
        self, *, knowledge_version: str, cycle_id: str, limit: int = 50
    ) -> PendingHardSkillKnowledge:
        """Conversas do ciclo sem conhecimento da hard skill, com outra versão ou entrada, ou com linhas em erro
        (mesmo formato dos pendentes da nota de rubrica; em `erro`, `competencyIds` opcional = só as a repetir)."""
        path = _conversation_path(HARD_SKILL_KNOWLEDGE_PENDING_PATH, cycle_id)
        resp = self._request("GET", path, params={"knowledgeVersion": knowledge_version, "limit": int(limit)})
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        conversations = []
        for c in body.get("conversations") or []:
            if not isinstance(c, dict) or not c.get("conversationId"):
                continue
            raw = c.get("competencyIds")
            competency_ids = tuple(str(x) for x in raw if x) if isinstance(raw, list) else None
            conversations.append(PendingHardSkillKnowledgeConversation(
                conversation_id=str(c["conversationId"]),
                cycle_id=str(c.get("cycleId") or cycle_id),
                company_id=str(c.get("companyId") or ""),
                input_digest=str(c.get("inputDigest") or ""),
                motivo=str(c.get("motivo") or "nova"),
                competency_ids=competency_ids,
            ))
        return PendingHardSkillKnowledge(
            knowledge_version=str(body.get("knowledgeVersion") or knowledge_version),
            total=int(body.get("total", len(conversations)) or 0),
            conversations=tuple(conversations),
        )

    def save_hard_skill_knowledge(self, conversation_id: str, body: dict) -> SaveHardSkillKnowledgeResult:
        path = _conversation_path(HARD_SKILL_KNOWLEDGE_SAVE_PATH, conversation_id)
        resp = self._request("PUT", path, json=body)
        if resp.status_code == 409:
            code = _error_code(resp)
            if code == "input_changed":
                current = _json(resp, path).get("currentDigest")
                return SaveHardSkillKnowledgeResult("conflict", current_digest=str(current or ""))
            if code == "not_eligible":
                return SaveHardSkillKnowledgeResult("not_eligible")
            raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), 409)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        result = _json(resp, path)
        action = str(result.get("action") or "")
        if action not in HARD_SKILL_KNOWLEDGE_SAVE_ACTIONS:
            raise UpstreamError(SERVICE, f"{path} ação desconhecida: {action[:40]}", resp.status_code)
        return SaveHardSkillKnowledgeResult(action, rows=int(result.get("rows") or 0))

    # ---------------------------------------------------------------- extração de indicadores (por etapa)

    def list_pending_facet_indicators(
        self, cycle_id: str, *, indicator_version: str, stage: int = 1, limit: int = 50
    ) -> PendingFacetIndicators:
        """Conversas do ciclo com a extração da etapa ausente ou desatualizada. 404 = ciclo inexistente."""
        path = _conversation_path(FACET_INDICATORS_PENDING_PATH, cycle_id)
        resp = self._request("GET", path, params={"stage": int(stage), "indicatorVersion": indicator_version,
                                                  "limit": int(limit)})
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        conversations = tuple(
            PendingConversation(
                conversation_id=str(c["conversationId"]),
                cycle_id=str(c.get("cycleId") or cycle_id),
                company_id=str(c.get("companyId") or ""),
                input_digest=str(c.get("evidenceDigest") or ""),
            )
            for c in body.get("conversations") or []
            if isinstance(c, dict) and c.get("conversationId")
        )
        return PendingFacetIndicators(
            indicator_version=str(body.get("indicatorVersion") or indicator_version),
            total=int(body.get("total", len(conversations)) or 0),
            conversations=conversations,
        )

    def get_facet_indicators_input(
        self, conversation_id: str, *, indicator_version: str, stage: int = 1
    ) -> FacetEvidenceInput:
        path = _conversation_path(FACET_INDICATORS_INPUT_PATH, conversation_id)
        resp = self._request("GET", path, params={"stage": int(stage), "indicatorVersion": indicator_version})
        if resp.status_code == 200:
            return FacetEvidenceInput(conversation_id, body=_json(resp, path))
        code = _error_code(resp)
        if resp.status_code == 404:
            return FacetEvidenceInput(conversation_id, reason=code or "not_found")
        if resp.status_code == 409 and code == "not_eligible":
            return FacetEvidenceInput(conversation_id, reason=code)
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), resp.status_code)

    def save_facet_indicators(self, conversation_id: str, body: dict) -> SaveFacetEvidenceResult:
        """Grava a etapa inteira da conversa (faceta que não vier fica sem indicadores)."""
        path = _conversation_path(FACET_INDICATORS_SAVE_PATH, conversation_id)
        resp = self._request("PUT", path, json=body)
        if resp.status_code == 409:
            code = _error_code(resp)
            if code == "evidence_changed":
                current = _json(resp, path).get("currentDigest")
                return SaveFacetEvidenceResult("conflict", current_digest=str(current or ""))
            if code == "not_eligible":
                return SaveFacetEvidenceResult("not_eligible")
            raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), 409)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        result = _json(resp, path)
        action = str(result.get("action") or "")
        if action not in SAVE_ACTIONS:
            raise UpstreamError(SERVICE, f"{path} ação desconhecida: {action[:40]}", resp.status_code)
        return SaveFacetEvidenceResult(action, rows=int(result.get("rows") or 0))

    # ---------------------------------------------------------------- cálculo das notas A, C, D, F e G (sem LLM)

    def list_pending_facet_score_calc(
        self, cycle_id: str, *, calc_version: str, limit: int = 500
    ) -> PendingFacetScoreCalc:
        """O que falta calcular, refletir ou retirar no ciclo. Só ids, nível de cargo e graus (sem texto).
        `indicadores` `None` = nada a mandar à IA. 404/405/501 sobem com o status (o caso de uso decide)."""
        path = _conversation_path(FACET_SCORE_CALC_PENDING_PATH, cycle_id)
        resp = self._request("GET", path, params={"calcVersion": calc_version, "limit": int(limit)})
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        rows = tuple(
            {
                "key": str(r["key"]),
                "facetId": str(r["facetId"]),
                "positionLevel": r.get("positionLevel"),
                "indicadores": dict(r["indicadores"]) if isinstance(r.get("indicadores"), dict) else None,
                # Indicadores que o gestor contrariou (etapas 2 e 3 somadas): a IA só usa no critério de sem evidência.
                **({"contrariados": [str(c) for c in r["contrariados"]]}
                   if isinstance(r.get("contrariados"), list) and r["contrariados"] else {}),
            }
            for r in body.get("rows") or []
            if isinstance(r, dict) and r.get("key") and r.get("facetId")
        )
        skipped = body.get("skipped") if isinstance(body.get("skipped"), dict) else {}
        return PendingFacetScoreCalc(
            total=int(body.get("total", len(rows)) or 0), rows=rows,
            other_model=int(skipped.get("otherModel") or 0), without_grades=int(skipped.get("withoutGrades") or 0),
        )

    def save_facet_score_calc(self, cycle_id: str, body: dict) -> SaveFacetScoreCalcResult:
        path = _conversation_path(FACET_SCORE_CALC_SAVE_PATH, cycle_id)
        resp = self._request("PUT", path, json=body)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        result = _json(resp, path)
        return SaveFacetScoreCalcResult(**{k: int(result.get(k) or 0)
                                           for k in ("updated", "created", "retired", "ignored")})
