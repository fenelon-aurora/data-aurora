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

from data_aurora.people.domain.entities import (
    MANAGER_READING_SAVE_ACTIONS,
    RUBRIC_PENDING_REASONS,
    RUBRIC_SAVE_ACTIONS,
    SAVE_ACTIONS,
    CloseExpiredResult,
    DeadlineReminderCycle,
    DeadlineRemindersResult,
    FacetEvidenceInput,
    PendingConversation,
    PendingFacetEvidence,
    PendingFacetRubricScore,
    PendingFacetScore,
    PendingManagerReading,
    PendingRubricConversation,
    SaveFacetEvidenceResult,
    SaveFacetRubricResult,
    SaveManagerReadingResult,
)
from data_aurora.shared.domain.entities import ServiceHealth
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import get_logger, log_event

logger = get_logger(__name__)

SERVICE = "people"
SERVICE_KEY_HEADER = "x-aurora-provisioner-key"
CLOSE_EXPIRED_PATH = "/internal/cycles/close-expired-collections"
DEADLINE_REMINDERS_PATH = "/internal/cycles/send-deadline-reminders"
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
        self, *, rubric_score_version: str, cycle_id: str | None = None, limit: int = 50, stage: int = 1
    ) -> PendingFacetRubricScore:
        params: dict[str, str | int] = {"rubricScoreVersion": rubric_score_version, "limit": int(limit)}
        if cycle_id:
            params["cycleId"] = cycle_id
        if stage != 1:
            params["stage"] = int(stage)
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
        self, conversation_id: str, *, rubric_score_version: str, stage: int = 1
    ) -> FacetEvidenceInput:
        path = _conversation_path(FACET_RUBRIC_INPUT_PATH, conversation_id)
        params: dict[str, str | int] = {"rubricScoreVersion": rubric_score_version}
        if stage != 1:
            params["stage"] = int(stage)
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
