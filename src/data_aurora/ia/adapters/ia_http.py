"""Cliente HTTP da IA (serviço-a-serviço), rotas `/api/v1/ia/internal/*`.

Chave de serviço no header `x-aurora-service-key`, lida do Secrets Manager (`ia/<env>/internal-service-key`).
Cada chamada gera uma linha `ia.http` com método, rota, status e latência. Nunca se loga corpo de requisição
nem de resposta: a entrada traz texto de colaborador.
"""
from __future__ import annotations

import logging
import time
from collections.abc import Callable
from urllib.parse import urlparse

import requests

from data_aurora.people.domain.hard_skill import HardSkillBandVersion, HardSkillReferenceVersion
from data_aurora.people.domain.hard_skill_knowledge import HardSkillKnowledgeVersion
from data_aurora.shared.domain.entities import ExtractionVersion, RubricScorerVersion
from data_aurora.shared.domain.errors import ConfigError, ExtractionVersionMismatchError, UpstreamError
from data_aurora.shared.logging import get_logger, log_event

logger = get_logger(__name__)

SERVICE = "ia"
SERVICE_KEY_HEADER = "x-aurora-service-key"
FACET_EVIDENCE_VERSION_PATH = "/api/v1/ia/internal/facet-evidence/version"
FACET_EVIDENCE_PATH = "/api/v1/ia/internal/facet-evidence"
FACET_SCORE_VERSION_PATH = "/api/v1/ia/internal/facet-score/version"
FACET_SCORE_PATH = "/api/v1/ia/internal/facet-score"
FACET_RUBRIC_SCORE_VERSION_PATH = "/api/v1/ia/internal/facet-rubric-score/version"
FACET_RUBRIC_SCORE_PATH = "/api/v1/ia/internal/facet-rubric-score"
# Leitura da conversa do gestor (ia-aurora `docs/contracts/facet-rubric-score-stages.md` §2.2). A rota de versão não
# está no contrato: segue o padrão das outras (`.../version`), para o People listar os pendentes por `readingVersion`.
MANAGER_READING_VERSION_PATH = "/api/v1/ia/internal/manager-reading/version"
MANAGER_READING_PATH = "/api/v1/ia/internal/manager-reading"
# Análise da Aurora sobre o resultado (people-aurora `docs/contrato-resultados-v4.md` §3.5).
RESULT_ANALYSIS_PATH = "/api/v1/ia/internal/result-analysis"
# Versão do prompt da análise (frente PESSOA): `{ view, promptVersion }`; hoje só `por_pessoa`.
RESULT_ANALYSIS_VERSION_PATH = "/api/v1/ia/internal/result-analysis/version"
# Rota de versão ainda não publicada: a esteira enfileira sem a versão.
_VERSION_UNAVAILABLE_STATUSES = (404, 405, 501)
# Hard skill por faixa em dois tempos (ia-aurora `docs/contracts/hard-skill-band-internal.md`).
HARD_SKILL_REFERENCE_VERSION_PATH = "/api/v1/ia/internal/hard-skill-reference/version"
HARD_SKILL_REFERENCE_PATH = "/api/v1/ia/internal/hard-skill-reference"
HARD_SKILL_BAND_VERSION_PATH = "/api/v1/ia/internal/hard-skill-band/version"
HARD_SKILL_BAND_PATH = "/api/v1/ia/internal/hard-skill-band"
# Extração de indicadores (com LLM) e cálculo das notas A, C, D, F e G (sem LLM, só HTTP), separados (ia-aurora
# `docs/contracts/facet-indicators-internal.md`); por ora só em dev.
FACET_INDICATORS_VERSION_PATH = "/api/v1/ia/internal/facet-indicators/version"
FACET_INDICATORS_PATH = "/api/v1/ia/internal/facet-indicators"
FACET_SCORES_CALC_VERSION_PATH = "/api/v1/ia/internal/facet-indicator-score/calculate/version"
FACET_SCORES_CALC_PATH = "/api/v1/ia/internal/facet-indicator-score/calculate"
# Conhecimento observado da hard skill, passo próprio (`conhecimento_hard`), fora da nota de rubrica.
HARD_SKILL_KNOWLEDGE_VERSION_PATH = "/api/v1/ia/internal/hard-skill-knowledge/version"
HARD_SKILL_KNOWLEDGE_PATH = "/api/v1/ia/internal/hard-skill-knowledge"


def _error_code(resp: requests.Response) -> str:
    try:
        body = resp.json()
    except ValueError:
        return ""
    return str(body.get("code") or "") if isinstance(body, dict) else ""


def _json(resp: requests.Response, path: str) -> dict:
    try:
        body = resp.json()
    except ValueError as exc:
        raise UpstreamError(SERVICE, f"{path} resposta não é JSON", resp.status_code) from exc
    if not isinstance(body, dict):
        raise UpstreamError(SERVICE, f"{path} resposta não é um objeto JSON", resp.status_code)
    return body


class IaHttpAdapter:
    """`base_url` é a origem da API da IA, sem caminho (as rotas já trazem `/api/v1/ia`).

    Aceita uma função para que a URL só seja exigida quando a IA é chamada (as outras DAGs não precisam dela).
    """

    def __init__(
        self,
        base_url: str | Callable[[], str],
        service_key: Callable[[], str],
        timeout_seconds: float = 30.0,
        session: requests.Session | None = None,
        rubric_invoker: Callable[[dict], tuple[int, dict]] | None = None,
        manager_reading_invoker: Callable[[dict], tuple[int, dict]] | None = None,
        result_analysis_invoker: Callable[[dict], tuple[int, dict]] | None = None,
        hard_skill_reference_invoker: Callable[[dict], tuple[int, dict]] | None = None,
        hard_skill_band_invoker: Callable[[dict], tuple[int, dict]] | None = None,
        facet_indicators_invoker: Callable[[dict], tuple[int, dict]] | None = None,
        hard_skill_knowledge_invoker: Callable[[dict], tuple[int, dict]] | None = None,
        facet_model_h_invoker: Callable[[dict], tuple[int, dict]] | None = None,
    ) -> None:
        self._facet_model_h_invoker = facet_model_h_invoker
        self._hard_skill_knowledge_invoker = hard_skill_knowledge_invoker
        self._facet_indicators_invoker = facet_indicators_invoker
        self._hard_skill_reference_invoker = hard_skill_reference_invoker
        self._hard_skill_band_invoker = hard_skill_band_invoker
        # Quando informado, a nota de rubrica vai pela Lambda de worker (300 s) em vez da rota HTTP (24 s).
        self._rubric_invoker = rubric_invoker
        self._manager_reading_invoker = manager_reading_invoker
        self._result_analysis_invoker = result_analysis_invoker
        self._base_url_source = base_url
        self._service_key = service_key
        self._timeout = timeout_seconds
        self._session = session or requests.Session()

    def _base_url(self) -> str:
        source = self._base_url_source
        return (source() if callable(source) else source).rstrip("/")

    def _call(self, method: str, path: str, **kwargs) -> requests.Response:
        base_url = self._base_url()
        host = urlparse(base_url).netloc or base_url
        headers = {SERVICE_KEY_HEADER: self._service_key()}
        inicio = time.monotonic()
        try:
            resp = getattr(self._session, method.lower())(
                f"{base_url}{path}", headers=headers, timeout=self._timeout, **kwargs
            )
        except requests.RequestException as exc:
            log_event(
                logger, "ia.http", logging.ERROR, metodo=method, host=host, rota=path,
                erro=type(exc).__name__, latencia_ms=(time.monotonic() - inicio) * 1000, timeout_s=self._timeout,
            )
            raise UpstreamError(SERVICE, f"{path} {type(exc).__name__}") from exc
        log_event(
            logger, "ia.http", logging.INFO if resp.status_code < 400 else logging.ERROR,
            metodo=method, host=host, rota=path, status=resp.status_code,
            latencia_ms=(time.monotonic() - inicio) * 1000,
        )
        return resp

    def extraction_version(self) -> ExtractionVersion:
        path = FACET_EVIDENCE_VERSION_PATH
        resp = self._call("GET", path)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        version = str(body.get("extractionVersion") or "")
        if not version:
            raise UpstreamError(SERVICE, f"{path} sem extractionVersion", resp.status_code)
        return ExtractionVersion(
            extraction_version=version,
            rubric_digest=str(body.get("rubricDigest") or ""),
            model_version=str(body.get("modelVersion") or ""),
        )

    def extract(self, body: dict) -> dict:
        """Extrai a evidência por faceta de uma conversa. O corpo é a entrada do People, sem mudança."""
        path = FACET_EVIDENCE_PATH
        resp = self._call("POST", path, json=body)
        if resp.status_code == 200:
            return _json(resp, path)
        code = _error_code(resp)
        if resp.status_code == 409 and code == "extraction_version_mismatch":
            raise ExtractionVersionMismatchError(SERVICE, str(body.get("extractionVersion") or ""))
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), resp.status_code)

    def score_version(self) -> str:
        """Versão do modelo de nota em sombra (`docs/contracts/facet-score-internal.md` da ia-aurora)."""
        path = FACET_SCORE_VERSION_PATH
        resp = self._call("GET", path)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        version = str(_json(resp, path).get("scoreVersion") or "")
        if not version:
            raise UpstreamError(SERVICE, f"{path} sem scoreVersion", resp.status_code)
        return version

    def score(self, body: dict) -> dict:
        """Nota de uma conversa a partir das linhas ativas da evidência (só hashes e offsets)."""
        path = FACET_SCORE_PATH
        resp = self._call("POST", path, json=body)
        if resp.status_code == 200:
            return _json(resp, path)
        code = _error_code(resp)
        if resp.status_code == 409 and code == "score_version_mismatch":
            raise ExtractionVersionMismatchError(SERVICE, str(body.get("scoreVersion") or ""))
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), resp.status_code)

    def rubric_score_version(self, stage: int = 1, result_model: str = "b") -> RubricScorerVersion:
        """Versão do avaliador de rubrica (`docs/contracts/facet-rubric-score-internal.md` da ia-aurora).

        Etapas 2 e 3 (`facet-rubric-score-stages.md` §3.2): a versão inclui a etapa, pedida com `?stage=`. A etapa 1
        chama a rota sem parâmetro, como sempre. Modelo E em sombra (`CONTRATO-MODELOS-EFG.md` §1.3): `?resultModel=e`;
        o B chama sem o parâmetro."""
        path = FACET_RUBRIC_SCORE_VERSION_PATH
        params: dict[str, str | int] = {"stage": int(stage)} if stage != 1 else {}
        if result_model != "b":
            params["resultModel"] = result_model
        resp = self._call("GET", path, params=params) if params else self._call("GET", path)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        version = str(body.get("rubricScoreVersion") or "")
        if not version:
            raise UpstreamError(SERVICE, f"{path} sem rubricScoreVersion", resp.status_code)
        return RubricScorerVersion(
            rubric_score_version=version,
            scorer=str(body.get("scorer") or ""),
            variant=str(body.get("variant") or ""),
            model=str(body.get("model") or ""),
            rubric_digest=str(body.get("rubricDigest") or ""),
        )

    def rubric_score(self, body: dict) -> dict:
        """Nota de um lote de facetas (`facetIds`, até 8) de uma conversa. Erro numa faceta volta como linha
        `estado: erro` (HTTP 200); 409 `rubric_score_version_mismatch` vale para a execução inteira."""
        path = FACET_RUBRIC_SCORE_PATH
        if self._rubric_invoker is not None:
            status, saida = self._rubric_invoker(body)
            code = str(saida.get("code") or "")
        else:
            resp = self._call("POST", path, json=body)
            status, code = resp.status_code, ""
            if status == 200:
                return _json(resp, path)
            code = _error_code(resp)
            saida = {}
        if status == 200:
            return saida
        if status == 409 and code == "rubric_score_version_mismatch":
            raise ExtractionVersionMismatchError(SERVICE, str(body.get("rubricScoreVersion") or ""))
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), status)

    def manager_reading_version(self) -> str:
        """Versão da leitura da conversa do gestor (muda com prompt, modelo ou rubrica)."""
        path = MANAGER_READING_VERSION_PATH
        resp = self._call("GET", path)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        version = str(_json(resp, path).get("readingVersion") or "")
        if not version:
            raise UpstreamError(SERVICE, f"{path} sem readingVersion", resp.status_code)
        return version

    def manager_reading(self, body: dict) -> dict:
        """Leitura de uma conversa de gestor (`ManagerReadingInput` → `ManagerReadingOutput`). Pela Lambda de worker
        (evento `ia.manager.reading`) quando configurada, senão pela rota HTTP."""
        path = MANAGER_READING_PATH
        if self._manager_reading_invoker is not None:
            status, saida = self._manager_reading_invoker(body)
            code = str(saida.get("code") or "")
        else:
            resp = self._call("POST", path, json=body)
            status = resp.status_code
            if status == 200:
                return _json(resp, path)
            code, saida = _error_code(resp), {}
        if status == 200:
            return saida
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), status)

    def result_analysis_prompt_versions(self) -> dict[str, str] | None:
        """Versão atual do prompt da análise, por visão (`{visão: versão}`). None = rota ainda não publicada
        (404/405/501). Aceita `{ view, promptVersion }` (hoje, só `por_pessoa`; sem `view` vale `por_pessoa`) e, se a
        IA passar a informar uma por visão, `promptVersions: {visão: versão}`."""
        path = RESULT_ANALYSIS_VERSION_PATH
        resp = self._call("GET", path)
        if resp.status_code in _VERSION_UNAVAILABLE_STATUSES:
            return None
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        versoes: dict[str, str] = {}
        por_visao = body.get("promptVersions")
        if isinstance(por_visao, dict):
            versoes.update({str(k): str(v) for k, v in por_visao.items() if isinstance(v, str) and v.strip()})
        unica = body.get("promptVersion")
        if isinstance(unica, str) and unica.strip():
            versoes[str(body.get("view") or "por_pessoa")] = unica.strip()
        if not versoes:
            raise UpstreamError(SERVICE, f"{path} sem promptVersion", resp.status_code)
        return versoes

    def result_analysis(self, body: dict) -> dict:
        """Análise da Aurora por pessoa (`AnalysisInput` → `ResultAnalysis`, status `ready` ou `failed`). Pela Lambda
        de worker (evento `ia.result.analysis`) quando configurada, senão pela rota HTTP (corte em 24 s)."""
        path = RESULT_ANALYSIS_PATH
        if self._result_analysis_invoker is not None:
            status, saida = self._result_analysis_invoker(body)
            code = str(saida.get("code") or "")
        else:
            resp = self._call("POST", path, json=body)
            status = resp.status_code
            if status == 200:
                return _json(resp, path)
            code, saida = _error_code(resp), {}
        if status == 200:
            return saida
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), status)

    # ---------------------------------------------------------------- hard skill por faixa (pacote HARD)

    def _post_ou_invocar(self, path: str, invoker: Callable[[dict], tuple[int, dict]] | None, body: dict) -> dict:
        """Pela Lambda de worker quando configurada (sem o corte de 24 s da rota HTTP), senão pela rota HTTP."""
        if invoker is not None:
            status, saida = invoker(body)
            code = str(saida.get("code") or "")
        else:
            resp = self._call("POST", path, json=body)
            status = resp.status_code
            if status == 200:
                return _json(resp, path)
            code, saida = _error_code(resp), {}
        if status == 200:
            return saida
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), status)

    def hard_skill_reference_version(self) -> HardSkillReferenceVersion:
        path = HARD_SKILL_REFERENCE_VERSION_PATH
        resp = self._call("GET", path)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        version = str(body.get("referenceVersion") or "")
        if not version:
            raise UpstreamError(SERVICE, f"{path} sem referenceVersion", resp.status_code)
        return HardSkillReferenceVersion(version, model=str(body.get("model") or ""),
                                         web_search=bool(body.get("webSearch")))

    def hard_skill_reference(self, body: dict) -> dict:
        """Tempo 1: referência de uma hard skill (`HardSkillReferenceInput` → `HardSkillReference`)."""
        return self._post_ou_invocar(HARD_SKILL_REFERENCE_PATH, self._hard_skill_reference_invoker, body)

    def hard_skill_band_version(self) -> HardSkillBandVersion:
        path = HARD_SKILL_BAND_VERSION_PATH
        resp = self._call("GET", path)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        version = str(body.get("bandVersion") or "")
        if not version:
            raise UpstreamError(SERVICE, f"{path} sem bandVersion", resp.status_code)
        return HardSkillBandVersion(version, model=str(body.get("model") or ""))

    def hard_skill_band(self, body: dict) -> dict:
        """Tempo 2: faixa de uma pessoa × hard skill (`HardSkillBandInput` → `HardSkillBand`)."""
        return self._post_ou_invocar(HARD_SKILL_BAND_PATH, self._hard_skill_band_invoker, body)

    # ---------------------------------------------------------------- extração de indicadores

    def facet_indicators_version(self, stage: int = 1) -> str:
        """`indicatorVersion` da etapa (`GET .../facet-indicators/version?stage=`)."""
        path = FACET_INDICATORS_VERSION_PATH
        resp = self._call("GET", path, params={"stage": int(stage)})
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        version = str(_json(resp, path).get("indicatorVersion") or "")
        if not version:
            raise UpstreamError(SERVICE, f"{path} sem indicatorVersion", resp.status_code)
        return version

    def facet_indicators(self, body: dict) -> dict:
        """Graus dos indicadores de um lote de facetas (`facetIds`) de uma conversa. Pela Lambda de worker (evento
        `ia.facet.indicators`) quando configurada, senão pela rota HTTP. 409 `indicator_version_mismatch` vale para a
        execução inteira; 502 `extraction_failed` (todas as facetas do lote falharam) sobe como `UpstreamError`."""
        path = FACET_INDICATORS_PATH
        if self._facet_indicators_invoker is not None:
            status, saida = self._facet_indicators_invoker(body)
            code = str(saida.get("code") or "")
        else:
            resp = self._call("POST", path, json=body)
            status = resp.status_code
            if status == 200:
                return _json(resp, path)
            code, saida = _error_code(resp), {}
        if status == 200:
            return saida
        if status == 409 and code == "indicator_version_mismatch":
            raise ExtractionVersionMismatchError(SERVICE, str(body.get("indicatorVersion") or ""))
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), status)

    # ---------------------------------------------------------------- conhecimento observado da hard skill

    def hard_skill_knowledge_version(self) -> HardSkillKnowledgeVersion:
        """`knowledgeVersion` do conhecimento observado da hard skill (`GET .../hard-skill-knowledge/version`)."""
        path = HARD_SKILL_KNOWLEDGE_VERSION_PATH
        resp = self._call("GET", path)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        body = _json(resp, path)
        version = str(body.get("knowledgeVersion") or "")
        if not version:
            raise UpstreamError(SERVICE, f"{path} sem knowledgeVersion", resp.status_code)
        return HardSkillKnowledgeVersion(version, model=str(body.get("model") or ""))

    def hard_skill_knowledge(self, body: dict) -> dict:
        """Conhecimento observado de um lote de hard skills (`competencyIds`, até 8) de uma conversa. Pela Lambda de
        worker (evento `ia.hard_skill.knowledge`) quando configurada, senão pela rota HTTP. 409 (versão que não bate)
        vale para a execução inteira."""
        path = HARD_SKILL_KNOWLEDGE_PATH
        if self._hard_skill_knowledge_invoker is not None:
            status, saida = self._hard_skill_knowledge_invoker(body)
            code = str(saida.get("code") or "")
        else:
            resp = self._call("POST", path, json=body)
            status = resp.status_code
            if status == 200:
                return _json(resp, path)
            code, saida = _error_code(resp), {}
        if status == 200:
            return saida
        if status == 409:
            raise ExtractionVersionMismatchError(SERVICE, str(body.get("knowledgeVersion") or ""))
        raise UpstreamError(SERVICE, f"{path} recusado {code}".strip(), status)

    def facet_model_h(self, body: dict) -> dict:
        """Um lote do Modelo H (`{cycleId, limit, dryRun, maxCostUsd}`): o worker lista, decide e grava no People. Só
        pela Lambda de worker; a IA não tem rota HTTP para isso."""
        if self._facet_model_h_invoker is None:
            raise ConfigError("o passo modelo_h exige IA_RUBRIC_SCORE_LAMBDA (a IA só atende por invocação)")
        status, saida = self._facet_model_h_invoker(body)
        if status != 200:
            raise UpstreamError(SERVICE, f"facet_model_h recusado {saida.get('code') or ''}".strip(), status)
        # `consumo` na forma que o medidor da esteira soma.
        return {**saida, "consumo": {"tentativas": saida.get("llmCalls"), "tokensEntrada": saida.get("tokensEntrada"),
                                     "tokensSaida": saida.get("tokensSaida")}}

    # ---------------------------------------------------------------- cálculo das notas A, C, D, F e G (sem LLM)

    def facet_scores_calc_version(self) -> str:
        """`calcVersion` do cálculo (`GET .../facet-indicator-score/calculate/version`). 404/405/501 sobem com o status
        (o caso de uso decide)."""
        path = FACET_SCORES_CALC_VERSION_PATH
        resp = self._call("GET", path)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        version = str(_json(resp, path).get("calcVersion") or "")
        if not version:
            raise UpstreamError(SERVICE, f"{path} sem calcVersion", resp.status_code)
        return version

    def calculate_facet_scores(self, body: dict) -> dict:
        """Notas de até 500 linhas (`{calcVersion, rows: [{key, facetId, positionLevel, indicadores}]}`). Não chama LLM
        nem carrega texto."""
        path = FACET_SCORES_CALC_PATH
        resp = self._call("POST", path, json=body)
        if resp.status_code != 200:
            raise UpstreamError(SERVICE, f"{path} recusado {_error_code(resp)}".strip(), resp.status_code)
        return _json(resp, path)
