"""Caso de uso: nota por faceta do avaliador de rubrica (LLM) das conversas pendentes (ia-aurora
`docs/plan-nota-faceta-avaliador-rubrica.md`, Etapa 4; contrato `docs/contracts/facet-rubric-score-internal.md`).

1. lê a versão do avaliador na IA;
2. lista no People as conversas sem nota, com nota de outra versão ou entrada, ou com facetas em erro;
3. por conversa: entrada no People → IA em lotes de até 8 facetas → uma gravação no People.

Só facetas (`kind: facet`): os itens `kind: hard` da entrada são ignorados aqui; o conhecimento observado da hard
skill é o passo próprio `conhecimento_hard` (`generate_hard_skill_knowledge.py`).

Regras de gravação do People:
- versão ou entrada diferentes da gravada: o PUT substitui todas as linhas, então os lotes da IA são juntados e a
  conversa vai inteira num PUT só;
- mesma versão e entrada (motivo `erro`): o PUT só grava as facetas sem linha ou em erro, e a IA só é chamada para as
  facetas que o People mandou repetir.

Um lote que falha na chamada vira linhas `estado: erro` das suas facetas (o People as devolve como pendentes `erro` na
próxima execução); se todos os lotes da conversa falharem, nada é gravado. 409 `input_changed` ou `not_eligible`:
pula a conversa, que volta na próxima execução.

Custo: cada chamada ao LLM custa cerca de US$ 0,05. Quando a soma estimada da execução passa do teto, nenhuma
conversa nova é começada (a que está em curso termina). Param a execução a versão que mudou no meio (409), a chave
recusada e o caso em que todas as conversas falharam. Nunca registra texto: só ids, contagens e custo.

Etapas (ia-aurora `docs/contracts/facet-rubric-score-stages.md` §3): `stage` 1 (padrão) é o comportamento acima, sem
nenhum parâmetro novo nas chamadas. Com 2 (+ conversa do gestor) ou 3 (+ validação do gestor): versão, pendentes e
entrada levam `stage`; as facetas a avaliar são as de `facetIds` da entrada (só as com insumo novo); o corpo da IA e o
PUT levam `stage`. 409 `not_eligible` na entrada é "nada a fazer nesta etapa": conta como ignorada, sem falhar.

Modelo E em sombra (`CONTRATO-MODELOS-EFG.md` §1.5): a mesma instância com `result_model="e"`. Versão
(`?resultModel=e`), pendentes e entrada (`resultModel=e` na consulta) e os corpos da IA e do PUT (`resultModel: "e"`)
levam o modelo; com `b` (padrão) nenhuma chamada muda. Só no E: rota ausente na IA ou no People (404/405/501), ou IA
que devolve para o E a mesma versão do B (ainda não conhece o modelo), é passo sem trabalho, com aviso; entrada que
não volta com `resultModel: "e"` (People que ainda não conhece o modelo) é ignorada sem chamar a IA, para nada ser
gravado na linha do B. 409 `not_eligible` (pessoa sem nível de cargo) conta como ignorada.
"""
from __future__ import annotations

import logging

from data_aurora.people.domain.entities import (
    RUBRIC_STAGES,
    FacetEvidenceInput,
    GenerateFacetRubricScoreResult,
    PendingRubricConversation,
)
from data_aurora.people.domain.ports import FacetRubricPeoplePort, FacetRubricScorerPort
from data_aurora.shared.domain.entities import RubricScorerVersion
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

MAX_LIMIT = 500
DEFAULT_LIMIT = 20
DEFAULT_MAX_COST_USD = 10.0
# Medido na Etapa 1 do plano: cerca de US$ 0,048 por faceta com exemplos.
COST_PER_LLM_CALL_USD = 0.05
# A IA recusa mais que isso por chamada (400 `too_many_facets`): a Lambda tem 30 s.
BATCH_SIZE = 8
HARD_SKILL_PREFIX = "hard_conhecimento:"
# Estados em que a IA não chamou o LLM (nada a contar se a linha vier sem `consumo`).
_SEM_CHAMADA = ("nao_avaliada", "sem_rubrica")
_AUTH_STATUSES = (401, 403)
_BUCKETS = ("created", "replaced", "merged", "unchanged", "conflict", "skipped", "error")
RESULT_MODEL_B = "b"
RESULT_MODEL_E = "e"
RESULT_MODELS_RUBRIC = (RESULT_MODEL_B, RESULT_MODEL_E)
# Rota ainda não publicada (Modelo E em sombra): passo sem trabalho, com aviso.
_ROUTE_UNAVAILABLE_STATUSES = (404, 405, 501)


def _facets_of(body: dict) -> list[str]:
    """Facetas de `items` (kind `facet`) e hard skills (kind `hard`, como `hard_conhecimento:<competencyId>`),
    na ordem e sem repetição. A IA avalia as duas: a faceta pela rubrica, a hard skill como conhecimento observado."""
    seen: dict[str, None] = {}
    for item in body.get("items") or []:
        if not isinstance(item, dict):
            continue
        if item.get("kind") == "facet":
            facet_id = str(item.get("facetId") or "")
            if facet_id and not facet_id.startswith(HARD_SKILL_PREFIX):
                seen.setdefault(facet_id, None)
        elif item.get("kind") == "hard" and item.get("competencyId"):
            seen.setdefault(f"{HARD_SKILL_PREFIX}{item['competencyId']}", None)
    return list(seen)


def _rubric_facets_of(body: dict) -> list[str]:
    """Só as facetas (`kind: facet`) da entrada: a hard skill (`kind: hard`) tem passo próprio (`conhecimento_hard`,
    `generate_hard_skill_knowledge`) e nunca sai daqui como `hard_conhecimento:*`."""
    return [f for f in _facets_of(body) if not f.startswith(HARD_SKILL_PREFIX)]


def _llm_calls(row: dict) -> int:
    consumo = row.get("consumo")
    if isinstance(consumo, dict) and isinstance(consumo.get("tentativas"), int):
        return max(0, consumo["tentativas"])
    return 0 if row.get("estado") in _SEM_CHAMADA else 1


def _error_row(facet_id: str, motivo: str) -> dict:
    return {"facetId": facet_id, "estado": "erro", "motivoErro": motivo}


def _stage_facets_of(body: dict) -> list[str]:
    """Etapas 2 e 3: as facetas de `facetIds` da entrada (o People só manda as que têm insumo novo)."""
    seen: dict[str, None] = {}
    for facet_id in body.get("facetIds") or []:
        if facet_id:
            seen.setdefault(str(facet_id), None)
    return list(seen)


def _tag(stage: int) -> dict:
    """Campo `etapa` no log da conversa, só nas etapas 2 e 3 (a etapa 1 registra como antes)."""
    return {"etapa": stage} if stage != 1 else {}


def _stage_counts(rows: list[dict], stage: int) -> dict:
    """Contagens das linhas das etapas 2 e 3 para o log (só contagens, nunca justificativa ou trecho)."""
    if stage == 1:
        return {}
    return {
        "sem_insumo": sum(1 for r in rows if r.get("estado") == "sem_insumo"),
        "trava_equipe": sum(1 for r in rows if r.get("travaEquipe") is True),
        "confirma": sum(1 for r in rows if r.get("relacao") == "confirma"),
        "contraria": sum(1 for r in rows if r.get("relacao") == "contraria"),
    }


class GenerateFacetRubricScore:
    def __init__(
        self,
        people: FacetRubricPeoplePort,
        scorer: FacetRubricScorerPort,
        *,
        cost_per_call_usd: float = COST_PER_LLM_CALL_USD,
        batch_size: int = BATCH_SIZE,
        result_model: str = RESULT_MODEL_B,
    ) -> None:
        if not 1 <= batch_size <= BATCH_SIZE:
            raise ValueError(f"lote deve ter entre 1 e {BATCH_SIZE} facetas")
        if result_model not in RESULT_MODELS_RUBRIC:
            raise ValueError(f"modelo deve ser um de {RESULT_MODELS_RUBRIC}")
        self._result_model = result_model
        # Só o E leva o modelo nas chamadas; o B chama exatamente como antes.
        self._por_modelo = {"result_model": result_model} if result_model != RESULT_MODEL_B else {}
        self._corpo_modelo = {"resultModel": result_model} if result_model != RESULT_MODEL_B else {}
        self._log_modelo = {"modelo_nota": result_model} if result_model != RESULT_MODEL_B else {}
        self._people = people
        self._scorer = scorer
        self._cost_per_call = cost_per_call_usd
        self._batch_size = batch_size

    def execute(
        self,
        *,
        cycle_id: str | None = None,
        limit: int = DEFAULT_LIMIT,
        max_cost_usd: float = DEFAULT_MAX_COST_USD,
        dry_run: bool = False,
        stage: int = 1,
    ) -> GenerateFacetRubricScoreResult:
        if int(stage) not in RUBRIC_STAGES:
            raise ValueError(f"etapa deve ser uma de {RUBRIC_STAGES}")
        stage = int(stage)
        if not 1 <= int(limit) <= MAX_LIMIT:
            raise ValueError(f"limite deve estar entre 1 e {MAX_LIMIT}")
        if not float(max_cost_usd) > 0:
            raise ValueError("teto de custo deve ser maior que zero")
        cycle_id = (cycle_id or "").strip() or None
        with etapa(logger, "generate_facet_rubric_score", ciclo_id=cycle_id, limite=limit,
                   teto_custo_usd=max_cost_usd, dry_run=dry_run, etapa=stage, **self._log_modelo) as fim:
            # Etapa 1 chama tudo sem `stage`, exatamente como antes das três etapas.
            por_etapa = {"stage": stage} if stage != 1 else {}
            if self._por_modelo:
                version = self._shadow_version(por_etapa)
                if version is None:
                    fim.update(pendentes=0, situacao="rota_indisponivel")
                    return self._unavailable(stage, dry_run)
            else:
                version = self._scorer.rubric_score_version(**por_etapa)
            log_event(logger, "generate_facet_rubric_score.versao", rubric_score_version=version.rubric_score_version,
                      modelo=version.model, variante=version.variant, etapa=stage, **self._log_modelo)
            try:
                pending = self._people.list_pending_facet_rubric_score(
                    rubric_score_version=version.rubric_score_version, cycle_id=cycle_id, limit=int(limit),
                    **por_etapa, **self._por_modelo,
                )
            except UpstreamError as exc:
                if not self._por_modelo or exc.status not in _ROUTE_UNAVAILABLE_STATUSES:
                    raise
                log_event(logger, "generate_facet_rubric_score.rota_indisponivel", logging.WARNING, servico="people",
                          status=exc.status, etapa=stage, **self._log_modelo)
                fim.update(pendentes=0, situacao="rota_indisponivel")
                return self._unavailable(stage, dry_run)
            listed = tuple(c.conversation_id for c in pending.conversations)
            motivos: dict[str, int] = {}
            for c in pending.conversations:
                motivos[c.motivo] = motivos.get(c.motivo, 0) + 1
            log_event(logger, "generate_facet_rubric_score.pendentes", total=pending.total, listadas=len(listed),
                      motivos=motivos, conversas=listed, etapa=stage, **self._log_modelo)
            if dry_run:
                fim.update(pendentes=pending.total, listadas=len(listed))
                return GenerateFacetRubricScoreResult(version.rubric_score_version, pending.total, listed,
                                                      dry_run=True, stage=stage, result_model=self._result_model)

            buckets: dict[str, list[str]] = {k: [] for k in _BUCKETS}
            with_facet_errors: list[str] = []
            not_reached: list[str] = []
            calls = 0
            for conversation in pending.conversations:
                if calls * self._cost_per_call >= max_cost_usd:
                    not_reached.append(conversation.conversation_id)
                    continue
                outcome, conversation_calls, facet_errors = self._process(conversation, version, stage)
                calls += conversation_calls
                buckets[outcome].append(conversation.conversation_id)
                if facet_errors and outcome in ("created", "replaced", "merged", "unchanged"):
                    with_facet_errors.append(conversation.conversation_id)
            cost = round(calls * self._cost_per_call, 2)
            if not_reached:
                log_event(logger, "generate_facet_rubric_score.teto_custo", logging.WARNING,
                          teto_custo_usd=max_cost_usd, custo_estimado_usd=cost, nao_iniciadas=len(not_reached))
            result = GenerateFacetRubricScoreResult(
                rubric_score_version=version.rubric_score_version, pending_total=pending.total, listed=listed,
                created=tuple(buckets["created"]), replaced=tuple(buckets["replaced"]),
                merged=tuple(buckets["merged"]), unchanged=tuple(buckets["unchanged"]),
                conflicts=tuple(buckets["conflict"]), skipped=tuple(buckets["skipped"]),
                errors=tuple(buckets["error"]), with_facet_errors=tuple(with_facet_errors),
                not_reached=tuple(not_reached), llm_calls=calls, estimated_cost_usd=cost, stage=stage,
                result_model=self._result_model,
            )
            fim.update(pendentes=pending.total, listadas=len(listed), processadas=len(result.processed),
                       sem_mudanca=len(result.unchanged), conflitos=len(result.conflicts),
                       ignoradas=len(result.skipped), erros=len(result.errors),
                       com_facetas_em_erro=len(result.with_facet_errors), nao_iniciadas=len(result.not_reached),
                       chamadas_llm=calls, custo_estimado_usd=cost)
            started = len(listed) - len(not_reached)
            if result.errors and len(result.errors) == started:
                raise UpstreamError("facet_rubric_score", f"todas as {started} conversas falharam")
            return result

    def _shadow_version(self, por_etapa: dict) -> RubricScorerVersion | None:
        """Versão do modelo em sombra na IA. None (sem trabalho, com aviso) quando a rota não existe (404/405/501) ou
        quando a IA devolve para ele a mesma versão do B: a IA ainda não conhece o modelo e avaliaria como o B."""
        try:
            version = self._scorer.rubric_score_version(**por_etapa, **self._por_modelo)
            oficial = self._scorer.rubric_score_version(**por_etapa)
        except UpstreamError as exc:
            if exc.status not in _ROUTE_UNAVAILABLE_STATUSES:
                raise
            log_event(logger, "generate_facet_rubric_score.rota_indisponivel", logging.WARNING, servico="ia",
                      status=exc.status, **self._log_modelo)
            return None
        if version.rubric_score_version == oficial.rubric_score_version:
            log_event(logger, "generate_facet_rubric_score.rota_indisponivel", logging.WARNING, servico="ia",
                      motivo="versao_igual_a_do_b", **self._log_modelo)
            return None
        return version

    def _unavailable(self, stage: int, dry_run: bool) -> GenerateFacetRubricScoreResult:
        return GenerateFacetRubricScoreResult("", 0, dry_run=dry_run, stage=stage, result_model=self._result_model,
                                              route_unavailable=True)

    def _process(
        self, conversation: PendingRubricConversation, version: RubricScorerVersion, stage: int = 1
    ) -> tuple[str, int, int]:
        """Devolve (resultado, chamadas ao LLM estimadas, facetas gravadas em erro)."""
        conversation_id = conversation.conversation_id
        por_etapa = {"stage": stage} if stage != 1 else {}
        calls = 0
        try:
            entrada = self._people.get_facet_rubric_score_input(
                conversation_id, rubric_score_version=version.rubric_score_version, **por_etapa, **self._por_modelo
            )
            if entrada.body is None:
                # Etapas 2 e 3: 409 `not_eligible` = sem insumo novo nesta etapa (nada a fazer). Modelo E: também a
                # pessoa sem nível de cargo.
                log_event(logger, "generate_facet_rubric_score.conversa", logging.WARNING,
                          conversa_id=conversation_id, acao="ignorada", motivo=entrada.reason, **_tag(stage),
                          **self._log_modelo)
                return "skipped", 0, 0
            if self._corpo_modelo and entrada.body.get("resultModel") != self._result_model:
                # People que ainda não conhece o modelo devolve a entrada do B: não chama a IA nem grava.
                log_event(logger, "generate_facet_rubric_score.conversa", logging.WARNING,
                          conversa_id=conversation_id, acao="ignorada", motivo="entrada_sem_result_model",
                          **_tag(stage), **self._log_modelo)
                return "skipped", 0, 0
            facets = self._facets_to_score(conversation, entrada, stage)
            if not facets:
                log_event(logger, "generate_facet_rubric_score.conversa", logging.WARNING,
                          conversa_id=conversation_id, acao="ignorada", motivo="sem_facetas")
                return "skipped", 0, 0
            digest = str(entrada.body.get("rubricInputDigest") or "")
            if not digest:
                raise UpstreamError("people", "entrada sem rubricInputDigest")

            rows: list[dict] = []
            meta: dict = {}
            failed_batches = 0
            batches = [facets[i:i + self._batch_size] for i in range(0, len(facets), self._batch_size)]
            for batch in batches:
                batch_rows, batch_meta, batch_calls = self._score_batch(conversation_id, entrada.body, batch, stage)
                calls += batch_calls
                if batch_meta is None:
                    failed_batches += 1
                else:
                    meta = meta or batch_meta
                rows.extend(batch_rows)
            if failed_batches == len(batches):
                log_event(logger, "generate_facet_rubric_score.conversa", logging.ERROR, conversa_id=conversation_id,
                          acao="erro", motivo="todos_os_lotes_falharam", lotes=len(batches), chamadas_llm=calls)
                return "error", calls, 0

            facet_errors = sum(1 for r in rows if r.get("estado") in ("erro", "erro_validacao"))
            corpo = {
                "conversationId": conversation_id,
                "inputDigest": digest,
                "rubricScoreVersion": str(meta.get("rubricScoreVersion") or version.rubric_score_version),
                "scorer": str(meta.get("scorer") or version.scorer),
                "variant": str(meta.get("variant") or version.variant),
                "model": str(meta.get("model") or version.model),
                "rubricDigest": str(meta.get("rubricDigest") or version.rubric_digest),
                "rows": rows,
                **por_etapa,
                **self._corpo_modelo,
            }
            gravacao = self._people.save_facet_rubric_score(conversation_id, corpo)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "generate_facet_rubric_score.conversa", logging.ERROR, conversa_id=conversation_id,
                      acao="erro", servico=exc.service, status=exc.status, erro=type(exc).__name__,
                      chamadas_llm=calls)
            return "error", calls, 0
        if gravacao.action == "conflict":
            log_event(logger, "generate_facet_rubric_score.conversa", logging.WARNING, conversa_id=conversation_id,
                      acao="conflito", motivo="input_changed", chamadas_llm=calls)
            return "conflict", calls, 0
        if gravacao.action == "not_eligible":
            log_event(logger, "generate_facet_rubric_score.conversa", logging.WARNING, conversa_id=conversation_id,
                      acao="ignorada", motivo="not_eligible", chamadas_llm=calls)
            return "skipped", calls, 0
        log_event(logger, "generate_facet_rubric_score.conversa", conversa_id=conversation_id, acao=gravacao.action,
                  motivo=conversation.motivo, facetas=len(rows), facetas_em_erro=facet_errors,
                  lotes_com_falha=failed_batches, linhas=gravacao.rows, chamadas_llm=calls, **_tag(stage),
                  **_stage_counts(rows, stage), **self._log_modelo)
        return gravacao.action, calls, facet_errors

    @staticmethod
    def _facets_to_score(
        conversation: PendingRubricConversation, entrada: FacetEvidenceInput, stage: int = 1
    ) -> list[str]:
        """Todas as facetas da entrada (etapas 2 e 3: as de `facetIds`, só as com insumo novo), ou só as que o People
        mandou repetir (motivo `erro`)."""
        available = _rubric_facets_of(entrada.body or {}) if stage == 1 else _stage_facets_of(entrada.body or {})
        # Nenhuma etapa manda hard skill para a IA (passo próprio `conhecimento_hard`).
        available = [f for f in available if not f.startswith(HARD_SKILL_PREFIX)]
        if conversation.motivo != "erro" or conversation.facet_ids is None:
            return available
        wanted = set(conversation.facet_ids)
        return [f for f in available if f in wanted]

    def _score_batch(
        self, conversation_id: str, body: dict, batch: list[str], stage: int = 1
    ) -> tuple[list[dict], dict | None, int]:
        """Linhas do lote (uma por faceta pedida), metadados da IA (None se a chamada falhou) e chamadas estimadas.

        Falha da chamada (rede, 5xx, prazo) vira linhas `erro`; corpo recusado (400), versão que mudou (409) e chave
        recusada sobem."""
        try:
            saida = self._scorer.rubric_score({**body, "facetIds": batch, **({"stage": stage} if stage != 1 else {}),
                                               **self._corpo_modelo})
        except UpstreamError as exc:
            # 400 é corpo recusado: não muda tentando de novo, então a conversa inteira vira erro e nada é gravado.
            if exc.status in _AUTH_STATUSES or exc.status == 400:
                raise
            log_event(logger, "generate_facet_rubric_score.lote", logging.ERROR, conversa_id=conversation_id,
                      facetas=len(batch), servico=exc.service, status=exc.status, erro=type(exc).__name__)
            motivo = f"chamada falhou (HTTP {exc.status})" if exc.status else "chamada falhou"
            # Sem resposta não há como saber o que foi gasto: conta o lote inteiro.
            return [_error_row(f, motivo) for f in batch], None, len(batch)
        if str(saida.get("conversationId") or "") != str(conversation_id):
            raise UpstreamError("ia", "resposta de outra conversa")
        by_facet = {
            str(r.get("facetId")): r for r in saida.get("rows") or [] if isinstance(r, dict) and r.get("facetId")
        }
        rows = [by_facet.get(f) or _error_row(f, "sem linha na resposta da IA") for f in batch]
        calls = sum(_llm_calls(by_facet[f]) for f in batch if f in by_facet)
        return rows, saida, calls
