"""Caso de uso: quais ciclos a esteira de geração deve rodar depois do encerramento das coletas (frente ESTEIRA).

O encerramento da coleta é o momento único de geração. A coleta fecha de dois jeitos:

- pelo agendador (`people_close_expired_collections`), que recebe do People os ids que acabou de encerrar;
- pelo RH na tela, que não avisa ninguém: a esteira descobre esses ciclos em `GET /internal/cycles/collection-closed`
  com `closed_since` (os encerrados nos últimos `days` dias).

Os dois conjuntos se juntam, sem repetição, na ordem do encerramento. Repetir um ciclo já gerado só custa leitura (cada
passo da esteira pergunta ao People os próprios pendentes), e repetir por alguns dias é o que conclui um ciclo que não
coube no teto de custo de uma execução. Rota de listagem ainda não publicada (404/405/501) ou erro dela: aviso no log
e segue com os ids encerrados agora. Só a chave recusada (401/403) derruba a execução.
"""
from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from data_aurora.people.domain.closed_collections import (
    LISTING_DONE,
    ClosedCollectionsListing,
    ClosedCollectionsPeoplePort,
)
from data_aurora.shared.domain.errors import UpstreamError
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)

DEFAULT_DAYS = 7
MAX_DAYS = 60
LISTING_FAILED = "failed"
_AUTH_STATUSES = (401, 403)


@dataclass(frozen=True)
class CyclesToGenerateResult:
    cycle_ids: tuple[str, ...]
    just_closed: int
    listed: int
    listing_status: str

    def json(self) -> dict:
        return {"cycle_ids": list(self.cycle_ids), "just_closed": self.just_closed, "listed": self.listed,
                "listing_status": self.listing_status}


class CyclesToGenerate:
    def __init__(self, people: ClosedCollectionsPeoplePort) -> None:
        self._people = people

    def execute(
        self, *, just_closed: Iterable[str] = (), days: int = DEFAULT_DAYS, now: datetime | None = None
    ) -> CyclesToGenerateResult:
        if not 0 <= int(days) <= MAX_DAYS:
            raise ValueError(f"dias deve estar entre 0 e {MAX_DAYS}")
        agora = now or datetime.now(UTC)
        recem = [str(c).strip() for c in just_closed if str(c).strip()]
        with etapa(logger, "cycles_to_generate", encerrados_agora=len(recem), dias=days) as fim:
            listagem = self._listar(agora, int(days))
            ids: list[str] = []
            for cycle_id in [c.cycle_id for c in listagem.cycles] + recem:
                if cycle_id not in ids:
                    ids.append(cycle_id)
            fim.update(listagem=listagem.status, listados=len(listagem.cycles), ciclos=len(ids))
            return CyclesToGenerateResult(tuple(ids), len(recem), len(listagem.cycles), listagem.status)

    def _listar(self, agora: datetime, days: int) -> ClosedCollectionsListing:
        if days == 0:
            # Só os encerrados agora (ex.: execução que não quer varrer encerramentos à mão).
            return ClosedCollectionsListing(LISTING_DONE)
        desde = (agora - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
        try:
            listagem = self._people.list_closed_collections(closed_since=desde)
        except UpstreamError as exc:
            if exc.status in _AUTH_STATUSES:
                raise
            log_event(logger, "cycles_to_generate.listagem", logging.WARNING, situacao=LISTING_FAILED,
                      status=exc.status, erro=type(exc).__name__)
            return ClosedCollectionsListing(LISTING_FAILED)
        if listagem.status != LISTING_DONE:
            log_event(logger, "cycles_to_generate.listagem", logging.WARNING, situacao=listagem.status)
        return listagem
