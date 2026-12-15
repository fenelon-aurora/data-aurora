"""Ciclos com coleta encerrada (frente ESTEIRA; people-aurora `docs/contrato-resultados-v4.md`, subseção ESTEIRA).

O encerramento da coleta é o momento único de geração das notas e textos do ciclo. A esteira descobre os ciclos
encerrados à mão pelo RH com `GET /internal/cycles/collection-closed`, que só existe a partir da frente ESTEIRA.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

# A rota de listagem ainda não publicada no People: a esteira segue só com os ciclos que ela mesma encerrou.
LISTING_ROUTE_UNAVAILABLE = "route_unavailable"
LISTING_DONE = "done"


@dataclass(frozen=True)
class ClosedCollection:
    cycle_id: str
    closed_at: str


@dataclass(frozen=True)
class ClosedCollectionsListing:
    status: str
    cycles: tuple[ClosedCollection, ...] = ()


class ClosedCollectionsPeoplePort(Protocol):
    def list_closed_collections(self, *, closed_since: str | None = None) -> ClosedCollectionsListing: ...
