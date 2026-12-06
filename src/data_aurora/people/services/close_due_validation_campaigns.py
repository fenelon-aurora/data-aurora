"""Caso de uso: encerra as campanhas de validação do gestor com prazo vencido.

Quem decide o que está vencido é o People: este caso de uso só aciona a operação idempotente
do People no horário e registra o resultado. Rodar duas vezes não encerra nada a mais.
Até o prazo o gestor pode ajustar as respostas; o RH pode encerrar antes ou reabrir com prazo novo.
"""
from __future__ import annotations

from data_aurora.people.domain.entities import CloseDueCampaignsResult
from data_aurora.people.domain.ports import PeoplePort
from data_aurora.shared.logging import etapa, get_logger, log_event

logger = get_logger(__name__)


class CloseDueValidationCampaigns:
    def __init__(self, people: PeoplePort) -> None:
        self._people = people

    def execute(self, *, dry_run: bool = False) -> CloseDueCampaignsResult:
        with etapa(logger, "close_due_validation_campaigns", dry_run=dry_run) as fim:
            result = self._people.close_due_validation_campaigns(dry_run=dry_run)
            for campaign_id in result.closed_campaign_ids:
                log_event(logger, "close_due_validation_campaigns.campanha", campanha_id=campaign_id,
                          acao="listada (dry_run)" if result.dry_run else "encerrada")
            fim.update(encerradas=result.closed, ignoradas=result.skipped, dry_run_servidor=result.dry_run)
            return result
