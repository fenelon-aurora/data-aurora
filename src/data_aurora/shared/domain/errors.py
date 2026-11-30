"""Erros de domínio. Adaptadores traduzem falhas de infraestrutura para estes tipos."""
from __future__ import annotations


class DataAuroraError(Exception):
    """Base dos erros do pacote."""


class ConfigError(DataAuroraError):
    """Configuração obrigatória ausente ou inválida."""


class UpstreamError(DataAuroraError):
    """Serviço externo (People, IA, Grant) respondeu com erro ou não respondeu."""

    def __init__(self, service: str, message: str, status: int | None = None) -> None:
        super().__init__(f"{service}: {message}" + (f" (HTTP {status})" if status is not None else ""))
        self.service = service
        self.status = status


class ExtractionVersionMismatchError(DataAuroraError):
    """A IA recusou a extração porque a `extractionVersion` lida no início da execução ficou velha.

    Não é erro de uma conversa: vale para todas as que faltam, então a execução para na hora.
    Uma nova tentativa lê a versão de novo.
    """

    def __init__(self, service: str, extraction_version: str) -> None:
        super().__init__(f"{service}: extractionVersion {extraction_version} não é mais a atual (HTTP 409)")
        self.service = service
        self.extraction_version = extraction_version
