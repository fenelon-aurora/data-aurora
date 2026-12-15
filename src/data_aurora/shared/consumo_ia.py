"""Consumo de modelo informado pela IA, somado por passo da esteira (item D-07 do plano de resultados v4).

A IA devolve `consumo` (`tentativas`, `tokensEntrada`, `tokensSaida`) em algumas respostas: no topo, na leitura da
conversa do gestor; em cada linha (`rows[].consumo`), no avaliador de rubrica. A extração de evidência e a Análise da
Aurora não devolvem consumo (a análise só registra `llm_consumo` no log da própria IA). Este medidor envolve o
adaptador da IA no `container.py`, sem mudar os casos de uso: cada método público chamado passa a resposta por
`_somar`. A esteira lê o total de cada passo com `medir()`. Quando nenhuma resposta do passo trouxe consumo, o passo
fica com `informado=False` e o custo do resumo continua sendo a estimativa por chamada de cada caso de uso.

Só contadores; nunca guarda corpo de resposta.
"""
from __future__ import annotations

import inspect
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass


@dataclass
class ConsumoIA:
    respostas: int = 0
    respostas_com_consumo: int = 0
    tentativas: int = 0
    tokens_entrada: int = 0
    tokens_saida: int = 0

    @property
    def informado(self) -> bool:
        return self.respostas_com_consumo > 0

    def json(self) -> dict:
        return {
            "informado": self.informado,
            "respostas": self.respostas,
            "respostas_com_consumo": self.respostas_com_consumo,
            "tentativas": self.tentativas,
            "tokens_entrada": self.tokens_entrada,
            "tokens_saida": self.tokens_saida,
        }


def _inteiro(valor: object) -> int:
    return valor if isinstance(valor, int) and not isinstance(valor, bool) and valor > 0 else 0


def consumo_da_resposta(resposta: object) -> tuple[int, int, int] | None:
    """(tentativas, tokens de entrada, tokens de saída) de uma resposta da IA, ou None se ela não informa."""
    if not isinstance(resposta, dict):
        return None
    blocos = [resposta.get("consumo")]
    if not isinstance(blocos[0], dict):
        linhas = resposta.get("rows")
        blocos = [r.get("consumo") for r in linhas if isinstance(r, dict)] if isinstance(linhas, list) else []
    blocos = [b for b in blocos if isinstance(b, dict)]
    if not blocos:
        return None
    return (sum(_inteiro(b.get("tentativas")) for b in blocos),
            sum(_inteiro(b.get("tokensEntrada")) for b in blocos),
            sum(_inteiro(b.get("tokensSaida")) for b in blocos))


class MedidorConsumoIA:
    """Envolve o adaptador da IA: repassa tudo e soma o consumo das respostas dos métodos públicos."""

    def __init__(self, alvo: object) -> None:
        self._alvo = alvo
        self._trava = threading.Lock()
        self._total = ConsumoIA()

    def __getattr__(self, nome: str):
        atributo = getattr(self._alvo, nome)
        # Só métodos públicos: atributos internos (invocadores, configuração) passam como estão.
        if nome.startswith("_") or not inspect.ismethod(atributo):
            return atributo

        def chamada(*args, **kwargs):
            resposta = atributo(*args, **kwargs)
            self._somar(resposta)
            return resposta

        return chamada

    def _somar(self, resposta: object) -> None:
        consumo = consumo_da_resposta(resposta)
        with self._trava:
            if isinstance(resposta, dict):
                self._total.respostas += 1
            if consumo is not None:
                self._total.respostas_com_consumo += 1
                self._total.tentativas += consumo[0]
                self._total.tokens_entrada += consumo[1]
                self._total.tokens_saida += consumo[2]

    def total(self) -> ConsumoIA:
        with self._trava:
            return ConsumoIA(**self._total.__dict__)

    @contextmanager
    def medir(self) -> Iterator[ConsumoIA]:
        """Consumo somado dentro do bloco (o objeto devolvido é preenchido ao sair)."""
        inicio = self.total()
        parcial = ConsumoIA()
        try:
            yield parcial
        finally:
            fim = self.total()
            for campo in parcial.__dict__:
                setattr(parcial, campo, getattr(fim, campo) - getattr(inicio, campo))
