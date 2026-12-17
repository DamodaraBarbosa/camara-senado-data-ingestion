"""`orgaos/codigo_situacao` e `orgaos/situacoes_orgao` anexavam a lista inteira.

Com `append` no lugar de `extend`, o arquivo NDJSON saia com uma unica linha
contendo um array JSON, que o SerDe do Glue distribui nas colunas por posicao.
Mesmo defeito ja corrigido em `grupos/membros`.
"""
import pytest

from extractors.camara.orgaos import codigo_situacao as codigo_module
from extractors.camara.orgaos import situacoes_orgao as situacoes_module


def _fake_gather(aligned):
    async def _gather(coros, *, label, deadline=None):
        for coro in coros:
            coro.close()
        return aligned, 1.0, []
    return _gather


CASES = [
    (codigo_module, codigo_module.AsyncCodigoSituacaoOrgaoExtractor),
    (situacoes_module, situacoes_module.SituacoesOrgaoExtractor),
]


@pytest.mark.parametrize("module, extractor", CASES)
async def test_each_item_is_its_own_record(module, extractor, mock_client, monkeypatch):
    items = [{"cod": "1", "nome": "A"}, {"cod": "2", "nome": "B"}]
    monkeypatch.setattr(module, "gather_aligned", _fake_gather([{"dados": items}]))

    assert await extractor(mock_client).extract() == items


@pytest.mark.parametrize("module, extractor", CASES)
async def test_empty_response_adds_no_line(module, extractor, mock_client, monkeypatch):
    monkeypatch.setattr(module, "gather_aligned", _fake_gather([{"dados": []}]))

    assert await extractor(mock_client).extract() == []
