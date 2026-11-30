import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
import sys

import pytest

from benchmark import mcp_client


def test_resolve_http_url(monkeypatch):
    monkeypatch.setenv('VAKRA_CAP4_URL', 'https://example.org')
    cfg = mcp_client.MCPConnectionConfig(mode='http', server_url='${VAKRA_CAP4_URL}/mcp/{domain}')
    assert mcp_client.resolve_http_url(cfg, 'world') == 'https://example.org/mcp/world'
    assert mcp_client.resolve_http_url(cfg, 'a/b') == 'https://example.org/mcp/a%2Fb'
    monkeypatch.delenv('VAKRA_CAP4_URL')
    with pytest.raises(ValueError, match='VAKRA_CAPn_URL'):
        mcp_client.resolve_http_url(cfg, 'world')
    with pytest.raises(ValueError, match='domain'):
        mcp_client.resolve_http_url(mcp_client.MCPConnectionConfig(server_url='https://example.org'), '')
    with pytest.raises(ValueError, match='absolute HTTP'):
        mcp_client.resolve_http_url(mcp_client.MCPConnectionConfig(server_url='file:///invalid'), 'world')


@pytest.mark.parametrize('modern', [False, True])
@pytest.mark.parametrize('stream_count', [2, 3])
def test_streamable_http_session(monkeypatch, modern, stream_count):
    import mcp.client.streamable_http as transport
    events = []
    @asynccontextmanager
    async def client(**kwargs):
        assert kwargs['headers'] == {'X-MCP-Domain': 'world'}
        yield 'client'
    @asynccontextmanager
    async def connection(url, **kwargs):
        assert url == 'https://example.org/mcp/world'
        if modern:
            assert kwargs['http_client'] == 'client'
        else:
            assert kwargs['headers'] == {'X-MCP-Domain': 'world'}
        events.append('open')
        try:
            yield ('read', 'write') if stream_count == 2 else ('read', 'write', lambda: None)
        finally:
            events.append('close')
    class Session:
        def __init__(self, *args): assert args == ('read', 'write')
        async def __aenter__(self): return self
        async def __aexit__(self, *args): events.append('session-close')
        async def initialize(self): events.append('initialize')
    if modern:
        monkeypatch.delattr(transport, 'streamablehttp_client', raising=False)
        monkeypatch.setattr(transport, 'streamable_http_client', connection, raising=False)
        monkeypatch.setitem(sys.modules, 'httpx2', SimpleNamespace(AsyncClient=client))
    else:
        monkeypatch.setattr(transport, 'streamablehttp_client', connection, raising=False)
    monkeypatch.setattr(mcp_client, 'ClientSession', Session)
    async def run():
        cfg = mcp_client.MCPConnectionConfig(mode='http', server_url='https://example.org/mcp/{domain}')
        with pytest.raises(RuntimeError, match='test failure'):
            async with mcp_client.create_client_and_connect(cfg, 'world'):
                raise RuntimeError('test failure')
    asyncio.run(run())
    assert events == ['open', 'initialize', 'session-close', 'close']
