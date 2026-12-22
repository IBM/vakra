"""MCP_DOMAIN filtering must match whole path segments, not name prefixes.

Regression test for https://github.com/IBM/vakra/issues/78: selecting
``world`` also exposed every ``world_development_indicators`` endpoint, and
``movie`` exposed ``movie_3``, ``movie_platform``, ``movielens`` and
``movies_4``.
"""
import pytest

pytest.importorskip("mcp")

from environment.m3.rest.mcp_server import FastAPIMCPServer
from environment.retrievers.capability_4_mcp_server import Capability4CombinedMCPServer

DOMAINS = [
    "world", "world_development_indicators",
    "movie", "movie_3", "movie_platform", "movielens", "movies_4",
    "hockey",
]


def _spec():
    paths = {}
    for d in DOMAINS:
        for i in range(2):
            paths[f"/v1/{d}/op_{i}"] = {
                "get": {"operationId": f"{d}_op_{i}", "summary": f"{d} op {i}"}
            }
    paths["/metrics"] = {"get": {"operationId": "metrics", "summary": "metrics"}}
    return {"paths": paths}


def _m3_paths(domains):
    tools = FastAPIMCPServer(domains=domains).convert_openapi_to_mcp_tools(_spec())
    return {t._metadata["path"] for t in tools}


def _cap4_paths(domains):
    server = Capability4CombinedMCPServer(m3_domains=domains)
    tools = server._m3_rest_tools_from_spec(_spec())
    return {t._metadata["path"] for t in tools}


@pytest.mark.parametrize("list_paths", [_m3_paths, _cap4_paths], ids=["m3_rest", "capability_4"])
@pytest.mark.parametrize("domain", DOMAINS)
def test_domain_exposes_only_its_own_endpoints(list_paths, domain):
    assert list_paths([domain]) == {f"/v1/{domain}/op_0", f"/v1/{domain}/op_1"}


@pytest.mark.parametrize("list_paths", [_m3_paths, _cap4_paths], ids=["m3_rest", "capability_4"])
def test_multiple_domains_are_unioned(list_paths):
    assert list_paths(["world", "hockey"]) == {
        "/v1/world/op_0", "/v1/world/op_1", "/v1/hockey/op_0", "/v1/hockey/op_1",
    }


@pytest.mark.parametrize("list_paths", [_m3_paths, _cap4_paths], ids=["m3_rest", "capability_4"])
def test_no_domain_filter_exposes_everything(list_paths):
    assert len(list_paths(None)) == 2 * len(DOMAINS) + 1
