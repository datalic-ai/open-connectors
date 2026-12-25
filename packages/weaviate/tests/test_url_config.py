"""A plain "url" config key must reach the client factories as host/port.

Symptom that motivated this: a connection created through the engine API
with credentials {"url": "http://localhost:18080"} ignored the url —
the connector fell back to localhost:8080 and connect failed with
"Is Weaviate running and reachable at ...".
"""

import pytest

from datalic_weaviate.connector import _decompose_url_into_config


def test_http_url_becomes_host_and_port():
    config = {"url": "http://localhost:18080"}
    _decompose_url_into_config(config)
    assert config["host"] == "localhost"
    assert config["port"] == 18080


def test_https_url_routes_via_secure_split_endpoint_keys():
    config = {"url": "https://weaviate.example:443"}
    _decompose_url_into_config(config)
    assert config["http_host"] == "weaviate.example"
    assert config["http_secure"] is True
    assert config["grpc_secure"] is True
    assert config["port"] == 443


def test_explicit_host_wins_over_url():
    config = {"url": "http://ignored:1111", "host": "real-host", "port": 2222}
    _decompose_url_into_config(config)
    assert config["host"] == "real-host"
    assert config["port"] == 2222


def test_cluster_url_wins_over_url():
    config = {"url": "http://ignored:1111", "cluster_url": "https://wcd.example"}
    _decompose_url_into_config(config)
    assert "host" not in config


def test_unparseable_url_raises():
    with pytest.raises(ValueError, match="could not parse a hostname"):
        _decompose_url_into_config({"url": "not a url"})
