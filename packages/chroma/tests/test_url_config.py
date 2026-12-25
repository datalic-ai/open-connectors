"""A plain "url" config key must reach chromadb.HttpClient as host/port.

Symptom that motivated this: a connection created through the engine API
with credentials {"url": "http://localhost:18000"} ignored the url —
the connector fell back to localhost:8000 and connect failed with
"Could not connect to a Chroma server".
"""

import pytest

from datalic_chroma.connector import _decompose_url_into_config


def test_http_url_becomes_host_and_port():
    config = {"url": "http://localhost:18000"}
    _decompose_url_into_config(config)
    assert config["host"] == "localhost"
    assert config["port"] == 18000


def test_https_url_sets_ssl():
    config = {"url": "https://chroma.example:8443"}
    _decompose_url_into_config(config)
    assert config["host"] == "chroma.example"
    assert config["port"] == 8443
    assert config["ssl"] is True


def test_explicit_host_wins_over_url():
    config = {"url": "http://ignored:1111", "host": "real-host", "port": 2222}
    _decompose_url_into_config(config)
    assert config["host"] == "real-host"
    assert config["port"] == 2222


def test_unparseable_url_raises():
    with pytest.raises(ValueError, match="could not parse a hostname"):
        _decompose_url_into_config({"url": "not a url"})
