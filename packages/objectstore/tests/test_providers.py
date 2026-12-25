"""Provider config, DuckDB secret SQL and dispatch — no network."""

from __future__ import annotations

import pytest
from datalic_duckdb.scoped.path_scope import PathScopeError

from datalic_objectstore import (
    AzureBlobConnector,
    GCSConnector,
    ObjectStoreConnector,
    S3Connector,
)
from datalic_objectstore.providers import (
    AzureProvider,
    GCSProvider,
    S3Provider,
    configured_roots,
    make_provider,
    scoped_gcsfs_class,
)


def test_unknown_provider_raises():
    with pytest.raises(ValueError, match="unknown object-store provider"):
        make_provider("ftp", {"bucket": "b"})


def test_objectstore_key_needs_provider():
    with pytest.raises(ValueError, match="provider"):
        ObjectStoreConnector({"bucket": "b"})


@pytest.mark.parametrize("alias,cls", [
    ("s3", S3Provider), ("minio", S3Provider), ("r2", S3Provider), ("gcs", GCSProvider),
    ("gs", GCSProvider), ("azure", AzureProvider), ("azureblob", AzureProvider),
])
def test_provider_aliases(alias, cls):
    cfg = {"bucket": "b", "account_name": "a", "sas_token": "sv=x"}
    assert isinstance(make_provider(alias, cfg), cls)


def test_roots_from_bucket_and_prefix():
    roots = configured_roots({"bucket": "lake", "prefix": "/retail/"}, "s3")
    assert [r.url for r in roots] == ["s3://lake/retail/"]
    assert configured_roots({"roots": "gs://g/x"}, "gcs")[0].url == "gs://g/x/"


def test_root_with_wrong_scheme_is_refused():
    with pytest.raises(ValueError, match="scheme"):
        configured_roots({"roots": ["gs://lake/retail/"]}, "s3")


def test_root_needs_bucket():
    with pytest.raises(ValueError, match="bucket"):
        configured_roots({}, "s3")


def test_root_with_traversal_is_refused():
    with pytest.raises(PathScopeError):
        configured_roots({"roots": ["s3://lake/a/../b"]}, "s3")


def test_s3_secret_sql_for_minio():
    p = S3Provider({
        "bucket": "lake", "prefix": "retail", "endpoint": "http://127.0.0.1:19000",
        "access_key_id": "AK", "secret_access_key": "it's-secret", "region": "us-east-1",
    })
    ext, stmts, fss = p.duckdb_setup()
    assert ext == ("httpfs",) and fss == ()
    sql = stmts[0]
    assert "ENDPOINT '127.0.0.1:19000'" in sql and "USE_SSL false" in sql
    assert "URL_STYLE 'path'" in sql and "SCOPE 's3://lake'" in sql
    assert "SECRET 'it''s-secret'" in sql  # quoted, not injectable


def test_s3_without_keys_uses_credential_chain():
    ext, stmts, _ = S3Provider({"bucket": "lake"}).duckdb_setup()
    assert "aws" in ext and "PROVIDER credential_chain" in stmts[0]


def test_s3_unknown_url_style_raises():
    with pytest.raises(ValueError, match="url_style"):
        S3Provider({"bucket": "b", "access_key_id": "a", "url_style": "weird"}).duckdb_setup()


def test_azure_sas_becomes_connection_string():
    p = AzureProvider({"container": "c", "account_name": "acct", "sas_token": "?sv=1&sp=rl"})
    assert p.connection_string() == (
        "BlobEndpoint=https://acct.blob.core.windows.net;SharedAccessSignature=sv=1&sp=rl"
    )
    ext, stmts, _ = p.duckdb_setup()
    assert ext == ("azure",) and "TYPE azure" in stmts[0]


def test_azure_needs_credentials():
    with pytest.raises(ValueError, match="account_name"):
        AzureProvider({"container": "c"}).duckdb_setup()


def test_scoped_gcsfs_refuses_out_of_scope_paths():
    roots = configured_roots({"bucket": "lake", "prefix": "retail"}, "gcs")
    cls = scoped_gcsfs_class(tuple(roots))
    assert cls._strip_protocol("gs://lake/retail/x.parquet") == "lake/retail/x.parquet"
    for bad in ["gs://lake/finance/x", "gs://other/retail/x", "gs://lake",
                "gs://lake/retail/../finance/x", "gs://lake/retail-x/y"]:
        with pytest.raises(PermissionError):
            cls._strip_protocol(bad)


def test_fixed_provider_keys():
    assert S3Connector.database_type == "s3"
    assert GCSConnector.database_type == "gcs"
    assert AzureBlobConnector.database_type == "azureblob"
    c = S3Connector({"bucket": "lake", "provider": "gcs"})  # key wins over config
    assert c.provider.name == "s3"


async def test_listing_outside_roots_is_refused():
    c = S3Connector({"bucket": "lake", "prefix": "retail"})
    with pytest.raises(PathScopeError):
        await c.list_files("lake", "finance/")
    with pytest.raises(PathScopeError):
        await c.list_prefixes("other-bucket", "")


def test_entry_points_registered():
    from importlib.metadata import entry_points

    eps = {ep.name: ep.value for ep in entry_points(group="datalic.connectors")}
    for key, cls in [("objectstore", "ObjectStoreConnector"), ("s3", "S3Connector"),
                     ("gcs", "GCSConnector"), ("azureblob", "AzureBlobConnector")]:
        assert eps.get(key) == f"datalic_objectstore:{cls}"
