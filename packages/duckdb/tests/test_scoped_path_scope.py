"""PathScope — the path allowlist file / lake connections are built on."""

from __future__ import annotations

import os

import pytest

from datalic_duckdb.scoped.path_scope import PathScope, PathScopeError, parse_remote_root


@pytest.fixture()
def local_scope(tmp_path):
    root = tmp_path / "root"
    (root / "sub").mkdir(parents=True)
    (root / "sub" / "a.csv").write_text("a\n1\n")
    (tmp_path / "secret.csv").write_text("s\n1\n")
    return PathScope.from_roots([str(root)]), root, tmp_path


def test_local_path_inside_root_is_allowed(local_scope):
    scope, root, _ = local_scope
    assert scope.check(f"{root}/sub/a.csv") == f"{root}/sub/a.csv"
    assert scope.check(f"{root}/**/*.csv")
    assert scope.check(f"file://{root}/sub/a.csv")


@pytest.mark.parametrize("bad", [
    "/etc/passwd",
    "relative/a.csv",
    "a.csv",
    "~/x.csv",
    "C:/x.csv",
])
def test_local_paths_outside_or_relative_are_refused(local_scope, bad):
    scope, _, _ = local_scope
    with pytest.raises(PathScopeError):
        scope.check(bad)


def test_dotdot_escape_is_refused(local_scope):
    scope, root, _ = local_scope
    with pytest.raises(PathScopeError, match=r"\.\."):
        scope.check(f"{root}/sub/../../secret.csv")


def test_sibling_directory_with_shared_prefix_is_refused(local_scope, tmp_path):
    """``/x/root-other`` must not pass as inside ``/x/root``."""
    scope, root, _ = local_scope
    other = tmp_path / "root-other"
    other.mkdir()
    (other / "b.csv").write_text("b\n")
    with pytest.raises(PathScopeError):
        scope.check(f"{other}/b.csv")


def test_symlink_leading_outside_root_is_refused(local_scope):
    scope, root, tmp_path = local_scope
    os.symlink(tmp_path, root / "escape")
    with pytest.raises(PathScopeError, match="outside"):
        scope.check(f"{root}/escape/secret.csv")


def test_glob_prefix_symlink_escape_is_refused(local_scope):
    scope, root, tmp_path = local_scope
    os.symlink(tmp_path, root / "escape")
    with pytest.raises(PathScopeError):
        scope.check(f"{root}/escape/*.csv")


def test_filesystem_root_cannot_be_a_root():
    with pytest.raises(PathScopeError):
        PathScope.from_roots(["/"])


def test_relative_root_is_refused():
    with pytest.raises(PathScopeError):
        PathScope.from_roots(["data"])


def test_remote_root_parsing():
    r = parse_remote_root("s3://bucket/a/b/")
    assert (r.scheme, r.bucket, r.prefix) == ("s3", "bucket", "a/b/")
    assert parse_remote_root("gs://bucket").prefix == ""
    with pytest.raises(PathScopeError):
        parse_remote_root("https://example.com/x")
    with pytest.raises(PathScopeError):
        parse_remote_root("s3://bucket/a/../b")


@pytest.mark.parametrize("ok", [
    "s3://lake/retail/orders.parquet",
    "s3://lake/retail/orders/**/*.parquet",
    "s3://lake/retail",
])
def test_remote_paths_inside_prefix_are_allowed(ok):
    scope = PathScope.from_roots(["s3://lake/retail/"])
    assert scope.check(ok) == ok


@pytest.mark.parametrize("bad", [
    "s3://other-bucket/retail/orders.parquet",
    "s3://lake/finance/x.parquet",
    "s3://lake/retail-archive/x.parquet",
    "s3://lake/retail/../finance/x.parquet",
    "s3://lake/retail/./x.parquet",
    "s3://lake/retail//x.parquet",
    "s3://lake/retail/x.parquet?s3_endpoint=evil.example.com",
    "s3://lake/retail/x.parquet#frag",
    "s3://lake/retail/%2e%2e/finance/x.parquet",
    "s3a://lake/retail/x.parquet",
    "gs://lake/retail/x.parquet",
    "https://lake.s3.amazonaws.com/retail/x.parquet",
    "http://169.254.169.254/latest/meta-data/",
    "hf://datasets/x/y.parquet",
    "/etc/passwd",
])
def test_remote_paths_outside_scope_are_refused(bad):
    scope = PathScope.from_roots(["s3://lake/retail/"])
    with pytest.raises(PathScopeError):
        scope.check(bad)


def test_gcs_scheme_aliases_share_a_root():
    scope = PathScope.from_roots(["gs://lake/p/"])
    assert scope.check("gcs://lake/p/x.csv")
    assert "gcs://lake/p/" in scope.allowed_directories()
    assert "gs://lake/p/" in scope.allowed_directories()


def test_empty_scope_refuses_everything():
    scope = PathScope.from_roots([])
    assert scope.is_empty
    with pytest.raises(PathScopeError):
        scope.check("/tmp/x.csv")
    with pytest.raises(PathScopeError):
        scope.check("s3://b/x.csv")


def test_allowed_directories_have_trailing_slash(tmp_path):
    scope = PathScope.from_roots([str(tmp_path), "s3://b/p"])
    assert all(d.endswith("/") for d in scope.allowed_directories())
