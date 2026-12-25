"""named_context: the certificate is checked against the real host name, not the tunnel's 127.0.0.1."""
from __future__ import annotations

import ssl

from datalic_db_core.tls import named_context


def test_named_context_sends_the_real_name_whatever_the_driver_passes() -> None:
    ctx = named_context("db.internal.example")
    assert isinstance(ctx, ssl.SSLContext)
    assert ctx.check_hostname and ctx.verify_mode == ssl.CERT_REQUIRED
    obj = ctx.wrap_bio(ssl.MemoryBIO(), ssl.MemoryBIO(), server_hostname="127.0.0.1")
    assert obj.server_hostname == "db.internal.example"


def test_without_a_name_it_keeps_the_dialled_one() -> None:
    obj = named_context(None).wrap_bio(ssl.MemoryBIO(), ssl.MemoryBIO(), server_hostname="db.example")
    assert obj.server_hostname == "db.example"


def test_verify_ca_skips_the_name_check() -> None:
    assert named_context("db", check_hostname=False).check_hostname is False
