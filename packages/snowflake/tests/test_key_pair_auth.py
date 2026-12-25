"""Key-pair login: Snowflake is retiring password-only logins for service users, so the
connector must accept a private key (PEM, base64-wrapped PEM, or DER) and send DER to the driver."""

import base64

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from datalic_snowflake.connector import load_private_key


@pytest.fixture(scope="module")
def key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _pem(key, password=None):
    enc = serialization.BestAvailableEncryption(password) if password else serialization.NoEncryption()
    return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, enc)


def _der(key):
    return key.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())


def test_no_key_means_password_login():
    assert load_private_key(None) is None
    assert load_private_key("") is None


def test_pem_text_becomes_der(key):
    assert load_private_key(_pem(key).decode()) == _der(key)


def test_base64_wrapped_pem_becomes_der(key):
    assert load_private_key(base64.b64encode(_pem(key)).decode()) == _der(key)


def test_base64_der_becomes_der(key):
    assert load_private_key(base64.b64encode(_der(key)).decode()) == _der(key)


def test_encrypted_pem_needs_its_passphrase(key):
    pem = _pem(key, b"s3cret").decode()
    assert load_private_key(pem, "s3cret") == _der(key)
    with pytest.raises(TypeError):
        load_private_key(pem)
