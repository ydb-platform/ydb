import datetime
import ssl
from unittest import mock

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding, PrivateFormat, pkcs12

from ydb.apps.dstool.lib import client_cert


@pytest.fixture
def identity():
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, 'dstool')])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(name)
            .public_key(key.public_key())
            .serial_number(1)
            .not_valid_before(now)
            .not_valid_after(now + datetime.timedelta(days=1))
            .sign(key, hashes.SHA256()))
    return cert, key


@pytest.mark.parametrize('storage', ['separate', 'combined', 'pkcs12'])
@pytest.mark.parametrize('password', [None, 'passphrase'])
def test_client_cert(identity, tmp_path, storage, password):
    cert, key = identity
    encryption = serialization.BestAvailableEncryption(password.encode()) if password else serialization.NoEncryption()
    cert_file = tmp_path / 'cert'
    key_file = None
    if storage == 'pkcs12':
        cert_file.write_bytes(pkcs12.serialize_key_and_certificates(None, key, cert, None, encryption))
    else:
        key_data = key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, encryption)
        if storage == 'separate':
            key_file = tmp_path / 'key'
            key_file.write_bytes(key_data)
            cert_file.write_bytes(cert.public_bytes(Encoding.PEM))
        else:
            cert_file.write_bytes(cert.public_bytes(Encoding.PEM) + key_data)

    with mock.patch.object(client_cert.getpass, 'getpass', return_value=password) as prompt:
        loaded = client_cert.load_client_cert(cert_file, key_file, password)
        prompt.assert_not_called()
        if password:
            client_cert.load_client_cert(cert_file, key_file)
            prompt.assert_called_once()
            with pytest.raises(ValueError) as error:
                client_cert.load_client_cert(cert_file, key_file, 'wrong-password')
            assert 'wrong-password' not in str(error.value)
            prompt.assert_called_once()

    assert loaded.certificate_chain == cert.public_bytes(Encoding.PEM)
    assert loaded.private_key == key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, serialization.NoEncryption())
    loaded.load_into(ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))


def test_mismatched_private_key(identity, tmp_path):
    cert, _ = identity
    key = ec.generate_private_key(ec.SECP256R1())
    bundle = tmp_path / 'client.pem'
    bundle.write_bytes(cert.public_bytes(Encoding.PEM) +
                       key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, serialization.NoEncryption()))
    with pytest.raises(ValueError, match='do not match'):
        client_cert.load_client_cert(bundle)
