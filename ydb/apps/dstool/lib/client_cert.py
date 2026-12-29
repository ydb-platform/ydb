import getpass
import secrets
import tempfile
import warnings
from pathlib import Path

from cryptography import x509
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.serialization import Encoding, PrivateFormat, PublicFormat, pkcs12


class ClientCertificate:
    def __init__(self, certificates, key):
        if not certificates or certificates[0] is None or key is None:
            raise ValueError('Missing client certificate or private key')
        fmt = (Encoding.DER, PublicFormat.SubjectPublicKeyInfo)
        if certificates[0].public_key().public_bytes(*fmt) != key.public_key().public_bytes(*fmt):
            raise ValueError('Client certificate and private key do not match')
        self.certificate_chain = b''.join(cert.public_bytes(Encoding.PEM) for cert in certificates)
        self._key = key

    @property
    def private_key(self):
        return self._key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, serialization.NoEncryption())

    def load_into(self, context):
        # SSLContext only accepts file paths. Keep the temporary key encrypted.
        password = secrets.token_hex(32).encode()
        key = self._key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, serialization.BestAvailableEncryption(password))
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory) / 'client.pem'
            bundle.write_bytes(self.certificate_chain + key)
            context.load_cert_chain(str(bundle), password=password)


def _prompt_password():
    with warnings.catch_warnings():
        warnings.simplefilter('error', getpass.GetPassWarning)
        return getpass.getpass('Enter private key password: ').encode()


def load_client_cert(cert_file, key_file=None, password=None):
    data = Path(cert_file).read_bytes()
    password = password.encode() if password is not None else None
    try:
        if data.startswith(b'\x30'):  # DER-encoded PKCS#12 sequence
            if key_file:
                raise ValueError('PKCS#12 already contains the private key')
            try:
                key, cert, chain = pkcs12.load_key_and_certificates(data, password)
            except ValueError:
                if password is not None:
                    raise
                key, cert, chain = pkcs12.load_key_and_certificates(data, _prompt_password())
            certificates = [cert, *chain]
        else:
            # Some targets use cryptography 3.3, which only reads one PEM certificate at a time.
            end = b'-----END CERTIFICATE-----'
            certificates = [x509.load_pem_x509_certificate(part + end + b'\n') for part in data.split(end)[:-1]]
            key_data = Path(key_file).read_bytes() if key_file else data
            try:
                key = serialization.load_pem_private_key(key_data, password)
            except TypeError:  # Encrypted PEM without a password, or the reverse.
                if password is not None:
                    raise
                key = serialization.load_pem_private_key(key_data, _prompt_password())
    except (EOFError, getpass.GetPassWarning):
        raise ValueError('Cannot prompt for a private key password. Use --client-cert-key-password-file.') from None
    except (TypeError, ValueError, UnsupportedAlgorithm):
        raise ValueError('Cannot load client certificate or private key. Check the files and key password.') from None
    return ClientCertificate(certificates, key)
