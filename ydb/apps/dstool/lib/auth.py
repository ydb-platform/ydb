import getpass
import json
import os
import urllib.error
import urllib.request
import warnings
from http.cookies import CookieError, SimpleCookie
from pathlib import Path

import grpc
from google.protobuf.message import DecodeError

from ydb.public.api.grpc import ydb_auth_v1_pb2_grpc
from ydb.public.api.protos import ydb_auth_pb2
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds


class AuthenticationError(Exception):
    """An authentication diagnostic safe to display even in debug mode."""


def read_password(path):
    try:
        with open(path, encoding='utf-8') as stream:
            return stream.readline().rstrip('\r\n')
    except (OSError, UnicodeError):
        raise AuthenticationError(f'Cannot read password file {path}') from None


def profile_token_path(profile):
    home = Path.home() / '.ydb'
    profile = profile or os.getenv('YDB_PROFILE')
    if not profile:
        try:
            with (home / 'default_profile').open(encoding='utf-8') as stream:
                profile = stream.readline().strip()
        except OSError:
            return None
        except UnicodeError:
            raise AuthenticationError('Cannot decode ~/.ydb/default_profile') from None
    if not profile:
        return None
    if profile in ('.', '..') or Path(profile).name != profile:
        raise AuthenticationError('Expected a profile name, not a path')
    return home / profile / 'token'


def client_certificate(args, tls):
    # As in ydbd, implicit TLS options are only used for TLS connections.
    cert = args.client_cert_file
    key = args.client_cert_key_file
    password_file = args.client_cert_key_password_file
    password = None
    if tls:
        cert = cert or os.getenv('YDB_CLIENT_CERT_FILE')
        key = key or os.getenv('YDB_CLIENT_CERT_KEY_FILE')
        if password_file is None:
            password = os.getenv('YDB_CLIENT_CERT_KEY_PASSWORD')
            if password is None:
                password_file = os.getenv('YDB_CLIENT_CERT_KEY_PASSWORD_FILE')
    if not cert:
        if key or password_file or password is not None:
            raise AuthenticationError('Client key options require --client-cert-file')
        return None
    if not tls:
        raise AuthenticationError('Client certificates require grpcs:// or https:// endpoints')
    if password_file is not None:
        password = read_password(password_file)

    from ydb.apps.dstool.lib.client_cert import load_client_cert
    try:
        return load_client_cert(cert, key, password)
    except OSError:
        raise AuthenticationError('Cannot read client certificate or private key') from None
    except ValueError as error:
        raise AuthenticationError(str(error)) from None


def _grpc_login(params, endpoint, user, password):
    request = ydb_auth_pb2.LoginRequest(user=user, password=password)
    with params.grpc_channel(endpoint) as channel:
        operation = ydb_auth_v1_pb2_grpc.AuthServiceStub(channel).Login(request, timeout=30).operation
    if operation.status != StatusIds.SUCCESS:
        try:
            status = StatusIds.StatusCode.Name(operation.status)
        except ValueError:
            status = operation.status
        raise AuthenticationError(f'Login failed ({status})')
    result = ydb_auth_pb2.LoginResult()
    try:
        if operation.ready and operation.result.Unpack(result):
            return result.token
    except DecodeError:
        pass
    return None


def _http_login(params, endpoint, user, password):
    request = urllib.request.Request(
        params.make_url(endpoint, '/login', {}),
        data=json.dumps({'user': user, 'password': password}).encode(),
        headers={'Content-Type': 'application/json'},
    )
    with urllib.request.urlopen(request, timeout=params.http_timeout, context=params.http_context()) as response:
        try:
            cookies = SimpleCookie(response.headers.get('Set-Cookie', ''))
        except CookieError:
            return None
    if 'ydb_session_id' in cookies:
        return cookies['ydb_session_id'].value
    return None


def login(params, user, password_file, no_password):
    if not user:
        raise AuthenticationError('Password options require --user or YDB_USER')
    if password_file is not None:
        password = read_password(password_file)
    elif no_password:
        password = ''
    elif 'YDB_PASSWORD' in os.environ:
        password = os.environ['YDB_PASSWORD']
    else:
        try:
            with warnings.catch_warnings():
                warnings.simplefilter('error', getpass.GetPassWarning)
                password = getpass.getpass(f'Enter password for user {user}: ')
        except (EOFError, getpass.GetPassWarning):
            raise AuthenticationError('Cannot read password. Use --password-file or --no-password.') from None

    # Never send credentials through the normal request logger or retry a rejected password.
    endpoints = params.grpc_endpoints or params.http_endpoints
    authenticate = _grpc_login if params.grpc_endpoints else _http_login
    # Do not retry a TLS login over a plaintext connection.
    secure_endpoints = [ep for ep in endpoints.values() if ep.protocol in ('grpcs', 'https')]
    failure = 'no endpoint'
    for endpoint in secure_endpoints or endpoints.values():
        try:
            token = authenticate(params, endpoint, user, password)
        except grpc.RpcError as error:
            failure = error.code().name
            if error.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                continue
            raise AuthenticationError(f'Login failed ({failure})') from None
        except urllib.error.HTTPError as error:
            raise AuthenticationError(f'Login failed (HTTP {error.code})') from None
        except OSError as error:
            failure = type(error).__name__
            continue
        if not token:
            raise AuthenticationError('Login failed. The server returned no valid token.')
        return token
    raise AuthenticationError(f'Cannot contact the login service ({failure})')
