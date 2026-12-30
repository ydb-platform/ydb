import io
import json
import urllib.error
from unittest import mock

import grpc
import pytest

from ydb.apps.dstool.lib import auth, client_cert, common
from ydb.apps.dstool.lib.arg_parser import ArgumentParser
from ydb.public.api.protos import ydb_auth_pb2
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds


@pytest.fixture
def token_home(tmp_path, monkeypatch):
    monkeypatch.setenv('HOME', str(tmp_path))
    for name in ('YDB_TOKEN', 'IAM_TOKEN', 'YDB_USER', 'YDB_PASSWORD', 'YDB_PROFILE',
                 'YDB_CA_FILE', 'YDB_CLIENT_CERT_FILE', 'YDB_CLIENT_CERT_KEY_FILE',
                 'YDB_CLIENT_CERT_KEY_PASSWORD', 'YDB_CLIENT_CERT_KEY_PASSWORD_FILE'):
        monkeypatch.delenv(name, raising=False)
    home = tmp_path / '.ydb'
    home.mkdir()
    return home


@pytest.mark.parametrize('filename, token_type', [('token', 'OAuth'), ('iam_token', 'Bearer')])
@pytest.mark.parametrize(
    'value, expected_type, expected_token',
    [
        ('secret\r\nignored', None, 'secret'),
        ('Bearer explicit\n', 'Bearer', 'explicit'),
        ('root@builtin\n', None, 'root@builtin'),
    ],
)
def test_default_token_file(token_home, filename, token_type, value, expected_type, expected_token):
    (token_home / filename).write_bytes(value.encode())
    params = common.ConnectionParams()
    params.parse_token(None)
    assert params.token == expected_token
    assert params.token_type == (None if expected_token.endswith('@builtin') else expected_type or token_type)


def test_missing_default_token_files(token_home):
    params = common.ConnectionParams()
    params.parse_token(None)
    assert params.token is None


@pytest.mark.parametrize('first_source', range(6))
def test_token_source_priority(token_home, monkeypatch, first_source):
    sources = ['cli-oauth', 'cli-iam', 'env-oauth', 'env-iam', 'home-oauth', 'home-iam']
    if first_source <= 4:
        (token_home / 'token').write_text(sources[4])
    (token_home / 'iam_token').write_text(sources[5])
    if first_source <= 2:
        monkeypatch.setenv('YDB_TOKEN', sources[2])
    if first_source <= 3:
        monkeypatch.setenv('IAM_TOKEN', sources[3])
    token_file = io.StringIO(sources[0]) if first_source == 0 else None
    iam_token_file = io.StringIO(sources[1]) if first_source <= 1 else None
    params = common.ConnectionParams()
    try:
        params.parse_token(token_file, iam_token_file)
        assert params.token == sources[first_source]
        assert params.token_type == ('OAuth' if first_source % 2 == 0 else 'Bearer')
    finally:
        for stream in (token_file, iam_token_file):
            if stream is not None:
                stream.close()


def test_empty_default_token_preserves_priority(token_home):
    (token_home / 'token').write_text('')
    (token_home / 'iam_token').write_text('fallback')
    params = common.ConnectionParams()
    params.parse_token(None)
    assert (params.token_type, params.token) == ('OAuth', '')


@pytest.mark.parametrize('error', [None, OSError('read failed'), AttributeError('programming error')])
def test_token_file_closed_and_errors_handled(error):
    stream = io.StringIO('secret\n')
    params = common.ConnectionParams()
    with mock.patch.object(common, 'open', return_value=stream, create=True):
        with mock.patch.object(params, 'read_token_from_file', side_effect=error, return_value=('OAuth', 'secret')):
            if isinstance(error, AttributeError):
                with pytest.raises(AttributeError, match='programming error'):
                    params.read_token_file('token', 'OAuth')
            else:
                assert params.read_token_file('token', 'OAuth') == ('OAuth', None if error else 'secret')
    assert stream.closed


def test_missing_token_path():
    assert common.ConnectionParams().read_token_file(None, 'Bearer') == ('Bearer', None)


@pytest.fixture
def connect(token_home, monkeypatch):
    params = common.ConnectionParams()
    monkeypatch.setattr(common, 'connection_params', params)

    def apply(*options, endpoint='grpcs://node:2135'):
        parser = ArgumentParser()
        params.add_host_access_options(parser)
        params.apply_args(parser.parse_args(['-e', endpoint, *options]))
        return params

    return apply


@pytest.fixture
def login():
    response = ydb_auth_pb2.LoginResponse()
    response.operation.ready = True
    response.operation.status = StatusIds.SUCCESS
    response.operation.result.Pack(ydb_auth_pb2.LoginResult(token='login-secret'))
    with mock.patch.object(auth.ydb_auth_v1_pb2_grpc, 'AuthServiceStub') as stub:
        stub.return_value.Login.return_value = response
        yield stub.return_value.Login


def test_token_cli_and_profiles(connect, token_home, monkeypatch):
    for name in ['default', 'env', 'cli']:
        (token_home / name).mkdir()
        (token_home / name / 'token').write_text(f'Login {name}\n')
    (token_home / 'default_profile').write_text('default\n')
    (token_home / 'token').write_text('home')
    assert connect().token == 'default'
    monkeypatch.setenv('YDB_PROFILE', 'env')
    assert connect().token == 'env'
    assert connect('--profile', 'cli').token == 'cli'
    assert connect('--profile', 'missing').token == 'home'
    with pytest.raises(auth.AuthenticationError, match='profile name'):
        connect('--profile', '../other')
    monkeypatch.setenv('YDB_USER', 'ignored')
    monkeypatch.setenv('IAM_TOKEN', 'from-env')
    assert connect('--profile', 'cli').token == 'from-env'
    assert connect('-f', str(token_home / 'token')).token == 'home'
    params = connect('-k', 'Bearer explicit')
    assert (params.token_type, params.token) == ('Bearer', 'explicit')
    assert connect('--token', 'root@builtin').token_type is None


@pytest.mark.parametrize('options', [
    ['--user', 'alice', '-k', 'secret'],
    ['--password-file', 'unused', '--no-password'],
    ['--token', 'secret', '-k', 'secret2'],
])
def test_conflicting_options(connect, options, capsys):
    with pytest.raises(SystemExit):
        connect(*options)
    assert 'secret' not in capsys.readouterr().err


@pytest.mark.parametrize('option', ['--user', '-k', '--password-file'])
def test_missing_value(connect, option, capsys):
    with pytest.raises(SystemExit):
        connect(option)
    assert 'Missing value' in capsys.readouterr().err


@pytest.mark.parametrize('options', [
    ['--no-password'], ['--password-file', 'unused'], ['--token', 'secret', '--no-password'],
    ['--user', 'alice', '--password-file', 'missing'], ['--client-cert-key-file', 'unused'],
])
def test_invalid_credentials(connect, options):
    with pytest.raises(auth.AuthenticationError):
        connect(*options)


def test_password_sources(connect, token_home, login, monkeypatch):
    (token_home / 'token').write_text('ignored')
    password_file = token_home / 'password'
    password_file.write_bytes(b' password with spaces \r\nignored')
    monkeypatch.setenv('YDB_USER', 'alice')
    monkeypatch.setenv('YDB_PASSWORD', 'env-secret')
    connect()
    monkeypatch.setenv('YDB_TOKEN', 'token')
    assert connect().token == 'token'
    connect('--user', 'bob@ldap')
    connect('--password-file', str(password_file))
    connect('--user', 'root', '--no-password')
    monkeypatch.delenv('YDB_PASSWORD')
    with mock.patch.object(auth.getpass, 'getpass', return_value='prompted') as prompt:
        connect('--user', 'bob')
        prompt.assert_called_once()
    assert [(call.args[0].user, call.args[0].password) for call in login.call_args_list] == [
        ('alice', 'env-secret'), ('bob@ldap', 'env-secret'), ('alice', ' password with spaces '),
        ('root', ''), ('bob', 'prompted'),
    ]


def test_use_login_token_for_both_transports(connect, login, monkeypatch, capsys):
    monkeypatch.setenv('YDB_PASSWORD', 'password-secret')
    with mock.patch.object(grpc, 'secure_channel') as channel:
        params = connect('--user', 'alice', '--debug')
        assert channel.call_args.args[0] == 'node:2135'
    assert (params.token_type, params.token) == ('Login', 'login-secret')
    assert common._auth_metadata() == (('x-ydb-auth-ticket', 'login-secret'),)
    with mock.patch.object(common, 'invoke_grpc') as invoke:
        invoke.return_value.Status = 1
        common.invoke_grpc_bsc_request(common.kikimr_bsconfig.TConfigRequest())
        assert invoke.call_args.args[1].SecurityToken == 'login-secret'
    with mock.patch.object(common.urllib.request, 'urlopen') as urlopen:
        common.fetch('viewer/json/sysinfo', fmt='raw', cache=False)
        request = urlopen.call_args.args[0]
        assert request.full_url == 'https://node:8765/viewer/json/sysinfo'
        assert request.get_header('Authorization') == 'Login login-secret'
    assert 'login-secret' not in str(common._bsc_request_for_display(common.kikimr_msgbus.TCmsRequest(SecurityToken=params.token)))
    login.assert_called_once()
    assert 'secret' not in capsys.readouterr().err


def test_http_only_login(connect):
    with mock.patch.object(common.urllib.request, 'urlopen') as urlopen:
        response = urlopen.return_value.__enter__.return_value
        response.headers = {'Set-Cookie': 'ydb_session_id=login-secret; Max-Age=3600'}
        params = connect('--user', 'root', '--no-password', endpoint='https://viewer')
        request = urlopen.call_args.args[0]
        assert request.full_url == 'https://viewer:8765/login'
        assert request.get_method() == 'POST'
        assert json.loads(request.data) == {'user': 'root', 'password': ''}
        assert request.get_header('Authorization') is None
        assert (params.token_type, params.token) == ('Login', 'login-secret')
        with mock.patch.object(grpc, 'secure_channel') as channel:
            params.grpc_channel(params.http_endpoints['viewer:8765'])
            assert channel.call_args.args[0] == 'viewer:2135'
        urlopen.side_effect = urllib.error.HTTPError(request.full_url, 403, 'secret', {}, None)
        with pytest.raises(auth.AuthenticationError, match='403'):
            connect('--user', 'root', '--no-password', endpoint='https://viewer')


@pytest.mark.parametrize('status', [StatusIds.UNAUTHORIZED, StatusIds.SUCCESS, 400999])
def test_login_rejected_or_missing_token(connect, login, status, token_home, capsys):
    (token_home / 'token').write_text('fallback')
    operation = login.return_value.operation
    operation.status = status
    operation.issues.add(message='secret')
    operation.ClearField('result')
    with pytest.raises(auth.AuthenticationError, match='Login failed') as error:
        connect('--debug', '--user', 'root', '--no-password', '-e', 'grpcs://other')
    assert 'secret' not in str(error.value) + capsys.readouterr().err
    login.assert_called_once()
    assert common.connection_params.token is None


def test_login_failover(connect, login):
    unavailable = grpc.RpcError()
    unavailable.code = lambda: grpc.StatusCode.UNAVAILABLE
    login.side_effect = [unavailable, login.return_value]
    with mock.patch.object(grpc, 'secure_channel') as channel:
        connect('--user', 'root', '--no-password', '-e', 'grpc://plaintext', '-e', 'grpcs://other')
        assert [call.args[0] for call in channel.call_args_list] == ['node:2135', 'other:2135']


def test_client_cert_for_grpc_and_https(connect, monkeypatch, token_home):
    ca = token_home / 'ca'
    ca.write_bytes(b'ca')
    password = token_home / 'password'
    password.write_text('file-password\n')
    monkeypatch.setenv('YDB_CA_FILE', str(ca))
    monkeypatch.setenv('YDB_CLIENT_CERT_FILE', 'client.pem')
    monkeypatch.setenv('YDB_CLIENT_CERT_KEY_FILE', 'client.key')
    monkeypatch.setenv('YDB_CLIENT_CERT_KEY_PASSWORD', 'env-password')
    with mock.patch.object(client_cert, 'load_client_cert') as load:
        params = connect()
        load.assert_called_once_with('client.pem', 'client.key', 'env-password')
        assert params.token is None
        params = connect('--token', 'token', '--client-cert-file', 'new.pem', '--client-cert-key-password-file', str(password))
        load.assert_called_with('new.pem', 'client.key', 'file-password')
        assert params.token == 'token'
        cert = load.return_value
        with mock.patch.object(grpc, 'ssl_channel_credentials') as credentials:
            params.grpc_credentials()
            credentials.assert_called_once_with(b'ca', cert.private_key, cert.certificate_chain)
        with mock.patch.object(common.ssl, 'create_default_context') as context:
            params.http_context()
            context.assert_called_once_with(cafile=str(ca))
            cert.load_into.assert_called_once_with(context.return_value)
        with pytest.raises(auth.AuthenticationError, match='TLS'):
            connect('-e', 'http://node')
        assert connect(endpoint='grpc://other').client_cert is None
        assert params.hosts == {'other'}
