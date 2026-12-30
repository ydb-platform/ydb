import json

import pytest

from ydb.apps.dstool.main import main as dstool_main
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator


PASSWORD = 'TestPassword42'


@pytest.fixture(scope='module')
def ydb_configurator():
    config = KikimrConfigGenerator(
        nodes=1, grpc_ssl_enable=True, enforce_user_token_requirement=True,
        default_clusteradmin='root@builtin', default_users={'root': PASSWORD},
    )
    config.monitoring_tls_cert_path = config.grpc_tls_cert_path
    config.monitoring_tls_key_path = config.grpc_tls_key_path
    config.monitoring_tls_ca_path = config.grpc_tls_ca_path
    config.yaml_config['client_certificate_authorization'] = {
        'request_client_certificate': True,
        'client_certificate_definitions': [{
            'member_groups': ['admins@cert'],
            'subject_terms': [{'short_name': 'O', 'values': ['YDB']}],
        }],
    }
    security = config.yaml_config['domains_config']['security_config']
    security['administration_allowed_sids'].extend(['root', 'admins@cert'])
    return config


@pytest.mark.parametrize('protocol', ['grpcs', 'https'])
@pytest.mark.parametrize('method', ['password', 'certificate'])
def test_cluster_list_authenticated(ydb_cluster, protocol, method, tmp_path, capsys):
    config = ydb_cluster.config
    node = ydb_cluster.nodes[1]
    port = node.grpc_ssl_port if protocol == 'grpcs' else node.mon_port
    options = ['-e', f'{protocol}://localhost:{port}', '--ca-file', config.grpc_tls_ca_path]
    if method == 'certificate':
        options.extend(['--client-cert-file', config.grpc_tls_cert_path, '--client-cert-key-file', config.grpc_tls_key_path])
    else:
        password = tmp_path / 'password'
        password.write_text(PASSWORD + '\n')
        options.extend(['--user', 'root', '--password-file', str(password)])
    dstool_main([*options, 'cluster', 'list', '--format', 'json'])
    assert json.loads(capsys.readouterr().out)[0]['Nodes'] == 1
