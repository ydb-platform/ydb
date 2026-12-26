import random
import shlex
import subprocess

import pytest
from jsonschema.exceptions import ValidationError

from ydb.tools.cfg.static import StaticConfigGenerator

DATABASE = '/Root/db1'
CFG_HOME = '/Berkanavt/kikimr_db1'
GRPC = {'ca': '/certs/ca.crt', 'cert': '/certs/cert.pem', 'key': '/certs/key.pem'}
GRPC_ARGS = ['--grpc-ca', '/certs/ca.crt', '--grpc-cert', '/certs/cert.pem', '--grpc-key', '/certs/key.pem']
BROKERS = ['storage-02.example.net', 'storage-01.example.net']
V1_FORMATS = pytest.mark.parametrize('v1_format', [{}, {'use_new_style_kikimr_cfg': True}], ids=['old', 'new'])


def generate(database=DATABASE, host_count=3, database_configs=None, generator_args=None, **settings):
    template = {
        'static_erasure': 'none',
        'fail_domain_type': 'body',
        'hosts': [
            {
                'name': 'node%d.example.net' % i,
                'node_id': host_count - i,
                'rack': i,
                'datacenter': 1,
                'body': i + 1,
                'drives': [{'path': '/dev/disk/ssd', 'type': 'SSD'}],
            }
            for i in range(host_count)
        ],
        'blob_storage_config': {'service_set': {'groups': []}},
        'domains': [
            {
                'domain_name': 'Root',
                'databases': [{'name': 'db1', 'overridden_configs': database_configs or {}}, {'name': 'db2'}],
            }
        ],
    }
    template.update(settings)
    random.seed(1)
    generator = StaticConfigGenerator(template, '', '', database=database, cfg_home=CFG_HOME, **(generator_args or {}))
    return generator.get_all_configs()


def get_args(config, tmp_path):
    path = tmp_path / 'kikimr.cfg'
    path.write_text(config + '\n')
    output = subprocess.check_output(
        ['/bin/bash', '--noprofile', '--norc', '-c', 'source "$1" >&2 && printf "%s" "$kikimr_arg"', '_', str(path)],
        env={},
        text=True,
    )
    return shlex.split(output)


def get_brokers(args):
    assert not {'--node-broker-port', '--node-broker-use-tls'} & set(args)
    return [args[i + 1] for i, arg in enumerate(args) if arg == '--node-broker']


def test_v2_arguments(tmp_path):
    configs = generate(
        grpc=GRPC,
        ic={'ca_path': '/ic/ca', 'cert_path': '/ic/cert', 'key_path': '/ic/key'},
        monitoring_address='::1',
        use_auth_token_file=True,
        node_broker_use_tls=True,
        node_broker_port=2136,
        database_configs={
            'use_config_v2': True,
            'node_broker_hosts': BROKERS,
            'dynamic_node': {'ic_port': 19003, 'mon_port': 8767, 'grpc_port': 2137, 'grpcs_port': 2138},
        },
    )
    assert list(configs) == ['kikimr.cfg']
    assert get_args(configs['kikimr.cfg'], tmp_path) == [
        'server', '--tenant', DATABASE, '--mon-port', '8767', '--mon-address', '::1',
        '--grpc-port', '2137', '--grpcs-port', '2138', '--ic-port', '19003',
        '--auth-token-file', CFG_HOME + '/token/kikimr.token', '--ca=/ic/ca', '--cert=/ic/cert', '--key=/ic/key',
        '--node-broker', 'grpcs://storage-02.example.net:2136',
        '--node-broker', 'grpcs://storage-01.example.net:2136',
        *GRPC_ARGS,
    ]


@pytest.mark.parametrize('host_count', [1, 8, 10])
@pytest.mark.parametrize('settings', [{}, {'node_broker_hosts': []}], ids=['absent', 'empty'])
def test_v2_default_brokers(tmp_path, host_count, settings):
    configs = generate(host_count=host_count, use_config_v2=True, use_new_style_config_yaml=True, **settings)
    assert list(configs) == ['kikimr.cfg']
    brokers = get_brokers(get_args(configs['kikimr.cfg'], tmp_path))
    assert brokers == ['grpc://node%d.example.net:2135' % i for i in range(min(host_count, 8))]


@pytest.mark.parametrize('settings,port', [({}, 2140), ({'node_broker_port': 2136}, 2136)], ids=['generator', 'template'])
def test_v2_default_broker_host_and_port(tmp_path, settings, port):
    # `host` is a synonym of `name`, node_broker_port of the template has priority over --node-broker-port of the generator
    configs = generate(
        use_config_v2=True, hosts=[{'host': 'storage.example.net'}], generator_args={'node_broker_port': 2140}, **settings
    )
    assert get_brokers(get_args(configs['kikimr.cfg'], tmp_path)) == ['grpc://storage.example.net:%d' % port]


@V1_FORMATS
@pytest.mark.parametrize('use_tls', [False, True])
def test_v1_node(tmp_path, v1_format, use_tls):
    settings = dict(v1_format, grpc=GRPC, node_broker_use_tls=use_tls)
    hosts = ['broker%d' % i for i in range(10)]
    expected = generate(**settings)
    actual = generate(database_configs={'node_broker_hosts': hosts}, **settings)

    args = get_args(actual.pop('kikimr.cfg'), tmp_path)
    assert get_brokers(args) == ['%s://%s:2135' % ('grpcs' if use_tls else 'grpc', host) for host in hosts]
    assert [arg for arg in args if arg in GRPC_ARGS] == (GRPC_ARGS if use_tls else [])
    assert '--node-broker-port' in get_args(expected.pop('kikimr.cfg'), tmp_path)
    assert actual == expected


@V1_FORMATS
def test_static_node_and_slots_are_not_affected(v1_format):
    assert generate(database=None, use_config_v2=True, node_broker_hosts=BROKERS, **v1_format) == generate(database=None, **v1_format)


def test_database_overrides():
    settings = {
        'use_config_v2': True,
        'node_broker_hosts': BROKERS,
        'database_configs': {'use_config_v2': False, 'node_broker_hosts': []},
    }
    assert list(generate(database='/Root/db2', **settings)) == ['kikimr.cfg']
    assert generate(**settings) == generate()


@pytest.mark.parametrize('host', ['', 'host:2135', 'grpcs://host', '$(id)', '`id`', 'a b', 'host\n', '-host', 'a"b', 'a;b'])
@pytest.mark.parametrize('use_config_v2', [False, True])
def test_invalid_host(host, use_config_v2):
    with pytest.raises(RuntimeError, match='Invalid Node Broker host'):
        generate(use_config_v2=use_config_v2, node_broker_hosts=[host])


@pytest.mark.parametrize('settings', [{'use_config_v2': 'true'}, {'node_broker_hosts': 'host'}, {'node_broker_hosts': [1]}])
def test_invalid_type(settings):
    with pytest.raises(ValidationError):
        generate(**settings)
