# -*- coding: utf-8 -*-
import argparse
import logging
import multiprocessing
import re
import shutil
import signal
import os
import json
import random
import string
import typing  # noqa: F401
import sys
import types
import time
import errno
from six.moves.urllib.parse import urlparse

import yatest

from yql.essentials.providers.common.proto.gateways_config_pb2 import TGenericConnectorConfig
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.library.harness.kikimr_config import GRPC_TLS_DATA_FILES, KikimrConfigGenerator
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.harness.daemon import Daemon
from ydb.tests.library.harness.util import LogLevels
from ydb.tests.library.harness.kikimr_port_allocator import KikimrFixedPortAllocator
from library.python.testing.recipe import set_env

logger = logging.getLogger(__name__)


def _read_text(path):
    try:
        with open(path) as stream:
            return stream.read().strip()
    except (IOError, OSError):
        return ''


def _unescape_mount_path(path):
    return re.sub(r'\\([0-7]{3})', lambda match: chr(int(match.group(1), 8)), path)


def _cgroup_cpu_limits():
    groups = {}
    for line in _read_text('/proc/self/cgroup').splitlines():
        fields = line.split(':', 2)
        if len(fields) == 3:
            for controller in fields[1].split(','):
                groups[controller] = fields[2]

    for line in _read_text('/proc/self/mountinfo').splitlines():
        mount, separator, filesystem = line.partition(' - ')
        fields, fs = mount.split(), filesystem.split()
        if not separator or len(fields) < 6 or len(fs) < 3:
            continue
        if fs[0] == 'cgroup2':
            group = groups.get('')
        elif fs[0] == 'cgroup' and 'cpu' in fs[2].split(','):
            group = groups.get('cpu')
        else:
            continue
        if group is None:
            continue

        root, mountpoint = map(_unescape_mount_path, fields[3:5])
        mountpoint = os.path.normpath(mountpoint)
        relative = os.path.relpath(group, root)
        if relative == '..' or relative.startswith('../'):
            continue
        directory = os.path.normpath(os.path.join(mountpoint, relative))
        # A parent cgroup can impose a tighter limit than the process's own group.
        while True:
            if fs[0] == 'cgroup2':
                quota = _read_text(os.path.join(directory, 'cpu.max')).split()
            else:
                quota = [_read_text(os.path.join(directory, name)) for name in
                         ('cpu.cfs_quota_us', 'cpu.cfs_period_us')]
            try:
                maximum, period = map(int, quota)
                if maximum >= 0 and period > 0:
                    yield max(1, (maximum + period - 1) // period)
            except ValueError:
                pass  # Includes unlimited quotas (v2 "max") and missing files.
            if directory == mountpoint:
                break
            directory = os.path.dirname(directory)


def available_cpu_count():
    """Count usable CPUs, bounded by affinity and visible cgroup CPU quotas."""
    try:
        count = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        try:
            count = multiprocessing.cpu_count()
        except NotImplementedError:
            count = 1
    return max(1, min([count] + list(_cgroup_cpu_limits())))


class EmptyArguments(object):
    def __init__(self):
        self.ydb_working_dir = None
        self.erasure = None
        self.ydb_binary_path = None
        self.use_packages = None
        self.suppress_version_check = False
        self.ydb_udfs_dir = None
        self.fq_config_path = None
        self.config_path = None
        self.auth_config_path = None
        self.debug_logging = []
        self.fixed_ports = False
        self.base_port_offset = 0
        self.public_http_config_path = None
        self.dont_use_log_files = False
        self.enabled_feature_flags = []
        self.enabled_grpc_services = []
        self.enable_http_proxy = False
        self.enable_sqs_topic_api = False


def _get_build_path(path):
    try:
        result = yatest.common.build_path(path)
    except (AttributeError, yatest.common.NoRuntimeFormed):
        result = path

    return result


def ensure_path_exists(path):
    if not os.path.isdir(path):
        os.makedirs(path)
    return path


def parse_erasure(args):
    erasure = os.getenv("YDB_ERASURE")
    if erasure is not None:
        return Erasure.from_string(erasure)
    if args.erasure is None:
        return None
    return Erasure.from_string(args.erasure)


def driver_path_packages(package_path):
    if os.getenv('YDB_DRIVER_BINARY') is not None:
        return os.getenv('YDB_DRIVER_BINARY')
    return yatest.common.build_path("{}/ydbd".format(package_path))


def wrap_path(path):
    if path is None:
        return path
    return os.path.abspath(
        os.path.expanduser(
            path
        )
    )


def write_file_flushed(filename, content):
    with open(filename, 'w') as fd:
        fd.write(content)
        fd.flush()
        os.fsync(fd.fileno())


def write_file(args, suffix, content):
    if args.ydb_working_dir:
        write_file_flushed(os.path.join(args.ydb_working_dir, suffix), content)
        return

    write_file_flushed(os.path.join(yatest.common.output_path(suffix)), content)

    try:
        write_file_flushed(suffix, content)
    except IOError:
        return


def read_file(args, suffix):
    if args.ydb_working_dir:
        with open(os.path.join(args.ydb_working_dir, suffix), 'r') as fd:
            return fd.read()

    with open(os.path.join(yatest.common.output_path(suffix)), 'r') as fd:
        return fd.read()


def read_recipe_meta_file(args):
    return json.loads(read_file(args, 'ydb_recipe.json'))


def write_recipe_meta_file(args, content):
    write_file(args, 'ydb_recipe.json', json.dumps(content))


def write_ydb_database_file(args, content):
    write_file(args, 'ydb_database.txt', content)


def write_endpoints_file(args, content):
    write_file(args, 'ydb_endpoint.txt', '\n'.join(map(str, content)))


def initialize_working_dir(args):
    if args.ydb_working_dir:
        try:
            os.mkdir(args.ydb_working_dir)
        except OSError:
            pass


def random_string():
    return ''.join([random.choice(string.ascii_lowercase) for _ in range(6)])


class Recipe(object):
    def __init__(self, arguments):
        self.recipe_metafile = 'ydb_recipe.json'
        self.endpoint_file = 'ydb_endpoint.txt'
        self.database_file = 'ydb_database.txt'
        self.arguments = arguments
        self.data_path = None
        self.recipe_metafile_var = 'YDB_RECIPE_METAFILE'
        self.data_path_template = 'ydb_data_%s'

    def metafile_path(self):
        if self.arguments.ydb_working_dir:
            return os.path.join(self.arguments.ydb_working_dir, self.recipe_metafile)
        if os.getenv(self.recipe_metafile_var) is not None:
            return os.getenv(self.recipe_metafile_var)
        return os.path.join(self.generate_data_path(), self.recipe_metafile)

    def database_file_path(self):
        if self.arguments.ydb_working_dir:
            return os.path.join(self.arguments.ydb_working_dir, self.database_file)

    def endpoint_file_path(self):
        if self.arguments.ydb_working_dir:
            return os.path.join(self.arguments.ydb_working_dir, self.endpoint_file)

    def write(self, path, content):
        if path is None:
            return

        with open(path, 'w') as fd:
            fd.write(content)
            fd.flush()
            os.fsync(fd.fileno())

    def read(self, path):
        with open(path, 'r') as r:
            data = r.read()
        return data

    def setenv(self, varname, value):
        os.environ[varname] = value
        try:
            set_env(varname, value)
        except Exception:
            # NOTE(gvit): that is possible in case when yatest infra is not available
            pass

    def write_metafile(self, content):
        self.setenv(self.recipe_metafile_var, self.metafile_path())
        return self.write(self.metafile_path(), json.dumps(content))

    def write_endpoint(self, endpoint):
        self.setenv('YDB_ENDPOINT', endpoint)
        self.write(self.endpoint_file_path(), endpoint)
        # write for compatibility
        try:
            self.write(self.endpoint_file, endpoint)
        except Exception:
            pass

    def write_database(self, database):
        self.setenv('YDB_DATABASE', database)
        self.write(self.database_file_path(), database)
        # write for compatibility
        try:
            self.write(self.database_file, database)
        except Exception:
            pass

    def write_connection_string(self, connection_string):
        self.setenv('YDB_CONNECTION_STRING', connection_string)

    def write_certificates_path(self, certificates_path):
        self.setenv('YDB_SSL_ROOT_CERTIFICATES_FILE', certificates_path)

    def write_mon_port(self, mon_port):
        self.setenv('YDB_MON_PORT', str(mon_port))

    def write_kafka_api_port(self, kafka_api_port):
        self.setenv('YDB_KAFKA_PROXY_PORT', str(kafka_api_port))

    def write_http_proxy_endpoint(self, http_proxy_port):
        self.setenv('YDB_HTTP_PROXY_ENDPOINT', 'http://localhost:%d' % http_proxy_port)

    def read_metafile(self):
        return json.loads(self.read(self.metafile_path()))

    def generate_data_path(self):
        if self.data_path is not None:
            return self.data_path
        if self.arguments.ydb_working_dir:
            self.data_path = self.arguments.ydb_working_dir
            return self.data_path
        self.data_path = yatest.common.output_path(self.data_path_template % random_string())
        return ensure_path_exists(self.data_path)


def use_in_memory_pdisks_flag(ydb_working_dir=None):
    if os.getenv('YDB_USE_IN_MEMORY_PDISKS') is not None:
        return os.getenv('YDB_USE_IN_MEMORY_PDISKS') == "true"

    if ydb_working_dir:
        return False

    return True


def default_users():
    if not os.getenv("POSTGRES_USER") and not os.getenv("POSTGRES_PASSWORD"):
        return None

    user = os.getenv("POSTGRES_USER")
    if not user:
        user = "postgres"

    password = os.getenv("POSTGRES_PASSWORD")
    if not password:
        password = ""
    return {user: password}


def parse_grpc_tls_enable(value):
    return (value or '').strip().lower() in ('1', 'true')


def enable_tls():
    return parse_grpc_tls_enable(os.getenv('YDB_GRPC_ENABLE_TLS'))


def is_tiny_mode():
    return os.getenv('YDB_TINY_MODE') == 'true'


def report_monitoring_info():
    return os.getenv('YDB_REPORT_MONITORING_INFO') == 'true'


def generic_connector_config():
    endpoint = os.getenv("FQ_CONNECTOR_ENDPOINT")
    if not endpoint:
        return None

    parsed = urlparse(endpoint)
    if not parsed.hostname:
        raise ValueError("Invalid host '{}' in FQ_CONNECTOR_ENDPOINT".format(parsed.hostname))

    if not (1024 <= parsed.port <= 65535):
        raise ValueError("Invalid port '{}' in FQ_CONNECTOR_ENDPOINT".format(parsed.port))

    valid_schemes = ['grpc', 'grpcs']
    if parsed.scheme not in valid_schemes:
        raise ValueError("Invalid schema '{}' in FQ_CONNECTOR_ENDPOINT (possible: {})".format(parsed.scheme, valid_schemes))

    cfg = TGenericConnectorConfig()
    cfg.Endpoint.host = parsed.hostname
    cfg.Endpoint.port = parsed.port

    if parsed.scheme == 'grpc':
        cfg.UseSsl = False
    elif parsed.scheme == 'grpcs':
        cfg.UseSsl = True

    return cfg


def grpc_tls_data_path(arguments):
    default_store = arguments.ydb_working_dir if arguments.ydb_working_dir else None
    return os.getenv('YDB_GRPC_TLS_DATA_PATH', default_store)


def has_any_grpc_tls_data_file(tls_data_path):
    if not tls_data_path:
        return False
    return any(os.path.lexists(os.path.join(tls_data_path, filename)) for filename in GRPC_TLS_DATA_FILES)


def should_generate_grpc_tls_data(tls_data_path):
    return not has_any_grpc_tls_data_file(tls_data_path)


def pq_client_service_types(arguments):
    items = getattr(arguments, 'pq_client_service_types', None)
    if not items:
        types_str = os.getenv('YDB_PQ_CLIENT_SERVICE_TYPES')
        if types_str:
            items = types_str.split(',')
    service_types = []
    if items:
        for item in items:
            item = item.strip()
            if item:
                service_types.append(item)
    return service_types


def enable_pqcd(arguments):
    return (getattr(arguments, 'enable_pqcd', False) or os.getenv('YDB_ENABLE_PQCD') == 'true')


def same_config_path(left, right):
    return os.path.realpath(left) == os.path.realpath(right)


def should_preserve_existing_config(target_config):
    """Return True when an existing non-empty config.yaml should be kept.

    On the first deploy (before the recipe metafile exists), a non-empty
    target config is preserved to support bind-mounted configs in Docker.
    If the metafile is removed while the data directory is kept, the existing
    config is also preserved instead of being regenerated.
    """
    return os.path.isfile(target_config) and os.path.getsize(target_config) > 0


def resolve_deploy_config_action(config_path, target_config):
    if config_path and not same_config_path(config_path, target_config):
        return 'copy'
    if should_preserve_existing_config(target_config):
        return 'preserve'
    return 'generate'


def resolve_http_proxy_config(arguments):
    enable_sqs_topic_api = (
        getattr(arguments, 'enable_sqs_topic_api', False)
        or os.getenv('YDB_ENABLE_SQS_TOPIC_API') == 'true'
    )
    enable_http_proxy = (
        enable_sqs_topic_api
        or getattr(arguments, 'enable_http_proxy', False)
        or os.getenv('YDB_ENABLE_HTTP_PROXY') == 'true'
    )

    if not enable_http_proxy:
        return None

    config = {
        'enabled': True,
        'yandex_cloud_service_region': ['ru-central1', 'ru-central-1'],
    }
    if enable_sqs_topic_api:
        config.update({
            'sqs_topic_enabled': True,
            'ymq_enabled': False,
        })
    return config


def deploy(arguments, actor_system_config=None, *, table_service_config=None):
    """Deploy a cluster, optionally overriding actor-system and table-service defaults in a new config."""
    initialize_working_dir(arguments)
    recipe = Recipe(arguments)

    if os.path.exists(recipe.metafile_path()):
        if actor_system_config is not None:
            logger.info(
                "Reusing the existing deployment configuration; "
                "actor_system_config only applies to a new configuration"
            )
        return start(arguments)

    if getattr(arguments, 'use_packages', None) is not None:
        arguments.ydb_binary_path = driver_path_packages(arguments.use_packages)
        arguments.ydb_udfs_dir = None
    elif arguments.ydb_udfs_dir is None:
        arguments.ydb_udfs_dir = _get_build_path("yql/udfs")

    additional_log_configs = {}
    if getattr(arguments, 'debug_logging', []):
        debug_logging = getattr(arguments, 'debug_logging', [])
        additional_log_configs = {
            k: LogLevels.DEBUG
            for k in debug_logging
        }

    port_allocator = None
    if getattr(arguments, 'fixed_ports', False):
        base_port_offset = getattr(arguments, 'base_port_offset', 0)
        port_allocator = KikimrFixedPortAllocator(base_port_offset)

    optionals = {}
    if enable_tls():
        tls_data_path = grpc_tls_data_path(arguments)
        optionals.update({'grpc_tls_data_path': tls_data_path})
        optionals.update({'grpc_ssl_enable': enable_tls()})
        optionals.update(
            {
                'generate_grpc_tls_data': should_generate_grpc_tls_data(os.getenv('YDB_GRPC_TLS_DATA_PATH'))
            }
        )
    pdisk_store_path = arguments.ydb_working_dir if arguments.ydb_working_dir else None

    enable_feature_flags = arguments.enabled_feature_flags.copy()  # type: typing.List[str]
    if 'YDB_FEATURE_FLAGS' in os.environ:
        flags = os.environ['YDB_FEATURE_FLAGS'].split(",")
        for flag_name in flags:
            enable_feature_flags.append(flag_name)

    kafka_api_port = os.environ.get("YDB_KAFKA_PROXY_PORT", "auto")
    if kafka_api_port != 'auto':
        kafka_api_port = int(kafka_api_port)
    if kafka_api_port != 0:
        optionals['kafka_api_port'] = kafka_api_port

    http_proxy_config = resolve_http_proxy_config(arguments)
    if http_proxy_config is not None:
        optionals['http_proxy_config'] = http_proxy_config

    enabled_grpc_services = arguments.enabled_grpc_services.copy()  # type: typing.List[str]
    if 'YDB_GRPC_SERVICES' in os.environ:
        services = os.environ['YDB_GRPC_SERVICES'].split(",")
        for service in services:
            enabled_grpc_services.append(service)

    if is_tiny_mode():
        optionals['tiny_mode'] = True

    enforce_user_token_requirement = os.getenv('YDB_ENFORCE_USER_TOKEN_REQUIREMENT') == 'true'
    default_clusteradmin = os.getenv('YDB_DEFAULT_CLUSTERADMIN')
    pq_check_acl = os.getenv('YDB_PQ_CHECK_ACL')
    pq_check_acl = None if pq_check_acl is None else (pq_check_acl == 'true')

    configuration = KikimrConfigGenerator(
        erasure=parse_erasure(arguments),
        binary_paths=[arguments.ydb_binary_path] if arguments.ydb_binary_path else None,
        output_path=recipe.generate_data_path(),
        pdisk_store_path=pdisk_store_path,
        domain_name='local',
        pq_client_service_types=pq_client_service_types(arguments),
        enable_pqcd=enable_pqcd(arguments),
        suppress_version_check=arguments.suppress_version_check,
        udfs_path=arguments.ydb_udfs_dir,
        additional_log_configs=additional_log_configs,
        port_allocator=port_allocator,
        use_in_memory_pdisks=use_in_memory_pdisks_flag(arguments.ydb_working_dir),
        fq_config_path=arguments.fq_config_path,
        public_http_config_path=arguments.public_http_config_path,
        auth_config_path=arguments.auth_config_path,
        use_log_files=not arguments.dont_use_log_files,
        default_users=default_users(),
        extra_feature_flags=enable_feature_flags,
        extra_grpc_services=enabled_grpc_services,
        generic_connector_config=generic_connector_config(),
        verbose_memory_limit_exception=True,
        enforce_user_token_requirement=enforce_user_token_requirement,
        default_clusteradmin=default_clusteradmin,
        pq_check_acl=pq_check_acl,
        overrided_actor_system_config=actor_system_config,
        table_service_config=table_service_config,
        **optionals
    )

    config_path = getattr(arguments, 'config_path', None)
    original_write_proto_configs = configuration.write_proto_configs

    def _write_proto_configs(self, configs_path):
        # This override only triggers on the very first deploy before the recipe metafile exists.
        # Subsequent deploy invocations reuse the saved config directory and skip calling this hook.
        target_config = os.path.join(configs_path, "config.yaml")
        action = resolve_deploy_config_action(config_path, target_config)
        if action == 'copy':
            shutil.copyfile(config_path, target_config)
            return
        if action == 'preserve':
            logger.info('Preserving existing config at %s', target_config)
            return

        original_write_proto_configs(configs_path)

    configuration.write_proto_configs = types.MethodType(_write_proto_configs, configuration)

    cluster = KiKiMR(configuration)
    cluster.start()

    info = {'nodes': {}}
    endpoints = []
    mon_port = None
    kafka_api_port = None
    http_proxy_port = None
    for node_id, node in cluster.nodes.items():
        info['nodes'][node_id] = {
            'pid': node.pid,
            'host': node.host,
            'sqs_port': node.sqs_port,
            'grpc_port': node.port,
            'mon_port': node.mon_port,
            'kafka_api_port': node.kafka_api_port,
            'http_proxy_port': node.http_proxy_port,
            'command': node.command,
            'cwd': node.cwd,
            'stderr_file': node.stderr_file_name,
            'stdout_file': node.stdout_file_name,
            'pdisks': [
                drive.get('pdisk_path')
                for drive in cluster.config.pdisks_info
            ]
        }

        if mon_port is None:
            mon_port = node.mon_port

        if kafka_api_port is None:
            kafka_api_port = node.kafka_api_port

        if http_proxy_port is None:
            http_proxy_port = node.http_proxy_port

        endpoints.append("localhost:%d" % node.grpc_port)

    endpoint = endpoints[0]
    database = cluster.domain_name
    recipe.write_metafile(info)
    recipe.write_endpoint(endpoint)
    recipe.write_database("/" + cluster.domain_name)
    recipe.write_connection_string(("grpcs://" if enable_tls() else "grpc://") + endpoint + "?database=/" + cluster.domain_name)
    if report_monitoring_info():
        recipe.write_mon_port(mon_port)
    if enable_tls():
        recipe.write_certificates_path(configuration.grpc_tls_ca.decode("utf-8"))
    if kafka_api_port is not None:
        recipe.write_kafka_api_port(kafka_api_port)
    if http_proxy_port is not None:
        recipe.write_http_proxy_endpoint(http_proxy_port)
    return endpoint, database


def _process_is_alive(pid):
    try:
        os.kill(pid, 0)
        if sys.platform.startswith('linux'):
            # A zombie group leader may still have live threads holding sockets.
            # Only a single-thread zombie is safe to treat as fully stopped.
            with open('/proc/{}/stat'.format(pid)) as stream:
                fields = stream.read().rsplit(')', 1)[1].split()
                return fields[0] != 'Z' or int(fields[17]) > 1
        return True
    except OSError as error:
        if error.errno in (errno.ESRCH, errno.ENOENT):
            return False
        raise


def _wait_for_process_exit(pid, timeout=30):
    deadline = time.time() + timeout
    try:
        while _process_is_alive(pid):
            if time.time() >= deadline:
                raise RuntimeError("YDB process {} did not exit within {} seconds".format(pid, timeout))
            time.sleep(0.1)
    except OSError as error:
        raise RuntimeError("Cannot verify exit of YDB process {}: {}".format(pid, error))


def _verify_process_command(pid, command):
    if not sys.platform.startswith('linux'):
        return
    try:
        with open('/proc/{}/cmdline'.format(pid), 'rb') as stream:
            actual = stream.read().rstrip(b'\0').split(b'\0')
    except OSError as error:
        if error.errno in (errno.ENOENT, errno.ESRCH):
            return
        raise RuntimeError("Cannot verify YDB process {}: {}".format(pid, error))
    if actual == [b''] and not _process_is_alive(pid):
        return  # An unreaped zombie no longer has a command line.
    if actual != [argument.encode('utf-8') for argument in command]:
        raise RuntimeError("Refusing to stop PID {}: command differs from the recorded YDB command".format(pid))


def _stop_instances(arguments):
    recipe = Recipe(arguments)
    if not os.path.exists(recipe.metafile_path()):
        return
    try:
        info = recipe.read_metafile()
    except Exception:
        sys.stderr.write("Metafile not found for ydb recipe ...")
        return

    for node_id, node_meta in info['nodes'].items():
        pid = node_meta['pid']
        _verify_process_command(pid, node_meta['command'])
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError as error:
            if error.errno != errno.ESRCH:
                raise RuntimeError(
                    "Cannot stop YDB process {}: {}; keeping the deployment intact".format(pid, error)
                )
        _wait_for_process_exit(pid)

        try:
            with open(node_meta['stderr_file'], "r") as r:
                sys.stderr.write(r.read())

        except Exception as e:
            sys.stderr.write(str(e))


def cleanup_working_dir(arguments):
    if arguments.ydb_working_dir:
        try:
            shutil.rmtree(arguments.ydb_working_dir)
        except Exception:
            pass


def _cleanup_working_dir(arguments):
    recipe = Recipe(arguments)
    if not os.path.exists(recipe.metafile_path()):
        return
    info = recipe.read_metafile()
    for node_id, node_meta in info['nodes'].items():
        pdisks = node_meta['pdisks']
        for pdisk in pdisks:
            try:
                if not use_in_memory_pdisks_flag():
                    os.remove(pdisk)
            except IOError:
                pass

    if arguments.ydb_working_dir:
        try:
            shutil.rmtree(arguments.ydb_working_dir)
        except Exception:
            pass


def start(arguments):
    recipe = Recipe(arguments)
    info = recipe.read_metafile()
    for node_id, node_meta in info['nodes'].items():
        files = {}
        if node_meta['stderr_file'] is not None and os.path.exists(node_meta['stderr_file']):
            files = {
                'stderr_file': node_meta['stderr_file'],
                'stdout_file': node_meta['stdout_file'],
            }

        daemon = Daemon(
            node_meta['command'],
            node_meta['cwd'],
            timeout=5,
            **files
        )

        daemon.start()
        info['nodes'][node_id]['pid'] = daemon.daemon.process.pid

    recipe.write_metafile(info)


def stop(arguments):
    _stop_instances(arguments)


def update(arguments):
    stop(arguments)
    start(arguments)


def cleanup(arguments):
    for func in (_stop_instances, _cleanup_working_dir):
        func(
            arguments
        )


def produce_arguments(args):
    parser = argparse.ArgumentParser()
    parser.add_argument("--use-packages", action="store", default=None)
    parser.add_argument("--suppress-version-check", action='store_true', default=False)
    parser.add_argument("--ydb-working-dir", action="store")
    parser.add_argument("--debug-logging", nargs='*')
    parser.add_argument("--enable-pq", action='store_true', default=False)
    parser.add_argument("--fixed-ports", action='store_true', default=False)
    parser.add_argument("--base-port-offset", action="store", type=int, default=0)
    parser.add_argument("--pq-client-service-type", action='append', default=[])
    parser.add_argument("--enable-pqcd", action='store_true', default=False)
    parser.add_argument("--enable-http-proxy", action='store_true', default=False)
    parser.add_argument("--enable-sqs-topic-api", action='store_true', default=False)
    parser.add_argument("--config-path", action="store")
    parsed, _ = parser.parse_known_args(args)
    arguments = EmptyArguments()
    arguments.suppress_version_check = parsed.suppress_version_check
    arguments.ydb_working_dir = parsed.ydb_working_dir
    arguments.fixed_ports = parsed.fixed_ports
    arguments.base_port_offset = parsed.base_port_offset
    if parsed.use_packages is not None:
        arguments.use_packages = parsed.use_packages
    if parsed.debug_logging:
        arguments.debug_logging = parsed.debug_logging
    arguments.enable_pq = parsed.enable_pq
    arguments.pq_client_service_types = parsed.pq_client_service_type
    arguments.enable_pqcd = parsed.enable_pqcd
    arguments.enable_http_proxy = parsed.enable_http_proxy
    arguments.enable_sqs_topic_api = parsed.enable_sqs_topic_api
    arguments.config_path = parsed.config_path
    return arguments


def start_recipe(args):
    arguments = produce_arguments(args)
    return deploy(arguments)


def stop_recipe(args):
    arguments = produce_arguments(args)
    cleanup(arguments)
