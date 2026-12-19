# -*- coding: utf-8 -*-

import logging
import json
import pytest
import ydb
from ydb._topic_writer.topic_writer import PublicMessage
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.common.wait_for import retry_assertions
from ydb.tests.library.common.issues import issues_without_rbo_fallback
from ydb.core.protos import msgbus_pb2
import requests
from urllib.parse import urlencode
import time
import re


class TestViewer(object):
    BSC_STORAGE_STATS_VALUE_FIELDS = {
        'AvailableGroupsToCreate',
        'AvailableSizeToCreate',
        'CurrentAllocatedSize',
        'CurrentAvailableSize',
        'CurrentGroupsCreated',
        'ImmediateGroupsToCreate',
        'ImmediateSizeToCreate',
    }
    # Pool-derived rows depend on the async BSC snapshot; keep only
    # calculator-prefilled rows in canonical /viewer/cluster output.
    BSC_STORAGE_STATS_STABLE_KEYS = (
        ('mirror-3-dc', 'Type:ROT'),
        ('mirror-3-dc', 'Type:SSD'),
        ('block-4-2', 'Type:ROT'),
        ('block-4-2', 'Type:SSD'),
    )
    BSC_STORAGE_STATS_STABLE_KEY_ORDER = {
        key: index for index, key in enumerate(BSC_STORAGE_STATS_STABLE_KEYS)
    }

    @pytest.fixture(autouse=True, scope='class')
    @classmethod
    def cluster_fixture(cls):
        config = KikimrConfigGenerator(extra_feature_flags={
            'enable_alter_database_create_hive_first': True,
            'enable_topic_transfer': True,
            'enable_script_execution_operations': True,
            'enable_local_bloom_filter_index': True,
            'enable_local_index_as_scheme_object': True,
            'enable_extra_sids_control_for_http_viewer': True,
            'enable_column_statistics': True,
            },
            enable_static_auth=True)
        config.yaml_config['blob_storage_config']['infer_pdisk_slot_count_settings'] = {
            'rot': {
                'unit_size': 4 * 1024**3,
                'max_slots': 16,
            },
        }
        config.yaml_config['domains_config']['security_config']['enforce_user_token_requirement'] = False
        config.yaml_config['domains_config']['security_config']['enforce_user_token_check_requirement'] = True
        config.yaml_config['domains_config']['security_config']['database_allowed_sids'] = ['database']
        config.yaml_config['domains_config']['security_config']['viewer_allowed_sids'] = ['viewer']
        config.yaml_config['domains_config']['security_config']['monitoring_allowed_sids'] = ['monitoring', 'root']
        config.yaml_config['domains_config']['security_config']['administration_allowed_sids'] = ['root']
        cls.cluster = KiKiMR(config)
        cls.cluster.start()
        cls.root_session_id = cls.login_user({'user': 'root', 'password': '1234'}).cookies.get('ydb_session_id')
        cls.root_token = 'Login ' + cls.root_session_id
        cls.database_session_id = ''
        cls.viewer_session_id = ''
        cls.monitoring_session_id = ''
        cls.domain_name = '/' + cls.cluster.domain_name
        cls.dedicated_db = cls.domain_name + "/dedicated_db"
        cls.shared_db = cls.domain_name + "/shared_db"
        cls.serverless_db = cls.domain_name + "/serverless_db"
        cls.cluster.create_database(cls.dedicated_db,
                                    storage_pool_units_count={
                                        'hdd': 1
                                    },
                                    token=cls.root_token)
        cls.cluster.register_and_start_slots(cls.dedicated_db, count=1)
        cls.cluster.wait_tenant_up(cls.dedicated_db, token=cls.root_token)
        cls.cluster.create_hostel_database(cls.shared_db,
                                           storage_pool_units_count={
                                               'hdd': 1
                                           },
                                           token=cls.root_token)
        cls.cluster.register_and_start_slots(cls.shared_db, count=1)
        cls.cluster.wait_tenant_up(cls.shared_db, token=cls.root_token)
        cls.cluster.create_serverless_database(cls.serverless_db, cls.shared_db, token=cls.root_token)
        cls.cluster.wait_tenant_up(cls.serverless_db, token=cls.root_token)
        cls.databases = [cls.domain_name, cls.dedicated_db, cls.shared_db, cls.serverless_db]
        cls.databases_and_no_database = ['no-database', cls.domain_name, cls.dedicated_db, cls.shared_db, cls.serverless_db]
        cls.csrf_token = 'test-csrf-token'
        cls.default_headers = {
            'Cookie': 'ydb_session_id=' + cls.root_session_id + '; csrf_token=' + cls.csrf_token,
            'X-CSRF-Token': cls.csrf_token,
        }
        cls.wait_for_cluster_ready()
        cls.setup_group_size_in_units()
        yield
        cls.cluster.stop()

    @classmethod
    def login_user(cls, request):
        return requests.post("http://localhost:%s/login" % cls.cluster.nodes[1].mon_port, json=request)

    @classmethod
    def _split_cookies_from_headers(cls, headers):
        if not headers or 'Cookie' not in headers:
            return headers, {}
        headers = dict(headers)
        cookie_str = headers.pop('Cookie')
        cookies = {}
        for part in cookie_str.split(';'):
            part = part.strip()
            if '=' in part:
                name, value = part.split('=', 1)
                cookies[name.strip()] = value.strip()
        return headers, cookies

    @classmethod
    def make_cookie_headers(cls, session_id):
        return {
            'Cookie': 'ydb_session_id=' + session_id + '; csrf_token=' + cls.csrf_token,
            'X-CSRF-Token': cls.csrf_token,
        }

    @classmethod
    def call_viewer_api_get(cls, url, headers=None):
        if headers is None:
            headers = cls.default_headers
        headers, cookies = cls._split_cookies_from_headers(headers)
        port = cls.cluster.nodes[1].mon_port
        return requests.get("http://localhost:%s%s" % (port, url), headers=headers, cookies=cookies)

    @classmethod
    def call_viewer_api_post(cls, url, body=None, headers=None):
        if headers is None:
            headers = cls.default_headers
        headers, cookies = cls._split_cookies_from_headers(headers)
        port = cls.cluster.nodes[1].mon_port
        return requests.post("http://localhost:%s%s" % (port, url), json=body, headers=headers, cookies=cookies)

    @classmethod
    def call_viewer_api_delete(cls, url, headers=None):
        if headers is None:
            headers = cls.default_headers
        headers, cookies = cls._split_cookies_from_headers(headers)
        port = cls.cluster.nodes[1].mon_port
        return requests.delete("http://localhost:%s%s" % (port, url), headers=headers, cookies=cookies)

    @classmethod
    def get_result(cls, result):
        if result.status_code == 200 and result.headers.get("Content-Type") == "application/json":
            return result.json()
        return {"status_code": result.status_code, "text": result.text}

    @classmethod
    def call_viewer(cls, url, params=None, headers=None):
        if params is None:
            params = {}
        if headers is None:
            headers = cls.default_headers
        return cls.get_result(cls.call_viewer_api_get(url + '?' + urlencode(params), headers))

    @classmethod
    def call_viewer_post(cls, url, params=None, body=None, headers=None):
        if params is None:
            params = {}
        if headers is None:
            headers = cls.default_headers
        return cls.get_result(cls.call_viewer_api_post(url + '?' + urlencode(params), body, headers))

    @classmethod
    def call_viewer_delete(cls, url, params=None, headers=None):
        if params is None:
            params = {}
        if headers is None:
            headers = cls.default_headers
        return cls.get_result(cls.call_viewer_api_delete(url + '?' + urlencode(params), headers))

    @classmethod
    def call_viewer_db(cls, url, params=None):
        if params is None:
            params = {}
        result = {}
        result["no-database"] = cls.call_viewer(url, params)
        for name in cls.databases:
            params["database"] = name
            result[name] = cls.call_viewer(url, params)
        return result

    @classmethod
    def get_viewer_db(cls, url, params=None):
        if params is None:
            params = {}
        return cls.call_viewer_db(url, params)

    @classmethod
    def call_viewer_db_not_domain(cls, url, params=None):
        if params is None:
            params = {}
        result = {}
        for name in cls.databases:
            if name == cls.domain_name:
                continue
            params["database"] = name
            result[name] = cls.call_viewer(url, params)
        return result

    @classmethod
    def get_viewer_db_not_domain(cls, url, params=None):
        if params is None:
            params = {}
        return cls.call_viewer_db_not_domain(url, params)

    @classmethod
    def get_viewer(cls, url, params=None, headers=None):
        if params is None:
            params = {}
        if headers is None:
            headers = cls.default_headers
        return cls.call_viewer(url, params, headers)

    @classmethod
    def post_viewer(cls, url, params=None, body=None, headers=None):
        if params is None:
            params = {}
        if headers is None:
            headers = cls.default_headers
        return cls.call_viewer_post(url, params, body, headers)

    @classmethod
    def delete_viewer(cls, url, params=None):
        if params is None:
            params = {}
        return cls.call_viewer_delete(url, params)

    @classmethod
    def _make_request(cls, method, url, headers=None, **kwargs):
        if headers is None:
            headers = cls.default_headers
        headers, cookies = cls._split_cookies_from_headers(headers)
        return method(url, headers=headers, cookies=cookies, **kwargs)

    @classmethod
    def wait_for_cluster_ready(cls):
        wait_time = 0
        max_wait_time = 300
        for node_id, node in cls.cluster.nodes.items():
            while wait_time < max_wait_time:
                all_good = False
                while True:
                    try:
                        print("Waiting for node %s to be ready" % node_id)
                        result_counter = cls.get_result(cls._make_request(requests.get, "http://localhost:%s/viewer/simple_counter?max_counter=1&period=1" % node.mon_port))
                        if result_counter['status_code'] != 200:
                            break
                        result = cls.get_result(cls._make_request(requests.get, "http://localhost:%s/viewer/sysinfo?node_id=." % node.mon_port))
                        if 'status_code' in result and result.status_code != 200:
                            break
                        if 'SystemStateInfo' not in result or len(result['SystemStateInfo']) == 0:
                            break
                        sys_info = result['SystemStateInfo'][0]
                        if 'Roles' not in sys_info:
                            break
                        if 'MemoryUsed' not in sys_info:
                            break
                        if 'Storage' in sys_info['Roles'] and 'MaxDiskUsage' not in sys_info:
                            break
                        print("Node %s is ready" % node_id)
                        all_good = True
                    except requests.exceptions.ConnectionError:
                        pass
                    break

                if all_good:
                    break
                time.sleep(1)
                wait_time += 1
        cls.call_viewer("/viewer/query", {
            'database': cls.domain_name,
            'query': 'create user database password "2345"'
        })
        cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'grant select on `' + cls.dedicated_db + '` to database;'
        })
        cls.call_viewer("/viewer/query", {
            'database': cls.domain_name,
            'query': 'create user viewer password "3456"'
        })
        cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'grant select on `' + cls.dedicated_db + '` to viewer;'
        })
        cls.call_viewer("/viewer/query", {
            'database': cls.domain_name,
            'query': 'create user monitoring password "4567"'
        })
        cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'grant select on `' + cls.dedicated_db + '` to monitoring;'
        })
        params = {
            'database': cls.serverless_db,
            'query': f"GRANT 'ydb.granular.describe_schema' ON `{cls.serverless_db}` "
                     "TO database, viewer, monitoring;",
            'schema': 'multi',
        }
        response = cls.call_viewer_api_post('/viewer/query?' + urlencode(params))
        assert response.status_code == 200, response.text
        cls.database_session_id = cls.login_user({'user': 'database', 'password': '2345'}).cookies.get('ydb_session_id')
        cls.viewer_session_id = cls.login_user({'user': 'viewer', 'password': '3456'}).cookies.get('ydb_session_id')
        cls.monitoring_session_id = cls.login_user({'user': 'monitoring', 'password': '4567'}).cookies.get('ydb_session_id')
        for database in cls.databases:
            if database != cls.domain_name:
                cls.call_viewer("/viewer/query", {
                    'database': database,
                    'query': 'create table table1(id int64, name text, primary key(id))',
                    'schema': 'multi'
                })
                cls.call_viewer("/viewer/query", {
                    'database': database,
                    'query': 'insert into table1(id, name) values(1, "one")',
                    'schema': 'multi'
                })
                cls.call_viewer("/viewer/query", {
                    'database': database,
                    'query': 'insert into table1(id, name) values(2, "two")',
                    'schema': 'multi'
                })
                cls.call_viewer("/viewer/query", {
                    'database': database,
                    'query': 'insert into table1(id, name) values(3, "three")',
                    'schema': 'multi'
                })
        for database in cls.databases:
            while wait_time < max_wait_time:
                all_good = False
                print("Waiting for database %s to be ready" % database)
                while True:
                    result = cls.get_result(cls._make_request(
                        requests.get,
                        "http://localhost:%s/viewer/tenantinfo?database=%s" %
                        (cls.cluster.nodes[1].mon_port, database)))  # force connect between nodes
                    if 'status_code' in result and result['status_code'] != 200:
                        break
                    if 'CoresUsed' not in result['TenantInfo'][0]:
                        break
                    result = cls.get_result(cls._make_request(
                        requests.get,
                        "http://localhost:%s/viewer/healthcheck?database=%s" %
                        (cls.cluster.nodes[1].mon_port, database)))  # force connect between nodes
                    if 'status_code' in result and result['status_code'] != 200:
                        break
                    if result['self_check_result'] != 'GOOD':
                        break
                    all_good = True
                    break
                if all_good:
                    break
                time.sleep(1)
                wait_time += 1
        while wait_time < max_wait_time:
            all_good = False
            while True:
                result = cls.call_viewer("/viewer/query", {
                    'database': cls.domain_name,
                    'query': 'SELECT * FROM `.sys/ds_vslots`',
                })
                if 'status_code' in result and result['status_code'] != 200:
                    break
                bad = 0
                for vslot in result:
                    if 'State' not in vslot or vslot['State'] != 'OK':
                        bad += 1
                if bad > 0:
                    break
                result = cls.get_result(cls._make_request(
                    requests.get,
                    "http://localhost:%s/storage/groups?fields_required=all" %
                    (cls.cluster.nodes[1].mon_port)))  # force connect between nodes
                if 'status_code' in result and result['status_code'] != 200:
                    break
                if len(result['StorageGroups']) < 5:
                    break
                result = cls.get_result(cls._make_request(
                    requests.get,
                    "http://localhost:%s/viewer/cluster" %
                    (cls.cluster.nodes[1].mon_port)))  # force connect between nodes
                if 'status_code' in result and result['status_code'] != 200:
                    break
                if 'StorageTotal' not in result or result['StorageTotal'] == 0:
                    break
                if 'StorageUsed' not in result or result['StorageUsed'] == 0:
                    break
                all_good = True
                break
            if all_good:
                break
            time.sleep(1)
            wait_time += 1
        print('Wait for cluster to be ready took %s seconds' % wait_time)

    @classmethod
    def test_waiting_for_cluster_ready(cls):
        return {}

    @classmethod
    def setup_group_size_in_units(cls, pool_name='dynamic_storage_pool:1', size_in_units=1):
        "Changes group_size_in_units for all groups in pool"
        cls.cluster.client.set_auth_token(cls.root_token)
        storage_pool = next(p for p in cls.cluster.client.read_storage_pools() if p.Name == pool_name)

        request = msgbus_pb2.TBlobStorageConfigRequest(Domain=1)
        command = request.Request.Command.add().ChangeGroupSizeInUnits
        command.BoxId = storage_pool.BoxId
        command.StoragePoolId = storage_pool.StoragePoolId
        command.ItemConfigGeneration = storage_pool.ItemConfigGeneration
        command.SizeInUnits = size_in_units

        response = cls.cluster.client._send_blob_storage_config_request(request)
        assert response.Success, response.ErrorDescription
        assert all(status.Success for status in response.Status), response

        def get_updated_groups():
            result = cls.get_viewer_normalized("/viewer/groups", {
                'fields_required': 'GroupSizeInUnits,PoolName',
                'filter_group_by': 'PoolName',
                'filter_group': pool_name
            })
            assert result.get('StorageGroups'), result
            assert all(g.get('GroupSizeInUnits') == size_in_units for g in result['StorageGroups']), result

        return retry_assertions(get_updated_groups)

    @classmethod
    def test_whoami_root(cls):
        return cls.get_viewer_normalized("/viewer/whoami")

    @classmethod
    def test_whoami_database(cls):
        return cls.get_viewer_normalized("/viewer/whoami", headers={
            'Cookie': 'ydb_session_id=' + cls.database_session_id,
        })

    @classmethod
    def test_whoami_viewer(cls):
        return cls.get_viewer_normalized("/viewer/whoami", headers={
            'Cookie': 'ydb_session_id=' + cls.viewer_session_id,
        })

    @classmethod
    def test_whoami_monitoring(cls):
        return cls.get_viewer_normalized("/viewer/whoami", headers={
            'Cookie': 'ydb_session_id=' + cls.monitoring_session_id,
        })

    @classmethod
    def test_counter(cls):
        return cls.get_viewer("/viewer/simple_counter", {'max_counter': 1})

    @classmethod
    def replace_values_by_key(cls, data, target_key):
        def can_convert_to_number(s):
            try:
                int(s)
                return True
            except ValueError:
                return False

        def replacement_value(value):
            if isinstance(value, int):
                if value != 0:
                    return "not-zero-number"
            if isinstance(value, float):
                if value != 0:
                    return "not-zero-number"
            if isinstance(value, str):
                if can_convert_to_number(value):
                    if int(value) != 0:
                        return "not-zero-number-text"
                    else:
                        return "0"
                if len(value) > 0:
                    return "text"
            if isinstance(value, dict):
                if len(value.keys()) > 0:
                    return "not-empty-object"
            if isinstance(value, list):
                if len(value) > 0:
                    return "not-empty-array"
            return value

        def replace_recursive(data):
            if isinstance(data, dict):
                return {key: replace_recursive(replacement_value(value) if key in target_key else value)
                        for key, value in data.items()}
            elif isinstance(data, list):
                return [replace_recursive(item) for item in data]
            else:
                return data

        return replace_recursive(data)

    @classmethod
    def replace_types_by_key(cls, data, target_key):
        def replacement_value(value):
            if isinstance(value, int):
                return "number"
            if isinstance(value, float):
                return "number"
            if isinstance(value, str):
                return "text"
            if isinstance(value, dict):
                return "object"
            if isinstance(value, list):
                return "array"
            return value

        def replace_recursive(data):
            if isinstance(data, dict):
                return {key: replace_recursive(replacement_value(value) if key in target_key else value)
                        for key, value in data.items()}
            elif isinstance(data, list):
                return [replace_recursive(item) for item in data]
            else:
                return data

        return replace_recursive(data)

    @classmethod
    def replace_values_by_key_and_value(cls, data, target_key, target_value):
        def replace_recursive(data):
            if isinstance(data, dict):
                return {key: replace_recursive('accepted-value' if key in target_key and value in target_value else value)
                        for key, value in data.items()}
            elif isinstance(data, list):
                return [replace_recursive(item) for item in data]
            else:
                return data

        return replace_recursive(data)

    @classmethod
    def wipe_values_by_key(cls, data, target_key):
        def replace_recursive(data):
            if isinstance(data, dict):
                return {key: replace_recursive('accepted-value' if key in target_key else value)
                        for key, value in data.items()}
            elif isinstance(data, list):
                return [replace_recursive(item) for item in data]
            else:
                return data

        return replace_recursive(data)

    @classmethod
    def delete_keys_recursively(cls, data, keys_to_delete):
        if isinstance(data, dict):
            for key in list(data.keys()):
                if key in keys_to_delete:
                    del data[key]
                else:
                    cls.delete_keys_recursively(data[key], keys_to_delete)
        elif isinstance(data, list):
            for item in data:
                cls.delete_keys_recursively(item, keys_to_delete)

    @classmethod
    def normalize_result(cls, result):
        cls.delete_keys_recursively(result, {'Version',
                                             'version',
                                             'MemoryUsed',
                                             'WriteThroughput',
                                             'ReadThroughput',
                                             'Read',
                                             'Write',
                                             'size_bytes',
                                             'GrpcRequestBytes',
                                             'GrpcResponseBytes',
                                             })
        result = cls.wipe_values_by_key(result, {'LatencyGetFast',
                                                 'LatencyPutTabletLog',
                                                 'LatencyPutUserData',
                                                 })
        replace_with_types = set()
        replace_with_values = set()

        # nodes
        replace_with_types.update({'ClockSkewUs',
                                   'ClockSkewMinUs',
                                   'ClockSkewMaxUs',
                                   'NetworkUtilization',
                                   'NetworkUtilizationMin',
                                   'NetworkUtilizationMax',
                                   'NetworkWriteThroughput',
                                   'PingTimeUs',
                                   'PingTimeMinUs',
                                   'PingTimeMaxUs',
                                   'ReverseClockSkewUs',
                                   'ReversePingTimeUs',
                                   'Utilization',
                                   'BytesWritten',
                                   'ReceiveThroughput',
                                   'SendThroughput',
                                   'UptimeSeconds',
                                   'Usage',
                                   'TotalSessions',
                                   })

        replace_with_values.update({'CpuUsage',
                                    'DiskSpaceUsage',
                                    'DiskSpaceQuotaUsage',
                                    'Address',
                                    'Port',
                                    'port',
                                    'host',
                                    'Host',
                                    'PeerName',
                                    'LoadAverage',
                                    'MemoryStats',
                                    'MemoryTotal',
                                    'MemoryLimit',
                                    'NumberOfCpus',
                                    'CoresUsed',
                                    'CoresTotal',
                                    'RealNumberOfCpus',
                                    'CreateTime',
                                    'MaxDiskUsage',
                                    'Roles',
                                    'ConnectTime',
                                    'Connections',
                                    'ResolveHost',
                                    })

        # info
        replace_with_values.update({'ChangeTime',
                                    'StartTime',
                                    'ResponseTime',
                                    'ResponseDuration',
                                    'ProcessDuration',
                                    })

        # schema
        replace_with_values.update({'CreateStep',
                                    'ACL',
                                    'EffectiveACL',
                                    'CreateTxId',
                                    'PathId',
                                    'PublicKeys',
                                    'HashesInitParams',
                                    })
        replace_with_types.update({'DatabaseSchemaVersion'})

        # groups
        # Fresh reservations make usage depend on asynchronous writes and compaction, including zero values.
        replace_with_types.update({'Used',
                                   'MaxVDiskSlotUsage',
                                   'MaxVDiskRawUsage',
                                   })
        replace_with_values.update({'Available',
                                    'AllocationUnits',
                                    'Limit',
                                    'MaxPDiskUsage',
                                    'MaxNormalizedOccupancy',
                                    })

        # pdisks
        replace_with_values.update({'TotalSize',
                                    'LogUsedSize',
                                    'LogTotalSize',
                                    'SystemSize',
                                    'SlotSize',
                                    'SlotCount',
                                    'EnforcedDynamicSlotSize',
                                    'UserChunkPoolSize',
                                    'PDiskUsage',
                                    })

        result = cls.replace_values_by_key_and_value(result, {'Status'}, {'ACTIVE', 'INACTIVE'})

        # vdisks
        replace_with_types.update({'AllocatedSize',
                                   'VDiskSlotUsage',
                                   'VDiskRawUsage',
                                   })
        replace_with_values.update({'AvailableSize',
                                    'IncarnationGuid',
                                    'InstanceGuid',
                                    'WriteThroughput',
                                    'ReadThroughput',
                                    'StorageSize',
                                    'StorageCount',
                                    'NormalizedOccupancy',
                                    })

        # cluster
        replace_with_values.update({'MapVersions',
                                    'Versions',
                                    'DataCenters',
                                    'Metrics',
                                    'StorageTotal',
                                    'StorageUsed',
                                    'ROT',
                                    })

        # tablets
        replace_with_values.update({'DataSize',
                                    'IndexSize',
                                    })

        # replication
        replace_with_values.update({'connection_string',
                                    'endpoint',
                                    'plan_step',
                                    'tx_id'})

        result = cls.replace_types_by_key(result, replace_with_types)
        result = cls.replace_values_by_key(result, replace_with_values)
        return result

    @classmethod
    def normalize_result_viewer_config(cls, result):
        """Normalize dynamic local cluster settings returned by /viewer/config."""
        return cls.replace_values_by_key(result, {'BackendFileName',
                                                  'MaxInFlight',
                                                  'MaxInFlightBySize',
                                                  'MonitoringPort',
                                                  'NetDataFilePath',
                                                  'NumWorkers',
                                                  'Port',
                                                  'StartupConfigYaml',
                                                  })

    @classmethod
    def normalize_result_healthcheck(cls, result):
        result = cls.replace_values_by_key_and_value(result, ['self_check_result'], ['GOOD', 'DEGRADED', 'MAINTENANCE_REQUIRED', 'EMERGENCY'])
        cls.delete_keys_recursively(result, {'issue_log'})
        return result

    @classmethod
    def normalize_result_database_stats(cls, result):
        if 'status_code' in result:
            return result
        return {
            'DatabaseNodes': result.get('DatabaseNodes'),
            'StorageGroups': result.get('StorageGroups'),
            'StorageNodes': result.get('StorageNodes'),
            'Problems': sorted(result.get('Problems') or []),
        }

    @classmethod
    def get_viewer_database_stats_ready(cls, database):
        tries = 15
        last = {}
        while tries > 0:
            last = cls.get_viewer("/viewer/database_stats", {'database': database})
            if 'status_code' not in last and last.get('StorageGroups', 0) > 0:
                return last
            tries -= 1
            time.sleep(1)
        assert last.get('StorageGroups', 0) > 0, \
            "StorageGroups was not populated in /viewer/database_stats response after 15 retries: %s" % last
        return last

    @classmethod
    def normalize_result_transfer_describe(cls, result):
        cls.delete_keys_recursively(result, ['stats'])
        return result

    @classmethod
    def get_viewer_normalized(cls, url, params=None, headers=None):
        return cls.normalize_result(cls.get_viewer(url, params, headers))

    @classmethod
    def get_viewer_db_normalized(cls, url, params=None):
        return cls.normalize_result(cls.get_viewer_db(url, params))

    @classmethod
    def has_calculated_bsc_storage_stats(cls, result):
        for entry in result.get('StorageStats', []):
            for key in cls.BSC_STORAGE_STATS_VALUE_FIELDS:
                value = entry.get(key)
                if value is None:
                    continue
                try:
                    if int(value) != 0:
                        return True
                except (TypeError, ValueError):
                    continue
        return False

    @classmethod
    def get_viewer_cluster_with_calculated_storage_stats(cls):
        result = {}
        tries = 15
        while tries > 0:
            result = cls.get_viewer("/viewer/cluster")
            if cls.has_calculated_bsc_storage_stats(result):
                return result
            tries -= 1
            time.sleep(1)
        assert cls.has_calculated_bsc_storage_stats(result), \
            "BSC storage stats were not calculated in /viewer/cluster response: %s" % result.get('StorageStats', [])

    @classmethod
    def test_viewer_nodelist(cls):
        result = cls.get_viewer_db_normalized("/viewer/nodelist", {
        })
        return result

    @classmethod
    def test_viewer_nodes(cls):
        result = cls.get_viewer_db_normalized("/viewer/nodes", {
        })
        return result

    @classmethod
    def test_viewer_nodes_all(cls):
        result = cls.get_viewer_db_normalized("/viewer/nodes", {
            'fields_required': 'all'
        })
        return result

    @classmethod
    def test_viewer_storage_nodes_no_database(cls):
        result = cls.get_viewer_normalized("/viewer/nodes", {
            'type': 'storage',
        })
        return result

    @classmethod
    def test_viewer_storage_nodes_no_database_filter_node_id(cls):
        result = cls.get_viewer_normalized("/viewer/nodes", {
            'type': 'storage',
            'node_id': '1',
        })
        return result

    @classmethod
    def test_viewer_storage_nodes(cls):
        result = cls.get_viewer_db_normalized("/viewer/nodes", {
            'type': 'storage',
        })
        return result

    @classmethod
    def test_viewer_storage_nodes_all(cls):
        result = cls.get_viewer_db_normalized("/viewer/nodes", {
            'type': 'storage',
            'fields_required': 'all'
        })
        return result

    @classmethod
    def test_viewer_nodes_group(cls):
        return [
            cls.get_viewer_normalized("/viewer/nodes", {
                'group': 'CapacityAlert'
            }),
            cls.get_viewer_normalized("/viewer/nodes", {
                'filter_group_by': 'CapacityAlert',
                'filter_group': 'GREEN'
            })
        ]

    @classmethod
    def test_viewer_nodes_query_param_parsing(cls):
        """Constructor parsing: filter_group_by alone; group= overrides sort= side effects."""
        base = cls.get_viewer_normalized("/viewer/nodes", {
            'fields_required': 'NodeId',
        })
        assert 'status_code' not in base, base
        base_found = int(base.get('FoundNodes', 0))

        filter_by_only = cls.get_viewer_normalized("/viewer/nodes", {
            'fields_required': 'NodeId',
            'filter_group_by': 'DC',
        })
        assert 'status_code' not in filter_by_only, filter_by_only
        assert int(filter_by_only.get('FoundNodes', 0)) == base_found, (
            f'filter_group_by alone must not filter nodes: expected FoundNodes={base_found}, '
            f'got {filter_by_only.get("FoundNodes")!r}')

        base_fields_required = base.get('FieldsRequired')
        filter_by_only_fields_required = filter_by_only.get('FieldsRequired')
        assert filter_by_only_fields_required == base_fields_required, (
            f'filter_group_by alone must not change FieldsRequired: '
            f'base={base_fields_required!r}, with filter_group_by={filter_by_only_fields_required!r}')

        group_only = cls.get_viewer_normalized("/viewer/nodes", {
            'fields_required': 'NodeId',
            'group': 'DC',
        })
        assert 'status_code' not in group_only, group_only
        group_and_sort = cls.get_viewer_normalized("/viewer/nodes", {
            'fields_required': 'NodeId',
            'group': 'DC',
            'sort': 'Missing',
        })
        assert 'status_code' not in group_and_sort, group_and_sort
        group_only_fields_required = group_only.get('FieldsRequired')
        group_and_sort_fields_required = group_and_sort.get('FieldsRequired')
        assert group_and_sort_fields_required == group_only_fields_required, (
            f'group= must ignore sort= for FieldsRequired: '
            f'group_only={group_only_fields_required!r}, group+sort={group_and_sort_fields_required!r}')
        assert group_and_sort.get('NodeGroups'), group_and_sort

    @classmethod
    def test_viewer_nodes_invalid_presentation_field_names(cls):
        """Unknown group/sort/filter_group_by field names are rejected with 400."""
        bogus = 'BogusFieldName'
        cases = (
            ({'group': bogus}, 'group'),
            ({'sort': bogus}, 'sort'),
            ({'filter_group_by': bogus, 'filter_group': 'x'}, 'filter_group_by'),
            ({'filter_group_by': bogus}, 'filter_group_by'),
        )
        for extra, param in cases:
            response = cls.get_viewer('/viewer/nodes', {
                'fields_required': 'NodeId',
                **extra,
            })
            assert response.get('status_code') == 400, (param, response)
            assert param in response.get('text', '') and bogus in response.get('text', ''), (
                param, response.get('text'), response)

    @classmethod
    def test_storage_groups(cls):
        result = cls.normalize_result(cls.get_viewer("/viewer/groups", {
            'fields_required': 'all'
        }))

        group_size_only = cls.get_viewer_normalized("/viewer/groups", {
            'fields_required': 'GroupSizeInUnits',
        })
        group_size_only_groups = group_size_only.get('StorageGroups', [])
        assert group_size_only_groups, group_size_only
        assert all('GroupSizeInUnits' in group for group in group_size_only_groups), group_size_only
        assert all('VDisks' not in group for group in group_size_only_groups), group_size_only

        whiteboard_only = cls.get_viewer_normalized("/viewer/groups", {
            'whiteboard_only': 'true',
            'filter_group_by': 'PoolName',
            'filter_group': 'dynamic_storage_pool:1',
        })
        whiteboard_only_groups = whiteboard_only.get('StorageGroups', [])
        assert whiteboard_only_groups, whiteboard_only
        assert all(
            group.get('GroupSizeInUnits', 0) > 0
            for group in whiteboard_only_groups
        ), whiteboard_only
        for group in whiteboard_only_groups:
            vdisks = group.get('VDisks', [])
            assert vdisks, group
            assert all(
                vdisk.get('Whiteboard', {}).get('GroupSizeInUnits') == group['GroupSizeInUnits']
                for vdisk in vdisks
            ), group

        result['GroupSizeInUnitsChecks'] = {
            'GroupSizeOnly': {
                'AllGroupsHaveField': True,
                'HasNestedDiskData': False,
            },
            'WhiteboardOnly': {
                'AllGroupsHaveNonZeroSize': True,
                'AllGroupsMatchVDisks': True,
            },
        }
        return result

    @classmethod
    def check_storage_groups_restricted_to_database_pools(cls, database, storage_database):
        def group_ids(params, headers=None):
            result = cls.get_viewer('/storage/groups', params, headers=headers)
            assert 'status_code' not in result, result
            return {int(group['GroupId']) for group in result.get('StorageGroups') or []}

        own_groups = group_ids({'database': storage_database})
        assert own_groups, 'the database must have storage groups'
        assert group_ids({}) - own_groups, 'the cluster must have storage groups outside the database pools'
        own_group = min(own_groups)
        cases = (
            # List all groups of the database with the default fields.
            {},
            # Select a known group of the database, as the UI does when opening its details.
            {'group_id': str(own_group)},
            # Explicitly request GroupId without naming PoolName; database filtering must still apply.
            {'fields_required': 'GroupId'},
        )
        users = {
            'database': cls.make_cookie_headers(cls.database_session_id),
            'viewer': cls.make_cookie_headers(cls.viewer_session_id),
            'monitoring': cls.make_cookie_headers(cls.monitoring_session_id),
            'root': cls.default_headers,
        }
        for whiteboard_only in (0, 1):
            for user, headers in users.items():
                for extra_params in cases:
                    params = {'database': database, 'whiteboard_only': whiteboard_only, **extra_params}
                    groups = group_ids(params, headers)
                    if 'group_id' in extra_params:
                        expected_groups = {own_group}
                    else:
                        expected_groups = own_groups
                    assert groups == expected_groups, (user, params, groups, expected_groups)

    # Dedicated database requests return only groups from that database's storage pools.
    @classmethod
    def test_storage_groups_restricted_to_database_pools_for_dedicated_database(cls):
        cls.check_storage_groups_restricted_to_database_pools(cls.dedicated_db, cls.dedicated_db)

    # Serverless requests return groups from shared storage pools without requiring access to the shared database.
    @classmethod
    def test_storage_groups_restricted_to_database_pools_for_serverless_database(cls):
        cls.check_storage_groups_restricted_to_database_pools(cls.serverless_db, cls.shared_db)

    # A strict database user is allowed to filter groups by group_id/node_id/pdisk_id, and every such
    # filter is validated against the storage of the database, so the handler has to fetch GroupId,
    # NodeId and PDiskId from BS controller. GroupId is a part of the response anyway, but the disks
    # behind a group are cluster-level data, so they must not be rendered for such a user - unlike
    # the response of a viewer+ user.
    @classmethod
    def test_storage_groups_pdisk_fields_hidden_for_database_user(cls):
        def disks_of_groups(response):
            if 'status_code' in response:
                return response

            def vdisk_disks(vdisk):
                disks = {key: vdisk[key] for key in ('VDiskId', 'NodeId') if key in vdisk}
                if 'PDisk' in vdisk:
                    disks['PDisk'] = {'PDiskId': (vdisk['PDisk'] or {}).get('PDiskId')}
                return disks

            return {
                'StorageGroups': [
                    {
                        'GroupId': group.get('GroupId'),
                        'VDisks': [vdisk_disks(vdisk) for vdisk in group.get('VDisks') or []],
                    }
                    for group in response.get('StorageGroups') or []
                ],
            }

        base_params = {
            'database': cls.dedicated_db,
            'fields_required': 'VDisk,PDisk,NodeId,PDiskId',
        }
        # The ids to filter by are taken from the actual response of the database, so they end up
        # canonized together with the request of every case below.
        probe = cls.get_viewer("/storage/groups", base_params)
        probe_group = next(iter(probe.get('StorageGroups') or []), {})
        probe_vdisk = next(iter(probe_group.get('VDisks') or []), {})
        # PDiskId is reported as "<node_id>-<pdisk_id>", but the filter takes the local id only
        pdisk_id = str((probe_vdisk.get('PDisk') or {}).get('PDiskId') or '').rsplit('-', 1)[-1]

        cases = [
            base_params,
            {**base_params, 'group_id': str(probe_group.get('GroupId'))},
            {**base_params, 'node_id': str(probe_vdisk.get('NodeId'))},
            {**base_params, 'pdisk_id': pdisk_id},
        ]
        users = {
            'database': cls.make_cookie_headers(cls.database_session_id),
            'root': cls.default_headers,
        }
        return [
            {
                'request': "/storage/groups?" + urlencode(params, safe='/,'),
                'user': user,
                'response': disks_of_groups(cls.get_viewer("/storage/groups", params, headers=headers)),
            }
            for params in cases
            for user, headers in users.items()
        ]

    @classmethod
    def test_viewer_groups_group_by_pool_name(cls):
        return [
            cls.get_viewer_normalized("/viewer/groups", {
                'group': 'PoolName'
            }),
            cls.get_viewer_normalized("/viewer/groups", {
                'filter_group_by': 'PoolName',
                'filter_group': 'static'
            })
        ]

    @classmethod
    def test_viewer_groups_group_by_capacity_alert(cls):
        return [
            cls.get_viewer_normalized("/viewer/groups", {
                'group': 'CapacityAlert'
            }),
            cls.get_viewer_normalized("/viewer/groups", {
                'filter_group_by': 'CapacityAlert',
                'filter_group': 'GREEN',
                'fields_required': 'AllocationUnits,BridgeMode,BridgeSyncStatus',
                'ui64': 'true',
            })
        ]

    @classmethod
    def test_viewer_groups_sort_by_vdisk_slot_usage_with_allocation_units(cls):
        def request_and_check(fields_required):
            result = cls.get_viewer("/viewer/groups", {
                'fields_required': fields_required,
                'sort': '-MaxVDiskSlotUsage',
                'limit': 1,
            })
            assert 'status_code' not in result, result
            assert not result.get('NeedFilter'), result
            assert not result.get('NeedSort'), result
            assert not result.get('NeedLimit'), result
            assert result.get('Problems', []) == [], result
            groups = result.get('StorageGroups', [])
            assert len(groups) == 1, result
            assert 'MaxVDiskSlotUsage' in groups[0], result
            return {
                'FoundGroups': result.get('FoundGroups'),
                'ReturnedGroups': len(groups),
                'HasMaxVDiskSlotUsage': 'MaxVDiskSlotUsage' in groups[0],
                'NeedFilter': result.get('NeedFilter', False),
                'NeedSort': result.get('NeedSort', False),
                'NeedLimit': result.get('NeedLimit', False),
                'Problems': result.get('Problems', []),
            }

        return {
            'without_allocation_units': request_and_check('MaxVDiskSlotUsage'),
            'with_allocation_units': request_and_check('AllocationUnits,MaxVDiskSlotUsage'),
        }

    @classmethod
    def test_viewer_groups_allocation_units_without_pool_name(cls):
        return cls.get_viewer_normalized("/viewer/groups", {
            'fields_required': 'AllocationUnits',
        })

    @classmethod
    def test_viewer_groups_with_invalid_database(cls):
        # Test that the endpoint doesn't crash when provided with an invalid database
        result = cls.call_viewer("/viewer/groups", {
            'database': '/invalid_database_name_that_does_not_exist',
        })
        return result

    @classmethod
    def test_viewer_content_and_tabletcounters_missing_params(cls):
        """Stable 400 for missing path / tablet selector (avoid browse / scheme timeouts)."""
        result = {}
        result['content_no_path'] = cls.get_viewer("/viewer/content", {
            'database': cls.dedicated_db,
        })
        result['content_whitespace_path'] = cls.get_viewer("/viewer/content", {
            'database': cls.dedicated_db,
            'path': '   ',
        })
        result['tabletcounters_no_path_no_tablet'] = cls.get_viewer("/viewer/tabletcounters", {
            'database': cls.dedicated_db,
        })
        assert result['content_no_path'].get('status_code') == 400, result['content_no_path']
        assert "Parameter 'path' is required" in result['content_no_path'].get('text', ''), result['content_no_path']
        assert result['content_whitespace_path'].get('status_code') == 400, result['content_whitespace_path']
        assert "Parameter 'path' is required" in result['content_whitespace_path'].get('text', ''), result['content_whitespace_path']
        assert result['tabletcounters_no_path_no_tablet'].get('status_code') == 400, result['tabletcounters_no_path_no_tablet']
        assert (
            "Parameter 'path' or 'tablet_id' is required" in result['tabletcounters_no_path_no_tablet'].get('text', '')
        ), result['tabletcounters_no_path_no_tablet']
        return result

    @classmethod
    def test_viewer_sysinfo(cls):
        result = cls.get_viewer_normalized("/viewer/sysinfo")
        return result

    @pytest.mark.parametrize('node_ids', ['1,1', '1,2,1', '0,1,.'])
    # Node 2 is absent in this cluster; 0 and '.' refer to the HTTP server's node 1.
    def test_viewer_sysinfo_duplicate_node_ids(self, node_ids):
        url = 'http://localhost:%s/viewer/sysinfo' % self.cluster.nodes[1].mon_port

        # Viewer returns HTTP 200 even on its timeout, so the client must time out first.
        try:
            response = self._make_request(requests.get, url, params={
                'node_id': node_ids,
                'timeout': 10000,  # Viewer timeout in milliseconds.
            }, timeout=5)  # HTTP client timeout in seconds.
        except requests.exceptions.Timeout:
            pytest.fail('Viewer did not respond within 5 seconds for node_id=%s' % node_ids)

        response.raise_for_status()
        result = response.json()

        assert sorted(node['NodeId'] for node in result['SystemStateInfo']) == [1], result

    @classmethod
    def test_viewer_vdiskinfo(cls):
        return cls.get_viewer_normalized("/viewer/vdiskinfo")

    @classmethod
    def test_viewer_pdiskinfo(cls):
        return cls.get_viewer_normalized("/viewer/pdiskinfo")

    @classmethod
    def test_viewer_bsgroupinfo(cls):
        return cls.get_viewer_normalized("/viewer/bsgroupinfo")

    @classmethod
    def test_viewer_tabletinfo(cls):
        result = {}
        result['totals'] = cls.get_viewer_db_normalized("/viewer/tabletinfo", {
            'group': 'Type',
            'enums': 'true',
        })
        for name in cls.databases_and_no_database:
            result['totals'][name]['TabletStateInfo'].sort(key=lambda x: x['Type'])
        result['detailed'] = cls.get_viewer_db_normalized("/viewer/tabletinfo")
        for name in cls.databases_and_no_database:
            result['detailed'][name]['TabletStateInfo'].sort(key=lambda x: x['TabletId'])
        return result

    @classmethod
    def test_viewer_tabletinfo_path_with_foreign_node_id(cls):
        """node_id outside the database leaves the whiteboard node filter empty, so the handler
        replies right away and never builds the request - it must not use it afterwards."""
        database_nodes = {node['Id'] for node in cls.get_viewer("/viewer/nodelist", {
            'database': cls.dedicated_db,
        })}
        cluster_nodes = {node['Id'] for node in cls.get_viewer("/viewer/nodelist")}
        foreign_nodes = cluster_nodes - database_nodes
        assert foreign_nodes, 'no node outside %s: %s' % (cls.dedicated_db, cluster_nodes)

        result = cls.get_viewer("/viewer/tabletinfo", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db,
            'node_id': min(foreign_nodes),
        })
        assert 'status_code' not in result, result

    @classmethod
    def test_viewer_describe(cls):
        result = {}
        for name in cls.databases:
            result[name] = cls.get_viewer_normalized("/viewer/describe", {
                'database': name,
                'path': name
                })
        return result

    @classmethod
    def test_viewer_cluster(cls):
        result = cls.get_viewer_cluster_with_calculated_storage_stats()
        result = cls.normalize_result(result)
        cls.delete_keys_recursively(result, cls.BSC_STORAGE_STATS_VALUE_FIELDS)
        if 'StorageStats' in result:
            stable_key_order = cls.BSC_STORAGE_STATS_STABLE_KEY_ORDER

            def get_storage_stats_key(entry):
                return (entry.get('ErasureSpecies'), entry.get('PDiskFilter'))

            result['StorageStats'] = sorted(
                (
                    entry for entry in result['StorageStats']
                    if get_storage_stats_key(entry) in stable_key_order
                ),
                key=lambda entry: stable_key_order[get_storage_stats_key(entry)],
            )
        return result

    @classmethod
    def test_viewer_tenantinfo(cls):
        result = {}
        tries = 15
        all_ready = False
        while tries > 0:
            result = cls.get_viewer_db_normalized("/viewer/tenantinfo")
            all_ready = True
            for name in cls.databases_and_no_database:
                tenant_info = result[name].get('TenantInfo', [{}])
                if tenant_info and 'CoresUsed' not in tenant_info[0]:
                    all_ready = False
                    break
            if all_ready:
                break
            tries -= 1
            time.sleep(1)
        assert all_ready, "CoresUsed was not populated in /viewer/tenantinfo response after %d retries" % 15
        for name in cls.databases_and_no_database:
            result[name]['TenantInfo'].sort(key=lambda x: x['Name'])
        return result

    @classmethod
    def test_viewer_tenantinfo_disk_space_quota(cls):
        # not canonized: usage depends on the data written by other tests
        for name in cls.databases:
            tenants = []
            for _ in range(15):
                result = cls.get_viewer("/viewer/tenantinfo", {'database': name, 'storage': 'true'})
                tenants = [t for t in result.get('TenantInfo', []) if t.get('Name') == name]
                if tenants and 'DiskSpaceQuotaUsage' in tenants[0]:
                    break
                time.sleep(1)
            assert tenants, "no TenantInfo for %s in /viewer/tenantinfo response" % name
            tenant = tenants[0]
            usage = tenant.get('DiskSpaceQuotaUsage')
            assert usage is not None, "no DiskSpaceQuotaUsage for %s: %s" % (name, tenant)
            assert usage.get('Mode') == 'MODE_OVERALL', usage
            entries = usage.get('Entries', [])
            assert len(entries) == 1, usage
            assert 'Usage' in entries[0], usage
            # no limit is an explicit zero, a missing field would mean an unknown threshold
            for key in ('SoftQuota', 'HardQuota'):
                assert key in entries[0], usage
                assert int(entries[0][key]) == 0, usage
            # DomainState contains only the flags that are set, and nothing blocks writes here
            for flag in ('DiskQuotaExceeded', 'StorageSpaceExhausted', 'SmallBlobsQuotaExceeded'):
                assert not tenant.get('DomainState', {}).get(flag, False), tenant['DomainState']
            # no quotas configured, so there is no limit
            for tables_storage in tenant.get('TablesStorage', []):
                for key in ('Limit', 'SoftQuota', 'HardQuota'):
                    assert key not in tables_storage, tenant['TablesStorage']

    @classmethod
    def test_viewer_healthcheck(cls):
        result = cls.get_viewer_db_normalized("/viewer/healthcheck")
        result = cls.normalize_result_healthcheck(result)
        return result

    @classmethod
    def test_viewer_database_stats(cls):
        result = {
            'no-database': cls.normalize_result_database_stats(
                cls.call_viewer("/viewer/database_stats"),
            ),
        }
        for name in (cls.dedicated_db, cls.shared_db, cls.serverless_db):
            result[name] = cls.normalize_result_database_stats(
                cls.get_viewer_database_stats_ready(name),
            )
        return result

    @classmethod
    def test_viewer_acl(cls):
        db = cls.cluster.domain_name
        return cls.get_viewer_db("/viewer/acl", {'path': db})

    @classmethod
    def test_viewer_acl_write(cls):
        result = [
            cls.post_viewer("/viewer/acl", {
                'database': cls.dedicated_db,
                'path': cls.dedicated_db
            }, {
                'AddAccess': [{
                    'Subject': 'user1',
                    'AccessRights': ['Read']
                }]
            }),
            cls.get_viewer("/viewer/acl", {
                'database': cls.dedicated_db,
                'path': cls.dedicated_db
            }),
            cls.post_viewer("/viewer/acl", {
                'database': cls.dedicated_db,
                'path': cls.dedicated_db
            }, {
                'RemoveAccess': [{
                    'Subject': 'user1',
                    'AccessRights': ['Read']
                }]
            }),
            cls.get_viewer("/viewer/acl", {
                'database': cls.dedicated_db,
                'path': cls.dedicated_db
            }),
            cls.post_viewer("/viewer/acl", {
                'database': cls.dedicated_db,
                'path': cls.dedicated_db
            }, {
                'ChangeOwnership': {
                    'Subject': 'user1',
                }
            }),
            cls.get_viewer("/viewer/acl", {
                'database': cls.dedicated_db,
                'path': cls.dedicated_db
            })]

        # An explicit InheritanceType posted to /viewer/acl must be reconstructed
        # exactly, so a AddAccess -> RemoveAccess round trip removes the original ACE.
        for inheritance_type in ['None', 'Object', 'Container', 'Only', 'Inherit']:
            result.append(cls.post_viewer("/viewer/acl", {
                'database': cls.dedicated_db,
                'path': cls.dedicated_db
            }, {
                'AddAccess': [{
                    'Subject': 'user1',
                    'AccessRights': ['Read'],
                    'InheritanceType': [inheritance_type]
                }]
            }))
            result.append(cls.get_viewer("/viewer/acl", {
                'database': cls.dedicated_db,
                'path': cls.dedicated_db
            }))
            result.append(cls.post_viewer("/viewer/acl", {
                'database': cls.dedicated_db,
                'path': cls.dedicated_db
            }, {
                'RemoveAccess': [{
                    'Subject': 'user1',
                    'AccessRights': ['Read'],
                    'InheritanceType': [inheritance_type]
                }]
            }))

        result.append(cls.get_viewer("/viewer/acl", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db
        }))

        return result

    @classmethod
    def test_viewer_acl_write_invalid(cls):
        return cls.post_viewer("/viewer/acl", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db
        }, headers={
            'Cookie': 'ydb_session_id=XXX; csrf_token=' + cls.csrf_token,
            'X-CSRF-Token': cls.csrf_token,
        }, body={
            'AddAccess': [{
                'Subject': 'userX',
                'AccessRights': ['Full']
            }]
        })

    @classmethod
    def test_viewer_autocomplete(cls):
        result = {}
        result['empty'] = cls.get_viewer_db("/viewer/autocomplete", {'prefix': ''})
        result['root'] = cls.get_viewer_db("/viewer/autocomplete", {'prefix': '/Root'})
        result['dedicated_db'] = cls.get_viewer_db("/viewer/autocomplete", {'prefix': 'dedicated_db'})
        result['root_dedicated_db'] = cls.get_viewer_db("/viewer/autocomplete", {'prefix': '/Root/dedicated_db'})
        result['tab'] = cls.get_viewer_db("/viewer/autocomplete", {'prefix': 'tab'})
        result['table1'] = cls.get_viewer_db("/viewer/autocomplete", {'prefix': 'table1'})
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return result

    @classmethod
    def test_viewer_check_access(cls):
        db = cls.cluster.domain_name
        return cls.get_viewer_db("/viewer/check_access", {'path': db, 'permissions': 'read'})

    @classmethod
    def test_viewer_query(cls):
        result = cls.get_viewer_db("/viewer/query", {'query': 'select 7*6', 'schema': 'multi'})
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return result

    @classmethod
    def test_viewer_query_from_table(cls):
        result = cls.get_viewer_db_not_domain("/viewer/query", {'query': 'select * from table1', 'schema': 'multi'})
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return result

    @classmethod
    def test_viewer_query_from_table_different_schemas(cls):
        result = {}
        for schema in ['classic', 'multi', 'modern', 'ydb', 'ydb2']:
            result[schema] = cls.get_viewer("/viewer/query", {
                'database': cls.dedicated_db,
                'query': 'select * from table1',
                'schema': schema
                })
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return result

    @classmethod
    def test_viewer_query_issue_13757(cls):
        result = cls.get_viewer_db("/viewer/query", {
            'query': 'SELECT CAST(<|one:"8912", two:42|> AS Struct<two:Utf8, three:Date?>);',
            'schema': 'multi'
        })
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return result

    @classmethod
    def test_viewer_query_issue_13945(cls):
        result = cls.get_viewer_db("/viewer/query", {
            'query': 'SELECT AsList();',
            'schema': 'multi'
        })
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return result

    @classmethod
    def normalize_rbo_fallback_issues(cls, value):
        if isinstance(value, list):
            return [cls.normalize_rbo_fallback_issues(item) for item in value]
        if not isinstance(value, dict):
            return value
        result = {}
        for key, item in value.items():
            if key == 'issues' and isinstance(item, list):
                normalized = issues_without_rbo_fallback(item)
            else:
                normalized = cls.normalize_rbo_fallback_issues(item)
            # Protobuf JSON omits empty issue fields. Preserve existing empty
            # fields, and drop only those made empty by removing fallback notes.
            if key == 'issues' and item and not normalized:
                continue
            result[key] = normalized
        return result

    @classmethod
    def test_viewer_query_issues_printing(cls):
        result = cls.get_viewer_db("/viewer/query", {
            'query': '$y = SELECT CAST(1 AS Uint32) + 1 AS Data; SELECT CAST(Data AS List<List<Int32>>) FROM $y',
            'schema': 'multi'
        })
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return cls.normalize_rbo_fallback_issues(result)

    @classmethod
    def test_pqrb_tablet(cls):
        response_create_topic = cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'CREATE TOPIC IF NOT EXISTS topic1(CONSUMER consumer1)',
            'schema': 'multi'
        })

        response_tablet_info = cls.call_viewer("/viewer/tabletinfo", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db + '/topic1',
            'enums': 'true'
        })
        result = {
            'response_create_topic': response_create_topic,
            'response_tablet_info': response_tablet_info,
        }
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return cls.replace_values_by_key(result, ['ResponseTime',
                                                  'ChangeTime',
                                                  'HiveId',
                                                  'NodeId',
                                                  'TabletId',
                                                  'PathId',
                                                  'SchemeShard',
                                                  ])

    @classmethod
    def test_viewer_nodes_issue_14992(cls):
        response_group_by = cls.get_viewer_normalized("/viewer/nodes", {
            'group': 'Uptime'
        })
        response_group = cls.get_viewer_normalized("/viewer/nodes", {
            'filter_group_by': 'Uptime',
            'filter_group' : response_group_by['NodeGroups'][0]['GroupName'],
        })
        result = {
            'response_group_by': response_group_by,
            'response_group': response_group,
        }
        return result

    @classmethod
    def test_operations_list(cls):
        return cls.get_viewer_normalized("/operation/list", {
            'database': cls.dedicated_db,
            'kind': 'import/s3'
        })

    @classmethod
    def test_operations_list_page(cls):
        return cls.get_viewer_normalized("/operation/list", {
            'database': cls.dedicated_db,
            'kind': 'import/s3',
            'offset': 50,
            'limit': 50
        })

    @classmethod
    def test_operations_list_page_bad(cls):
        return cls.get_viewer_normalized("/operation/list", {
            'database': cls.dedicated_db,
            'kind': 'import/s3',
            'offset': 10,
            'limit': 50
        })

    @classmethod
    def test_scheme_directory(cls):
        result = {}
        result["1-get"] = cls.get_viewer_normalized("/scheme/directory", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db
            })
        result["2-post"] = cls.post_viewer("/scheme/directory", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db + '/test_dir'
            })
        result["3-get"] = cls.get_viewer_normalized("/scheme/directory", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db
            })
        result["4-delete"] = cls.delete_viewer("/scheme/directory", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db + '/test_dir'
            })
        result["5-get"] = cls.get_viewer_normalized("/scheme/directory", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db
            })
        return result

    @classmethod
    def test_topic_data(cls):
        grpc_port = cls.cluster.nodes[1].grpc_port

        cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'CREATE TOPIC topic2',
            'schema': 'multi'
        })

        endpoint = "localhost:{}".format(grpc_port)
        driver = ydb.Driver(endpoint=endpoint, database=cls.dedicated_db, oauth=None)
        driver.wait(10, fail_fast=True)

        def write(writer, message_pattern, close=True):
            writer.write(["{}-{}".format(message_pattern, i) for i in range(10)])
            writer.flush()
            if close:
                writer.close()

        writer = driver.topic_client.writer('topic2', producer_id="12345")
        write(writer, "message", False)

        # Also write one messagewith metadata
        message_w_meta = PublicMessage(data="message_with_meta", metadata_items={"key1": "value1", "key2": "value2"})
        writer.write(message_w_meta)
        writer.close()

        writer_compressed = driver.topic_client.writer('topic2', producer_id="12345", codec=2)
        write(writer_compressed, "compressed-message")
        writer_compressed.close()

        topic_path = '{}/topic2'.format(cls.dedicated_db)

        response = cls.call_viewer("/viewer/topic_data", {
            'database': cls.dedicated_db,
            'path': topic_path,
            'partition': '0',
            'offset': '0',
            'limit': '5'
        })

        response_w_meta = cls.call_viewer("/viewer/topic_data", {
            'database': cls.dedicated_db,
            'path': topic_path,
            'partition': '0',
            'offset': '10',
            'limit': '1'
        })
        response_compressed = cls.call_viewer("/viewer/topic_data", {
            'database': cls.dedicated_db,
            'path': topic_path,
            'partition': '0',
            'offset': '11',
            'limit': '5'
        })

        response_last = cls.call_viewer("/viewer/topic_data", {
            'database': cls.dedicated_db,
            'path': topic_path,
            'partition': '0',
            'offset': '20',
            'limit': '5'
        })

        response_short_msg = cls.call_viewer("/viewer/topic_data", {
            'database': cls.dedicated_db,
            'path': topic_path,
            'partition': '0',
            'offset': '20',
            'limit': '1',
            'message_size_limit': '5'
        })

        response_no_part = cls.call_viewer("/viewer/topic_data", {
            'database': cls.dedicated_db,
            'path': topic_path,
            'offset': '20'
        })

        response_both_offset_and_ts = cls.call_viewer("/viewer/topic_data", {
            'database': cls.dedicated_db,
            'path': topic_path,
            'partition': '0',
            'offset': '20',
            'read_timestamp': '20'
        })

        response_cut_by_last_offset = cls.call_viewer("/viewer/topic_data", {
            'database': cls.dedicated_db,
            'path': topic_path,
            'partition': '0',
            'offset': '0',
            'last_offset': '3',
            'limit': '10'
        })

        def replace_values(resp):
            res = cls.replace_values_by_key(resp, ['CreateTimestamp',
                                                   'WriteTimestamp',
                                                   'ProducerId',
                                                   'Ip',
                                                   ])
            res = cls.replace_types_by_key(res, ['TimestampDiff'])
            logging.info(res)
            return res

        result = {
            'response_read': replace_values(response),
            'response_metadata': replace_values(response_w_meta),
            'response_compressed': replace_values(response_compressed),
            'response_not_truncated': replace_values(response_last),
            'no_partition': response_no_part,
            'both_offset_and_ts': response_both_offset_and_ts,
            'response_truncated': replace_values(response_short_msg),
            'response_last_offset': replace_values(response_cut_by_last_offset),
        }
        return result

    @classmethod
    def test_topic_data_cdc(cls):
        cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'create table table_test_topic_data_cdc(id int64, name text, primary key(id))',
            'schema': 'multi'
        })

        alter_response = cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': "alter table table_test_topic_data_cdc add changefeed updates_feed WITH (FORMAT = 'JSON', MODE = 'UPDATES', INITIAL_SCAN = TRUE)"
        })

        insert_response = None
        for i in range(3):
            insert_response = cls.call_viewer("/viewer/query", {
                'database': cls.dedicated_db,
                'query': 'insert into table_test_topic_data_cdc(id, name) values(11, "elleven")',
                'schema': 'multi'
            })
            if 'error' in insert_response and insert_response['error']['issue_code'] == 2034:
                continue
            else:
                break

        update_response = cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': "update table_test_topic_data_cdc set name = 'ONE' where id = 1",
            'schema': 'multi'
        })

        topic_path = '{}/table_test_topic_data_cdc/updates_feed'.format(cls.dedicated_db)
        data_response = cls.call_viewer("/viewer/topic_data", {
            'database': cls.dedicated_db,
            'path': topic_path,
            'partition': '0',
            'offset': '0',
            'limit': '3'
        })

        data_response = cls.replace_values_by_key(
            data_response, ['CreateTimestamp', 'WriteTimestamp', 'ProducerId', ]
        )
        data_response = cls.replace_types_by_key(data_response, ['TimestampDiff'])

        final_result = {"alter" : alter_response, "insert" : insert_response, "update" : update_response, "data" : data_response}
        logging.info("Results: {}".format(final_result))
        cls.delete_keys_recursively(final_result, {'Version', 'version'})
        return final_result

    @classmethod
    def test_async_replication_describe(cls):
        grpc_port = cls.cluster.nodes[1].grpc_port
        endpoint = "grpc://localhost:{}/?database={}".format(grpc_port, cls.dedicated_db)

        create_result = cls.get_viewer_normalized("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'CREATE ASYNC REPLICATION `TestAsyncReplication` FOR `TableNotExists` AS `TargetAsyncReplicationTable` WITH (CONNECTION_STRING = "{}")'.format(endpoint),
            'schema': 'multi'
        })

        for i in range(60):
            describe_result = cls.get_viewer_normalized("/viewer/describe_replication", {
                'database': cls.dedicated_db,
                'path': '{}/TestAsyncReplication'.format(cls.dedicated_db),
                'include_stats': 'true',
                'enums': 'true'
            })

            if "error" in describe_result:
                break

            time.sleep(1)

        return {
            'create_result': create_result,
            'describe_result': describe_result
        }

    @classmethod
    def test_transfer_describe(cls):
        topic_result = cls.get_viewer_normalized("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'CREATE TOPIC TestTransferSourceTopic (CONSUMER OurConsumer)',
            'schema': 'multi'
        })

        table_result = cls.get_viewer_normalized("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'CREATE TABLE TestTransferDestinationTable (id Uint64 NOT NULL, message String, PRIMARY KEY (id) )',
            'schema': 'multi'
        })

        transfer_result = cls.get_viewer_normalized("/viewer/query", {
            'database': cls.dedicated_db,
            'query': '''CREATE TRANSFER `TestTransfer` FROM `TestTransferSourceTopic` TO `TestTransferDestinationTable`
                USING ($x) -> { return [<| id: $x._offset, message: $x._data |>]; }
                WITH (CONSUMER='OurConsumer')''',
            'schema': 'multi'
        })

        for i in range(60):
            describe_result = cls.get_viewer_normalized("/viewer/describe_transfer", {
                'database': cls.dedicated_db,
                'path': '{}/TestTransfer'.format(cls.dedicated_db),
                'include_stats': 'true',
                'enums': 'true'
            })

            if "running" in describe_result:
                break

            time.sleep(1)

        describe_result = cls.normalize_result_transfer_describe(describe_result)

        return {
            'topic_result': topic_result,
            'table_result': table_result,
            'transfer_result': transfer_result,
            'describe_result': describe_result
        }

    @classmethod
    def normalize_result_query_long(cls, result):
        """Normalize operation_id and execution_id for long query tests"""
        result = cls.replace_values_by_key(result, ['operation_id',
                                                    'execution_id',
                                                    'ResponseTime',
                                                    'ResponseDuration',
                                                    'ProcessDuration',
                                                    'id',
                                                    ])
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return result

    @classmethod
    def test_viewer_query_long(cls):
        """Test execute-long-query and fetch-long-query functionality"""
        # First, execute a long query that will return operation_id and execution_id
        response_execute = cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'action': 'execute-long-query',
            'query': 'SELECT * FROM table1 LIMIT 5;',
            'schema': 'multi'
        })

        # Normalize the response to hide dynamic values
        response_execute_normalized = cls.normalize_result_query_long(response_execute)

        # If we got operation_id and execution_id, test fetching with both
        result = {
            'execute_response': response_execute_normalized
        }

        if 'operation_id' in response_execute and 'execution_id' in response_execute:
            operation_id = response_execute['operation_id']
            execution_id = response_execute['execution_id']

            # Test fetch with operation_id
            response_fetch_by_operation = cls.call_viewer("/viewer/query", {
                'database': cls.dedicated_db,
                'action': 'fetch-long-query',
                'operation_id': operation_id,
                'schema': 'multi'
            })
            result['fetch_by_operation_id'] = cls.normalize_result_query_long(response_fetch_by_operation)

            # Test fetch with execution_id
            response_fetch_by_execution = cls.call_viewer("/viewer/query", {
                'database': cls.dedicated_db,
                'action': 'fetch-long-query',
                'execution_id': execution_id,
                'schema': 'multi'
            })
            result['fetch_by_execution_id'] = cls.normalize_result_query_long(response_fetch_by_execution)

            # Test error case - missing both operation_id and execution_id
            response_fetch_error = cls.call_viewer("/viewer/query", {
                'database': cls.dedicated_db,
                'action': 'fetch-long-query',
                'schema': 'multi'
            })
            result['fetch_error_no_id'] = response_fetch_error

            # Test error case - invalid operation_id
            response_fetch_invalid = cls.call_viewer("/viewer/query", {
                'database': cls.dedicated_db,
                'action': 'fetch-long-query',
                'operation_id': 'invalid-operation-id',
                'schema': 'multi'
            })
            result['fetch_invalid_operation_id'] = response_fetch_invalid

        return result

    @classmethod
    def call_viewer_multipart_parsed(cls, path, params=None):
        """Call viewer endpoint expecting multipart response and parse JSON parts"""
        if params is None:
            params = {}

        # Make raw HTTP request to get multipart response
        port = cls.cluster.nodes[1].mon_port
        headers = {'Accept': 'multipart/x-mixed-replace'}
        response = cls._make_request(requests.get, "http://localhost:%s%s?%s" % (port, path, urlencode(params)),
                                     headers={**cls.default_headers, **headers})

        if response.status_code != 200:
            return {"status_code": response.status_code, "text": response.text}

        content_type = response.headers.get('content-type', '')

        # If it's not a multipart response, try to parse as JSON
        if not content_type.startswith('multipart/'):
            if content_type == 'application/json':
                try:
                    return response.json()
                except (ValueError, json.JSONDecodeError):
                    return {"status_code": response.status_code, "text": response.text}
            else:
                return {"status_code": response.status_code, "text": response.text}

        # Parse multipart content
        raw_text = response.text

        # Extract boundary from content-type header
        boundary_match = re.search(r'boundary=([^;]+)', content_type)
        if not boundary_match:
            return {"error": "No boundary found in multipart response"}

        boundary = boundary_match.group(1).strip('"')

        # Split content by boundary
        parts = raw_text.split('--' + boundary)
        json_parts = []

        for part in parts:
            if not part.strip() or part.strip() == '--':
                continue

            # Split headers and body
            if '\r\n\r\n' in part:
                headers_section, body = part.split('\r\n\r\n', 1)
            elif '\n\n' in part:
                headers_section, body = part.split('\n\n', 1)
            else:
                continue

            # Check if this part contains JSON
            if 'application/json' in headers_section:
                try:
                    # Clean up the body and parse JSON
                    body = body.strip()
                    if body.endswith('\r\n--'):
                        body = body[:-4]
                    elif body.endswith('\n--'):
                        body = body[:-3]

                    json_data = json.loads(body)
                    json_parts.append(json_data)
                except json.JSONDecodeError:
                    # Skip non-JSON parts
                    continue

        # Return structured response with parsed JSON parts
        if json_parts:
            return {"multipart_parts": json_parts, "status_code": 200}
        else:
            # No JSON parts found, return raw response for canonization
            return {"status_code": 200, "raw_text": raw_text}

    @classmethod
    def normalize_multipart_response(cls, response):
        """Helper function to normalize multipart responses"""
        if 'multipart_parts' in response:
            normalized_parts = []
            for part in response['multipart_parts']:
                normalized_part = cls.normalize_result_query_long(part)
                normalized_parts.append(normalized_part)
            return {"multipart_parts": normalized_parts}
        return response

    @classmethod
    def test_viewer_query_long_multipart(cls):
        """Test execute-long-query with multipart streaming (schema=multipart)"""

        # Test successful long query with multipart streaming
        response_execute_stream = cls.call_viewer_multipart_parsed("/viewer/query", {
            'database': cls.dedicated_db,
            'action': 'execute-long-query',
            'query': 'SELECT * FROM table1 LIMIT 3;',
            'schema': 'multipart'
        })

        result = {}

        # Apply normalization to multipart responses
        result['execute_stream_response'] = cls.normalize_multipart_response(response_execute_stream)

        # Test error case with multipart streaming - invalid operation_id
        response_fetch_invalid_stream = cls.call_viewer_multipart_parsed("/viewer/query", {
            'database': cls.dedicated_db,
            'action': 'fetch-long-query',
            'operation_id': 'invalid-operation-id',
            'schema': 'multipart'
        })

        result['fetch_invalid_stream_response'] = cls.normalize_multipart_response(response_fetch_invalid_stream)

        # Test error case - missing operation_id/execution_id with multipart
        response_fetch_error_stream = cls.call_viewer_multipart_parsed("/viewer/query", {
            'database': cls.dedicated_db,
            'action': 'fetch-long-query',
            'schema': 'multipart'
        })

        result['fetch_error_stream_response'] = cls.normalize_multipart_response(response_fetch_error_stream)

        return cls.normalize_rbo_fallback_issues(result)

    @classmethod
    def normalize_result_event_stream(cls, result):
        result = cls.replace_values_by_key(result, ['query_id',
                                                    'node_id',
                                                    'session_id',
                                                    ])
        return result

    @classmethod
    def test_viewer_query_event_stream(cls):
        """Execute a query requesting an event-stream (text/event-stream) response and parse it.

        The server should return SSE formatted data:
            event: <name> (optional, default 'message')\n
            data: <payload line 1>\n
            data: <payload line 2> (optional, concatenated with newline)\n
            \n (blank line terminates one event)

        We collect events, try to decode JSON payloads, and normalize dynamic fields.
        """
        body = {
            'database': cls.dedicated_db,
            'query': 'SELECT * FROM table1;',
            'action': 'execute-query',
            'schema': 'multipart',
        }
        headers = dict(cls.default_headers)
        headers.update({
            'Content-Type': 'application/json',
            'Accept': 'text/event-stream',
        })
        response = cls.call_viewer_api_post("/viewer/query", body, headers=headers)
        result = {
            'status_code': response.status_code,
            'content_type': response.headers.get('Content-Type')
        }

        # If not OK just return text for canonization
        if response.status_code != 200:
            result['text'] = response.text
            return result

        raw_text = response.text

        def parse_event_stream(text):
            events = []
            current_event = {}
            data_lines = []

            def flush_event():
                if not data_lines and 'event' not in current_event and 'id' not in current_event:
                    return
                data_str = '\n'.join(data_lines)
                data_value = data_str
                # Try JSON parse
                try:
                    parsed = json.loads(data_str)
                    if isinstance(parsed, dict):
                        parsed = cls.normalize_result_query_long(parsed)
                    data_value = parsed
                except Exception:
                    pass
                evt = {
                    'event': current_event.get('event', 'message'),
                    'data': cls.normalize_result_event_stream(data_value)
                }
                if 'id' in current_event:
                    evt['id'] = current_event['id']
                if 'retry' in current_event:
                    evt['retry'] = current_event['retry']
                events.append(evt)

            for line in text.splitlines():
                if line == '':  # end of event
                    flush_event()
                    current_event = {}
                    data_lines = []
                    continue
                if line.startswith(':'):
                    # comment line, ignore
                    continue
                if line.startswith('event:'):
                    current_event['event'] = line[6:].strip()
                elif line.startswith('data:'):
                    data_lines.append(line[5:].lstrip())
                elif line.startswith('id:'):
                    current_event['id'] = line[3:].strip()
                elif line.startswith('retry:'):
                    current_event['retry'] = line[6:].strip()
                else:
                    # treat as continuation of data
                    data_lines.append(line)
            # Flush last event if file didn't end with blank line
            flush_event()
            return events

        result['events'] = parse_event_stream(raw_text)
        return result

    @classmethod
    def test_viewer_query_forget_immediate(cls):
        """Test execute-query-and-forget immediate return when query finishes quickly"""
        # Run query that executes and completes before forget_after (10 seconds)
        result = cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'action': 'execute-query-and-forget',
            'query': 'SELECT 7*6;',
            'schema': 'multi',
            'forget_after': 10000
        })
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return result

    @classmethod
    def test_viewer_query_forget_delayed(cls):
        """Test execute-query-and-forget when query takes longer than forget_after"""
        # Run query with very small forget_after (1ms) so it will be forgotten and run in background
        result = cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'action': 'execute-query-and-forget',
            'query': 'SELECT * FROM table1 LIMIT 3;',
            'schema': 'multi',
            'forget_after': 1
        })
        cls.delete_keys_recursively(result, {'Version', 'version'})
        return result

    @classmethod
    def test_viewer_external_http_access_controls(cls):
        result = {}

        result['viewer_simple_counter_root'] = cls.get_viewer("/viewer/simple_counter", params={
            'max_counter': 1,
        }, headers={
            'Cookie': 'ydb_session_id=' + cls.root_session_id,
        })
        result['viewer_simple_counter_monitoring'] = cls.get_viewer("/viewer/simple_counter", params={
            'max_counter': 1,
        }, headers={
            'Cookie': 'ydb_session_id=' + cls.monitoring_session_id,
        })
        result['viewer_simple_counter_viewer'] = cls.get_viewer("/viewer/simple_counter", params={
            'max_counter': 1,
        }, headers={
            'Cookie': 'ydb_session_id=' + cls.viewer_session_id,
        })
        result['viewer_simple_counter_database'] = cls.get_viewer("/viewer/simple_counter", params={
            'max_counter': 1,
        }, headers={
            'Cookie': 'ydb_session_id=' + cls.database_session_id,
        })

        result['administration_bscontrollerinfo_root'] = cls.replace_types_by_key(
            cls.get_viewer("/viewer/bscontrollerinfo", headers={
                'Cookie': 'ydb_session_id=' + cls.root_session_id,
            }), {'DataSize'})
        result['administration_bscontrollerinfo_monitoring'] = cls.get_viewer("/viewer/bscontrollerinfo", headers={
            'Cookie': 'ydb_session_id=' + cls.monitoring_session_id,
        })
        result['administration_bscontrollerinfo_viewer'] = cls.get_viewer("/viewer/bscontrollerinfo", headers={
            'Cookie': 'ydb_session_id=' + cls.viewer_session_id,
        })
        result['administration_bscontrollerinfo_database'] = cls.get_viewer("/viewer/bscontrollerinfo", headers={
            'Cookie': 'ydb_session_id=' + cls.database_session_id,
        })

        result['viewer_config_root'] = cls.normalize_result_viewer_config(cls.get_viewer("/viewer/config", headers={
            'Cookie': 'ydb_session_id=' + cls.root_session_id,
        }))
        result['viewer_config_monitoring'] = cls.normalize_result_viewer_config(cls.get_viewer("/viewer/config", headers={
            'Cookie': 'ydb_session_id=' + cls.monitoring_session_id,
        }))
        result['viewer_config_viewer'] = cls.normalize_result_viewer_config(cls.get_viewer("/viewer/config", headers={
            'Cookie': 'ydb_session_id=' + cls.viewer_session_id,
        }))
        result['viewer_config_database'] = cls.get_viewer("/viewer/config", headers={
            'Cookie': 'ydb_session_id=' + cls.database_session_id,
        })

        result['database_nodes_root'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'database': cls.dedicated_db,
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.root_session_id))
        result['database_nodes_monitoring'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'database': cls.dedicated_db,
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.monitoring_session_id))
        result['database_nodes_viewer'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'database': cls.dedicated_db,
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.viewer_session_id))
        result['database_nodes_database'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'database': cls.dedicated_db,
            'fields_required': 'NodeId',
        }, headers={
            'Cookie': 'ydb_session_id=' + cls.database_session_id,
        })
        result['database_nodes_missing_database_database'] = cls.get_viewer("/viewer/nodes", params={
            'fields_required': 'NodeId',
        }, headers={
            'Cookie': 'ydb_session_id=' + cls.database_session_id,
        })

        return result

    @classmethod
    def test_security(cls):
        result = {}
        result['database_nodes_root'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'database': cls.dedicated_db,
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.root_session_id))
        result['database_nodes_monitoring'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'database': cls.dedicated_db,
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.monitoring_session_id))
        result['database_nodes_viewer'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'database': cls.dedicated_db,
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.viewer_session_id))
        result['database_nodes_database'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'database': cls.dedicated_db,
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.database_session_id))

        result['cluster_nodes_root'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.root_session_id))
        result['cluster_nodes_monitoring'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.monitoring_session_id))
        result['cluster_nodes_viewer'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.viewer_session_id))
        result['cluster_nodes_database'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'fields_required': 'NodeId',
        }, headers=cls.make_cookie_headers(cls.database_session_id))

        result['storage_nodes_root'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'fields_required': 'NodeId',
            'database': cls.dedicated_db,
            'type': 'storage',
        }, headers=cls.make_cookie_headers(cls.root_session_id))
        result['storage_nodes_monitoring'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'fields_required': 'NodeId',
            'database': cls.dedicated_db,
            'type': 'storage',
        }, headers=cls.make_cookie_headers(cls.monitoring_session_id))
        result['storage_nodes_viewer'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'fields_required': 'NodeId',
            'database': cls.dedicated_db,
            'type': 'storage',
        }, headers=cls.make_cookie_headers(cls.viewer_session_id))
        result['storage_nodes_database'] = cls.get_viewer_normalized("/viewer/nodes", params={
            'fields_required': 'NodeId',
            'database': cls.dedicated_db,
            'type': 'storage',
        }, headers=cls.make_cookie_headers(cls.database_session_id))

        result['down_node_root'] = cls.post_viewer("/tablets/app", params={
            'TabletID': '72057594037968897',
            'page': 'SetDown',
            'node': '1',
            'down': '0',
        }, headers=cls.make_cookie_headers(cls.root_session_id))
        result['down_node_monitoring'] = cls.post_viewer("/tablets/app", params={
            'TabletID': '72057594037968897',
            'page': 'SetDown',
            'node': '1',
            'down': '0',
        }, headers=cls.make_cookie_headers(cls.monitoring_session_id))
        result['down_node_viewer'] = cls.post_viewer("/tablets/app", params={
            'TabletID': '72057594037968897',
            'page': 'SetDown',
            'node': '1',
            'down': '0',
        }, headers=cls.make_cookie_headers(cls.viewer_session_id))
        result['down_node_database'] = cls.post_viewer("/tablets/app", params={
            'TabletID': '72057594037968897',
            'page': 'SetDown',
            'node': '1',
            'down': '0',
        }, headers=cls.make_cookie_headers(cls.database_session_id))

        # /pdisk/restart had undefined behavior when pdisk_id is empty or had more than two '-' parts
        result['restart_pdisk_empty_pdisk_id_root'] = cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '',
        }, headers=cls.make_cookie_headers(cls.root_session_id))
        result['restart_pdisk_three_part_pdisk_id_root'] = cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '1-2-3',
        }, headers=cls.make_cookie_headers(cls.root_session_id))
        result['restart_pdisk_missing_pdisk_id_root'] = cls.post_viewer("/pdisk/restart", body={}, headers=cls.make_cookie_headers(cls.root_session_id))

        result['status_pdisk_empty_pdisk_id_root'] = cls.post_viewer("/pdisk/status", body={
            'pdisk_id': '',
            'status': 'ACTIVE',
        }, headers=cls.make_cookie_headers(cls.root_session_id))
        result['status_pdisk_three_part_pdisk_id_root'] = cls.post_viewer("/pdisk/status", body={
            'pdisk_id': '1-2-3',
            'status': 'ACTIVE',
        }, headers=cls.make_cookie_headers(cls.root_session_id))

        result['restart_pdisk_root'] = cls.replace_values_by_key(cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '1-1',
        }, headers=cls.make_cookie_headers(cls.root_session_id)), ['debugMessage'])
        result['restart_pdisk_monitoring'] = cls.replace_values_by_key(cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '1-1',
        }, headers=cls.make_cookie_headers(cls.monitoring_session_id)), ['debugMessage'])
        result['restart_pdisk_viewer'] = cls.replace_values_by_key(cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '1-1',
        }, headers=cls.make_cookie_headers(cls.viewer_session_id)), ['debugMessage'])
        result['restart_pdisk_database'] = cls.replace_values_by_key(cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '1-1',
        }, headers=cls.make_cookie_headers(cls.database_session_id)), ['debugMessage'])

        result['restart_pdisk_database_force'] = cls.replace_values_by_key(cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '1-1',
            'force': '1',
        }, headers=cls.make_cookie_headers(cls.database_session_id)), ['debugMessage'])
        result['restart_pdisk_viewer_force'] = cls.replace_values_by_key(cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '1-1',
            'force': '1',
        }, headers=cls.make_cookie_headers(cls.viewer_session_id)), ['debugMessage'])
        result['restart_pdisk_monitoring_force'] = cls.replace_values_by_key(cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '1-1',
            'force': '1',
        }, headers=cls.make_cookie_headers(cls.monitoring_session_id)), ['debugMessage'])
        result['restart_pdisk_root_force'] = cls.replace_values_by_key(cls.post_viewer("/pdisk/restart", body={
            'pdisk_id': '1-999999',
            'force': '1',
        }, headers=cls.make_cookie_headers(cls.root_session_id)), ['debugMessage'])

        result['status_pdisk_monitoring_force'] = cls.post_viewer("/pdisk/status", body={
            'pdisk_id': '1-1',
            'force': '1',
        }, headers=cls.make_cookie_headers(cls.monitoring_session_id))
        result['evict_vdisk_monitoring_force'] = cls.post_viewer("/vdisk/evict", body={
            'force': '1',
        }, headers=cls.make_cookie_headers(cls.monitoring_session_id))
        return result

    @classmethod
    def test_storage_stats_tablet_type_response(cls):
        # Use path=table1 to check grouping by tablet type for a single table.
        for database in (cls.dedicated_db, cls.serverless_db):
            params = {'database': database, 'path': 'table1', 'everything': 'true', 'debug': 'true'}

            def get_table_with_storage_stats():
                by_path = cls.get_viewer('/viewer/storage_stats', params)
                table = by_path['Paths'][0]
                assert table['StorageSize'] > 0 and table['Tablets'], table
                return table

            # Storage statistics become available asynchronously after the fixture writes data.
            table = retry_assertions(get_table_with_storage_stats)

            tablet_ids = {tablet['TabletId'] for tablet in table['Tablets']}
            by_type = cls.get_viewer('/viewer/storage_stats', {**params, 'group_by': 'tablet_type'})
            assert len(by_type['Tablets']) == 1, by_type
            tablets = by_type['Tablets'][0]
            assert tablets['Type'] == 'DataShard', tablets
            assert set(tablets['TabletIds']) == tablet_ids, tablets
            assert tablets['TabletCount'] == len(tablet_ids), tablets
            assert tablets['StorageSize'] > 0, tablets

    @classmethod
    def test_storage_stats(cls):
        response_create_topic = cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'CREATE TOPIC IF NOT EXISTS topic1(CONSUMER consumer1)',
            'schema': 'multi'
        })
        assert response_create_topic.get('status') == 'SUCCESS', response_create_topic

        def get_paths_with_storage_stats():
            result = cls.get_viewer("/viewer/storage_stats", {
                'database': cls.dedicated_db,
                'path': '.,table1,topic1',
            })
            paths = result.get('Paths', [])
            assert len(paths) == 3, result
            for path in paths:
                for field in ('Groups', 'Media', 'Tablets', 'StorageCount', 'StorageSize'):
                    assert path.get(field, 0) > 0, path
            assert paths[1].get('DataSize', 0) > 0, paths[1]
            return cls.normalize_result(result)

        return retry_assertions(get_paths_with_storage_stats)

    @classmethod
    def test_viewer_peers(cls):
        result = cls.get_viewer_normalized("/viewer/peers")
        cls.delete_keys_recursively(result, {'ScopeId', 'PoolStats'})
        return result

    @classmethod
    def test_viewer_domain_peers(cls):
        result = cls.get_viewer_normalized("/viewer/nodes", {
            'tablets': False,
            'database': cls.domain_name,
            'fields_required': 'ConnectStatus',
            'filter_peer_role': 'database',
        })
        return result

    @classmethod
    def test_viewer_nodes_strict_database_url_params_access(cls):
        database_headers = cls.make_cookie_headers(cls.database_session_id)
        database_nodes = {
            node['Id'] for node in cls.get_viewer("/viewer/nodelist", {
                'database': cls.dedicated_db,
            }, headers=database_headers)
        }
        assert database_nodes, 'The fixture must have database nodes'
        for role in ('any', 'static', 'other', 'unknown'):
            denied = cls.get_viewer("/viewer/nodes", {
                'database': cls.dedicated_db,
                'filter_peer_role': role,
            }, headers=database_headers)
            assert denied.get('status_code') == 403, denied

        # ENodeFields bit index -> JSON key in Nodes[] (None: bit cleared in FieldsAvailable only).
        # Keep in sync with FieldsHiddenFromStrictDatabaseUsers in viewer_nodes.h.
        strict_database_hidden_node_fields = {
            3: 'PDisks',
            4: 'VDisks',
            6: 'Peers',
            7: 'ReversePeers',
            18: None,  # Missing — fields_required API name only, not emitted on Nodes[]
            19: 'DiskSpaceUsage',
            32: 'MaxPDiskUsage',
            33: 'MaxVDiskSlotUsage',
            34: 'MaxVDiskRawUsage',
            35: 'MaxNormalizedOccupancy',
            36: 'CapacityAlert',
        }
        for extra in (
            {'fields_required': 'Peers,NodeId'},
            {'fields_required': 'PDisks,MaxPDiskUsage,DiskSpaceUsage,NodeId'},
            {'fields_required': 'all'},
            {'fields_required': 'all', 'include_ddisks': 'true', 'offload_merge': 'true'},
            {'fields_required': 'all', 'include_ddisks': 'true', 'offload_merge': 'false'},
            {'fields_required': 'VDisks,NodeId', 'include_ddisks': 'true'},
            {'fields_required': 'DDisks,NodeId'},
            {'storage': 'true', 'include_ddisks': 'true', 'fields_required': 'NodeId'},
            {'fields_required': 'all', 'all_whiteboard_fields': 'true',
             'offload_merge': 'false', 'dump_original_node_batches': 'true'},
            {'fields_required': 'all', 'all_whiteboard_fields': 'true',
             'offload_merge': 'true', 'dump_original_node_batches': 'true'},
            {'filter_peer_role': 'database'},
            {'filter_peer_role': ''},
            {'storage': 'true', 'fields_required': 'NodeId'},
            {},
        ):
            response = cls.get_viewer("/viewer/nodes", {
                'database': cls.dedicated_db,
                **extra,
            }, headers=database_headers)
            assert 'status_code' not in response, response
            returned_ids = {node['NodeId'] for node in response.get('Nodes', [])}
            assert returned_ids == database_nodes, (extra, returned_ids, database_nodes)
            for batch in response.get('OriginalNodeBatches', []):
                for key in ('NodesToAskFor', 'NodesToAskAbout'):
                    assert set(batch.get(key, [])) <= database_nodes, (extra, batch, database_nodes)
            assert int(response.get('TotalNodes', 0)) <= len(database_nodes), (extra, response.get('TotalNodes'))
            assert int(response.get('FoundNodes', 0)) <= len(database_nodes), (extra, response.get('FoundNodes'))
            fields_available = response.get('FieldsAvailable')
            assert fields_available, (extra, 'FieldsAvailable missing or empty', response)
            max_hidden_bit = max(strict_database_hidden_node_fields)
            fields_required = response['FieldsRequired']
            assert len(fields_available) == len(fields_required) == max_hidden_bit + 1, (
                extra, 'Expected legacy field masks', fields_available, fields_required)
            for field_bit in strict_database_hidden_node_fields:
                assert fields_available[-(field_bit + 1)] == '0', (extra, fields_available, field_bit)
                assert fields_required[-(field_bit + 1)] == '0', (extra, fields_required, field_bit)
            for node in response.get('Nodes', []):
                assert 'DDisks' not in node, (extra, node)
                assert 'MaxClockSkewPeerId' not in node.get('SystemState', {}), (extra, node)
                for json_key in strict_database_hidden_node_fields.values():
                    if json_key is not None:
                        assert json_key not in node, (extra, json_key, node)
            # Default UI-like requests do not pull BSC; cluster-wide max disk/slot counts stay out.
            if extra in ({}, {'filter_peer_role': 'database'}):
                assert 'MaximumDisksPerNode' not in response, (extra, response)
                assert 'MaximumSlotsPerDisk' not in response, (extra, response)

        response = cls.get_viewer("/viewer/nodes", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db,
            'fields_required': 'NodeId',
        }, headers=database_headers)
        assert 'status_code' not in response, response

        for extra in (
            {'pool': 'static', 'fields_required': 'NodeId'},
            {'pool': '', 'fields_required': 'NodeId'},
            {'storage_pool': 'static', 'fields_required': 'NodeId'},
            {'storage_pool': '', 'fields_required': 'NodeId'},
            {'group_id': '1', 'fields_required': 'NodeId'},
            {'group_id': '', 'fields_required': 'NodeId'},
            {'node_id': '1', 'fields_required': 'NodeId'},
            {'node_id': '', 'fields_required': 'NodeId'},
            {'group': 'Missing', 'fields_required': 'NodeId'},
            {'group': 'DiskSpaceUsage', 'fields_required': 'NodeId'},
            {'filter_group_by': 'Missing', 'filter_group': '0', 'fields_required': 'NodeId'},
            {'filter_group_by': 'Missing', 'fields_required': 'NodeId'},
            {'sort': 'Missing', 'fields_required': 'NodeId'},
            {'sort': '-MaxPDiskUsage', 'fields_required': 'NodeId'},
            {'with': 'missing', 'fields_required': 'NodeId'},
            {'with': 'space', 'fields_required': 'NodeId'},
            {'with': 'unknown', 'fields_required': 'NodeId'},
            {'with': '', 'fields_required': 'NodeId'},
        ):
            denied = cls.get_viewer("/viewer/nodes", {
                'database': cls.dedicated_db,
                **extra,
            }, headers=database_headers)
            assert denied.get('status_code') == 403, (extra, denied)

        for node_type in ('any', 'static', 'storage'):
            for timeout in (1, 10, 100):
                extra = {
                    'database': cls.dedicated_db,
                    'direct': 'true',
                    'fields_required': 'all',
                    'type': node_type,
                    'timeout': timeout,
                }
                response = cls.get_viewer("/viewer/nodes", extra, headers=database_headers)
                if 'status_code' in response:
                    assert response['status_code'] in (503, 504), (extra, response)
                    continue
                returned_ids = {node['NodeId'] for node in response.get('Nodes', [])}
                assert returned_ids <= database_nodes, (extra, returned_ids, database_nodes)
                assert int(response.get('TotalNodes', 0)) <= len(database_nodes), (extra, response)
                assert int(response.get('FoundNodes', 0)) <= len(database_nodes), (extra, response)

        missing_database = cls.get_viewer("/viewer/nodes", {
            'fields_required': 'NodeId',
        }, headers=database_headers)
        assert missing_database.get('status_code') == 400, missing_database

        group_only = cls.get_viewer("/viewer/nodes", {
            'database': cls.dedicated_db,
            'group': 'DC',
            'fields_required': 'NodeId',
        }, headers=database_headers)
        assert 'status_code' not in group_only, group_only
        assert group_only.get('NodeGroups'), group_only

        # group= disables sort=; cluster-level sort must not affect fields or response.
        group_and_sort = cls.get_viewer("/viewer/nodes", {
            'database': cls.dedicated_db,
            'group': 'DC',
            'sort': 'Missing',
            'fields_required': 'NodeId',
        }, headers=database_headers)
        assert 'status_code' not in group_and_sort, group_and_sort
        assert group_and_sort.get('NodeGroups'), group_and_sort
        assert group_and_sort['NodeGroups'] == group_only['NodeGroups'], (group_only, group_and_sort)
        assert group_and_sort['FieldsRequired'] == group_only['FieldsRequired'], (group_only, group_and_sort)

        # Check that users with viewer+ access level can get nodes with all fields_required and filter_peer_role
        viewer_headers = cls.make_cookie_headers(cls.viewer_session_id)
        for role in ('any', 'static', 'other', 'database'):
            response = cls.get_viewer("/viewer/nodes", {
                'database': cls.dedicated_db,
                'fields_required': 'NodeId',
                'filter_peer_role': role,
            }, headers=viewer_headers)
            assert 'status_code' not in response, (role, response)

        response = cls.get_viewer("/viewer/nodes", {
            'filter_peer_role': 'any',
            'fields_required': 'NodeId',
        }, headers=viewer_headers)
        assert 'status_code' not in response, response

    @classmethod
    def test_viewer_nodes_deleted_tablets(cls):
        def tablet_summary(tablets):
            return sorted(
                [{
                    'Overall': tablet.get('Overall'),
                    'State': tablet.get('State'),
                    'Type': tablet.get('Type'),
                } for tablet in tablets],
                key=lambda tablet: (tablet['Type'], tablet['State'], tablet['Overall']))

        def node_tablets():
            response = cls.get_viewer_normalized("/viewer/nodes", {
                'database': cls.dedicated_db,
                'tablets': 'true',
            })
            tablets = []
            for node in response.get('Nodes', []):
                for tablet in node.get('Tablets', []):
                    tablets.append({
                        'Count': tablet.get('Count', 1),
                        'State': tablet.get('State'),
                        'Type': tablet.get('Type'),
                    })
            return sorted(tablets, key=lambda tablet: (tablet['Type'], tablet['State'], tablet['Count']))

        def count_tablets(tablets, tablet_type):
            return sum(int(tablet.get('Count', 1)) for tablet in tablets if tablet.get('Type') == tablet_type)

        def non_green_datashards(tablets):
            return [
                tablet for tablet in tablets
                if tablet.get('Type') == 'DataShard' and tablet.get('State') != 'Green'
            ]

        table_name = 'table_deleted_tablet_state'
        table_path = cls.dedicated_db + '/' + table_name

        cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'drop table if exists ' + table_name,
            'schema': 'multi'
        })

        baseline_node_tablets = node_tablets()
        baseline_datashards = count_tablets(baseline_node_tablets, 'DataShard')

        create_result = cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'create table ' + table_name + '(id int64, primary key(id))',
            'schema': 'multi'
        })
        assert create_result.get('status') == 'SUCCESS', create_result

        created_tablets = []
        created_tablet_info = {}
        for _ in range(30):
            created_tablet_info = cls.call_viewer("/viewer/tabletinfo", {
                'database': cls.dedicated_db,
                'path': table_path,
                'enums': 'true',
            })
            created_tablets = [
                tablet for tablet in created_tablet_info.get('TabletStateInfo', [])
                if tablet.get('Type') == 'DataShard'
            ]
            if created_tablets and all(
                tablet.get('State') == 'Active' and tablet.get('Overall') == 'Green'
                for tablet in created_tablets
            ):
                break
            time.sleep(1)
        assert created_tablets, created_tablet_info
        created_tablet_ids = {tablet['TabletId'] for tablet in created_tablets}

        drop_result = cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': 'drop table ' + table_name,
            'schema': 'multi'
        })
        assert drop_result.get('status') == 'SUCCESS', drop_result

        deleted_tablets = []
        deleted_tablet_info = {}
        after_drop_node_tablets = []
        for _ in range(30):
            deleted_tablet_info = cls.call_viewer("/viewer/tabletinfo", {
                'database': cls.dedicated_db,
                'enums': 'true',
            })
            deleted_tablets = [
                tablet for tablet in deleted_tablet_info.get('TabletStateInfo', [])
                if tablet.get('TabletId') in created_tablet_ids and tablet.get('State') == 'Deleted'
            ]
            after_drop_node_tablets = node_tablets()
            if deleted_tablets and count_tablets(after_drop_node_tablets, 'DataShard') == baseline_datashards:
                break
            time.sleep(1)

        assert deleted_tablets, deleted_tablet_info
        assert all(tablet.get('Overall') == 'Grey' for tablet in deleted_tablets), deleted_tablets
        assert count_tablets(after_drop_node_tablets, 'DataShard') == baseline_datashards, after_drop_node_tablets
        assert not non_green_datashards(after_drop_node_tablets), after_drop_node_tablets

        return {
            'created_tablets': tablet_summary(created_tablets),
            'deleted_tablets': tablet_summary(deleted_tablets),
            'nodes': {
                'datashards_delta': count_tablets(after_drop_node_tablets, 'DataShard') - baseline_datashards,
                'non_green_datashards': non_green_datashards(after_drop_node_tablets),
            },
        }

    @classmethod
    def test_viewer_describe_column_table_local_index(cls):
        cls.call_viewer("/viewer/query", {
            'database': cls.dedicated_db,
            'query': '''CREATE TABLE TestColumnTable (
                `timestamp` Timestamp NOT NULL,
                `data` Utf8,
                PRIMARY KEY (`timestamp`),
                INDEX bloom_data LOCAL USING bloom_filter ON (`data`) WITH (false_positive_probability = 0.05)
            ) WITH (STORE = COLUMN)''',
            'schema': 'multi'
        })

        describe_table = cls.call_viewer("/viewer/describe", {
            'database': cls.dedicated_db,
            'path': cls.dedicated_db + '/TestColumnTable',
            'subs': '1',
        })

        table_children = [
            {'Name': c['Name'], 'PathType': c['PathType']}
            for c in describe_table['PathDescription']['Children']
        ]

        describe_root = cls.call_viewer("/viewer/describe", {
            'path': cls.domain_name,
            'subs': '1',
        })

        root_child_names = sorted([
            c['Name'] for c in describe_root['PathDescription']['Children']
        ])

        return {
            'table_children_exist': describe_table['PathDescription']['Self']['ChildrenExist'],
            'table_children': table_children,
            'root_child_names': root_child_names,
        }
