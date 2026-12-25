"""Workload definitions for stability tests.

This module provides a dictionary of workload configurations that is initialized
only once when first imported, even when imported from multiple places.
"""
from copy import deepcopy
import json
import logging

import yatest.common

from ydb.tests.library.harness.cluster_topology import yaml_has_bridge_piles

_all_stress_utils = None
_not_selected = []
_missing_definitions = set()


def _init_stress_utils():
    """Initialize the workloads dictionary (called once on first import)."""
    global _all_stress_utils
    if _all_stress_utils is not None:
        return

    is_bridge = yaml_has_bridge_piles(yatest.common.get_param('cluster_path', None))
    _all_stress_utils = {
        'Cdc': {
            'pre_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--path", "cdc_{node_host}_{test_run_uuid}",
                "--phase", "prepare",
            ],
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--path", "cdc_{node_host}_{test_run_uuid}",
                "--phase", "run",
            ],
            'post_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--path", "cdc_{node_host}_{test_run_uuid}",
                "--phase", "clean",
            ],
            'local_path': 'ydb/tests/stress/cdc/cdc'
        },
        'Ctas': {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--path", "workload_ctas_{node_host}_iter_{iteration_num}_{uuid}"],
            'local_path': 'ydb/tests/stress/ctas/ctas'
        },
        'Kafka': {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--bootstrap", "http://{node_host}:{slot_kafka_port}",
                     "--source-path", "workload_source_kafka_{node_host}_iter_{iteration_num}_{uuid}",
                     "--target-path", "workload_target_kafka_{node_host}_iter_{iteration_num}_{uuid}",
                     "--consumer", "workload-consumer-{iteration_num}-{uuid}",
                     "--num-workers", "2"],
            'local_path': 'ydb/tests/stress/kafka/kafka_streams_test'
        },
        'NodeBroker': {
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--mon-endpoint", "http://{node_host}:8765",
            ] + (['{bridge_pile_arg}'] if is_bridge else []),
            'local_path': 'ydb/tests/stress/node_broker/node_broker'
        },
        'Olap': {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--path", "olap_workload_{node_host}_iter_{iteration_num}_{uuid}"],
            'local_path': 'ydb/tests/stress/olap_workload/olap_workload'
        },
        'Oltp': {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--path", "oltp_workload_{node_host}_iter_{iteration_num}_{uuid}"],
            'local_path': 'ydb/tests/stress/oltp_workload/oltp_workload'
        },
        # TODO does not support custom cluster configs
        # 'workload_reconfig_state_storage': {
        #     'args': ,
        #     'local_path': 'ydb/tests/stress/reconfig_state_storage_workload/reconfig_state_storage_workload'
        # },
        'ShowCreateView': {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--path-prefix", "workload_show_create_{node_host}_iter_{iteration_num}_{uuid}"],
            'local_path': 'ydb/tests/stress/show_create/view/show_create_view'
        },
        'ShowCreateTable': {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--path-prefix", "workload_show_create_{node_host}_iter_{iteration_num}_{uuid}"],
            'local_path': 'ydb/tests/stress/show_create/table/show_create_table'
        },
        'Statistics': {
            'args': ["--host", "{node_host}",
                     "--port", "2135",
                     "--prefix", "statistics_workload_{node_host}_iter_{iteration_num}_{uuid}"],
            'local_path': 'ydb/tests/stress/statistics_workload/statistics_workload'
        },
        'TopicKafka': {
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--topic_prefix", "workload_source_topic_kafka_{node_host}_iter_{iteration_num}_{uuid}",
                "--consumers", "2",
                "--consumer-threads", "2",
                "--restart-interval", "15s",
                "--partitions", "4",
                "--write-workload", "0.01", "9000000", "2", "big_record", "1",
                "--write-workload", "8000", "45", "1000", "small_record", "10",
                "--write-workload", "800", "4096", "1", "medium_record", "10",
            ],
            'local_path': 'ydb/tests/stress/topic_kafka/workload_topic_kafka'
        },
        'Topic': {
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--topic_prefix", "workload_topic_{node_host}_iter_{iteration_num}_{uuid}",
            ],
            'local_path': 'ydb/tests/stress/topic/workload_topic'
        },
        'Viewer': {
            'args': [
                "--mon_endpoint", "http://{node_host}:8765",
            ],
            'local_path': 'ydb/tests/stress/viewer/viewer'
        },
        'TestShard': {
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--path", "testshard_{global_run_id}",
                "--tsserver-port", "31313",
                "--tsserver-host", "{node_host}"
            ],
            'local_path': 'ydb/tests/stress/testshard_workload/workload_testshard',
            'nodes_percentage': 1
        },
        'IncrementalBackup': {
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--backup-interval", "200"
            ],
            'local_path': 'ydb/tests/stress/backup/backup_stress'
        },
        'Streaming': {
            'args': [
                "--endpoint", "{node_host}:2135",
                "--partitions-count", "10",
                "--path", "streaming_stress/run_{global_run_id}",
                "--streamlookup",
                "--mon-endpoint", "http://{node_host}:8765",
            ],
            'local_path': 'ydb/tests/stress/streaming/streaming'
        },
        'TopicSqs': {
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--sqs-endpoint", "http://{node_host}:8433/{database}",
            ],
            'local_path': 'ydb/tests/stress/sqs_topic/sqs_topic'
        },
        'MinMax': {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--path", "min_max_workload_{node_host}_iter_{iteration_num}_{uuid}"],
            'local_path': 'ydb/tests/stress/min_max_workload/min_max_workload'
        },
        'ResultSetFormat': {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--path", "result_set_format_{node_host}_iter_{iteration_num}_{uuid}"],
            'local_path': 'ydb/tests/stress/result_set_format/result_set_format'
        },
        'SystemTabletBackup': {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--mon-endpoint", "http://{node_host}:8765"],
            'local_path': 'ydb/tests/stress/system_tablet_backup/system_tablet_backup'
        },
        'Tpcc': {
            'pre_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--path", "workload_tpcc_{node_host}_{test_run_uuid}",
                "--warehouses", "1000",
                "--phase", "prepare",
            ],
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--path", "workload_tpcc_{node_host}_{test_run_uuid}",
                "--warehouses", "1000",
                "--phase", "run",
                "--tx-mode", "mixed",
            ],
            'post_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--path", "workload_tpcc_{node_host}_{test_run_uuid}",
                "--warehouses", "1000",
                "--phase", "clean",
            ],
            'local_path': 'ydb/tests/stress/tpcc/workload_tpcc'
        },
        'RemoveStorageGroups': {
            'args': ["--endpoint", "{node_host}:2135"],
            'local_path': 'ydb/tests/stress/remove_storage_groups/remove_storage_groups'
        },
    }

    for table_type in ['row', 'column']:
        _all_stress_utils[f'Kv_{table_type}'] = {
            'pre_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--store_type", table_type,
                "--kv_prefix", f"workload_kv_{table_type}_{{node_host}}_{{test_run_uuid}}",
                "--phase", "prepare",
            ],
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--store_type", table_type,
                "--kv_prefix", f"workload_kv_{table_type}_{{node_host}}_{{test_run_uuid}}",
                "--phase", "run",
            ],
            'post_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--store_type", table_type,
                "--kv_prefix", f"workload_kv_{table_type}_{{node_host}}_{{test_run_uuid}}",
                "--phase", "clean",
            ],
            'local_path': 'ydb/tests/stress/kv/workload_kv'
        }
        _all_stress_utils[f'Log_{table_type}'] = {
            'pre_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--store_type", table_type,
                "--log_prefix", f"log_{table_type}_{{node_host}}_{{test_run_uuid}}",
                "--phase", "prepare",
            ],
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--store_type", table_type,
                "--log_prefix", f"log_{table_type}_{{node_host}}_{{test_run_uuid}}",
                "--phase", "run",
            ],
            'post_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--store_type", table_type,
                "--log_prefix", f"log_{table_type}_{{node_host}}_{{test_run_uuid}}",
                "--phase", "clean",
            ],
            'local_path': 'ydb/tests/stress/log/workload_log'
        }
        _all_stress_utils[f'Mixed_{table_type}'] = {
            'pre_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--store_type", table_type,
                "--mixed_prefix", f"mixed_{table_type}_{{node_host}}_{{test_run_uuid}}",
                "--phase", "prepare",
            ],
            'args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--store_type", table_type,
                "--mixed_prefix", f"mixed_{table_type}_{{node_host}}_{{test_run_uuid}}",
                "--phase", "run",
            ],
            'post_nemesis_args': [
                "--endpoint", "grpc://{node_host}:2135",
                "--store_type", table_type,
                "--mixed_prefix", f"mixed_{table_type}_{{node_host}}_{{test_run_uuid}}",
                "--phase", "clean",
            ],
            'local_path': 'ydb/tests/stress/mixedpy/workload_mixed'
        }
        _all_stress_utils[f'SimpleQueue_{table_type}'] = {
            'args': ["--endpoint", "grpc://{node_host}:2135",
                     "--mode", table_type],
            'local_path': 'ydb/tests/stress/simple_queue/simple_queue'
        }
        for topic_type in ['local', 'remote']:
            _all_stress_utils[f'Transfer_{table_type}_topic_{topic_type}'] = {
                'args': [
                    "--endpoint", "grpc://{node_host}:2135",
                    "--mode", table_type,
                    "--topic", topic_type,
                ],
                'local_path': 'ydb/tests/stress/transfer/transfer'
            }

    for config_preset in ['common_channel_read', 'inline_channel_read', 'write_read_delete']:
        _all_stress_utils[f'KVVolume_{config_preset}'] = {
            'args': ["--endpoint", "grpc://{node_host}:2135", '--in-flight', '3', '--version', 'v1', '--config-name', config_preset],
            'local_path': 'ydb/tests/stress/kv_volume/workload_keyvalue_volume'
        }

    # Keep names from the runner for reporting, but never run its arguments
    # against a binary from a revision without a matching definition.
    manifest = yatest.common.get_param('workload-definitions', None)
    if manifest:
        with open(manifest, encoding='utf-8') as stream:
            definitions = json.load(stream)['bridge' if is_bridge else 'default']
        if not isinstance(definitions, dict) or not definitions:
            raise ValueError(f'Invalid workload definitions in {manifest}')
        _missing_definitions.update(_all_stress_utils.keys() - definitions.keys())
        _all_stress_utils.update(definitions)

    filtered_stress_utils_arg: str = yatest.common.get_param('stress-utils-to-run', None)

    if filtered_stress_utils_arg:
        all_names = list(_all_stress_utils)
        filtered_stress_utils = filtered_stress_utils_arg.split(',')
        # ! prefix is used for exclusion filtering
        ignored_stress_utils = [util_name[1:].lower() for util_name in filtered_stress_utils if util_name.startswith('!')]
        filtered_stress_utils = [util_name.lower() for util_name in filtered_stress_utils if not util_name.startswith('!')]

        logging.info(f'Filtered {filtered_stress_utils} stress utils')
        logging.info(f'Ignoring {ignored_stress_utils} stress utils')

        if len(filtered_stress_utils) == 0:
            _all_stress_utils = {k: v for k, v in _all_stress_utils.items() if all(ignored_util not in k.lower() for ignored_util in ignored_stress_utils)}
        else:
            _all_stress_utils = {k: v for k, v in _all_stress_utils.items() if
                                 any(filtered_util in k.lower() for filtered_util in filtered_stress_utils) and
                                 all(ignored_util not in k.lower() for ignored_util in ignored_stress_utils)}

        _not_selected.extend(name for name in all_names if name not in _all_stress_utils)

    logging.info(f'Selected {get_all_stress_names()} stress utils')


def get_all_stress_names():
    return list(_all_stress_utils.keys())


# Initialize on import
_init_stress_utils()


def _available_workloads(workloads):
    """Check at test execution time so missing cases stay visible in Allure."""
    import allure
    from yatest_lib.ya import TestMisconfigurationException

    available = {}
    skipped = []
    for name, workload in workloads.items():
        path = workload['local_path']
        if name in _missing_definitions:
            logging.warning("Skipping %s: no workload definition in the tested revision", name)
            skipped.append({'name': name, 'binary': path, 'reason': 'definition_not_found'})
            continue
        try:
            # Use the same build root and PATH lookup as StressUtilDeployer.
            yatest.common.binary_path(path)
        except TestMisconfigurationException:
            logging.warning("Skipping %s: workload binary not found: %s", name, path)
            skipped.append({'name': name, 'binary': path, 'reason': 'binary_not_found'})
        else:
            available[name] = workload

    report = {
        'requested': len(workloads),
        'available': len(available),
        'available_names': list(available),
        'skipped': skipped,
        'not_selected': _not_selected,
    }
    with allure.step(f"Workload availability: {len(available)}/{len(workloads)} available, {len(skipped)} skipped"):
        allure.attach(json.dumps(report, indent=2), "workload_availability.json", allure.attachment_type.JSON)
        if skipped:
            allure.dynamic.tag("missing-workloads")
    return available


def get_stress_util(name, common_args):
    """Get all available workload configurations with additional common arguments.

    Args:
        common_args: List of additional arguments that will be appended to each
                    workload's argument list. These typically include cluster-specific
                    parameters that are common across all workloads (["--database", f"/{YdbCluster.ydb_database}"]).

    Returns:
        Dictionary containing all workload configurations, where each entry has:
        - 'args': List of arguments for the workload (including common_args)
        - 'local_path': Path to the workload executable
    """
    workload = _all_stress_utils[name]
    if not _available_workloads({name: workload}):
        import pytest
        pytest.skip(f"Workload unavailable: {name} ({workload['local_path']})")
    workload_copy = deepcopy(workload)
    workload_copy['args'] += common_args
    if 'pre_nemesis_args' in workload_copy:
        workload_copy['pre_nemesis_args'] += common_args
    if 'post_nemesis_args' in workload_copy:
        workload_copy['post_nemesis_args'] += common_args
    return workload_copy


def get_all_stress_utils(common_args):
    """Get all available workload configurations with additional common arguments.

    Args:
        common_args: List of additional arguments that will be appended to each
                    workload's argument list. These typically include cluster-specific
                    parameters that are common across all workloads (["--database", f"/{YdbCluster.ydb_database}"]).

    Returns:
        Dictionary containing all workload configurations, where each entry has:
        - 'args': List of arguments for the workload (including common_args)
        - 'local_path': Path to the workload executable
    """
    available = _available_workloads(_all_stress_utils)
    if not available:
        import pytest
        pytest.fail("No selected workloads are available")
    workload_copy = deepcopy(available)
    for wl, arg in workload_copy.items():
        arg['args'] += common_args
        if 'pre_nemesis_args' in arg:
            arg['pre_nemesis_args'] += common_args
        if 'post_nemesis_args' in arg:
            arg['post_nemesis_args'] += common_args
    return workload_copy
