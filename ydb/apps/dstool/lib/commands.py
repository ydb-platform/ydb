import ydb.apps.dstool.lib.dstool_cmd_device_list as device_list

import ydb.apps.dstool.lib.dstool_cmd_pdisk_add_by_serial as pdisk_add_by_serial
import ydb.apps.dstool.lib.dstool_cmd_pdisk_remove_by_serial as pdisk_remove_by_serial
import ydb.apps.dstool.lib.dstool_cmd_pdisk_set as pdisk_set
import ydb.apps.dstool.lib.dstool_cmd_pdisk_list as pdisk_list
import ydb.apps.dstool.lib.dstool_cmd_pdisk_stop as pdisk_stop
import ydb.apps.dstool.lib.dstool_cmd_pdisk_restart as pdisk_restart
import ydb.apps.dstool.lib.dstool_cmd_pdisk_readonly as pdisk_readonly
import ydb.apps.dstool.lib.dstool_cmd_pdisk_move as pdisk_move
import ydb.apps.dstool.lib.dstool_cmd_pdisk_populate as pdisk_populate

import ydb.apps.dstool.lib.dstool_cmd_vdisk_evict as vdisk_evict
import ydb.apps.dstool.lib.dstool_cmd_vdisk_list as vdisk_list
import ydb.apps.dstool.lib.dstool_cmd_vdisk_set_read_only as vdisk_set_read_only
import ydb.apps.dstool.lib.dstool_cmd_vdisk_remove_donor as vdisk_remove_donor
import ydb.apps.dstool.lib.dstool_cmd_vdisk_wipe as vdisk_wipe
import ydb.apps.dstool.lib.dstool_cmd_vdisk_compact as vdisk_compact

import ydb.apps.dstool.lib.dstool_cmd_group_add as group_add
import ydb.apps.dstool.lib.dstool_cmd_group_check as group_check
import ydb.apps.dstool.lib.dstool_cmd_group_decommit as group_decommit
import ydb.apps.dstool.lib.dstool_cmd_group_list as group_list
import ydb.apps.dstool.lib.dstool_cmd_group_recommission as group_recommission
import ydb.apps.dstool.lib.dstool_cmd_group_show_blob_info as group_show_blob_info
import ydb.apps.dstool.lib.dstool_cmd_group_show_storage_efficiency as group_show_storage_efficiency
import ydb.apps.dstool.lib.dstool_cmd_group_show_usage_by_tablets as group_show_usage_by_tablets
import ydb.apps.dstool.lib.dstool_cmd_group_state as group_state
import ydb.apps.dstool.lib.dstool_cmd_group_take_snapshot as group_take_snapshot
import ydb.apps.dstool.lib.dstool_cmd_group_update_s3 as group_update_s3
import ydb.apps.dstool.lib.dstool_cmd_group_virtual_create as group_virtual_create
import ydb.apps.dstool.lib.dstool_cmd_group_virtual_cancel as group_virtual_cancel
import ydb.apps.dstool.lib.dstool_cmd_group_virtual_reconfigure as group_virtual_reconfigure

import ydb.apps.dstool.lib.dstool_cmd_group_resize as group_resize
import ydb.apps.dstool.lib.dstool_cmd_pool_create_virtual as pool_create_virtual
import ydb.apps.dstool.lib.dstool_cmd_pool_list as pool_list
import ydb.apps.dstool.lib.dstool_cmd_pool_set as pool_set
import ydb.apps.dstool.lib.dstool_cmd_pool_set_bridge_mode as pool_set_bridge_mode

import ydb.apps.dstool.lib.dstool_cmd_box_list as box_list

import ydb.apps.dstool.lib.dstool_cmd_node_list as node_list

import ydb.apps.dstool.lib.dstool_cmd_cluster_balance as cluster_balance
import ydb.apps.dstool.lib.dstool_cmd_cluster_reanimate as cluster_reanimate
import ydb.apps.dstool.lib.dstool_cmd_cluster_list as cluster_list
import ydb.apps.dstool.lib.dstool_cmd_cluster_get as cluster_get
import ydb.apps.dstool.lib.dstool_cmd_cluster_set as cluster_set
import ydb.apps.dstool.lib.dstool_cmd_cluster_workload_run as cluster_workload_run

# NBS partition commands depend on ydb/core/nbs, which only builds on Linux
# (vhost-user uses epoll/eventfd/timerfd). On other platforms these modules
# are absent from the bundle; importing them must not break the rest of dstool.
try:
    import ydb.apps.dstool.lib.dstool_cmd_nbs_partition_create as nbs_partition_create
    import ydb.apps.dstool.lib.dstool_cmd_nbs_partition_delete as nbs_partition_delete
    import ydb.apps.dstool.lib.dstool_cmd_nbs_partition_get_load_actor_adapter_actor_id as nbs_partition_get_load_actor_adapter_actor_id
    import ydb.apps.dstool.lib.dstool_cmd_nbs_partition_io as nbs_partition_io
    import ydb.apps.dstool.lib.dstool_cmd_nbs_partition_resize as nbs_partition_resize
    _nbs_partition_modules = [
        nbs_partition_create, nbs_partition_delete, nbs_partition_resize,
        nbs_partition_get_load_actor_adapter_actor_id, nbs_partition_io,
    ]
except ImportError:
    _nbs_partition_modules = []

import ydb.apps.dstool.lib.dstool_cmd_cluster_workload_nbs_dbg_like as cluster_workload_nbs_dbg_like

import sys
import ydb.apps.dstool.lib.common as common

MODULE_PREFIX = 'dstool_cmd_'

modules = [
    cluster_workload_nbs_dbg_like,
    cluster_balance, cluster_reanimate, cluster_get, cluster_set, cluster_list, cluster_workload_run,
    node_list,
    box_list,
    pool_list, pool_set, pool_set_bridge_mode, pool_create_virtual,
    group_check, group_decommit, group_recommission, group_show_blob_info, group_show_storage_efficiency, group_show_usage_by_tablets,
    group_state, group_take_snapshot, group_update_s3, group_add, group_resize, group_list, group_virtual_create, group_virtual_cancel, group_virtual_reconfigure,
    pdisk_add_by_serial, pdisk_remove_by_serial, pdisk_set, pdisk_list, pdisk_stop, pdisk_restart, pdisk_readonly, pdisk_move, pdisk_populate,
    vdisk_evict, vdisk_list, vdisk_set_read_only, vdisk_remove_donor, vdisk_wipe, vdisk_compact, device_list,
    *_nbs_partition_modules,
]

default_structure = [
    ('device', ['list']),
    ('pdisk', ['add-by-serial', 'remove-by-serial', 'set', 'list', 'stop', 'restart', 'readonly', 'move', 'populate']),
    ('vdisk', ['evict', 'list', 'set-read-only', 'remove-donor', 'wipe', 'compact']),
    ('group', ['add', 'check', 'decommit', 'recommission', ('show', ['blob-info', 'storage-efficiency', 'usage-by-tablets']),
               'state', 'take-snapshot', 'update-s3', 'resize', 'list', ('virtual', ['create', 'cancel', 'reconfigure'])]),
    ('pool', ['list', 'set', 'set-bridge-mode', ('create', ['virtual'])]),
    ('box', ['list']),
    ('node', ['list']),
    ('cluster', ['balance', 'reanimate', 'get', 'set', ('workload', ['run', 'nbs-dbg-like']), 'list']),
]

# Only expose the `nbs partition ...` subcommand tree when the modules are
# available; otherwise argparse would render them as UNIMPLEMETED stubs.
if _nbs_partition_modules:
    default_structure.append(
        ('nbs', [('partition', ['create', 'delete', 'resize', 'get-load-actor-adapter-actor-id', 'io'])]),
    )


def make_command_map_by_structure(subparsers, modules=modules, structure=default_structure):
    module_map = {}
    for module in modules:
        last_name = module.__name__.split('.')[-1]
        module_map[last_name[len(MODULE_PREFIX):].replace('_', '-')] = module

    command_map = {}

    already_added = set()

    def add_commands_by_structue(struct, subparsers, prefix=''):
        for el in struct:
            if isinstance(el, tuple):
                def namespace_barrier():
                    parser = subparsers.add_parser(el[0])
                    group_name = prefix + el[0]
                    command_group_name = group_name.replace('_', '-')
                    new_prefix = group_name + '_'
                    new_prefix_for_command = new_prefix.replace('_', '-')
                    command_dest = new_prefix + 'command'
                    new_subparsers = parser.add_subparsers(dest=command_dest, required=True)
                    add_commands_by_structue(el[1], new_subparsers, new_prefix)
                    command_map[command_group_name] = lambda args: command_map[new_prefix_for_command + getattr(args, command_dest)](args)
                namespace_barrier()
            elif isinstance(el, str):
                def namespace_barrier():
                    command_name = prefix + el
                    key = command_name.replace('_', '-')
                    already_added.add(key)
                    if key in module_map:
                        module = module_map[key]
                        if 'help' in module.__dict__:
                            help = module.help
                        else:
                            help = module.description
                        module.add_options(subparsers.add_parser(
                            el, help=help, description=module.description, hidden=getattr(module, 'hidden', False)))
                        command_map[key] = module.do
                    else:
                        subparsers.add_parser(el, help='UNIMPLEMETED')
                namespace_barrier()
    add_commands_by_structue(structure, subparsers)

    for cmd_name in sorted(set(module_map) - already_added):
        module = module_map[cmd_name]
        module.add_options(subparsers.add_parser(
            cmd_name, help=module.description, hidden=getattr(module, 'hidden', False)))
        command_map[cmd_name] = module.do

    return command_map


class TerminationOutput:
    def __init__(self):
        self._lines = []
        self._hint_lines = []

    def add_line(self, line):
        self._lines.append(line)

    def add_hint_line(self, line):
        self._hint_lines.append(line)

    def print_json(self):
        common.print_json_result('error', '\n'.join(self._lines))

    def print_pretty(self):
        for line in self._lines:
            print(line, file=sys.stderr)
        for line in self._hint_lines:
            print(line, file=sys.stderr)

    def print(self, args):
        if getattr(args, 'format', None) == 'json':
            self.print_json()
        else:
            self.print_pretty()


def run_command(command_map, args):
    output = TerminationOutput()
    try:
        command_map.get(args.global_command)(args)
    except common.ConnectionError as ex:
        output.add_line('Connection Error: {}'.format(ex))
        if common.connection_params.quiet:
            output.add_hint_line("Remove '--quiet' to see more information")
        output.print(args)
        sys.exit(1)
    except common.QueryError as ex:
        output.add_line('Query Error: {}'.format(ex))
        if common.connection_params.quiet:
            output.add_hint_line("Use '--verbose' to see more information")
        output.print(args)
        sys.exit(1)
    except common.GroupSelectionError as ex:
        output.add_line('Group Selection Error: {}'.format(ex))
        output.print(args)
        sys.exit(1)
    except common.InvalidParameterError:
        # InvalidParameterError is rendered with command usage by main().
        raise
    except Exception as ex:
        output.add_line('Unexpected Error: {}'.format(ex))
        output.print(args)
        raise
        sys.exit(1)
