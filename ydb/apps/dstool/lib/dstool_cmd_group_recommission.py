import ydb.apps.dstool.lib.common as common
from ydb.apps.dstool.lib.table import TableOutput

description = 'Restore fully decommitted groups to physical storage'

output = TableOutput([
    'GroupId', 'Request', 'Status', 'GroupGeneration', 'Phase', 'CanCancel', 'DecommitStatus', 'BlobDepotId', 'ErrorReason',
], default_sort_order=['GroupId'])


def add_options(p):
    common.add_group_ids_option(p, required=True)
    action = p.add_mutually_exclusive_group(required=True)
    action.add_argument('--start', action='store_true', help='Request restore from BlobDepot')
    action.add_argument('--cancel', action='store_true', help='Request cancellation. Publication can race with this request')
    action.add_argument('--status', action='store_true', help='Show controller phase and whether cancellation is still possible')
    output.add_options(p)


def _status(group):
    info = group.VirtualGroupInfo
    phase = info.RecommissionPhase or 'unknown'
    if not group.HasField('VirtualGroupInfo') and group.VSlotId:
        phase = 'physical'
    return {
        'GroupId': group.GroupId,
        'GroupGeneration': group.GroupGeneration,
        'Phase': phase,
        'CanCancel': phase in ('preparing', 'waiting for slots', 'copying'),
        'DecommitStatus': common.TGroupDecommitStatus.E.Name(info.DecommitStatus),
        'BlobDepotId': info.BlobDepotId or None,
        'ErrorReason': info.ErrorReason,
    }


def do(args):
    groups = common.build_group_map(common.fetch_base_config(cache=False))
    group_ids = list(dict.fromkeys(args.group_ids))
    for group_id in group_ids:
        if group_id not in groups:
            raise common.QueryError(f'Dynamic group {group_id} not found')
        # Older controllers ignore Cancel and could start a restore instead.
        if not args.status and not groups[group_id].VirtualGroupInfo.RecommissionPhase:
            raise common.QueryError(f'Group {group_id} has no recommission phase. Check group state and controller version')
    if args.status:
        output.dump([_status(groups[group_id]) for group_id in group_ids], args)
        return

    request = common.create_bsc_request(args)
    cmd = request.Command.add().RecommissionGroups
    cmd.GroupIds.extend(group_ids)
    cmd.Cancel = args.cancel
    response = common.invoke_bsc_request(request)
    if not common.is_successful_bsc_response(response):
        common.print_request_result(args, request, response)
        raise SystemExit(1)
    if not response.Success and not args.dry_run:
        raise common.QueryError(response.ErrorDescription)

    output.dump([{
        'GroupId': group_id,
        'Request': 'cancel' if args.cancel else 'start',
        'Status': 'dry-run' if args.dry_run else 'accepted',
    } for group_id in group_ids], args)
