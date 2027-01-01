import ydb.core.protos.blobstorage_base3_pb2 as kikimr_bs3
import ydb.core.protos.blobstorage_disk_color_pb2 as disk_color
import ydb.apps.dstool.lib.common as common
import sys
import re
from datetime import timedelta

description = 'Set cluster wide settings'


def add_options(p):
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument('--default-max-slots', type=int, help='Number of maximum slots for PDisks without explicit ExpectedSlotCount setting')
    g.add_argument('--enable-self-heal', action='store_const', const=True, dest='self_heal', help='Enable SelfHeal for cluster')
    g.add_argument('--disable-self-heal', action='store_const', const=False, dest='self_heal', help='Disable SelfHeal for cluster')
    g.add_argument('--enable-donor-mode', action='store_const', const=True, dest='donor_mode', help='Enable donor mode for cluster')
    g.add_argument('--disable-donor-mode', action='store_const', const=False, dest='donor_mode', help='Disable donor mode for cluster')
    g.add_argument('--scrub-periodicity', type=str, metavar='N', help='Scrub periodicity (in NdNhNmNs format or "disable")')
    g.add_argument('--pdisk-space-margin-promille', metavar='N', type=int, help='PDisk space margin measured in ‰')
    g.add_argument('--group-reserve-min', type=int, metavar='N', help='Group reserve constant minimum')
    g.add_argument('--group-reserve-part-ppm', type=int, metavar='N', help='Group reserve linear constant measured in PPM')
    g.add_argument('--max-scrubbed-disks-at-once', type=int, metavar='N', help='Maximum number of simultaneously scrubbed PDisks')
    choices = disk_color.TPDiskSpaceColor.E.keys()
    g.add_argument('--pdisk-space-color-border', choices=choices, help='PDisk space color border')
    g.add_argument('--database-space-block-color', choices=choices,
                   help='Block writes to a database when every group of any of its storage pools reaches this space color '
                        '(GREEN disables blocking)')
    p.add_argument('--database-space-unblock-color', choices=choices,
                   help='Unblock writes when some group of the pool becomes better than this space color; '
                        'must not be worse than the block color (used only with --database-space-block-color; '
                        'when omitted, the block color is used)')
    g.add_argument('--enable-separate-database-space-errors', action='store_const', const=True, dest='separate_database_space_errors',
                   help='Report storage exhaustion separately from database disk quota errors (default for new clusters). '
                        'Enable only when all consumers, including ColumnShard, enforce StorageSpaceExhausted independently on every node.')
    g.add_argument('--disable-separate-database-space-errors', action='store_const', const=False, dest='separate_database_space_errors',
                   help='Report storage exhaustion as a disk quota error. Allow this change to propagate before downgrading.')
    g.add_argument('--bridge-sync-total-rate', type=int, metavar='BYTES_PER_SECOND',
                   help='Limit of bridge syncer reads for the whole cluster in bytes per second (0 means no limit)')
    g.add_argument('--bridge-sync-max-syncers', type=int, metavar='NUM',
                   help='Limit of bridge syncers running at once for the whole cluster (0 means no limit)')
    g.add_argument('--bridge-sync-vertical-slots', type=int, metavar='NUM',
                   help='Number of groups that keep their bridge syncer slots until they get synced, while others take turns '
                        'after each stage (0 means that all groups take turns)')
    choices = kikimr_bs3.TSerialManagementStage.E.keys()
    g.add_argument('--disk-management-mode', type=str, choices=choices, help='Disk management mode')
    g.add_argument('--enable-self-heal-local-policy', action='store_const', const=True, dest='self_heal_local_policy', help='Enable SelfHeal local policy for cluster')
    g.add_argument('--disable-self-heal-local-policy', action='store_const', const=False, dest='self_heal_local_policy', help='Disable SelfHeal local policy for cluster')

    common.add_basic_format_options(p)


def create_request(args):
    if args.dry_run:
        raise Exception('Option --dry-run is not allowed for this command')

    if args.database_space_unblock_color is not None and args.database_space_block_color is None:
        raise Exception('Option --database-space-unblock-color requires --database-space-block-color')

    request = common.create_bsc_request(args)

    if args.disk_management_mode is not None:
        cmd = request.Command.add().MigrateToSerial
        cmd.Stage = kikimr_bs3.TSerialManagementStage.E.Value(args.disk_management_mode)
        return request

    cmd = request.Command.add().UpdateSettings
    if args.default_max_slots is not None:
        cmd.DefaultMaxSlots.append(args.default_max_slots)
    if args.self_heal is not None:
        cmd.EnableSelfHeal.append(args.self_heal)
    if args.donor_mode is not None:
        cmd.EnableDonorMode.append(args.donor_mode)
    if args.scrub_periodicity is not None:
        if args.scrub_periodicity == 'disable':
            d = timedelta()
        else:
            m = re.match(r'^((\d+)d)?((\d+)h)?((\d+)m)?((\d+)s)?$', args.scrub_periodicity)
            if m is None:
                raise Exception('Incorrect scrub periodicity format %s' % args.scrub_periodicity)
            d = timedelta(**dict(zip(['days', 'hours', 'minutes', 'seconds'], map(lambda x: int(x or 0), m.group(2, 4, 6, 8)))))
        cmd.ScrubPeriodicitySeconds.append(int(d.total_seconds()))
    if args.pdisk_space_margin_promille is not None:
        if args.pdisk_space_margin_promille < 0 or args.pdisk_space_margin_promille > 1000:
            raise Exception('Incorrect PDisk space margin setting %f' % args.pdisk_space_margin_promille)
        cmd.PDiskSpaceMarginPromille.append(args.pdisk_space_margin_promille)
    if args.group_reserve_min is not None:
        cmd.GroupReserveMin.append(args.group_reserve_min)
    if args.group_reserve_part_ppm is not None:
        cmd.GroupReservePartPPM.append(args.group_reserve_part_ppm)
    if args.max_scrubbed_disks_at_once is not None:
        cmd.MaxScrubbedDisksAtOnce.append(args.max_scrubbed_disks_at_once)
    if args.pdisk_space_color_border is not None:
        cmd.PDiskSpaceColorBorder.append(disk_color.TPDiskSpaceColor.E.Value(args.pdisk_space_color_border))
    if args.database_space_block_color is not None:
        # both colors are always sent together, as BSC validates them as a pair; GREEN unblock color means
        # "the same as the block color"
        block = disk_color.TPDiskSpaceColor.E.Value(args.database_space_block_color)
        unblock = disk_color.TPDiskSpaceColor.GREEN
        if args.database_space_unblock_color is not None:
            unblock = disk_color.TPDiskSpaceColor.E.Value(args.database_space_unblock_color)
            if unblock > block:
                raise Exception('Database space unblock color %s must not be worse than block color %s' %
                                (args.database_space_unblock_color, args.database_space_block_color))
        cmd.DatabaseSpaceBlockColor.append(block)
        cmd.DatabaseSpaceUnblockColor.append(unblock)
    if args.separate_database_space_errors is not None:
        cmd.EnableSeparateDatabaseSpaceErrors.append(args.separate_database_space_errors)
    if args.bridge_sync_total_rate is not None:
        cmd.BridgeSyncTotalRateBytesPerSecond.append(args.bridge_sync_total_rate)
    if args.bridge_sync_max_syncers is not None:
        cmd.BridgeSyncMaxSyncers.append(args.bridge_sync_max_syncers)
    if args.bridge_sync_vertical_slots is not None:
        cmd.BridgeSyncVerticalSlots.append(args.bridge_sync_vertical_slots)
    if args.self_heal_local_policy is not None:
        cmd.UseSelfHealLocalPolicy.append(args.self_heal_local_policy)

    return request


def perform_request(request):
    return common.invoke_bsc_request(request)


def is_successful_response(response):
    return common.is_successful_bsc_response(response)


def do(args):
    try:
        request = create_request(args)
        response = perform_request(request)
        common.print_request_result(args, request, response)
        if not is_successful_response(response):
            sys.exit(1)
    except Exception as e:
        common.print_status(args, success=False, error_reason=e)
        sys.exit(1)
