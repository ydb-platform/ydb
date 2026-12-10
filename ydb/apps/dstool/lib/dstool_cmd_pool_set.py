import ydb.apps.dstool.lib.common as common
import ydb.core.protos.blobstorage_base3_pb2 as kikimr_bs3
import sys

description = 'Set storage pool settings that are not part of the pool definition'


def add_options(p):
    p.add_argument('--pool-name', type=str, required=True, action='append', help='Storage pool to change (may be repeated)')
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument('--vdisk-heap-allocator-num-leading-disks', type=int, metavar='N',
                   help='Let VDisks with order number 0 .. N-1 in every group of the pool use the stripe heap; '
                   'applied when a VDisk starts')
    g.add_argument('--reset-vdisk-heap-allocator-num-leading-disks', action='store_true',
                   help='Make the pool inherit blob_storage_config.vdisk_heap_allocator_num_leading_disks again')
    g.add_argument('--vdisk-fresh-logo-blob-btree-num-leading-disks', type=int, metavar='N',
                   help='Use the Fresh LogoBlob B+ tree on the first N VDisks of each group at their next start')
    g.add_argument('--reset-vdisk-fresh-logo-blob-btree-num-leading-disks', action='store_true',
                   help='Restore the cluster-wide Fresh LogoBlob B+ tree count for this pool')
    g.add_argument('--min-huge-blob-size-in-bytes', type=int, metavar='BYTES',
                   help='Set the live huge-blob threshold (1 to 524288 bytes, 0 to inherit the device setting)')
    g.add_argument('--reset-min-huge-blob-size-in-bytes', action='store_true',
                   help='Make the pool inherit the huge-blob threshold for each device type')
    g.add_argument(
        '--target-invariant',
        choices=kikimr_bs3.TGroupState.ETargetInvariant.keys(),
        help='Set the target invariant for a mirror-3-dc pool',
    )
    g.add_argument(
        '--reset-target-invariant', action='store_true', help='Use the default target invariant (NO_INVARIANT)'
    )
    common.add_basic_format_options(p)


def create_request(args, storage_pools):
    request = common.create_bsc_request(args)
    for sp in storage_pools:
        cmd = request.Command.add().UpdateStoragePoolSettings
        cmd.BoxId = sp.BoxId
        cmd.StoragePoolId = sp.StoragePoolId
        if args.vdisk_heap_allocator_num_leading_disks is not None:
            if args.vdisk_heap_allocator_num_leading_disks < 0:
                raise Exception('VDisk heap allocator leading disk count must not be negative')
            cmd.Settings.VDiskHeapAllocatorNumLeadingDisks = args.vdisk_heap_allocator_num_leading_disks
        if args.reset_vdisk_heap_allocator_num_leading_disks:
            cmd.Reset.append('VDiskHeapAllocatorNumLeadingDisks')
        if args.vdisk_fresh_logo_blob_btree_num_leading_disks is not None:
            if args.vdisk_fresh_logo_blob_btree_num_leading_disks < 0:
                raise Exception('Fresh LogoBlob B+ tree leading disk count must not be negative')
            cmd.Settings.VDiskFreshLogoBlobBTreeNumLeadingDisks = args.vdisk_fresh_logo_blob_btree_num_leading_disks
        if args.reset_vdisk_fresh_logo_blob_btree_num_leading_disks:
            cmd.Reset.append('VDiskFreshLogoBlobBTreeNumLeadingDisks')
        if args.min_huge_blob_size_in_bytes is not None:
            if not 0 <= args.min_huge_blob_size_in_bytes <= 512 * 1024:
                raise ValueError('MinHugeBlobSizeInBytes must be between 0 and 524288')
            cmd.Settings.MinHugeBlobSizeInBytes = args.min_huge_blob_size_in_bytes
        if args.reset_min_huge_blob_size_in_bytes:
            cmd.Reset.append('MinHugeBlobSizeInBytes')
        if args.target_invariant is not None:
            cmd.Settings.TargetInvariant = kikimr_bs3.TGroupState.ETargetInvariant.Value(args.target_invariant)
        if args.reset_target_invariant:
            cmd.Reset.append('TargetInvariant')
    return request


def perform_request(request):
    return common.invoke_bsc_request(request)


def is_successful_response(response):
    return common.is_successful_bsc_response(response)


def do(args):
    try:
        storage_pools = []
        all_pools = common.fetch_storage_pools()
        for name in args.pool_name:
            matching = [sp for sp in all_pools if sp.Name == name]
            if not matching:
                raise Exception("Couldn't find storage pool with name %s" % name)
            if len(matching) > 1:
                raise Exception('Storage pool name %s is not unique' % name)
            storage_pools.append(matching[0])

        request = create_request(args, storage_pools)
        response = perform_request(request)
        common.print_request_result(args, request, response)
        if not is_successful_response(response):
            sys.exit(1)
    except Exception as e:
        common.print_status(args, success=False, error_reason=e)
        sys.exit(1)
