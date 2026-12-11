from argparse import FileType
import json

import ydb.apps.dstool.lib.common as common


description = 'Update S3 credentials or routing for a virtual group or backup pile'


def add_options(p):
    target = p.add_mutually_exclusive_group(required=True)
    target.add_argument('--virtual-group', metavar='NAME', help='name of the virtual group')
    target.add_argument('--backup-pile', metavar='NAME',
                        help='name of the backup pile. Its BlobDepots apply the accepted update in batches')
    p.add_argument('--credentials', type=FileType('r', encoding='utf-8'), metavar='JSON_FILE',
                   help='replacement access_key and secret_key as JSON (use - for stdin)')
    p.add_argument('--route', type=FileType('r', encoding='utf-8'), metavar='JSON_FILE',
                   help='replacement routing fields of TS3BackendSettings (endpoint, scheme, region, addressing, '
                        'proxy and balancer). Omitted routing fields return to their defaults')
    p.add_argument('--confirm-s3-route-change', action='store_true',
                   help='confirm that the new S3 route accesses the same objects, including writes already in flight')


def do(args):
    if not args.credentials and not args.route:
        raise common.QueryError('Provide --credentials, --route, or both')
    request = common.create_bsc_request(args)
    cmd = request.Command.add().UpdateBlobDepotS3
    if args.virtual_group is not None:
        cmd.VirtualGroupName = args.virtual_group
    else:
        cmd.BackupPileName = args.backup_pile
    cmd.ConfirmS3RouteChange = args.confirm_s3_route_change
    if args.credentials:
        try:
            keys = json.load(args.credentials)
        except ValueError:
            raise common.QueryError('Invalid S3 credential JSON') from None
        if not isinstance(keys, dict) or keys.keys() != {'access_key', 'secret_key'} or not all(
                isinstance(value, str) and value for value in keys.values()):
            raise common.QueryError('Expected access_key and secret_key strings on the credential input')
        cmd.Update.Credentials.AccessKey = keys['access_key']
        cmd.Update.Credentials.SecretKey = keys['secret_key']
    if args.route:
        common.parse_s3_settings(args.route.read(), cmd.Update.Route)
        cmd.Update.Route.SetInParent()
    response = common.invoke_bsc_request(request)
    common.print_request_result(args, request, response)
    if not common.is_successful_bsc_response(response):
        raise SystemExit(1)
