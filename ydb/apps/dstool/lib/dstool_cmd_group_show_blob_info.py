import ydb.apps.dstool.lib.common as common
import ydb.apps.dstool.lib.table as table
import json
import re
import sys

description = 'Get blob information from group'

# TLogoBlobID::Parse reads tablet IDs as signed decimal; the other fields use their packed widths.
BLOB_ID_FIELD_BITS = (63, 32, 32, 8, 24, 26, 4)


def add_options(p):
    p.add_argument('--group-id', type=int, required=True, help='Group id')
    p.add_argument('--blob-id', type=str, required=True, help='Blob id, e.g. [72075186224037917:2020:4:2:72707:6337498:0]')
    table.TableOutput([]).add_options(p)


def normalize_blob_id(blob_id):
    value = blob_id.strip()
    if value.startswith('[') and value.endswith(']'):
        fields = [field.strip() for field in value[1:-1].split(':')]
        if len(fields) == len(BLOB_ID_FIELD_BITS) and all(
            re.fullmatch(r'\+?[0-9]+', field) and int(field) < 1 << bits
            for field, bits in zip(fields, BLOB_ID_FIELD_BITS)
        ):
            return '[' + ':'.join(fields) + ']'
    raise ValueError('Invalid blob id, expected [tablet:gen:step:channel:cookie:size:part]')


def process_vslot(vslot, node_mon_map, blob_id):
    page = f'node/{vslot.VSlotId.NodeId}/vdisk/json/getblob'
    params = {
        'node_id': vslot.VSlotId.NodeId,
        'pdisk_id': vslot.VSlotId.PDiskId,
        'vslot_id': vslot.VSlotId.VSlotId,
        'from': blob_id,
        'to': blob_id,
        'internals': 'yes'
    }
    try:
        data = json.loads(common.fetch(page, params, fmt='raw'))
    except common.ConnectionError as e:
        data = {'error_msg': str(e) or 'Connection failed'}
    if data.get('error_msg'):
        slot = vslot.VSlotId
        print(f"VSlot {slot.NodeId}:{slot.PDiskId}:{slot.VSlotId}: {data['error_msg']}", file=sys.stderr)
        return None

    res = []
    if 'logoblobs' in data:
        for blob in data['logoblobs']:
            row = {}
            row['BlobId'] = blob['id']
            row['Status'] = blob['status']
            row['Ingress'] = blob['ingress']
            res.append(row)

    return res


def do(args):
    try:
        blob_id = normalize_blob_id(args.blob_id)
        columns = [
            'BlobId',
            'Status',
            'Ingress',
        ]

        table_output = table.TableOutput(columns, default_visible_columns=columns)

        base_config = common.fetch_base_config()
        group_map = common.build_group_map(base_config)
        if args.group_id not in group_map:
            raise Exception('Unknown group with id %u' % args.group_id)

        group = group_map[args.group_id]
        vslot_map = common.build_vslot_map(base_config)
        node_mon_map = common.fetch_node_mon_map()

        rows = []
        failed = False
        succeeded = False
        for vslot in common.vslots_of_group(group, vslot_map):
            res = process_vslot(vslot, node_mon_map, blob_id)
            if res is None:
                failed = True
                continue
            succeeded = True
            rows.extend(res)

        if failed and not succeeded:
            raise RuntimeError('All VSlots failed to return blob information')
        if rows:
            table_output.dump(rows, args)
    except Exception as e:
        common.print_status(args, success=False, error_reason=str(e))
        sys.exit(1)
