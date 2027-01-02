#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Offline equivalent of `ydb admin cluster bridge failover` for YDB bridge clusters.

The regular failover command goes through gRPC (UpdateClusterState) and needs an authenticated administrator. When the
authentication can't be done (e.g. the password is checked by SchemeShard, which is down after the pile failure), this
script builds the same storage configuration offline, from the PDisk metadata read by
`ydbd admin bs disk metadata read <PATH> --json`. The result is written back to ONE PDisk under the static group of a pile
that stays in the cluster with `ydbd admin bs disk metadata write <PATH> --from-json <FILE>`. When that node starts,
distconf spreads the committed configuration over the cluster: in bridge mode nodes pass their storage configuration
to each other in the interconnect handshake, and the root adopts a newer committed one (DescendCommittedStorageConfig).

The script repeats the code path of the regular failover:
  * TUpdateClusterStateRequest (ydb/core/grpc_services/rpc_bridge.cpp): new cluster state from the request;
  * TInvokeRequestHandlerActor::SwitchBridgeClusterState (distconf_invoke_bridge.cpp): checks, pile sync state,
    ResetStaticGroupPileParts (distconf_bridge.cpp);
  * TDistributedConfigKeeper::StartProposition (distconf_fsm.cpp): generation, PrevConfig;
  * TransformConfigBeforeCommit (distconf_bridge.cpp): CheckSynchronizedPiles, UpdateClusterStateGeneration
    (cluster state Guid = XXH3_64bits of the serialized TClusterState), TrimHistoryEntries,
    UpdateBridgeGroupStateGenerations, ExtractStateStorageConfig; they compare the new configuration with its base.
The Fingerprint is not computed here: `metadata write` recomputes it (WritePDiskMetadata).

Versions of ydbd write PrevConfig in two ways: older ones (stable-26-3-1-28-bridge) as the whole parent configuration,
newer ones as SetStorageConfigParent (distconf_persistent_storage.cpp) does, with the parent generation, fingerprint and
node list only. The script writes it the way the base configuration has it (see --prev-config).

Subcommands:
  plan      show piles, static groups and their PDisks (which PDisks to read)
  choose    pick the freshest configuration from `metadata read` results of static group PDisks of the alive piles,
            checking the read quorum
  failover  build the new metadata JSON (the main command)

Only the Python 3 standard library is used (Python 3.6 or newer).
"""

import argparse
import base64
import copy
import json
import os
import shlex
import struct
import sys

M64 = (1 << 64) - 1

########################################################################################################################
# XXH3_64bits (seed 0, default secret) for inputs up to 240 bytes -- a port of contrib/libs/xxhash/xxhash.h

_XXH3_SECRET = bytes([
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
])
_XXH3_SECRET_SIZE_MIN = 136
_PRIME32_1 = 0x9E3779B1
_PRIME32_2 = 0x85EBCA77
_PRIME32_3 = 0xC2B2AE3D
_PRIME64_1 = 0x9E3779B185EBCA87
_PRIME64_2 = 0xC2B2AE3D27D4EB4F
_PRIME64_3 = 0x165667B19E3779F9
_PRIME64_4 = 0x85EBCA77C2B2AE63
_PRIME64_5 = 0x27D4EB2F165667C5
_PRIME_MX1 = 0x165667919E3779F9
_PRIME_MX2 = 0x9FB21C651E98DF25


def _r32(b, off):
    return struct.unpack_from('<I', b, off)[0]


def _r64(b, off):
    return struct.unpack_from('<Q', b, off)[0]


def _swap32(x):
    return struct.unpack('<I', struct.pack('>I', x))[0]


def _swap64(x):
    return struct.unpack('<Q', struct.pack('>Q', x))[0]


def _rotl64(x, r):
    return ((x << r) | (x >> (64 - r))) & M64


def _mul128_fold64(a, b):
    p = a * b
    return (p & M64) ^ (p >> 64)


def _xxh64_avalanche(h):
    h ^= h >> 33
    h = (h * _PRIME64_2) & M64
    h ^= h >> 29
    h = (h * _PRIME64_3) & M64
    h ^= h >> 32
    return h


def _xxh3_avalanche(h):
    h ^= h >> 37
    h = (h * _PRIME_MX1) & M64
    h ^= h >> 32
    return h


def _xxh3_rrmxmx(h, length):
    h ^= _rotl64(h, 49) ^ _rotl64(h, 24)
    h = (h * _PRIME_MX2) & M64
    h ^= ((h >> 35) + length) & M64
    h = (h * _PRIME_MX2) & M64
    return h ^ (h >> 28)


def _xxh3_mix16b(data, off, secret, soff, seed):
    lo = _r64(data, off)
    hi = _r64(data, off + 8)
    return _mul128_fold64(lo ^ ((_r64(secret, soff) + seed) & M64), hi ^ ((_r64(secret, soff + 8) - seed) & M64))


def xxh3_64bits(data, seed=0):
    data = bytes(data)
    n = len(data)
    s = _XXH3_SECRET
    if n <= 16:
        if n > 8:
            bitflip1 = ((_r64(s, 24) ^ _r64(s, 32)) + seed) & M64
            bitflip2 = ((_r64(s, 40) ^ _r64(s, 48)) - seed) & M64
            lo = _r64(data, 0) ^ bitflip1
            hi = _r64(data, n - 8) ^ bitflip2
            acc = (n + _swap64(lo) + hi + _mul128_fold64(lo, hi)) & M64
            return _xxh3_avalanche(acc)
        if n >= 4:
            seed2 = seed ^ ((_swap32(seed & 0xFFFFFFFF) << 32) & M64)
            in1 = _r32(data, 0)
            in2 = _r32(data, n - 4)
            bitflip = ((_r64(s, 8) ^ _r64(s, 16)) - seed2) & M64
            in64 = (in2 + (in1 << 32)) & M64
            return _xxh3_rrmxmx(in64 ^ bitflip, n)
        if n:
            c1 = data[0]
            c2 = data[n >> 1]
            c3 = data[n - 1]
            combined = (c1 << 16) | (c2 << 24) | c3 | (n << 8)
            bitflip = ((_r32(s, 0) ^ _r32(s, 4)) + seed) & M64
            return _xxh64_avalanche(combined ^ bitflip)
        return _xxh64_avalanche(seed ^ (_r64(s, 56) ^ _r64(s, 64)))
    if n <= 128:
        acc = (n * _PRIME64_1) & M64
        if n > 32:
            if n > 64:
                if n > 96:
                    acc += _xxh3_mix16b(data, 48, s, 96, seed)
                    acc += _xxh3_mix16b(data, n - 64, s, 112, seed)
                acc += _xxh3_mix16b(data, 32, s, 64, seed)
                acc += _xxh3_mix16b(data, n - 48, s, 80, seed)
            acc += _xxh3_mix16b(data, 16, s, 32, seed)
            acc += _xxh3_mix16b(data, n - 32, s, 48, seed)
        acc += _xxh3_mix16b(data, 0, s, 0, seed)
        acc += _xxh3_mix16b(data, n - 16, s, 16, seed)
        return _xxh3_avalanche(acc & M64)
    if n <= 240:
        acc = (n * _PRIME64_1) & M64
        rounds = n // 16
        for i in range(8):
            acc = (acc + _xxh3_mix16b(data, 16 * i, s, 16 * i, seed)) & M64
        acc_end = _xxh3_mix16b(data, n - 16, s, _XXH3_SECRET_SIZE_MIN - 17, seed)
        acc = _xxh3_avalanche(acc)
        for i in range(8, rounds):
            acc_end = (acc_end + _xxh3_mix16b(data, 16 * i, s, 16 * (i - 8) + 3, seed)) & M64
        return _xxh3_avalanche((acc + acc_end) & M64)
    raise Fail('XXH3 of inputs longer than 240 bytes is not implemented (cluster state is too long)')


########################################################################################################################
# Errors and small helpers

class Fail(Exception):
    pass


def u64(value):
    """Integer value of a JSON field printed by protobuf (64-bit integers are printed as strings)."""
    if value is None:
        return 0
    if isinstance(value, bool):
        return int(value)
    return int(value)


def u64_json(value):
    return str(int(value))


def warn(msg):
    sys.stderr.write('WARNING: ' + msg + '\n')


def info(msg):
    sys.stderr.write(msg + '\n')


########################################################################################################################
# Enums

PILE_STATES = ['DISCONNECTED', 'NOT_SYNCHRONIZED_1', 'NOT_SYNCHRONIZED_2', 'SYNCHRONIZED', 'SUSPENDED', 'INACTIVE',
               'HOT_STANDBY']
DISCONNECTED, NOT_SYNCHRONIZED_1, NOT_SYNCHRONIZED_2, SYNCHRONIZED, SUSPENDED, INACTIVE, HOT_STANDBY = range(7)

# PileStateTraits (ydb/core/base/bridge.h): RequiresConfigQuorum
REQUIRES_CONFIG_QUORUM = {
    SYNCHRONIZED: True, NOT_SYNCHRONIZED_1: False, NOT_SYNCHRONIZED_2: True,
    DISCONNECTED: False, SUSPENDED: True, INACTIVE: False, HOT_STANDBY: False,
}

# EBridgeFeatureLevel (distconf.h): the level the configuration requires once it has a HOT_STANDBY pile
BRIDGE_FEATURE_LEVEL_HOT_STANDBY = 6

GROUP_STAGES = ['BLOCKS', 'WRITE_KEEP', 'WRITE_KEEP_BARRIER_DONOTKEEP', 'WRITE_KEEP_BARRIER_DONOTKEEP_DATA', 'SYNCED']
STAGE_SYNCED = 4

# NKikimrConfig.TDomainsConfig.TStateStorage.EPileState
SS_PILE_STATES = ['DISCONNECTED', 'NOT_SYNCHRONIZED', 'SYNCHRONIZED', 'PRIMARY', 'PROMOTED', 'DEMOTED']

# public states of Ydb.Bridge.PileState (as shown by `ydb admin cluster bridge list`)
(PUB_PRIMARY, PUB_PROMOTED, PUB_SYNCHRONIZED, PUB_NOT_SYNCHRONIZED, PUB_DISCONNECTED, PUB_SUSPENDED, PUB_INACTIVE,
 PUB_HOT_STANDBY) = ('PRIMARY', 'PROMOTED', 'SYNCHRONIZED', 'NOT_SYNCHRONIZED', 'DISCONNECTED', 'SUSPENDED', 'INACTIVE',
                     'HOT_STANDBY')


def enum_value(value, names, what):
    if value is None:
        return 0
    if isinstance(value, int):
        return value
    if value in names:
        return names.index(value)
    try:
        return int(value)
    except ValueError:
        raise Fail('unknown %s value %r' % (what, value))


def enum_name(value, names):
    return names[value] if 0 <= value < len(names) else value


########################################################################################################################
# TClusterState

CLUSTER_STATE_FIELDS = ('PerPileState', 'PrimaryPile', 'PromotedPile', 'Generation', 'Guid')


class ClusterState(object):
    def __init__(self, js):
        js = js or {}
        # fields of a newer ydbd: kept as they are in to_json(), but not in serialize(), so the Guid differs from
        # the one ydbd would compute (do_failover stops on them unless --skip-guid-check is given)
        self.extra = dict((k, copy.deepcopy(v)) for k, v in js.items() if k not in CLUSTER_STATE_FIELDS)
        self.per_pile = [enum_value(x, PILE_STATES, 'pile state') for x in js.get('PerPileState', [])]
        self.primary = u64(js.get('PrimaryPile'))
        self.promoted = u64(js.get('PromotedPile'))
        self.generation = u64(js.get('Generation'))
        self.guid = u64(js.get('Guid'))

    def copy(self):
        return copy.deepcopy(self)

    def to_json(self):
        # proto3 JSON printing: fields with default values are omitted
        res = {}
        if self.per_pile:
            res['PerPileState'] = [enum_name(x, PILE_STATES) for x in self.per_pile]
        if self.primary:
            res['PrimaryPile'] = self.primary
        if self.promoted:
            res['PromotedPile'] = self.promoted
        if self.generation:
            res['Generation'] = u64_json(self.generation)
        if self.guid:
            res['Guid'] = u64_json(self.guid)
        res.update(copy.deepcopy(self.extra))
        return res

    def serialize(self):
        """Protobuf wire format of NKikimrBridge.TClusterState (proto3) as SerializeToString produces it."""
        out = bytearray()
        if self.per_pile:  # repeated enum, packed
            payload = b''.join(_varint(x) for x in self.per_pile)
            out += b'\x0a' + _varint(len(payload)) + payload
        if self.primary:
            out += b'\x10' + _varint(self.primary)
        if self.promoted:
            out += b'\x18' + _varint(self.promoted)
        if self.generation:
            out += b'\x20' + _varint(self.generation)
        if self.guid:
            out += b'\x29' + struct.pack('<Q', self.guid)
        return bytes(out)

    def same_as(self, other):  # NBridge::IsSameClusterState
        return (self.per_pile == other.per_pile and self.primary == other.primary and
                self.promoted == other.promoted and self.generation == other.generation and self.guid == other.guid
                and self.extra == other.extra)

    def pile_state(self, pile_id):  # NBridge::GetPileState
        if pile_id and pile_id - 1 < len(self.per_pile):
            return self.per_pile[pile_id - 1]
        return INACTIVE

    def public_state(self, pile_id):  # GetPublicBridgePileState (rpc_bridge_base.h)
        if pile_id == self.primary:
            return PUB_PRIMARY
        if pile_id == self.promoted:
            return PUB_PROMOTED
        state = self.per_pile[pile_id - 1]
        return {
            SUSPENDED: PUB_SUSPENDED, DISCONNECTED: PUB_DISCONNECTED, NOT_SYNCHRONIZED_1: PUB_NOT_SYNCHRONIZED,
            NOT_SYNCHRONIZED_2: PUB_NOT_SYNCHRONIZED, SYNCHRONIZED: PUB_SYNCHRONIZED, INACTIVE: PUB_INACTIVE,
            HOT_STANDBY: PUB_HOT_STANDBY,
        }[state]


def _varint(value):
    if value < 0:
        value &= M64
    out = bytearray()
    while True:
        b = value & 0x7F
        value >>= 7
        if value:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def update_cluster_state_guid(cs):  # NStorage::UpdateClusterStateGuid
    cs.guid = xxh3_64bits(cs.serialize())


def validate_bridge_cluster_state(cs):  # ValidateBridgeClusterState (distconf_validate.cpp)
    n = len(cs.per_pile)
    if not cs.primary or cs.primary - 1 >= n:
        return 'Incorrect primary pile'
    if not cs.promoted or cs.promoted - 1 >= n:
        return 'Incorrect promoted pile'
    if cs.per_pile[cs.primary - 1] != SYNCHRONIZED:
        return 'Incorrect primary pile state'
    if cs.per_pile[cs.promoted - 1] != SYNCHRONIZED:
        return 'Incorrect promoted pile state'
    for x in cs.per_pile:
        if not (0 <= x < len(PILE_STATES)):
            return 'Incorrect pile state'
    return None


########################################################################################################################
# Reading metadata

def load_json(path):
    try:
        with open(path, 'r') as f:
            text = f.read()
    except (IOError, OSError) as e:
        raise Fail('can not read %s: %s' % (path, e))
    try:
        return json.loads(text)
    except ValueError as e:
        raise Fail('%s is not JSON (is it the output of `metadata read --json`?): %s' % (path, e))


def load_record(path):
    rec = load_json(path)
    if not isinstance(rec, dict):
        raise Fail('%s: JSON object expected' % path)
    unknown = set(rec) - {'CommittedStorageConfig', 'ProposedStorageConfig'}
    if unknown:
        raise Fail('%s: unexpected keys %s, expected the output of `ydbd admin bs disk metadata read --json`'
                   % (path, sorted(unknown)))
    return rec


def fingerprint_of(config):
    return config.get('Fingerprint', '')


def fingerprint_hex(config):
    fp = fingerprint_of(config)
    try:
        return base64.b64decode(fp).hex() if fp else '-'
    except Exception:
        return fp


########################################################################################################################
# Configuration model helpers

class Piles(object):
    """Pile ids and names (TPileRegistry, or names given on the command line for configs without the registry)."""

    def __init__(self, config, pile_names_arg):
        cs = ClusterState(config.get('ClusterState'))
        registry = config.get('ClusterStateDetails', {}).get('PileRegistry')
        self.names = []  # index = pile id - 1; None for a free slot
        if registry is not None:
            for pile in registry.get('Piles', []):
                self.names.append(pile.get('Name') if 'Name' in pile else None)
            self.implicit = u64(registry.get('ImplicitPileId'))
            self.source = 'PileRegistry'
            if pile_names_arg:
                given = [x.strip() for x in pile_names_arg.split(',')]
                if given != [x for x in self.names]:
                    raise Fail('--pile-names %s do not match the pile registry of the configuration %s'
                               % (given, self.names))
        elif pile_names_arg:
            self.names = [x.strip() for x in pile_names_arg.split(',')]
            self.implicit = 1 if len(self.names) == 1 else 0
            self.source = '--pile-names'
        else:
            raise Fail('the configuration has no ClusterStateDetails.PileRegistry; give the pile names in the order '
                       'of bridge_config.piles of the cluster config with --pile-names NAME1,NAME2,...')
        if len(self.names) != len(cs.per_pile):
            raise Fail('number of piles in %s (%d) differs from the number of pile states in ClusterState (%d)'
                       % (self.source, len(self.names), len(cs.per_pile)))

    def count(self):
        return len(self.names)

    def id_by_name(self, name):
        for i, n in enumerate(self.names):
            if n is not None and n == name:
                return i + 1
        raise Fail('Invalid pile name# %s (known piles: %s)' % (name, ', '.join(self.known())))

    def known(self):
        return [repr(n) for n in self.names if n is not None]

    def name(self, pile_id):
        if 1 <= pile_id <= len(self.names):
            n = self.names[pile_id - 1]
            return '(free slot)' if n is None else n
        return '(pile id %d)' % pile_id

    def pile_of_location(self, location):
        name = (location or {}).get('BridgePileName')
        if name is None:
            return self.implicit
        for i, n in enumerate(self.names):
            if n is not None and n == name:
                return i + 1
        return 0


def service_set(config):
    return config.get('BlobStorageConfig', {}).get('ServiceSet', {})


def group_id(group):
    return u64(group.get('GroupID'))


def bridge_pile_parts(group):
    """[(pile_id, pile_json)] of the bridge proxy group, absent parts skipped (NBridge::ForEachGroupPile)."""
    res = []
    for i, pile in enumerate(group.get('BridgeGroupState', {}).get('Pile', [])):
        if not pile.get('Absent', False):
            res.append((i + 1, pile))
    return res


def get_group_pile(group, pile_id):  # NBridge::GetGroupPile
    piles = group.get('BridgeGroupState', {}).get('Pile', [])
    if not pile_id or len(piles) <= pile_id - 1:
        return None
    pile = piles[pile_id - 1]
    return None if pile.get('Absent', False) else pile


def static_group_piles(config):
    """groupId -> pile id of the group, for groups referenced as pile parts of bridge proxy groups."""
    res = {}
    for group in service_set(config).get('Groups', []):
        if 'BridgeGroupState' in group:
            for pile_id, pile in bridge_pile_parts(group):
                res[u64(pile.get('GroupId'))] = pile_id
    for group in service_set(config).get('Groups', []):
        gid = group_id(group)
        if gid not in res and 'BridgePileId' in group:
            res[gid] = u64(group.get('BridgePileId'))
    return res


def nodes_by_id(config):
    return {u64(n.get('NodeId')): n for n in config.get('AllNodes', [])}


def enumerate_config_drives(config):
    """[(node_json, drive_path)] like EnumerateConfigDrives (distconf.h)."""
    bsc = config.get('BlobStorageConfig', {})
    if 'DefineBox' not in bsc:
        return []
    host_configs = {u64(h.get('HostConfigId')): h for h in bsc.get('DefineHostConfig', [])}
    nodes = nodes_by_id(config)
    res = []
    for host in bsc['DefineBox'].get('Host', []):
        node = nodes.get(u64(host.get('EnforcedNodeId')))
        hc = host_configs.get(u64(host.get('HostConfigId')))
        if node is None or hc is None:
            continue
        for drive in hc.get('Drive', []):
            res.append((node, drive.get('Path', '')))
        for key in ('Rot', 'Ssd', 'Nvme'):
            for path in hc.get(key, []):
                res.append((node, path))
    return res


def static_vdisks(config):
    """[(groupId, vdisk_json, pdisk_json or None, node_json or None)] of the static groups, donors and DESTROY skipped
    (as HasStorageQuorum does)."""
    ss = service_set(config)
    pdisks = {}
    for p in ss.get('PDisks', []):
        pdisks[(u64(p.get('NodeID')), u64(p.get('PDiskID')))] = p
    nodes = nodes_by_id(config)
    res = []
    for v in ss.get('VDisks', []):
        if v.get('EntityStatus') == 'DESTROY' or 'DonorMode' in v:
            continue
        loc = v.get('VDiskLocation', {})
        key = (u64(loc.get('NodeID')), u64(loc.get('PDiskID')))
        res.append((u64(v.get('VDiskID', {}).get('GroupID')), v, pdisks.get(key), nodes.get(key[0])))
    return res


# Quorum rules of the static groups (TTopology::CreateQuorumChecker, blobstorage_groupinfo.cpp). For TQuorumCheckerOrdinary
# and TQuorumCheckerMirror3of4: ErasureSpecies -> the number of fail domains that may fail.
ERASURE_FAILED_DOMAINS = {
    0: 0,   # ErasureNone
    4: 2,   # Erasure4Plus2Block
    10: 3,  # Erasure4Plus3Block
    12: 3,  # Erasure3Plus3Block
    18: 2,  # ErasureMirror3of4
    19: 2,  # Erasure8Plus2Block
}
ERASURE_MIRROR_3DC = 9


def group_quorum(group, confirmed):
    """CheckQuorumForGroup: True if the VDisks in `confirmed` ((ring, domain, vdisk) of the group) make a quorum of the
    group. A fail domain counts only when all its VDisks are confirmed; the others are failed."""
    species = u64(group.get('ErasureSpecies'))
    failed = []  # number of failed fail domains in every ring (fail realm)
    for r, ring in enumerate(group.get('Rings', [])):
        n = 0
        for d, domain in enumerate(ring.get('FailDomains', [])):
            if any((r, d, v) not in confirmed for v in range(len(domain.get('VDiskLocations', [])))):
                n += 1
        failed.append(n)
    if species == ERASURE_MIRROR_3DC:  # TQuorumCheckerMirror3dc
        return sum(1 for n in failed if n >= 1) <= 2 and sum(1 for n in failed if n >= 2) <= 1
    if species not in ERASURE_FAILED_DOMAINS:
        raise Fail('static group %d has erasure species %d unknown to this script' % (group_id(group), species))
    return sum(failed) <= ERASURE_FAILED_DOMAINS[species]


def has_storage_quorum(config, disks):
    """HasStorageQuorum (distconf_quorum.cpp) for the PDisks `disks` ({(host, path)}): every static group with VDisks
    of its own has a quorum, except the pile parts of the piles outside the configuration quorum of `config`."""
    cs = ClusterState(config.get('ClusterState'))
    group_piles = static_group_piles(config)
    confirmed = {}  # groupId -> {(ring, domain, vdisk)}
    for gid, v, pdisk, node in static_vdisks(config):
        if ((node or {}).get('Host'), (pdisk or {}).get('Path')) in disks:
            vid = v.get('VDiskID', {})
            confirmed.setdefault(gid, set()).add((u64(vid.get('Ring')), u64(vid.get('Domain')), u64(vid.get('VDisk'))))
    for group in service_set(config).get('Groups', []):
        gid = group_id(group)
        if 'BridgeGroupState' in group and not group.get('Rings'):
            continue  # a bridge proxy group has no VDisks of its own
        pile_id = group_piles.get(gid)
        if pile_id and not REQUIRES_CONFIG_QUORUM[cs.pile_state(pile_id)]:
            continue
        if not group_quorum(group, confirmed.get(gid, set())):
            return False
    return True


def has_disk_quorum(config, piles, disks):
    """HasDiskQuorum (distconf_quorum.cpp) for the drives `disks` ({(host, path)}): in every pile of the configuration
    quorum of `config`, a strict majority of the data centers has a strict majority of its drives
    (EnumerateConfigDrives) in `disks`. None if the configuration lists no drives."""
    drives = enumerate_config_drives(config)
    if not drives:
        return None
    cs = ClusterState(config.get('ClusterState'))
    status = dict((i + 1, {}) for i, state in enumerate(cs.per_pile) if REQUIRES_CONFIG_QUORUM[state])
    for node, path in drives:
        location = node.get('Location', {})
        pile_id = piles.pile_of_location(location)
        if pile_id in status:
            dc = status[pile_id].setdefault(location.get('DataCenter', ''), [0, 0])
            dc[0 if (node.get('Host'), path) in disks else 1] += 1
    for dcs in status.values():
        good = sum(1 for ok, err in dcs.values() if ok > err)
        if good <= len(dcs) - good:
            return False
    return True


def node_name(node):
    if node is None:
        return '?'
    return '%s:%s' % (node.get('Host', '?'), node.get('Port', '?'))


########################################################################################################################
# The failover itself

class Report(object):
    def __init__(self):
        self.lines = []

    def __call__(self, msg):
        self.lines.append(msg)


def build_new_cluster_state(cs, piles, down_names, new_primary_name, report):
    """TUpdateClusterStateRequest (rpc_bridge.cpp) for the request made by `bridge failover`:
    {pile: DISCONNECTED} for every --pile and {new-primary: PRIMARY}."""
    updates = []
    for name in down_names:
        updates.append((name, PUB_DISCONNECTED))
    if new_primary_name:
        updates.append((new_primary_name, PUB_PRIMARY))
    if not updates:
        raise Fail('Updates list cannot be empty')
    seen = set()
    for name, _ in updates:  # ValidateRequest
        if name in seen:
            raise Fail('duplicate update for pile name# %s' % name)
        seen.add(name)

    upd = {}
    for name, state in updates:
        upd[piles.id_by_name(name)] = state

    for pile_id, state in upd.items():
        current = cs.per_pile[pile_id - 1]
        if current == SUSPENDED and state not in (PUB_DISCONNECTED, PUB_NOT_SYNCHRONIZED):
            raise Fail('cannot update suspended pile: %s' % piles.name(pile_id))
        if current == INACTIVE:
            raise Fail('pile is not added to the cluster: %s' % piles.name(pile_id))

    new = cs.copy()
    final_primary = None
    final_promoted = None
    for i in range(len(cs.per_pile)):
        pile_id = i + 1
        public = upd.get(pile_id) or cs.public_state(pile_id)
        if public == PUB_PRIMARY:
            if final_primary:
                raise Fail('Multiple primary piles are not allowed, found %s and %s'
                           % (piles.name(final_primary), piles.name(pile_id)))
            final_primary = pile_id
        elif public == PUB_PROMOTED:
            if final_promoted:
                raise Fail('Multiple promoted piles are not allowed, found %s and %s'
                           % (piles.name(final_promoted), piles.name(pile_id)))
            final_promoted = pile_id
        if pile_id not in upd:
            continue  # piles not mentioned in the request keep their exact internal state
        new.per_pile[i] = {
            PUB_PRIMARY: SYNCHRONIZED, PUB_PROMOTED: SYNCHRONIZED, PUB_SYNCHRONIZED: SYNCHRONIZED,
            PUB_NOT_SYNCHRONIZED: NOT_SYNCHRONIZED_1, PUB_DISCONNECTED: DISCONNECTED, PUB_SUSPENDED: SUSPENDED,
        }[public]
    if not final_primary:
        raise Fail('Request must result in a state with one primary pile (the primary pile %s is going down: '
                   'give --new-primary)' % piles.name(cs.primary))
    if not final_promoted:
        final_promoted = final_primary
    if new.per_pile[final_primary - 1] == SUSPENDED:
        raise Fail('primary pile cannot be suspended')
    if new.per_pile[final_promoted - 1] == SUSPENDED:
        raise Fail('promoted pile cannot be suspended')
    new.primary = final_primary
    new.promoted = final_promoted
    new.generation = cs.generation + 1
    return new


def switch_bridge_cluster_state(config, new_cs, piles, report):
    """TInvokeRequestHandlerActor::SwitchBridgeClusterState (distconf_invoke_bridge.cpp) up to StartProposition."""
    num_piles = piles.count()
    if len(new_cs.per_pile) != num_piles:
        raise Fail('Incorrect number of per-pile states in new config')
    err = validate_bridge_cluster_state(new_cs)
    if err:
        raise Fail(err)

    current = ClusterState(config['ClusterState'])
    details = config.setdefault('ClusterStateDetails', {})
    pending = details.get('PendingPileOperation')
    pending_pile = u64(pending.get('BridgePileId')) if pending is not None else 0
    num_different = 0
    only_disconnects = True
    for i in range(num_piles):
        cur, nxt = current.per_pile[i], new_cs.per_pile[i]
        if cur == nxt:
            continue
        num_different += 1
        only_disconnects = only_disconnects and nxt == DISCONNECTED
        if cur == INACTIVE:
            raise Fail("Pile '%s' is not added to the cluster" % piles.name(i + 1))
        if pending is not None and pending_pile == i + 1:
            kind = pending.get('Kind', 'ADD')
            raise Fail("Pile '%s' is being %s the cluster, its state can't be changed until BSC finishes"
                       % (piles.name(i + 1), 'added to' if kind in ('ADD', 0) else 'removed from'))
        if nxt == SYNCHRONIZED:
            raise Fail("Can't switch to SYNCHRONIZED directly")
        if nxt == NOT_SYNCHRONIZED_1 and cur == SYNCHRONIZED:
            raise Fail('Invalid transition from SYNCHRONIZED to NOT_SYNCHRONIZED_1')
        if nxt == NOT_SYNCHRONIZED_2:
            raise Fail("Can't switch to NOT_SYNCHRONIZED_2 directly")
        if nxt == SUSPENDED and cur != SYNCHRONIZED:  # newer ydbd; the failover does not suspend piles
            raise Fail("Pile '%s' is %s, only SYNCHRONIZED pile can be suspended; switch it to DISCONNECTED instead"
                       % (piles.name(i + 1), PILE_STATES[cur]))
        if nxt == INACTIVE:
            raise Fail("Can't switch to INACTIVE, pile has to be removed from the cluster")
    if num_different > 1 and not only_disconnects:
        raise Fail('Too many state changes in new configuration')
    if current.generation + 1 != new_cs.generation:
        raise Fail('New cluster state generation# %d expected# %d' % (new_cs.generation, current.generation + 1))

    changed = [(i, current.per_pile[i]) for i in range(num_piles) if current.per_pile[i] != new_cs.per_pile[i]]
    cs = new_cs.copy()
    config['ClusterState'] = cs.to_json()

    def mark_pile_unsynced(index):
        states = details.setdefault('PileSyncState', [])
        for j, item in enumerate(states):
            if u64(item.get('BridgePileId')) - 1 == index:
                del states[j]
                break
        entry = {'BridgePileId': index + 1, 'BecameUnsyncedGeneration': u64_json(cs.generation),
                 'UnsyncedBSC': True}
        states.append(entry)
        report('  PileSyncState: pile %s became unsynced in cluster state generation %d'
               % (piles.name(index + 1), cs.generation))

    reset = []
    source_lost = False
    for index, prev in changed:
        state = cs.per_pile[index]
        if state in (DISCONNECTED, SUSPENDED, HOT_STANDBY):
            mark_pile_unsynced(index)
            reset.append(index)
            source_lost = source_lost or prev == SYNCHRONIZED
        elif state == NOT_SYNCHRONIZED_1:
            if prev == NOT_SYNCHRONIZED_2:
                mark_pile_unsynced(index)
        else:
            # NOT_SYNCHRONIZED_2 comes only from HOT_STANDBY by request of a pile rejoin, not of the failover
            raise Fail('invalid transition')
    if source_lost:
        for index in range(len(cs.per_pile)):
            if cs.per_pile[index] in (NOT_SYNCHRONIZED_1, NOT_SYNCHRONIZED_2):
                mark_pile_unsynced(index)
                reset.append(index)
    if reset:
        reset_static_group_pile_parts(config, [i + 1 for i in reset], cs.generation, piles, report)

    if HOT_STANDBY in cs.per_pile:
        # the pile got HOT_STANDBY by an earlier request, which has set the feature level required already; ydbd
        # also checks here that the connected nodes support it, which can't be done offline
        registry = details.get('PileRegistry')
        level = u64(registry.get('RequiredFeatureLevel')) if registry is not None else 0
        if registry is not None and registry.get('PileListChanged'):
            level = max(level, 1)  # GetRequiredBridgeFeatureLevel: BridgeFeatureLevelPileList
        if level < BRIDGE_FEATURE_LEVEL_HOT_STANDBY:
            if registry is None:
                warn('the configuration has a HOT_STANDBY pile, but no PileRegistry to require bridge feature level %d '
                     'in; left as it is' % BRIDGE_FEATURE_LEVEL_HOT_STANDBY)
            else:
                registry['RequiredFeatureLevel'] = BRIDGE_FEATURE_LEVEL_HOT_STANDBY
                report('  PileRegistry: required bridge feature level %d -> %d (a pile is HOT_STANDBY); nodes of older '
                       'versions will not connect' % (level, BRIDGE_FEATURE_LEVEL_HOT_STANDBY))


def set_vdisk_id(vdisk, group_generation):
    """VDiskIDFromVDiskID(vdiskId, proto) sets all five fields of TVDiskID."""
    vid = vdisk.setdefault('VDiskID', {})
    vid['GroupID'] = u64(vid.get('GroupID'))
    vid['GroupGeneration'] = group_generation
    vid['Ring'] = u64(vid.get('Ring'))
    vid['Domain'] = u64(vid.get('Domain'))
    vid['VDisk'] = u64(vid.get('VDisk'))


def update_static_vdisk_generations(config, new_generations):  # UpdateStaticVDiskGenerations
    for vdisk in service_set(config).get('VDisks', []):
        vid = vdisk.get('VDiskID', {})
        gid = u64(vid.get('GroupID'))
        if gid in new_generations and new_generations[gid] == u64(vid.get('GroupGeneration')) + 1:
            set_vdisk_id(vdisk, new_generations[gid])


def reset_static_group_pile_parts(config, pile_ids, became_unsynced_generation, piles, report):
    """ResetStaticGroupPileParts (distconf_bridge.cpp)."""
    groups = service_set(config).get('Groups', [])
    group_map = {group_id(g): g for g in groups}
    changed = {}
    # the C++ code walks a hash map; the result does not depend on the order
    for g in groups:
        if 'BridgeGroupState' not in g:
            continue
        for pile_id in pile_ids:
            pile = get_group_pile(g, pile_id)
            if pile is None:
                raise Fail('static group %d has no part in pile %s' % (group_id(g), piles.name(pile_id)))
            pile.pop('Stage', None)  # ClearStage
            pile['BecameUnsyncedGeneration'] = u64_json(became_unsynced_generation)
        for pile_id, pile in bridge_pile_parts(g):
            ref_id = u64(pile.get('GroupId'))
            ref = group_map.get(ref_id)
            if ref is None:
                raise Fail('static group %d refers to unknown group %d' % (group_id(g), ref_id))
            if u64(ref.get('GroupGeneration')) != u64(pile.get('GroupGeneration')):
                raise Fail('static group %d: generation of its part %d in pile %s is %d, the group has %d'
                           % (group_id(g), ref_id, piles.name(pile_id), u64(pile.get('GroupGeneration')),
                              u64(ref.get('GroupGeneration'))))
            ref['GroupGeneration'] = u64(ref.get('GroupGeneration')) + 1
            pile['GroupGeneration'] = ref['GroupGeneration']
            changed[ref_id] = ref['GroupGeneration']
            report('  static group %d (part of %d in pile %s): generation %d -> %d'
                   % (ref_id, group_id(g), piles.name(pile_id), ref['GroupGeneration'] - 1, ref['GroupGeneration']))
        if group_id(g) not in changed:  # BumpBridgeProxyGeneration
            g['GroupGeneration'] = u64(g.get('GroupGeneration')) + 1
            report('  static bridge proxy group %d: generation %d -> %d'
                   % (group_id(g), g['GroupGeneration'] - 1, g['GroupGeneration']))
    update_static_vdisk_generations(config, changed)


def check_synchronized_piles(config, report):  # CheckSynchronizedPiles
    details = config.get('ClusterStateDetails')
    if details is None:
        return
    cs = ClusterState(config['ClusterState'])
    states = details.get('PileSyncState', [])
    i = 0
    while i < len(states):
        state = states[i]
        pile_id = u64(state.get('BridgePileId'))

        def static_groups_synced():
            for g in service_set(config).get('Groups', []):
                if 'BridgeGroupState' not in g:
                    continue
                pile = get_group_pile(g, pile_id)
                if pile is None:
                    return False
                if enum_value(pile.get('Stage'), GROUP_STAGES, 'stage') != STAGE_SYNCED:
                    return False
            return True

        if (not state.get('UnsyncedBSC', False) and cs.per_pile[pile_id - 1] == NOT_SYNCHRONIZED_2
                and static_groups_synced()):
            del states[i]
            cs.per_pile[pile_id - 1] = SYNCHRONIZED
            config['ClusterState'] = cs.to_json()
            report('  pile %d finished its synchronization: SYNCHRONIZED' % pile_id)
            continue
        i += 1


def update_cluster_state_generation(config, prev, report):  # UpdateClusterStateGeneration
    if 'ClusterState' not in config:
        return
    cs = ClusterState(config['ClusterState'])
    if (not u64(prev.get('Generation')) or 'ClusterState' not in prev
            or not cs.same_as(ClusterState(prev['ClusterState']))):
        if 'ClusterState' in prev:
            prev_generation = ClusterState(prev['ClusterState']).generation
        elif 'ClusterStateGeneration' in prev.get('BridgeRollback', {}):
            prev_generation = u64(prev['BridgeRollback']['ClusterStateGeneration'])
        elif 'BridgeRollback' in prev:
            prev_generation = u64(prev.get('Generation'))
        else:
            prev_generation = 0
        cs.generation = prev_generation + 1
        update_cluster_state_guid(cs)
        config['ClusterState'] = cs.to_json()
        entry = {'ClusterState': cs.to_json()}
        unsynced = [i + 1 for i, s in enumerate(cs.per_pile) if s != INACTIVE]
        if unsynced:
            entry['UnsyncedPiles'] = unsynced
        config.setdefault('ClusterStateDetails', {}).setdefault('UnsyncedHistory', []).append(entry)
        report('  cluster state generation %d, Guid %d' % (cs.generation, cs.guid))


def trim_history_entries(config, prev, keep_cs_generation=None):  # TrimHistoryEntries
    """`keep_cs_generation`: keep the history from this cluster state generation on, even if TrimHistoryEntries would
    drop it (nodes may start with that cluster state, see do_failover)."""
    details = config.get('ClusterStateDetails')
    if details is None:
        return
    history = details.get('UnsyncedHistory', [])
    cs = ClusterState(config['ClusterState'])
    prev_cs = ClusterState(prev.get('ClusterState'))
    max_fully_synced = -1
    for i, entry in enumerate(history):
        unsynced = [u64(x) for x in entry.get('UnsyncedPiles', [])]
        j = 0
        while j < len(unsynced):
            pile_id = unsynced[j]
            state = cs.pile_state(pile_id)
            prev_state = prev_cs.pile_state(pile_id)
            if state == INACTIVE or (REQUIRES_CONFIG_QUORUM[state] and REQUIRES_CONFIG_QUORUM[prev_state]):
                unsynced[j], unsynced[-1] = unsynced[-1], unsynced[j]  # SwapElements(j--, size - 1); RemoveLast()
                unsynced.pop()
                continue
            j += 1
        if unsynced:
            entry['UnsyncedPiles'] = unsynced
        else:
            entry.pop('UnsyncedPiles', None)
        entry_generation = ClusterState(entry.get('ClusterState')).generation
        if not unsynced and entry_generation <= prev_cs.generation and \
                (keep_cs_generation is None or entry_generation <= keep_cs_generation):
            max_fully_synced = i
    if max_fully_synced > 0:
        del history[0:max_fully_synced]
    if 'UnsyncedHistory' in details:
        if history:
            details['UnsyncedHistory'] = history
        else:
            del details['UnsyncedHistory']


def update_bridge_group_state_generations(config, prev):  # UpdateBridgeGroupStateGenerations
    if 'ClusterState' not in config:
        return
    prev_generations = {}
    for g in service_set(prev).get('Groups', []):
        prev_generations[group_id(g)] = u64(g.get('GroupGeneration'))
    generation = ClusterState(config['ClusterState']).generation
    for g in service_set(config).get('Groups', []):
        if 'BridgeGroupState' not in g:
            continue
        gid = group_id(g)
        if gid not in prev_generations or prev_generations[gid] != u64(g.get('GroupGeneration')):
            state = g['BridgeGroupState']
            value = max(u64(state.get('ClusterStateGeneration')), generation)
            if value:
                state['ClusterStateGeneration'] = u64_json(value)


def extract_state_storage_config(config, piles, report):  # ExtractStateStorageConfig
    if 'ClusterState' not in config:
        return
    cs = ClusterState(config['ClusterState'])
    for key in ('StateStorageConfig', 'StateStorageBoardConfig', 'SchemeBoardConfig'):
        if key not in config:
            continue
        pb = config[key]
        pb['ClusterStateGeneration'] = u64_json(cs.generation)
        pb['ClusterStateGuid'] = u64_json(cs.guid)
        if not pb.get('RingGroups') or 'Ring' in pb:
            raise Fail('%s: configuration has Ring field set or no RingGroups' % key)
        states = []
        for ring_group in pb['RingGroups']:
            if 'BridgePileId' not in ring_group:
                raise Fail('%s: bridge pile id is not set for a ring group' % key)
            pile_id = u64(ring_group['BridgePileId'])
            if not (pile_id and pile_id - 1 < len(cs.per_pile)):
                raise Fail('%s: bridge pile id is out of bounds' % key)
            if pile_id == cs.primary:
                state = 'PRIMARY' if pile_id == cs.promoted else 'DEMOTED'
            elif pile_id == cs.promoted:
                state = 'PROMOTED'
            else:
                state = {
                    DISCONNECTED: 'DISCONNECTED', NOT_SYNCHRONIZED_1: 'DISCONNECTED', SUSPENDED: 'DISCONNECTED',
                    HOT_STANDBY: 'DISCONNECTED', NOT_SYNCHRONIZED_2: 'NOT_SYNCHRONIZED', SYNCHRONIZED: 'SYNCHRONIZED', INACTIVE: None,
                }[cs.per_pile[pile_id - 1]]
            if state is None:
                raise Fail("%s: can't determine correct pile state for ring group" % key)
            ring_group['PileState'] = state
            states.append('%s=%s' % (piles.name(pile_id), state))
        report('  %s: %s' % (key, ', '.join(states)))


def prev_config_style(base):
    """How the ydbd that has written `base` writes PrevConfig: 'full' (the whole parent configuration, older versions),
    'parent' (SetStorageConfigParent) or None if it can't be seen."""
    prev = base.get('PrevConfig')
    if prev is None:
        return None
    if 'ServiceSet' in prev.get('BlobStorageConfig', {}) or 'StateStorageConfig' in prev:
        return 'full'
    return 'parent'


def make_prev_config(config, parent, style):
    """PrevConfig of `config` proposed on top of `parent`, as StartProposition (distconf_fsm.cpp) makes it."""
    if style == 'full':
        prev = copy.deepcopy(parent)
        prev.pop('PrevConfig', None)
        return prev
    # SetStorageConfigParent (distconf_persistent_storage.cpp)
    prev = {}
    if u64(parent.get('Generation')):
        prev['Generation'] = parent['Generation']
    if parent.get('Fingerprint'):
        prev['Fingerprint'] = parent['Fingerprint']
    if parent.get('AllNodes'):
        prev['AllNodes'] = copy.deepcopy(parent['AllNodes'])
    bs = parent.get('BlobStorageConfig', {})
    if u64(config.get('Generation')) == 1 and not u64(parent.get('Generation')) and 'DefineBox' in bs:
        prev['BlobStorageConfig'] = {'DefineBox': copy.deepcopy(bs['DefineBox'])}
        if 'DefineHostConfig' in bs:
            prev['BlobStorageConfig']['DefineHostConfig'] = copy.deepcopy(bs['DefineHostConfig'])
    if (not config.get('SelfManagementConfig', {}).get('Enabled')
            and parent.get('SelfManagementConfig', {}).get('Enabled')):
        prev['SelfManagementConfig'] = {'Enabled': True}
    details = parent.get('ClusterStateDetails', {})
    if (not config.get('ClusterStateDetails', {}).get('BscConversionPending')
            and details.get('BscConversionPending')):
        prev['ClusterState'] = copy.deepcopy(parent.get('ClusterState', {}))
        prev['ClusterStateDetails'] = {'BscConversionPending': True}
        if details.get('BscConversionId'):
            prev['ClusterStateDetails']['BscConversionId'] = details['BscConversionId']
    return prev


def max_generation_in(rec):
    gens = []
    for key in ('CommittedStorageConfig', 'ProposedStorageConfig'):
        if key in rec:
            gens.append(u64(rec[key].get('Generation')))
    return max(gens) if gens else 0


def has_config(rec):
    """True if the record read holds a configuration of a nonzero generation. distconf counts only such PDisks as read
    (readDrives of ProcessCollectConfigs): an empty one (`{}`) may be a replacement that tells nothing of the past."""
    return max_generation_in(rec or {}) > 0


def describe_cluster_state(cs, piles):
    parts = []
    for i in range(len(cs.per_pile)):
        parts.append('%s=%s(%s)' % (piles.name(i + 1), cs.public_state(i + 1), PILE_STATES[cs.per_pile[i]]))
    return 'generation %d: %s' % (cs.generation, ', '.join(parts))


def cluster_states_of(config):
    """(where, JSON) of every cluster state stored in the configuration."""
    res = [('ClusterState', config.get('ClusterState')),
           ('PrevConfig.ClusterState', config.get('PrevConfig', {}).get('ClusterState'))]
    for i, entry in enumerate(config.get('ClusterStateDetails', {}).get('UnsyncedHistory', [])):
        res.append(('ClusterStateDetails.UnsyncedHistory[%d].ClusterState' % i, entry.get('ClusterState')))
    return [(where, js) for where, js in res if js]


def unknown_cluster_state_fields(config):
    """Description of the cluster states that have fields unknown to this script, or None."""
    found = []
    for where, js in cluster_states_of(config):
        extra = sorted(ClusterState(js).extra)
        if extra:
            found.append('  %s has %s: %s' % (where, ', '.join(extra), json.dumps(js, sort_keys=True)))
    return '\n'.join(found) if found else None


def check_guid_chain(config, piles):
    """Check that the Guid algorithm of this script reproduces the Guids already present in the configuration:
    every cluster state that follows the previous one by generation has Guid = XXH3(state with previous Guid)."""
    states = {}  # generation -> (ClusterState, where it was found, its JSON)
    for where, js in cluster_states_of(config):
        cs = ClusterState(js)
        states.setdefault(cs.generation, (cs, where, js))
    checked = 0
    for gen, (cs, where, js) in sorted(states.items()):
        if gen - 1 not in states:
            continue
        prev, prev_where, prev_js = states[gen - 1]
        probe = cs.copy()
        probe.guid = prev.guid
        computed = xxh3_64bits(probe.serialize())
        if computed != cs.guid:
            return checked, (
                'cluster state generation %d: its Guid %d is not XXH3 of the state with the Guid of generation %d '
                '(the script computes %d)\n  generation %d, %s: %s\n  generation %d, %s: %s'
                % (gen, cs.guid, gen - 1, computed, gen - 1, prev_where, json.dumps(prev_js, sort_keys=True),
                   gen, where, json.dumps(js, sort_keys=True)))
        checked += 1
    return checked, None


def compare_except(a, b, allowed, path=''):
    """Paths where JSON trees a and b differ, except the allowed ones."""
    diffs = []
    if any(_path_matches(path, p) for p in allowed):
        return diffs
    if isinstance(a, dict) and isinstance(b, dict):
        for k in sorted(set(a) | set(b)):
            sub = path + '/' + k
            if k not in a or k not in b:
                if not any(_path_matches(sub, p) for p in allowed):
                    diffs.append(sub)
            else:
                diffs.extend(compare_except(a[k], b[k], allowed, sub))
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            diffs.append(path)
        else:
            for i, (x, y) in enumerate(zip(a, b)):
                diffs.extend(compare_except(x, y, allowed, '%s/%d' % (path, i)))
    elif a != b:
        diffs.append(path)
    return diffs


def _path_matches(path, pattern):
    p1 = path.split('/')
    p2 = pattern.split('/')
    if len(p1) != len(p2):
        return False
    return all(y == '*' or x == y for x, y in zip(p1, p2))


ALLOWED_CHANGES = [
    '/Generation', '/Fingerprint', '/PrevConfig', '/ClusterState', '/ClusterStateDetails/PileSyncState',
    '/ClusterStateDetails/UnsyncedHistory', '/ClusterStateDetails/PileRegistry/RequiredFeatureLevel',
    '/BlobStorageConfig/ServiceSet/Groups/*/GroupGeneration',
    '/BlobStorageConfig/ServiceSet/Groups/*/BridgeGroupState/Pile/*/GroupGeneration',
    '/BlobStorageConfig/ServiceSet/Groups/*/BridgeGroupState/Pile/*/Stage',
    '/BlobStorageConfig/ServiceSet/Groups/*/BridgeGroupState/Pile/*/BecameUnsyncedGeneration',
    '/BlobStorageConfig/ServiceSet/Groups/*/BridgeGroupState/ClusterStateGeneration',
    '/BlobStorageConfig/ServiceSet/VDisks/*/VDiskID',
]
for _key in ('StateStorageConfig', 'StateStorageBoardConfig', 'SchemeBoardConfig'):
    ALLOWED_CHANGES += ['/%s/ClusterStateGeneration' % _key, '/%s/ClusterStateGuid' % _key,
                        '/%s/RingGroups/*/PileState' % _key]


_ABSENT = object()


def json_at(obj, path):
    """Value at a path of compare_except(), or _ABSENT."""
    for part in path.split('/')[1:]:
        if isinstance(obj, dict) and part in obj:
            obj = obj[part]
        elif isinstance(obj, list) and part.isdigit() and int(part) < len(obj):
            obj = obj[int(part)]
        else:
            return _ABSENT
    return obj


def describe_change(base, new, path, limit=500):
    def show(value):
        if value is _ABSENT:
            return '(absent)'
        text = json.dumps(value, sort_keys=True)
        return text if len(text) <= limit else text[:limit] + '... (%d characters)' % len(text)
    return '  %s\n    before: %s\n    after:  %s' % (path, show(json_at(base, path)), show(json_at(new, path)))


def self_check(base, new, piles, skip_changes_check=False, skip_self_check=False):
    """Checks of ValidateConfigUpdate that matter for this change, and that nothing else has changed."""
    diffs = compare_except(base, new, ALLOWED_CHANGES)
    if diffs:
        text = '\n'.join(describe_change(base, new, d) for d in diffs)
        if not skip_changes_check:
            raise Fail('internal error: unexpected changes in the configuration (the failover of this script changes '
                       'only the fields it is known to change; check these ones and, if they are expected, run again '
                       'with --skip-changes-check):\n' + text)
        warn('unexpected changes in the configuration, accepted with --skip-changes-check:\n' + text)
    problems = []
    if u64(new.get('Generation')) <= u64(base.get('Generation')):
        problems.append('invalid proposed config generation: %d after %d'
                        % (u64(new.get('Generation')), u64(base.get('Generation'))))
    err = validate_bridge_cluster_state(ClusterState(new['ClusterState']))
    if err:
        problems.append('new cluster state is invalid: %s (%s)' % (err, json.dumps(new['ClusterState'], sort_keys=True)))
    base_groups = {group_id(g): u64(g.get('GroupGeneration')) for g in service_set(base).get('Groups', [])}
    new_groups = {group_id(g): u64(g.get('GroupGeneration')) for g in service_set(new).get('Groups', [])}
    for gid, gen in sorted(new_groups.items()):
        if gid not in base_groups or gen not in (base_groups[gid], base_groups[gid] + 1):
            problems.append('incorrect group generation change of group %d: %s -> %d'
                            % (gid, base_groups.get(gid, '(no such group)'), gen))
    # every VDisk of a group of the current generation stays the VDisk of the group of the new generation
    for i, (v_old, v_new) in enumerate(zip(service_set(base).get('VDisks', []), service_set(new).get('VDisks', []))):
        o, n = v_old.get('VDiskID', {}), v_new.get('VDiskID', {})
        gid = u64(o.get('GroupID'))
        if u64(o.get('GroupGeneration')) == base_groups.get(gid) and \
                u64(n.get('GroupGeneration')) != new_groups.get(gid):
            problems.append('VDisk %d of group %d does not follow the group generation: %s -> %s'
                            % (i, gid, json.dumps(o, sort_keys=True), json.dumps(n, sort_keys=True)))
        if any(u64(o.get(k)) != u64(n.get(k)) for k in ('GroupID', 'Ring', 'Domain', 'VDisk')):
            problems.append('internal error: VDiskID of VDisk %d changed: %s -> %s'
                            % (i, json.dumps(o, sort_keys=True), json.dumps(n, sort_keys=True)))
    if problems and not skip_self_check:
        raise Fail('self-check of the new configuration failed (with --skip-self-check these are only warnings):\n  '
                   + '\n  '.join(problems))
    if problems:
        warn('self-check of the new configuration failed, accepted with --skip-self-check:\n  '
             + '\n  '.join(problems))


def do_failover(args):
    rec = load_record(args.metadata)
    committed = rec.get('CommittedStorageConfig')
    proposed = rec.get('ProposedStorageConfig')
    if committed is None and proposed is None:
        raise Fail('%s has no storage configuration (the PDisk has no metadata); read another PDisk' % args.metadata)

    base_kind = args.base
    if base_kind is None:
        if committed is None:
            raise Fail('%s has only ProposedStorageConfig; use --base proposed if this is the configuration to take '
                       '(see `choose`)' % args.metadata)
        if proposed is not None and u64(proposed.get('Generation')) > u64(committed.get('Generation')):
            raise Fail('ProposedStorageConfig of generation %d is newer than CommittedStorageConfig of generation %d. '
                       'A configuration change was in progress. Run `choose` on all PDisks read, or give '
                       '--base committed / --base proposed explicitly.'
                       % (u64(proposed.get('Generation')), u64(committed.get('Generation'))))
        base_kind = 'committed'
    base = committed if base_kind == 'committed' else proposed
    if base is None:
        raise Fail('%s has no %s storage configuration' % (args.metadata, base_kind))
    base = copy.deepcopy(base)

    if 'ClusterState' not in base:
        raise Fail('the configuration has no ClusterState: the cluster is not a bridged one')
    if not u64(base.get('Generation')):
        raise Fail('the configuration has zero generation')
    piles = Piles(base, args.pile_names)
    report = Report()

    unknown = unknown_cluster_state_fields(base)
    if unknown and not args.skip_guid_check:
        raise Fail('the cluster state has fields unknown to this script (this ydbd is newer than the script); with '
                   '--skip-guid-check they are kept unchanged and the Guid is computed without them:\n' + unknown)
    if unknown:
        warn('the cluster state has fields unknown to this script, kept unchanged:\n' + unknown)
    checked, err = check_guid_chain(base, piles)
    if err and not args.skip_guid_check:
        raise Fail('Guid check failed: the script reads the cluster state not the way this ydbd writes it: ' + err)
    if err:
        warn('Guid check failed: ' + err)

    cs = ClusterState(base['ClusterState'])
    err = validate_bridge_cluster_state(cs)
    if err:
        raise Fail('current config validation failed: ' + err)
    pending = base.get('ClusterStateDetails', {}).get('PendingPileOperation')

    report('Base configuration: %s generation %d, fingerprint %s'
           % (base_kind, u64(base.get('Generation')), fingerprint_hex(base)))
    report('Cluster state before: ' + describe_cluster_state(cs, piles))
    if pending is not None:
        report('Pending pile operation: %s' % json.dumps(pending, sort_keys=True))

    new_cs = build_new_cluster_state(cs, piles, args.pile, args.new_primary, report)

    config = copy.deepcopy(base)  # configToPropose = *Self->StorageConfig
    report('Changes:')
    switch_bridge_cluster_state(config, new_cs, piles, report)

    # TDistributedConfigKeeper::StartProposition
    base_generation = u64(base.get('Generation'))
    generation = u64(config.get('Generation'))
    if generation == base_generation:
        generation = base_generation + 1
    observed = max(base_generation, max_generation_in(rec), args.min_generation - 1 if args.min_generation else 0)
    generation = max(generation, observed + 1)
    config['Generation'] = u64_json(generation)

    # TransformConfigBeforeCommit compares the new configuration with its base (older ydbd take it from the full
    # PrevConfig, which is the same)
    check_synchronized_piles(config, report)
    update_cluster_state_generation(config, base, report)
    # Built on a proposal, the new configuration reaches the other nodes only through config exchange, and they start
    # from their committed configuration. CheckHistoryCompatibility (distconf_connectivity.cpp) lets such a node in only
    # if the history of the new configuration has its cluster state, so the history is kept from the cluster state of
    # the committed configuration of the record on (the server commits the proposal first and so trims from it).
    keep = None
    if base_kind == 'proposed' and committed is not None and 'ClusterState' in committed:
        keep = ClusterState(committed['ClusterState']).generation
        if keep < cs.generation:
            report('History of the cluster state kept from generation %d (the committed configuration on the PDisk), '
                   'so that nodes starting with it can connect' % keep)
        else:
            keep = None
    trim_history_entries(config, base, keep)
    update_bridge_group_state_generations(config, base)
    extract_state_storage_config(config, piles, report)

    style = args.prev_config
    if style == 'auto':
        style = prev_config_style(base)
        if style is None:
            raise Fail('the base configuration has no PrevConfig, so it is unknown how this ydbd writes it; give '
                       '--prev-config parent (ydbd with SetStorageConfigParent) or --prev-config full (older ones, '
                       'such as stable-26-3-1-28-bridge)')
    config['PrevConfig'] = make_prev_config(config, base, style)
    prev_description = {'full': 'the whole base configuration',
                        'parent': 'generation, fingerprint and nodes of the base'}[style]

    # the fingerprint is recomputed by `metadata write`
    config.pop('Fingerprint', None)

    self_check(base, config, piles, args.skip_changes_check, args.skip_self_check)

    final_cs = ClusterState(config['ClusterState'])
    report('Cluster state after:  ' + describe_cluster_state(final_cs, piles))
    for i, state in enumerate(final_cs.per_pile):
        if state == SUSPENDED:
            warn('pile %s is SUSPENDED and stays in the configuration quorum: the cluster starts only if the static '
                 'nodes of this pile run; if they are down, add --pile %s' % (piles.name(i + 1), piles.name(i + 1)))

    # where to write: one PDisk under the static group in a pile that stays in the cluster, the new primary first
    group_piles = static_group_piles(config)
    candidates = []
    for gid, v, pdisk, node in static_vdisks(config):
        pile_id = group_piles.get(gid, 0)
        if pile_id and final_cs.pile_state(pile_id) not in (DISCONNECTED, INACTIVE):
            candidates.append((pile_id != final_cs.primary, piles.name(pile_id), (node or {}).get('Host', '?'),
                               (pdisk or {}).get('Path', '?'), gid))
    candidates.sort()
    report('Write the new metadata to ONE of these PDisks (static group, piles staying in the cluster, '
           'the new primary first):')
    for _, pile_name, host, path, gid in candidates:
        report('  pile %s, static group %d: %s %s' % (pile_name, gid, host, path))
    report('New configuration generation %d (base %d), PrevConfig: %s (%s)'
           % (generation, base_generation, prev_description,
              'as in the base configuration' if args.prev_config == 'auto' else 'given by --prev-config'))
    if checked:
        report('Guid algorithm checked on %d existing cluster state transition(s) of the base configuration' % checked)
    else:
        report('Guid algorithm could not be checked on the base configuration (no consecutive cluster states in it)')

    out = {'CommittedStorageConfig': config}
    text = json.dumps(out, indent=1, sort_keys=False)
    if args.out == '-':
        sys.stdout.write(text + '\n')
    else:
        if os.path.exists(args.out) and not args.force:
            raise Fail('%s exists, use --force to overwrite' % args.out)
        with open(args.out, 'w') as f:
            f.write(text + '\n')
    for line in report.lines:
        info(line)
    if args.out != '-':
        info('Written: %s' % args.out)
    return 0


########################################################################################################################
# plan

def readable_piles(config, piles, down):
    """Piles whose static group PDisks are read: in the configuration quorum of `config` and not down."""
    cs = ClusterState(config['ClusterState'])
    return set(i + 1 for i in range(piles.count())
               if i + 1 not in down and REQUIRES_CONFIG_QUORUM[cs.per_pile[i]])


def static_pdisk_piles(config):
    """(host, path) of every static group PDisk -> pile id (0 if the group has no pile)."""
    group_piles = static_group_piles(config)
    res = {}
    for gid, v, pdisk, node in static_vdisks(config):
        res[((node or {}).get('Host', '?'), (pdisk or {}).get('Path', '?'))] = group_piles.get(gid, 0)
    return res


def do_plan(args):
    rec = load_record(args.metadata)
    kind = args.base or ('committed' if 'CommittedStorageConfig' in rec else 'proposed')
    config = rec.get('CommittedStorageConfig' if kind == 'committed' else 'ProposedStorageConfig')
    if config is None:
        raise Fail('%s has no %s configuration' % (args.metadata, kind))
    piles = Piles(config, args.pile_names)
    cs = ClusterState(config['ClusterState'])
    group_piles = static_group_piles(config)
    down = set(piles.id_by_name(n) for n in args.pile)
    readable = readable_piles(config, piles, down)

    rows = []  # (pile_id, host, path, details)
    by_pile_static = {}
    for gid, v, pdisk, node in static_vdisks(config):
        pile_id = group_piles.get(gid, 0)
        path = pdisk.get('Path', '?') if pdisk else '?'
        vid = v.get('VDiskID', {})
        by_pile_static.setdefault(pile_id, {}).setdefault(gid, []).append((node, path, vid))
        rows.append((pile_id, node.get('Host', '?') if node else '?', path,
                     'group=%d vdisk=%d:%d:%d' % (gid, u64(vid.get('Ring')), u64(vid.get('Domain')),
                                                  u64(vid.get('VDisk')))))

    if args.tsv:
        # the PDisks to read: static groups of every pile not down. Those of the piles out of the configuration quorum
        # of this record are read too: if each pile has taken the other one down, the other history is only there
        for pile_id, host, path, details in rows:
            if pile_id and pile_id not in down:
                if pile_id not in readable:
                    details += ' optional'
                sys.stdout.write('\t'.join((piles.name(pile_id), host, path, details)) + '\n')
        return 0

    out = sys.stdout
    out.write('Configuration: %s generation %d, fingerprint %s\n'
              % (kind, u64(config.get('Generation')), fingerprint_hex(config)))
    out.write('Cluster state %s\n' % describe_cluster_state(cs, piles))
    for i in range(piles.count()):
        pile_id = i + 1
        state = cs.per_pile[i]
        out.write('\nPile %s (id %d): %s, internal %s, in config quorum: %s\n'
                  % (piles.name(pile_id), pile_id, cs.public_state(pile_id), PILE_STATES[state],
                     'yes' if REQUIRES_CONFIG_QUORUM[state] else 'no'))
        if pile_id in down:
            out.write('  down (--pile): do not read its PDisks\n')
            continue
        optional = pile_id not in readable
        if optional:
            out.write('  not in the configuration quorum of this record: read its PDisks too if they are reachable '
                      '(another history of the configuration may be there); if they cannot be read at all, pass '
                      '--unread-pile %s to choose\n' % piles.name(pile_id))
        groups = by_pile_static.get(pile_id, {})
        for gid in sorted(groups):
            items = groups[gid]
            need = len(items) // 2 + 1
            if optional:
                out.write('  static group %d: %d VDisks, PDisks:\n' % (gid, len(items)))
            else:
                out.write('  static group %d: %d VDisks, read at least %d of these PDisks:\n'
                          % (gid, len(items), need))
            for node, path, vid in items:
                out.write('    %-40s %s\n' % (node.get('Host', '?') if node else '?', path))
    rest = by_pile_static.get(0)
    if rest:
        out.write('\nStatic groups without a pile: %s\n' % sorted(rest))
    return 0


########################################################################################################################
# choose

def check_pile_coverage(args, committed, read):
    """Every pile that is not down (--pile) must have at least one static group PDisk read (by the placement of any
    committed configuration read), unless --unread-pile names it. The first record read decides which piles `plan`
    puts into the configuration quorum; if each pile has taken the other one down, the other history is only on the
    PDisks of a pile out of that quorum, and choose must see one of them to find the conflict."""
    # an empty PDisk (`{}`) tells nothing of the history of its pile
    read_keys = set((e[0], e[1]) for e in read if has_config(e[2]))
    empty_keys = set((e[0], e[1]) for e in read if not has_config(e[2]))
    down = set(args.pile)
    unread = set(args.unread_pile or [])
    expected = {}  # pile name -> static group PDisks
    for items in committed.values():
        config = items[0][2]['CommittedStorageConfig']
        try:
            piles = Piles(config, args.pile_names)
        except Fail:
            continue
        for key, pile_id in static_pdisk_piles(config).items():
            if pile_id:
                expected.setdefault(piles.name(pile_id), set()).add(key)
    unknown = sorted(unread - set(expected))
    if unknown:
        raise Fail('--unread-pile %s: no such pile with static group PDisks' % ', '.join(unknown))
    missing = sorted(name for name, keys in expected.items()
                     if name not in down and name not in unread and not keys & read_keys)
    if missing:
        empty = [name for name in missing if expected[name] & empty_keys]
        raise Fail('pile(s) %s are not down (--pile), but none of their static group PDisks has been read with a '
                   'configuration on it. Another history of the configuration may be on them (for example, if each '
                   'pile has taken the other one down). Read their PDisks (`plan --tsv` lists them, marked optional) '
                   'and run choose again. If a pile cannot be read at all (for example, it was disconnected long ago '
                   'and is gone), name it with --unread-pile <NAME>%s'
                   % (', '.join(missing),
                      '. Pile(s) %s: the PDisks read hold no metadata ({}), which tells nothing of their history'
                      % ', '.join(empty) if empty else ''))
    for name in sorted(unread):
        if expected[name] & read_keys:
            warn('--unread-pile %s: some of its PDisks have been read, they are used as usual' % name)


def config_extends(c, base_key, configs_by_key):
    """True if `c` continues the configuration `base_key` = (generation, fingerprint) through PrevConfig links (the
    `extends` check of ProcessCollectConfigs, distconf_fsm.cpp). `configs_by_key` gives the configurations met on the
    way by their keys."""
    while c.get('PrevConfig'):
        prev = c['PrevConfig']
        key = (u64(prev.get('Generation')), fingerprint_of(prev))
        if key == base_key:
            return True
        if key[0] <= base_key[0] or key[0] >= u64(c.get('Generation')) or key not in configs_by_key:
            return False
        c = configs_by_key[key]
    return False


def report_conflict(committed, tops):
    """Describe committed configurations of the same generation with different fingerprints."""
    configs = []
    for k in tops:
        items = committed[k]
        c = items[0][2]['CommittedStorageConfig']
        configs.append(c)
        prev = c.get('PrevConfig', {})
        info('Configuration of generation %d with fingerprint %s:' % (k[0], fingerprint_hex(c)))
        info('  PrevConfig: generation %d, fingerprint %s'
             % (u64(prev.get('Generation')), fingerprint_hex(prev) if prev.get('Fingerprint') else '-'))
        info('  cluster state: %s' % json.dumps(c.get('ClusterState', {}), sort_keys=True))
        info('  found on %d PDisk(s):' % len(items))
        for host, path, _, fname in items:
            info('    %s %s  file %s' % (host, path, fname))
    for i in range(1, len(configs)):
        diffs = compare_except(configs[0], configs[i], ['/Fingerprint'])
        info('Fields that differ between %s and %s (%d):'
             % (fingerprint_hex(configs[0]), fingerprint_hex(configs[i]), len(diffs)))
        for d in diffs[:100]:
            info('  ' + d)
        if len(diffs) > 100:
            info('  ... and %d more' % (len(diffs) - 100))


def do_choose(args):
    entries = []  # (host, path, record or None, file)
    guids = {}  # (host, path) -> PDisk GUID read by `disk info` (the optional 4th column)
    with open(args.index) as f:
        for lineno, line in enumerate(f, 1):
            line = line.rstrip('\n')
            if not line.strip() or line.startswith('#'):
                continue
            parts = line.split('\t')
            if len(parts) not in (3, 4):
                raise Fail('%s:%d: expected HOST<TAB>PATH<TAB>FILE[<TAB>GUID]' % (args.index, lineno))
            host, path, fname = parts[:3]
            if len(parts) == 4 and parts[3].strip():
                try:
                    guids[(host, path)] = int(parts[3].strip())
                except ValueError:
                    warn('%s:%d: GUID %r is not a number, ignored' % (args.index, lineno, parts[3]))
            rec = None
            if fname.strip():
                if not os.path.isabs(fname):
                    fname = os.path.join(os.path.dirname(os.path.abspath(args.index)), fname)
                try:
                    if os.path.getsize(fname) > 0:
                        rec = load_record(fname)
                except (OSError, Fail) as e:
                    warn('%s %s: not read (%s)' % (host, path, e))
                    rec = None
            entries.append((host, path, rec, fname))
    read = [e for e in entries if e[2] is not None]
    if not read:
        raise Fail('no PDisk has been read successfully')

    def collect(items, strict=True):
        committed, proposed = {}, {}  # (gen, fp) -> [entries]
        for e in items:
            for key, store in (('CommittedStorageConfig', committed), ('ProposedStorageConfig', proposed)):
                c = e[2].get(key)
                if c is not None:
                    store.setdefault((u64(c.get('Generation')), fingerprint_of(c)), []).append(e)
        if not committed:
            raise Fail('no CommittedStorageConfig on the static group PDisks of the piles in the configuration quorum')
        max_gen = max(g for g, _ in committed)
        tops = [k for k in committed if k[0] == max_gen]
        if len(tops) > 1 and not strict:
            # only to find the piles to use; the conflict is checked on the final set of PDisks
            return committed, proposed, max(tops, key=lambda k: len(committed[k]))
        if len(tops) > 1:
            forced = [k for k in tops
                      if args.force_use_fingerprint and
                      fingerprint_hex(committed[k][0][2]['CommittedStorageConfig']) == args.force_use_fingerprint]
            if forced:
                warn('conflicting committed configurations of generation %d: using %s (--force-use-fingerprint), '
                     'the other one(s) are dropped' % (max_gen, args.force_use_fingerprint))
                return committed, proposed, forced[0]
            report_conflict(committed, tops)
            raise Fail('conflicting committed configurations of generation %d (different fingerprints); look at them '
                       'in the files above and pick one with --force-use-fingerprint <FINGERPRINT>' % max_gen)
        return committed, proposed, tops[0]

    # Only static group PDisks of the piles in the configuration quorum (and not down) take part. Which piles these
    # are follows from the newest configuration among them, so filter until the set stops changing.
    def select(config):
        piles = Piles(config, args.pile_names)
        down = set(piles.id_by_name(n) for n in args.pile)
        readable = readable_piles(config, piles, down)
        pdisk_piles = static_pdisk_piles(config)
        filtered = [e for e in read if pdisk_piles.get((e[0], e[1])) in readable]
        if not filtered:
            raise Fail('none of the PDisks read is a static group PDisk of a pile in the configuration quorum')
        return piles, down, readable, filtered

    def report_all_and_fail(msg):
        all_committed, _, _ = collect(read, strict=False)
        report_conflict(all_committed, sorted(all_committed, reverse=True))
        raise Fail(msg + '; look at the configurations above and pick the one to go on with by '
                   '--force-use-fingerprint <FINGERPRINT>')

    forced_configs = [e[2]['CommittedStorageConfig'] for e in read
                      if args.force_use_fingerprint and e[2].get('CommittedStorageConfig') is not None and
                      fingerprint_hex(e[2]['CommittedStorageConfig']) == args.force_use_fingerprint]

    def settle(config):
        """The PDisks to use, starting from the piles of `config`: (piles, down, readable, PDisks) once the newest
        committed configuration on the PDisks selected by it selects the same PDisks, or None if that does not
        happen."""
        ok = None
        for _ in range(10):
            piles, down, readable, filtered = select(config)
            if ok is not None and [id(e) for e in filtered] == [id(e) for e in ok]:
                return piles, down, readable, ok
            ok = filtered
            committed, _, top = collect(ok, strict=False)
            config = committed[top][0][2]['CommittedStorageConfig']
        return None

    if args.force_use_fingerprint and not forced_configs:
        raise Fail('no CommittedStorageConfig with fingerprint %s on the PDisks read' % args.force_use_fingerprint)
    all_committed, _, first = collect(read, strict=False)
    check_pile_coverage(args, all_committed, read)

    # Each committed configuration selects its own PDisks. Start from every one: if they settle on different PDisks
    # whose newest configurations do not continue one another, the PDisks hold two histories (for example, each pile
    # has taken the other one down), and neither the order of the index nor a failed start may decide between them.
    all_configs = {}
    for e in read:
        for name in ('CommittedStorageConfig', 'ProposedStorageConfig'):
            c = e[2].get(name)
            if c is not None:
                all_configs.setdefault((u64(c.get('Generation')), fingerprint_of(c)), c)
    histories = {}  # PDisks used -> (newest committed configurations of the newest generation on them, settled)
    unsettled = {}  # committed configuration -> the error of select(), or None if the PDisks it selects never settle
    for k in sorted(all_committed, reverse=True):
        try:
            s = settle(all_committed[k][0][2]['CommittedStorageConfig'])
        except Fail as e:
            unsettled[k] = e
            continue
        if s is None:
            unsettled[k] = None
            continue
        used = tuple(sorted((e[0], e[1]) for e in s[3]))
        if used not in histories:
            c, _, _ = collect(s[3], strict=False)
            max_gen = max(g for g, _ in c)
            histories[used] = ([t for t in c if t[0] == max_gen], s)
    # a history whose newest configuration another one continues is the same history read on fewer PDisks
    heads = set(t for tops, _ in histories.values() for t in tops)
    heads = sorted((t for t in heads
                    if not any(t != o and config_extends(all_configs[o], t, all_configs) for o in heads)),
                   reverse=True)
    forced = [s for tops, s in histories.values()
              if any(fingerprint_hex(all_configs[t]) == args.force_use_fingerprint for t in tops)]
    # several newest configurations on the same PDisks are reported as conflicting committed configurations below
    head_histories = [(tops, s) for tops, s in histories.values() if any(t in heads for t in tops)]
    if len(head_histories) > 1:
        newest = ', '.join('generation %d fingerprint %s' % (t[0], fingerprint_hex(all_configs[t])) for t in heads)
        msg = ('the PDisks read hold %d committed histories that do not continue one another (newest: %s), each '
               'on its own PDisks' % (len(heads), newest))
        if not args.force_use_fingerprint:
            report_all_and_fail(msg)
        if not forced:
            report_all_and_fail(msg + '; --force-use-fingerprint %s is not the newest configuration of any of them'
                                % args.force_use_fingerprint)
        warn(msg + '; going on with %s (--force-use-fingerprint), the other history is lost'
             % args.force_use_fingerprint)
        settled = forced[0]
    elif forced:
        settled = forced[0]
    elif head_histories and not args.force_use_fingerprint:
        tops, settled = head_histories[0]
        # a committed configuration as new as this history's newest one, which is not on its PDisks and selects no
        # stable PDisks of its own (for example, all piles of its configuration quorum are down), may be another
        # history: the order of the index must not decide whether it stops the choice
        newest_gen = max(t[0] for t in tops)
        strays = sorted(k for k in unsettled if k[0] >= newest_gen and k not in tops)
        if strays:
            report_all_and_fail('the committed configuration(s) %s are as new as the one found (generation %d), but '
                                'select no PDisks of their own (%s): they may be another history'
                                % (', '.join('generation %d fingerprint %s' % (k[0], fingerprint_hex(all_configs[k]))
                                             for k in strays), newest_gen,
                                   unsettled[strays[0]] or 'the PDisks they select never settle'))
    else:
        # no history settles, or the configuration requested is not the newest one of any: select the PDisks by the
        # configuration requested; the final check below stops if it is not the newest one on them
        msg = 'cannot settle the set of PDisks to use: configurations on them disagree on the cluster state'
        if not forced_configs:
            if unsettled.get(first) is not None:
                raise unsettled[first]
            report_all_and_fail(msg)
        if not histories:
            warn(msg + '; the PDisks are selected by the configuration %s (--force-use-fingerprint)'
                 % args.force_use_fingerprint)
        settled = select(forced_configs[0])
    piles, down, readable, ok = settled
    committed, proposed, top = collect(ok)
    config = committed[top][0][2]['CommittedStorageConfig']
    if args.force_use_fingerprint and fingerprint_hex(config) != args.force_use_fingerprint:
        report_all_and_fail('--force-use-fingerprint %s is given, but the newest committed configuration on the PDisks '
                            'used is %s' % (args.force_use_fingerprint, fingerprint_hex(config)))
    if readable_piles(config, piles, down) != readable:
        msg = ('the chosen configuration %s puts other piles into the configuration quorum than the one used to '
               'select the PDisks' % fingerprint_hex(config))
        if args.force_use_fingerprint != fingerprint_hex(config):
            report_all_and_fail(msg)
        warn(msg + '; going on with it (--force-use-fingerprint)')
    cs = ClusterState(config['ClusterState'])
    group_piles = static_group_piles(config)

    read_keys = set((e[0], e[1]) for e in ok)
    # an empty PDisk (`{}`) under a static VDisk is not one of those that took part in the commit
    config_keys = set((e[0], e[1]) for e in ok if has_config(e[2]))
    attempted = set((e[0], e[1]) for e in entries)
    out = sys.stdout
    out.write('PDisks listed: %d, read successfully: %d, used: %d\n' % (len(entries), len(read), len(ok)))
    for e in read:
        if (e[0], e[1]) not in read_keys:
            out.write('  not used (not a static group PDisk of a pile in the configuration quorum, or HOST/PATH differ '
                      'from `plan --tsv`): %s %s\n' % (e[0], e[1]))
    out.write('Newest committed configuration: generation %d, fingerprint %s, found on %d PDisk(s)\n'
              % (top[0], fingerprint_hex(config), len(committed[top])))
    out.write('Cluster state: %s\n' % describe_cluster_state(cs, piles))

    # quorum of reads in each pile that was in config quorum and stays alive
    by_group = {}
    for gid, v, pdisk, node in static_vdisks(config):
        by_group.setdefault(gid, []).append(((node or {}).get('Host', '?'), (pdisk or {}).get('Path', '?')))
    problems = []
    for gid in sorted(by_group):
        pile_id = group_piles.get(gid, 0)
        if pile_id and (pile_id in down or not REQUIRES_CONFIG_QUORUM[cs.pile_state(pile_id)]):
            continue
        disks = by_group[gid]
        n_read = sum(1 for d in disks if d in config_keys)
        need = len(disks) // 2 + 1
        status = 'OK' if n_read >= need else 'NOT ENOUGH'
        out.write('  pile %s, static group %d: read %d of %d PDisks, need %d: %s\n'
                  % (piles.name(pile_id) if pile_id else '-', gid, n_read, len(disks), need, status))
        if n_read < need:
            problems.append(gid)
            missing = [d for d in disks if d not in config_keys]
            for host, path in missing:
                out.write('      not read: %s %s%s\n' % (host, path, ' (read, but holds no metadata)'
                                                         if (host, path) in read_keys else
                                                         '' if (host, path) in attempted else ' (not in the index)'))
    # not a reason to stop: the best choice among the PDisks read is still given, the error is printed after it
    missing_error = None
    if problems:
        missing_error = ('not enough PDisks read for static group(s) %s: the newest configuration may be on the PDisks '
                         'not read (listed as "not read" above). Read them if you can and run choose again; otherwise '
                         'the choice above is the newest configuration among the PDisks read, with the same risk as '
                         'reading a single PDisk' % problems)

    # proposals other than the committed configuration, from its generation on (a different fingerprint of the same
    # generation is a competitor too), as ProcessCollectConfigs takes them
    choice = ('committed', committed[top])
    # the new generation must be above every one read, also on PDisks not used: the worker node reads all its drives
    # at start, and a committed record of the same generation with another fingerprint stops it
    max_seen = max(max_generation_in(e[2]) for e in read)
    newer = sorted((k for k in proposed if k[0] >= top[0] and k != top), reverse=True)
    forced_proposal = None
    if args.use_proposed_fingerprint:
        forced_proposal = [k for k in proposed
                           if fingerprint_hex(proposed[k][0][2]['ProposedStorageConfig']) == args.use_proposed_fingerprint]
        if not forced_proposal:
            raise Fail('no ProposedStorageConfig with fingerprint %s on the PDisks used'
                       % args.use_proposed_fingerprint)
        key = forced_proposal[0]
        warn('going on with the ProposedStorageConfig of generation %d, fingerprint %s (--use-proposed-fingerprint), '
             'whatever its relation to the committed configuration; the history it does not continue is lost'
             % (key[0], args.use_proposed_fingerprint))
        choice = ('proposed', proposed[key])

    configs_by_key = {}  # (generation, fingerprint) -> configuration, to follow PrevConfig chains
    for k, items in committed.items():
        configs_by_key[k] = items[0][2]['CommittedStorageConfig']
    for k, items in proposed.items():
        configs_by_key.setdefault(k, items[0][2]['ProposedStorageConfig'])

    def extends(c, base_key):
        return config_extends(c, base_key, configs_by_key)

    unverified = set()  # PDisks read without the proposal whose GUID is not known to be the one of the proposal

    def may_be_accepted(p, key):
        """Could the proposal `p` (key (generation, fingerprint)) have reached the configuration quorum? As
        ProcessCollectConfigs does: the PDisks holding it plus every drive not read must make HasConfigQuorum (drives
        and static groups) of `p`. A drive counts as read without the proposal only if a configuration has been read
        from it (any PDisk read, also outside the piles used: the proposal may need other piles) and, if `p` lists the
        PDisk with its GUID, the GUID read by `disk info` is that one: distconf takes the same evidence."""
        nodes = nodes_by_id(p)
        expected = {}
        for pd in service_set(p).get('PDisks', []):
            node = nodes.get(u64(pd.get('NodeID')))
            expected[((node or {}).get('Host'), pd.get('Path'))] = u64(pd.get('PDiskGuid'))
        not_having = set()
        for e in read:
            k = (e[0], e[1])
            if not has_config(e[2]) or any(
                    c is not None and (u64(c.get('Generation')), fingerprint_of(c)) == key
                    for c in (e[2].get('CommittedStorageConfig'), e[2].get('ProposedStorageConfig'))):
                continue
            if k in expected and guids.get(k) != expected[k]:
                unverified.add(k)
                continue
            not_having.add(k)
        drives = set(((node or {}).get('Host'), path) for node, path in enumerate_config_drives(p))
        drives |= set(static_pdisk_piles(p))
        possible = drives - not_having
        disk_quorum = has_disk_quorum(p, Piles(p, args.pile_names), possible)
        if disk_quorum is None:
            warn('the proposal of generation %d lists no drives (BlobStorageConfig.DefineBox): only the quorum of its '
                 'static groups is checked' % u64(p.get('Generation')))
        return disk_quorum is not False and has_storage_quorum(p, possible)

    # A proposal is made only on top of a committed configuration: the parent of a proposal found on the PDisks was
    # committed, however few copies of it are left (requiredParents of ProcessCollectConfigs). It must be found.
    required = set()
    if not forced_proposal:
        for key in newer:
            prev = configs_by_key[key].get('PrevConfig')
            if not prev:
                continue
            parent = (u64(prev.get('Generation')), fingerprint_of(prev))
            if parent[0] < top[0] or parent == top:
                continue
            if parent not in configs_by_key:
                raise Fail('the proposal of generation %d (fingerprint %s, files %s) follows the configuration of '
                           'generation %d, fingerprint %s, so that one was committed, but it is on none of the PDisks '
                           'used. Read more PDisks (the static group PDisks not read yet) and run choose again, or pick '
                           'the configuration to go on with by --use-proposed-fingerprint <FINGERPRINT>'
                           % (key[0], fingerprint_hex(configs_by_key[key]), ', '.join(e[3] for e in proposed[key]),
                              parent[0], fingerprint_hex(prev)))
            required.add(parent)

    candidates = []  # possibly accepted proposals that continue the committed configuration
    for key in newer:
        p_entries = proposed[key]
        p = p_entries[0][2]['ProposedStorageConfig']
        if forced_proposal:
            out.write('Proposed configuration of generation %d (fingerprint %s) on %d PDisk(s)%s\n'
                      % (key[0], fingerprint_hex(p), len(p_entries),
                         ': chosen (--use-proposed-fingerprint)' if key == forced_proposal[0] else ''))
            continue
        extends_top = extends(p, top)
        if key in required:
            possible, verdict = True, 'was accepted (a proposal on the PDisks follows it)'
        else:
            possible = may_be_accepted(p, key)
            verdict = 'may have been accepted' if possible else 'could not have been accepted'
        out.write('Proposed configuration of generation %d (fingerprint %s) on %d PDisk(s): %s, %s\n'
                  % (key[0], fingerprint_hex(p), len(p_entries),
                     'extends the committed one' if extends_top else 'does NOT extend the committed one', verdict))
        if possible and extends_top:
            candidates.append(key)
        elif possible and not extends_top:
            msg = ('a proposal of generation %d (fingerprint %s, files %s) may have been accepted, but it does not '
                   'follow the newest committed configuration' % (key[0], fingerprint_hex(p),
                                                                  ', '.join(e[3] for e in p_entries)))
            if not args.ignore_diverged_proposals:
                raise Fail(msg + '; compare it with the committed one and run again with --ignore-diverged-proposals '
                           'to drop it, or with --use-proposed-fingerprint %s to go on with it'
                           % fingerprint_hex(p))
            warn(msg + '; ignored (--ignore-diverged-proposals)')
    if unverified:
        out.write('  %d PDisk(s) read without a proposal are counted as not read, because their GUID (4th column of '
                  'the index, from `disk info`) is missing or not the one in the proposal: %s\n'
                  % (len(unverified), ', '.join('%s %s' % k for k in sorted(unverified))))
    if candidates:
        # the newest one; every other possibly accepted proposal must be on its history ("Conflicting possibly chosen
        # configurations" in ProcessCollectConfigs)
        best = max(candidates)
        rivals = [k for k in candidates if k != best and not extends(configs_by_key[best], k)]
        if rivals:
            for k in [best] + rivals:
                info('Proposal of generation %d, fingerprint %s, may have been accepted; found in:'
                     % (k[0], fingerprint_hex(configs_by_key[k])))
                for e in proposed[k]:
                    info('    %s %s  file %s' % (e[0], e[1], e[3]))
            raise Fail('proposals %s may each have been accepted, and none of them continues the other: the PDisks '
                       'read do not tell which one was. Read more PDisks (the static group PDisks not read yet) and '
                       'run choose again, or pick one by --use-proposed-fingerprint <FINGERPRINT> (the history of the '
                       'other one is lost)' % ', '.join(fingerprint_hex(configs_by_key[k]) for k in [best] + rivals))
        choice = ('proposed', proposed[best])

    kind, holders = choice
    # the next step works on the chosen configuration: take the primary pile and the candidates from it
    chosen = holders[0][2]['CommittedStorageConfig' if kind == 'committed' else 'ProposedStorageConfig']
    chosen_piles = Piles(chosen, args.pile_names)
    chosen_cs = ClusterState(chosen['ClusterState'])
    chosen_down = set(chosen_piles.id_by_name(n) for n in args.pile)
    chosen_static = static_pdisk_piles(chosen)

    def eligible(e):
        """A PDisk to write the new metadata to: a static group PDisk, in the chosen configuration, of a pile that
        stays in the cluster (the list `failover` prints)."""
        pile_id = chosen_static.get((e[0], e[1]))
        return bool(pile_id) and pile_id not in chosen_down and \
            chosen_cs.pile_state(pile_id) not in (DISCONNECTED, INACTIVE)

    # The source of the configuration is a PDisk holding it; the PDisk to write to must be a static group PDisk in the
    # chosen configuration. They differ if the chosen proposal has moved the static VDisk off the PDisks holding it
    # (an interrupted ReassignGroupDisk leaves the proposal on the former PDisk too)
    source = next((e for e in holders if eligible(e)), holders[0])
    target = source if eligible(source) else \
        next((e for e in ok + read if eligible(e) and has_config(e[2])), None)
    host, path, _, fname = source
    out.write('\nChosen: %s configuration from %s (%s %s)\n' % (kind, fname, host, path))
    if kind == 'proposed':
        out.write('Cluster state of the chosen proposal: %s\n' % describe_cluster_state(chosen_cs, chosen_piles))
    if target is None:
        listed = sorted('%s %s' % k for k, pile_id in chosen_static.items()
                        if pile_id and pile_id not in chosen_down and
                        chosen_cs.pile_state(pile_id) not in (DISCONNECTED, INACTIVE))
        raise Fail('none of the PDisks holding the chosen configuration is a static group PDisk in it, and none of '
                   'those PDisks has been read, so there is no PDisk to write the new metadata to. Read one of them '
                   '(with the same HOST and PATH) and run choose again: %s' % ', '.join(listed))
    t_host, t_path, _, t_fname = target
    files = [fname]
    if target is not source:
        files.append(t_fname)
        out.write('The PDisks holding it have no VDisk of a static group in it (it moves the VDisk), so the new '
                  'metadata goes to another PDisk read: %s %s. Its metadata before the write, the backup for the '
                  'rollback, is %s\n' % (t_host, t_path, t_fname))
    out.write('Do the rest on node %s: build the new metadata and write it to %s there, then start ydbd there '
              'first.\n' % (t_host, t_path))
    out.write('Copy to node %s: bridge_offline_failover.py %s\n' % (t_host, ' '.join(files)))
    cmd = ['python3', 'bridge_offline_failover.py', 'failover', '--metadata', os.path.basename(fname)]
    if kind == 'proposed' or newer:
        cmd += ['--base', kind]
    for name in args.pile:
        cmd += ['--pile', name]
    if chosen_cs.primary in chosen_down:
        new_primary = [chosen_piles.name(i + 1) for i, s in enumerate(chosen_cs.per_pile)
                       if s == SYNCHRONIZED and i + 1 not in chosen_down]
        if len(new_primary) == 1:
            cmd += ['--new-primary', new_primary[0]]
        else:
            cmd += ['--new-primary', '<one of: %s>' % ', '.join(new_primary) if new_primary
                    else '<no SYNCHRONIZED pile left>']
    if args.pile_names:
        cmd += ['--pile-names', args.pile_names]
    if max_seen > max_generation_in(source[2]):
        cmd += ['--min-generation', str(max_seen + 1)]
    cmd += ['--out', 'new-metadata.json']
    # run on the node, in the directory the files are copied to (the home directory with `scp ... HOST:`)
    out.write('Next: %s\n' % ' '.join(shlex.quote(x) for x in cmd))
    if missing_error:
        out.flush()
        sys.stderr.write('\nERROR: %s\n' % missing_error)
        return 1
    return 0


########################################################################################################################

def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0].strip(),
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='command')

    p = sub.add_parser('failover', help='build the new metadata JSON (offline `bridge failover`)')
    p.add_argument('--metadata', required=True, help='output of `ydbd admin bs disk metadata read <PATH> --json` '
                   'with the newest configuration')
    p.add_argument('--pile', action='append', required=True, help='name of a pile that is down (repeatable), '
                   'as in `ydb admin cluster bridge failover --pile`')
    p.add_argument('--new-primary', help='name of the pile to become the new primary (needed when the primary pile '
                   'is down), as in `ydb admin cluster bridge failover --new-primary`')
    p.add_argument('--out', required=True, help='file for the new metadata JSON (- for stdout)')
    p.add_argument('--base', choices=['committed', 'proposed'],
                   help='take CommittedStorageConfig (default) or ProposedStorageConfig of the input as the current '
                   'configuration')
    p.add_argument('--min-generation', type=int, default=0,
                   help='lowest generation of the new configuration (greater than every generation seen on PDisks)')
    p.add_argument('--pile-names', help='comma-separated pile names in bridge_config order; only for configurations '
                   'without the pile registry')
    p.add_argument('--prev-config', choices=['auto', 'parent', 'full'], default='auto',
                   help='how to write PrevConfig of the new configuration: as the base configuration has it (auto, '
                   'the default), only the generation, fingerprint and nodes of the base (parent, ydbd with '
                   'SetStorageConfigParent) or the whole base (full, older ydbd such as stable-26-3-1-28-bridge)')
    p.add_argument('--skip-guid-check', action='store_true',
                   help='go on when the script reads the cluster state not the way this ydbd writes it: the Guids '
                   'of existing cluster state transitions do not match the algorithm of the script, or the cluster '
                   'state has fields unknown to the script (kept unchanged); the new Guid then differs from the one '
                   'ydbd would compute')
    p.add_argument('--skip-changes-check', action='store_true',
                   help='go on when the new configuration differs from the base one in fields the failover of this '
                   'script is not known to change (each such field is printed with its old and new value)')
    p.add_argument('--skip-self-check', action='store_true',
                   help='go on when the new configuration fails the checks the server makes for such an update: '
                   'generation, cluster state, generations of the static groups and their VDisks')
    p.add_argument('--force', action='store_true', help='overwrite the output file')

    p = sub.add_parser('plan', help='show piles, static groups and the PDisks to read')
    p.add_argument('--metadata', required=True)
    p.add_argument('--pile', action='append', default=[], help='name of a pile that is down (repeatable); its PDisks '
                   'are not listed for reading')
    p.add_argument('--base', choices=['committed', 'proposed'])
    p.add_argument('--pile-names')
    p.add_argument('--tsv', action='store_true', help='print PILE<TAB>HOST<TAB>PATH<TAB>DETAILS for the PDisks to read: '
                   'static group PDisks of the piles in the configuration quorum that are not down')

    p = sub.add_parser('choose', help='pick the newest configuration from many `metadata read` results')
    p.add_argument('--index', required=True, help='file of lines HOST<TAB>PATH<TAB>FILE (FILE empty or missing if '
                   'the read failed)')
    p.add_argument('--pile', action='append', default=[], help='name of a pile that is down (repeatable)')
    p.add_argument('--pile-names')
    p.add_argument('--unread-pile', action='append', default=[], metavar='NAME',
                   help='a pile that is not down by this failover, but none of whose static group PDisks can be read '
                   '(for example, disconnected long ago and gone); without it choose stops when no PDisk of a pile '
                   'that is not down has been read (repeatable)')
    p.add_argument('--force-use-fingerprint', metavar='FINGERPRINT',
                   help='when committed configurations of the newest generation conflict (different fingerprints), or '
                   'the PDisks hold two histories, each on its own PDisks, use the one with this fingerprint (hex, as '
                   'printed by choose); the other history is lost. Also when the configurations disagree on the piles '
                   'of the configuration quorum: select the PDisks by this configuration, or go on with it as the '
                   'newest one. choose stops if it is not the newest committed configuration on the PDisks used')
    p.add_argument('--ignore-diverged-proposals', action='store_true',
                   help='ignore a ProposedStorageConfig newer than the chosen committed configuration that does not '
                   'follow it, even if it may have been accepted')
    p.add_argument('--use-proposed-fingerprint', metavar='FINGERPRINT',
                   help='go on with the ProposedStorageConfig with this fingerprint (hex, as printed by choose) as '
                   'the current configuration, also when it does not follow the newest committed one')

    args = parser.parse_args(argv)
    try:
        if args.command == 'failover':
            return do_failover(args)
        if args.command == 'plan':
            return do_plan(args)
        if args.command == 'choose':
            return do_choose(args)
        parser.print_help()
        return 2
    except Fail as e:
        sys.stderr.write('ERROR: %s\n' % e)
        return 1


def main():
    # the program built by ya (PY_MAIN) ignores the return value of main, so the exit code is set here
    sys.exit(run())


if __name__ == '__main__':
    main()
