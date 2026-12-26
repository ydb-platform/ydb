#!/usr/bin/env python3
# Tests of bridge_offline_failover.py on synthetic configurations (shaped like the ones of distconf_ut.cpp).
import base64
import copy
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest

try:
    import yatest.common
    # ya make -t: run the built program, load the module from the source file (DATA)
    COMMAND = [yatest.common.binary_path('ydb/tools/bridge_offline_failover/bridge_offline_failover')]
    SOURCE = yatest.common.source_path('ydb/tools/bridge_offline_failover/bridge_offline_failover.py')
except ImportError:
    # plain python3 ut/test_offline_failover.py
    SOURCE = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'bridge_offline_failover.py')
    COMMAND = [sys.executable, SOURCE]


def load_module(path):
    spec = importlib.util.spec_from_file_location('bridge_offline_failover', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


m = load_module(SOURCE)


def make_config(pile_names=('pile0', 'pile1'), states=None, inline=True, generation=5, cs_generation=1,
                primary=1, promoted=None, prev_style='parent', erasure='mirror-3-dc'):
    """Bridged storage config: per pile 3 nodes in 3 DCs (erasure='mirror-3-dc') or 8 nodes in one DC
    (erasure='block-4-2'), one PDisk each; static bridge proxy group 0 with a part of that erasure in every pile (group
    0 itself is the inline part in the first pile when inline=True). PrevConfig is written as SetStorageConfigParent
    does (prev_style='parent') or as the whole previous configuration, as older ydbd do (prev_style='full')."""
    block = erasure == 'block-4-2'
    per_pile = 8 if block else 3
    species = 4 if block else 9
    n_piles = len(pile_names)
    states = list(states or ['SYNCHRONIZED'] * n_piles)
    nodes = []
    pdisks = []
    vdisks = []
    hosts = []
    groups = []
    part_ids = []
    for p in range(n_piles):
        part_id = 0 if (inline and p == 0) else (p + 1 if not inline else p)
        part_ids.append(part_id)
    proxy = {'GroupID': 0, 'GroupGeneration': 1, 'BridgeGroupState': {'Pile': []}}
    if inline:
        proxy.update({'ErasureSpecies': species, 'Rings': []})
    groups.append(proxy)
    for p, name in enumerate(pile_names):
        part = proxy if (inline and p == 0) else {'GroupID': part_ids[p], 'GroupGeneration': 1,
                                                  'ErasureSpecies': species, 'Rings': [], 'BridgeProxyGroupId': 0,
                                                  'BridgePileId': p + 1}
        if part is not proxy:
            groups.append(part)
        proxy['BridgeGroupState']['Pile'].append({'GroupId': part_ids[p], 'GroupGeneration': 1, 'Stage': 'SYNCED'})
        if block:
            part['Rings'].append({'FailDomains': []})
        for i in range(per_pile):
            node_id = p * per_pile + i + 1
            host = 'host-%s-%d.example' % (name, i)
            nodes.append({'Host': host, 'Port': 19001, 'NodeId': node_id,
                          'Location': {'BridgePileName': name, 'DataCenter': 'dc-%d' % (1 if block else i + 1)}})
            hosts.append({'Key': {'Fqdn': host, 'IcPort': 19001}, 'HostConfigId': '1', 'EnforcedNodeId': node_id})
            pdisks.append({'NodeID': node_id, 'PDiskID': 1, 'Path': '/dev/disk/by-partlabel/ydb_disk_1',
                           'PDiskGuid': str(1000 + node_id), 'PDiskCategory': '1'})
            location = {'NodeID': node_id, 'PDiskID': 1, 'VDiskSlotID': 0, 'PDiskGuid': str(1000 + node_id)}
            if block:  # one ring of 8 fail domains
                part['Rings'][0]['FailDomains'].append({'VDiskLocations': [location]})
            else:  # a ring (fail realm) per DC
                part['Rings'].append({'FailDomains': [{'VDiskLocations': [location]}]})
            ring, domain = (0, i) if block else (i, 0)
            vdisks.append({'VDiskID': {'GroupID': part_ids[p], 'GroupGeneration': 1, 'Ring': ring, 'Domain': domain,
                                       'VDisk': 0},
                           'VDiskLocation': {'NodeID': node_id, 'PDiskID': 1, 'VDiskSlotID': 0,
                                             'PDiskGuid': str(1000 + node_id)}})
    cs = m.ClusterState({'PerPileState': states, 'PrimaryPile': primary, 'PromotedPile': promoted or primary})
    # cluster state history: generation 1 from the initial state, then one change per generation
    cs.generation = 1
    cs.guid = 0
    m.update_cluster_state_guid(cs)
    history = [{'ClusterState': cs.to_json()}]
    for g in range(2, cs_generation + 1):
        cs.generation = g
        m.update_cluster_state_guid(cs)
        history.append({'ClusterState': cs.to_json()})

    def state_storage():
        return {'RingGroups': [{'NToSelect': 3, 'Ring': [{'Node': [p * per_pile + i + 1]} for i in range(3)],
                                'BridgePileId': p + 1, 'PileState': 'SYNCHRONIZED'} for p in range(n_piles)],
                'ClusterStateGeneration': str(cs.generation), 'ClusterStateGuid': str(cs.guid)}

    config = {
        'Generation': str(generation),
        'Fingerprint': base64.b64encode(b'fingerprint-%d' % generation).decode(),
        'BlobStorageConfig': {
            'ServiceSet': {'PDisks': pdisks, 'VDisks': vdisks, 'Groups': groups, 'AvailabilityDomains': [1]},
            'DefineHostConfig': [{'HostConfigId': '1', 'Drive': [{'Path': '/dev/disk/by-partlabel/ydb_disk_1'},
                                                                 {'Path': '/dev/disk/by-partlabel/ydb_disk_2'}]}],
            'DefineBox': {'BoxId': '1', 'Host': hosts},
        },
        'StateStorageConfig': state_storage(),
        'StateStorageBoardConfig': state_storage(),
        'SchemeBoardConfig': state_storage(),
        'AllNodes': nodes,
        'ClusterUUID': 'test-cluster',
        'SelfManagementConfig': {'Enabled': True},
        'ClusterState': cs.to_json(),
        'ClusterStateDetails': {
            'UnsyncedHistory': history,
            'PileRegistry': {'Piles': [{'Name': n} for n in pile_names]},
        },
    }
    prev = copy.deepcopy(config)
    prev['Generation'] = str(generation - 1)
    prev['Fingerprint'] = base64.b64encode(b'fingerprint-%d' % (generation - 1)).decode()
    if prev_style == 'parent':
        prev = {'Generation': prev['Generation'], 'Fingerprint': prev['Fingerprint'], 'AllNodes': prev['AllNodes']}
    if prev_style is not None:
        config['PrevConfig'] = prev
    return config


def run(*argv, cwd=None):
    p = subprocess.run(COMMAND + list(argv), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                       universal_newlines=True, cwd=cwd)
    return p.returncode, p.stdout, p.stderr


class TestFailover(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def write(self, name, obj):
        path = os.path.join(self.tmp, name)
        with open(path, 'w') as f:
            json.dump(obj, f)
        return path

    def failover(self, rec, *argv):
        meta = self.write('meta.json', rec)
        out = os.path.join(self.tmp, 'out.json')
        if os.path.exists(out):
            os.remove(out)
        code, stdout, stderr = run('failover', '--metadata', meta, '--out', out, *argv)
        if code:
            return code, stderr, None
        with open(out) as f:
            return code, stderr, json.load(f)['CommittedStorageConfig']

    def test_reset_keeps_donors(self):
        # port of ResetStaticGroupPilePartsKeepsDonors (distconf_ut.cpp)
        def vdisk(gid, gen, slot):
            return {'VDiskID': {'GroupID': gid, 'GroupGeneration': gen, 'Ring': 0, 'Domain': 0, 'VDisk': 0},
                    'VDiskLocation': {'NodeID': 1, 'PDiskID': 1, 'VDiskSlotID': slot}}
        config = {'BlobStorageConfig': {'ServiceSet': {
            'Groups': [{'GroupID': 0, 'GroupGeneration': 2, 'BridgeGroupState': {'Pile': [
                {'GroupId': 0, 'GroupGeneration': 2, 'Stage': 'SYNCED'},
                {'GroupId': 1, 'GroupGeneration': 2, 'Stage': 'SYNCED'}]}},
                {'GroupID': 1, 'GroupGeneration': 2}],
            'VDisks': [vdisk(0, 2, 1), vdisk(1, 2, 2), dict(vdisk(0, 1, 3), DonorMode={'ErasureSpecies': 0}),
                       dict(vdisk(1, 1, 4), EntityStatus='DESTROY')]}}}
        piles = type('P', (), {'name': lambda self, x: str(x)})()
        m.reset_static_group_pile_parts(config, [2], 7, piles, lambda s: None)
        ss = config['BlobStorageConfig']['ServiceSet']
        self.assertEqual([g['GroupGeneration'] for g in ss['Groups']], [3, 3])
        state = ss['Groups'][0]['BridgeGroupState']['Pile']
        self.assertEqual(state[0].get('Stage'), 'SYNCED')
        self.assertNotIn('Stage', state[1])  # BLOCKS
        self.assertEqual(state[1]['BecameUnsyncedGeneration'], '7')
        self.assertEqual([p['GroupGeneration'] for p in state], [3, 3])
        self.assertEqual([v['VDiskID']['GroupGeneration'] for v in ss['VDisks']], [3, 3, 1, 1])

    def check_common(self, base, new, prev_style='parent'):
        self.assertEqual(int(new['Generation']), int(base['Generation']) + 1)
        if prev_style == 'parent':
            prev = {'Generation': base['Generation'], 'Fingerprint': base['Fingerprint'], 'AllNodes': base['AllNodes']}
        else:
            prev = copy.deepcopy(base)
            prev.pop('PrevConfig', None)
        self.assertEqual(new['PrevConfig'], prev)
        self.assertNotIn('Fingerprint', new)
        old_cs = m.ClusterState(base['ClusterState'])
        cs = m.ClusterState(new['ClusterState'])
        self.assertEqual(cs.generation, old_cs.generation + 1)
        probe = cs.copy()
        probe.guid = old_cs.guid
        self.assertEqual(cs.guid, m.xxh3_64bits(probe.serialize()))
        for key in ('StateStorageConfig', 'StateStorageBoardConfig', 'SchemeBoardConfig'):
            self.assertEqual(new[key]['ClusterStateGeneration'], str(cs.generation))
            self.assertEqual(new[key]['ClusterStateGuid'], str(cs.guid))
        return cs

    def test_primary_pile_down(self):
        for inline in (True, False):
            base = make_config(inline=inline, cs_generation=3)
            code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'pile0',
                                           '--new-primary', 'pile1')
            self.assertEqual(code, 0, err)
            cs = self.check_common(base, new)
            self.assertEqual(cs.per_pile, [m.DISCONNECTED, m.SYNCHRONIZED])
            self.assertEqual((cs.primary, cs.promoted), (2, 2))
            self.assertEqual(new['ClusterStateDetails']['PileSyncState'],
                             [{'BridgePileId': 1, 'BecameUnsyncedGeneration': '4', 'UnsyncedBSC': True}])
            ss = new['BlobStorageConfig']['ServiceSet']
            gens = {g['GroupID']: g['GroupGeneration'] for g in ss['Groups']}
            self.assertEqual(set(gens.values()), {2})  # every part and the proxy bumped once
            proxy = [g for g in ss['Groups'] if g['GroupID'] == 0][0]
            piles = proxy['BridgeGroupState']['Pile']
            self.assertNotIn('Stage', piles[0])
            self.assertEqual(piles[0]['BecameUnsyncedGeneration'], '4')
            self.assertEqual(piles[1]['Stage'], 'SYNCED')
            self.assertEqual([p['GroupGeneration'] for p in piles], [2, 2])
            self.assertEqual(proxy['BridgeGroupState']['ClusterStateGeneration'], '4')
            self.assertEqual({v['VDiskID']['GroupGeneration'] for v in ss['VDisks']}, {2})
            self.assertEqual([r['PileState'] for r in new['StateStorageConfig']['RingGroups']],
                             ['DISCONNECTED', 'PRIMARY'])
            hist = new['ClusterStateDetails']['UnsyncedHistory']
            self.assertEqual(hist[-1]['ClusterState'], new['ClusterState'])
            self.assertEqual(hist[-1]['UnsyncedPiles'], [1])  # pile 2 trimmed: in config quorum before and after

    def test_primary_down_without_new_primary(self):
        code, err, _ = self.failover({'CommittedStorageConfig': make_config()}, '--pile', 'pile0')
        self.assertEqual(code, 1)
        self.assertIn('one primary pile', err)

    def test_secondary_down(self):
        base = make_config()
        code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'pile1')
        self.assertEqual(code, 0, err)
        cs = self.check_common(base, new)
        self.assertEqual(cs.per_pile, [m.SYNCHRONIZED, m.DISCONNECTED])
        self.assertEqual((cs.primary, cs.promoted), (1, 1))
        self.assertEqual([r['PileState'] for r in new['SchemeBoardConfig']['RingGroups']],
                         ['PRIMARY', 'DISCONNECTED'])

    def test_unknown_pile(self):
        code, err, _ = self.failover({'CommittedStorageConfig': make_config()}, '--pile', 'nope')
        self.assertEqual(code, 1)
        self.assertIn('Invalid pile name', err)

    def test_three_piles_source_lost(self):
        base = make_config(pile_names=('a', 'b', 'c'), states=['SYNCHRONIZED', 'SYNCHRONIZED', 'NOT_SYNCHRONIZED_2'],
                           inline=False)
        base['ClusterStateDetails']['PileSyncState'] = [{'BridgePileId': 3, 'BecameUnsyncedGeneration': '1'}]
        code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'a', '--new-primary', 'b')
        self.assertEqual(code, 0, err)
        cs = self.check_common(base, new)
        self.assertEqual(cs.per_pile, [m.DISCONNECTED, m.SYNCHRONIZED, m.NOT_SYNCHRONIZED_2])
        sync = new['ClusterStateDetails']['PileSyncState']
        self.assertEqual([s['BridgePileId'] for s in sync], [1, 3])  # pile 3 restarts its sync
        self.assertTrue(all(s['UnsyncedBSC'] for s in sync))
        piles = [g for g in new['BlobStorageConfig']['ServiceSet']['Groups'] if g['GroupID'] == 0][0][
            'BridgeGroupState']['Pile']
        self.assertEqual(['Stage' in p for p in piles], [False, True, False])
        self.assertEqual([r['PileState'] for r in new['StateStorageConfig']['RingGroups']],
                         ['DISCONNECTED', 'PRIMARY', 'NOT_SYNCHRONIZED'])

    def test_two_piles_down(self):
        base = make_config(pile_names=('a', 'b', 'c'))
        code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'a', '--pile', 'b',
                                       '--new-primary', 'c')
        self.assertEqual(code, 0, err)
        cs = self.check_common(base, new)
        self.assertEqual(cs.per_pile, [m.DISCONNECTED, m.DISCONNECTED, m.SYNCHRONIZED])
        self.assertEqual(cs.primary, 3)

    def test_full_prev_config(self):
        # older ydbd (stable-26-3-1-28-bridge) keep the whole parent configuration in PrevConfig
        base = make_config(cs_generation=3, prev_style='full')
        code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'pile0', '--new-primary', 'pile1')
        self.assertEqual(code, 0, err)
        cs = self.check_common(base, new, prev_style='full')
        self.assertEqual(cs.per_pile, [m.DISCONNECTED, m.SYNCHRONIZED])
        self.assertIn('PrevConfig: the whole base configuration (as in the base configuration)', err)
        # the same result as with the short PrevConfig, except PrevConfig itself
        short = make_config(cs_generation=3)
        code, err, new_short = self.failover({'CommittedStorageConfig': short}, '--pile', 'pile0',
                                             '--new-primary', 'pile1')
        self.assertEqual(code, 0, err)
        self.assertIn('PrevConfig: generation, fingerprint and nodes of the base (as in the base configuration)', err)
        del new['PrevConfig']
        del new_short['PrevConfig']
        self.assertEqual(new, new_short)

    def test_prev_config_option(self):
        base = make_config(prev_style=None)
        code, err, _ = self.failover({'CommittedStorageConfig': base}, '--pile', 'pile1')
        self.assertEqual(code, 1)
        self.assertIn('--prev-config', err)
        code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'pile1', '--prev-config', 'parent')
        self.assertEqual(code, 0, err)
        self.check_common(base, new)
        self.assertIn('given by --prev-config', err)
        code, err, new = self.failover({'CommittedStorageConfig': make_config()}, '--pile', 'pile1',
                                       '--prev-config', 'full')
        self.assertEqual(code, 0, err)
        self.assertIn('ServiceSet', new['PrevConfig']['BlobStorageConfig'])

    def test_hot_standby_pile_stays(self):
        base = make_config(pile_names=('a', 'b', 'c'), states=['SYNCHRONIZED', 'SYNCHRONIZED', 'HOT_STANDBY'],
                           inline=False)
        sync = {'BridgePileId': 3, 'BecameUnsyncedGeneration': '1', 'UnsyncedBSC': True}
        base['ClusterStateDetails']['PileSyncState'] = [sync]
        base['ClusterStateDetails']['PileRegistry']['RequiredFeatureLevel'] = 6
        code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'a', '--new-primary', 'b')
        self.assertEqual(code, 0, err)
        cs = self.check_common(base, new)
        self.assertEqual(cs.per_pile, [m.DISCONNECTED, m.SYNCHRONIZED, m.HOT_STANDBY])
        self.assertEqual(new['ClusterState']['PerPileState'], ['DISCONNECTED', 'SYNCHRONIZED', 'HOT_STANDBY'])
        # the standby pile is out of the data quorum already: its sync is not restarted
        self.assertEqual(new['ClusterStateDetails']['PileSyncState'],
                         [sync, {'BridgePileId': 1, 'BecameUnsyncedGeneration': '2', 'UnsyncedBSC': True}])
        self.assertEqual([r['PileState'] for r in new['StateStorageConfig']['RingGroups']],
                         ['DISCONNECTED', 'PRIMARY', 'DISCONNECTED'])
        self.assertEqual(new['ClusterStateDetails']['PileRegistry']['RequiredFeatureLevel'], 6)
        self.assertNotIn('required bridge feature level', err)
        # neither the down pile nor the standby one takes part in the configuration quorum
        self.assertEqual(new['ClusterStateDetails']['UnsyncedHistory'][-1]['UnsyncedPiles'], [1, 3])

    def test_hot_standby_feature_level(self):
        base = make_config(pile_names=('a', 'b', 'c'), states=['SYNCHRONIZED', 'SYNCHRONIZED', 'HOT_STANDBY'])
        code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'a', '--new-primary', 'b')
        self.assertEqual(code, 0, err)
        self.assertEqual(new['ClusterStateDetails']['PileRegistry']['RequiredFeatureLevel'], 6)
        self.assertIn('required bridge feature level 0 -> 6', err)

    def test_newer_proposal_requires_choice(self):
        base = make_config()
        proposed = copy.deepcopy(base)
        proposed['Generation'] = '6'
        rec = {'CommittedStorageConfig': base, 'ProposedStorageConfig': proposed}
        code, err, _ = self.failover(rec, '--pile', 'pile1')
        self.assertEqual(code, 1)
        self.assertIn('--base', err)
        code, err, new = self.failover(rec, '--pile', 'pile1', '--base', 'committed')
        self.assertEqual(code, 0, err)
        self.assertEqual(new['Generation'], '7')  # above every generation seen

    def test_min_generation(self):
        code, err, new = self.failover({'CommittedStorageConfig': make_config()}, '--pile', 'pile1',
                                       '--min-generation', '100')
        self.assertEqual(code, 0, err)
        self.assertEqual(new['Generation'], '100')

    def test_suspended_new_primary(self):
        base = make_config(pile_names=('a', 'b', 'c'), states=['SYNCHRONIZED', 'SYNCHRONIZED', 'SUSPENDED'])
        code, err, _ = self.failover({'CommittedStorageConfig': base}, '--pile', 'a', '--new-primary', 'c')
        self.assertEqual(code, 1)
        self.assertIn('suspended', err)

    def test_guid_chain_mismatch_detected(self):
        base = make_config(cs_generation=3)
        base['ClusterState']['Guid'] = '12345'
        code, err, _ = self.failover({'CommittedStorageConfig': base}, '--pile', 'pile1')
        self.assertEqual(code, 1)
        self.assertIn('Guid check failed', err)
        # both states and the Guid the script computes are shown, so the admin can hand them over
        self.assertIn('the script computes', err)
        self.assertIn('generation 2, ClusterStateDetails.UnsyncedHistory[1].ClusterState: {', err)
        self.assertIn('generation 3, ClusterState: {', err)
        self.assertIn('"Guid": "12345"', err)
        # the developers may go on anyway
        code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'pile1', '--skip-guid-check')
        self.assertEqual(code, 0, err)
        self.assertIn('WARNING: Guid check failed', err)
        self.assertEqual(new['ClusterState']['Generation'], '4')

    def test_unexpected_changes(self):
        base = make_config()
        new = copy.deepcopy(base)
        new['Generation'] = '6'
        new['NewTopLevel'] = {'X': 1}
        new['ClusterStateDetails']['PileRegistry']['Piles'][0]['Name'] = 'renamed'
        with self.assertRaises(m.Fail) as ctx:
            m.self_check(base, new, None)
        text = str(ctx.exception)
        self.assertIn('--skip-changes-check', text)
        self.assertIn('/NewTopLevel\n    before: (absent)\n    after:  {"X": 1}', text)
        self.assertIn('/ClusterStateDetails/PileRegistry/Piles/0/Name\n    before: "pile0"\n    after:  "renamed"',
                      text)
        m.self_check(base, new, None, skip_changes_check=True)  # accepted with a warning

    def test_unknown_cluster_state_field(self):
        base = make_config(cs_generation=3)
        base['ClusterState']['NewField'] = 7
        code, err, _ = self.failover({'CommittedStorageConfig': base}, '--pile', 'pile1')
        self.assertEqual(code, 1)
        self.assertIn('fields unknown to this script', err)
        self.assertIn('ClusterState has NewField', err)
        self.assertNotIn('Guid check failed', err)
        # with --skip-guid-check the field is kept in the new state and its history entry
        code, err, new = self.failover({'CommittedStorageConfig': base}, '--pile', 'pile1', '--skip-guid-check')
        self.assertEqual(code, 0, err)
        self.assertIn('kept unchanged', err)
        self.assertEqual(new['ClusterState']['NewField'], 7)
        self.assertEqual(new['ClusterState']['Generation'], '4')
        self.assertEqual(new['ClusterStateDetails']['UnsyncedHistory'][-1]['ClusterState']['NewField'], 7)

    def test_plan_and_choose(self):
        base = make_config(cs_generation=2)
        older = copy.deepcopy(base)
        older['Generation'] = '4'
        older['Fingerprint'] = base64.b64encode(b'older').decode()
        files = []
        for n in base['AllNodes']:
            host = n['Host']
            rec = {'CommittedStorageConfig': base if n['NodeId'] != 2 else older}
            if n['NodeId'] in (1, 2, 3, 4, 5):
                files.append((host, '/dev/disk/by-partlabel/ydb_disk_1', self.write('%s.json' % host, rec)))
            else:
                files.append((host, '/dev/disk/by-partlabel/ydb_disk_1', ''))
        index = os.path.join(self.tmp, 'index.tsv')
        with open(index, 'w') as f:
            for row in files:
                f.write('\t'.join(row) + '\n')
        code, out, err = run('plan', '--metadata', files[0][2])
        self.assertEqual(code, 0, err)
        self.assertIn('static group 0', out)
        # pile0 down: pile1 has only 2 of 3 static PDisks read -- enough (majority)
        code, out, err = run('choose', '--index', index, '--pile', 'pile0')
        self.assertEqual(code, 0, out + err)
        self.assertIn('generation 5', out)
        self.assertIn('Chosen: committed', out)
        # pile1 down: pile0 has 3 of 3 read
        code, out, err = run('choose', '--index', index, '--pile', 'pile1')
        self.assertEqual(code, 0, out + err)
        # nothing down: pile1 still needs a majority, it has 2 of 3
        with open(index, 'w') as f:
            for i, row in enumerate(files):
                f.write('\t'.join(row if i != 4 else (row[0], row[1], '')) + '\n')
        # an error, but the best choice among the PDisks read is still given
        code, out, err = run('choose', '--index', index, '--pile', 'pile0')
        self.assertEqual(code, 1, out + err)
        self.assertIn('NOT ENOUGH', out)
        self.assertIn('ERROR: not enough PDisks read', err)
        self.assertIn('Chosen: committed', out)
        self.assertIn('Next: python3 bridge_offline_failover.py failover --metadata host-pile1-0.example.json', out)

    def write_index(self, rows):
        index = os.path.join(self.tmp, 'index.tsv')
        with open(index, 'w') as f:
            for row in rows:
                f.write('\t'.join(row) + '\n')
        return index

    def test_plan_lists_only_readable_piles(self):
        base = make_config(cs_generation=2)
        f = self.write('first.json', {'CommittedStorageConfig': base})
        code, out, err = run('plan', '--metadata', f, '--pile', 'pile0', '--tsv')
        self.assertEqual(code, 0, err)
        piles = set(line.split('\t')[0] for line in out.splitlines())
        self.assertEqual(piles, {'pile1'})
        code, out, err = run('plan', '--metadata', f, '--pile', 'pile0')
        self.assertEqual(code, 0, err)
        self.assertIn('down (--pile): do not read its PDisks', out)

    def test_choose_diverged_proposal(self):
        base = make_config(cs_generation=2)
        # a proposal of generation 6 that may have been accepted (it is on every PDisk) but follows generation 4
        proposed = copy.deepcopy(base)
        proposed['Generation'] = '6'
        proposed['Fingerprint'] = base64.b64encode(b'diverged').decode()
        proposed['PrevConfig'] = {'Generation': '4', 'Fingerprint': base64.b64encode(b'gen4').decode()}
        rows = []
        for n in base['AllNodes']:
            host = n['Host']
            rec = {'CommittedStorageConfig': base, 'ProposedStorageConfig': proposed}
            rows.append((host, '/dev/disk/by-partlabel/ydb_disk_1', self.write('%s.json' % host, rec)))
        index = self.write_index(rows)
        code, out, err = run('choose', '--index', index, '--pile', 'pile0')
        self.assertEqual(code, 1, out + err)
        self.assertIn('does not follow the newest committed configuration', err)
        self.assertIn('--ignore-diverged-proposals', err)
        code, out, err = run('choose', '--index', index, '--pile', 'pile0', '--ignore-diverged-proposals')
        self.assertEqual(code, 0, out + err)
        self.assertIn('ignored (--ignore-diverged-proposals)', err)
        self.assertIn('Chosen: committed', out)
        # or go on with that proposal, and failover builds on it by the printed command
        fp = m.fingerprint_hex(proposed)
        self.assertIn('--use-proposed-fingerprint %s' % fp, run('choose', '--index', index, '--pile', 'pile0')[2])
        code, out, err = run('choose', '--index', index, '--pile', 'pile0', '--use-proposed-fingerprint', fp)
        self.assertEqual(code, 0, out + err)
        self.assertIn('Chosen: proposed', out)
        self.assertIn('--base proposed', out)
        meta = os.path.join(self.tmp, [line.split()[5] for line in out.splitlines() if line.startswith('Next:')][0])
        new_file = os.path.join(self.tmp, 'new.json')
        code, _, err = run('failover', '--metadata', meta, '--base', 'proposed', '--pile', 'pile0',
                           '--new-primary', 'pile1', '--out', new_file)
        self.assertEqual(code, 0, err)
        with open(new_file) as f:
            new = json.load(f)['CommittedStorageConfig']
        self.assertEqual(new['Generation'], '7')
        self.assertEqual(new['PrevConfig']['Generation'], '6')
        code, _, err = run('choose', '--index', index, '--pile', 'pile0', '--use-proposed-fingerprint', 'ff')
        self.assertEqual(code, 1)
        self.assertIn('no ProposedStorageConfig with fingerprint ff', err)

    def test_self_check_skip(self):
        base = make_config()
        new = copy.deepcopy(base)  # the same generation: the server would refuse such an update
        with self.assertRaises(m.Fail) as ctx:
            m.self_check(base, new, None)
        self.assertIn('invalid proposed config generation: 5 after 5', str(ctx.exception))
        self.assertIn('--skip-self-check', str(ctx.exception))
        m.self_check(base, new, None, skip_self_check=True)  # accepted with a warning

    def test_choose_ignores_down_pile_disks(self):
        base = make_config(cs_generation=2)
        # a newer configuration of the same generation on a disk of the down pile must not take part
        other = copy.deepcopy(base)
        other['Fingerprint'] = base64.b64encode(b'split-brain').decode()
        rows = []
        for n in base['AllNodes']:
            host = n['Host']
            rec = {'CommittedStorageConfig': other if host.startswith('host-pile0') else base}
            rows.append((host, '/dev/disk/by-partlabel/ydb_disk_1', self.write('%s.json' % host, rec)))
        index = self.write_index(rows)
        code, out, err = run('choose', '--index', index, '--pile', 'pile0')
        self.assertEqual(code, 0, out + err)
        self.assertIn('used: 3', out)
        self.assertIn('not used', out)
        self.assertIn('Chosen: committed', out)

    def test_choose_conflict_and_force(self):
        base = make_config(cs_generation=2)
        other = copy.deepcopy(base)
        other['Fingerprint'] = base64.b64encode(b'other').decode()
        other['ClusterState']['Generation'] = '7'
        rows = []
        for n in base['AllNodes']:
            host = n['Host']
            rec = {'CommittedStorageConfig': other if host == 'host-pile1-2.example' else base}
            rows.append((host, '/dev/disk/by-partlabel/ydb_disk_1', self.write('%s.json' % host, rec)))
        index = self.write_index(rows)
        code, out, err = run('choose', '--index', index, '--pile', 'pile0')
        self.assertEqual(code, 1)
        self.assertIn('conflicting committed configurations', err)
        self.assertIn('/ClusterState/Generation', err)
        self.assertIn('host-pile1-2.example.json', err)
        fp = base64.b64decode(other['Fingerprint']).hex()
        code, out, err = run('choose', '--index', index, '--pile', 'pile0', '--force-use-fingerprint', fp)
        self.assertEqual(code, 0, out + err)
        self.assertIn('host-pile1-2.example.json', out.split('Chosen:')[1])
        self.assertIn('--force-use-fingerprint', err)

    def index_of(self, base, records, guids=None):
        """Index of the PDisks of `base`: records[host] is the metadata read from its PDisk, a host not in records
        is not read. The GUID column is the PDiskGuid of make_config, or guids[host] ('' for none) if given."""
        rows = []
        for n in base['AllNodes']:
            host = n['Host']
            rec = records.get(host)
            guid = str(1000 + n['NodeId']) if guids is None or host not in guids else guids[host]
            rows.append((host, '/dev/disk/by-partlabel/ydb_disk_1',
                         self.write('%s.json' % host, rec) if rec is not None else '', guid if rec is not None else ''))
        return self.write_index(rows)

    def test_choose_competing_proposals(self):
        # two different proposals of generation 6 with the same parent are on two PDisks of the surviving pile, the
        # third PDisk is not read: either may have been accepted, and nothing tells which one
        base = make_config(cs_generation=2)
        first = make_config(cs_generation=2, generation=6)
        second = copy.deepcopy(first)
        second['Fingerprint'] = base64.b64encode(b'second').decode()
        records = {'host-pile1-0.example': {'CommittedStorageConfig': base, 'ProposedStorageConfig': first},
                   'host-pile1-1.example': {'CommittedStorageConfig': base, 'ProposedStorageConfig': second}}
        index = self.index_of(base, records)
        code, out, err = run('choose', '--index', index, '--pile', 'pile0')
        self.assertEqual(code, 1, out + err)
        self.assertEqual(out.count('may have been accepted'), 2, out)
        self.assertIn('none of them continues the other', err)
        self.assertIn('host-pile1-0.example.json', err)
        self.assertIn('host-pile1-1.example.json', err)
        self.assertNotIn('Chosen:', out)
        # the operator may pick one
        code, out, err = run('choose', '--index', index, '--pile', 'pile0', '--use-proposed-fingerprint',
                             m.fingerprint_hex(second))
        self.assertEqual(code, 0, out + err)
        self.assertIn('host-pile1-1.example.json', out.split('Chosen:')[1])
        # the third PDisk read without either proposal: no majority of the data centers of the pile could have accepted
        # them (HasDiskQuorum), the committed configuration is chosen
        records['host-pile1-2.example'] = {'CommittedStorageConfig': base}
        code, out, err = run('choose', '--index', self.index_of(base, records), '--pile', 'pile0')
        self.assertEqual(code, 0, out + err)
        self.assertEqual(out.count('could not have been accepted'), 2, out)
        self.assertIn('Chosen: committed', out)

    def test_choose_group_quorum_rule(self):
        # block-4-2: a proposal is accepted only with 6 of 8 VDisks; 5 of 8 is a majority, but not a quorum
        base = make_config(cs_generation=2, erasure='block-4-2')
        proposal = make_config(cs_generation=2, erasure='block-4-2', generation=6)
        for holders, accepted in ((5, False), (6, True)):
            records = {}
            for i in range(8):
                rec = {'CommittedStorageConfig': base}
                if i < holders:
                    rec['ProposedStorageConfig'] = proposal
                records['host-pile1-%d.example' % i] = rec
            code, out, err = run('choose', '--index', self.index_of(base, records), '--pile', 'pile0')
            self.assertEqual(code, 0, out + err)
            self.assertIn('static group 1: read 8 of 8 PDisks', out)
            if accepted:
                self.assertIn('may have been accepted', out)
                self.assertIn('Chosen: proposed', out)
            else:
                self.assertIn('could not have been accepted', out)
                self.assertIn('Chosen: committed', out)
        # the rules of distconf (TQuorumChecker*)
        group = {'ErasureSpecies': 9, 'Rings': [{'FailDomains': [{'VDiskLocations': [{}]}] * 3}] * 3}
        every = set((r, d, 0) for r in range(3) for d in range(3))
        self.assertTrue(m.group_quorum(group, every - {(0, 0, 0), (0, 1, 0), (0, 2, 0), (1, 0, 0)}))
        self.assertFalse(m.group_quorum(group, every - {(0, 0, 0), (0, 1, 0), (1, 0, 0), (1, 1, 0)}))
        self.assertFalse(m.group_quorum(group, every - {(0, 0, 0), (1, 0, 0), (2, 0, 0)}))
        with self.assertRaises(m.Fail):
            m.group_quorum({'ErasureSpecies': 1, 'Rings': []}, set())

    def test_choose_required_parent(self):
        # proposal 7 follows proposal 6, so 6 was committed, even if neither has a quorum of copies left: 6 is chosen,
        # never the older committed 5
        base = make_config(cs_generation=2, erasure='block-4-2')
        p6 = make_config(cs_generation=2, erasure='block-4-2', generation=6)
        p7 = make_config(cs_generation=2, erasure='block-4-2', generation=7)
        records = dict(('host-pile1-%d.example' % i, {'CommittedStorageConfig': base}) for i in range(8))
        records['host-pile1-0.example']['ProposedStorageConfig'] = p6
        records['host-pile1-1.example']['ProposedStorageConfig'] = p7
        code, out, err = run('choose', '--index', self.index_of(base, records), '--pile', 'pile0')
        self.assertEqual(code, 0, out + err)
        self.assertIn('generation 6 (fingerprint %s) on 1 PDisk(s): extends the committed one, was accepted'
                      % m.fingerprint_hex(p6), out)
        self.assertIn('generation 7 (fingerprint %s) on 1 PDisk(s): extends the committed one, could not have been '
                      'accepted' % m.fingerprint_hex(p7), out)
        self.assertIn('host-pile1-0.example.json', out.split('Chosen: proposed')[1])
        # the parent is on no PDisk read: stop
        del records['host-pile1-0.example']['ProposedStorageConfig']
        code, out, err = run('choose', '--index', self.index_of(base, records), '--pile', 'pile0')
        self.assertEqual(code, 1, out + err)
        self.assertIn('so that one was committed, but it is on none of the PDisks used', err)
        self.assertNotIn('Chosen:', out)

    def test_choose_same_generation_proposal(self):
        # committed 5/A on one PDisk; proposal 5/B (after 4) on four, three not read: B may have reached six of eight,
        # so A is not chosen silently
        a = make_config(cs_generation=2, erasure='block-4-2')
        b = copy.deepcopy(a)
        b['Fingerprint'] = base64.b64encode(b'B').decode()
        old = make_config(cs_generation=2, erasure='block-4-2', generation=4)
        records = {'host-pile1-0.example': {'CommittedStorageConfig': a}}
        for i in range(1, 5):
            records['host-pile1-%d.example' % i] = {'CommittedStorageConfig': old, 'ProposedStorageConfig': b}
        code, out, err = run('choose', '--index', self.index_of(a, records), '--pile', 'pile0')
        self.assertEqual(code, 1, out + err)
        self.assertIn('generation 5 (fingerprint %s) on 4 PDisk(s): does NOT extend the committed one, may have been '
                      'accepted' % m.fingerprint_hex(b), out)
        self.assertIn('does not follow the newest committed configuration', err)
        self.assertNotIn('Chosen:', out)

    def test_choose_two_histories_on_own_pdisks(self):
        # pile2 is down; pile0 holds committed 5 (fingerprint 41) that has taken pile1 down, pile1 holds committed 5
        # (fingerprint 42) that has taken pile0 down. Each selects only its own PDisks, so neither the order of the
        # index nor a tie-break may decide between them
        names = ('pile0', 'pile1', 'pile2')
        a = make_config(names, states=['SYNCHRONIZED', 'DISCONNECTED', 'SYNCHRONIZED'], cs_generation=2, primary=1)
        a['Fingerprint'] = base64.b64encode(b'A').decode()
        b = make_config(names, states=['DISCONNECTED', 'SYNCHRONIZED', 'SYNCHRONIZED'], cs_generation=2, primary=2)
        b['Fingerprint'] = base64.b64encode(b'B').decode()
        rows = []
        for n in a['AllNodes']:
            host = n['Host']
            rec = {'CommittedStorageConfig': a} if host.startswith('host-pile0') else \
                {'CommittedStorageConfig': b} if host.startswith('host-pile1') else None
            rows.append((host, '/dev/disk/by-partlabel/ydb_disk_1',
                         self.write('%s.json' % host, rec) if rec is not None else ''))
        a_first = self.write_index(rows)
        os.rename(a_first, a_first + '.a')
        b_first = self.write_index(rows[3:6] + rows[:3] + rows[6:])
        for index in (a_first + '.a', b_first):
            code, out, err = run('choose', '--index', index, '--pile', 'pile2')
            self.assertEqual(code, 1, out + err)
            self.assertIn('the PDisks read hold 2 committed histories that do not continue one another', err)
            self.assertNotIn('Chosen:', out)
            for fp, pile in (('42', 'pile1'), ('41', 'pile0')):
                code, out, err = run('choose', '--index', index, '--pile', 'pile2', '--force-use-fingerprint', fp)
                self.assertEqual(code, 0, out + err)
                self.assertIn('fingerprint %s' % fp, out)
                self.assertIn('host-%s-' % pile, out.split('Chosen:')[1])
                self.assertIn('--force-use-fingerprint', err)
            code, out, err = run('choose', '--index', index, '--pile', 'pile2', '--force-use-fingerprint', '43')
            self.assertEqual(code, 1, out + err)
            self.assertIn('no CommittedStorageConfig with fingerprint 43', err)
            self.assertNotIn('Chosen:', out)

    def two_histories(self, a_states, b_states, b_primary):
        """pile0 PDisks hold committed 5 with fingerprint 41 (`a_states`, pile0 primary), pile1 PDisks hold committed
        5 with fingerprint 42 (`b_states`, `b_primary`); pile2 PDisks are not read. Returns (a, b, records)."""
        names = ('pile0', 'pile1', 'pile2')
        a = make_config(names, states=a_states, cs_generation=2, primary=1)
        a['Fingerprint'] = base64.b64encode(b'A').decode()
        b = make_config(names, states=b_states, cs_generation=2, primary=b_primary)
        b['Fingerprint'] = base64.b64encode(b'B').decode()
        records = {}
        for n in a['AllNodes']:
            host = n['Host']
            if host.startswith('host-pile0'):
                records[host] = {'CommittedStorageConfig': a}
            elif host.startswith('host-pile1'):
                records[host] = {'CommittedStorageConfig': b}
        return a, b, records

    def test_choose_two_histories_through_plan(self):
        # the documented path: the first record read decides what plan lists; the other history must still reach
        # choose, whichever pile the first record comes from
        a, b, records = self.two_histories(['SYNCHRONIZED', 'DISCONNECTED', 'SYNCHRONIZED'],
                                           ['DISCONNECTED', 'SYNCHRONIZED', 'SYNCHRONIZED'], 2)
        for first in ('host-pile0-0.example', 'host-pile1-0.example'):
            f = self.write('first.json', records[first])
            code, out, err = run('plan', '--metadata', f, '--pile', 'pile2', '--tsv')
            self.assertEqual(code, 0, err)
            rows = [line.split('\t') for line in out.splitlines()]
            self.assertEqual(set(r[0] for r in rows), {'pile0', 'pile1'})
            other = 'pile1' if first.startswith('host-pile0') else 'pile0'
            self.assertTrue(all(r[3].endswith(' optional') == (r[0] == other) for r in rows), out)
            code, out, err = run('plan', '--metadata', f, '--pile', 'pile2')
            self.assertEqual(code, 0, err)
            self.assertIn('--unread-pile %s' % other, out)
            # the PDisks listed by plan, read
            index = self.write_index([(r[1], r[2], self.write('%s.json' % r[1], records[r[1]])) for r in rows])
            code, out, err = run('choose', '--index', index, '--pile', 'pile2')
            self.assertEqual(code, 1, out + err)
            self.assertIn('committed histories that do not continue one another', err)
            self.assertNotIn('Chosen:', out)
            # only the PDisks of the first record's pile read: choose does not trust them alone
            index = self.write_index([(r[1], r[2], self.write('%s.json' % r[1], records[r[1]]))
                                      for r in rows if r[0] != other])
            code, out, err = run('choose', '--index', index, '--pile', 'pile2')
            self.assertEqual(code, 1, out + err)
            self.assertIn('pile(s) %s are not down (--pile), but none of their static group PDisks has been read'
                          % other, err)
            self.assertNotIn('Chosen:', out)
            code, out, err = run('choose', '--index', index, '--pile', 'pile2', '--unread-pile', other)
            self.assertEqual(code, 0, out + err)
            self.assertIn('fingerprint %s' % ('41' if other == 'pile1' else '42'), out)

    def test_choose_failed_first_candidate(self):
        # 41: pile0 and pile2 synchronized; 42: only pile2, which is down, so 42 selects no PDisks. The order of the
        # index decides neither the automatic choice nor an explicit one
        a, b, records = self.two_histories(['SYNCHRONIZED', 'DISCONNECTED', 'SYNCHRONIZED'],
                                           ['DISCONNECTED', 'DISCONNECTED', 'SYNCHRONIZED'], 3)
        hosts = sorted(records)
        for order in (hosts, hosts[3:] + hosts[:3]):
            index = self.write_index([(h, '/dev/disk/by-partlabel/ydb_disk_1', self.write('%s.json' % h, records[h]))
                                      for h in order])
            code, out, err = run('choose', '--index', index, '--pile', 'pile2', '--force-use-fingerprint', '41')
            self.assertEqual(code, 0, out + err)
            self.assertIn('fingerprint 41', out)
            self.assertIn('host-pile0-', out.split('Chosen:')[1])
            code, out, err = run('choose', '--index', index, '--pile', 'pile2')
            self.assertEqual(code, 1, out + err)
            self.assertIn('select no PDisks of their own', err)
            self.assertNotIn('Chosen:', out)
            code, out, err = run('choose', '--index', index, '--pile', 'pile2', '--force-use-fingerprint', '42')
            self.assertEqual(code, 1, out + err)
            self.assertNotIn('Chosen:', out)

    def test_choose_next_command_from_proposal(self):
        # the committed configuration has pile0 primary, the chosen proposal makes pile1 primary, and pile1 is down:
        # the next command needs --new-primary of the proposal
        base = make_config(cs_generation=2)
        proposal = make_config(cs_generation=3, generation=6, primary=2)
        records = dict(('host-pile0-%d.example' % i, {'CommittedStorageConfig': base, 'ProposedStorageConfig': proposal})
                       for i in range(3))
        code, out, err = run('choose', '--index', self.index_of(base, records), '--pile', 'pile1')
        self.assertEqual(code, 0, out + err)
        self.assertIn('Chosen: proposed', out)
        self.assertIn('Cluster state of the chosen proposal', out)
        cmd = [line for line in out.splitlines() if line.startswith('Next:')][0].split()[1:]
        self.assertEqual(cmd[:3], ['python3', 'bridge_offline_failover.py', 'failover'])
        self.assertIn('--new-primary pile0', ' '.join(cmd))
        new_file = os.path.join(self.tmp, 'new.json')
        cmd[cmd.index('--out') + 1] = new_file
        # as on the node: in the directory the files are copied to
        code, _, err = run(*cmd[2:], cwd=self.tmp)
        self.assertEqual(code, 0, err)
        with open(new_file) as f:
            new = json.load(f)['CommittedStorageConfig']
        self.assertEqual(new['PrevConfig']['Generation'], '6')

    def test_choose_generation_above_pdisks_not_used(self):
        # committed 6 with another fingerprint is on a second drive of a worker node, which is not a static group PDisk:
        # the node reads it at start, so the new generation must be above 6 too
        base = make_config(cs_generation=2)
        other = make_config(cs_generation=2, generation=6)
        other['Fingerprint'] = base64.b64encode(b'other').decode()
        rows = []
        for n in base['AllNodes']:
            if n['Host'].startswith('host-pile1'):
                rows.append((n['Host'], '/dev/disk/by-partlabel/ydb_disk_1',
                             self.write('%s.json' % n['Host'], {'CommittedStorageConfig': base}), ''))
        rows.append(('host-pile1-0.example', '/dev/disk/by-partlabel/ydb_disk_2',
                     self.write('second.json', {'CommittedStorageConfig': other}), ''))
        code, out, err = run('choose', '--index', self.write_index(rows), '--pile', 'pile0')
        self.assertEqual(code, 0, out + err)
        self.assertIn('Chosen: committed', out)
        self.assertIn('--min-generation 7', [line for line in out.splitlines() if line.startswith('Next:')][0])

    def test_choose_proposal_needs_another_pile(self):
        # committed 5: pile1 NOT_SYNCHRONIZED_1, out of the configuration quorum; proposal 6 moves it to
        # NOT_SYNCHRONIZED_2, so it needs pile1 too. All pile1 PDisks are read without the proposal: it was not accepted
        names = ('pile0', 'pile1', 'pile2')
        base = make_config(names, states=['SYNCHRONIZED', 'NOT_SYNCHRONIZED_1', 'SYNCHRONIZED'], cs_generation=2)
        proposal = make_config(names, states=['SYNCHRONIZED', 'NOT_SYNCHRONIZED_2', 'SYNCHRONIZED'], cs_generation=3,
                               generation=6)
        records = {}
        for n in base['AllNodes']:
            if n['Host'].startswith('host-pile0'):
                records[n['Host']] = {'CommittedStorageConfig': base, 'ProposedStorageConfig': proposal}
            elif n['Host'].startswith('host-pile1'):
                records[n['Host']] = {'CommittedStorageConfig': base}
        code, out, err = run('choose', '--index', self.index_of(base, records), '--pile', 'pile2')
        self.assertEqual(code, 0, out + err)
        self.assertIn('could not have been accepted', out)
        self.assertIn('Chosen: committed', out)

    def test_choose_unverified_reads_of_proposal(self):
        # block-4-2, 5 of 8 PDisks hold the proposal; 3 are read without it. Each of the three counts against the
        # proposal only with a configuration on it and the GUID of the proposal (distconf takes no other evidence)
        base = make_config(cs_generation=2, erasure='block-4-2')
        proposal = make_config(cs_generation=2, erasure='block-4-2', generation=6)
        records = {}
        for i in range(8):
            rec = {'CommittedStorageConfig': base}
            if i < 5:
                rec['ProposedStorageConfig'] = proposal
            records['host-pile1-%d.example' % i] = rec
        for case in ('empty', 'other guid', 'no guid'):
            recs = copy.deepcopy(records)
            guids = None
            if case == 'empty':
                recs['host-pile1-7.example'] = {}
            elif case == 'other guid':
                guids = {'host-pile1-7.example': '77'}
            else:
                guids = {'host-pile1-7.example': ''}
            code, out, err = run('choose', '--index', self.index_of(base, recs, guids), '--pile', 'pile0')
            self.assertEqual(code, 0, case + out + err)
            self.assertIn('may have been accepted', out, case)
            self.assertIn('Chosen: proposed', out, case)
            if case != 'empty':
                self.assertIn('1 PDisk(s) read without a proposal are counted as not read', out, case)

    def test_choose_coverage_ignores_empty_pdisks(self):
        # the only PDisks read in pile1 hold no metadata: they tell nothing of its history
        a, b, records = self.two_histories(['SYNCHRONIZED', 'DISCONNECTED', 'SYNCHRONIZED'],
                                           ['DISCONNECTED', 'SYNCHRONIZED', 'SYNCHRONIZED'], 2)
        for host in records:
            if host.startswith('host-pile1'):
                records[host] = {}
        code, out, err = run('choose', '--index', self.index_of(a, records), '--pile', 'pile2')
        self.assertEqual(code, 1, out + err)
        self.assertIn('pile(s) pile1 are not down (--pile), but none of their static group PDisks has been read', err)
        self.assertIn('the PDisks read hold no metadata ({})', err)
        self.assertNotIn('Chosen:', out)
        code, out, err = run('choose', '--index', self.index_of(a, records), '--pile', 'pile2', '--unread-pile', 'pile1')
        self.assertEqual(code, 0, out + err)

    def test_choose_write_target_of_moved_vdisk(self):
        # the chosen proposal moves the static VDisk of host-pile1-0 to ydb_disk_2; the proposal is only on its former
        # PDisk. The new metadata goes to a static group PDisk of the proposal, and the next command accepts it
        base = make_config(cs_generation=2)
        proposal = make_config(cs_generation=2, generation=6)
        for pd in proposal['BlobStorageConfig']['ServiceSet']['PDisks']:
            if pd['NodeID'] == 4:
                pd['Path'] = '/dev/disk/by-partlabel/ydb_disk_2'
        records = {'host-pile1-0.example': {'CommittedStorageConfig': base, 'ProposedStorageConfig': proposal},
                   'host-pile1-1.example': {'CommittedStorageConfig': base},
                   'host-pile1-2.example': {'CommittedStorageConfig': base}}
        code, out, err = run('choose', '--index', self.index_of(base, records), '--pile', 'pile0',
                             '--use-proposed-fingerprint', m.fingerprint_hex(proposal))
        self.assertEqual(code, 0, out + err)
        self.assertIn('Chosen: proposed configuration from %s' % os.path.join(self.tmp, 'host-pile1-0.example.json'),
                      out)
        self.assertIn('the new metadata goes to another PDisk read: host-pile1-1.example '
                      '/dev/disk/by-partlabel/ydb_disk_1', out)
        self.assertIn('Do the rest on node host-pile1-1.example', out)
        self.assertIn('Copy to node host-pile1-1.example: bridge_offline_failover.py %s %s'
                      % (os.path.join(self.tmp, 'host-pile1-0.example.json'),
                         os.path.join(self.tmp, 'host-pile1-1.example.json')), out)
        cmd = [line for line in out.splitlines() if line.startswith('Next:')][0].split()[3:]
        cmd[cmd.index('--out') + 1] = os.path.join(self.tmp, 'new.json')
        code, _, err = run(*cmd, cwd=self.tmp)
        self.assertEqual(code, 0, err)
        write_list = err.split('Write the new metadata to ONE of these PDisks')[1].split('New configuration')[0]
        self.assertIn('host-pile1-1.example /dev/disk/by-partlabel/ydb_disk_1', write_list)
        self.assertNotIn('host-pile1-0.example /dev/disk/by-partlabel/ydb_disk_1', write_list)

    def test_failover_on_proposal_keeps_committed_cluster_state(self):
        # committed cluster state 2, proposed 3: nodes that start with the committed configuration must find cluster
        # state 2 in the history of the new configuration (CheckHistoryCompatibility)
        committed = make_config(cs_generation=2)
        proposal = make_config(cs_generation=3, generation=6)
        code, err, new = self.failover({'CommittedStorageConfig': committed, 'ProposedStorageConfig': proposal},
                                       '--pile', 'pile1', '--base', 'proposed')
        self.assertEqual(code, 0, err)
        history = [h['ClusterState']['Generation'] for h in new['ClusterStateDetails']['UnsyncedHistory']]
        self.assertEqual(history, ['2', '3', '4'])
        self.assertIn('History of the cluster state kept from generation 2', err)
        # built on the committed configuration, the history is trimmed as the server trims it
        code, err, new = self.failover({'CommittedStorageConfig': proposal}, '--pile', 'pile1')
        self.assertEqual(code, 0, err)
        history = [h['ClusterState']['Generation'] for h in new['ClusterStateDetails']['UnsyncedHistory']]
        self.assertEqual(history, ['3', '4'])


if __name__ == '__main__':
    unittest.main()
