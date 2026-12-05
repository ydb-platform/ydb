import json, os, sys, copy
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))
import test_offline_failover as t
m = t.m
store = sys.argv[1]
base = t.make_config(cs_generation=3)
older = copy.deepcopy(base); older['Generation'] = '4'; older['Fingerprint'] = 'b2xkZXI='
guids = {}
for pd in base['BlobStorageConfig']['ServiceSet']['PDisks']:
    guids[pd['NodeID']] = pd['PDiskGuid']
for node, path in m.enumerate_config_drives(base):
    host = node['Host']
    d = os.path.join(store, host, 'disks'); os.makedirs(d, exist_ok=True)
    g = os.path.join(store, host, 'guids'); os.makedirs(g, exist_ok=True)
    # the static PDisk has the GUID of the configuration, the other drive another one
    with open(os.path.join(g, path.replace('/', '_')), 'w') as f:
        f.write(guids[node['NodeId']] if path.endswith('_1') else '9%s' % node['NodeId'])
    if host == 'host-pile1-2.example' and path.endswith('_1'):
        continue  # this static PDisk is unreadable in the simulation -> missing file means {}
    rec = {'CommittedStorageConfig': older if path.endswith('_2') and host.endswith('-0.example') else base}
    json.dump(rec, open(os.path.join(d, path.replace('/', '_')), 'w'))
