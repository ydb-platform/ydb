import base64
import unittest

from ydb._grpc.common.protos import ydb_discovery_pb2 as pb, ydb_status_codes_pb2 as codes

from evidence import confirmed, decode, measure, phase


def mark(second):
    return dict(ns=second * 10**9, kind="mark")


def request(second, rpc, snapshot=""):
    return dict(ns=second * 10**9, kind="send", sdk="cpp", pid=42, rpc=rpc, hash=snapshot)


def response(second, rpc, snapshot, nodes):
    result = pb.ListEndpointsResult(snapshot_hash=snapshot.encode())
    for node in nodes:
        result.endpoints.add(node_id=node, address="node", port=2136, ssl=True)
    reply = pb.ListEndpointsResponse()
    reply.operation.ready = True
    reply.operation.status = codes.StatusIds.SUCCESS
    reply.operation.result.Pack(result)
    data = base64.b64encode(reply.SerializeToString()).decode()
    return dict(ns=second * 10**9, sdk="cpp", pid=42, **decode(f"LP {rpc} recv {data}", "/local"))


A, B = b"A".hex(), b"B".hex()
START = [mark(0), request(1, 1), response(2, 1, "A", [1, 2]), request(3, 2, A), mark(10)]
SWITCH = START + [response(11, 2, "B", [3]), request(12, 3, B)]
DISABLE = SWITCH + [mark(20), response(21, 3, "", [3]), request(81, 4)]


class EvidenceTest(unittest.TestCase):
    def test_marker_excludes_time_already_waiting(self):
        row = measure(SWITCH, "cpp", 1)
        self.assertTrue(confirmed(row))
        self.assertEqual(row["rpc"], row["pending_rpc"])
        self.assertEqual((row["hold_s"], row["rpc_s"], row["recv_s"], row["request_s"]), (7, 8, 1, 2))

    def test_hash_without_membership_change(self):
        events = START + [response(11, 2, "B", [2, 1]), request(12, 3, B)]
        self.assertFalse(confirmed(measure(events, "cpp", 1)))

    def test_missing_or_wrong_echo(self):
        for trailing in ([], [request(12, 3, A)], [mark(12), request(13, 3, B)]):
            self.assertFalse(confirmed(measure(SWITCH[:-1] + trailing, "cpp", 1)))

    def test_restart(self):
        events = SWITCH[:-1] + [dict(SWITCH[-1], pid=43)]
        self.assertFalse(confirmed(measure(events, "cpp", 1)))

    def test_disable_needs_full_cycle(self):
        self.assertFalse(confirmed(measure(DISABLE, "cpp", 2)))
        failed = DISABLE + [dict(request(82, 4), kind="error", error="grpc/14")]
        self.assertFalse(confirmed(measure(failed, "cpp", 2)))
        ok = DISABLE + [response(82, 4, "", [3])]
        self.assertTrue(confirmed(measure(ok, "cpp", 2)))
        periodic = ok + [mark(90), request(141, 5), response(142, 5, "", [1, 2])]
        self.assertEqual(measure(periodic, "cpp", 3)["recv_s"], 52)
        enabled = periodic + [mark(150), request(201, 6), response(202, 6, "A", [1, 2])]
        self.assertFalse(confirmed(measure(enabled, "cpp", 4)))
        self.assertTrue(confirmed(measure(enabled + [request(203, 7, A)], "cpp", 4)))

    def test_intermediate_sets_must_converge(self):
        other = START + [response(11, 2, "C", [4]), request(12, 3, b"C".hex())]
        events = SWITCH + [dict(e, sdk="go") for e in other if "sdk" in e]
        self.assertFalse(any(map(confirmed, phase(events, ["cpp", "go"], 1))))
        events += [dict(e, sdk="go") for e in [response(13, 3, "B", [3]), request(14, 4, B)]]
        rows = phase(events, ["cpp", "go"], 1)
        self.assertTrue(all(map(confirmed, rows)))
        self.assertEqual([r["recv_s"] for r in rows], [1, 3])

    def test_reject_wrong_database(self):
        data = pb.ListEndpointsRequest(database="/other").SerializeToString()
        with self.assertRaises(ValueError):
            decode("LP 1 send " + base64.b64encode(data).decode(), "/local")
