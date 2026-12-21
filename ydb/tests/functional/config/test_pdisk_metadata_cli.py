# -*- coding: utf-8 -*-
import os
import hashlib
import json
import pytest
import requests
import subprocess
import tempfile
import time
import yaml
from hamcrest import assert_that
import logging

from google.protobuf import json_format, text_format
from ydb.core.protos.blobstorage_distributed_config_pb2 import TPDiskMetadataRecord
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.clients.kikimr_http_client import SwaggerClient
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.util import LogLevels
import yatest.common as yc


def run_cli(args, input_data=None, allow_nonzero=False):
    bin_env = os.environ.get("YDBD_BINARY")
    bin_path = bin_env if bin_env else yc.binary_path("ydb/apps/ydbd/ydbd")
    cmd = [bin_path] + args
    if os.geteuid() != 0:
        cmd = ["sudo", "-n"] + cmd
    res = subprocess.run(cmd, input=input_data, text=True, capture_output=True)
    if res.returncode != 0 and not allow_nonzero:
        raise RuntimeError("CLI failed (%s): %s\nstdout:\n%s\nstderr:\n%s" % (res.returncode, ' '.join(cmd), res.stdout, res.stderr))
    return res


def add_ballot(record, accepted):
    record.PromisedBallot.Round = 7
    record.PromisedBallot.RootId.RawX1 = 1
    record.PromisedBallot.RootId.RawX2 = 1 << 32
    if accepted:
        proposed = record.ProposedStorageConfig
        proposed.Generation = record.CommittedStorageConfig.Generation + 1
        proposed.PrevConfig.CopyFrom(record.CommittedStorageConfig)
        proposed.Fingerprint = hashlib.sha1(proposed.SerializeToString()).digest()
        record.AcceptedBallot.CopyFrom(record.PromisedBallot)


@pytest.mark.parametrize("accepted", [False, True], ids=["promise", "accept"])
def test_ballot_metadata_round_trip(tmp_path, accepted):
    disk = tmp_path / "pdisk"
    with disk.open("wb") as f:
        f.truncate(64 << 20)
    record = TPDiskMetadataRecord()
    base = record.CommittedStorageConfig
    base.Generation = 41
    base.Fingerprint = hashlib.sha1(base.SerializeToString()).digest()
    add_ballot(record, accepted)

    src = tmp_path / "metadata.pb.txt"
    metadata = ["admin", "blobstorage", "disk", "metadata"]
    write = [*metadata, "write", str(disk), "--from-proto", str(src), "--validate-config"]
    read = [*metadata, "read", str(disk), "--json"]

    def read_record():
        return json_format.Parse(run_cli(read).stdout, TPDiskMetadataRecord())

    src.write_text(text_format.MessageToString(record))
    for _ in range(2):
        run_cli(write)
        assert read_record() == record

    config = tmp_path / "replacement.yaml"
    config.write_text(yaml.safe_dump({"metadata": {"kind": "MainConfig", "version": 1, "cluster": ""}, "config": {}}))
    if not accepted:
        result = run_cli([*write, "--proposed-yaml", str(config)], allow_nonzero=True)
        assert result.returncode != 0
        assert "Cannot use --proposed-yaml with a promised ballot" in result.stderr, result.stderr
        assert read_record() == record

        base.Generation += 1
        src.write_text(text_format.MessageToString(record))
        run_cli([*write, "--committed-yaml", str(config)])
        edited = read_record()
        assert edited.PromisedBallot == record.PromisedBallot
        updated = edited.CommittedStorageConfig
        assert updated.Generation == base.Generation and updated.PrevConfig.Fingerprint == base.Fingerprint
        assert updated.ConfigComposite
        fingerprint = updated.Fingerprint
        updated.ClearField("Fingerprint")
        assert fingerprint == hashlib.sha1(updated.SerializeToString()).digest()
        return
    for modifier in (["--clear-proposed"], ["--proposed-yaml", str(config)], ["--committed-yaml", str(config)]):
        result = run_cli([*write, *modifier], allow_nonzero=True)
        assert result.returncode != 0, modifier
        assert "with an accepted ballot" in result.stderr, result.stderr
        assert read_record() == record, modifier


@pytest.mark.parametrize("ballot", ["spare", "promise", "accept"])
def test_voting_metadata_repair(tmp_path, ballot):
    disk = tmp_path / "pdisk"
    with disk.open("wb") as f:
        f.truncate(64 << 20)
    src = tmp_path / "metadata.json"
    metadata = ["admin", "blobstorage", "disk", "metadata"]
    write = [*metadata, "write", str(disk), "--from-json", str(src)]

    def read_record():
        result = run_cli([*metadata, "read", str(disk), "--json"])
        return json_format.Parse(result.stdout, TPDiskMetadataRecord())

    record = TPDiskMetadataRecord()
    base = record.CommittedStorageConfig
    base.Generation = 41
    base.SelfAssemblyUUID = "cluster"
    base.SelfManagementConfig.Enabled = True
    base.SelfManagementConfig.EnableDistconfCommitBarrier = True
    base.AllNodes.add(NodeId=1, Host="localhost", Port=19001)
    storage = base.BlobStorageConfig
    storage.DefineBox.Host.add(HostConfigId=1, EnforcedNodeId=1)
    storage.DefineHostConfig.add(HostConfigId=1).Rot.append("/disk")
    ss = storage.ServiceSet
    ss.PDisks.add(NodeID=1, PDiskID=1, PDiskGuid=1, Path="/disk", PDiskCategory=0)
    group = ss.Groups.add(GroupID=0, GroupGeneration=1, ErasureSpecies=0)
    loc = group.Rings.add().FailDomains.add().VDiskLocations.add(NodeID=1, PDiskID=1, VDiskSlotID=1, PDiskGuid=1)
    vdisk = ss.VDisks.add(VDiskLocation=loc)
    vdisk.VDiskID.GroupID = 0
    vdisk.VDiskID.GroupGeneration = 1
    base.Fingerprint = hashlib.sha1(base.SerializeToString()).digest()
    if ballot != "spare":
        add_ballot(record, ballot == "accept")

    if ballot == "spare":
        base.Generation += 1
        src.write_text(json_format.MessageToJson(record))
        assert run_cli(write, allow_nonzero=True).returncode != 0
        assert read_record() == TPDiskMetadataRecord()
        base.Generation -= 1
    src.write_text(json_format.MessageToJson(record))
    run_cli(write)
    run_cli(write)
    assert read_record() == record
    edited = TPDiskMetadataRecord(CommittedStorageConfig=base)
    edited.CommittedStorageConfig.Generation += 1
    src.write_text(json_format.MessageToJson(edited))
    if ballot == "accept":
        result = run_cli(write, allow_nonzero=True)
        assert result.returncode != 0 and "accepted ballot" in result.stderr, result.stderr
        assert read_record() == record
        return

    if ballot == "spare":
        for field in ("ConfigComposite", "SchemeBoardConfig"):
            if field == "ConfigComposite":
                edited.CommittedStorageConfig.ConfigComposite = b""
            else:
                edited.CommittedStorageConfig.SchemeBoardConfig.SetInParent()
            src.write_text(json_format.MessageToJson(edited))
            assert run_cli(write, allow_nonzero=True).returncode != 0
            edited.CommittedStorageConfig.ClearField(field)
        src.write_text(json_format.MessageToJson(edited))
        config = tmp_path / "replacement.yaml"
        config.write_text(yaml.safe_dump({"metadata": {"kind": "MainConfig", "version": 1}, "config": {}}))
        missing_cluster = run_cli([*write, "--committed-yaml", str(config)], allow_nonzero=True)
        assert missing_cluster.returncode != 0 and "Missing cluster" in missing_cluster.stderr, missing_cluster.stderr
        assert read_record() == record
        config.write_text(yaml.safe_dump({"metadata": {"kind": "MainConfig", "cluster": ""}, "config": {}}))
        assert run_cli([*write, "--committed-yaml", str(config)], allow_nonzero=True).returncode != 0
        config.write_text(yaml.safe_dump({"metadata": {"kind": "MainConfig", "version": 1, "cluster": ""}, "config": {}}))
        run_cli([*write, "--committed-yaml", str(config)])
    else:
        run_cli(write)
    staged = read_record()
    repair = staged.RepairConfig
    assert repair.Generation == 42 and bool(repair.ConfigComposite) == (ballot == "spare")
    assert repair.PrevConfig.Generation == 41 and repair.PrevConfig.Fingerprint == base.Fingerprint
    record.RepairConfig.CopyFrom(repair)
    assert staged == record
    edited.CommittedStorageConfig.Fingerprint = b"stale"
    src.write_text(json_format.MessageToJson(edited))
    assert run_cli(write, allow_nonzero=True).returncode != 0
    src.write_text("{}")
    assert run_cli(write, allow_nonzero=True).returncode != 0
    assert read_record() == staged
    run_cli([*metadata, "clean", str(disk)])
    assert read_record() == TPDiskMetadataRecord()


class TestPDiskMetadata(object):
    metadata_section = {
        "kind": "MainConfig",
        "version": 0,
        "cluster": "",
    }

    def check_all_nodes(self, check_func):
        for node_id, n in self.cluster.nodes.items():
            url = "http://%s:%d/actors/nodewarden" % (n.host, n.mon_port)
            r = requests.get(url, params={"page": "distconf", "json": ""}, timeout=10)
            body = r.text
            ok = check_func(body)
            if not ok:
                logging.debug("node %s distconf json: %s", node_id, body)
            assert_that(ok)

    def check_clean_metadata(self, pdisk_path):
        clean = run_cli([
            "admin", "blobstorage", "disk", "metadata", "clean", pdisk_path,
        ])
        assert_that("PDisk metadata cleaned" in clean.stdout)

        read = run_cli([
            "admin", "blobstorage", "disk", "metadata", "read", pdisk_path,
        ])
        assert_that(read.returncode == 0)
        assert_that("No PDisk metadata found" in read.stdout)

        read_json = run_cli([
            "admin", "blobstorage", "disk", "metadata", "read", pdisk_path, "--json",
        ])
        assert_that(json.loads(read_json.stdout) == {})

        with tempfile.TemporaryDirectory() as tmp:
            yaml_path = os.path.join(tmp, "committed.yaml")
            read_yaml = run_cli([
                "admin", "blobstorage", "disk", "metadata", "read", pdisk_path,
                "--committed-yaml", yaml_path,
            ], allow_nonzero=True)
            assert_that(read_yaml.returncode != 0)
            assert_that("requested YAML files were not written" in (read_yaml.stdout + read_yaml.stderr))
            assert_that(not os.path.exists(yaml_path))

        clean_again = run_cli([
            "admin", "blobstorage", "disk", "metadata", "clean", pdisk_path,
        ])
        assert_that("PDisk metadata cleaned" in clean_again.stdout)

    @classmethod
    def setup_class(cls):
        cfg = KikimrConfigGenerator(
            Erasure.BLOCK_4_2,
            nodes=8,
            use_in_memory_pdisks=False,
            metadata_section=cls.metadata_section,
            use_self_management=True,
            simple_config=True,
            additional_log_configs={
                'BS_NODE': LogLevels.DEBUG,
            },
        )
        cls.cluster = KiKiMR(configurator=cfg)
        cls.cluster.start()

        cls.node_to_pdisk_path = {}
        for node_id, n in cls.cluster.nodes.items():
            info = SwaggerClient(n.host, n.mon_port).pdisk_info(node_id)
            pdisks = info.get('PDiskStateInfo') or []
            assert_that(len(pdisks) > 0)
            cls.node_to_pdisk_path[node_id] = pdisks[0]['Path']

    @classmethod
    def teardown_class(cls):
        cls.cluster.stop()

    def test_apply_committed_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            yaml_path = os.path.join(tmp, "committed.yaml")
            yaml_path_mod = os.path.join(tmp, "committed_mod.yaml")
            json_path = os.path.join(tmp, "meta.json")

            for n in self.cluster.nodes.values():
                n.stop()

            pdisk_path_n1 = self.node_to_pdisk_path[self.cluster.nodes[1].node_id]
            res = run_cli(["admin", "blobstorage", "disk", "metadata", "read", pdisk_path_n1,
                           "--committed-yaml", yaml_path, "--json"])
            rec = json.loads(res.stdout)

            committed = rec.get("CommittedStorageConfig", {})
            expected_generation = int(committed.get("Generation", 0)) + 1
            committed["Generation"] = expected_generation
            committed["SelfAssemblyUUID"] = "new-cluster-uuid"
            rec["CommittedStorageConfig"] = committed
            with open(json_path, 'w') as f:
                json.dump(rec, f)

            with open(yaml_path, 'r') as f:
                y = yaml.safe_load(f)
            if not isinstance(y, dict):
                y = {}
            meta = y.setdefault('metadata', {})
            version_before = int(meta.get('version', 0))
            meta['version'] = version_before + 1
            meta['cluster'] = 'new-cluster'
            with open(yaml_path_mod, 'w') as f:
                yaml.safe_dump(y, f)

            num_written = 0
            for pdisk_path in self.node_to_pdisk_path.values():
                run_cli(["admin", "blobstorage", "disk", "metadata", "write", pdisk_path,
                         "--from-json", json_path,
                         "--committed-yaml", yaml_path_mod,
                         "--clear-proposed",
                         "--validate-config"])
                num_written += 1
                if num_written == 6:
                    break

            for n in self.cluster.nodes.values():
                n.start()
            time.sleep(10)

            self.check_all_nodes(lambda body: json.loads(body).get("configs", {}).get("effective", {}).get("generation") == expected_generation)

    def test_validate_fails_on_invalid_committed(self):
        for n in self.cluster.nodes.values():
            n.stop()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                json_path = os.path.join(tmp, "meta_invalid.json")
                rec = {
                    "CommittedStorageConfig": {
                        "AllNodes": [
                            {"NodeId": 1, "Host": "localhost", "Port": 70000}
                        ]
                    }
                }
                with open(json_path, 'w') as f:
                    json.dump(rec, f)

                pdisk_path_n1 = self.node_to_pdisk_path[self.cluster.nodes[1].node_id]
                res = run_cli([
                    "admin", "blobstorage", "disk", "metadata", "write", pdisk_path_n1,
                    "--from-json", json_path,
                    "--validate-config",
                ], allow_nonzero=True)
                assert_that(res.returncode != 0)
                assert_that(("validation failed" in res.stdout) or ("validation failed" in res.stderr))
                self.check_clean_metadata(pdisk_path_n1)
        finally:
            for n in self.cluster.nodes.values():
                n.start()

    def test_write_requires_xor_of_sources(self):
        pdisk_path_n1 = self.node_to_pdisk_path[self.cluster.nodes[1].node_id]
        res = run_cli([
            "admin", "blobstorage", "disk", "metadata", "write", pdisk_path_n1,
            "--from-json", "/nonexistent.json",
            "--from-proto", "/nonexistent.pbtxt",
        ], allow_nonzero=True)
        assert_that(res.returncode != 0)
        assert_that("Specify exactly one of --from-proto or --from-json" in (res.stdout + res.stderr))

    def test_auto_prev_flag(self):
        with tempfile.TemporaryDirectory() as tmp:
            yaml_path = os.path.join(tmp, "committed.yaml")
            yaml_path_mod = os.path.join(tmp, "committed_mod.yaml")
            json_path = os.path.join(tmp, "meta.json")

            for n in self.cluster.nodes.values():
                n.stop()

            pdisk_path_n1 = self.node_to_pdisk_path[self.cluster.nodes[1].node_id]

            res = run_cli(["admin", "blobstorage", "disk", "metadata", "read", pdisk_path_n1,
                           "--committed-yaml", yaml_path, "--json"])
            rec = json.loads(res.stdout)

            old_committed = rec["CommittedStorageConfig"]

            with open(json_path, 'w') as f:
                json.dump(rec, f)
            with open(yaml_path, 'r') as f:
                y = yaml.safe_load(f)
            if not isinstance(y, dict):
                y = {}
            meta = y.get('metadata') or {}
            version_before = int(meta.get('version') or 0)
            meta['version'] = version_before + 1
            meta['cluster'] = 'auto-prev-cluster'
            y['metadata'] = meta
            with open(yaml_path_mod, 'w') as f:
                yaml.safe_dump(y, f)

            run_cli(["admin", "blobstorage", "disk", "metadata", "write", pdisk_path_n1,
                     "--from-json", json_path,
                     "--committed-yaml", yaml_path_mod,
                     "--auto-prev",
                     "--clear-proposed",
                     "--validate-config"])

            res_after = run_cli(["admin", "blobstorage", "disk", "metadata", "read", pdisk_path_n1,
                                 "--json"])
            rec_after = json.loads(res_after.stdout)

            new_committed = rec_after.get("CommittedStorageConfig", {})
            assert_that(new_committed.get("PrevConfig") == {
                "Generation": old_committed["Generation"],
                "Fingerprint": old_committed["Fingerprint"],
                "AllNodes": old_committed["AllNodes"],
            })
            for n in self.cluster.nodes.values():
                n.start()
