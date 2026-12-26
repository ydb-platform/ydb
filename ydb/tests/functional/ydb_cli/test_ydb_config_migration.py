# -*- coding: utf-8 -*-

from dataclasses import dataclass
import csv
import json

import pytest
import yaml
import yatest

from ydb.tests.functional.ydb_cli.ydb_cli_helpers import BaseCliTestWithDatabase, ydb_bin
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator


@dataclass
class CliResult:
    stdout: str
    stderr: str
    exit_code: int


def make_config(*, one_node_per_realm=False, geometry="rack", erasure="mirror-3-dc",
                shape=(3, 3, 1), fail_domain_type=None, self_management_enabled=False,
                storage_pools=True):
    rings, fail_domains, vdisks = shape
    nodes_per_realm = fail_domains * vdisks
    node_count = rings if one_node_per_realm else rings * nodes_per_realm

    hosts = []
    for node_id in range(1, node_count + 1):
        data_center = node_id if one_node_per_realm else (node_id - 1) // nodes_per_realm + 1
        hosts.append({
            "node_id": node_id,
            "location": {
                "data_center": f"dc-{data_center}",
                "rack": f"rack-{node_id}",
            },
        })

    pool_config = {
        "erasure_species": erasure,
        "kind": "ssd",
    }
    if geometry is not None:
        pool_config["geometry"] = {
            "realm_level_begin": 10,
            "realm_level_end": 20,
            "domain_level_begin": 10,
            "domain_level_end": 256 if geometry == "disk" else 40,
        }

    group_rings = []
    for realm in range(rings):
        group_fail_domains = []
        for domain in range(fail_domains):
            vdisk_locations = []
            for vdisk in range(vdisks):
                node_id = (realm + 1 if one_node_per_realm
                           else realm * nodes_per_realm + domain * vdisks + vdisk + 1)
                pdisk_id = domain * vdisks + vdisk + 1 if one_node_per_realm else 1
                vdisk_locations.append({
                    "node_id": node_id,
                    "pdisk_id": pdisk_id,
                })
            group_fail_domains.append({"vdisk_locations": vdisk_locations})
        group_rings.append({"fail_domains": group_fail_domains})

    config = {
        "feature_flags": {"switch_to_config_v2": True},
        "hosts": hosts,
        "self_management_config": {"enabled": self_management_enabled},
        "blob_storage_config": {
            "service_set": {
                "groups": [{
                    "erasure_species": erasure,
                    "rings": group_rings,
                }],
            },
        },
    }
    if storage_pools:
        config["domains_config"] = {
            "domain": [{
                "storage_pool_types": [{"pool_config": pool_config}],
            }],
        }
    else:
        config["erasure"] = erasure
        config["default_disk_type"] = "SSD"
    if fail_domain_type is not None:
        config["fail_domain_type"] = fail_domain_type
    return {"config": config}


def run_migration_toggle(tmp_path, config, command, *options):
    input_path = tmp_path / "config.yaml"
    input_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    execution = yatest.common.execute(
        [
            ydb_bin(),
            "admin", "cluster", "config", "migration", command,
            "--input", str(input_path),
            *options,
        ],
        check_exit_code=False,
    )
    return CliResult(
        stdout=execution.std_out.decode("utf-8") if execution.std_out else "",
        stderr=execution.std_err.decode("utf-8") if execution.std_err else "",
        exit_code=execution.exit_code,
    )


def run_toggle_self_management(tmp_path, config, *options):
    return run_migration_toggle(tmp_path, config, "toggle-self-management", *options)


def output_config(result):
    return yaml.safe_load(result.stdout)["config"]


@pytest.mark.parametrize("command", ["toggle-config-v2-feature-flag", "toggle-self-management"])
def test_config_service_required_before_migration(tmp_path, command):
    config = make_config()
    config["config"]["grpc_config"] = {
        "port": 2135,
        "services": ["cms"],
        "services_enabled": ["monitoring"],
        "services_disabled": ["config", "topic"],
    }
    rejected = run_migration_toggle(tmp_path, config, command, "--enable")
    assert rejected.exit_code != 0
    assert "requires the 'config' gRPC service" in rejected.stderr
    assert not rejected.stdout

    config["config"]["grpc_config"]["services_enabled"].append("config")
    config["config"]["grpc_config"]["services_disabled"].remove("config")
    accepted = run_migration_toggle(tmp_path, config, command, "--enable")
    assert accepted.exit_code == 0, accepted.stderr
    assert output_config(accepted)["grpc_config"] == config["config"]["grpc_config"]


def test_three_node_mirror_requires_explicit_layout(tmp_path):
    config = make_config(one_node_per_realm=True, geometry="disk")

    rejected = run_toggle_self_management(tmp_path, config, "--enable")
    assert rejected.exit_code != 0
    assert "Rerun with --mirror-3-dc-3-nodes" in rejected.stderr


@pytest.mark.parametrize(
    "config",
    [
        make_config(one_node_per_realm=True, geometry="disk"),
        make_config(one_node_per_realm=True, storage_pools=False),
    ],
    ids=["explicit-pool", "generated-pool"],
)
def test_three_node_mirror_accepts_explicit_layout(tmp_path, config):
    accepted = run_toggle_self_management(tmp_path, config, "--enable", "--mirror-3-dc-3-nodes")

    assert accepted.exit_code == 0, accepted.stderr
    accepted_config = output_config(accepted)
    assert accepted_config["self_management_config"]["enabled"] is True
    assert accepted_config["fail_domain_type"] == "disk"


def test_three_node_mirror_without_geometry_requires_manual_decision(tmp_path):
    config = make_config(one_node_per_realm=True, geometry=None)

    rejected = run_toggle_self_management(tmp_path, config, "--enable")
    assert rejected.exit_code != 0
    assert "cannot be migrated automatically" in rejected.stderr

    forced = run_toggle_self_management(tmp_path, config, "--enable", "--force")
    assert forced.exit_code == 0, forced.stderr
    assert "WARNING: enabling self-management although the static-group layout" in forced.stderr
    forced_config = output_config(forced)
    assert forced_config["self_management_config"]["enabled"] is True
    assert "fail_domain_type" not in forced_config

    wrong_explicit_layout = run_toggle_self_management(
        tmp_path,
        config,
        "--enable",
        "--mirror-3-dc-3-nodes",
    )
    assert wrong_explicit_layout.exit_code != 0
    assert "requires a consistent mirror-3-dc (3 nodes) layout" in wrong_explicit_layout.stderr


@pytest.mark.parametrize(
    ("config", "error", "warning"),
    [
        (
            make_config(geometry=None, fail_domain_type="disk"),
            "Configuration uses mirror-3-dc (9 nodes)",
            "configuration uses mirror-3-dc (9 nodes)",
        ),
        (
            make_config(geometry=None, erasure="block-4-2", shape=(1, 8, 1), fail_domain_type="disk"),
            "Configuration uses block-4-2",
            "configuration uses block-4-2",
        ),
    ],
    ids=["mirror-3-dc-9-nodes", "block-4-2"],
)
def test_conflicting_fail_domain_type_requires_force(tmp_path, config, error, warning):
    rejected = run_toggle_self_management(tmp_path, config, "--enable")
    assert rejected.exit_code != 0
    assert error in rejected.stderr

    forced = run_toggle_self_management(tmp_path, config, "--enable", "--force")
    assert forced.exit_code == 0, forced.stderr
    assert "WARNING: enabling self-management with fail_domain_type: disk" in forced.stderr
    assert warning in forced.stderr
    assert output_config(forced)["self_management_config"]["enabled"] is True


@pytest.mark.parametrize(
    "config",
    [
        make_config(geometry=None),
        make_config(geometry=None, erasure="block-4-2", shape=(1, 8, 1)),
    ],
    ids=["mirror-3-dc-9-nodes", "block-4-2"],
)
def test_supported_layout_enables_without_override(tmp_path, config):
    result = run_toggle_self_management(tmp_path, config, "--enable")

    assert result.exit_code == 0, result.stderr
    assert "WARNING" not in result.stderr
    assert output_config(result)["self_management_config"]["enabled"] is True


@pytest.mark.parametrize("option", ["--force", "--mirror-3-dc-3-nodes"])
def test_static_group_options_cannot_be_used_when_disabling(tmp_path, option):
    config = make_config(self_management_enabled=True)
    result = run_toggle_self_management(tmp_path, config, "--disable", option)

    assert result.exit_code != 0
    assert "Static-group migration options can only be used with --enable" in result.stderr


def test_reenable_and_disable_do_not_require_layout_migration(tmp_path):
    config = make_config(one_node_per_realm=True, geometry=None, self_management_enabled=True)

    reenabled = run_toggle_self_management(tmp_path, config, "--enable")
    assert reenabled.exit_code == 0, reenabled.stderr
    assert output_config(reenabled)["self_management_config"]["enabled"] is True

    disabled = run_toggle_self_management(tmp_path, config, "--disable")
    assert disabled.exit_code == 0, disabled.stderr
    assert output_config(disabled)["self_management_config"]["enabled"] is False

    # Clean up the V2 candidate, keeping a rollback configuration with the original topology.
    output = tmp_path / "candidate.yaml"
    cleaned = run_migration_toggle(tmp_path, yaml.safe_load(reenabled.stdout), "cleanup-v2", "--output", str(output))
    assert cleaned.exit_code == 0, cleaned.stderr
    candidate = output.read_text(encoding="utf-8")
    settings = yaml.safe_load(candidate)["config"]
    assert "groups" not in settings["blob_storage_config"]["service_set"]
    assert settings["hosts"] == config["config"]["hosts"]

    rejected = run_migration_toggle(tmp_path, yaml.safe_load(disabled.stdout), "cleanup-v2", "--output", str(output))
    assert rejected.exit_code != 0
    assert "self_management_config.enabled: true" in rejected.stderr
    assert output.read_text(encoding="utf-8") == candidate


def test_merge_config_for_migration(tmp_path):
    static = tmp_path / "static.yaml"
    dynamic = tmp_path / "dynamic.yaml"
    merged = tmp_path / "merged.yaml"
    static_settings = {"nameservice_config": {"cluster_uuid": "static-cluster"}}
    static.write_text(yaml.safe_dump(static_settings), encoding="utf-8")
    dynamic_config = {
        "metadata": {"kind": "MainConfig", "cluster": "", "version": 7},
        "config": {"log_config": {"default_level": 4}, "nameservice_config": {"cluster_uuid": "old-cluster"}},
    }
    dynamic.write_text(yaml.safe_dump(dynamic_config), encoding="utf-8")
    merge = [
        ydb_bin(), "admin", "cluster", "config", "migration", "merge",
        "--static-config", str(static), "--dynamic-config", "-", "--output", str(merged),
    ]

    with dynamic.open("rb") as src:
        rejected = yatest.common.execute(merge, stdin=src, check_exit_code=False)
    assert rejected.exit_code == 1
    assert b"Resolve all conflict markers" in rejected.std_err
    conflict = merged.read_text(encoding="utf-8")
    assert f"<<<<<<< {static}" in conflict
    assert ">>>>>>> <stdin>" in conflict
    assert "cluster_uuid: static-cluster" in conflict
    assert "cluster_uuid: old-cluster" in conflict

    # Keep the on-disk cluster identity and carry over only the dynamic settings.
    del dynamic_config["config"]["nameservice_config"]
    dynamic.write_text(yaml.safe_dump(dynamic_config), encoding="utf-8")
    with dynamic.open("rb") as src:
        yatest.common.execute(merge, stdin=src)
    assert yaml.safe_load(merged.read_text(encoding="utf-8")) == {
        "metadata": dynamic_config["metadata"],
        "config": {**static_settings, **dynamic_config["config"]},
    }


class TestConfigRolloutPreview(BaseCliTestWithDatabase):
    def test_review_tenant_overrides(self, tmp_path):
        draft = tmp_path / "candidate.yaml"
        draft.write_text(
            """metadata:
  kind: MainConfig
  cluster: ""
  version: 0
config:
  log_config:
    default_level: 4
allowed_labels:
  tenant:
    type: string
selector_config:
- description: enable detailed logging for the canary tenant
  selector:
    tenant: /Root/canary
  config: !inherit
    log_config:
      default_level: 7
""",
            encoding="utf-8",
        )
        resolve = ["admin", "cluster", "config", "resolve", "--filename", str(draft)]

        # Save all the distinct configurations for review before applying a change.
        previews = tmp_path / "previews"
        self.execute_ydb_cli_command(resolve + ["--all", "--output-directory", str(previews)])
        documents = [yaml.safe_load(path.read_text()) for path in previews.glob("config_*.yaml")]
        assert sorted(doc["config"]["log_config"]["default_level"] for doc in documents) == [4, 7]
        canary = next(doc for doc in documents if doc["config"]["log_config"]["default_level"] == 7)
        assert {"tenant": {"type": "COMMON", "value": "/Root/canary"}} in canary["label_sets"]

        # Verify the target cluster's resolver agrees with the local preview.
        canary_args = resolve + ["--label", "tenant=/Root/canary"]
        local = yaml.safe_load(self.execute_ydb_cli_command(canary_args).stdout)
        remote = yaml.safe_load(self.execute_ydb_cli_command(canary_args + ["--remote-resolve"]).stdout)
        assert local == remote == {
            "label_sets": [{"tenant": {"type": "COMMON", "value": "/Root/canary"}}],
            "config": {"log_config": {"default_level": 7}},
        }

    def test_legacy_config_dry_run_keeps_active_config(self, tmp_path):
        execute = self.execute_ydb_cli_command
        cluster_config = ["admin", "cluster", "config"]
        legacy_config = ["admin", "config"]

        # Verify the cluster's configuration mode before preparing a V1 change.
        generated = yaml.safe_load(execute(cluster_config + ["generate"]).stdout)
        assert generated["metadata"] == {"kind": "MainConfig", "cluster": "", "version": 0}
        node = self.cluster.nodes[1]
        nameservice = node.read_node_config()["nameservice_config"]
        assert generated["config"]["nameservice_config"] == nameservice
        topology, = nameservice["node"]
        version = cluster_config + ["version", "--list-nodes"]
        report = [line.strip() for line in execute(version).stdout.splitlines()]
        assert "V1 nodes: 1" in report
        assert report[report.index("V1 node list:") + 1] == (
            f"- {topology['host']}:{topology['port']} (node_id: {topology['node_id']})"
        )
        versions = json.loads(execute(version + ["--format", "json"]).stdout)
        assert versions == {
            "v1_nodes_count": 1,
            "v1_nodes_list": [{
                "node_id": topology["node_id"], "hostname": topology["host"], "port": topology["port"],
            }],
            "v2_nodes_count": 0,
            "v2_nodes_list": [],
            "unknown_nodes_count": 0,
            "unknown_nodes_list": [],
        }
        listing = execute(version + ["--format", "csv"]).stdout.splitlines()
        assert list(csv.DictReader(listing)) == [{
            "config_version": "v1",
            "node_id": str(topology["node_id"]),
            "hostname": topology["host"],
            "port": str(topology["port"]),
        }]

        candidate = tmp_path / "config.yaml"
        overrides = {"yaml_config_enabled": True, "log_config": {"default_level": 4}}
        rollout = {
            "metadata": generated["metadata"], "config": overrides, "allowed_labels": {"tenant": {"type": "string"}},
        }
        candidate.write_text(yaml.safe_dump(rollout), encoding="utf-8")
        execute(legacy_config + ["replace", "--filename", str(candidate), "--force"])

        saved = tmp_path / "saved"
        execute(legacy_config + ["fetch", "--output-directory", str(saved)])
        active = yaml.safe_load((saved / "dynconfig.yaml").read_text(encoding="utf-8"))
        assert active["metadata"]["kind"] == "MainConfig"
        assert active["config"] == overrides

        candidate.write_text(yaml.safe_dump({
            "metadata": active["metadata"],
            "config": {**overrides, "log_config": {"default_level": 6}},
        }), encoding="utf-8")
        with candidate.open("rb") as src:
            execute(legacy_config + ["replace", "--filename", "-", "--dry-run"], stdin=src)

        assert yaml.safe_load(execute(legacy_config + ["fetch"]).stdout) == active
        assert yaml.safe_load(execute(legacy_config + ["fetch", "--strip-metadata"]).stdout) == {
            "config": overrides, "allowed_labels": rollout["allowed_labels"],
        }

        # Turn on additional logging temporarily and compare the exported settings with the live resolver.
        volatile = ["-y", "admin", "volatile-config"]
        selector = {"description": "debug the canary tenant", "selector": {"tenant": "/Root/canary"},
                    "config": {"log_config": {"default_level": 7}}}
        overlay = {"metadata": {**active["metadata"], "kind": "VolatileConfig", "id": 1}, "selector_config": [selector]}
        candidate.write_text(yaml.safe_dump(overlay), encoding="utf-8")
        execute(volatile + ["add", "--filename", str(candidate)])
        execute(volatile + ["fetch", "--all", "--output-directory", str(saved)])
        backup, = saved.glob("volatile_*.yaml")
        assert yaml.safe_load(backup.read_text()) == overlay
        resolve = cluster_config + ["resolve", "--label", "tenant=/Root/canary"]
        local = yaml.safe_load(execute(resolve + ["--directory", str(saved)]).stdout)
        live = yaml.safe_load(execute(resolve + ["--from-cluster", "--remote-resolve"]).stdout)
        assert local == live
        assert live["config"]["log_config"]["default_level"] == 7

        # Check the scope of the temporary change, including nodes outside the canary tenant.
        review = tmp_path / "live"
        execute(cluster_config + [
            "resolve", "--from-cluster", "--remote-resolve", "--all", "--output-directory", str(review),
        ])
        previews = [yaml.safe_load(path.read_text()) for path in review.glob("config_*.yaml")]
        default, canary = sorted(previews, key=lambda doc: doc["config"]["log_config"]["default_level"])
        assert canary == live
        assert default["config"] == overrides
        assert {"tenant": {"type": "NOT_SET"}} in default["label_sets"]

        # Preview a rollback from the snapshot before touching the live configuration.
        rollback = yaml.safe_load(execute(resolve + ["--directory", str(saved), "--skip-volatile"]).stdout)
        assert rollback == {"label_sets": live["label_sets"], "config": overrides}
        rejected = execute(volatile + ["drop", "--filename", str(saved / "dynconfig.yaml")], check_exit_code=False)
        assert rejected.exit_code != 0
        assert "is not volatile config" in rejected.stderr
        assert yaml.safe_load(execute(volatile + ["fetch", "--id", "1", "--strip-metadata"]).stdout) == {
            "selector_config": [selector],
        }
        execute(volatile + ["drop", "--directory", str(saved)])
        assert not execute(volatile + ["fetch", "--id", "1"]).stdout
        restored = yaml.safe_load(execute(resolve + ["--from-cluster"]).stdout)
        assert restored == rollback
        assert restored["config"]["log_config"] == overrides["log_config"]


def test_node_config_init_preserves_split_config(tmp_path):
    main = tmp_path / "config.yaml"
    storage = tmp_path / "storage.yaml"
    candidate = tmp_path / "candidate.yaml"
    main.write_text("config: {}")
    storage.write_text("config: {domain_name: StorageRoot}")
    candidate.write_text("config: {domain_name: NewRoot}")
    rejected = yatest.common.execute(
        [ydb_bin(), "-y", "admin", "node", "config", "init", "--config-dir", str(tmp_path),
         "--from-config", str(candidate)],
        check_exit_code=False,
    )
    assert rejected.exit_code != 0
    assert b"storage.yaml" in rejected.std_err
    assert main.read_text() == "config: {}"
    assert storage.read_text() == "config: {domain_name: StorageRoot}"


class TestNodeConfigBootstrap(BaseCliTestWithDatabase):
    @classmethod
    def get_cluster_configurator(cls):
        return KikimrConfigGenerator(nodes=1, use_self_management=True, use_config_store=True, simple_config=True)

    def test_prepare_config_for_replacement_node(self, tmp_path):
        execute = self.execute_ydb_cli_command
        # Confirm that the existing node is running in self-managed mode before preparing its replacement.
        summary = execute(["admin", "cluster", "config", "version", "--format", "csv"]).stdout.splitlines()
        assert {row["config_version"]: int(row["nodes_count"]) for row in csv.DictReader(summary)} == {
            "v1": 0, "v2": 1, "unknown": 0,
        }
        fetch = ["-y", "admin", "storage", "fetch"]
        original = yaml.safe_load(execute(fetch).stdout)
        config = yaml.safe_load(execute(["admin", "cluster", "config", "fetch"]).stdout)
        assert config["config"] == original["config"]
        current_level = original["config"].get("log_config", {}).get("default_level")
        config["config"].setdefault("log_config", {})["default_level"] = 4 if current_level != 4 else 5
        candidate = tmp_path / "candidate.yaml"
        candidate.write_text(yaml.safe_dump(config, sort_keys=False))
        execute(["-y", "admin", "storage", "replace", "--filename", str(candidate)])
        published = yaml.safe_load(execute(fetch).stdout)
        assert published["config"] == config["config"]
        assert published["metadata"]["version"] == original["metadata"]["version"] + 1

        directory = tmp_path / "new-node"
        bootstrap = ["-y", "admin", "node", "config", "init", "--config-dir", str(directory)]
        execute(bootstrap + ["--seed-node", f"localhost:{self.grpc_port()}"])
        installed = directory / "config.yaml"
        assert yaml.safe_load(installed.read_text())["config"] == published["config"]
        assert installed.stat().st_mode & 0o777 == 0o444

        # A replacement can also be prepared offline from the operator's saved config.
        execute(bootstrap + ["--from-config", str(candidate)])
        assert installed.read_bytes() == candidate.read_bytes()
