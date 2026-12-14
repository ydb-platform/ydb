import time
import pytest
import requests
import datetime

import yatest.common

import yt.yson as yson

from library.python.port_manager import PortManager


def start_example_process(extra_args=[]):
    port_manager = PortManager()
    port = port_manager.get_port()

    cmd = [
        yatest.common.binary_path("yt/yt/library/profiling/example/profiling-example"),
        str(port),
        "--fast",
    ] + extra_args

    process = yatest.common.execute(cmd, wait=False, env={"YT_LOG_LEVEL": "DEBUG"})

    # The binary starts serving HTTP before the exporter collects any sensors; wait until
    # the sensor window is filled and the exporter is fully functional.
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            status = requests.get(f"http://localhost:{port}/solomon/status", timeout=1).json()
            if len(status["window"]) > 5:
                return process, port_manager, port
        except requests.RequestException:
            pass
        assert process.running
        time.sleep(0.5)

    process.kill()
    port_manager.release()
    raise RuntimeError("profiling-example process did not start serving /solomon")


@pytest.fixture(scope="session")
def test_url():
    process, port_manager, port = start_example_process()
    yield f"http://localhost:{port}"
    stop_process(process, port_manager)


@pytest.fixture(scope="module")
def dynamic_config_setup(tmp_path_factory):
    path = tmp_path_factory.mktemp("dynamic_config") / "config.yson"
    with open(path, "w") as f:
        f.write("{}")

    process, port_manager, port = start_example_process(["--dynamic-config", str(path)])
    yield f"http://localhost:{port}", str(path)
    stop_process(process, port_manager)


def wait_for(predicate, timeout=20, message="condition was not met in time"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.5)
    raise AssertionError(message)


def update_dynamic_config(path, config):
    with open(path, "w") as f:
        f.write(yson.dumps(config, yson_format="text").decode("utf-8"))


def stop_process(process, port_manager):
    if process.running:
        process.kill()
    port_manager.release()


def check_ok(url, headers={}):
    req = requests.get(url, headers=headers)
    req.raise_for_status()


def test_debug(test_url):
    check_ok(test_url + "/solomon/")
    check_ok(test_url + "/solomon/tags")
    check_ok(test_url + "/solomon/sensors")
    check_ok(test_url + "/solomon/status")

    status = requests.get(test_url + "/solomon/status").json()
    assert "yt/my_loop/invalid" in status["sensor_errors"]
    assert len(status["window"]) > 5


@pytest.mark.parametrize('format', ["application/json", "application/x-spack"])
def test_get_last(test_url, format):
    check_ok(test_url + "/solomon/all", headers={"Accept": format})
    check_ok(test_url + "/solomon/shard/internal", headers={"Accept": format})
    check_ok(test_url + "/solomon/shard/default", headers={"Accept": format})


def format_now(delta=None, grid=2):
    d = datetime.datetime.utcnow()
    if d.second % grid != 0:
        d -= datetime.timedelta(seconds=d.second % grid)

    if delta:
        d += delta

    # 2020-11-10T17:21:00.000000
    return d.strftime("%Y-%m-%dT%H:%M:%S")


@pytest.mark.parametrize('format', ["application/json", "application/x-spack"])
def test_timestamp_args(test_url, format):
    now = format_now()
    check_ok(test_url + f"/solomon/all?now={now}&period=10s", headers={"Accept": format})

    # test reply cache
    for i in range(10):
        check_ok(test_url + f"/solomon/all?now={now}&period=6s", headers={"Accept": format})


@pytest.mark.parametrize('format', ["application/json", "application/x-spack"])
def test_timestamp_grid(test_url, format):
    now = format_now()

    check_ok(test_url + f"/solomon/all?now={now}&period=10s", headers={"Accept": format, "X-Solomon-GridSec": "2"})
    check_ok(test_url + f"/solomon/all?now={now}&period=10s", headers={"Accept": format, "X-Solomon-GridSec": "10"})


def check_not_ok(url, headers={}):
    req = requests.get(url, headers=headers)
    assert req.status_code != 200


def test_invalid(test_url):
    now = format_now()
    unaligned_now = format_now(datetime.timedelta(seconds=1))
    future = format_now(datetime.timedelta(hours=6))
    past = format_now(datetime.timedelta(hours=-6))

    check_not_ok(test_url + f"/solomon/all?now={now}")
    check_not_ok(test_url + f"/solomon/all?now={unaligned_now}")
    check_not_ok(test_url + f"/solomon/all?now={now}&period=180s")
    check_not_ok(test_url + f"/solomon/all?now={past}&period=10s")
    check_not_ok(test_url + f"/solomon/all?now={future}&period=10s")

    check_not_ok(test_url + f"/solomon/all?now={now}&period=0s")
    check_not_ok(test_url + f"/solomon/all?now={now}&period=3s")
    check_not_ok(test_url + f"/solomon/all?now={now}&period=10s", headers={"X-Solomon-GridSec": "3"})
    check_not_ok(test_url + f"/solomon/all?now={now}&period=10s", headers={"X-Solomon-GridSec": "20"})
    check_not_ok(test_url + f"/solomon/all?now={now}&period=10s", headers={"X-Solomon-GridSec": "0"})


def get_sensor_names(url, endpoint, format="application/json"):
    req = requests.get(f"{url}/solomon/{endpoint}", headers={"Accept": format, "Connection": "close"})
    req.raise_for_status()
    data = req.json()
    return {sensor["labels"]["sensor"] for sensor in data.get("sensors", [])}


def normalize_rule(rule):
    # The status endpoint serializes the struct with defaults filled, so the empty
    # counterpart prefix list is always present.
    return {
        "allow_prefixes": rule.get("allow_prefixes", []),
        "deny_prefixes": rule.get("deny_prefixes", []),
    }


def get_allow_deny_rules(url):
    return requests.get(url + "/solomon/status").json()["metrics_allow_deny_rules"]


EMPTY_RULE = {"allow_prefixes": [], "deny_prefixes": []}
EMPTY_DYNAMIC_CONFIG = {"metrics_allow_deny_rules": {"global": EMPTY_RULE, "shards": {}}}


def wait_allow_deny_rules_applied(url, expected):
    """Wait until the exporter reports the expected rules as applied via /solomon/status."""
    expected_with_defaults = EMPTY_DYNAMIC_CONFIG["metrics_allow_deny_rules"]
    if expected is not None:
        expected_with_defaults = {
            "shards": {name: normalize_rule(rule) for name, rule in expected.get("shards", {}).items()},
        }
        if (global_rule := expected.get("global")) is not None:
            expected_with_defaults["global"] = normalize_rule(global_rule)

    wait_for(
        lambda: get_allow_deny_rules(url) == (expected_with_defaults or None),
        message=f"allow/deny rules were not applied: {expected_with_defaults} vs {get_allow_deny_rules(url)}")


def test_dynamic_config_allow_deny_rules(dynamic_config_setup):
    url, config_path = dynamic_config_setup

    # Another test using the same process may have reconfigured it; start from a clean slate.
    update_dynamic_config(config_path, EMPTY_DYNAMIC_CONFIG)
    wait_allow_deny_rules_applied(url, None)
    assert "yt.my_loop.iteration_count.rate" in get_sensor_names(url, endpoint="all")

    # Deny my_loop metrics on the "default" shard. Shard-specific rules only apply to that
    # shard's endpoint; /solomon/all is affected only by the "global" rule.
    dynamic_config = {"metrics_allow_deny_rules": {
        "global": EMPTY_RULE,
        "shards": {"default": {"deny_prefixes": ["yt/my_loop"]}},
    }}
    update_dynamic_config(config_path, dynamic_config)
    wait_allow_deny_rules_applied(url, dynamic_config["metrics_allow_deny_rules"])
    assert "yt.my_loop.iteration_count.rate" not in get_sensor_names(url, endpoint="shard/default")
    assert "yt.my_loop.iteration_count.rate" in get_sensor_names(url, endpoint="all")

    # Replace the shard-specific rule with a global deny rule.
    dynamic_config = {"metrics_allow_deny_rules": {
        "global": {"deny_prefixes": ["yt/my_loop"]}},
        "shards": {},
    }
    update_dynamic_config(config_path, dynamic_config)
    wait_allow_deny_rules_applied(url, dynamic_config["metrics_allow_deny_rules"])
    assert "yt.my_loop.iteration_count.rate" not in get_sensor_names(url, endpoint="all")
    assert "yt.my_loop.iteration_count.rate" not in get_sensor_names(url, endpoint="shard/default")

    # Allow rules are allowlists: only sensors with matching prefixes are exported.
    dynamic_config = {"metrics_allow_deny_rules": {
        "global": {"allow_prefixes": ["yt/solomon"]},
        "shards": {},
    }}
    update_dynamic_config(config_path, dynamic_config)
    wait_allow_deny_rules_applied(url, dynamic_config["metrics_allow_deny_rules"])

    def only_solomon_metrics_exported():
        # "yt/solomon" is a prefix: it also keeps the "yt/solomon_registry/*" self-metrics.
        names = get_sensor_names(url, endpoint="all")
        return len(names) > 0 and all(name.startswith("yt.solomon") for name in names)

    wait_for(only_solomon_metrics_exported, timeout=40, message="allow rule was not applied")

    # Reset the config and make sure the metric is exported again.
    update_dynamic_config(config_path, {})
    wait_allow_deny_rules_applied(url, None)
    assert "yt.my_loop.iteration_count.rate" in get_sensor_names(url, endpoint="all")


def test_dynamic_config_window_size(dynamic_config_setup):
    url, config_path = dynamic_config_setup

    # Another test using the same process may have reconfigured it; start from a clean slate.
    update_dynamic_config(config_path, EMPTY_DYNAMIC_CONFIG)
    wait_allow_deny_rules_applied(url, None)

    def window_size():
        return len(requests.get(url + "/solomon/status").json()["window"])

    wait_for(lambda: window_size() > 4, message="window did not fill in time")

    update_dynamic_config(config_path, {"window_size": 3})
    wait_for(lambda: window_size() == 3, timeout=40, message="window was not shrunk")

    update_dynamic_config(config_path, EMPTY_DYNAMIC_CONFIG)
    wait_for(lambda: window_size() > 4, message="window did not grow back")
