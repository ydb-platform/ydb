import pytest
import ydb

from ydb.tests.fq.streaming_common.common import Kikimr, get_ydb_config, set_test_env
from ydb.tests.library.logbroker_federation import LogbrokerFederation


@pytest.fixture(scope="module")
def logbroker_federation(request):
    cluster_names = getattr(request, "param", ("cluster_a", "cluster_b", "cluster_c"))
    cluster_count = len(cluster_names)
    scenarios = {f"stop_cluster_{cluster_count}_{mode}": 4 for mode in ("unbalanced", "balanced")}
    if cluster_count == 3:
        scenarios["sledge_hammer"] = 4
        scenarios["different_partition_counts"] = 2
        scenarios.update({f"partition_watermarks_{cluster}": 2 for cluster in cluster_names})
    directions = ("input", "output")

    federation = LogbrokerFederation(
        ydb_cluster_names=cluster_names,
        MockFederationDiscovery=True,
        preinstalled_accounts=(),
        max_topics_per_account=max(10, len(scenarios) * len(directions)),
    )
    try:
        federation.start()
        # Create every scenario's topics while all clusters are healthy. After a stop,
        # CM may need a reconciliation cycle before provisioning another topic.
        with ydb.Driver(endpoint=f"grpc://{federation.cm_endpoint}", database="/logbroker-federation/admin") as driver:
            driver.wait(timeout=10, fail_fast=True)
            for query_name, partitions_count in scenarios.items():
                for direction in directions:
                    driver.topic_client.create_topic(
                        f"{query_name}-{direction}",
                        min_active_partitions=partitions_count,
                        consumers=["/logbroker-federation/admin/consumer"],
                    )
        yield federation
    finally:
        federation.stop()


@pytest.fixture(scope="module")
def kikimr(request):
    set_test_env(request)
    retry_max_time_ms = getattr(request, "param", {}).get("pq_read_actor_retry_policy_max_time_ms")
    with pytest.MonkeyPatch.context() as monkeypatch:
        if retry_max_time_ms is not None:
            monkeypatch.setenv("YDB_TEST_PQ_READ_ACTOR_RETRY_POLICY_MAX_TIME_MS", retry_max_time_ms)
        cluster = Kikimr(get_ydb_config(request))
        try:
            yield cluster
        finally:
            cluster.stop()
