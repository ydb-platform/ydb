# Every write goes through a coordinator PBuffer. File-backed PDisks, as in F2.
from ydb.tests.functional.nbs.lib.fixtures.cluster import nbs_cluster_indirect_write as nbs_cluster  # noqa: F401

pytest_plugins = ['ydb.tests.functional.nbs.lib.fixtures.pytest_timeout_conf']
