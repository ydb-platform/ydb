import pytest

from ydb.tests.library.stress.fixtures import StressFixture


class SimpleQueueFixture(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self, base_setup, request):
        yield from self.setup_cluster(
            extra_feature_flags=[
                "enable_add_colums_with_defaults",
                "enable_table_cache_modes",
                "enable_set_drop_default_value",
                "enable_forced_compactions",
            ],
            table_service_config={
                "allow_olap_data_query": True,
                "enable_batch_updates": True,
            },
            **getattr(request, "param", {}),
        )
