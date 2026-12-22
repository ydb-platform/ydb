#pragma once

#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

namespace NKikimr::NKqp {

inline TKikimrSettings StreamLookupSettings(bool streamLookup, bool newRbo = true) {
    TKikimrSettings settings;
    settings.SetWithSampleTables(false);
    auto* config = settings.AppConfig.MutableTableServiceConfig();
    config->SetEnableKqpDataQueryStreamIdxLookupJoin(streamLookup);
    config->SetEnableNewRBO(newRbo);
    DisableRowTableDmlFallbacks(*config);
    config->SetEnableFallbackOnMultipleStatements(false);
    if (newRbo) {
        config->SetDefaultCostBasedOptimizationLevel(0);
    }
    return settings;
}

// Keep the sample tables' key types and partitioning without loading unrelated data.
inline void CreateStreamLookupTables(NYdb::NTable::TSession& session) {
    AssertSuccessResult(session.ExecuteSchemeQuery(R"(
        CREATE TABLE TwoShard (Key Uint32, Value1 String, Value2 Int32, PRIMARY KEY (Key))
            WITH (UNIFORM_PARTITIONS = 2);
        CREATE TABLE KeyValue (Key Uint64, Value String, PRIMARY KEY (Key));
    )").GetValueSync());

    AssertSuccessResult(session.ExecuteDataQuery(R"(
        REPLACE INTO TwoShard (Key, Value1, Value2) VALUES
            (1u, "One", -1), (2u, "Two", 0), (3u, "Three", 1),
            (4000000001u, "BigOne", -1), (4000000002u, "BigTwo", 0), (4000000003u, "BigThree", 1);
        REPLACE INTO KeyValue (Key, Value) VALUES (1ul, "One"), (2ul, "Two");
    )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync());
}

} // namespace NKikimr::NKqp
