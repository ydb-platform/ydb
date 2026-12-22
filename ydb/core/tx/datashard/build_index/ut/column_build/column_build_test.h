#pragma once

#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/tx/datashard/ut_common/upload_test_table.h>

namespace NKikimr::NDataShard::NTest {

class TColumnBuildTest : public TUploadTestTable {
public:
    static constexpr ui64 BuildId = 42;

    explicit TColumnBuildTest(ui32 shardCount = 1)
        : TColumnBuildTest(TShardedTableOptions().Shards(shardCount))
    {}

    explicit TColumnBuildTest(const TShardedTableOptions& options,
        const NKikimrSchemeOp::TDefaultExpressionColumnDescription& expression = {},
        const NKikimrConfig::TFeatureFlags& featureFlags = {})
        : TUploadTestTable(options, [&expression](auto& value) {
            value.SetIsBuildInProgress(true);
            value.SetBuildIndexId(BuildId);
            if (expression.GetStored()) {
                *value.MutableDefaultFromExpression() = expression;
            }
        }, featureFlags)
    {}

    void PublishColumnForReads() {
        auto& shard = FirstShard();
        const auto& active = *shard.GetUserTables().at(TableId.PathId.LocalPathId);
        UNIT_ASSERT(active.Columns.at(ValueColumn).MatchesActiveBuild(BuildId));

        NKikimrSchemeOp::TTableDescription schema;
        active.GetSchema(schema);
        auto ready = MakeIntrusive<NDataShard::TUserTable>(active, schema);
        UNIT_ASSERT(ready->FinishOwnedColumnBuilding(ValueColumn, BuildId, TUserTable::EColumnBuildOutcome::Apply));
        UNIT_ASSERT(!ready->Columns.at(ValueColumn).IsBuildInProgress);
        UNIT_ASSERT_VALUES_EQUAL(ready->Columns.at(ValueColumn).BuildIndexId, 0u);

        ready->GetSchema(schema);
        const auto* column = FindIfPtr(schema.GetColumns(), [](const auto& column) { return column.GetId() == ValueColumn; });
        UNIT_ASSERT(column);
        UNIT_ASSERT(!column->GetIsBuildInProgress());
        UNIT_ASSERT(!column->HasBuildIndexId());
        shard.SetUserTable(TableId.PathId, std::move(ready));
    }
};

} // namespace NKikimr::NDataShard::NTest
