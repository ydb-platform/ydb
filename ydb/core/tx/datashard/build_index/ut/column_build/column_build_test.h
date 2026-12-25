#pragma once

#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/tx/datashard/ut_common/upload_test_table.h>

namespace NKikimr::NDataShard::NTest {

class TColumnBuildTest : public TUploadTestTable {
public:
    static constexpr ui64 BuildId = 42;

    explicit TColumnBuildTest(ui32 shardCount = 1)
        : TColumnBuildTest(TShardedTableOptions().Shards(shardCount), {}, {}, BuildId)
    {}

    explicit TColumnBuildTest(const TShardedTableOptions& options,
        const NKikimrSchemeOp::TDefaultExpressionColumnDescription& expression = {},
        const NKikimrConfig::TFeatureFlags& featureFlags = {},
        ui64 uploadTarget = 0, bool preassignGeneratedBuildId = true)
        : TUploadTestTable(options, [&expression, uploadTarget, preassignGeneratedBuildId](auto& value) {
            value.SetIsBuildInProgress(true);
            if (expression.GetStored()) {
                *value.MutableDefaultFromExpression() = expression;
                if (preassignGeneratedBuildId) {
                    value.SetBuildIndexId(BuildId);
                }
            } else if (uploadTarget) {
                value.SetBuildIndexId(uploadTarget);
            }
        }, featureFlags)
    {}

    void PublishColumnForReads() {
        auto& shard = FirstShard();
        const auto& active = *shard.GetUserTables().at(TableId.PathId.LocalPathId);
        const auto& columnInfo = active.Columns.at(ValueColumn);
        UNIT_ASSERT(columnInfo.IsBuildInProgress);

        NKikimrSchemeOp::TTableDescription schema;
        active.GetSchema(schema);
        auto ready = MakeIntrusive<NDataShard::TUserTable>(active, schema);
        if (columnInfo.BuildIndexId) {
            UNIT_ASSERT(ready->PublishGeneratedColumn(ValueColumn, BuildId));
        } else {
            UNIT_ASSERT(ready->FinishColumnBuilding());
        }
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
