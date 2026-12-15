#include <ydb/core/kqp/host/kqp_native_metadata.h>
#include <ydb/core/kqp/host/new_parser/kqp_new_parser.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {
namespace {

void InitTable(NYql::TKikimrTableDescription& table, NYql::TExprContext& ctx, NYql::EKikimrTableKind kind,
    bool systemColumns = false)
{
    table.Metadata = MakeIntrusive<NYql::TKikimrTableMetadata>("local", "/Root/t");
    auto& metadata = *table.Metadata;
    metadata.DoesExist = true;
    metadata.Kind = kind;
    metadata.PathId = NYql::TKikimrPathId(17, 42);
    metadata.SchemaVersion = 3;
    if (kind != NYql::EKikimrTableKind::View) {
        metadata.Columns.emplace("k", NYql::TKikimrColumnMetadata("k", 1, "Int64", true));
        metadata.Columns.emplace("v", NYql::TKikimrColumnMetadata("v", 2, "String", false));
        metadata.ColumnOrder = {"v", "k"};
        metadata.KeyColumnNames = {"k"};
    }
    UNIT_ASSERT(table.Load(ctx, systemColumns));
}

} // namespace

Y_UNIT_TEST_SUITE(KqpNewYqlNativeMetadata) {
    Y_UNIT_TEST(SequenceDefaultsAreDistinctFromLiteralDefaults) {
        NYql::TExprContext ctx;
        NYql::TKikimrTableDescription table;
        InitTable(table, ctx, NYql::EKikimrTableKind::Datashard, true);
        table.Metadata->Columns.at("k").SetDefaultFromSequence();
        table.Metadata->Columns.at("k").DefaultFromSequence = "k_seq";
        table.Metadata->Columns.at("v").SetDefaultFromLiteral();
        const auto snapshot = MakeNativeTableMetadata(table, true);
        UNIT_ASSERT(snapshot->Columns[0].HasDefault);
        UNIT_ASSERT(!snapshot->Columns[0].HasSequenceDefault);
        UNIT_ASSERT(snapshot->Columns[1].HasDefault && snapshot->Columns[1].HasSequenceDefault);
        UNIT_ASSERT(!snapshot->Columns.back().HasSequenceDefault);
    }

    Y_UNIT_TEST(CatalogObjectKindsAndIdentity) {
        for (const auto& [provider, native] : {
                std::pair{NYql::EKikimrTableKind::Datashard, NNewYql::ETableKind::Row},
                std::pair{NYql::EKikimrTableKind::Olap, NNewYql::ETableKind::Column},
                std::pair{NYql::EKikimrTableKind::External, NNewYql::ETableKind::External},
                std::pair{NYql::EKikimrTableKind::View, NNewYql::ETableKind::View},
                std::pair{NYql::EKikimrTableKind::SysView, NNewYql::ETableKind::SysView}}) {
            NYql::TExprContext ctx;
            NYql::TKikimrTableDescription table;
            InitTable(table, ctx, provider);
            if (provider == NYql::EKikimrTableKind::SysView) { table.Metadata->SysView = "nodes"; }
            const auto snapshot = MakeNativeTableMetadata(table, false);
            UNIT_ASSERT(snapshot);
            UNIT_ASSERT(snapshot->Kind == native);
            UNIT_ASSERT_VALUES_EQUAL(snapshot->Path, "/Root/t");
            UNIT_ASSERT_VALUES_EQUAL(snapshot->OwnerId, 17);
            UNIT_ASSERT_VALUES_EQUAL(snapshot->TableId, 42);
            UNIT_ASSERT_VALUES_EQUAL(snapshot->SchemaVersion, 3);
            UNIT_ASSERT_VALUES_EQUAL(snapshot->SysView, table.Metadata->SysView);
            UNIT_ASSERT(IsSameNativeTableMetadata(*snapshot, *table.Metadata));
            if (provider == NYql::EKikimrTableKind::View) {
                UNIT_ASSERT(snapshot->Columns.empty());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(snapshot->Columns[0].Name, "v");
                UNIT_ASSERT_VALUES_EQUAL(snapshot->Columns[0].Type, "Optional<String>");
                UNIT_ASSERT_VALUES_EQUAL(snapshot->Columns[1].Name, "k");
                UNIT_ASSERT_VALUES_EQUAL(snapshot->Columns[1].Type, "Int64");
            }
            ++table.Metadata->SchemaVersion;
            UNIT_ASSERT(!IsSameNativeTableMetadata(*snapshot, *table.Metadata));
        }
    }

    Y_UNIT_TEST(TemporaryIdentityAndSystemColumns) {
        NYql::TExprContext ctx;
        NYql::TKikimrTableDescription table;
        InitTable(table, ctx, NYql::EKikimrTableKind::Datashard, true);
        table.Metadata->Temporary = true;
        table.Metadata->Name = "/Root/.tmp/session/t";
        table.Metadata->QueryName = "/Root/t";
        const auto snapshot = MakeNativeTableMetadata(table, true);
        UNIT_ASSERT(snapshot->Temporary);
        UNIT_ASSERT_VALUES_EQUAL(snapshot->Path, "/Root/.tmp/session/t");
        UNIT_ASSERT_VALUES_EQUAL(snapshot->Columns.size(), 3);
        const auto& column = snapshot->Columns.back();
        UNIT_ASSERT_VALUES_EQUAL(column.Name, YqlPartitionColumnName);
        UNIT_ASSERT_VALUES_EQUAL(column.Id, static_cast<ui32>(GetSystemColumns().at(YqlPartitionColumnName).ColumnId));
        UNIT_ASSERT_VALUES_EQUAL(column.Type, "Optional<Uint64>");
        UNIT_ASSERT(column.System);
        UNIT_ASSERT(!column.NotNull && !column.HasDefault);
        UNIT_ASSERT_VALUES_EQUAL(MakeNativeTableMetadata(table, false)->Columns.size(), 2);
        UNIT_ASSERT(IsSameNativeTableMetadata(*snapshot, *table.Metadata));
        table.Metadata->Temporary = false;
        UNIT_ASSERT(!IsSameNativeTableMetadata(*snapshot, *table.Metadata));
        table.Metadata->Temporary = true;
        table.Metadata->SysView = "other";
        UNIT_ASSERT(!IsSameNativeTableMetadata(*snapshot, *table.Metadata));
    }

    Y_UNIT_TEST(MissingAndChangingSchemasKeepTheirContracts) {
        NYql::TExprContext ctx;
        NYql::TKikimrTableDescription table;
        InitTable(table, ctx, NYql::EKikimrTableKind::Datashard);
        table.Metadata->DoesExist = false;
        UNIT_ASSERT(!MakeNativeTableMetadata(table, false));
        table.Metadata->DoesExist = true;
        table.Metadata->Columns.at("v").IsBuildInProgress = true;
        UNIT_ASSERT_EXCEPTION_CONTAINS(MakeNativeTableMetadata(table, false), TNewYqlParserFallback, "schema change in progress");
    }
}

} // namespace NKikimr::NKqp
