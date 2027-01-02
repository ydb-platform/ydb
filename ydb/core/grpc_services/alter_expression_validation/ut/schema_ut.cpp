#include <ydb/core/grpc_services/alter_expression_validation/schema.h>
#include <ydb/core/kqp/common/compilation/column_expressions.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/scheme/protos/type_info.pb.h>
#include <ydb/core/scheme/scheme_type_info.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>

#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>

namespace NKikimr::NGRpcService {
namespace {

using TSnapshot = NSchemeCache::TSchemeCacheNavigate::TEntry;
using TTable = NKikimrSchemeOp::TTableDescription;
using TColumn = NKikimrSchemeOp::TColumnDescription;
using TRequest = NKqp::NPrivateEvents::TEvValidateColumnExpressionsRequest;
using Ydb::StatusIds;

TSnapshot MakeSnapshot() {
    TSnapshot result;
    for (const auto* name : {"k", "v", "w", "g"}) {
        const ui32 id = result.Columns.size() + 1;
        result.Columns.emplace(id, TSysTables::TTableColumnInfo(name, id, NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)));
    }
    result.NotNullColumns = {"k", "v"};
    auto& generated = result.Columns.at(4);
    generated.SetDefaultFromExpression();
    generated.DefaultExpression = TSysTables::TTableColumnInfo::TDefaultExpressionColumnInfo{.ExprText = "v + 1ul"};
    return result;
}

TColumn& AddChange(TTable& delta, const TString& name) {
    auto& column = *delta.AddColumns();
    column.SetName(name);
    return column;
}

void SetDefault(TTable& delta, const TString& name, const TString& text = "NullIf(1ul, 1ul)") {
    auto& expression = *AddChange(delta, name).MutableDefaultFromExpression();
    expression.SetWritable(true);
    expression.SetExprText(text);
}

void AddGenerated(TTable& delta, const TString& name, const TString& text) {
    auto& column = AddChange(delta, name);
    column.SetType("Uint64");
    auto& expression = *column.MutableDefaultFromExpression();
    expression.SetWritable(false);
    expression.SetExprText(text);
}

const TColumn& Column(const TTable& schema, TStringBuf name) {
    const auto* column = FindIfPtr(schema.GetColumns(), [&](const auto& candidate) { return candidate.GetName() == name; });
    UNIT_ASSERT_C(column, "Missing column " << name);
    return *column;
}

void CheckError(const TTable& delta, StatusIds::StatusCode status, const TString& message) {
    const auto snapshot = MakeSnapshot();
    const auto before = delta.SerializeAsString();

    const auto result = BuildAlterValidationInput(snapshot, delta);

    const auto& error = std::get<TAlterValidationError>(result);
    UNIT_ASSERT_VALUES_EQUAL(error.Status, status);
    UNIT_ASSERT_VALUES_EQUAL(error.Issues.Size(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(error.Issues.begin()->GetMessage(), message);
    UNIT_ASSERT_VALUES_EQUAL(delta.SerializeAsString(), before);
    UNIT_ASSERT_VALUES_EQUAL(snapshot.Columns.at(4).DefaultExpression->ExprText, "v + 1ul");
    UNIT_ASSERT(snapshot.NotNullColumns.contains("v"));
}

} // namespace

Y_UNIT_TEST_SUITE(AlterExpressionValidationSchema) {
    Y_UNIT_TEST(OrdinaryChangesHaveNoTargets) {
        const auto snapshot = MakeSnapshot();
        TTable delta;
        AddChange(delta, "ordinary").SetType("Uint64");
        AddChange(delta, "v").SetNotNull(false);
        delta.AddDropColumns()->SetName("w");

        const auto result = BuildAlterValidationInput(snapshot, delta);

        const auto& input = std::get<TAlterValidationInput>(result);
        UNIT_ASSERT(input.ColumnsToValidate.empty());
        UNIT_ASSERT_VALUES_EQUAL(input.Schema.ColumnsSize(), 0u);
    }

    Y_UNIT_TEST(DefaultProjectsOnlyTheMatchingColumn) {
        const auto snapshot = MakeSnapshot();
        TTable delta;
        SetDefault(delta, "v");
        AddChange(delta, "w").SetNotNull(true);

        const auto result = BuildAlterValidationInput(snapshot, delta);

        const auto& input = std::get<TAlterValidationInput>(result);
        UNIT_ASSERT_VALUES_EQUAL(input.Schema.ColumnsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(input.ColumnsToValidate.size(), 1u);
        UNIT_ASSERT(input.ColumnsToValidate.contains("v"));
        UNIT_ASSERT(Column(input.Schema, "v").GetNotNull());

        const TRequest request(input.Schema, TInstant::Max(), &input.ColumnsToValidate);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().ArbitraryDefaultsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().ContextColumnsSize(), 0u);
    }

    Y_UNIT_TEST(DefaultUsesLastExplicitNullabilityInEitherOrder) {
        const auto snapshot = MakeSnapshot();
        for (const bool expectedNotNull : {false, true}) {
            for (const bool expressionFirst : {false, true}) {
                TTable delta;
                if (expressionFirst) {
                    SetDefault(delta, "v");
                }
                AddChange(delta, "v").SetNotNull(!expectedNotNull);
                AddChange(delta, "v").SetNotNull(expectedNotNull);
                if (!expressionFirst) {
                    SetDefault(delta, "v");
                }
                const auto before = delta.SerializeAsString();

                const auto result = BuildAlterValidationInput(snapshot, delta);

                const auto& input = std::get<TAlterValidationInput>(result);
                UNIT_ASSERT_VALUES_EQUAL(Column(input.Schema, "v").GetNotNull(), expectedNotNull);
                UNIT_ASSERT_VALUES_EQUAL(delta.SerializeAsString(), before);
                UNIT_ASSERT(snapshot.NotNullColumns.contains("v"));
            }
        }
    }

    Y_UNIT_TEST(GeneratedUsesSnapshotAndExcludesUnrelatedChanges) {
        auto snapshot = MakeSnapshot();
        auto& defaultColumn = snapshot.Columns.at(2);
        defaultColumn.SetDefaultFromExpression();
        defaultColumn.DefaultExpression = TSysTables::TTableColumnInfo::TDefaultExpressionColumnInfo{
            .ExprText = "RandomNumber(1)", .Writable = true};
        TTable delta;
        AddGenerated(delta, "h", "g + v");
        AddChange(delta, "v").SetNotNull(false);
        AddChange(delta, "ordinary").SetType("Uint64");
        delta.AddDropColumns()->SetName("w");

        const auto result = BuildAlterValidationInput(snapshot, delta);

        const auto& input = std::get<TAlterValidationInput>(result);
        UNIT_ASSERT_VALUES_EQUAL(input.ColumnsToValidate.size(), 1u);
        UNIT_ASSERT(input.ColumnsToValidate.contains("h"));
        UNIT_ASSERT_VALUES_EQUAL(input.Schema.ColumnsSize(), 5u);
        UNIT_ASSERT(Column(input.Schema, "v").GetNotNull());
        UNIT_ASSERT(!Column(input.Schema, "v").HasDefaultFromExpression());
        const auto& marker = Column(input.Schema, "g");
        UNIT_ASSERT(marker.HasDefaultFromExpression());
        UNIT_ASSERT(!marker.GetDefaultFromExpression().GetWritable());
        UNIT_ASSERT(!marker.GetDefaultFromExpression().HasExprText());

        const TRequest request(input.Schema, TInstant::Max(), &input.ColumnsToValidate);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().GeneratedSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().ContextColumnsSize(), 4u);
    }

    Y_UNIT_TEST(GeneratedContextRejectsMissingDefaultExpressionMetadata) {
        auto snapshot = MakeSnapshot();
        snapshot.Columns.at(4).DefaultExpression.Clear();
        TTable delta;
        AddGenerated(delta, "h", "g + v");

        const auto result = BuildAlterValidationInput(snapshot, delta);

        const auto& error = std::get<TAlterValidationError>(result);
        UNIT_ASSERT_VALUES_EQUAL(error.Status, StatusIds::INTERNAL_ERROR);
        UNIT_ASSERT_VALUES_EQUAL(error.Issues.Size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(error.Issues.begin()->GetMessage(), "Missing default expression metadata for column: g");
    }

    Y_UNIT_TEST(MixedTargetsAndParameterizedTypesOutliveInputs) {
        const auto result = [] {
            auto snapshot = MakeSnapshot();
            snapshot.Columns.at(2).PType = NScheme::TTypeInfo(NScheme::TDecimalType(22, 9));
            auto& pg = snapshot.Columns.at(3);
            const auto* pgType = NPg::TypeDescFromPgTypeName("pgvarchar");
            UNIT_ASSERT(pgType);
            pg.PType = NScheme::TTypeInfo(pgType);
            pg.PTypeMod = "(10)";
            TTable delta;
            SetDefault(delta, "v", "value");
            AddGenerated(delta, "h", "k + 1ul");
            const auto before = delta.SerializeAsString();

            auto projected = BuildAlterValidationInput(snapshot, delta);

            UNIT_ASSERT_VALUES_EQUAL(delta.SerializeAsString(), before);
            UNIT_ASSERT_VALUES_EQUAL(pg.PTypeMod, "(10)");
            return projected;
        }();

        const auto& input = std::get<TAlterValidationInput>(result);
        UNIT_ASSERT_VALUES_EQUAL(input.ColumnsToValidate.size(), 2u);
        UNIT_ASSERT(input.ColumnsToValidate.contains("v"));
        UNIT_ASSERT(input.ColumnsToValidate.contains("h"));
        const auto& decimal = Column(input.Schema, "v");
        UNIT_ASSERT_VALUES_EQUAL(decimal.GetType(), "Decimal(22,9)");
        UNIT_ASSERT_VALUES_EQUAL(decimal.GetTypeInfo().GetDecimalPrecision(), 22u);
        UNIT_ASSERT_VALUES_EQUAL(decimal.GetTypeInfo().GetDecimalScale(), 9u);
        UNIT_ASSERT_VALUES_EQUAL(decimal.GetDefaultFromExpression().GetExprText(), "value");
        UNIT_ASSERT_STRING_CONTAINS(Column(input.Schema, "w").GetType(), "pgvarchar");
        UNIT_ASSERT_VALUES_EQUAL(Column(input.Schema, "w").GetTypeInfo().GetPgTypeMod(), "(10)");

        const TRequest request(input.Schema, TInstant::Max(), &input.ColumnsToValidate);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().ArbitraryDefaultsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().GeneratedSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetInput().ContextColumnsSize(), 3u);
    }

    Y_UNIT_TEST(ValidationTargetsFollowRequestOrder) {
        const auto snapshot = MakeSnapshot();
        for (const bool reverseOrder : {false, true}) {
            const auto* firstDefault = reverseOrder ? "w" : "v";
            const auto* secondDefault = reverseOrder ? "v" : "w";
            const auto* firstGenerated = reverseOrder ? "i" : "h";
            const auto* secondGenerated = reverseOrder ? "h" : "i";
            TTable delta;
            SetDefault(delta, firstDefault);
            AddGenerated(delta, firstGenerated, "k + 1ul");
            SetDefault(delta, secondDefault);
            AddGenerated(delta, secondGenerated, "k + 2ul");

            const auto result = BuildAlterValidationInput(snapshot, delta);
            const auto& input = std::get<TAlterValidationInput>(result);
            const TRequest request(input.Schema, TInstant::Max(), &input.ColumnsToValidate);
            const auto& validation = request.Record.GetInput();

            UNIT_ASSERT_VALUES_EQUAL(validation.ArbitraryDefaultsSize(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(validation.GeneratedSize(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(validation.GetArbitraryDefaults(0).GetName(), firstDefault);
            UNIT_ASSERT_VALUES_EQUAL(validation.GetArbitraryDefaults(1).GetName(), secondDefault);
            UNIT_ASSERT_VALUES_EQUAL(validation.GetGenerated(0).GetName(), firstGenerated);
            UNIT_ASSERT_VALUES_EQUAL(validation.GetGenerated(1).GetName(), secondGenerated);

            TVector<TString> projectedTargets;
            for (const auto& column : input.Schema.GetColumns()) {
                if (input.ColumnsToValidate.contains(column.GetName())) {
                    projectedTargets.push_back(column.GetName());
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(projectedTargets,
                (TVector<TString>{firstDefault, firstGenerated, secondDefault, secondGenerated}));
        }
    }

    Y_UNIT_TEST(InvalidValidationTargetsAreReportedInRequestOrder) {
        TTable delta;
        SetDefault(delta, "missing");
        AddGenerated(delta, "v", "k + 1ul");
        CheckError(delta, StatusIds::SCHEME_ERROR, "Unknown column: missing");
    }

    Y_UNIT_TEST(DuplicateExpressionsAreRejected) {
        TTable delta;
        SetDefault(delta, "v");
        SetDefault(delta, "v", "2ul");
        CheckError(delta, StatusIds::BAD_REQUEST, "Duplicate column: v");
    }

    Y_UNIT_TEST(TypedAdditionCannotReplaceExistingColumn) {
        TTable delta;
        AddGenerated(delta, "v", "k + 1ul");
        CheckError(delta, StatusIds::SCHEME_ERROR, "Column already exists: v");
    }

    Y_UNIT_TEST(UntypedChangeRequiresAnExistingColumn) {
        TTable delta;
        SetDefault(delta, "missing");
        CheckError(delta, StatusIds::SCHEME_ERROR, "Unknown column: missing");
    }
}

} // namespace NKikimr::NGRpcService
