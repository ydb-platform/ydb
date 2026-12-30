#include <ydb/core/kqp/host/new_parser/rbo/kqp_rbo_lowering.h>
#include <ydb/core/kqp/host/new_parser/kqp_new_parser.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_test_helpers.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_utils.h>

#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>

namespace NKikimr::NKqp {
namespace {

// This fixture bypasses host fallback and imports the new AST directly. Its
// common checks validate IU definition/use, lambda argument ownership and
// PlanProps lifetime for every operator, not just the visible result columns.
struct TFixture : NTests::TIdTestContext {
    std::unique_ptr<NNewYql::TScriptAST> Ast;
    std::unique_ptr<NNewYql::TResolvedNames> Names;
    std::unique_ptr<NNewYql::TAnnotatedAst> Annotations;
    TVector<NNewYql::TWriteIndexMetadata> WriteIndexes;
    bool ComplexWriteIndexes = false;
    bool NeedsWritePrecompute = false;
    bool SequenceKey = false;
    NNewYql::TRboWriteSettings WriteSettings;

    TIntrusivePtr<TOpRoot> Run(const TString& sql, bool orderedColumns = false) {
        auto parsed = ParseQueryWithNewParser(sql, {}, false);
        UNIT_ASSERT_C(parsed.IsOk(), parsed.Issues.ToString());
        Ast = std::move(parsed.Ast);
        auto table = std::make_shared<NNewYql::TTableMetadata>();
        table->Path = "/Root/t";
        table->Columns = {{"id", 1, "Int64", true}, {"value", 2, "String", false}, {"a", 3, "Int32", true}};
        table->KeyColumns = {"id"};
        table->Columns[0].HasDefault = SequenceKey;
        table->Columns[0].HasSequenceDefault = SequenceKey;
        table->WriteIndexes = WriteIndexes;
        table->HasWriteIndexes = !WriteIndexes.empty();
        table->HasComplexWriteIndexes = ComplexWriteIndexes;
        table->NeedsWritePrecompute = NeedsWritePrecompute;
        // RBO type recomputation consults the provider catalog independently of
        // the frontend snapshot. Register the same mock schema in both places.
        auto& description = Tables->GetOrAddTable(KqpCtx.Cluster, "/Root", table->Path);
        description.Metadata = MakeIntrusive<TKikimrTableMetadata>();
        description.Metadata->DoesExist = true;
        for (const auto& column : table->Columns) {
            description.Metadata->Columns.emplace(column.Name,
                TKikimrColumnMetadata(column.Name, column.Id, column.Type, column.NotNull));
        }
        UNIT_ASSERT(description.Load(ExprCtx));
        auto resolved = NNewYql::ResolveNames(*Ast, {"ut", "/Root", {}},
            [&](const TString&, const TString&) { return table; });
        UNIT_ASSERT_C(resolved.IsOk(), resolved.Issues.ToString());
        Names = std::move(resolved.Names);
        Annotations = NNewYql::AnnotateAst(*Ast, *Names, ExprCtx, TypeCtx);
        UNIT_ASSERT_C(Annotations, ExprCtx.IssueManager.GetIssues().ToString());
        return Lower(orderedColumns);
    }

    // Keep this separate from Run so a test can lower the same AST/annotation
    // result twice and verify that importing a plan did not consume or mutate it.
    TIntrusivePtr<TOpRoot> Lower(bool orderedColumns = false) {
        const auto lookup = [&](const NNewYql::TTableMetadata& metadata) {
                const auto table = NNodes::Build<NNodes::TKqpTable>(ExprCtx, Pos)
                    .Path().Build(metadata.Path).PathId().Build("1:1")
                    .SysView().Build("").Version().Build("1").Done().Ptr();
                return NNewYql::TRboTable{table, NYql::EStorageType::RowStorage};
            };
        const auto& statement = Ast->Statements.back().Value;
        const auto* write = std::get_if<NNewYql::TWriteStatement>(&statement);
        auto root = write ? NNewYql::LowerWriteToRbo(*write, *Ast, *Names, *Annotations, ExprCtx, lookup, WriteSettings)
            : NNewYql::LowerToRbo(*std::get<NNewYql::TQueryStatement>(statement).Query,
                *Ast, *Names, *Annotations, ExprCtx, lookup, orderedColumns);
        NTests::AssertIdInvariants(*root, root->PlanProps);
        for (const auto& item : IterateSubtreeWithSubplans(root.Get(), root->PlanProps)) {
            for (const auto& expression : item.Current->GetExpressions()) {
                CheckArguments(*expression.get().GetLambda());
                UNIT_ASSERT_EQUAL(expression.get().PlanProps, &root->PlanProps);
            }
        }
        return root;
    }

    TVector<IOperator*> Find(TOpRoot& root, EOperator kind) {
        TVector<IOperator*> result;
        for (const auto& item : root) {
            if (item.Current->Kind == kind) { result.push_back(item.Current); }
        }
        return result;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KqpNewYqlRboLowering) {
    Y_UNIT_TEST(ComputedAsTableSources) {
        for (const TString sql : {
                "SELECT r.id FROM AS_TABLE(ListMap(ListFromRange(1, 4), ($i) -> { RETURN AsStruct($i AS id); })) AS r;",
                "$rows = ListMap(ListFromRange(1, 1), ($i) -> { RETURN AsStruct($i AS id); }); SELECT * FROM AS_TABLE($rows);",
                "INSERT INTO t SELECT id, 'x' AS value, id AS a FROM AS_TABLE(ListMap(ListFromRange(1, 4), "
                    "($i) -> { RETURN AsStruct($i AS id); }));"}) {
            TFixture f;
            const auto root = f.Run(sql);
            UNIT_ASSERT(root);
            UNIT_ASSERT(f.Lower());
        }
    }

    Y_UNIT_TEST(SequenceDefaultsAreWriteOperators) {
        TFixture f;
        f.SequenceKey = true;
        auto root = f.Run("INSERT INTO t (a) SELECT a FROM t WHERE a > 0 RETURNING id;");
        auto* sequencer = static_cast<TOpSequencer*>(f.Find(*root, EOperator::Sequencer).at(0));
        const auto& generated = sequencer->GetGeneratedColumns().Items();
        UNIT_ASSERT_VALUES_EQUAL(generated.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(generated[0].second, "id");
        UNIT_ASSERT(!sequencer->GetInputColumns().Unordered().Contains(generated[0].first));
        auto* effect = static_cast<TOpTableEffect*>(f.Find(*root, EOperator::TableEffect).at(0));
        UNIT_ASSERT(effect->GetInput() == sequencer);
        UNIT_ASSERT(effect->GetColumns().Unordered().Contains(generated[0].first));
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Filter).size(), 1);
        // Lowering the same annotation again must not consume its generated columns.
        root = f.Lower();
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Sequencer).size(), 1);
        root = f.Run("INSERT INTO t (id, a) VALUES (10, 2);");
        UNIT_ASSERT(f.Find(*root, EOperator::Sequencer).empty());
    }

    Y_UNIT_TEST(SequenceDefaultsKeepUnsupportedWriteModesExplicit) {
        TFixture f;
        f.SequenceKey = true;
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run("INSERT OR REVERT INTO t (a) VALUES (2);"),
            TNewYqlParserFallback, "sequenced INSERT OR REVERT");
        for (const TString mode : {"UPSERT", "REPLACE"}) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run(mode + " INTO t (a) VALUES (2);"),
                TNewYqlParserFallback, "omitted default key expressions");
        }
    }

    Y_UNIT_TEST(EquivalentDerivedQueriesShareOnlyDeterministicProducers) {
        for (const auto& [right, expectedReads] : TVector<std::pair<TString, size_t>>{
                {"SELECT SUM(id) AS s FROM t WHERE a > 0", 1},
                {"SELECT SUM(id) AS s FROM t WHERE a > 1", 2}}) {
            TFixture f;
            auto root = f.Run("SELECT l.s, r.s FROM (SELECT SUM(id) AS s FROM t WHERE a > 0) AS l "
                "CROSS JOIN (" + right + ") AS r;");
            UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Source).size(), expectedReads);
            UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Aggregate).size(), expectedReads);
        }
        TFixture volatileQueries;
        auto root = volatileQueries.Run("SELECT l.x, r.x FROM (SELECT RandomUuid(id) AS x FROM t) AS l "
            "CROSS JOIN (SELECT RandomUuid(id) AS x FROM t) AS r;");
        UNIT_ASSERT_VALUES_EQUAL(volatileQueries.Find(*root, EOperator::Source).size(), 2);
    }

    Y_UNIT_TEST(NamedSourceAliasesPreserveProducerSlots) {
        TFixture f;
        auto root = f.Run("$q = (SELECT id AS x, a AS y FROM t); "
            "SELECT l.x, r.x FROM (SELECT q.x FROM $q AS q(x, y)) AS l "
            "CROSS JOIN (SELECT q.x FROM $q AS q(y, x)) AS r;");
        THashMap<TInfoUnitId, TInfoUnitId> originals;
        for (const auto& item : *root) {
            if (item.Current->Kind == EOperator::Map) {
                for (const auto& [output, element] : static_cast<TOpMap*>(item.Current)->GetMapElements().Items()) {
                    if (element.IsColumnAccess()) { originals[output] = element.GetColumnAccess(); }
                }
            } else if (item.Current->Kind == EOperator::Replicate) {
                auto* replicateOutput = static_cast<TOpReplicate*>(item.Current);
                for (const auto& [input, output] : replicateOutput->GetRebindings().Items()) { originals[output] = input; }
            }
        }
        TVector<TString> sourceColumns;
        for (const auto& [output, name] : root->GetColumns().Items()) {
            Y_UNUSED(name);
            auto input = output;
            while (const auto* original = originals.FindPtr(input)) { input = *original; }
            sourceColumns.push_back(root->PlanProps.InfoUnitRegistry.Get(input).GetColumnName());
        }
        UNIT_ASSERT_VALUES_EQUAL(sourceColumns, (TVector<TString>{"id", "a"}));
    }

    Y_UNIT_TEST(SearchedUpdatesDoNotRepeatExistenceLookup) {
        TFixture f;
        auto root = f.Run("UPDATE t SET value = 'changed' WHERE id = 1;");
        auto* effect = static_cast<TOpTableEffect*>(f.Find(*root, EOperator::TableEffect).at(0));
        UNIT_ASSERT(effect->EffectType == EEffectType::UpsertRows);
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Source).size(), 1);
        UNIT_ASSERT(effect->Options.Settings);
        UNIT_ASSERT_VALUES_EQUAL(effect->Options.Settings->at(0)->Tail().Content(), "update_conditional");

        // UPDATE ON may supply a missing key; it must still check existence.
        root = f.Run("UPDATE t ON SELECT 42l AS id, 'changed' AS value;");
        effect = static_cast<TOpTableEffect*>(f.Find(*root, EOperator::TableEffect).at(0));
        UNIT_ASSERT(effect->EffectType == EEffectType::UpdateRows);
    }

    Y_UNIT_TEST(WriteEffectPolicyPreservesIndexAndStreamModes) {
        struct TCase {
            TString Sql;
            bool Indexed;
            bool Complex;
            bool Precompute;
            EEffectType Streaming;
            EEffectType NonStreaming;
        };
        for (const auto& test : TVector<TCase>{
            {"INSERT INTO t (id, a) VALUES (1, 2)", false, false, false, EEffectType::InsertRows, EEffectType::InsertRows},
            {"INSERT INTO t (id, a) VALUES (1, 2)", true, false, false, EEffectType::InsertRowsIndex, EEffectType::InsertRowsIndex},
            {"UPSERT INTO t (id, a) VALUES (1, 2)", false, false, false, EEffectType::UpsertRows, EEffectType::UpsertRows},
            {"UPSERT INTO t (id, a) VALUES (1, 2)", true, false, false, EEffectType::UpsertRows, EEffectType::UpsertRowsIndex},
            {"UPSERT INTO t (id, a) VALUES (1, 2)", true, false, true, EEffectType::UpsertRowsIndex, EEffectType::UpsertRowsIndex},
            {"REPLACE INTO t (id, a) VALUES (1, 2)", true, false, false, EEffectType::UpsertRowsIndex, EEffectType::UpsertRowsIndex},
            {"UPDATE t SET value = 'changed' WHERE id = 1", true, false, false, EEffectType::UpsertRows, EEffectType::UpsertRows},
            {"UPDATE t SET value = 'changed' WHERE id = 1", true, true, false, EEffectType::UpdateRowsIndex, EEffectType::UpdateRowsIndex},
            {"UPDATE t ON SELECT 1l AS id, 'changed' AS value", true, false, false, EEffectType::UpdateRowsIndex, EEffectType::UpdateRowsIndex},
            {"UPDATE t ON SELECT 1l AS id", true, false, false, EEffectType::UpdateRows, EEffectType::UpdateRows},
            {"DELETE FROM t WHERE id = 1", false, false, false, EEffectType::DeleteRows, EEffectType::DeleteRows},
            {"DELETE FROM t WHERE id = 1", true, false, false, EEffectType::DeleteRowsIndex, EEffectType::DeleteRowsIndex},
            {"DELETE FROM t ON SELECT 1l AS id, 'ignored' AS value", true, false, false, EEffectType::DeleteRowsIndex, EEffectType::DeleteRowsIndex},
        }) {
            for (const bool streaming : {false, true}) {
                TFixture f;
                if (test.Indexed) { f.WriteIndexes = {{{"value"}, {"a"}, true}}; }
                f.ComplexWriteIndexes = test.Complex;
                f.NeedsWritePrecompute = test.Precompute;
                f.WriteSettings.EnableIndexStreamWrite = streaming;
                auto root = f.Run(test.Sql + " RETURNING id, value;");
                auto* effect = static_cast<TOpTableEffect*>(f.Find(*root, EOperator::TableEffect).at(0));
                UNIT_ASSERT_C(effect->EffectType == (streaming ? test.Streaming : test.NonStreaming), test.Sql);
                UNIT_ASSERT(root->PlanProps.WithEffects && root->PlanProps.WithReturning);
                UNIT_ASSERT_VALUES_EQUAL(root->GetQueryColumns(), (TVector<TString>{"id", "value"}));
                UNIT_ASSERT(effect->Options.ReturningColumns.Items() == root->GetColumns().Items());
                if (test.Sql.StartsWith("UPDATE t SET")) {
                    UNIT_ASSERT(effect->Options.Settings);
                    UNIT_ASSERT_VALUES_EQUAL(effect->Options.Settings->at(0)->Tail().Content(),
                        streaming ? "update_conditional" : "upsert");
                    UNIT_ASSERT_VALUES_EQUAL(effect->Options.Settings->at(1)->Head().Content(), "IsUpdate");
                    UNIT_ASSERT_VALUES_EQUAL(effect->Options.Settings->at(2)->Head().Content(), "IsConditionalUpdate");
                }
            }
        }
    }

    Y_UNIT_TEST(IndexedUpdateKeepsOldCoveringAndReturningValues) {
        TFixture f;
        f.WriteIndexes = {{{"value"}, {"a"}, true}};
        auto root = f.Run("UPDATE t SET value = 'changed' WHERE id = 1 RETURNING a, value;");
        auto* effect = static_cast<TOpTableEffect*>(f.Find(*root, EOperator::TableEffect).at(0));
        auto* values = static_cast<TOpMap*>(effect->GetInput().Get());
        THashMap<TString, TVector<TString>> fields;
        for (const auto& [id, name] : effect->Options.Columns.Items()) {
            const auto body = values->GetMapElements().At(id).GetExpression().GetExpressionBody();
            UNIT_ASSERT(body->IsCallable("AsStruct"));
            for (const auto& member : body->Children()) { fields[name].push_back(TString(member->Head().Content())); }
        }
        UNIT_ASSERT_VALUES_EQUAL(fields.at("new"), (TVector<TString>{"id", "value"}));
        UNIT_ASSERT_VALUES_EQUAL(fields.at("old"), (TVector<TString>{"a", "value"}));
    }

    Y_UNIT_TEST(WriteDefaultsFollowConversionsAndReturningPresentation) {
        TFixture f;
        auto root = f.Run("INSERT INTO t (id, a) VALUES (1, 2) RETURNING *;");
        auto* effect = static_cast<TOpTableEffect*>(f.Find(*root, EOperator::TableEffect).at(0));
        auto* defaults = static_cast<TOpMap*>(effect->GetInput().Get());
        UNIT_ASSERT_VALUES_EQUAL(defaults->GetMapElements().Items().size(), 1);
        const auto& [id, expression] = *defaults->GetMapElements().Items().begin();
        UNIT_ASSERT_VALUES_EQUAL(root->PlanProps.InfoUnitRegistry.Get(id).GetColumnName(), "value");
        UNIT_ASSERT(expression.GetExpression().GetExpressionBody()->IsCallable("Nothing"));
        UNIT_ASSERT(defaults->GetInput()->Kind == EOperator::Map);
        UNIT_ASSERT_VALUES_EQUAL(root->GetQueryColumns(), (TVector<TString>{"a", "id", "value"}));
        f.WriteSettings.OrderedColumns = true;
        root = f.Lower();
        UNIT_ASSERT_VALUES_EQUAL(root->GetQueryColumns(), (TVector<TString>{"id", "value", "a"}));
    }

    Y_UNIT_TEST(RootFinalizationRebindsCapturedSubplansAfterWrapping) {
        TFixture f;
        auto lowered = f.Run("SELECT l.id, (SELECT MAX(r.id) FROM t AS r WHERE r.id = l.id) FROM t AS l;");
        UNIT_ASSERT(!lowered->PlanProps.Subplans.Bindings().Empty());
        auto limit = MakeIntrusive<TOpLimit>(lowered->GetInput(), lowered->Pos,
            MakeConstant("Uint64", "2", lowered->Pos, &f.ExprCtx), EOpPhase::Undefined);
        auto root = MakeIntrusive<TOpRoot>(limit, lowered->Pos, lowered->GetColumns(), lowered->GetQueryColumns());
        FinalizeRoot(*root, std::move(lowered->PlanProps));
        lowered.Reset();
        NTests::AssertIdInvariants(*root, root->PlanProps);
        UNIT_ASSERT_VALUES_EQUAL(limit->Parents.size(), 1);
        UNIT_ASSERT_EQUAL(limit->Parents.front().first, root.Get());
        for (const auto& item : IterateSubtreeWithSubplans(root.Get(), root->PlanProps)) {
            for (const auto& expression : item.Current->GetExpressions()) {
                UNIT_ASSERT_EQUAL(expression.get().PlanProps, &root->PlanProps);
                CheckArguments(*expression.get().GetLambda());
            }
        }
        auto annotator = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
        TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
        UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok, f.ExprCtx.IssueManager.GetIssues().ToString());
    }

    Y_UNIT_TEST(SubqueryOrderOnlySelectsRowsForItsOwnLimit) {
        for (const auto& [sql, sorts] : TVector<std::pair<TString, size_t>>{
            {"SELECT id FROM (SELECT id FROM t ORDER BY a)", 0},
            {"SELECT id FROM (SELECT id FROM t ORDER BY a) LIMIT 2", 0},
            {"SELECT id FROM (SELECT id FROM t ORDER BY a) ORDER BY id", 1},
            {"SELECT id FROM (SELECT id FROM t ORDER BY a LIMIT 2)", 1},
            {"SELECT id FROM (SELECT id FROM t ORDER BY a LIMIT 2 OFFSET 1)", 1},
            {"SELECT id FROM (SELECT id FROM t UNION ALL SELECT id FROM t ORDER BY id)", 0},
            {"SELECT id FROM (SELECT id FROM t UNION ALL SELECT id FROM t ORDER BY id LIMIT 2)", 1},
            {"SELECT id FROM t UNION ALL SELECT id FROM t ORDER BY id", 1},
        }) {
            TFixture f;
            auto root = f.Run(sql);
            UNIT_ASSERT_VALUES_EQUAL_C(f.Find(*root, EOperator::Sort).size(), sorts, sql);
        }
    }

    Y_UNIT_TEST(SetJoinIntegerComparisonPreservesRightKeyWidth) {
        for (const TString operation : {"INTERSECT", "EXCEPT"}) {
            TFixture f;
            auto root = f.Run("SELECT id AS x FROM t " + operation + " SELECT a AS x FROM t;");
            auto annotator = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
            TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
            UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok, f.ExprCtx.IssueManager.GetIssues().ToString());
            auto* join = static_cast<TOpJoin*>(f.Find(*root, EOperator::Join).at(0));
            const auto& key = join->JoinKeys.Items().front();
            UNIT_ASSERT_VALUES_EQUAL(FormatType(join->GetLeftInput()->GetIUType(key.first, f.ExprCtx)), "Int64");
            UNIT_ASSERT_VALUES_EQUAL(FormatType(join->GetRightInput()->GetIUType(key.second, f.ExprCtx)), "Int32");
            UNIT_ASSERT_VALUES_EQUAL(FormatType(root->GetInput()->GetIUType(root->GetColumns().Items().front().first, f.ExprCtx)), "Int64");
        }
    }

    Y_UNIT_TEST(IntegerJoinKeysKeepSourceBindings) {
        TFixture f;
        auto root = f.Run("SELECT l.id, r.id FROM t AS l JOIN t AS r ON l.a = r.id;");
        auto* join = static_cast<TOpJoin*>(f.Find(*root, EOperator::Join).at(0));
        UNIT_ASSERT_VALUES_EQUAL(join->JoinKeys.Items().size(), 1);
        const auto& key = join->JoinKeys.Items().front();
        const auto& registry = root->PlanProps.InfoUnitRegistry;
        UNIT_ASSERT_VALUES_EQUAL(registry.Get(key.first).GetFullName(), "l.a");
        UNIT_ASSERT_VALUES_EQUAL(registry.Get(key.second).GetFullName(), "r.id");
        UNIT_ASSERT(join->GetLeftInput()->Kind == EOperator::Source);
        UNIT_ASSERT(join->GetRightInput()->Kind == EOperator::Source);
        UNIT_ASSERT(join->GetLeftInput()->GetOutputIUs().Contains(key.first));
        UNIT_ASSERT(join->GetRightInput()->GetOutputIUs().Contains(key.second));
        auto annotator = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
        TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
        UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok, f.ExprCtx.IssueManager.GetIssues().ToString());
    }

    Y_UNIT_TEST(InSubplansRetainAnnotatedNullability) {
        TFixture f;
        auto root = f.Run("SELECT value IN (SELECT value FROM t), id IN (SELECT id FROM t) FROM t;");
        ui32 optionalResults = 0;
        ui32 requiredResults = 0;
        for (const auto id : root->PlanProps.Subplans.Bindings()) {
            const auto& entry = root->PlanProps.Subplans.At(id);
            UNIT_ASSERT(entry.Type == ESubplanType::IN_SUBPLAN);
            if (entry.OptionalResult) { ++optionalResults; }
            else { ++requiredResults; }
        }
        UNIT_ASSERT_VALUES_EQUAL(optionalResults, 1);
        UNIT_ASSERT_VALUES_EQUAL(requiredResults, 1);
    }

    Y_UNIT_TEST(DeclarationsAndParameterTablesLowerDirectly) {
        for (const TString sql : {
            "DECLARE $x AS Decimal(22,9)?; DECLARE $s AS String; SELECT $x AS x, $s AS s;",
            "PRAGMA YqlSelectAllowUnnamedGroupByExpr; DECLARE $x AS Int64; SELECT $x AS k, SUM(id + $x) FROM t GROUP BY $x;",
            "DECLARE $items AS List<Struct<>>; SELECT COUNT(*) FROM AS_TABLE($items);",
            "SELECT CAST(RandomUuid(id) AS Utf8) AS uuid FROM t;",
            "SELECT l.id, r.id, s.id FROM t AS l LEFT JOIN t AS r ON CAST(l.a AS Int64) = r.id "
                "LEFT JOIN t AS s ON CAST(l.a AS Int64) = s.id;",
            "DECLARE $items AS List<Struct<'id':Int64,'value':String?,'a':Int32>>; "
                "SELECT r.id, r.value FROM AS_TABLE($items) AS r WHERE r.a > 0;",
            "DECLARE $items AS List<Struct<'id':Int64,'value':String?,'a':Int32>>; "
                "INSERT INTO t SELECT * FROM AS_TABLE($items);",
            "DECLARE $id AS Int64; UPDATE t SET value = 'changed', a = a + 1 WHERE id = $id;",
            "UPDATE t ON SELECT id, a + 1 AS a FROM t WHERE id > 0;",
            "DECLARE $id AS Int64; DELETE FROM t WHERE id = $id;"}) {
            TFixture f;
            auto root = f.Run(sql);
            auto annotator = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
            TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
            try {
                UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok,
                    sql << ": " << f.ExprCtx.IssueManager.GetIssues().ToString());
            } catch (const std::exception& e) {
                UNIT_FAIL(sql << ": " << e.what() << ": " << f.ExprCtx.IssueManager.GetIssues().ToString());
            }
            f.Lower();
        }
    }

    Y_UNIT_TEST(MinMaxByResultTypes) {
        for (const TString grouping : {"", " GROUP BY a", " GROUP BY ROLLUP(a)"}) {
            TFixture f;
            auto root = f.Run("SELECT MIN_BY(id, a), MaxBy(value, id), MINBY(id, value), MAX_BY(value, value), "
                "MAX_BY(id, NULL), MIN_BY(NULL, id) FROM t" + grouping + ";");
            auto annotator = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
            TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
            UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok, f.ExprCtx.IssueManager.GetIssues().ToString());
            const TVector<TString> types = {grouping == " GROUP BY a" ? "Int64" : "Optional<Int64>",
                "Optional<String>", "Optional<Int64>", "Optional<String>", "Optional<Int64>", "Null"};
            const auto& columns = root->GetColumns().Items();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), types.size());
            for (size_t i = 0; i < columns.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(FormatType(root->GetInput()->GetIUType(columns[i].first, f.ExprCtx)), types[i], grouping << " column " << i);
            }
            f.Lower();
        }
    }

    Y_UNIT_TEST(MinMaxByUnsupportedVariantsRequestFallback) {
        for (const TString sql : {"SELECT MIN_BY(value, id, 2) FROM t;", "SELECT MAX_BY(DISTINCT id, value) FROM t;"}) {
            TFixture f;
            UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run(sql), TNewYqlParserFallback, "MIN_BY/MAX_BY with limit or DISTINCT");
        }
        TFixture f;
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run("SELECT MIN_BY(value, id) OVER () FROM t;"), TNewYqlParserFallback, "window function");
    }

    Y_UNIT_TEST(SetPresentationHintsFollowOuterSort) {
        for (const TString op : {"UNION ALL", "UNION", "INTERSECT", "EXCEPT"}) {
            for (const bool sorted : {false, true}) {
                TFixture f;
                auto root = f.Run("SELECT value AS z, id AS a FROM t " + op
                    + " SELECT value AS z, id AS a FROM t" + (sorted ? " ORDER BY a;" : ";"));
                const auto& columns = root->GetColumns().Items();
                UNIT_ASSERT_VALUES_EQUAL(columns.size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(columns[0].second, "z");
                UNIT_ASSERT_VALUES_EQUAL(columns[1].second, "a");
                UNIT_ASSERT_VALUES_EQUAL(root->GetQueryColumns(),
                    sorted ? TVector<TString>{} : (TVector<TString>{"z", "a"}));
            }
        }
    }

    Y_UNIT_TEST(SetProjectionOrderSurvivesTypeRecomputation) {
        for (const TString op : {"UNION ALL", "UNION", "INTERSECT", "EXCEPT"}) {
            TFixture f;
            auto root = f.Run("SELECT DISTINCT value AS z, id AS a FROM t " + op
                + " SELECT value AS z, a AS a FROM t ORDER BY a + 1 DESC, z LIMIT 2 OFFSET 1;");
            auto annotator = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
            TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
            UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok, f.ExprCtx.IssueManager.GetIssues().ToString());
            const auto& columns = root->GetColumns().Items();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(columns[0].second, "z");
            UNIT_ASSERT_VALUES_EQUAL(columns[1].second, "a");
            // Look up fields by IU identity: the annotated struct does not
            // retain the order in root's explicit result-column contract.
            const auto* row = root->GetInput()->Type->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
            UNIT_ASSERT_VALUES_EQUAL(FormatType(row->FindItemType(f.ExprCtx.GetIndexAsString(columns[0].first))), "Optional<String>");
            UNIT_ASSERT_VALUES_EQUAL(FormatType(row->FindItemType(f.ExprCtx.GetIndexAsString(columns[1].first))), "Int64");
            auto* sort = static_cast<TOpSort*>(f.Find(*root, EOperator::Sort).at(0));
            UNIT_ASSERT_VALUES_EQUAL(sort->GetSortElements().Items()[1].first, columns[0].first);
            UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Limit).size(), 1);
            f.Lower();
        }
    }

    // Recompute every operator type as well as validating IU ownership. This
    // catches mismatches between scalar annotations and relational result types.
    Y_UNIT_TEST(RelationalExpressionsLowerAndReannotate) {
        for (const TString sql : {
            "SELECT value, SUM(id) AS s, COUNT(DISTINCT a) FROM t GROUP BY value HAVING s > 0 ORDER BY s;",
            "SELECT a + 1 AS k, SUM(id) FROM t GROUP BY a + 1;",
            "SELECT a, GROUPING(a), SUM(id) FROM t GROUP BY ROLLUP(a);",
            "SELECT a, SUM(SUM(id)) OVER (), RANK() OVER (ORDER BY SUM(id)) FROM t GROUP BY a;",
            "SELECT id FROM t UNION ALL SELECT a AS id FROM t;",
            "SELECT id, id AS widened, value FROM t UNION ALL SELECT id, a AS widened, value FROM t;",
            "SELECT id, value FROM t UNION ALL SELECT id, value FROM t UNION ALL SELECT id, value FROM t;",
            "SELECT value FROM t INTERSECT SELECT value FROM t;",
            "SELECT l.id, (SELECT MAX(r.id) FROM t AS r WHERE r.id = l.id) FROM t AS l;",
            "SELECT l.id + (SELECT MAX(r.id) FROM t AS r WHERE r.id = l.id) "
                "+ (SELECT MAX(s.id) FROM t AS s WHERE s.a = l.a), l.id FROM t AS l;",
            "SELECT l.id, (SELECT (SELECT MAX(z.id) FROM t AS z WHERE z.id = l.id) "
                "FROM t AS r LIMIT 1) FROM t AS l;",
            "SELECT l.id FROM t AS l WHERE EXISTS (SELECT r.id FROM t AS r WHERE r.id = l.id);",
            "SELECT COUNT(*) FROM t AS l WHERE EXISTS (SELECT * FROM t AS r WHERE r.id = l.id AND r.a != l.a) "
                "AND NOT EXISTS (SELECT * FROM t AS r WHERE r.id = l.id);",
            "SELECT id FROM t WHERE id IN (SELECT id FROM t);"}) {
            TFixture f;
            auto root = f.Run(sql);
            auto annotator = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
            TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
            UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok,
                sql << ": " << f.ExprCtx.IssueManager.GetIssues().ToString());
            f.Lower();
        }
    }

    Y_UNIT_TEST(HavingFiltersWindowInput) {
        for (const TString sql : {
            "SELECT a, SUM(id) AS s, SUM(SUM(id)) OVER () AS total FROM t GROUP BY a HAVING SUM(id) > 10;",
            "SELECT a, SUM(id) AS s, SUM(SUM(id)) OVER () AS total FROM t GROUP BY a HAVING s > 10;",
            "SELECT a, SUM(id) + 1 AS s, RANK() OVER (ORDER BY a) AS r FROM t GROUP BY a HAVING s > 10;"}) {
            TFixture f;
            auto root = f.Run(sql);
            UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Filter).size(), 1);
            const auto windows = f.Find(*root, EOperator::Window);
            UNIT_ASSERT_VALUES_EQUAL(windows.size(), 1);
            size_t inputFilters = 0;
            for (const auto& item : IterateSubtree(static_cast<TOpWindow*>(windows.front())->GetInput().Get())) {
                inputFilters += item.Current->Kind == EOperator::Filter;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(inputFilters, 1, sql);
        }
    }

    // ORDER BY uses an unprojected computed value; the map must retain its input
    // and count literals must already be visible to later pushdown rules.
    Y_UNIT_TEST(ProjectionSortAndLimitKeepHiddenDependencies) {
        TFixture f;
        auto root = f.Run("PRAGMA YqlSelect = 'force'; SELECT id + 1 AS next FROM t WHERE id > 0 ORDER BY a + 2 DESC LIMIT 5 OFFSET 1;");
        UNIT_ASSERT_VALUES_EQUAL(root->GetColumns().Items().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(root->GetColumns().Items()[0].second, "next");
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Filter).size(), 1);
        auto* sort = static_cast<TOpSort*>(f.Find(*root, EOperator::Sort).at(0));
        UNIT_ASSERT(!sort->GetSortElements().Unordered().HasAny(root->GetOutputIUs()));
        auto* limit = static_cast<TOpLimit*>(f.Find(*root, EOperator::Limit).at(0));
        UNIT_ASSERT(limit->HasOffset());
        UNIT_ASSERT(limit->GetLimitCond().GetRawInputIUs().Empty());
        const auto count = limit->GetLimitCond().GetExpressionBody();
        UNIT_ASSERT_C(count->IsCallable("Uint64"), count->Content());
        UNIT_ASSERT_VALUES_EQUAL(count->Head().Content(), "5");
        const auto offset = limit->GetOffsetCond()->GetExpressionBody();
        UNIT_ASSERT_C(offset->IsCallable("Uint64"), offset->Content());
        UNIT_ASSERT_VALUES_EQUAL(offset->Head().Content(), "1");
    }

    // Check both RBO type recomputation and a second import from the same inputs
    // to detect consumed AST nodes or mutated annotation lambdas.
    Y_UNIT_TEST(SelectWithoutSourceCanBeReannotated) {
        TFixture f;
        auto root = f.Run("SELECT [1, 2][0u] AS v, CAST(3 AS Int64) + 2 AS n LIMIT 1;");
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::EmptySource).size(), 1);
        auto annotator = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
        TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
        UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok, f.ExprCtx.IssueManager.GetIssues().ToString());
        auto again = f.Lower();
        UNIT_ASSERT_VALUES_EQUAL(again->GetColumns().Items().size(), 2);
        for (const auto& [expression, annotation] : f.Annotations->Expressions) {
            Y_UNUSED(expression);
            CheckArguments(*annotation.Lambda);
            UNIT_ASSERT(annotation.GetType());
        }
    }

    // Reversed equality operands still form a key, while the remaining outer-join
    // condition must stay on the join rather than disappear or move to WHERE.
    Y_UNIT_TEST(SelfJoinExtractsKeysAndRetainsResidual) {
        TFixture f;
        auto root = f.Run("SELECT l.id, r.value FROM t AS l LEFT JOIN t AS r ON r.id = l.id AND r.a > 1;");
        auto* join = static_cast<TOpJoin*>(f.Find(*root, EOperator::Join).at(0));
        UNIT_ASSERT_VALUES_EQUAL(join->JoinKind, "Left");
        UNIT_ASSERT_VALUES_EQUAL(join->JoinKeys.Items().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(join->JoinFilters.size(), 1);
        UNIT_ASSERT(!join->GetLeftInput()->GetOutputIUs().HasAny(join->GetRightInput()->GetOutputIUs()));
    }

    // Shared computation and independent consumer identity are separate invariants:
    // one read should feed two Replicate outputs with disjoint IU sets.
    Y_UNIT_TEST(CteReferencesShareProducerAndHaveDisjointIds) {
        TFixture f;
        auto root = f.Run("WITH c(k) AS (SELECT id + 1 FROM t) "
            "SELECT l.k AS a, r.k AS b FROM c AS l JOIN c AS r ON l.k = r.k;");
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Source).size(), 1);
        auto replicateOutputs = f.Find(*root, EOperator::Replicate);
        UNIT_ASSERT_VALUES_EQUAL(replicateOutputs.size(), 2);
        UNIT_ASSERT(!replicateOutputs[0]->GetOutputIUs().HasAny(replicateOutputs[1]->GetOutputIUs()));
        auto* a = static_cast<TOpReplicate*>(replicateOutputs[0]);
        auto* b = static_cast<TOpReplicate*>(replicateOutputs[1]);
        UNIT_ASSERT_EQUAL(&a->GetReplicate(), &b->GetReplicate());
    }

    // Visible renames must not replace the stored column names used by the read.
    Y_UNIT_TEST(DerivedAndPhysicalColumnAliases) {
        TFixture f;
        auto root = f.Run("SELECT d.key FROM (SELECT key FROM t AS x(key, label, count)) AS d;");
        auto* read = static_cast<TOpRead*>(f.Find(*root, EOperator::Source).at(0));
        UNIT_ASSERT_VALUES_EQUAL(read->GetColumns().Size(), 3);
        TVector<TString> storedNames;
        for (const auto id : read->GetColumns()) {
            storedNames.push_back(root->PlanProps.InfoUnitRegistry.Get(id).GetColumnName());
        }
        UNIT_ASSERT_VALUES_EQUAL(storedNames, (TVector<TString>{"a", "id", "value"}));
    }

    // Presentation ordering is separate from catalog order; DISTINCT must emit
    // only its projected key IUs and exclude hidden input dependencies.
    Y_UNIT_TEST(StarPresentationAndDistinctKeys) {
        TFixture f;
        auto root = f.Run("SELECT * FROM t;");
        UNIT_ASSERT_VALUES_EQUAL(root->GetColumns().Items()[0].second, "a");
        auto ordered = f.Lower(true);
        UNIT_ASSERT_VALUES_EQUAL(ordered->GetColumns().Items()[0].second, "id");
        auto distinct = f.Run("SELECT DISTINCT value AS v FROM t ORDER BY v;");
        auto* agg = static_cast<TOpAggregate*>(f.Find(*distinct, EOperator::Aggregate).at(0));
        UNIT_ASSERT_VALUES_EQUAL(agg->GetOutputIUs().Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(distinct->GetOutputIUs().Size(), 1);
        auto* sort = static_cast<TOpSort*>(distinct->GetInput().Get());
        auto* projection = static_cast<TOpMap*>(sort->GetInput().Get());
        UNIT_ASSERT(projection->GetInput().Get() == agg);
        const auto output = distinct->GetColumns().Items().front().first;
        const auto& expression = projection->GetMapElements().Items().begin()->second.GetExpression();
        UNIT_ASSERT(projection->GetMapElements().Keys().Contains(output));
        UNIT_ASSERT(expression.IsColumnAccess());
        UNIT_ASSERT(expression.GetRawInputIUs() == agg->GetOutputIUs());
    }

    // Exercise differing output-side rules through the same ID/argument invariants.
    Y_UNIT_TEST(SemiCrossAndOuterJoinKinds) {
        for (const TString kind : {"LEFT SEMI", "RIGHT ONLY", "FULL", "EXCLUSION", "CROSS"}) {
            TFixture f;
            const auto projection = kind == "RIGHT ONLY" ? "r.id" : "l.id";
            auto root = f.Run(TStringBuilder() << "SELECT " << projection << " FROM t AS l " << kind
                << " JOIN t AS r" << (kind == "CROSS" ? ";" : " ON l.id = r.id;"));
            UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Join).size(), 1);
        }
    }

    // Reject unsupported modifiers and unavailable DISTINCT sort dependencies
    // without producing either a partial plan or a spurious type-error issue.
    Y_UNIT_TEST(UnsupportedSemanticsDoNotSilentlyDisappear) {
        for (const TString sql : {"SELECT l.id FROM t AS l JOIN ANY t AS r ON l.id = r.id;",
            "SELECT DISTINCT id FROM t ORDER BY value;", "SELECT id FROM t ASSUME ORDER BY id;"}) {
            TFixture f;
            UNIT_ASSERT_EXCEPTION(f.Run(sql), TNewYqlParserFallback);
            UNIT_ASSERT(f.ExprCtx.IssueManager.GetIssues().Empty());
        }
    }

    // Named query aliases must share a producer while their Replicate outputs
    // define disjoint IUs. Reimport also checks annotation/AST immutability.
    Y_UNIT_TEST(PreambleLambdasAndNamedQueriesLowerDirectly) {
        TFixture f;
        auto root = f.Run("$offset = 1; $inc = ($x) -> ($x + $offset); "
            "$q = (SELECT $inc(id) AS k FROM t); $alias = $q; "
            "$offset = 100; SELECT l.k, r.k FROM $q AS l JOIN $alias AS r ON l.k = r.k ORDER BY l.k LIMIT 2;");
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Source).size(), 1);
        const auto replicateOutputs = f.Find(*root, EOperator::Replicate);
        UNIT_ASSERT_VALUES_EQUAL(replicateOutputs.size(), 2);
        UNIT_ASSERT(!replicateOutputs[0]->GetOutputIUs().HasAny(replicateOutputs[1]->GetOutputIUs()));
        auto annotator = CreateTypeAnnotationTransformer(CreateExtCallableTypeAnnotationTransformer(f.TypeCtx, true), f.TypeCtx);
        TRBOContext ctx(f.KqpCtx, f.ExprCtx, f.TypeCtx, *annotator, *f.FuncRegistry);
        UNIT_ASSERT_C(root->ComputeTypes(ctx) == IGraphTransformer::TStatus::Ok, f.ExprCtx.IssueManager.GetIssues().ToString());
        auto again = f.Lower();
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*again, EOperator::Source).size(), 1);
    }

    Y_UNIT_TEST(PreambleQueriesComposeWithWithCtesAndDerivedTables) {
        TFixture f;
        auto root = f.Run("$q = SELECT id FROM t; $r = (SELECT id + 1 AS k FROM $q); "
            "WITH c AS (SELECT k FROM $r) SELECT d.k FROM (SELECT k FROM c) AS d WHERE d.k > 0;");
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Source).size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(root->GetColumns().Items()[0].second, "k");
        UNIT_ASSERT_VALUES_EQUAL(f.Find(*root, EOperator::Filter).size(), 1);
    }

}

} // namespace NKikimr::NKqp
