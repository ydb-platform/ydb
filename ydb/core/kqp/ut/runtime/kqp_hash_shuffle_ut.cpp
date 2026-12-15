#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/expr_nodes/kqp_expr_nodes.h>
#include <ydb/core/kqp/opt/kqp_opt_hash_func_propagate_transformer.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

#include <yql/essentials/core/yql_gc_transformer.h>

#include <util/system/fs.h>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

Y_UNIT_TEST_SUITE(HashShuffle) {

    Y_UNIT_TEST(PropagationPreservesSharedStagesAcrossGc) {
        using namespace NYql;
        using namespace NYql::NNodes;

        TExprContext ctx;
        const auto pos = ctx.AppendPosition({});
        ctx.GcConfig.Settings.NodeCountThreshold = 1;
        auto config = MakeIntrusive<TKikimrConfiguration>();
        config->OptShuffleElimination = true;
        config->HashShuffleFuncType = NDq::EHashShuffleFuncType::HashV2;
        auto transformer = CreateKqpTxsHashFuncPropagateTransformer(config);
        auto gc = CreateGcNodeTransformer();
        const auto checkLifetimes = [&] {
            for (const auto& node : ctx.ExprNodes) {
                UNIT_ASSERT(!node->Dead() || node->UseCount() == 0);
            }
        };
        const auto collect = [&](TExprNode::TPtr& root) {
            checkLifetimes();
            gc->Rewind();
            UNIT_ASSERT(InstantTransform(*gc, root, ctx) == IGraphTransformer::TStatus::Ok);
            checkLifetimes();
        };

        TExprNode::TPtr query;
        {
            // Only graph structure is needed by hash propagation; annotation belongs to the outer pipeline.
            const auto makeStage = [&](TExprNode::TListType inputs) {
                return Build<TDqPhyStage>(ctx, pos)
                    .Inputs(ctx.NewList(pos, std::move(inputs)))
                    .Program(ctx.NewLambda(pos, ctx.NewArguments(pos, {}), ctx.NewCallable(pos, "Void", {})))
                    .Settings().Build()
                    .Done();
            };
            const auto source = makeStage({});
            const auto output = Build<TDqOutput>(ctx, pos).Stage(source).Index().Build("0").Done();
            const auto shuffle = Build<TDqCnHashShuffle>(ctx, pos)
                .Output(output).KeyColumns().Add().Build("key").Build().Done();
            const auto left = makeStage({shuffle.Ptr()});
            const auto map = Build<TDqCnMap>(ctx, pos)
                .Output().Stage(left).Index().Build("0").Build().Done();
            const auto explicitShuffle = Build<TDqCnHashShuffle>(ctx, pos)
                .InitFrom(shuffle).UseSpilling().Build(true)
                .HashFunc().Build(ToString(NDq::EHashShuffleFuncType::HashV1)).Done();
            const auto right = makeStage({map.Ptr(), explicitShuffle.Ptr()});
            const auto result = Build<TDqCnUnionAll>(ctx, pos)
                .Output().Stage(right).Index().Build("0").Build().Done();
            const auto tx = Build<TKqpPhysicalTx>(ctx, pos)
                .Stages().Add({source, left, right}).Build()
                .Results().Add(result).Build()
                .ParamBindings().Build()
                .Settings().Build().Done();
            query = Build<TKqpPhysicalQuery>(ctx, pos)
                .Transactions().Add({tx, tx}).Build()
                .Results().Build().Settings().Build().Done().Ptr();
        }

        for (size_t iteration = 0; iteration < 10; ++iteration) {
            collect(query);
            auto original = query;
            const auto collections = ctx.GcConfig.Statistics.CollectCount;
            transformer->Rewind();
            UNIT_ASSERT(transformer->Transform(original, query, ctx) == IGraphTransformer::TStatus::Ok);
            UNIT_ASSERT_VALUES_EQUAL(ctx.GcConfig.Statistics.CollectCount, collections);
            if (iteration == 0) {
                const auto oldShuffle = TKqpPhysicalQuery(original).Transactions().Item(0)
                    .Stages().Item(1).Inputs().Item(0).Cast<TDqCnHashShuffle>();
                UNIT_ASSERT(!oldShuffle.HashFunc());
            }
            original.Reset();
            collect(query);
            for (const auto& tx : TKqpPhysicalQuery(query).Transactions()) {
                const auto source = tx.Stages().Item(0);
                const auto left = tx.Stages().Item(1).Inputs().Item(0).Cast<TDqCnHashShuffle>();
                const auto right = tx.Stages().Item(2);
                UNIT_ASSERT(left.Output().Stage().Raw() == source.Raw());
                UNIT_ASSERT(right.Inputs().Item(0).Cast<TDqCnMap>().Output().Stage().Raw() == tx.Stages().Item(1).Raw());
                const auto explicitShuffle = right.Inputs().Item(1).Cast<TDqCnHashShuffle>();
                UNIT_ASSERT(explicitShuffle.Output().Stage().Raw() == source.Raw());
                UNIT_ASSERT_VALUES_EQUAL(left.HashFunc().Cast().Value(), ToString(NDq::EHashShuffleFuncType::HashV2));
                // stable-26-3-1 overwrites explicit hashes with the propagated stage hash.
                UNIT_ASSERT_VALUES_EQUAL(explicitShuffle.HashFunc().Cast().Value(), ToString(NDq::EHashShuffleFuncType::HashV2));
                UNIT_ASSERT_VALUES_EQUAL(left.UseSpilling().Cast().Value(), "0");
                UNIT_ASSERT_VALUES_EQUAL(explicitShuffle.UseSpilling().Cast().Value(), "1");
                UNIT_ASSERT(tx.Results().Item(0).Cast<TDqCnUnionAll>().Output().Stage().Raw() == right.Raw());
            }
        }
        query.Reset();
        collect(query);
        UNIT_ASSERT(ctx.ExprNodes.empty());
    }

    void RunHashShuffleCompatibility(bool shuffleElimination, bool hashV2) {
        TKikimrSettings settings;

        settings.AppConfig.MutableTableServiceConfig()->SetDefaultEnableShuffleElimination(shuffleElimination);
        settings.AppConfig.MutableTableServiceConfig()->SetDefaultHashShuffleFuncType(
            hashV2 ? NKikimrConfig::TTableServiceConfig_EHashKind_HASH_V2
                   : NKikimrConfig::TTableServiceConfig_EHashKind_HASH_V1
        );
        settings.AppConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableSpillingNodes("All");
        settings.AppConfig.MutableTableServiceConfig()->SetEnableQueryServiceSpilling(true);
        settings.AppConfig.MutableTableServiceConfig()->SetBlockChannelsMode(NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_AUTO);

        TKikimrRunner kikimr(settings);

        // we need following:
        //
        // 1. hash join
        // 2. scalar input (forced by scalar combiner) and possible block input (propagated from CS read)
        // 3. optional field in shuffle (caused by left join)
        //
        // HashV1 should prevent block propagation (both inputs are scalar)
        // HashV2 should provide correct answer in case of scalar vs block shuffles

        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        {
            const TString query = R"(
                CREATE TABLE `/Root/Table1` (
                    k1 Uint32 NOT NULL,
                    k2 Uint32,
                    PRIMARY KEY (k1)
                )
                PARTITION BY HASH (k1)
                WITH (STORE = COLUMN, PARTITION_COUNT = 4);
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            const TString query = R"(
                CREATE TABLE `/Root/Table2` (
                    k2 Uint32,
                    k3 Uint32 NOT NULL,
                    PRIMARY KEY (k3)
                )
                PARTITION BY HASH (k3)
                WITH (STORE = COLUMN, PARTITION_COUNT = 4);
            )";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = session.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/Table1` (k1, k2) VALUES (0, 1), (1, 1), (2, 2), (3, 2), (4, 3), (5, 3), (6, 4), (7, 5);
            )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            auto result = session.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/Table2` (k2, k3) VALUES (1, 1), (2, 2), (3, 3), (5, 4), (6, 5), (7, 6);
            )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
        {
            TString query = R"(
                PRAGMA ydb.OptimizerHints = 'JoinType(t1 t2 Shuffle)';
                SELECT SUM(t2.k3) FROM (
                    SELECT COUNT(*) as cnt, k2 FROM `/Root/Table1` GROUP BY k1, k2
                ) as t1 LEFT JOIN `/Root/Table2` as t2 on t1.k2 = t2.k2
            )";

            NYdb::NTable::TExecDataQuerySettings settings;
            settings.CollectQueryStats(ECollectQueryStatsMode::Full);
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), settings).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            Cerr << *result.GetStats()->GetAst() << Endl;
            CompareYson(FormatResultSetYson(result.GetResultSet(0)), R"([[[16u]]])");
        }
    }

    Y_UNIT_TEST_QUAD(Compatibility, ShuffleElimination, HashV2) {
        RunHashShuffleCompatibility(ShuffleElimination, HashV2);
    }


} // suite

} // namespace NKqp
} // namespace NKikimr
