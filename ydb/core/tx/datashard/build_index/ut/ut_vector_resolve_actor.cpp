#include <ydb/core/tx/datashard/build_index/ut/ut_helpers.h>

#include <ydb/core/base/table_index.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/runtime/kqp_vector_index_levels_cache.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/tx/datashard/build_index/vector_resolve_actor.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
using namespace Tests;
using namespace NDataShard::NBuildIndex;
using namespace NTableIndex::NKMeans;
using Ydb::Table::VectorIndexSettings;

namespace {

const TString kDatabase = "/Root";
const TString kLevelTable = "/Root/table-level";
const TString kPrefixTable = "/Root/table-prefix";

struct TResolveTestEnv {
    TPortManager PortManager;
    TServer::TPtr Server;
    TTestActorRuntime& Runtime;
    TActorId Sender;

    TResolveTestEnv()
        : Server(new TServer(MakeSettings()))
        , Runtime(*Server->GetRuntime())
    {
        Runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NLog::PRI_DEBUG);
        Sender = Runtime.AllocateEdgeActor();
        InitRoot(Server, Sender);
    }

    TServerSettings MakeSettings() {
        TServerSettings settings(PortManager.GetPort(2134));
        settings.SetDomainName("Root");
        return settings;
    }

    void CreateTables(bool prefixed) {
        TShardedTableOptions options;
        options.EnableOutOfOrder(true);
        options.Shards(1);
        CreateLevelTable(Server, Sender, options);
        if (prefixed) {
            CreatePrefixTable(Server, Sender, options);
        }
    }

    void CreatePrefixSequence() {
        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        auto* tx = request->Record.MutableTransaction()->MutableModifyScheme();
        tx->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreateSequence);
        tx->SetWorkingDir(kPrefixTable);
        auto* sequence = tx->MutableSequence();
        sequence->SetName(IdColumnSequence);
        sequence->SetMinValue(-0x7FFFFFFFFFFFFFFFLL);
        sequence->SetMaxValue(-1);
        sequence->SetStartValue(static_cast<i64>(SetPostingParentFlag(1)));
        sequence->SetRestart(true);

        Runtime.Send(new IEventHandle(MakeTxProxyID(), Sender, request.Release()));
        auto response = Runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(Sender);
        const auto status = static_cast<TEvTxUserProxy::TResultStatus::EStatus>(response->Get()->Record.GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(status, TEvTxUserProxy::TResultStatus::ExecInProgress);
        WaitTxNotification(Server, Sender, response->Get()->Record.GetTxId());
    }

    void Upsert(const TString& sql) {
        ExecSQL(Server, Sender, sql);
    }

    TActorId CreateResolver(TVectorResolveSettings settings) {
        return Runtime.Register(CreateVectorResolveActor(std::move(settings)));
    }

    NKqp::TEvKqp::IVectorIndexLevelsCachePtr GetLevelsCache() {
        Runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(Runtime.GetNodeId(0)), Sender,
            new NKqp::TEvKqp::TEvGetVectorIndexLevelsCacheRequest()));
        auto response = Runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvGetVectorIndexLevelsCacheResponse>(Sender);
        return std::move(response->Get()->CachePtr);
    }

    THolder<TEvVectorResolveResponse> Resolve(const TActorId& resolver, ui64 requestId,
        TVector<TString> vectors, TVector<TSerializedCellVec> prefixes = {}, bool noNewPrefixes = false)
    {
        auto request = MakeHolder<TEvVectorResolveRequest>();
        request->RequestId = requestId;
        request->Vectors = std::move(vectors);
        request->Prefixes = std::move(prefixes);
        request->NoNewPrefixes = noNewPrefixes;
        Runtime.Send(new IEventHandle(resolver, Sender, request.Release()));

        auto response = Runtime.GrabEdgeEventRethrow<TEvVectorResolveResponse>(Sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->RequestId, requestId);
        UNIT_ASSERT_C(response->Get()->Success, response->Get()->Issues.ToOneLineString());
        return response->Release();
    }
};

TVectorResolveSettings MakeSettings(bool prefixed) {
    TVectorResolveSettings settings;
    settings.DatabaseName = kDatabase;
    settings.LevelTablePath = kLevelTable;
    if (prefixed) {
        settings.PrefixTablePath = kPrefixTable;
        settings.PrefixColumns = {"user"};
    }
    settings.IndexSettings.set_vector_dimension(2);
    settings.IndexSettings.set_vector_type(VectorIndexSettings::VECTOR_TYPE_UINT8);
    settings.IndexSettings.set_metric(VectorIndexSettings::DISTANCE_COSINE);
    return settings;
}

TString ClusterLiteral(ui64 id) {
    return TStringBuilder() << "Unwrap(CAST(\"" << id << "\" AS Uint64))";
}

TString LevelUpsertSql(const TVector<std::tuple<ui64, ui64, TString>>& rows) {
    TStringBuilder sql;
    sql << "UPSERT INTO `" << kLevelTable << "` (`" << ParentColumn << "`, `" << IdColumn << "`, `"
        << CentroidColumn << "`) VALUES ";
    for (size_t i = 0; i < rows.size(); ++i) {
        if (i) {
            sql << ", ";
        }
        sql << "(" << ClusterLiteral(std::get<0>(rows[i])) << ", "
            << ClusterLiteral(std::get<1>(rows[i])) << ", \""
            << std::get<2>(rows[i]) << "\")";
    }
    sql << ";";
    return sql;
}

TVector<TCell> StringCells(const TString& value, TString& storage) {
    storage = value;
    TVector<TCell> cells;
    cells.push_back(TCell(storage.data(), storage.size()));
    return cells;
}

TString CentroidA() {
    return "\\x10\\x00\\x02";
}

TString CentroidB() {
    return "\\x00\\x10\\x02";
}

} // namespace

Y_UNIT_TEST_SUITE(TVectorResolveActor) {

    Y_UNIT_TEST(NonPrefixed) {
        TResolveTestEnv env;
        env.CreateTables(false);

        env.Upsert(LevelUpsertSql({
            {0, 1, CentroidA()},
            {0, 2, CentroidB()},
            {1, SetPostingParentFlag(11), CentroidA()},
            {1, SetPostingParentFlag(12), CentroidB()},
            {2, SetPostingParentFlag(21), CentroidA()},
            {2, SetPostingParentFlag(22), CentroidB()},
        }));

        auto resolver = env.CreateResolver(MakeSettings(false));
        auto response = env.Resolve(resolver, 1, {
            "\x18\x01\x02", // close to A
            "\x01\x18\x02", // close to B
        });

        UNIT_ASSERT_VALUES_EQUAL(response->Clusters.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0][0], SetPostingParentFlag(11));
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1][0], SetPostingParentFlag(22));
    }

    Y_UNIT_TEST(LegacyTiesUseIndependentPaths) {
        TResolveTestEnv env;
        env.CreateTables(false);
        const TString equidistant = "\x08\x08\x02";

        env.Upsert(LevelUpsertSql({
            {0, 1, CentroidA()},
            {0, 2, CentroidB()},
            {1, SetPostingParentFlag(11), CentroidA()},
            {2, SetPostingParentFlag(21), "\\x08\\x08\\x02"},
        }));

        auto settings = MakeSettings(false);
        const auto stableResponse = env.Resolve(env.CreateResolver(settings), 1, {equidistant});
        UNIT_ASSERT_VALUES_EQUAL(stableResponse->Clusters.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stableResponse->Clusters[0].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stableResponse->Clusters[0][0], SetPostingParentFlag(21));

        settings.IncludeLegacyTies = true;
        auto resolver = env.CreateResolver(std::move(settings));
        auto response = env.Resolve(resolver, 1, {equidistant, "\x18\x01\x02"});

        UNIT_ASSERT_VALUES_EQUAL(response->Clusters.size(), 2);
        const TVector<TClusterId> tiedParents{SetPostingParentFlag(11), SetPostingParentFlag(21)};
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0], tiedParents);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1][0], SetPostingParentFlag(11));
    }

    Y_UNIT_TEST(LegacyTiesKeepOverlapBoundary) {
        TResolveTestEnv env;
        env.CreateTables(false);
        const TString equidistant = "\x08\x08\x02";

        env.Upsert(LevelUpsertSql({
            {0, 1, CentroidA()},
            {0, 2, CentroidB()},
            {1, 11, CentroidA()},
            {1, 12, CentroidA()},
            {1, 13, CentroidA()},
            {2, SetPostingParentFlag(21), "\\x08\\x08\\x02"},
            {11, SetPostingParentFlag(111), "\\x08\\x08\\x02"},
            {12, SetPostingParentFlag(112), CentroidB()},
            {13, SetPostingParentFlag(113), "\\x08\\x08\\x02"},
        }));

        auto settings = MakeSettings(false);
        settings.OverlapClusters = 2;
        settings.IncludeLegacyTies = true;
        auto resolver = env.CreateResolver(std::move(settings));
        auto response = env.Resolve(resolver, 1, {equidistant});

        // The build can retain parent 12 at the overlap cutoff. Its descendant
        // must survive even when other paths lead to closer posting parents.
        const TVector<TClusterId> postingParents{
            SetPostingParentFlag(21),
            SetPostingParentFlag(111),
            SetPostingParentFlag(112),
            SetPostingParentFlag(113),
        };
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0], postingParents);
    }

    Y_UNIT_TEST(Prefixed) {
        TResolveTestEnv env;
        env.CreateTables(true);
        env.CreatePrefixSequence();

        env.Upsert(LevelUpsertSql({
            {10, SetPostingParentFlag(31), CentroidA()},
            {10, SetPostingParentFlag(32), CentroidB()},
        }));
        env.Upsert(TStringBuilder()
            << "UPSERT INTO `" << kPrefixTable << "` (`user`, `" << IdColumn << "`) VALUES "
            << "(\"a\", " << ClusterLiteral(10) << "), "
            << "(\"b\", " << ClusterLiteral(SetPostingParentFlag(20)) << ");");

        auto resolver = env.CreateResolver(MakeSettings(true));

        TVector<TSerializedCellVec> prefixes;
        auto addPrefix = [&](const TString& value) {
            TString storage;
            prefixes.emplace_back(StringCells(value, storage));
        };

        addPrefix("a");
        addPrefix("b");
        addPrefix("c");
        addPrefix("c");

        auto response = env.Resolve(resolver, 2, {
            "\x18\x01\x02", // prefix a, close to A
            "\x01\x18\x02", // prefix b, direct posting parent
            "\x18\x01\x02", // prefix c, new prefix
            "\x01\x18\x02", // prefix c again, must reuse the same new ID
        }, prefixes);

        UNIT_ASSERT_VALUES_EQUAL(response->Clusters.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0][0], SetPostingParentFlag(31));
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1][0], SetPostingParentFlag(20));
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[2].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[2][0], static_cast<ui64>(SetPostingParentFlag(1)));
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[3].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[3][0], response->Clusters[2][0]);
    }

    Y_UNIT_TEST(PrefixedExistingPrefixIsNotChanged) {
        TResolveTestEnv env;
        env.CreateTables(true);
        env.CreatePrefixSequence();

        env.Upsert(LevelUpsertSql({
            {10, SetPostingParentFlag(31), CentroidA()},
        }));
        env.Upsert(TStringBuilder()
            << "UPSERT INTO `" << kPrefixTable << "` (`user`, `" << IdColumn << "`) VALUES "
            << "(\"a\", " << ClusterLiteral(10) << ");");

        auto resolver = env.CreateResolver(MakeSettings(true));

        TString prefix = "a";
        TVector<TSerializedCellVec> prefixes;
        prefixes.emplace_back(TVector<TCell>{TCell(prefix.data(), prefix.size())});

        auto response = env.Resolve(resolver, 3, {"\x18\x01\x02"}, prefixes);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0][0], SetPostingParentFlag(31));
    }

    // NoNewPrefixes must not allocate ids for prefixes that are absent from the
    // prefix table. Resolved rows keep their clusters, everything else is
    // simply skipped (no error, no sequence call, no NewPrefixes).
    Y_UNIT_TEST(PrefixedNoNewPrefixes) {
        TResolveTestEnv env;
        env.CreateTables(true);
        env.CreatePrefixSequence();

        env.Upsert(LevelUpsertSql({
            {10, SetPostingParentFlag(31), CentroidA()},
            {10, SetPostingParentFlag(32), CentroidB()},
        }));
        env.Upsert(TStringBuilder()
            << "UPSERT INTO `" << kPrefixTable << "` (`user`, `" << IdColumn << "`) VALUES "
            << "(\"a\", " << ClusterLiteral(10) << ");");

        auto resolver = env.CreateResolver(MakeSettings(true));

        TVector<TSerializedCellVec> prefixes;
        auto addPrefix = [&](const TString& value) {
            TString storage;
            prefixes.emplace_back(StringCells(value, storage));
        };

        addPrefix("a");       // existing prefix, resolves normally
        addPrefix("missing"); // missing prefix with a non-empty vector
        addPrefix("missing"); // missing prefix with an empty vector
        addPrefix("other");   // missing prefix used only by an empty vector

        auto response = env.Resolve(resolver, 5, {
            "\x18\x01\x02", // prefix a, close to A
            "\x18\x01\x02", // missing prefix, must be skipped
            "",             // missing prefix, empty vector
            "",             // another missing prefix, empty vector
        }, prefixes, /*noNewPrefixes=*/true);

        UNIT_ASSERT_VALUES_EQUAL(response->Clusters.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0][0], SetPostingParentFlag(31));
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1].size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[2].size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[3].size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(response->NewPrefixes.size(), 0);
    }

    // An empty (NULL) vector has no clusters even when its prefix already points
    // at a posting parent, and it must not allocate a prefix id of its own.
    Y_UNIT_TEST(PrefixedEmptyVectorsHaveNoClusters) {
        TResolveTestEnv env;
        env.CreateTables(true);
        env.CreatePrefixSequence();

        env.Upsert(LevelUpsertSql({
            {10, SetPostingParentFlag(31), CentroidA()},
        }));
        env.Upsert(TStringBuilder()
            << "UPSERT INTO `" << kPrefixTable << "` (`user`, `" << IdColumn << "`) VALUES "
            << "(\"a\", " << ClusterLiteral(10) << "), "
            << "(\"b\", " << ClusterLiteral(SetPostingParentFlag(20)) << ");");

        auto resolver = env.CreateResolver(MakeSettings(true));

        TVector<TSerializedCellVec> prefixes;
        auto addPrefix = [&](const TString& value) {
            TString storage;
            prefixes.emplace_back(StringCells(value, storage));
        };

        addPrefix("b"); // existing prefix, direct posting parent
        addPrefix("b");
        addPrefix("c"); // new prefix, reused by an empty vector
        addPrefix("c");
        addPrefix("d"); // new prefix used by an empty vector only

        auto response = env.Resolve(resolver, 4, {
            "",             // prefix b, empty vector
            "\x01\x18\x02", // prefix b, close to B
            "",             // prefix c, empty vector
            "\x18\x01\x02", // prefix c, close to A
            "",             // prefix d, empty vector
        }, prefixes);

        UNIT_ASSERT_VALUES_EQUAL(response->Clusters.size(), 5);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0].size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1][0], SetPostingParentFlag(20));
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[2].size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[3].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[4].size(), 0);

        // Only the prefix of the non-empty vector gets a fresh id.
        UNIT_ASSERT_VALUES_EQUAL(response->NewPrefixes.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->NewPrefixes[0].Prefix.GetBuffer(), prefixes[2].GetBuffer());
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[3][0], response->NewPrefixes[0].Id);
    }

    Y_UNIT_TEST(LevelTableCacheSortsRowsByClusterId) {
        auto cache = MakeIntrusive<NKqp::TVectorIndexLevelsCache>();
        cache->SetMaxBytes(1 << 20);
        const TPathId tableId(1, 1);
        const TString key = TSerializedCellVec::Serialize({TCell::Make(ui64(0))});
        auto data = MakeIntrusive<NKqp::TEvKqp::TCachedLevelTableData>();
        const TString first("\x10\x00\x02", 3);
        const TString second("\x00\x10\x02", 3);
        const TCell secondRow[] = {TCell::Make(ui64(2)), TCell(second.data(), second.size())};
        const TCell firstRow[] = {TCell::Make(ui64(1)), TCell(first.data(), first.size())};
        data->BatchRows.Append(secondRow);
        data->BatchRows.Append(firstRow);
        cache->Put(tableId, key, std::move(data));

        const auto cached = cache->Get(tableId, key);
        UNIT_ASSERT(cached);
        UNIT_ASSERT_VALUES_EQUAL(cached->BatchRows.Size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(cached->BatchRows[0][0].AsValue<ui64>(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cached->BatchRows[0][1].AsBuf(), first);
        UNIT_ASSERT_VALUES_EQUAL(cached->BatchRows[1][0].AsValue<ui64>(), 2);
        UNIT_ASSERT_VALUES_EQUAL(cached->BatchRows[1][1].AsBuf(), second);
    }

    Y_UNIT_TEST(LevelTableCache) {
        TResolveTestEnv env;
        env.CreateTables(false);

        env.Upsert(LevelUpsertSql({
            {0, 1, CentroidA()},
            {0, 2, CentroidB()},
            {1, SetPostingParentFlag(11), CentroidA()},
            {1, SetPostingParentFlag(12), CentroidB()},
            {2, SetPostingParentFlag(21), CentroidA()},
            {2, SetPostingParentFlag(22), CentroidB()},
        }));

        auto resolver = env.CreateResolver(MakeSettings(false));

        // The resolver asks KqpProxyService for the shared levels cache in
        // Bootstrap. Provision the same cache here because in tests the
        // maintainer that normally does that only allocates it over time.
        auto cache = env.GetLevelsCache();
        UNIT_ASSERT(cache);
        static_cast<NKqp::TVectorIndexLevelsCache*>(cache.Get())->SetMaxBytes(1 << 20);

        const TVector<TString> vectors = {
            "\x18\x01\x02", // close to A
            "\x01\x18\x02", // close to B
        };

        // The cache pointer and the level table PathId (learned from the first
        // level read) may arrive in any order, so keep resolving until the
        // actor has cached something.
        ui64 requestId = 10;
        for (ui32 attempt = 0; attempt < 5 && cache->Size() == 0; ++attempt) {
            auto response = env.Resolve(resolver, requestId++, vectors);
            UNIT_ASSERT_VALUES_EQUAL(response->Clusters.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0].size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0][0], SetPostingParentFlag(11));
            UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1].size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1][0], SetPostingParentFlag(22));
        }
        UNIT_ASSERT_C(cache->Size() > 0, "Level table rows were not cached");

        // Every parent of this tree is cached now, so resolving the same
        // vectors must not read the level table at all.
        size_t levelReads = 0;
        env.Runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvReadTableRangeRequest::EventType) {
                ++levelReads;
            }
            return false;
        });

        auto response = env.Resolve(resolver, requestId++, vectors);
        env.Runtime.SetEventFilter(TTestActorRuntimeBase::TEventFilter());

        UNIT_ASSERT_VALUES_EQUAL(response->Clusters.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[0][0], SetPostingParentFlag(11));
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Clusters[1][0], SetPostingParentFlag(22));
        UNIT_ASSERT_VALUES_EQUAL(levelReads, 0u);
    }
}

} // namespace NKikimr
