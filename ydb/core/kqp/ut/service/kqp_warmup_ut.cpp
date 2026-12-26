#include <atomic>

#include <ydb/core/kqp/ut/common/kqp_compile_cache_helpers.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/compile_service/kqp_warmup_compile_actor.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/library/ydb_issue/proto/issue_id.pb.h>
#include <ydb/library/yql/public/ydb_issue/ydb_issue_message.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/library/aclib/aclib.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <util/stream/str.h>
#include <util/string/split.h>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

namespace {
    Ydb::StatusIds::StatusCode ExecuteQueryWithToken(TTestActorRuntime& runtime, ui32 nodeIndex,
        const NACLib::TUserToken& token, const TString& query, Ydb::ResultSet* result = nullptr)
    {
        auto edge = runtime.AllocateEdgeActor(nodeIndex);
        auto event = NActors::MakeEventUnique<TEvKqp::TEvQueryRequest>();
        event->Record.SetUserToken(token.SerializeAsString());
        auto& request = *event->Record.MutableRequest();
        request.SetDatabase("/Root");
        request.SetQuery(query);
        request.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        request.SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
        request.SetSyntax(Ydb::Query::SYNTAX_YQL_V1);
        request.SetUsePublicResponseDataFormat(result != nullptr);
        request.MutableQueryCachePolicy()->set_keep_in_cache(true);
        request.MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
        request.MutableTxControl()->set_commit_tx(true);
        runtime.Send(IEventHandle::Create(MakeKqpProxyID(runtime.GetNodeId(nodeIndex)), edge,
            event.release()), nodeIndex);
        auto response = runtime.GrabEdgeEvent<TEvKqp::TEvQueryResponse>(edge, TDuration::Seconds(10));
        UNIT_ASSERT(response);
        if (result) {
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS,
                response->Get()->Record.GetResponse().DebugString());
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetResponse().YdbResultsSize(), 1);
            *result = response->Get()->Record.GetResponse().GetYdbResults(0);
        }
        return response->Get()->Record.GetYdbStatus();
    }

    struct TCompileCacheEntry {
        TString QueryId;
        TString Query;
        TString UserSID;
    };

    void GrantPermissions(TKikimrRunner& kikimr, const TString& path, const TVector<TString>& userSids, bool isThreadLocked) {
        auto getDriver = [&] {
            TDriverConfig driverConfig;
            driverConfig
                .SetEndpoint(kikimr.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken("root@builtin");
            return NYdb::TDriver(driverConfig);
        };
        auto driver = isThreadLocked ? kikimr.RunCall(getDriver) : getDriver();

        auto schemeClient = NYdb::NScheme::TSchemeClient(driver);

        for (const auto& userSid : userSids) {
            auto doModify = [&] {
                NYdb::NScheme::TPermissions permissions(userSid + "@builtin",
                    {"ydb.generic.read", "ydb.generic.write"}
                );
                return schemeClient.ModifyPermissions(path,
                    NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(permissions)
                ).ExtractValueSync();
            };
            auto result = isThreadLocked ? kikimr.RunCall(doModify) : doModify();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed to grant permissions for user " << userSid << ": " << result.GetIssues().ToString());
        }
    }

    TDataQueryResult ExecuteQueryWithCache(TKikimrRunner& kikimr, const TString& userSid,
                                           const TString& query, bool isThreadLocked) {
        auto impl = [&] {
            TDriverConfig driverConfig;
            driverConfig
                .SetEndpoint(kikimr.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken(userSid + "@builtin");

            auto driver = NYdb::TDriver(driverConfig);
            auto db = NYdb::NTable::TTableClient(driver);

            auto sessionResult = db.CreateSession().GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(sessionResult.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed to create session for user " << userSid << ": " << sessionResult.GetIssues().ToString());

            auto session = sessionResult.GetSession();
            TExecDataQuerySettings settings;
            settings.KeepInQueryCache(true);

            return session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
        };
        return isThreadLocked ? kikimr.RunCall(impl) : impl();
    }

    TDataQueryResult ExecuteQueryWithCache(TKikimrRunner& kikimr, const TString& userSid,
                                           const TString& query, const TParams& params, bool isThreadLocked) {
        auto impl = [&] {
            TDriverConfig driverConfig;
            driverConfig
                .SetEndpoint(kikimr.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken(userSid + "@builtin");

            auto driver = NYdb::TDriver(driverConfig);
            auto db = NYdb::NTable::TTableClient(driver);

            auto sessionResult = db.CreateSession().GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(sessionResult.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed to create session for user " << userSid << ": " << sessionResult.GetIssues().ToString());

            auto session = sessionResult.GetSession();
            TExecDataQuerySettings settings;
            settings.KeepInQueryCache(true);

            return session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), params, settings).ExtractValueSync();
        };
        return isThreadLocked ? kikimr.RunCall(impl) : impl();
    }

    void FillCache(TKikimrRunner& kikimr, const TVector<TString>& userSids, bool isThreadLocked) {
        ui32 key = 0;
        for (const auto& userSid : userSids) {
            TString queryNoParams = TStringBuilder()
                << "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = " << key << ";";

            auto result = ExecuteQueryWithCache(kikimr, userSid, queryNoParams, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed for user " << userSid << ": " << result.GetIssues().ToString());

            // Query with single parameter
            TString queryWithParam = "DECLARE $key AS Uint32; SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = $key;";

            auto params = TParamsBuilder()
                .AddParam("$key")
                    .Uint32(key)
                    .Build()
                .Build();

            auto resultWithParam = ExecuteQueryWithCache(kikimr, userSid, queryWithParam, params, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(resultWithParam.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed parameterized query for user " << userSid << ": " << resultWithParam.GetIssues().ToString());

            // Query with multiple parameters
            TString queryMultiParams = "DECLARE $key AS Uint32; DECLARE $value AS String; "
                "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = $key OR Value = $value;";

            auto paramsMulti = TParamsBuilder()
                .AddParam("$key")
                    .Uint32(key)
                    .Build()
                .AddParam("$value")
                    .String("Value" + ToString(key))
                    .Build()
                .Build();

            auto resultMultiParams = ExecuteQueryWithCache(kikimr, userSid, queryMultiParams, paramsMulti, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(resultMultiParams.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed multi-param query for user " << userSid << ": " << resultMultiParams.GetIssues().ToString());

            // UPSERT query
            TString queryUpsert = "DECLARE $key AS Uint32; DECLARE $value AS String; "
                "UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES ($key, $value);";

            auto paramsUpsert = TParamsBuilder()
                .AddParam("$key")
                    .Uint32(key + 1000)
                    .Build()
                .AddParam("$value")
                    .String("UpsertValue" + ToString(key))
                    .Build()
                .Build();

            auto resultUpsert = ExecuteQueryWithCache(kikimr, userSid, queryUpsert, paramsUpsert, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(resultUpsert.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed UPSERT query for user " << userSid << ": " << resultUpsert.GetIssues().ToString());

            // UPDATE query
            TString queryUpdate = "DECLARE $key AS Uint32; DECLARE $newValue AS String; "
                "UPDATE `/Root/KeyValue` SET Value = $newValue WHERE Key = $key;";

            auto paramsUpdate = TParamsBuilder()
                .AddParam("$key")
                    .Uint32(key)
                    .Build()
                .AddParam("$newValue")
                    .String("Updated" + ToString(key))
                    .Build()
                .Build();

            auto resultUpdate = ExecuteQueryWithCache(kikimr, userSid, queryUpdate, paramsUpdate, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(resultUpdate.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed UPDATE query for user " << userSid << ": " << resultUpdate.GetIssues().ToString());

            // Query with Optional parameter
            TString queryOptional = "DECLARE $key AS Uint32?; "
                "SELECT Key, Value FROM `/Root/KeyValue` WHERE $key IS NULL OR Key = $key;";

            auto paramsOptional = TParamsBuilder()
                .AddParam("$key")
                    .OptionalUint32(key)
                    .Build()
                .Build();

            auto resultOptional = ExecuteQueryWithCache(kikimr, userSid, queryOptional, paramsOptional, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(resultOptional.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed Optional query for user " << userSid << ": " << resultOptional.GetIssues().ToString());

            TString queryDiffTypes = "DECLARE $uint64Param AS Uint64; DECLARE $boolParam AS Bool; "
                "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key < $uint64Param AND $boolParam;";

            auto paramsDiffTypes = TParamsBuilder()
                .AddParam("$uint64Param")
                    .Uint64(key + 100)
                    .Build()
                .AddParam("$boolParam")
                    .Bool(true)
                    .Build()
                .Build();

            auto resultDiffTypes = ExecuteQueryWithCache(kikimr, userSid, queryDiffTypes, paramsDiffTypes, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(resultDiffTypes.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed different types query for user " << userSid << ": " << resultDiffTypes.GetIssues().ToString());

            key++;
        }
    }

    void FillCacheWithImplicitParams(TKikimrRunner& kikimr, const TVector<TString>& userSids, bool isThreadLocked) {
        ui32 key = 0;
        for (const auto& userSid : userSids) {
            TString queryImplicit = "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = $key;";

            auto paramsImplicit = TParamsBuilder()
                .AddParam("$key")
                    .Uint32(key)
                    .Build()
                .Build();

            auto resultImplicit = ExecuteQueryWithCache(kikimr, userSid, queryImplicit, paramsImplicit, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(resultImplicit.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed implicit parameterized query for user " << userSid << ": " << resultImplicit.GetIssues().ToString());

            // Another implicitly parameterized query with different parameter type
            TString queryImplicitInt32 = "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = $key;";

            auto paramsImplicitInt32 = TParamsBuilder()
                .AddParam("$key")
                    .Int32(static_cast<i32>(key))
                    .Build()
                .Build();

            auto resultImplicitInt32 = ExecuteQueryWithCache(kikimr, userSid, queryImplicitInt32, paramsImplicitInt32, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(resultImplicitInt32.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed implicit Int32 parameterized query for user " << userSid << ": " << resultImplicitInt32.GetIssues().ToString());

            // Implicitly parameterized query with multiple parameters
            TString queryImplicitMulti = "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = $key OR Value = $value;";

            auto paramsImplicitMulti = TParamsBuilder()
                .AddParam("$key")
                    .Uint32(key)
                    .Build()
                .AddParam("$value")
                    .String("Value" + ToString(key))
                    .Build()
                .Build();

            auto resultImplicitMulti = ExecuteQueryWithCache(kikimr, userSid, queryImplicitMulti, paramsImplicitMulti, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(resultImplicitMulti.GetStatus(), NYdb::EStatus::SUCCESS,
                "Failed implicit multi-param query for user " << userSid << ": " << resultImplicitMulti.GetIssues().ToString());

            key++;
        }
    }

    TVector<TCompileCacheEntry> GetCompileCacheEntries(TKikimrRunner& kikimr, bool isThreadLocked) {
        auto getDb = [&] { return kikimr.GetTableClient(); };
        auto db = isThreadLocked ? kikimr.RunCall(getDb) : getDb();

        auto getSession = [&] { return db.CreateSession().GetValueSync().GetSession(); };
        auto session = isThreadLocked ? kikimr.RunCall(getSession) : getSession();

        auto doQuery = [&] {
            return session.ExecuteDataQuery(
                "SELECT QueryId, Query, UserSID FROM `/Root/.sys/compile_cache_queries` ORDER BY AccessCount DESC",
                TTxControl::BeginTx().CommitTx()
            ).ExtractValueSync();
        };
        auto result = isThreadLocked ? kikimr.RunCall(doQuery) : doQuery();

        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);

        auto resultSet = result.GetResultSet(0);
        TResultSetParser parser(resultSet);
        TVector<TCompileCacheEntry> entries;
        while (parser.TryNextRow()) {
            TCompileCacheEntry entry;
            entry.QueryId = *parser.ColumnParser("QueryId").GetOptionalUtf8();
            entry.Query = *parser.ColumnParser("Query").GetOptionalUtf8();
            entry.UserSID = *parser.ColumnParser("UserSID").GetOptionalUtf8();
            entries.push_back(std::move(entry));
        }

        return entries;
    }

    THashSet<TString> GetLocalCacheUserSids(
        TTestActorRuntime& runtime,
        ui32 nodeIndex,
        const TString& tenantName)
    {
        auto response = NTest::ListQueryCache(runtime, nodeIndex, tenantName);
        THashSet<TString> userSids;
        for (const auto& query : response->Get()->Record.GetCacheCacheQueries()) {
            userSids.insert(query.GetUserSID());
        }
        return userSids;
    }

    // QueryId -> AccessCount of the entries in one node's compile cache.
    THashMap<TString, ui64> GetLocalCacheAccessCounts(TTestActorRuntime& runtime, ui32 nodeIndex, const TString& tenantName) {
        auto response = NTest::ListQueryCache(runtime, nodeIndex, tenantName);
        THashMap<TString, ui64> accessCounts;
        for (const auto& query : response->Get()->Record.GetCacheCacheQueries()) {
            accessCounts[query.GetQueryId()] = query.GetAccessCount();
        }
        return accessCounts;
    }

    void VerifyLocalCacheContainsUsers(
        TTestActorRuntime& runtime,
        ui32 nodeIndex,
        const TString& tenantName,
        const TVector<TString>& expectedUserSids)
    {
        auto foundUserSids = GetLocalCacheUserSids(runtime, nodeIndex, tenantName);

        for (const auto& userSid : expectedUserSids) {
            TString fullUserSid = userSid + "@builtin";
            UNIT_ASSERT_C(foundUserSids.contains(fullUserSid),
                "Cache should contain entry for user " << fullUserSid
                << ". Found users: " << JoinSeq(", ", foundUserSids));
        }
    }

    struct TWarmupTestParams {
        ui32 NodeCount = 3;
        TVector<TString> UserSids;
        bool UseRealThreads = true;
        bool FillCache = true;
        bool FillImplicitParams = true;
        bool WaitBootstrap = false;
        bool CompileCacheV2 = false;
    };

    struct TWarmupTestEnv {
        TKikimrRunner& Kikimr;
        TTestActorRuntime& Runtime;
        bool IsThreadLocked;
        ui32 NodeId = 0;
        ui32 NodeCount = 3;
        TVector<TString> UserSids;
        size_t ExpectedUniqueCount = 0;
    };

    TKikimrSettings MakeWarmupTestSettings(const TWarmupTestParams& params) {
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableCompileCacheView(true);
        featureFlags.SetEnableCompileCacheV2(params.CompileCacheV2);
        auto settings = TKikimrSettings()
            .SetUseRealThreads(params.UseRealThreads)
            .SetNodeCount(params.NodeCount)
            .SetWithSampleTables(true)
            .SetFeatureFlags(featureFlags);
        return settings;
    }

    TWarmupTestEnv PrepareWarmupTest(TKikimrRunner& kikimr, const TWarmupTestParams& params) {
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const bool isThreadLocked = !params.UseRealThreads;

        GrantPermissions(kikimr, "/Root/KeyValue", params.UserSids, isThreadLocked);
        if (params.FillCache) {
            FillCache(kikimr, params.UserSids, isThreadLocked);
        }
        if (params.FillImplicitParams) {
            FillCacheWithImplicitParams(kikimr, params.UserSids, isThreadLocked);
        }

        size_t expectedUniqueCount = 0;
        if (params.FillCache || params.FillImplicitParams) {
            auto cacheEntries = GetCompileCacheEntries(kikimr, isThreadLocked);
            UNIT_ASSERT_C(!cacheEntries.empty() || params.NodeCount == 1,
                "Compile cache should have entries after executing queries");
            THashSet<std::pair<TString, TString>> uniqueQueryUserPairs;
            for (const auto& entry : cacheEntries) {
                uniqueQueryUserPairs.insert({entry.Query, entry.UserSID});
            }
            expectedUniqueCount = uniqueQueryUserPairs.size();
        }

        return TWarmupTestEnv{kikimr, runtime, isThreadLocked, 0, params.NodeCount, params.UserSids, expectedUniqueCount};
    }

    TVector<ui32> CollectNodeIds(TWarmupTestEnv& env) {
        TVector<ui32> nodeIds;
        nodeIds.reserve(env.NodeCount);
        for (ui32 i = 0; i < env.NodeCount; ++i) {
            nodeIds.push_back(env.Runtime.GetNodeId(i));
        }
        return nodeIds;
    }

    TEvKqpWarmupComplete::TPtr RunWarmup(TWarmupTestEnv& env, const TKqpWarmupConfig& config,
            TDuration timeout, bool waitBootstrap = false) {
        auto warmupEdge = env.Runtime.AllocateEdgeActor(env.NodeId);
        auto* warmupActor = CreateKqpWarmupActor(config, "/Root", "", {warmupEdge});
        auto warmupActorId = env.Runtime.Register(warmupActor, env.NodeId);

        if (waitBootstrap) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
            env.Runtime.DispatchEvents(opts, TDuration::Seconds(1));
        }

        env.Runtime.Send(IEventHandle::Create(warmupActorId, warmupEdge,
            NActors::NewEvent<TEvStartWarmup>(env.NodeCount, CollectNodeIds(env))), env.NodeId);
        return env.Runtime.GrabEdgeEvent<TEvKqpWarmupComplete>(warmupEdge, timeout);
    }

    void VerifyQueriesServedFromCache(TKikimrRunner& kikimr, const TVector<TString>& userSids, bool isThreadLocked) {
        ui32 key = 0;
        for (const auto& userSid : userSids) {
            TString query = TStringBuilder()
                << "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = " << key++ << ";";

            auto doQuery = [&] {
                TDriverConfig driverConfig;
                driverConfig
                    .SetEndpoint(kikimr.GetEndpoint())
                    .SetDatabase("/Root")
                    .SetAuthToken(userSid + "@builtin");

                auto driver = NYdb::TDriver(driverConfig);
                auto db = NYdb::NTable::TTableClient(driver);

                auto session = db.CreateSession().GetValueSync().GetSession();

                TExecDataQuerySettings settings;
                settings.KeepInQueryCache(true);
                settings.CollectQueryStats(ECollectQueryStatsMode::Basic);

                return session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
            };
            auto result = isThreadLocked ? kikimr.RunCall(doQuery) : doQuery();

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                "Query failed for user " << userSid << ": " << result.GetIssues().ToString());

            auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_C(stats.compilation().from_cache(),
                "Query for user " << userSid << " should be served from cache, but was recompiled");
        }
    }

    NYdb::NQuery::TExecuteQueryResult ExecuteQueryQueryApi(
        TKikimrRunner& kikimr, NYdb::NQuery::TSession& session,
        const TString& query, bool isThreadLocked)
    {
        auto impl = [&] {
            auto settings = NYdb::NQuery::TExecuteQuerySettings()
                .StatsMode(NYdb::NQuery::EStatsMode::Basic);
            return session.ExecuteQuery(
                query,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
                settings).ExtractValueSync();
        };
        return isThreadLocked ? kikimr.RunCall(impl) : impl();
    }

    void FillCacheQueryApi(TKikimrRunner& kikimr, NYdb::NQuery::TSession& session,
        const TVector<TString>& userSids, bool isThreadLocked)
    {
        ui32 key = 0;
        for (const auto& userSid : userSids) {
            TString query = TStringBuilder()
                << "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = "
                << key++ << " /* qapi */;";

            auto result = ExecuteQueryQueryApi(kikimr, session, query, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                "Query API populate failed for user " << userSid << ": "
                << result.GetIssues().ToString());
        }
    }

    void VerifyQueriesServedFromCacheQueryApi(TKikimrRunner& kikimr, NYdb::NQuery::TSession& session,
        const TVector<TString>& userSids, bool isThreadLocked)
    {
        ui32 key = 0;
        for (const auto& userSid : userSids) {
            TString query = TStringBuilder()
                << "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = "
                << key++ << " /* qapi */;";

            auto result = ExecuteQueryQueryApi(kikimr, session, query, isThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                "Query API verify failed for user " << userSid << ": "
                << result.GetIssues().ToString());

            UNIT_ASSERT_C(result.GetStats().has_value(),
                "Query API verify must have stats, user " << userSid);
            const auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            UNIT_ASSERT_C(stats.compilation().from_cache(),
                "Query API verify: query for user " << userSid
                << " should be served from cache, but was recompiled");
        }
    }

    } // namespace

    Y_UNIT_TEST_SUITE(KqpWarmup) {

        Y_UNIT_TEST_TWIN(WarmupActorBasic, CompileCacheV2) {
            TWarmupTestParams params;
            params.CompileCacheV2 = CompileCacheV2;
            params.UserSids = {"user0", "user1", "user2", "user3", "user4"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor did not complete within timeout");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should complete successfully: " << warmupComplete->Get()->Message);

            UNIT_ASSERT_VALUES_EQUAL_C(warmupComplete->Get()->EntriesLoaded, env.ExpectedUniqueCount,
                "Should load deduplicated entries. Loaded: " << warmupComplete->Get()->EntriesLoaded
                << ", expected unique: " << env.ExpectedUniqueCount);
            VerifyLocalCacheContainsUsers(env.Runtime, env.NodeId, "/Root", env.UserSids);
            VerifyQueriesServedFromCache(kikimr, env.UserSids, env.IsThreadLocked);
        }

        // Warmup is not a client use: it changes no AccessCount, whether it hits an entry or adds one.
        // Otherwise warmup on other nodes would take its own work for popular queries.
        Y_UNIT_TEST_TWIN(WarmupAccessCount, CompileCacheV2) {
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.NodeCount = 2;
            params.FillCache = false;
            params.FillImplicitParams = false;
            params.CompileCacheV2 = CompileCacheV2;
            params.UserSids = {"user0", "user1"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);
            const TString query = "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = 42u;";
            const NACLib::TUserToken local("user0@builtin", {"all-users@well-known"});
            const NACLib::TUserToken remote("user1@builtin", {"all-users@well-known"});
            UNIT_ASSERT_VALUES_EQUAL(ExecuteQueryWithToken(env.Runtime, 0, local, query), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(ExecuteQueryWithToken(env.Runtime, 1, local, query), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(ExecuteQueryWithToken(env.Runtime, 1, remote, query), Ydb::StatusIds::SUCCESS);
            const auto peers = env.Runtime.AddObserver<TEvKqp::TEvListProxyNodesResponse>(
                [&](TEvKqp::TEvListProxyNodesResponse::TPtr& ev) { ev->Get()->ProxyNodes = {env.Runtime.GetNodeId(1)}; });
            const auto before = GetLocalCacheAccessCounts(env.Runtime, env.NodeId, "/Root");

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline, /*waitBootstrap=*/true);
            UNIT_ASSERT_C(warmupComplete, "Warmup actor did not complete within timeout");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should complete successfully: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL(warmupComplete->Get()->EntriesLoaded, 2);

            const auto after = GetLocalCacheAccessCounts(env.Runtime, env.NodeId, "/Root");
            if (!CompileCacheV2) {
                // V1 counts warmup in the session.
                ui64 sumBefore = 0, sumAfter = 0;
                for (const auto& [_, accessCount] : before) {
                    sumBefore += accessCount;
                }
                for (const auto& [_, accessCount] : after) {
                    sumAfter += accessCount;
                }
                UNIT_ASSERT_GT(sumAfter, sumBefore);
                return;
            }
            for (const auto& [queryId, accessCount] : after) {
                const auto it = before.find(queryId);
                UNIT_ASSERT_VALUES_EQUAL_C(accessCount, it == before.end() ? 0 : it->second,
                    "Warmup changed AccessCount of " << queryId);
            }
        }

        Y_UNIT_TEST_QUAD(WarmupLoadsOtherUsersQueriesWithRestrictedAdmins, LegacyMetadata, SysViewSource) {
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.FillCache = false;
            params.FillImplicitParams = false;
            TCapturedLog logs(/* appendNewline */ true);
            auto settings = MakeWarmupTestSettings(params);
            settings.SetLogCapture(logs);
            settings.AppConfig.MutableTableServiceConfig()->SetEnableKqpSysViewSourceRead(SysViewSource);
            TKikimrRunner kikimr(settings);
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            runtime.SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NLog::PRI_DEBUG);
            GrantPermissions(kikimr, "/Root/KeyValue", {"user0", "warmup-readers"}, true);

            kikimr.RunCall([&] {
                auto result = kikimr.GetSchemeClient().ModifyPermissions("/Root",
                    NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(
                        NYdb::NScheme::TPermissions("user0@builtin",
                            {"ydb.database.connect", "ydb.granular.describe_schema", "ydb.granular.select_row"}))
                        .AddGrantPermissions(NYdb::NScheme::TPermissions("root@builtin",
                            {"ydb.database.connect", "ydb.granular.describe_schema", "ydb.granular.select_row"})))
                    .ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                return true;
            });

            const TString userSid = "user1@builtin";
            const TVector<NACLib::TSID> groups = {
                "warmup-readers@builtin", "another-group@builtin", "all-users@well-known"};
            const TString credential = "original-credential-must-not-be-cached";
            const NACLib::TUserToken originalToken(credential, userSid, groups);
            // Required for access to the default resource pool.
            const NACLib::TUserToken tokenWithoutGroups(userSid, {"all-users@well-known"});
            const NACLib::TUserToken directAccessToken("user0@builtin", {"all-users@well-known"});
            const TString query = "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = 42u; /* warmup-sql-secret */";

            auto execute = [&](ui32 nodeIndex, const NACLib::TUserToken& token) {
                return ExecuteQueryWithToken(runtime, nodeIndex, token, query);
            };

            UNIT_ASSERT_VALUES_EQUAL(execute(1, originalToken), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(execute(1, directAccessToken), Ydb::StatusIds::SUCCESS);
            VerifyLocalCacheContainsUsers(runtime, 1, "/Root", {"user0", "user1"});
            const auto coldCache = GetLocalCacheUserSids(runtime, 0, "/Root");
            UNIT_ASSERT(!coldCache.contains(userSid));
            UNIT_ASSERT(!coldCache.contains(directAccessToken.GetUserSID()));
            UNIT_ASSERT(execute(0, tokenWithoutGroups) != Ydb::StatusIds::SUCCESS);

            for (ui32 node = 0; node < params.NodeCount; ++node) {
                runtime.GetAppData(node).AdministrationAllowedSIDs = {"root@builtin"};
                runtime.GetAppData(node).FeatureFlags.SetEnableDatabaseAdmin(false);
            }

            // Keep discovery deterministic by selecting the seeded peer.
            const auto peersObserver = runtime.AddObserver<TEvKqp::TEvListProxyNodesResponse>(
                [&](TEvKqp::TEvListProxyNodesResponse::TPtr& event) {
                    event->Get()->ProxyNodes = {runtime.GetNodeId(1)};
                });

            const auto metadataObserver = runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesResponse>(
                [&](TEvKqp::TEvListQueryCacheQueriesResponse::TPtr& event) {
                    TVector<NKikimrKqp::TCompileCacheQueryInfo> inaccessible;
                    for (auto& entry : *event->Get()->Record.MutableCacheCacheQueries()) {
                        if (entry.GetUserSID() != userSid) {
                            continue;
                        }
                        UNIT_ASSERT(!entry.GetMetaInfo().Contains(credential));
                        if constexpr (LegacyMetadata) {
                            NJson::TJsonValue metadata;
                            UNIT_ASSERT(NJson::ReadJsonTree(entry.GetMetaInfo(), &metadata));
                            metadata.EraseValue("user_group_sids");
                            entry.SetMetaInfo(NJson::WriteJson(metadata, false));
                        }
                        auto missingDatabase = entry;
                        missingDatabase.ClearDatabase();
                        missingDatabase.SetQueryId(entry.GetQueryId() + "-missing-db");
                        missingDatabase.SetQuery(query + " /* missing database */");
                        inaccessible.push_back(std::move(missingDatabase));
                        auto wrongDatabase = entry;
                        wrongDatabase.SetDatabase("/Root/another-database");
                        wrongDatabase.SetQueryId(entry.GetQueryId() + "-wrong-db");
                        wrongDatabase.SetQuery(query + " /* wrong database */");
                        inaccessible.push_back(std::move(wrongDatabase));
                    }
                    for (auto& entry : inaccessible) {
                        *event->Get()->Record.AddCacheCacheQueries() = std::move(entry);
                    }
                });

            size_t prepares = 0;
            TActorId warmupActor;
            ui64 groupQueryCookie = 0;
            const auto observer = runtime.AddObserver<TEvKqp::TEvQueryRequest>(
                [&](TEvKqp::TEvQueryRequest::TPtr& event) {
                    const auto& request = event->Get()->Record.GetRequest();
                    if (!request.GetIsWarmupCompilation()
                            || event->Recipient != MakeKqpProxyID(runtime.GetNodeId(0))) {
                        return;
                    }
                    const NACLib::TUserToken token(event->Get()->Record.GetUserToken());
                    if (token.GetUserSID() != userSid) {
                        return;
                    }
                    ++prepares;
                    warmupActor = event->Sender;
                    groupQueryCookie = event->Cookie;
                    UNIT_ASSERT_STRING_CONTAINS(request.GetQuery(), "/Root/KeyValue");
                    if constexpr (LegacyMetadata) {
                        UNIT_ASSERT(token.GetGroupSIDs().empty());
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(token.GetGroupSIDs().size(), groups.size());
                        for (const auto& group : groups) {
                            UNIT_ASSERT(token.IsExist(group));
                        }
                    }
                    UNIT_ASSERT(token.GetOriginalUserToken().empty());
                    UNIT_ASSERT(!event->Get()->Record.GetUserToken().Contains(credential));
                });

            bool groupResponseSeen = false;
            const auto responseObserver = runtime.AddObserver<TEvKqp::TEvQueryResponse>(
                [&](TEvKqp::TEvQueryResponse::TPtr& event) {
                    if (!warmupActor || event->Recipient != warmupActor || event->Cookie != groupQueryCookie) {
                        return;
                    }
                    groupResponseSeen = true;
                    const auto& record = event->Get()->Record;
                    if constexpr (LegacyMetadata) {
                        UNIT_ASSERT(record.GetYdbStatus() != Ydb::StatusIds::SUCCESS);
                        const auto issues = record.GetResponse().DebugString();
                        UNIT_ASSERT_STRING_CONTAINS(issues, "does not exist or you do not have access permissions");
                        UNIT_ASSERT_STRING_CONTAINS(issues, "/Root/KeyValue");
                        event->Get()->Record.MutableResponse()->AddQueryIssues()->set_message("warmup-issue-secret");
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(record.GetYdbStatus(), Ydb::StatusIds::SUCCESS);
                    }
                });

            TWarmupTestEnv env{kikimr, runtime, true, 0, params.NodeCount, {}, 0};
            TKqpWarmupConfig config;
            auto complete = RunWarmup(env, config, config.HardDeadline, /* waitBootstrap */ true);
            UNIT_ASSERT(complete);
            UNIT_ASSERT_C(complete->Get()->Success, complete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL_C(prepares, 1, complete->Get()->Message
                << ", loaded=" << complete->Get()->EntriesLoaded << ", failed=" << complete->Get()->EntriesFailed);
            UNIT_ASSERT(groupResponseSeen);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesLoaded, LegacyMetadata ? 1 : 2);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesFailed, LegacyMetadata ? 1 : 0);
            bool sawCompilationLog = false;
            const TString logSnapshot = logs.Snapshot();
            for (TStringBuf line : StringSplitter(logSnapshot).Split('\n')) {
                if (line.Contains("Query compiled successfully") || line.Contains("Query compilation failed")) {
                    sawCompilationLog = true;
                    UNIT_ASSERT(!line.Contains("warmup-sql-secret"));
                    UNIT_ASSERT(!line.Contains("warmup-issue-secret"));
                    UNIT_ASSERT(!line.Contains("queryPreview"));
                }
            }
            UNIT_ASSERT(sawCompilationLog);
            const auto warmedCache = GetLocalCacheUserSids(runtime, 0, "/Root");
            UNIT_ASSERT(warmedCache.contains(directAccessToken.GetUserSID()));
            if constexpr (LegacyMetadata) {
                UNIT_ASSERT(!warmedCache.contains(userSid));
            } else {
                UNIT_ASSERT(warmedCache.contains(userSid));
            }

            UNIT_ASSERT_VALUES_EQUAL(execute(0, originalToken), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(execute(0, tokenWithoutGroups) != Ydb::StatusIds::SUCCESS);

            auto result = ExecuteQueryWithCache(kikimr, "user0",
                "SELECT UserSID, Metadata FROM `/Root/.sys/compile_cache_queries`", env.IsThreadLocked);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            TResultSetParser parser(result.GetResultSet(0));
            size_t rows = 0;
            while (parser.TryNextRow()) {
                auto sid = parser.ColumnParser("UserSID").GetOptionalUtf8();
                UNIT_ASSERT(sid);
                UNIT_ASSERT_VALUES_EQUAL(*sid, directAccessToken.GetUserSID());
                const auto metadata = parser.ColumnParser("Metadata").GetOptionalUtf8();
                UNIT_ASSERT(metadata);
                NJson::TJsonValue json;
                UNIT_ASSERT(NJson::ReadJsonTree(TString(*metadata), &json));
                UNIT_ASSERT(!json.Has("user_group_sids"));
                ++rows;
            }
            UNIT_ASSERT(rows > 0);

            auto checkVisibility = [&](const NACLib::TUserToken& token, bool visible, bool groupsVisible) {
                Ydb::ResultSet result;
                ExecuteQueryWithToken(runtime, 0, token,
                    "SELECT Query, Metadata FROM `/Root/.sys/compile_cache_queries` WHERE UserSID = 'user1@builtin'",
                    &result);
                UNIT_ASSERT_VALUES_EQUAL(result.rows_size(), visible ? 1 : 0);
                if (visible) {
                    UNIT_ASSERT_VALUES_EQUAL(result.rows(0).items(0).text_value(), query);
                    const TString metadata(result.rows(0).items(1).text_value());
                    UNIT_ASSERT_VALUES_EQUAL(metadata.Contains("user_group_sids"), groupsVisible);
                    UNIT_ASSERT_VALUES_EQUAL(metadata.Contains("another-group@builtin"), groupsVisible);
                }
            };
            checkVisibility(NACLib::TSystemUsers::Metadata(), true, !LegacyMetadata);
            checkVisibility(NACLib::TUserToken("root@builtin", {}), true, false);
            checkVisibility(NACLib::TSystemUsers::Tmp(), false, false);
        }

        Y_UNIT_TEST_TWIN(WarmupSkipsOversizedGroupMetadata, ByteLimit) {
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.FillCache = false;
            params.FillImplicitParams = false;
            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            GrantPermissions(kikimr, "/Root/KeyValue", {"warmup-readers"}, true);

            TVector<TString> groups = {"warmup-readers@builtin", "all-users@well-known"};
            if constexpr (ByteLimit) {
                groups.push_back(TString(MaxWarmupGroupSidsBytes - groups[0].size() - groups[1].size(), 'g'));
            } else {
                while (groups.size() < MaxWarmupGroupSids) {
                    groups.push_back("group-" + ToString(groups.size()));
                }
            }
            auto oversizedGroups = groups;
            if constexpr (ByteLimit) {
                oversizedGroups.back() += 'g';
            } else {
                oversizedGroups.push_back("one-group-too-many");
            }

            const TString query = "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = 42u";
            for (const auto& user : {"bounded", "oversized", "oversized-peer"}) {
                const TString sid = TString(user) + "@builtin";
                const NACLib::TUserToken token(sid, TStringBuf(user) == "oversized" ? oversizedGroups : groups);
                UNIT_ASSERT_VALUES_EQUAL(ExecuteQueryWithToken(runtime, 1, token, query), Ydb::StatusIds::SUCCESS);
            }

            const auto peersObserver = runtime.AddObserver<TEvKqp::TEvListProxyNodesResponse>(
                [&](TEvKqp::TEvListProxyNodesResponse::TPtr& event) {
                    event->Get()->ProxyNodes = {runtime.GetNodeId(1)};
                });
            THashSet<TString> seenUsers;
            const auto metadataObserver = runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesResponse>(
                [&](TEvKqp::TEvListQueryCacheQueriesResponse::TPtr& event) {
                    for (auto& entry : *event->Get()->Record.MutableCacheCacheQueries()) {
                        if (entry.GetQuery() != query) {
                            continue;
                        }
                        seenUsers.insert(entry.GetUserSID());
                        NJson::TJsonValue metadata;
                        UNIT_ASSERT(NJson::ReadJsonTree(entry.GetMetaInfo(), &metadata));
                        if (entry.GetUserSID() == "oversized@builtin") {
                            UNIT_ASSERT(metadata["user_group_sids"].IsNull());
                        } else {
                            UNIT_ASSERT_VALUES_EQUAL(metadata["user_group_sids"].GetArray().size(), groups.size());
                        }
                        if (entry.GetUserSID() == "oversized-peer@builtin") {
                            metadata["user_group_sids"] = NJson::TJsonValue(NJson::JSON_ARRAY);
                            for (const auto& group : oversizedGroups) {
                                metadata["user_group_sids"].AppendValue(group);
                            }
                            entry.SetMetaInfo(NJson::WriteJson(metadata, false));
                        }
                    }
                });
            ui32 prepares = 0;
            const auto prepareObserver = runtime.AddObserver<TEvKqp::TEvQueryRequest>(
                [&](TEvKqp::TEvQueryRequest::TPtr& event) {
                    if (!event->Get()->Record.GetRequest().GetIsWarmupCompilation()
                            || event->Recipient != MakeKqpProxyID(runtime.GetNodeId(0))) {
                        return;
                    }
                    const NACLib::TUserToken token(event->Get()->Record.GetUserToken());
                    UNIT_ASSERT_VALUES_EQUAL(token.GetUserSID(), "bounded@builtin");
                    UNIT_ASSERT_VALUES_EQUAL(token.GetGroupSIDs().size(), groups.size());
                    for (const auto& group : groups) {
                        UNIT_ASSERT(token.IsExist(group));
                    }
                    ++prepares;
                });

            TWarmupTestEnv env{kikimr, runtime, true, 0, params.NodeCount, {}, 0};
            TKqpWarmupConfig config;
            auto complete = RunWarmup(env, config, config.HardDeadline, true);
            UNIT_ASSERT(complete);
            UNIT_ASSERT_C(complete->Get()->Success, complete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL(seenUsers.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(prepares, 1);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesLoaded, 1);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesFailed, 2);
            const auto warmed = GetLocalCacheUserSids(runtime, 0, "/Root");
            UNIT_ASSERT(warmed.contains("bounded@builtin"));
            UNIT_ASSERT(!warmed.contains("oversized@builtin"));
            UNIT_ASSERT(!warmed.contains("oversized-peer@builtin"));
        }

        Y_UNIT_TEST(WarmupSoftDeadlineStopsNewQueriesButCompletesPending) {
            TWarmupTestParams params;
            params.UserSids = {"user0", "user1", "user2"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(5);
            warmupActorConfig.HardDeadline = TDuration::Seconds(15);
            warmupActorConfig.MaxConcurrentCompilations = 2;
            warmupActorConfig.MaxQueriesToLoad = 50;

            auto warmupComplete = RunWarmup(env, warmupActorConfig,
                warmupActorConfig.HardDeadline + TDuration::Seconds(1));

            UNIT_ASSERT_C(warmupComplete, "Warmup actor should complete before hard deadline");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should complete successfully: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded > 0,
                "At least some queries should be compiled. Loaded: " << warmupComplete->Get()->EntriesLoaded);
        }

        // Warmup compilations have their own slots in the compile service: with one client slot,
        // warmup still runs MaxConcurrentCompilations compilations at once.
        Y_UNIT_TEST(WarmupCompilationsDoNotWaitForClientSlots) {
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.FillCache = false;
            params.FillImplicitParams = false;
            auto settings = MakeWarmupTestSettings(params);
            settings.AppConfig.MutableTableServiceConfig()->SetCompileMaxActiveRequests(1);
            settings.AppConfig.MutableTableServiceConfig()->SetCompileMaxActiveTasks(3);
            TKikimrRunner kikimr(settings);
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            GrantPermissions(kikimr, "/Root/KeyValue", {"warmup-user"}, true);

            // Only node 1 caches the queries, so node 0 has to compile every one of them.
            const NACLib::TUserToken token("warmup-user@builtin", {"all-users@well-known"});
            constexpr ui32 QueryCount = 4;
            for (ui32 i = 0; i < QueryCount; ++i) {
                const TString query = TStringBuilder() << "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = " << i << "u";
                UNIT_ASSERT_VALUES_EQUAL(ExecuteQueryWithToken(runtime, 1, token, query), Ydb::StatusIds::SUCCESS);
            }
            const auto peersObserver = runtime.AddObserver<TEvKqp::TEvListProxyNodesResponse>(
                [&](TEvKqp::TEvListProxyNodesResponse::TPtr& event) {
                    event->Get()->ProxyNodes = {runtime.GetNodeId(1)};
                });

            // A compile actor's reply to the compile service frees its slot; holding the replies keeps the
            // slots busy, so the number of held replies is the number of compilations running at once.
            const auto compileServiceId = runtime.GetLocalServiceId(MakeKqpCompileServiceID(runtime.GetNodeId(0)), 0);
            NActors::TBlockEvents<TEvKqp::TEvCompileResponse> compilations(runtime,
                [&](const TEvKqp::TEvCompileResponse::TPtr& event) {
                    const auto& result = event->Get()->CompileResult;
                    return event->Recipient == compileServiceId && result && result->Query
                        && result->Query->Text().Contains("/Root/KeyValue");
                });

            TKqpWarmupConfig config;
            config.SoftDeadline = TDuration::Seconds(30);
            config.HardDeadline = TDuration::Seconds(60);
            config.MaxConcurrentCompilations = 3;
            auto warmupEdge = runtime.AllocateEdgeActor(0);
            auto warmupActorId = runtime.Register(CreateKqpWarmupActor(config, "/Root", "", {warmupEdge}), 0);
            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
                runtime.DispatchEvents(opts, TDuration::Seconds(1));
            }
            TWarmupTestEnv env{kikimr, runtime, true, 0, params.NodeCount, {}, 0};
            runtime.Send(new IEventHandle(warmupActorId, warmupEdge,
                new TEvStartWarmup(env.NodeCount, CollectNodeIds(env))), 0);

            {
                TDispatchOptions opts;
                opts.CustomFinalCondition = [&] { return compilations.size() >= config.MaxConcurrentCompilations; };
                opts.FinalEvents.emplace_back([](IEventHandle&) { return false; });  // run the full simulation
                runtime.DispatchEvents(opts, TDuration::Seconds(10));
            }
            UNIT_ASSERT_VALUES_EQUAL_C(static_cast<ui32>(compilations.size()), config.MaxConcurrentCompilations,
                "Warmup compilations must not wait for the single client compilation slot");

            compilations.Stop().Unblock();
            auto complete = runtime.GrabEdgeEvent<TEvKqpWarmupComplete>(warmupEdge, config.HardDeadline);
            UNIT_ASSERT(complete);
            UNIT_ASSERT_C(complete->Get()->Success, complete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesLoaded, QueryCount);
        }

        Y_UNIT_TEST(CompileQueueSharesQueriesAcrossIndependentSlots) {
            TKikimrSettings settings;
            settings.SetUseRealThreads(false).SetWithSampleTables(false);
            auto* config = settings.AppConfig.MutableTableServiceConfig();
            config->SetCompileMaxActiveRequests(1);
            config->SetCompileMaxActiveTasks(3);
            config->MutableCompileCacheWarmupConfig()->SetMaxConcurrentCompilations(1);
            TKikimrRunner kikimr(settings);
            UNIT_ASSERT(kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync().IsSuccess(); }));

            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            TKqpCounters counters(runtime.GetAppData().Counters);
            const auto service = MakeKqpCompileServiceID(runtime.GetNodeId());
            const auto serviceActor = runtime.GetLocalServiceId(service);
            TIntrusiveConstPtr<NACLib::TUserToken> token = new NACLib::TUserToken("root@builtin", {});
            auto guc = std::make_shared<TGUCSettings>();
            auto context = MakeIntrusive<TUserRequestContext>("compile-slots", "/Root", "compile-slots");
            auto prepare = [&](const TString& text, bool warmup) {
                TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin",
                    text, TKqpQuerySettings(NKikimrKqp::QUERY_TYPE_SQL_DML), nullptr, *guc);
                auto request = MakeHolder<TEvKqp::TEvCompileRequest>(token, "", Nothing(), std::move(query), true, true,
                    TInstant::Max(), nullptr, guc, Nothing(), std::make_shared<std::atomic<bool>>(true), context);
                request->IsWarmupCompilation = warmup;
                const auto edge = runtime.AllocateEdgeActor();
                runtime.Send(new IEventHandle(service, edge, request.Release()));
                return edge;
            };
            auto receive = [&](const TActorId& edge) {
                auto reply = runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(edge, TDuration::Seconds(30));
                UNIT_ASSERT(reply && reply->Get()->CompileResult);
                UNIT_ASSERT_VALUES_EQUAL(reply->Get()->CompileResult->Status, Ydb::StatusIds::SUCCESS);
                return reply->Get()->CompileResult->Uid;
            };
            NActors::TBlockEvents<TEvKqp::TEvCompileResponse> held(runtime, [&](const auto& ev) {
                const auto& result = ev->Get()->CompileResult;
                return ev->GetRecipientRewrite() == serviceActor && result && result->Query
                    && result->Query->Text().Contains("slot_probe");
            });

            const TString shared = "SELECT 1 AS slot_probe";
            const auto client = prepare(shared, false);
            runtime.WaitFor("client slot occupied", [&] { return held.size() == 1; }, TDuration::Seconds(30));
            const auto nextClient = prepare("SELECT 2 AS slot_probe", false);
            const auto duplicate = prepare(shared, true);
            runtime.WaitFor("client and duplicate queued", [&] { return counters.CompileQueueSize->Val() == 2; }, TDuration::Seconds(30));

            // A distinct warmup query can pass both waiters. The next one must wait for its own slot.
            const auto warmup = prepare("SELECT 3 AS slot_probe", true);
            runtime.WaitFor("warmup slot occupied", [&] { return held.size() == 2; }, TDuration::Seconds(30));
            const auto nextWarmup = prepare("SELECT 4 AS slot_probe", true);
            runtime.WaitFor("both slots occupied", [&] { return counters.CompileQueueSize->Val() == 3; }, TDuration::Seconds(30));

            held.Unblock(1);
            const auto uid = receive(client);
            UNIT_ASSERT_VALUES_EQUAL(receive(duplicate), uid);
            runtime.WaitFor("next client started", [&] { return held.size() == 2; }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(held.back()->Get()->CompileResult->Query->Text(), "SELECT 2 AS slot_probe");
            held.Stop().Unblock();
            receive(nextClient);
            receive(warmup);
            receive(nextWarmup);
        }

        // MaxConcurrentCompilations = 0 takes one compilation per user pool thread.
        Y_UNIT_TEST(WarmupZeroConcurrencyUsesUserPoolThreads) {
            TWarmupTestParams params;
            params.UserSids = {"user0", "user1"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            TKqpWarmupConfig config;
            config.MaxConcurrentCompilations = 0;
            auto warmupComplete = RunWarmup(env, config, config.HardDeadline + TDuration::Seconds(1));

            UNIT_ASSERT_C(warmupComplete, "Warmup actor should complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success, warmupComplete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL(warmupComplete->Get()->EntriesLoaded, env.ExpectedUniqueCount);
        }

        Y_UNIT_TEST(WarmupRespectsHardDeadline) {
            TWarmupTestParams params;
            for (ui32 i = 0; i < 20; ++i) {
                params.UserSids.push_back("user" + ToString(i));
            }

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::MilliSeconds(10);
            warmupActorConfig.HardDeadline = TDuration::MilliSeconds(10);
            warmupActorConfig.MaxConcurrentCompilations = 8;
            warmupActorConfig.MaxQueriesToLoad = 500;
            warmupActorConfig.MaxCompilationDurationMs = 60000;

            auto warmupComplete = RunWarmup(env, warmupActorConfig,
                warmupActorConfig.HardDeadline + TDuration::Seconds(1));

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete before hard deadline expires");
            UNIT_ASSERT_C(!warmupComplete->Get()->Success,
                "Warmup should fail due to hard deadline: " << warmupComplete->Get()->Message);
        }

        Y_UNIT_TEST_TWIN(WarmupDoesNotDispatchAfterDeadline, HardDeadline) {
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.UserSids = {"user0"};
            params.FillImplicitParams = false;
            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            auto env = PrepareWarmupTest(kikimr, params);
            UNIT_ASSERT(env.ExpectedUniqueCount > 1);
            auto& runtime = env.Runtime;

            TKqpWarmupConfig config;
            config.SoftDeadline = TDuration::Seconds(5);
            config.HardDeadline = TDuration::Seconds(15);
            config.MaxConcurrentCompilations = 1;
            const auto edge = runtime.AllocateEdgeActor(env.NodeId);
            const auto actor = runtime.Register(CreateKqpWarmupActor(config, "/Root", "", {edge}), env.NodeId);
            ui32 prepares = 0;
            const auto observer = runtime.AddObserver<TEvKqp::TEvQueryRequest>(
                [&](TEvKqp::TEvQueryRequest::TPtr& ev) {
                    if (ev->Recipient == MakeKqpProxyID(runtime.GetNodeId(env.NodeId))
                            && ev->Get()->Record.GetRequest().GetIsWarmupCompilation()) {
                        ++prepares;
                    }
                });
            NActors::TBlockEvents<TEvKqp::TEvQueryResponse> replies(runtime,
                [&](const auto& ev) { return ev->Recipient == actor; });

            TDispatchOptions opts;
            opts.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
            runtime.DispatchEvents(opts, TDuration::Seconds(1));
            runtime.Send(new IEventHandle(actor, edge,
                new TEvStartWarmup(env.NodeCount, CollectNodeIds(env))), env.NodeId);
            runtime.WaitFor("first warmup reply", [&] { return replies.size() == 1; }, config.SoftDeadline);

            UNIT_ASSERT_VALUES_EQUAL(prepares, 1u);
            // Free the only slot after the deadline, keeping timer events out of the mailbox.
            NActors::TBlockEvents<IEventHandle> timers(runtime, [&](const auto& ev) {
                return ev->Recipient == actor && ev->Sender == actor;
            });
            runtime.AdvanceCurrentTime(HardDeadline ? config.HardDeadline : config.SoftDeadline);
            replies.Stop().Unblock();
            auto complete = runtime.GrabEdgeEvent<TEvKqpWarmupComplete>(edge, TDuration::Seconds(1));
            UNIT_ASSERT(complete);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->Success, !HardDeadline);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesLoaded, HardDeadline ? 0u : 1u);
            UNIT_ASSERT_VALUES_EQUAL(prepares, 1u);
        }

        Y_UNIT_TEST(WarmupPoisonAfterDeadlineStopsSilently) {
            TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false));
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            const auto edge = runtime.AllocateEdgeActor();
            TKqpWarmupConfig config;
            const auto actor = runtime.Register(CreateKqpWarmupActor(config, "/Root", "", {edge}));
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
            runtime.DispatchEvents(opts, TDuration::Seconds(1));

            // Deliver shutdown before the overdue topology and deadline timers.
            runtime.AdvanceCurrentTime(config.HardDeadline);
            runtime.Send(actor, edge, new TEvents::TEvPoison());
            UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvKqpWarmupComplete>(edge, TDuration::MilliSeconds(10)));
            UNIT_ASSERT(!runtime.FindActor(actor));
        }

        Y_UNIT_TEST(WarmupFetchHardDeadline) {
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.NodeCount = 1;
            params.FillCache = false;
            params.FillImplicitParams = false;
            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            auto env = PrepareWarmupTest(kikimr, params);
            ui32 fetchRequests = 0;
            ui32 prepares = 0;
            const auto observer = env.Runtime.AddObserver<TEvKqp::TEvQueryRequest>(
                [&](TEvKqp::TEvQueryRequest::TPtr& event) {
                    prepares += event->Get()->Record.GetRequest().GetIsWarmupCompilation();
                    const auto& token = event->Get()->GetUserToken();
                    if (event->Get()->IsInternalCall() && token
                        && token->GetUserSID() == NACLib::TSystemUsers::Metadata().GetUserSID())
                    {
                        ++fetchRequests;
                        event.Reset();
                    }
                });

            NKikimrConfig::TTableServiceConfig::TCompileCacheWarmupConfig proto;
            proto.SetSoftDeadlineSeconds(1);
            proto.SetHardDeadlineSeconds(0);
            const auto config = ImportWarmupConfigFromProto(proto);
            UNIT_ASSERT_VALUES_EQUAL(config.GetEffectiveHardDeadline(), config.SoftDeadline);
            const auto start = env.Runtime.GetCurrentTime();
            auto complete = RunWarmup(env, config, TDuration::Seconds(5), true);
            UNIT_ASSERT(complete);
            UNIT_ASSERT(!complete->Get()->Success);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->Message, "Hard deadline exceeded");
            UNIT_ASSERT(env.Runtime.GetCurrentTime() >= start + config.SoftDeadline);
            UNIT_ASSERT(fetchRequests > 0);
            UNIT_ASSERT_VALUES_EQUAL(prepares, 0);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesLoaded, 0);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesFailed, 0);
        }

        Y_UNIT_TEST_TWIN(WarmupEmptyCache, CompileCacheV2) {
            TWarmupTestParams params;
            params.CompileCacheV2 = CompileCacheV2;
            params.UserSids = {"user0"};
            params.FillCache = false;
            params.FillImplicitParams = false;

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(5);
            warmupActorConfig.HardDeadline = TDuration::Seconds(10);

            auto warmupComplete = RunWarmup(env, warmupActorConfig,
                warmupActorConfig.HardDeadline + TDuration::Seconds(1));

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed with empty cache: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->Message.Contains("No queries to warm up"),
                "Message should indicate empty cache: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL_C(warmupComplete->Get()->EntriesLoaded, 0,
                "No entries should be loaded from empty cache");
        }

        Y_UNIT_TEST(WarmupRespectsMaxQueriesToLoad) {
            TWarmupTestParams params;
            for (ui32 i = 0; i < 15; ++i) {
                params.UserSids.push_back("user" + ToString(i));
            }

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            const ui32 maxToLoad = 10;
            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(5);
            warmupActorConfig.HardDeadline = TDuration::Seconds(15);
            warmupActorConfig.MaxQueriesToLoad = maxToLoad;

            auto warmupComplete = RunWarmup(env, warmupActorConfig,
                warmupActorConfig.HardDeadline + TDuration::Seconds(1));

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded <= maxToLoad,
                "EntriesLoaded should not exceed MaxQueriesToLoad. Loaded: "
                << warmupComplete->Get()->EntriesLoaded << ", max: " << maxToLoad);
        }

        Y_UNIT_TEST(WarmupFiltersByCompilationDuration) {
            TWarmupTestParams params;
            params.UserSids = {"user0", "user1", "user2"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            TKqpWarmupConfig configNoFilter;
            configNoFilter.SoftDeadline = TDuration::Seconds(5);
            configNoFilter.HardDeadline = TDuration::Seconds(15);
            configNoFilter.MaxCompilationDurationMs = 0;

            auto warmupNoFilter = RunWarmup(env, configNoFilter,
                configNoFilter.HardDeadline + TDuration::Seconds(1));
            UNIT_ASSERT_C(warmupNoFilter && warmupNoFilter->Get()->Success,
                "Baseline warmup should succeed");
            const ui32 baselineLoaded = warmupNoFilter->Get()->EntriesLoaded;

            TKqpWarmupConfig configWithFilter;
            configWithFilter.SoftDeadline = TDuration::Seconds(5);
            configWithFilter.HardDeadline = TDuration::Seconds(15);
            configWithFilter.MaxCompilationDurationMs = 1;

            auto warmupWithFilter = RunWarmup(env, configWithFilter,
                configWithFilter.HardDeadline + TDuration::Seconds(1));
            UNIT_ASSERT_C(warmupWithFilter && warmupWithFilter->Get()->Success,
                "Filtered warmup should succeed");
            const ui32 filteredLoaded = warmupWithFilter->Get()->EntriesLoaded;

            UNIT_ASSERT_C(filteredLoaded < baselineLoaded,
                "MaxCompilationDurationMs=1 should filter out some queries. "
                "Baseline: " << baselineLoaded << ", filtered: " << filteredLoaded);
        }

        Y_UNIT_TEST_TWIN(WarmupAfterSchemaChange, CompileCacheV2) {
            TWarmupTestParams params;
            params.CompileCacheV2 = CompileCacheV2;
            params.UserSids = {"user0", "user1"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            {
                auto db = kikimr.GetTableClient();
                auto session = db.CreateSession().GetValueSync().GetSession();
                auto result = session.ExecuteSchemeQuery(
                    "ALTER TABLE `/Root/KeyValue` ADD COLUMN Extra String;"
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                    "ALTER TABLE failed: " << result.GetIssues().ToString());
            }

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(10);
            warmupActorConfig.HardDeadline = TDuration::Seconds(20);
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed after schema change: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded > 0,
                "Queries should still compile after ADD COLUMN: " << warmupComplete->Get()->EntriesLoaded);
        }

        Y_UNIT_TEST(WarmupAfterDropTable) {
            TWarmupTestParams params;
            params.UserSids = {"user0", "user1"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            {
                auto db = kikimr.GetTableClient();
                auto session = db.CreateSession().GetValueSync().GetSession();

                auto createResult = session.ExecuteSchemeQuery(
                    "CREATE TABLE `/Root/TempTable` (Id Uint32, Name String, PRIMARY KEY (Id));"
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), NYdb::EStatus::SUCCESS,
                    "CREATE TABLE failed: " << createResult.GetIssues().ToString());

                GrantPermissions(kikimr, "/Root/TempTable", params.UserSids, false);

                for (const auto& userSid : params.UserSids) {
                    auto result = ExecuteQueryWithCache(kikimr, userSid,
                        "SELECT Id, Name FROM `/Root/TempTable` WHERE Id = 1;", false);
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                        "Query on TempTable failed for " << userSid << ": " << result.GetIssues().ToString());
                }

                auto dropResult = session.ExecuteSchemeQuery(
                    "DROP TABLE `/Root/TempTable`;"
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(dropResult.GetStatus(), NYdb::EStatus::SUCCESS,
                    "DROP TABLE failed: " << dropResult.GetIssues().ToString());
            }

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(10);
            warmupActorConfig.HardDeadline = TDuration::Seconds(20);
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed even with dropped table queries: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL_C(warmupComplete->Get()->EntriesLoaded, env.ExpectedUniqueCount,
                "Only original KeyValue queries should compile (TempTable queries should fail). Loaded: "
                << warmupComplete->Get()->EntriesLoaded << ", expected: " << env.ExpectedUniqueCount);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesFailed > 0,
                "TempTable queries should fail compilation. Failed: " << warmupComplete->Get()->EntriesFailed);
        }

        Y_UNIT_TEST(WarmupInvalidMetadata) {
            for (const TString& metadata : {
                    TString("{invalid json broken!!!}}}"),
                    TString(R"({"user_group_sids":42})"),
                    TString(R"({"user_group_sids":["discard-me",42,"also-discard-me"]})")}) {
                TCapturedLog logs;
                {
                    TWarmupTestParams params;
                    params.UseRealThreads = false;
                    params.UserSids = {"user0"};
                    params.FillImplicitParams = false;

                    TKikimrRunner kikimr(MakeWarmupTestSettings(params).SetLogCapture(logs));
                    TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);
                    env.Runtime.SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NLog::PRI_WARN);

                    const auto metadataObserver = env.Runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesResponse>(
                        [&](TEvKqp::TEvListQueryCacheQueriesResponse::TPtr& ev) {
                            for (auto& entry : *ev->Get()->Record.MutableCacheCacheQueries()) {
                                entry.SetMetaInfo(metadata);
                            }
                        });
                    size_t prepares = 0;
                    const auto prepareObserver = env.Runtime.AddObserver<TEvKqp::TEvQueryRequest>(
                        [&](TEvKqp::TEvQueryRequest::TPtr& ev) {
                            if (!ev->Get()->Record.GetRequest().GetIsWarmupCompilation()
                                    || ev->Recipient != MakeKqpProxyID(env.Runtime.GetNodeId(env.NodeId))) {
                                return;
                            }
                            ++prepares;
                        });

                    TKqpWarmupConfig config;
                    config.SoftDeadline = TDuration::Seconds(5);
                    config.HardDeadline = TDuration::Seconds(15);
                    auto complete = RunWarmup(env, config,
                        config.HardDeadline + TDuration::Seconds(1), /*waitBootstrap*/ true);

                    UNIT_ASSERT_C(complete, "Warmup actor must complete");
                    UNIT_ASSERT_C(complete->Get()->Success, complete->Get()->Message);
                    UNIT_ASSERT_VALUES_EQUAL(prepares, 0);
                    UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesLoaded, 0);
                    UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesFailed, env.ExpectedUniqueCount);
                }
                UNIT_ASSERT_STRING_CONTAINS(logs.Snapshot(), "Invalid or oversized warmup group metadata; skipping query");
            }
        }

        Y_UNIT_TEST(WarmupMaxNodesToRequestZero) {
            TWarmupTestParams params;
            params.UserSids = {"user0", "user1", "user2"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(10);
            warmupActorConfig.HardDeadline = TDuration::Seconds(20);
            warmupActorConfig.MaxNodesToRequest = 0;

            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed with MaxNodesToRequest=0: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded > 0,
                "Should load entries when querying all nodes: " << warmupComplete->Get()->EntriesLoaded);
        }

        Y_UNIT_TEST(WarmupSlowFetchHardDeadline) {
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.UserSids = {"user0"};
            params.FillImplicitParams = false;

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(3);
            warmupActorConfig.HardDeadline = TDuration::Seconds(6);

            auto warmupEdge = env.Runtime.AllocateEdgeActor(env.NodeId);
            auto* warmupActor = CreateKqpWarmupActor(warmupActorConfig, "/Root", "", {warmupEdge});
            auto warmupActorId = env.Runtime.Register(warmupActor, env.NodeId);

            const auto compileBlocker = env.Runtime.AddObserver<TEvKqp::TEvQueryResponse>(
                [warmupActorId](TEvKqp::TEvQueryResponse::TPtr& ev) {
                    if (ev->Recipient == warmupActorId) {
                        ev.Reset();
                    }
                });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
                env.Runtime.DispatchEvents(opts, TDuration::Seconds(1));
            }

            env.Runtime.Send(IEventHandle::Create(warmupActorId, warmupEdge,
                NActors::NewEvent<TEvStartWarmup>(env.NodeCount, CollectNodeIds(env))), env.NodeId);
            auto warmupComplete = env.Runtime.GrabEdgeEvent<TEvKqpWarmupComplete>(
                warmupEdge, warmupActorConfig.HardDeadline + TDuration::Seconds(5));

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete via hard deadline");
            UNIT_ASSERT_C(!warmupComplete->Get()->Success,
                "Warmup should fail when compilations are stuck (hard deadline): "
                << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded == 0,
                "No compilations should succeed when responses are blocked, loaded: "
                << warmupComplete->Get()->EntriesLoaded);
        }

        Y_UNIT_TEST(WarmupAllCompilationsFail) {
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.UserSids = {"user0"};
            params.FillImplicitParams = false;

            TCapturedLog logs(/* appendNewline */ true);
            TKikimrRunner kikimr(MakeWarmupTestSettings(params).SetLogCapture(logs));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);
            env.Runtime.SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NLog::PRI_WARN);

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(5);
            warmupActorConfig.HardDeadline = TDuration::Seconds(15);

            auto warmupEdge = env.Runtime.AllocateEdgeActor(env.NodeId);
            auto* warmupActor = CreateKqpWarmupActor(warmupActorConfig, "/Root", "", {warmupEdge});
            auto warmupActorId = env.Runtime.Register(warmupActor, env.NodeId);

            ui32 responses = 0;
            const auto compileObserver = env.Runtime.AddObserver<TEvKqp::TEvQueryResponse>(
                [&](TEvKqp::TEvQueryResponse::TPtr& ev) {
                    if (ev->Recipient == warmupActorId) {
                        ev->Get()->Record.SetYdbStatus(responses++ == 0
                            ? Ydb::StatusIds::SCHEME_ERROR : Ydb::StatusIds::UNAUTHORIZED);
                    }
                });

            {
                TDispatchOptions opts;
                opts.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
                env.Runtime.DispatchEvents(opts, TDuration::Seconds(1));
            }

            env.Runtime.Send(IEventHandle::Create(warmupActorId, warmupEdge,
                NActors::NewEvent<TEvStartWarmup>(env.NodeCount, CollectNodeIds(env))), env.NodeId);
            auto warmupComplete = env.Runtime.GrabEdgeEvent<TEvKqpWarmupComplete>(
                warmupEdge, warmupActorConfig.HardDeadline + TDuration::Seconds(1));

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed even when all compilations fail: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL_C(warmupComplete->Get()->EntriesLoaded, 0,
                "No entries should be loaded when all compilations fail");
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesFailed > 0,
                "All compilations should be counted as failed. Failed: " << warmupComplete->Get()->EntriesFailed);
            UNIT_ASSERT(responses > 2);
            ui32 warnings = 0;
            const TString logSnapshot = logs.Snapshot();
            for (TStringBuf line : StringSplitter(logSnapshot).Split('\n')) {
                if (line.Contains("Query compilation failed")) {
                    UNIT_ASSERT(line.Contains(warnings == 0 ? "SCHEME_ERROR" : "UNAUTHORIZED"));
                    ++warnings;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(warnings, 2);
        }

        Y_UNIT_TEST(WarmupQueryTypePropagation) {
            TWarmupTestParams params;
            params.UserSids = {"user0"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            auto cacheEntries = GetCompileCacheEntries(kikimr, false);
            UNIT_ASSERT_C(!cacheEntries.empty(), "Cache should have entries");

            {
                auto db = kikimr.GetTableClient();
                auto session = db.CreateSession().GetValueSync().GetSession();
                auto result = session.ExecuteDataQuery(
                    "SELECT QueryType FROM `/Root/.sys/compile_cache_queries` WHERE QueryType IS NOT NULL AND QueryType != '' LIMIT 1",
                    TTxControl::BeginTx().CommitTx()
                ).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
                auto rs = result.GetResultSet(0);
                TResultSetParser parser(rs);
                UNIT_ASSERT_C(parser.TryNextRow(), "Should have at least one entry with QueryType");
                auto queryType = *parser.ColumnParser("QueryType").GetOptionalUtf8();
                UNIT_ASSERT_C(!queryType.empty(),
                    "QueryType should not be empty for cached queries");
                UNIT_ASSERT_C(queryType.contains("QUERY_TYPE_SQL_"),
                    "QueryType should be a valid EQueryType name, got: " << queryType);
            }

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded > 0,
                "Should compile queries with proper QueryType: " << warmupComplete->Get()->EntriesLoaded);
            VerifyQueriesServedFromCache(kikimr, params.UserSids, false);
        }

        Y_UNIT_TEST(WarmupEmptyDatabase) {
            TWarmupTestParams params;
            params.UserSids = {"user0"};
            params.FillCache = false;
            params.FillImplicitParams = false;
            params.UseRealThreads = false;

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            auto& runtime = *kikimr.GetTestServer().GetRuntime();

            auto warmupEdge = runtime.AllocateEdgeActor(0);
            auto* warmupActor = CreateKqpWarmupActor(
                TKqpWarmupConfig{.SoftDeadline = TDuration::Seconds(5), .HardDeadline = TDuration::Seconds(10)},
                "", "", {warmupEdge});
            runtime.Register(warmupActor, 0);

            auto warmupComplete = runtime.GrabEdgeEvent<TEvKqpWarmupComplete>(
                warmupEdge, TDuration::Seconds(10));

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete for empty database");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed (skip) for empty database: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL_C(warmupComplete->Get()->EntriesLoaded, 0,
                "No entries should be loaded for empty database");
            UNIT_ASSERT_VALUES_EQUAL_C(warmupComplete->Get()->EntriesFailed, 0,
                "No entries should fail for empty database");
        }

        Y_UNIT_TEST(WarmupUnsupportedSysviewDoesNotRetry) {
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.UserSids = {"user0"};
            params.FillImplicitParams = false;

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            ui32 fetches = 0;
            ui32 prepares = 0;
            const auto queryObserver = env.Runtime.AddObserver<TEvKqp::TEvQueryRequest>(
                [&](TEvKqp::TEvQueryRequest::TPtr& ev) {
                    if (ev->Recipient != MakeKqpProxyID(env.Runtime.GetNodeId(env.NodeId))) {
                        return;
                    }
                    prepares += ev->Get()->GetIsWarmupCompilation();
                    fetches += ev->Get()->GetQuery().Contains("/.sys/compile_cache_queries");
                });
            const auto sysviewObserver = env.Runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesRequest>(
                [&](TEvKqp::TEvListQueryCacheQueriesRequest::TPtr& ev) {
                    auto response = std::make_unique<TEvKqp::TEvListQueryCacheQueriesResponse>();
                    response->Record.SetNodeId(ev->Cookie);
                    response->Record.SetStatus(Ydb::StatusIds::UNSUPPORTED);
                    NYql::TIssue issue("Compile cache view and warmup are not supported for serverless or shared resource databases");
                    issue.SetCode(NKikimrIssues::TIssuesIds::ACCESS_DENIED, NYql::TSeverityIds::S_ERROR);
                    NYql::TIssues issues;
                    issues.AddIssue(std::move(issue));
                    NYql::IssuesToMessage(issues, response->Record.MutableIssues());
                    env.Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.release()));
                    ev.Reset();
                });

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(5);
            warmupActorConfig.HardDeadline = TDuration::Seconds(10);

            auto warmupComplete = RunWarmup(env, warmupActorConfig,
                warmupActorConfig.HardDeadline + TDuration::Seconds(1), /*waitBootstrap*/ true);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success, warmupComplete->Get()->Message);
            UNIT_ASSERT_STRING_CONTAINS(warmupComplete->Get()->Message,
                "Skipped: Compile cache view and warmup are not supported for serverless or shared resource databases");
            UNIT_ASSERT_VALUES_EQUAL(warmupComplete->Get()->EntriesLoaded, 0);
            UNIT_ASSERT_VALUES_EQUAL(warmupComplete->Get()->EntriesFailed, 0);
            env.Runtime.SimulateSleep(TDuration::Seconds(1));
            UNIT_ASSERT_VALUES_EQUAL(prepares, 0);
            // Main fetch and diagnostic count; neither should be retried.
            UNIT_ASSERT_C(fetches > 0 && fetches <= 2, "Fetch requests: " << fetches);
        }

        Y_UNIT_TEST_TWIN(WarmupUnavailableSysview, AccessDenied) {
            // All peers fail: warmup fails AND PeerScanWarnings bumps once per failing peer.
            TWarmupTestParams params;
            params.UseRealThreads = false;
            params.UserSids = {"user0"};
            params.FillImplicitParams = false;

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
            const i64 warningsBefore = counters.CompileCacheViewPeerScanWarnings->Val();

            // The warmup actor spawns two concurrent actors that both query .sys/compile_cache_queries,
            // generating TEvListQueryCacheQueriesRequest: TFetchCacheActor and TFetchTruncatedCountActor.
            // Intercept them both.
            std::atomic<ui32> sysviewRequestCount{0};
            const auto sysviewObserver = env.Runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesRequest>(
                [&](TEvKqp::TEvListQueryCacheQueriesRequest::TPtr& ev) {
                    sysviewRequestCount++;
                    auto response = std::make_unique<TEvKqp::TEvListQueryCacheQueriesResponse>();
                    response->Record.SetNodeId(ev->Cookie);
                    response->Record.SetStatus(AccessDenied ? Ydb::StatusIds::UNAUTHORIZED : Ydb::StatusIds::UNAVAILABLE);
                    NYql::TIssue issue("Compile cache is not available");
                    if (AccessDenied) {
                        issue.SetCode(NKikimrIssues::TIssuesIds::ACCESS_DENIED, NYql::TSeverityIds::S_ERROR);
                    }
                    NYql::TIssues issues;
                    issues.AddIssue(std::move(issue));
                    NYql::IssuesToMessage(issues, response->Record.MutableIssues());
                    env.Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.release()));
                    ev.Reset();
                });

            TKqpWarmupConfig warmupActorConfig;
            warmupActorConfig.SoftDeadline = TDuration::Seconds(5);
            warmupActorConfig.HardDeadline = TDuration::Seconds(10);

            auto warmupComplete = RunWarmup(env, warmupActorConfig,
                warmupActorConfig.HardDeadline + TDuration::Seconds(1), /*waitBootstrap*/ true);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(!warmupComplete->Get()->Success,
                "Warmup should fail when sysview is unavailable: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->Message.Contains("Fetch failed"),
                "Message should indicate fetch failure: " << warmupComplete->Get()->Message);

            // Truncated-count fetch is async — drain it so its SkipCurrentNode
            // events land before we compare counter to intercept count.
            env.Runtime.SimulateSleep(TDuration::Seconds(1));

            const ui32 intercepted = sysviewRequestCount.load();
            UNIT_ASSERT_C(intercepted >= 1,
                "At least one sysview request should have been intercepted");

            const i64 warningsAfter = counters.CompileCacheViewPeerScanWarnings->Val();
            const i64 delta = warningsAfter - warningsBefore;
            UNIT_ASSERT_VALUES_EQUAL_C(delta, static_cast<i64>(intercepted),
                "CompileCacheView/PeerScanWarnings must increment exactly once per failing"
                " peer scan event (intercepted=" << intercepted << ", delta=" << delta
                << ", before=" << warningsBefore << ", after=" << warningsAfter << ")");
        }
        Y_UNIT_TEST(WarmupMixedQueryTypes) {
            TWarmupTestParams params;
            params.UserSids = {"user0"};
            params.FillCache = false;
            params.FillImplicitParams = false;

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            auto& runtime = *kikimr.GetTestServer().GetRuntime();

            GrantPermissions(kikimr, "/Root/KeyValue", {"user0"}, false);

            TDriverConfig driverConfig;
            driverConfig
                .SetEndpoint(kikimr.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken("user0@builtin");
            auto driver = NYdb::TDriver(driverConfig);

            // 1. DML via Table API (QUERY_TYPE_SQL_DML)
            {
                auto tableClient = NYdb::NTable::TTableClient(driver);
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                TExecDataQuerySettings settings;
                settings.KeepInQueryCache(true);
                auto result = session.ExecuteDataQuery(
                    "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = 0",
                    TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                    "DML query failed: " << result.GetIssues().ToString());
            }

            // 2. SCAN via Table API (QUERY_TYPE_SQL_SCAN)
            {
                auto tableClient = NYdb::NTable::TTableClient(driver);
                auto it = tableClient.StreamExecuteScanQuery(
                    "SELECT Key FROM `/Root/KeyValue` LIMIT 1").GetValueSync();
                UNIT_ASSERT_C(it.IsSuccess(), "Scan query failed: " << it.GetIssues().ToString());
                while (true) {
                    auto part = it.ReadNext().GetValueSync();
                    if (!part.IsSuccess()) break;
                }
            }

            // 3. GENERIC_QUERY via Query API (QUERY_TYPE_SQL_GENERIC_QUERY)
            {
                auto queryClient = NYdb::NQuery::TQueryClient(driver);
                auto result = queryClient.ExecuteQuery(
                    "SELECT 100 AS generic_result",
                    NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                    "Generic query failed: " << result.GetIssues().ToString());
            }

            // 4. GENERIC_SCRIPT via Query API (QUERY_TYPE_SQL_GENERIC_SCRIPT)
            {
                auto queryClient = NYdb::NQuery::TQueryClient(driver);
                auto scriptOp = queryClient.ExecuteScript("SELECT 200 AS script_result").ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(scriptOp.Status().GetStatus(), NYdb::EStatus::SUCCESS,
                    "Script submit failed: " << scriptOp.Status().GetIssues().ToString());

                NYdb::NOperation::TOperationClient opClient(driver);
                for (int i = 0; i < 100; ++i) {
                    auto op = opClient.Get<NYdb::NQuery::TScriptExecutionOperation>(
                        scriptOp.Id()).GetValueSync();
                    if (op.Ready()) break;
                    UNIT_ASSERT_C(op.Status().IsSuccess(),
                        "Script poll failed: " << op.Status().GetIssues().ToString());
                    Sleep(TDuration::MilliSeconds(100));
                }
            }

            // Verify sysview has different QueryType entries
            {
                auto edgeActor = runtime.AllocateEdgeActor(0);
                auto compileServiceId = MakeKqpCompileServiceID(runtime.GetNodeId(0));
                auto* request = new TEvKqp::TEvListQueryCacheQueriesRequest();
                request->Record.SetTenantName("/Root");
                request->Record.SetFreeSpace(1024 * 1024);
                runtime.Send(new IEventHandle(compileServiceId, edgeActor, request), 0);

                auto response = runtime.GrabEdgeEvent<TEvKqp::TEvListQueryCacheQueriesResponse>(
                    edgeActor, TDuration::Seconds(5));
                UNIT_ASSERT_C(response, "Failed to get cache entries");

                THashSet<TString> foundTypes;
                for (const auto& entry : response->Get()->Record.GetCacheCacheQueries()) {
                    if (!entry.GetQueryType().empty()) {
                        foundTypes.insert(entry.GetQueryType());
                    }
                }

                Cerr << "Found QueryTypes in cache: " << JoinSeq(", ", foundTypes) << Endl;
                UNIT_ASSERT_C(foundTypes.contains("QUERY_TYPE_SQL_DML"),
                    "Cache should have DML entries. Found: " << JoinSeq(", ", foundTypes));
                UNIT_ASSERT_C(foundTypes.contains("QUERY_TYPE_SQL_GENERIC_QUERY") ||
                              foundTypes.contains("QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY"),
                    "Cache should have Generic Query entries. Found: " << JoinSeq(", ", foundTypes));
            }

            TWarmupTestEnv env{kikimr, runtime, false, 0, params.NodeCount, params.UserSids, 0};
            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor did not complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed for mixed query types: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded >= 3,
                "Should load at least 3 entries (DML + scan + generic). Loaded: "
                << warmupComplete->Get()->EntriesLoaded);
            UNIT_ASSERT_VALUES_EQUAL_C(warmupComplete->Get()->EntriesFailed, 0,
                "No entries should fail. Failed: " << warmupComplete->Get()->EntriesFailed);
        }

        Y_UNIT_TEST(WarmupTruncatedCountStats) {
            TWarmupTestParams params;
            params.UserSids = {"user0"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed: " << warmupComplete->Get()->Message);

            Sleep(TDuration::Seconds(2));

            i64 truncated = counters.WarmupQueriesTruncated->Val();
            i64 emptyQueryType = counters.WarmupQueriesEmptyQueryType->Val();

            UNIT_ASSERT_VALUES_EQUAL_C(truncated, 0,
                "No queries should be truncated (all queries are small). "
                "Truncated: " << truncated);

            Cerr << "WarmupTruncatedCountStats: truncated=" << truncated
                 << ", emptyQueryType=" << emptyQueryType
                 << ", loaded=" << warmupComplete->Get()->EntriesLoaded
                 << ", failed=" << warmupComplete->Get()->EntriesFailed
                 << Endl;
        }

        Y_UNIT_TEST(WarmupParameterTypeParsing) {
            TWarmupTestParams params;
            params.UserSids = {};
            params.FillCache = false;
            params.FillImplicitParams = false;

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);
            auto db = kikimr.GetTableClient();

            const TString explicitOptQuery =
                "DECLARE $key AS Uint32?; "
                "SELECT Key, Value FROM `/Root/KeyValue` WHERE $key IS NULL OR Key = $key;";

            const TString implicitQuery =
                "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = $implKey;";

            {
                auto session = db.CreateSession().GetValueSync().GetSession();
                auto result = session.ExecuteDataQuery(
                    explicitOptQuery,
                    TTxControl::BeginTx().CommitTx(),
                    TParamsBuilder().AddParam("$key").OptionalUint32(1).Build().Build(),
                    TExecDataQuerySettings().KeepInQueryCache(true)
                ).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }
            {
                auto session = db.CreateSession().GetValueSync().GetSession();
                auto result = session.ExecuteDataQuery(
                    implicitQuery,
                    TTxControl::BeginTx().CommitTx(),
                    TParamsBuilder().AddParam("$implKey").Uint32(1).Build().Build(),
                    TExecDataQuerySettings().KeepInQueryCache(true)
                ).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);
            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup should succeed: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded > 0,
                "Warmup must compile at least one entry, loaded: " << warmupComplete->Get()->EntriesLoaded);


            auto verifyFromCache = [&](const TString& query, const TParams& queryParams) {
                auto session = db.CreateSession().GetValueSync().GetSession();
                TExecDataQuerySettings settings;
                settings.KeepInQueryCache(true);
                settings.CollectQueryStats(ECollectQueryStatsMode::Basic);
                auto result = session.ExecuteDataQuery(
                    query, TTxControl::BeginTx().CommitTx(), queryParams, settings
                ).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                auto stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
                UNIT_ASSERT_C(stats.compilation().from_cache(),
                    "Query must be served from cache after warmup "
                    "(parameter types in Metadata JSON were not parsed correctly):\n" << query);
            };

            verifyFromCache(explicitOptQuery,
                TParamsBuilder().AddParam("$key").OptionalUint32(1).Build().Build());
            verifyFromCache(implicitQuery,
                TParamsBuilder().AddParam("$implKey").Uint32(1).Build().Build());
        }

        Y_UNIT_TEST_TWIN(ObservationWindowHitsAreAttributedToWarmup, CompileCacheV2) {
            TWarmupTestParams params;
            params.CompileCacheV2 = CompileCacheV2;
            params.UserSids = {"user0"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);

            const i64 hitsBeforeWarmup = counters.WarmupHitsInWindow->Val();
            const i64 savedMsBeforeWarmup = counters.WarmupSavedCompileMs->Val();

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup must succeed: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded > 0,
                "Warmup must populate at least one entry");

            VerifyQueriesServedFromCache(kikimr, env.UserSids, env.IsThreadLocked);

            const i64 hitsAfterFirstClientRound = counters.WarmupHitsInWindow->Val();
            const i64 savedMsAfterFirstClientRound = counters.WarmupSavedCompileMs->Val();

            UNIT_ASSERT_C(hitsAfterFirstClientRound > hitsBeforeWarmup,
                "First client request hitting a warmup entry must increment WarmupHitsInWindow"
                << " (was " << hitsBeforeWarmup << ", now " << hitsAfterFirstClientRound << ")");
            UNIT_ASSERT_C(savedMsAfterFirstClientRound >= savedMsBeforeWarmup,
                "WarmupSavedCompileMs must be non-decreasing"
                << " (was " << savedMsBeforeWarmup << ", now " << savedMsAfterFirstClientRound << ")");

            // The cache UT covers repeated hits for V2.
            if (!CompileCacheV2) {
                VerifyQueriesServedFromCache(kikimr, env.UserSids, env.IsThreadLocked);
                UNIT_ASSERT_VALUES_EQUAL_C(counters.WarmupHitsInWindow->Val(), hitsAfterFirstClientRound,
                    "Repeated client hits on the same warmup uid must not be counted again");
            }
        }

        Y_UNIT_TEST_TWIN(ObservationWindowHitsAreAttributedToWarmupQueryApi, CompileCacheV2) {
            TWarmupTestParams params;
            params.CompileCacheV2 = CompileCacheV2;
            params.UserSids = {"user0"};
            params.FillCache = false;
            params.FillImplicitParams = false;

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            const bool isThreadLocked = !params.UseRealThreads;
            GrantPermissions(kikimr, "/Root/KeyValue", params.UserSids, isThreadLocked);

            NYdb::TDriver pinnedDriver(NYdb::TDriverConfig()
                .SetEndpoint(kikimr.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken(params.UserSids[0] + "@builtin")
                .SetDiscoveryMode(NYdb::EDiscoveryMode::Off));
            NYdb::NQuery::TQueryClient pinnedClient(pinnedDriver);
            auto pinnedSession = pinnedClient.GetSession().GetValueSync().GetSession();

            FillCacheQueryApi(kikimr, pinnedSession, params.UserSids, isThreadLocked);

            // Cache is filled via Query API, not PrepareWarmupTest, so build env manually.
            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            TWarmupTestEnv env{kikimr, runtime, isThreadLocked, 0,
                params.NodeCount, params.UserSids, 0};

            NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);

            const i64 hitsBeforeWarmup = counters.WarmupHitsInWindow->Val();
            const i64 savedMsBeforeWarmup = counters.WarmupSavedCompileMs->Val();

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup must succeed: " << warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded > 0,
                "Warmup must populate at least one Query API entry");

            VerifyQueriesServedFromCacheQueryApi(kikimr, pinnedSession,
                env.UserSids, env.IsThreadLocked);

            const i64 hitsAfterFirstClientRound = counters.WarmupHitsInWindow->Val();
            const i64 savedMsAfterFirstClientRound = counters.WarmupSavedCompileMs->Val();

            UNIT_ASSERT_C(hitsAfterFirstClientRound > hitsBeforeWarmup,
                "[QueryAPI] First client request hitting a warmup entry must increment "
                "WarmupHitsInWindow (was " << hitsBeforeWarmup
                << ", now " << hitsAfterFirstClientRound << ")");
            UNIT_ASSERT_C(savedMsAfterFirstClientRound >= savedMsBeforeWarmup,
                "[QueryAPI] WarmupSavedCompileMs must be non-decreasing (was "
                << savedMsBeforeWarmup << ", now " << savedMsAfterFirstClientRound << ")");

            VerifyQueriesServedFromCacheQueryApi(kikimr, pinnedSession,
                env.UserSids, env.IsThreadLocked);

            const i64 hitsAfterSecondClientRound = counters.WarmupHitsInWindow->Val();
            UNIT_ASSERT_VALUES_EQUAL_C(hitsAfterSecondClientRound, hitsAfterFirstClientRound,
                "[QueryAPI] Repeated client hits on the same warmup uid must not be counted again");

            pinnedDriver.Stop(true);
        }

        Y_UNIT_TEST_TWIN(ObservationWindowCountsMissesOnly, CompileCacheV2) {
            TWarmupTestParams params;
            params.CompileCacheV2 = CompileCacheV2;
            params.UserSids = {"user0"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success, warmupComplete->Get()->Message);
            UNIT_ASSERT_C(warmupComplete->Get()->EntriesLoaded > 0,
                "Warmup must populate at least one entry so the window can open");

            const i64 missesBeforeFreshQuery = counters.WarmupMissesInWindow->Val();

            // Constant Key=4242 is outside the set used by PrepareWarmupTest.
            const TString freshQuery =
                "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = 4242";
            auto result = ExecuteQueryWithCache(kikimr, "user0", freshQuery, env.IsThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                "Fresh query must succeed: " << result.GetIssues().ToString());

            const i64 missesAfterFreshQuery = counters.WarmupMissesInWindow->Val();
            UNIT_ASSERT_C(missesAfterFreshQuery > missesBeforeFreshQuery,
                "A cache miss inside the observation window must bump WarmupMissesInWindow"
                << " (was " << missesBeforeFreshQuery << ", now " << missesAfterFreshQuery << ")");
        }

        Y_UNIT_TEST_TWIN(ObservationWindowDoesNotOpenWithoutWarmupInserts, CompileCacheV2) {
            TWarmupTestParams params;
            params.CompileCacheV2 = CompileCacheV2;
            params.UserSids = {"user0"};
            params.FillCache = false;
            params.FillImplicitParams = false;

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);
            UNIT_ASSERT_C(warmupComplete, "Warmup must complete");
            UNIT_ASSERT_VALUES_EQUAL_C(warmupComplete->Get()->EntriesLoaded, 0,
                "No entries expected in empty-cache scenario");

            const i64 hitsBefore = counters.WarmupHitsInWindow->Val();
            const i64 missesBefore = counters.WarmupMissesInWindow->Val();
            const i64 savedMsBefore = counters.WarmupSavedCompileMs->Val();

            const TString anyQuery =
                "SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = 7";
            auto result = ExecuteQueryWithCache(kikimr, "user0", anyQuery, env.IsThreadLocked);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS,
                result.GetIssues().ToString());

            UNIT_ASSERT_VALUES_EQUAL_C(counters.WarmupHitsInWindow->Val(), hitsBefore,
                "WarmupHitsInWindow must not change when window is not open");
            UNIT_ASSERT_VALUES_EQUAL_C(counters.WarmupMissesInWindow->Val(), missesBefore,
                "WarmupMissesInWindow must not change when window is not open");
            UNIT_ASSERT_VALUES_EQUAL_C(counters.WarmupSavedCompileMs->Val(), savedMsBefore,
                "WarmupSavedCompileMs must not change when window is not open");
        }

        Y_UNIT_TEST(CompileCacheViewPeerScanWarningsCounterClean) {
            // Sanity check: when every peer responds cleanly, the counter must NOT move.
            TWarmupTestParams params;
            params.UserSids = {"user0"};

            TKikimrRunner kikimr(MakeWarmupTestSettings(params));
            TWarmupTestEnv env = PrepareWarmupTest(kikimr, params);

            NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
            const i64 warningsBefore = counters.CompileCacheViewPeerScanWarnings->Val();

            TKqpWarmupConfig warmupActorConfig;
            auto warmupComplete = RunWarmup(env, warmupActorConfig, warmupActorConfig.HardDeadline);

            UNIT_ASSERT_C(warmupComplete, "Warmup actor must complete");
            UNIT_ASSERT_C(warmupComplete->Get()->Success,
                "Warmup must succeed: " << warmupComplete->Get()->Message);

            const i64 warningsAfter = counters.CompileCacheViewPeerScanWarnings->Val();
            UNIT_ASSERT_VALUES_EQUAL_C(warningsAfter, warningsBefore,
                "CompileCacheView/PeerScanWarnings must stay flat on clean scan"
                << " (before=" << warningsBefore << ", after=" << warningsAfter << ")");
        }

    } // Y_UNIT_TEST_SUITE(KqpWarmup)

} // namespace NKikimr::NKqp
