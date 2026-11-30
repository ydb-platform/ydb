#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/tx.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>

#include <library/cpp/json/json_reader.h>

#include <array>
#include <cmath>
#include <limits>
#include <set>
#include <utility>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

TKikimrRunner MakeRunner(bool enableHybridSearch = true, bool enableCompactFulltextIndex = false,
        bool enableIndexStreamWrite = false, bool useRealThreads = true,
        bool enableVectorSearchActor = true) {
    // Fix the kmeans-tree build sampling seed so the index tree is reproducible run-to-run (otherwise it
    // seeds from the tablet id). Combined with the exhaustive search probe in TargetDecl below, this makes
    // the vector branch fully deterministic. See gVectorIndexSeed in schemeshard_impl.h (tests only).
    NSchemeShard::gVectorIndexSeed = 1337;

    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);
    featureFlags.SetEnableCompactFulltextIndex(enableCompactFulltextIndex);
    auto settings = TKikimrSettings()
        .SetFeatureFlags(featureFlags)
        .SetUseRealThreads(useRealThreads)
        .SetEnableStrictSerializableIsolation(true);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    // EnableHybridSearch is on by default; the explicit set both documents the dependency and lets
    // DisabledByFlag exercise the off path.
    settings.AppConfig.MutableTableServiceConfig()->SetEnableHybridSearch(enableHybridSearch);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(enableVectorSearchActor);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(enableIndexStreamWrite);
    return TKikimrRunner(settings);
}

TKikimrRunner MakeRunnerWithCompact(bool compact, bool enableFulltextPrefix = false,
        bool enableVectorSearchActor = true) {
    NSchemeShard::gVectorIndexSeed = 1337;
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);
    featureFlags.SetEnableCompactFulltextIndex(compact);
    featureFlags.SetEnableFulltextIndexPrefix(enableFulltextPrefix);
    auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableHybridSearch(true);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(enableVectorSearchActor);
    return TKikimrRunner(settings);
}

void ExecOk(TQueryClient& db, const TString& sql) {
    auto result = db.ExecuteQuery(sql, TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

// 2D uint8 vectors packed into the Knn binary format. Target is [250,10]; distances to target rank:
//   Doc2 (exact) < Doc1 (near) < Doc4 (mid) < Doc3 (opposite).
// Fulltext "cats" matches only Doc1 ("cats" x3) and Doc3 ("cats" x1); Doc2/Doc4 are absent from the
// fulltext branch and so get the penalty rank there. The fusion therefore puts the text-relevant docs
// {1,3} above the text-irrelevant {2,4} — even though Doc2 is the nearest vector match — which is the
// whole point. (The order *within* each group depends on the approximate k-means ranking and is not
// asserted; see FusesBothBranches.)
const char* Vec(int idx) {
    switch (idx) {
        case 1: return "[240, 15]";
        case 2: return "[250, 10]";
        case 3: return "[10, 250]";
        case 4: return "[200, 60]";
    }
    return "[0, 0]";
}

TString Emb(int idx) {
    return Sprintf(R"(Untag(Knn::ToBinaryStringUint8(Cast(%s AS List<Uint8>)), "Uint8Vector"))", Vec(idx));
}

TString Emb(ui32 x, ui32 y) {
    return Sprintf(R"(Untag(Knn::ToBinaryStringUint8(Cast([%u, %u] AS List<Uint8>)), "Uint8Vector"))", x, y);
}

void CreateDocs(TQueryClient& db, const TString& table = "/Root/Docs", bool categoryNotNull = true) {
    ExecOk(db, Sprintf(R"sql(
        CREATE TABLE `%s` (
            Key Uint64,
            Text Utf8,
            Embedding String,
            Category Utf8 %s,
            PRIMARY KEY (Key)
        );
    )sql", table.c_str(), categoryNotNull ? "NOT NULL" : ""));
}

void UpsertDocs(TQueryClient& db, const TString& table = "/Root/Docs") {
    ExecOk(db, Sprintf(R"sql(
        UPSERT INTO `%s` (Key, Text, Embedding, Category) VALUES
            (1u, "cats cats cats love", %s, "a"),
            (2u, "dogs and foxes run",  %s, "a"),
            (3u, "cats sleep",          %s, "b"),
            (4u, "birds fly high",      %s, "b");
    )sql", table.c_str(), Emb(1).c_str(), Emb(2).c_str(), Emb(3).c_str(), Emb(4).c_str()));
}

void AddFulltextIndex(TQueryClient& db, const TString& table = "/Root/Docs", const TString& name = "ft_idx") {
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `%s` ADD INDEX %s
            GLOBAL USING fulltext_relevance
            ON (Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql", table.c_str(), name.c_str()));
}

void AddPrefixedFulltextIndex(TQueryClient& db, const TString& table = "/Root/Docs", const TString& name = "ft_idx") {
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `%s` ADD INDEX %s
            GLOBAL USING fulltext_relevance
            ON (Category, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql", table.c_str(), name.c_str()));
}

void AddVectorIndex(TQueryClient& db, const TString& table = "/Root/Docs", const TString& name = "vec_idx",
    const TString& metric = "distance=cosine")
{
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `%s` ADD INDEX %s
            GLOBAL USING vector_kmeans_tree
            ON (Embedding)
            WITH (%s, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql", table.c_str(), name.c_str(), metric.c_str()));
}

void AddManhattanVectorIndex(TQueryClient& db, const TString& table = "/Root/Docs",
        const TString& name = "manhattan_idx") {
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `%s` ADD INDEX %s
            GLOBAL USING vector_kmeans_tree
            ON (Embedding)
            WITH (distance=manhattan, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql", table.c_str(), name.c_str()));
}

void AddEuclideanVectorIndex(TQueryClient& db, const TString& table = "/Root/Docs",
        const TString& name = "euclidean_idx") {
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `%s` ADD INDEX %s
            GLOBAL USING vector_kmeans_tree
            ON (Embedding)
            WITH (distance=euclidean, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql", table.c_str(), name.c_str()));
}

void AddInnerProductVectorIndex(TQueryClient& db, const TString& table = "/Root/Docs",
        const TString& name = "inner_product_idx") {
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `%s` ADD INDEX %s
            GLOBAL USING vector_kmeans_tree
            ON (Embedding)
            WITH (similarity=inner_product, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql", table.c_str(), name.c_str()));
}

// A prefixed vector index (a prefix column before the vector column).
void AddPrefixedVectorIndex(TQueryClient& db, const TString& table = "/Root/Docs", const TString& name = "vp_idx") {
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `%s` ADD INDEX %s
            GLOBAL USING vector_kmeans_tree
            ON (Category, Embedding)
            WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql", table.c_str(), name.c_str()));
}

void CreateMultiPrefixDocs(TQueryClient& db) {
    ExecOk(db, R"sql(
        CREATE TABLE `/Root/MultiDocs` (
            Key Uint64,
            Region Utf8 NOT NULL,
            Category Utf8 NOT NULL,
            Text Utf8,
            Embedding String,
            PRIMARY KEY (Key)
        );
    )sql");
    ExecOk(db, Sprintf(R"sql(
        UPSERT INTO `/Root/MultiDocs` (Key, Region, Category, Text, Embedding) VALUES
            (1u, "r1", "a", "cats cats cats love", %s),
            (2u, "r1", "a", "dogs and foxes run",  %s),
            (3u, "r2", "a", "cats sleep",          %s),
            (4u, "r1", "b", "birds fly high",      %s);
    )sql", Emb(1).c_str(), Emb(2).c_str(), Emb(3).c_str(), Emb(4).c_str()));
}

void AddMultiPrefixedFulltextIndex(TQueryClient& db, const TString& name = "ft_multi") {
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `/Root/MultiDocs` ADD INDEX %s
            GLOBAL USING fulltext_relevance
            ON (Region, Category, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql", name.c_str()));
}

void AddMultiPrefixedVectorIndex(TQueryClient& db, const TString& name = "vec_multi") {
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `/Root/MultiDocs` ADD INDEX %s
            GLOBAL USING vector_kmeans_tree
            ON (Region, Category, Embedding)
            WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql", name.c_str()));
}

void SetupUserPkPrefixedDocs(TQueryClient& db) {
    ExecOk(db, R"sql(
        CREATE TABLE `/Root/UserDocs` (
            pk Uint64,
            user Utf8 NOT NULL,
            text Utf8,
            embedding String,
            PRIMARY KEY (pk)
        );
    )sql");
    ExecOk(db, Sprintf(R"sql(
        UPSERT INTO `/Root/UserDocs` (pk, user, text, embedding) VALUES
            (1u, "alice", "cats cats cats love", %s),
            (2u, "alice", "dogs and foxes run",  %s),
            (3u, "bob",   "cats sleep",          %s),
            (4u, "bob",   "birds fly high",      %s);
    )sql", Emb(1).c_str(), Emb(2).c_str(), Emb(3).c_str(), Emb(4).c_str()));
    ExecOk(db, R"sql(
        ALTER TABLE `/Root/UserDocs` ADD INDEX ft_idx
            GLOBAL USING fulltext_relevance
            ON (text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");
    ExecOk(db, R"sql(
        ALTER TABLE `/Root/UserDocs` ADD INDEX vec_idx
            GLOBAL USING vector_kmeans_tree
            ON (user, pk, embedding)
            WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql");
}

// The standard fixture used by most tests: 4 docs with a fulltext and a (non-prefixed) vector index.
void SetupDocs(TQueryClient& db) {
    CreateDocs(db);
    UpsertDocs(db);
    AddFulltextIndex(db);
    AddVectorIndex(db);
}

void SetupSearchTerms(TQueryClient& db) {
    ExecOk(db, R"sql(
        CREATE TABLE `/Root/SearchTerms` (
            Key Uint64,
            Term Utf8,
            PRIMARY KEY (Key)
        );
    )sql");
    ExecOk(db, R"sql(
        UPSERT INTO `/Root/SearchTerms` (Key, Term) VALUES
            (1u, "cats"u),
            (2u, "dogs"u),
            (3u, ""u),
            (4u, NULL);
    )sql");
}

void SetupLargeDocs(TQueryClient& db, ui32 count) {
    ExecOk(db, R"sql(
        CREATE TABLE `/Root/LargeDocs` (
            Key Uint64,
            Text Utf8,
            Embedding String,
            PRIMARY KEY (Key)
        );
    )sql");

    TStringBuilder upsert;
    upsert << "UPSERT INTO `/Root/LargeDocs` (Key, Text, Embedding) VALUES\n";
    for (ui32 key = 1; key <= count; ++key) {
        if (key != 1) {
            upsert << ",\n";
        }
        const char* text = key % 5 == 0 ? "needle needle" : "haystack";
        upsert << "(" << key << "u, \"" << text << "\", "
            << Emb((key * 37) % 256, (key * 53) % 256) << ")";
    }
    upsert << ";";
    ExecOk(db, upsert);
    AddFulltextIndex(db, "/Root/LargeDocs");
    AddVectorIndex(db, "/Root/LargeDocs");
}

void SetupTiedScoreDocs(TQueryClient& db) {
    ExecOk(db, R"sql(
        CREATE TABLE `/Root/TiedDocs` (
            Key Uint64,
            Text Utf8,
            Embedding String,
            PRIMARY KEY (Key)
        );
    )sql");
    ExecOk(db, Sprintf(R"sql(
        UPSERT INTO `/Root/TiedDocs` (Key, Text, Embedding) VALUES
            (1u, "same", %s),
            (2u, "same", %s),
            (3u, "same", %s),
            (4u, "same", %s);
    )sql", Emb(127, 128).c_str(), Emb(129, 128).c_str(), Emb(128, 127).c_str(), Emb(128, 129).c_str()));
    AddFulltextIndex(db, "/Root/TiedDocs");
    AddVectorIndex(db, "/Root/TiedDocs", "vec_idx", "distance=euclidean");
}

struct THybridPrefixMatrixShape {
    bool MultiPrefix;
    bool NullablePrefix;
    bool PkSuffix;
};

TString HybridPrefixMatrixTable(const THybridPrefixMatrixShape& shape) {
    return Sprintf("/Root/HybridPrefixMatrix_M%d_N%d_P%d",
        shape.MultiPrefix, shape.NullablePrefix, shape.PkSuffix);
}

void SetupHybridPrefixMatrixFixture(TQueryClient& db, const THybridPrefixMatrixShape& shape) {
    const TString table = HybridPrefixMatrixTable(shape);
    const char* nullability = shape.NullablePrefix ? "" : "NOT NULL";
    ExecOk(db, Sprintf(R"sql(
        CREATE TABLE `%s` (
            Key Uint64,
            Tenant Utf8 %s,
            Region Utf8 %s,
            Text Utf8,
            Embedding String,
            PRIMARY KEY (Key)
        );
    )sql", table.c_str(), nullability, nullability));
    ExecOk(db, Sprintf(R"sql(
        UPSERT INTO `%s` (Key, Tenant, Region, Text, Embedding) VALUES
            (1u, "a", "r1", "cats cats cats love", %s),
            (2u, "a", "r1", "dogs and foxes run",  %s),
            (3u, "b", "r1", "cats sleep",          %s),
            (4u, "b", "r2", "birds fly high",      %s);
    )sql", table.c_str(), Emb(1).c_str(), Emb(2).c_str(), Emb(3).c_str(), Emb(4).c_str()));
    AddFulltextIndex(db, table);

    TString indexColumns = "Tenant";
    if (shape.MultiPrefix) {
        indexColumns += ", Region";
    }
    if (shape.PkSuffix) {
        indexColumns += ", Key";
    }
    indexColumns += ", Embedding";
    ExecOk(db, Sprintf(R"sql(
        ALTER TABLE `%s` ADD INDEX vec_idx
            GLOBAL USING vector_kmeans_tree
            ON (%s)
            WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql", table.c_str(), indexColumns.c_str()));
}

void SetupMultiBranchDocs(TQueryClient& db) {
    ExecOk(db, R"sql(
        CREATE TABLE `/Root/MultiDocs` (
            Key Uint64,
            TextA Utf8,
            TextB Utf8,
            EmbeddingA String,
            EmbeddingB String,
            PRIMARY KEY (Key)
        );
    )sql");
    ExecOk(db, Sprintf(R"sql(
        UPSERT INTO `/Root/MultiDocs` (Key, TextA, TextB, EmbeddingA, EmbeddingB) VALUES
            (1u, "alpha alpha alpha", "plain", %s, %s),
            (2u, "plain", "beta beta beta", %s, %s),
            (3u, "alpha", "beta", %s, %s),
            (4u, "plain", "plain", %s, %s);
    )sql", Emb(1).c_str(), Emb(3).c_str(), Emb(2).c_str(), Emb(3).c_str(),
        Emb(3).c_str(), Emb(1).c_str(), Emb(4).c_str(), Emb(2).c_str()));
    ExecOk(db, R"sql(
        ALTER TABLE `/Root/MultiDocs` ADD INDEX ft_a
            GLOBAL USING fulltext_relevance
            ON (TextA)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");
    ExecOk(db, R"sql(
        ALTER TABLE `/Root/MultiDocs` ADD INDEX ft_b
            GLOBAL USING fulltext_relevance
            ON (TextB)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");
    ExecOk(db, R"sql(
        ALTER TABLE `/Root/MultiDocs` ADD INDEX vec_a
            GLOBAL USING vector_kmeans_tree
            ON (EmbeddingA)
            WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql");
    ExecOk(db, R"sql(
        ALTER TABLE `/Root/MultiDocs` ADD INDEX vec_b
            GLOBAL USING vector_kmeans_tree
            ON (EmbeddingB)
            WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
    )sql");
}

void RestartSchemeShard(TKikimrRunner& kikimr, const TString& path) {
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    runtime.Send(MakePipePerNodeCacheID(false), NActors::TActorId(),
        new TEvPipeCache::TEvForward(new TEvents::TEvPoisonPill(), TTestTxConfig::SchemeShard, false));
    Sleep(TDuration::Seconds(3));
    Tests::TClient::RefreshPathCache(&runtime, path);
}

// A real config-dispatcher update is delivered independently to the KQP proxy (which rebuilds the
// optimizer configuration used by workers) and the compile service (which invalidates cached plans when
// ShouldInvalidateCompileCache detects a relevant TableServiceConfig change). Deliver to both local
// subscribers and wait for their acknowledgements, exactly as the dispatcher would, so a stale cached
// HybridRank plan cannot mask the kill switch.
void UpdateHybridSearchConfig(TKikimrRunner& kikimr, bool enabled) {
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    const auto edgeActor = runtime.AllocateEdgeActor();

    NKikimrConfig::TAppConfig config;
    config.MutableFeatureFlags()->SetEnableFulltextIndex(true);
    auto* tableServiceConfig = config.MutableTableServiceConfig();
    tableServiceConfig->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    tableServiceConfig->SetEnableHybridSearch(enabled);

    for (const auto& service : {
            MakeKqpProxyID(runtime.GetNodeId()),
            MakeKqpCompileServiceID(runtime.GetNodeId())}) {
        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        *request->Record.MutableConfig() = config;
        runtime.Send(service, edgeActor, request.Release());
        auto response = runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(
            edgeActor, TDuration::Seconds(10));
        UNIT_ASSERT_C(response, "KQP service must acknowledge the runtime TableServiceConfig update");
    }
}

// The kmeans-tree search-probe pragma. Widens the probe to cover all clusters at every level
// (clusters=2, levels=2 => up to 4 leaf clusters) so the 4-doc vector branch is exhaustive: it returns
// all candidates ordered by their true distance, deterministically, instead of an approximate subset that
// can vary run-to-run.
//
// This MUST be >= the number of leaf clusters (4 here), not just the per-level cluster count (2). At "2"
// the probe prunes the far branch of the tree and drops the opposite-direction doc (doc3, vector
// [10,250]), so the vector branch returns only {2,1,4}. The fusion then ranks doc3 below the
// text-irrelevant doc2 -- giving [1,2,3,4] and defeating the "text-relevant docs lead" guarantee these
// tests assert. With "4" the probe visits every cluster, doc3 is recovered, and the fused order is the
// intended [1,3,2,4]. (The previous "2" only ever passed because an unordered-Top bug emitted rows in an
// arbitrary order that coincidentally matched; once the order became deterministic the undersized probe
// surfaced -- see FinalRankPreservesOrder.)
//
// PRAGMA must come before any DECLARE, which must come before any other statement -- so the prologue order
// is always: pragma, [declare], $target.
const TString SearchPragma = R"sql(
    pragma ydb.KMeansTreeSearchTopSize = "4";
)sql";

const TString TargetExpr = R"sql(
    $target = Untag(Knn::ToBinaryStringUint8(Cast([250, 10] AS List<Uint8>)), "Uint8Vector");
)sql";

// Standard query prologue (no parameters): pragma + $target.
const TString TargetDecl = SearchPragma + TargetExpr;

// Prologue for queries that DECLARE parameters: pragma + declare(s) + $target (DECLARE must precede $target).
TString TargetDeclWith(const TString& declares) {
    return SearchPragma + declares + TargetExpr;
}

std::vector<ui64> RunKeys(TQueryClient& db, const TString& sql) {
    auto result = db.ExecuteQuery(sql, TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    std::vector<ui64> keys;
    TResultSetParser parser(result.GetResultSet(0));
    while (parser.TryNextRow()) {
        keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
    }
    return keys;
}

void AssertVectorIndexInPlan(TQueryClient& db, const TString& sql, const TString& expectedIndex,
        const TVector<TString>& otherIndexes) {
    auto explainSettings = TExecuteQuerySettings().ExecMode(EExecMode::Explain);
    auto result = db.ExecuteQuery(sql, TTxControl::NoTx(), explainSettings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    UNIT_ASSERT(result.GetStats());
    const auto plan = result.GetStats()->GetPlan();
    UNIT_ASSERT_C(plan.has_value(), "missing query plan");
    UNIT_ASSERT_C(plan->find(expectedIndex.c_str()) != std::string::npos, *plan);
    for (const auto& index : otherIndexes) {
        UNIT_ASSERT_C(plan->find(index.c_str()) == std::string::npos,
            TStringBuilder() << "unexpected vector index '" << index << "' in plan:\n" << *plan);
    }
}

std::vector<ui64> RunKeysWithContext(TQueryClient& db, const TString& sql, const TString& context) {
    auto result = db.ExecuteQuery(sql, TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS,
        TStringBuilder() << context << ": " << result.GetIssues().ToString());
    std::vector<ui64> keys;
    TResultSetParser parser(result.GetResultSet(0));
    while (parser.TryNextRow()) {
        keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
    }
    return keys;
}

std::vector<ui64> RunUint64Column(TQueryClient& db, const TString& sql, const TString& column, const TParams& params,
        std::optional<bool> fromCache = std::nullopt) {
    TExecuteQuerySettings settings;
    if (fromCache) {
        settings.StatsMode(EStatsMode::Basic);
    }
    auto result = db.ExecuteQuery(sql, TTxControl::NoTx(), params, settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    if (fromCache) {
        UNIT_ASSERT(result.GetStats());
        const auto compilation = result.GetStats()->GetCompilation();
        UNIT_ASSERT(compilation);
        UNIT_ASSERT_VALUES_EQUAL_C(compilation->IsFromCache(), *fromCache, sql);
    }
    std::vector<ui64> values;
    TResultSetParser parser(result.GetResultSet(0));
    while (parser.TryNextRow()) {
        values.push_back(*parser.ColumnParser(column).GetOptionalUint64());
    }
    return values;
}

std::vector<ui64> RunKeys(TQueryClient& db, const TString& sql, const TParams& params,
        std::optional<bool> fromCache = std::nullopt) {
    return RunUint64Column(db, sql, "Key", params, fromCache);
}

void AssertKeySet(const std::vector<ui64>& keys, const std::set<ui64>& expected) {
    const std::set<ui64> actual(keys.begin(), keys.end());
    UNIT_ASSERT_VALUES_EQUAL_C(keys.size(), expected.size(), "hybrid keys must occur exactly once");
    UNIT_ASSERT_C(actual == expected, "unexpected hybrid key set");
}

std::pair<TString, std::vector<ui64>> RunSharedSearchKeys(TQueryClient& db, const TString& sql) {
    const auto result = db.ExecuteQuery(sql, TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, sql << "\n" << result.GetIssues().ToString());
    TResultSetParser parser(result.GetResultSet(0));
    TString search;
    std::vector<ui64> keys;
    while (parser.TryNextRow()) {
        const TString current(parser.ColumnParser("Search").GetUtf8());
        if (keys.empty()) {
            search = current;
        }
        UNIT_ASSERT_VALUES_EQUAL(current, search);
        keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
    }
    UNIT_ASSERT_C(search == "cats" || search == "dogs", sql << "\n" << NYdb::FormatResultSetYson(result.GetResultSet(0)));
    return {search, keys};
}

TString RunFailIssues(TQueryClient& db, const TString& sql) {
    auto result = db.ExecuteQuery(sql, TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(result.GetStatus() != EStatus::SUCCESS, "expected the query to fail, but it succeeded");
    return result.GetIssues().ToString();
}

TString RunBadRequestIssues(TQueryClient& db, const TString& sql) {
    auto result = db.ExecuteQuery(sql, TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
    return result.GetIssues().ToString();
}

TString RunBadRequestIssues(TQueryClient& db, const TString& sql, const TParams& params) {
    auto result = db.ExecuteQuery(sql, TTxControl::NoTx(), params).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
    return result.GetIssues().ToString();
}

} // namespace

Y_UNIT_TEST_SUITE(KqpHybridSearch) {

    // Pin the HybridSearch UDF contracts independently of the HybridRank optimizer. In particular,
    // weights are optional per branch: missing entries default to 1.0, while surplus entries are ignored.
    Y_UNIT_TEST(RrfUdfNumericEdges) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();

        auto result = db.ExecuteQuery(R"sql(
            SELECT
                HybridSearch::RRF(
                    Cast([] AS List<Uint64>), Cast([] AS List<Double>), 60.0) AS Empty,
                HybridSearch::RRF(
                    Cast([1, 2] AS List<Uint64>), Cast([] AS List<Double>), 0.0) AS Defaults,
                HybridSearch::RRF(
                    Cast([1, 2] AS List<Uint64>), Cast([2.0] AS List<Double>), 0.0) AS ShortWeights,
                HybridSearch::RRF(
                    Cast([1, 2] AS List<Uint64>), Cast([2.0, 3.0, 100.0] AS List<Double>), 0.0) AS LongWeights,
                HybridSearch::RRF(
                    Cast([2, 3] AS List<Uint64>), Cast([] AS List<Double>), -1.0) AS NegativeK,
                HybridSearch::RRF(
                    Cast([1] AS List<Uint64>), Cast([1e300] AS List<Double>), 0.0) AS LargeFiniteWeight,
                HybridSearch::RRF(
                    Cast([1] AS List<Uint64>), Cast([1.0] AS List<Double>), -0.999) AS NearZeroDenominator;
        )sql", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("Empty").GetDouble(), 0.0, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("Defaults").GetDouble(), 1.5, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("ShortWeights").GetDouble(), 2.5, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("LongWeights").GetDouble(), 3.5, 1e-12);
        // The UDF deliberately performs the formula as supplied; it does not validate K. Use ranks that
        // avoid a zero denominator so this test records that contract without pinning infinity/NaN output.
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("NegativeK").GetDouble(), 1.5, 1e-12);
        UNIT_ASSERT_C(std::isfinite(parser.ColumnParser("LargeFiniteWeight").GetDouble()),
            "a representable large weight must remain finite");
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("NearZeroDenominator").GetDouble(), 1000.0, 1e-7);
    }

    // Cover min-max normalization, raw fusion and all parallel-list length rules directly at the UDF
    // boundary. A zero/negative span contributes zero; omitted weights/similarity flags use their defaults.
    Y_UNIT_TEST(LinearFuseUdfNumericEdges) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();

        auto result = db.ExecuteQuery(R"sql(
            SELECT
                HybridSearch::LinearFuse(
                    Cast([] AS List<Double>), Cast([] AS List<Double>), Cast([] AS List<Double>),
                    Cast([] AS List<Double>), Cast([] AS List<Bool>), true) AS Empty,
                HybridSearch::LinearFuse(
                    Cast([2.0, 2.0] AS List<Double>), Cast([0.0, 0.0] AS List<Double>),
                    Cast([10.0, 10.0] AS List<Double>), Cast([] AS List<Double>),
                    Cast([true, false] AS List<Bool>), true) AS SimilarityAndDistance,
                HybridSearch::LinearFuse(
                    Cast([5.0, 7.0] AS List<Double>), Cast([5.0, 9.0] AS List<Double>),
                    Cast([5.0, 8.0] AS List<Double>), Cast([100.0, 100.0] AS List<Double>),
                    Cast([true, false] AS List<Bool>), true) AS NonPositiveSpans,
                HybridSearch::LinearFuse(
                    Cast([2.0, 3.0] AS List<Double>), Cast([] AS List<Double>),
                    Cast([] AS List<Double>), Cast([] AS List<Double>),
                    Cast([] AS List<Bool>), false) AS RawDefaults,
                HybridSearch::LinearFuse(
                    Cast([2.0, 3.0] AS List<Double>), Cast([] AS List<Double>),
                    Cast([] AS List<Double>), Cast([2.0] AS List<Double>),
                    Cast([true, false] AS List<Bool>), false) AS ShortWeights,
                HybridSearch::LinearFuse(
                    Cast([2.0] AS List<Double>), Cast([] AS List<Double>),
                    Cast([] AS List<Double>), Cast([3.0, 100.0] AS List<Double>),
                    Cast([true, false] AS List<Bool>), false) AS LongParallelLists,
                HybridSearch::LinearFuse(
                    Cast([1e150] AS List<Double>), Cast([] AS List<Double>), Cast([] AS List<Double>),
                    Cast([1e150] AS List<Double>), Cast([true] AS List<Bool>), false) AS LargeFiniteRaw;
        )sql", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("Empty").GetDouble(), 0.0, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("SimilarityAndDistance").GetDouble(), 1.0, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("NonPositiveSpans").GetDouble(), 0.0, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("RawDefaults").GetDouble(), 5.0, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("ShortWeights").GetDouble(), 1.0, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("LongParallelLists").GetDouble(), 6.0, 1e-12);
        UNIT_ASSERT_C(std::isfinite(parser.ColumnParser("LargeFiniteRaw").GetDouble()),
            "representable raw score and weight multiplication must remain finite");
    }

    Y_UNIT_TEST(UdfsRejectNonFiniteInputsAndResults) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();

        const auto assertFails = [&](const TString& expression, double value, TStringBuf issue) {
            const TString query = TStringBuilder()
                << "DECLARE $value AS Double; SELECT " << expression << " AS Value;";
            auto params = TParamsBuilder().AddParam("$value").Double(value).Build().Build();
            auto result = db.ExecuteQuery(query, TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_C(result.GetStatus() != EStatus::SUCCESS, "non-finite hybrid input must be rejected");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), issue);
        };

        assertFails(
            "HybridSearch::RRF(Cast([1] AS List<Uint64>), Cast([1.0] AS List<Double>), $value)",
            std::numeric_limits<double>::quiet_NaN(), "finite K");
        assertFails(
            "HybridSearch::RRF(Cast([1] AS List<Uint64>), Cast([1.0] AS List<Double>), $value)",
            -std::numeric_limits<double>::infinity(), "finite K");
        assertFails(
            "HybridSearch::RRF(Cast([1] AS List<Uint64>), Cast([$value] AS List<Double>), 60.0)",
            std::numeric_limits<double>::infinity(), "finite weights");
        assertFails(
            "HybridSearch::RRF(Cast([1] AS List<Uint64>), Cast([1.0] AS List<Double>), $value)",
            -1.0, "non-zero K + rank");
        assertFails(
            "HybridSearch::RRF(Cast([1, 1] AS List<Uint64>), "
            "Cast([$value, $value] AS List<Double>), 0.0)",
            std::numeric_limits<double>::max(), "non-finite result");
        assertFails(
            "HybridSearch::LinearFuse(Cast([$value] AS List<Double>), Cast([0.0] AS List<Double>), "
            "Cast([1.0] AS List<Double>), Cast([1.0] AS List<Double>), Cast([true] AS List<Bool>), true)",
            std::numeric_limits<double>::quiet_NaN(), "finite scores");
        assertFails(
            "HybridSearch::LinearFuse(Cast([1.0] AS List<Double>), Cast([0.0] AS List<Double>), "
            "Cast([1.0] AS List<Double>), Cast([$value] AS List<Double>), Cast([true] AS List<Bool>), false)",
            std::numeric_limits<double>::infinity(), "finite scores");
        assertFails(
            "HybridSearch::LinearFuse(Cast([1.0] AS List<Double>), Cast([-$value] AS List<Double>), "
            "Cast([$value] AS List<Double>), Cast([1.0] AS List<Double>), Cast([true] AS List<Bool>), true)",
            std::numeric_limits<double>::max(), "finite normalization span");
        assertFails(
            "HybridSearch::LinearFuse(Cast([$value] AS List<Double>), Cast([] AS List<Double>), "
            "Cast([] AS List<Double>), Cast([$value] AS List<Double>), Cast([true] AS List<Bool>), false)",
            std::numeric_limits<double>::max(), "non-finite contribution");
        assertFails(
            "HybridSearch::LinearFuse(Cast([$value, $value] AS List<Double>), Cast([] AS List<Double>), "
            "Cast([] AS List<Double>), Cast([1.0, 1.0] AS List<Double>), "
            "Cast([true, true] AS List<Bool>), false)",
            std::numeric_limits<double>::max(), "non-finite result");
    }

    // ListMap produces computed lists rather than passing list literals directly. This exercises the UDFs'
    // iterator path, which is separate from GetElements() used for compact literal lists.
    Y_UNIT_TEST(UdfsAcceptIteratorBackedLists) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();

        auto result = db.ExecuteQuery(R"sql(
            $ranks = ListMap(Cast([1, 2] AS List<Uint64>), ($x) -> { RETURN $x; });
            $weights = ListMap(Cast([2.0, 3.0] AS List<Double>), ($x) -> { RETURN $x; });
            $scores = ListMap(Cast([2.0, 3.0] AS List<Double>), ($x) -> { RETURN $x; });
            $mins = ListMap(Cast([0.0, 0.0] AS List<Double>), ($x) -> { RETURN $x; });
            $maxs = ListMap(Cast([10.0, 10.0] AS List<Double>), ($x) -> { RETURN $x; });
            $similarities = ListMap(Cast([true, true] AS List<Bool>), ($x) -> { RETURN $x; });

            SELECT
                HybridSearch::RRF($ranks, $weights, 0.0) AS Rrf,
                HybridSearch::LinearFuse(
                    $scores, $mins, $maxs, $weights, $similarities, true) AS Linear;
        )sql", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("Rrf").GetDouble(), 3.5, 1e-12);
        UNIT_ASSERT_DOUBLES_EQUAL(parser.ColumnParser("Linear").GetDouble(), 1.3, 1e-12);
    }

    // Core RRF behaviour. Docs 1 and 3 contain "cats" => present in BOTH the fulltext and vector result
    // sets; docs 2 and 4 have no text match => present in the vector set only (penalised in fulltext) —
    // and doc 2 is even the exact (nearest) vector match. RRF must still rank the in-both docs {1,3}
    // above the in-one docs {2,4}: fusing the fulltext signal is the whole point.
    // With the exhaustive search probe (see SearchPragma) and the fixed build seed the vector branch
    // returns all four docs ordered by true cosine distance to [250,10] (doc2 exact < doc1 < doc4 < doc3),
    // so the fused RRF order is fully deterministic:
    //   doc1: ft 1/(60+1) + vec 1/(60+2) = 0.0325   (best)
    //   doc3: ft 1/(60+2) + vec 1/(60+4) = 0.0317
    //   doc2:             + vec 1/(60+1) = 0.0164
    //   doc4:             + vec 1/(60+3) = 0.0159
    // i.e. exactly [1, 3, 2, 4].
    Y_UNIT_TEST_TWIN(FusesBothBranches, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u, 2u, 4u}), keys);
    }

    Y_UNIT_TEST_TWIN(ComputedFulltextQueries, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        SetupSearchTerms(db);

        const TString ifQuery = TargetDeclWith(R"sql(
            DECLARE $choose AS Bool;
            DECLARE $query AS Utf8;
        )sql") + R"sql(
            $search = IF($choose, $query, "dogs"u);
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search),
                Knn::CosineDistance(Embedding, $target),
                (4, 1) AS Limits)
            LIMIT 4;
        )sql";
        const auto cats = TParamsBuilder()
            .AddParam("$choose").Bool(true).Build()
            .AddParam("$query").Utf8("cats").Build()
            .Build();
        const auto dogs = TParamsBuilder()
            .AddParam("$choose").Bool(false).Build()
            .AddParam("$query").Utf8("cats").Build()
            .Build();
        AssertKeySet(RunKeys(db, ifQuery, cats), {1u, 2u, 3u});
        AssertKeySet(RunKeys(db, ifQuery, dogs), {2u});

        const TString subquery = TargetDeclWith(R"sql(
            DECLARE $termKey AS Uint64;
        )sql") + R"sql(
            $search = COALESCE(
                (SELECT Term FROM `/Root/SearchTerms` WHERE Key = $termKey),
                "dogs"u);
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search),
                Knn::CosineDistance(Embedding, $target),
                (4, 1) AS Limits)
            LIMIT 4;
        )sql";
        const auto term = [](ui64 key) {
            return TParamsBuilder().AddParam("$termKey").Uint64(key).Build().Build();
        };
        AssertKeySet(RunKeys(db, subquery, term(1)), {1u, 2u, 3u});
        AssertKeySet(RunKeys(db, subquery, term(2)), {2u});
    }

    Y_UNIT_TEST_TWIN(FulltextQueryCanUseKnnDistance, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const TString query = TargetDeclWith("DECLARE $near AS Bool;")
            + "$probe = IF($near, " + Emb(2) + ", " + Emb(3) + ");" + R"sql(
            $distance = COALESCE(Knn::CosineDistance($probe, $target), 1.0f);
            $search = IF($distance < 0.5f, "cats"u, "dogs"u);
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                (4, 1) AS Limits)
            LIMIT 4;
        )sql";
        const auto params = [](bool near) {
            return TParamsBuilder().AddParam("$near").Bool(near).Build().Build();
        };
        AssertKeySet(RunKeys(db, query, params(true)), {1u, 2u, 3u});
        AssertKeySet(RunKeys(db, query, params(false)), {2u});
    }

    Y_UNIT_TEST_TWIN(VolatileFulltextQueryIsShared, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const TString query = TargetDecl + R"sql(
            $search = IF(Random(true) < 0.5, "cats"u, "dogs"u);
            SELECT Key, $search AS Search FROM `/Root/Docs`
            WHERE Text LIKE ("%"u || $search || "%"u)
            ORDER BY HybridRank(
                FullTextScore(Text, $search),
                Knn::CosineDistance(Embedding, $target),
                (4, 1) AS Limits)
            LIMIT 4;
        )sql";

        for (ui32 iteration = 0; iteration < 32; ++iteration) {
            const auto result = db.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            std::vector<ui64> keys;
            TString search;
            TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
                const TString rowSearch(parser.ColumnParser("Search").GetUtf8());
                if (search.empty()) {
                    search = rowSearch;
                }
                UNIT_ASSERT_VALUES_EQUAL_C(rowSearch, search, NYdb::FormatResultSetYson(result.GetResultSet(0)));
            }

            UNIT_ASSERT_C(search == "cats" || search == "dogs", NYdb::FormatResultSetYson(result.GetResultSet(0)));
            if (search == "cats") {
                UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u}), keys);
            } else {
                UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u}), keys);
            }
        }
    }

    Y_UNIT_TEST_TWIN(TwoFulltextBranchesShareComputedQueries, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const TVector<std::pair<TString, TString>> arguments = {
            {"$search", "$search"},
            {"$search", "$search || \" cats\"u"},
            {"$search || \" cats\"u", "$search || \" dogs\"u"},
        };
        const auto params = [](const TString& query, bool choose) {
            return TParamsBuilder()
                .AddParam("$query").Utf8(query).Build()
                .AddParam("$choose").Bool(choose).Build()
                .Build();
        };
        for (const auto& [first, second] : arguments) {
            for (bool reverse : {false, true}) {
                const TString query = SearchPragma + R"sql(
                    DECLARE $query AS Utf8;
                    DECLARE $choose AS Bool;
                    $search = IF($choose, $query, "dogs"u);
                    SELECT Key FROM `/Root/Docs`
                    ORDER BY HybridRank(
                )sql" + "FullTextScore(Text, " + (reverse ? second : first) + "), "
                    + "FullTextScore(Text, " + (reverse ? first : second) + "), (4, 4) AS Limits) LIMIT 4;";
                AssertKeySet(RunKeys(db, query, params("cats", true)), {1u, 3u});
                AssertKeySet(RunKeys(db, query, params("cats", false)), {2u});
                AssertKeySet(RunKeys(db, query, params("absent", true)), {});
            }
        }
    }

    Y_UNIT_TEST_TWIN(TwoFulltextBranchesShareReadQueries, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        SetupSearchTerms(db);

        const auto queryFor = [](const TString& first, const TString& second, bool reverse) {
            return SearchPragma + R"sql(
                DECLARE $termKey AS Uint64;
                DECLARE $fallback AS Utf8;
                DECLARE $resultLimit AS Uint64;
                $search = COALESCE(
                    (SELECT Term FROM `/Root/SearchTerms` WHERE Key = $termKey),
                    $fallback);
                SELECT Key FROM `/Root/Docs`
                ORDER BY HybridRank(
            )sql" + "FullTextScore(Text, " + (reverse ? second : first) + "), "
                + "FullTextScore(Text, " + (reverse ? first : second) + "), (4, 4) AS Limits) LIMIT $resultLimit;";
        };
        const auto params = [](ui64 key, const TString& fallback, ui64 resultLimit = 4) {
            return TParamsBuilder()
                .AddParam("$termKey").Uint64(key).Build()
                .AddParam("$fallback").Utf8(fallback).Build()
                .AddParam("$resultLimit").Uint64(resultLimit).Build()
                .Build();
        };
        struct TCase {
            TString First;
            TString Second;
            std::set<ui64> Dogs;
            std::optional<ui64> CatTop = std::nullopt;
        };
        const TVector<TCase> cases = {
            {"$search", "$search", {2u}},
            {"$search", "$search || \" love\"u", {2u}, 1u},
            {"$search", "$search || \" sleep\"u", {2u}, 3u},
            {"$search || \" love\"u", "$search || \" sleep\"u", {}},
        };
        for (const auto& test : cases) {
            for (bool reverse : {false, true}) {
                const TString query = queryFor(test.First, test.Second, reverse);
                // cats/love and cats/sleep select keys 1 and 3 respectively. Neither
                // derived dogs query matches, while an unmodified dogs query selects key 2.
                const bool reused = reverse && test.First == test.Second;
                AssertKeySet(RunKeys(db, query, params(1, "absent"), reused), {1u, 3u});
                if (test.CatTop) {
                    // The winner belongs to both branches; the other cat document only to the root branch.
                    UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{*test.CatTop}),
                        RunKeys(db, query, params(1, "absent", 1), true));
                }
                AssertKeySet(RunKeys(db, query, params(2, "absent"), true), test.Dogs);
                AssertKeySet(RunKeys(db, query, params(99, "cats"), true), {1u, 3u});
                AssertKeySet(RunKeys(db, query, params(4, "dogs"), true), test.Dogs);
                AssertKeySet(RunKeys(db, query, params(99, "absent"), true), {});
            }
        }

        const TString cachedQuery = queryFor("$search", "$search || \" love\"u", false);
        ExecOk(db, R"sql(UPSERT INTO `/Root/SearchTerms` (Key, Term) VALUES (1u, "dogs"u);)sql");
        AssertKeySet(RunKeys(db, cachedQuery, params(1, "absent"), true), {2u});
        ExecOk(db, R"sql(DELETE FROM `/Root/SearchTerms` WHERE Key = 1u;)sql");
        AssertKeySet(RunKeys(db, cachedQuery, params(1, "cats"), true), {1u, 3u});
        AssertKeySet(RunKeys(db, cachedQuery, params(1, "absent"), true), {});
        ExecOk(db, R"sql(UPSERT INTO `/Root/SearchTerms` (Key, Term) VALUES (1u, "cats"u);)sql");
        AssertKeySet(RunKeys(db, cachedQuery, params(1, "absent"), true), {1u, 3u});

        for (bool reverse : {false, true}) {
            // The other fulltext branch must not hide an empty read-backed argument.
            const TString query = queryFor("$search", "\"cats\"u", reverse);
            const auto issues = RunBadRequestIssues(db, query, params(3, "dogs"));
            UNIT_ASSERT_STRING_CONTAINS(issues, "Expected non-empty query");
            AssertKeySet(RunKeys(db, query, params(2, "absent"), true), {1u, 2u, 3u});
        }
    }

    Y_UNIT_TEST_TWIN(DependentVolatileFulltextQueriesAreShared, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        for (bool reverse : {false, true}) {
            const TString first = reverse ? "$extended" : "$search";
            const TString second = reverse ? "$search" : "$extended";
            const TString query = SearchPragma + R"sql(
                $search = IF(Random(true) < 0.5, "cats"u, "dogs"u);
                $extended = IF($search = "cats"u, "birds"u, "love"u);
                SELECT Key, $search AS Search, $extended AS Extended FROM `/Root/Docs`
                ORDER BY HybridRank(
            )sql" + "FullTextScore(Text, " + first + "), FullTextScore(Text, " + second
                + "), (4, 4) AS Limits) LIMIT 4;";

            for (ui32 iteration = 0; iteration < 16; ++iteration) {
                const auto result = db.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                TResultSetParser parser(result.GetResultSet(0));
                std::vector<ui64> keys;
                TString search;
                while (parser.TryNextRow()) {
                    keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
                    const TString current(parser.ColumnParser("Search").GetUtf8());
                    if (search.empty()) {
                        search = current;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(current, search);
                    UNIT_ASSERT_VALUES_EQUAL(TString(parser.ColumnParser("Extended").GetUtf8()),
                        search == "cats" ? "birds" : "love");
                }
                UNIT_ASSERT_C(search == "cats" || search == "dogs", NYdb::FormatResultSetYson(result.GetResultSet(0)));
                if (search == "cats") {
                    AssertKeySet(keys, {1u, 3u, 4u});
                } else {
                    AssertKeySet(keys, {1u, 2u});
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(VolatileFulltextQueryIsSharedWithUnindexedFilter, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        ExecOk(db, R"sql(
            UPDATE `/Root/Docs` ON (Key, Category) VALUES
                (1u, "cats"u), (2u, "dogs"u), (3u, "cats"u), (4u, "birds"u);
        )sql");

        const TString query = SearchPragma + R"sql(
            DECLARE $dogs AS Utf8;
            $search = IF(Random(true) < 0.5, "cats"u, "dogs"u);
            $keyword = IF($search = $dogs, "dogs"u, "cats"u);
            SELECT Key FROM `/Root/Docs`
            WHERE Category = $search
            ORDER BY HybridRank(
                FullTextScore(Text, $keyword), FullTextScore(Text, "birds"u), (4, 4) AS Limits)
            LIMIT 4;
        )sql";
        const auto params = TParamsBuilder().AddParam("$dogs").Utf8("dogs").Build().Build();
        for (ui32 iteration = 0; iteration < 16; ++iteration) {
            const auto keys = RunKeys(db, query, params);
            UNIT_ASSERT(!keys.empty());
            AssertKeySet(keys, keys.front() == 2 ? std::set<ui64>{2u} : std::set<ui64>{1u, 3u});
        }
    }

    Y_UNIT_TEST_TWIN(SiblingVolatileFulltextQueriesKeepOwnValues, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        for (bool reverse : {false, true}) {
            const TString first = reverse ? "$right" : "$left";
            const TString second = reverse ? "$left" : "$right";
            const TString query = SearchPragma + R"sql(
                $base = IF(Random(true) < 0.5, "cats"u, "dogs"u);
                $left = $base || " "u;
                $right = " "u || $base;
                SELECT Key, $left AS LeftQuery, $right AS RightQuery FROM `/Root/Docs`
                ORDER BY HybridRank(
            )sql" + "FullTextScore(Text, " + first + "), FullTextScore(Text, " + second
                + "), (4, 4) AS Limits) LIMIT 4;";
            for (ui32 iteration = 0; iteration < 16; ++iteration) {
                const auto result = db.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                TResultSetParser parser(result.GetResultSet(0));
                std::vector<ui64> keys;
                TString left;
                TString right;
                while (parser.TryNextRow()) {
                    keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
                    const TString currentLeft(parser.ColumnParser("LeftQuery").GetUtf8());
                    const TString currentRight(parser.ColumnParser("RightQuery").GetUtf8());
                    if (left.empty()) {
                        left = currentLeft;
                        right = currentRight;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(currentLeft, left);
                    UNIT_ASSERT_VALUES_EQUAL(currentRight, right);
                }
                UNIT_ASSERT_C(left == "cats " || left == "dogs ", left);
                UNIT_ASSERT_C(right == " cats" || right == " dogs", right);
                // Neither sibling is the shared base itself. Both correlated and
                // independent base evaluations are legal; each root must stay coherent.
                const std::set<ui64> expected = left == "cats " && right == " cats"
                    ? std::set<ui64>{1u, 3u}
                    : left == "dogs " && right == " dogs" ? std::set<ui64>{2u} : std::set<ui64>{1u, 2u, 3u};
                AssertKeySet(keys, expected);
            }
        }
    }

    Y_UNIT_TEST_TWIN(SeparateHybridResultsKeepSearchesConsistent, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        const TString query = SearchPragma + R"sql(
            $search = IF(Random(true) < 0.5, "cats"u, "dogs"u);

            SELECT Key, $search AS Search FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search), FullTextScore(Text, "love"u), (4, 4) AS Limits)
            LIMIT 4;

            SELECT Key, $search AS Search FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search), FullTextScore(Text, "birds"u), (4, 4) AS Limits)
            LIMIT 4;
        )sql";
        const auto check = [](const TResultSet& rows, ui64 otherKey) {
            TResultSetParser parser(rows);
            std::vector<ui64> keys;
            TString search;
            while (parser.TryNextRow()) {
                keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
                const TString current(parser.ColumnParser("Search").GetUtf8());
                if (search.empty()) {
                    search = current;
                }
                UNIT_ASSERT_VALUES_EQUAL(current, search);
            }
            UNIT_ASSERT_C(search == "cats" || search == "dogs", search);
            const std::set<ui64> expected = search == "cats"
                ? std::set<ui64>{1u, 3u, otherKey} : std::set<ui64>{2u, otherKey};
            AssertKeySet(keys, expected);
        };
        for (ui32 iteration = 0; iteration < 16; ++iteration) {
            const auto result = db.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 2);
            // Each result must agree with its own search value. The two sorts can run in separate phases.
            check(result.GetResultSet(0), 1u);
            check(result.GetResultSet(1), 4u);
        }
    }

    Y_UNIT_TEST(ReadBackedFulltextQueryPreservesPrefixedResiduals) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddPrefixedVectorIndex(db);
        SetupSearchTerms(db);

        const TString select = TargetDeclWith(R"sql(
            DECLARE $termKey AS Uint64;
            DECLARE $category AS Utf8;
            DECLARE $minKey AS Uint64;
        )sql") + R"sql(
            $search = COALESCE((SELECT Term FROM `/Root/SearchTerms` WHERE Key = $termKey), "cats"u);
            SELECT Key FROM `/Root/Docs`
            WHERE Category = $category AND Key >= $minKey
        )sql";
        const TString query = select + R"sql(
                AND Text LIKE ("%"u || $search || "%"u)
            ORDER BY HybridRank(
                FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vp_idx") AS Indexes, (4, 4) AS Limits)
            LIMIT 4;
        )sql";
        const auto params = [](ui64 key, const TString& category, ui64 minKey = 0) {
            return TParamsBuilder()
                .AddParam("$termKey").Uint64(key).Build()
                .AddParam("$category").Utf8(category).Build()
                .AddParam("$minKey").Uint64(minKey).Build()
                .Build();
        };
        AssertKeySet(RunKeys(db, query, params(1, "a"), false), {1u});
        AssertKeySet(RunKeys(db, query, params(1, "b"), true), {3u});
        AssertKeySet(RunKeys(db, query, params(2, "a"), true), {2u});
        AssertKeySet(RunKeys(db, query, params(2, "b"), true), {});
        AssertKeySet(RunKeys(db, query, params(1, "a", 2), true), {});
        AssertKeySet(RunKeys(db, query, params(1, "missing"), true), {});
        AssertKeySet(RunKeys(db, query, params(4, "a"), true), {1u});

        // In category a, only key 1 matches "cats" and key 2 is the closest vector.
        // Both pass the residual filter, so the larger vector weight puts key 2 first.
        const auto keys = RunKeys(db, select + R"sql(
                AND (Text LIKE ("%"u || $search || "%"u) OR Text LIKE "%foxes%"u)
            ORDER BY HybridRank(
                FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vp_idx") AS Indexes, (4, 1) AS Limits, (1, 2) AS Weights)
            LIMIT 4;
        )sql", params(1, "a"));
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u}), keys);
    }

    Y_UNIT_TEST(SharedFulltextQueryRespectsPrefixValueRestrictions) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        ExecOk(db, R"sql(
            UPSERT INTO `/Root/Docs` (Key, Category) VALUES
                (1u, "cats"u), (2u, "dogs"u), (3u, "cats"u), (4u, "cats"u);
        )sql");
        AddPrefixedFulltextIndex(db);
        AddPrefixedVectorIndex(db);
        const auto params = [](const TString& term) {
            return TParamsBuilder()
                .AddParam("$term").Utf8(term).Build()
                .AddParam("$filter").BeginStruct()
                    .AddMember("Term").Utf8(term)
                .EndStruct().Build()
                .Build();
        };
        const auto queryFor = [](const TString& expression) {
            return TargetDeclWith(R"sql(
                DECLARE $term AS Utf8;
                DECLARE $filter AS Struct<Term: Utf8>;
            )sql") + "$search = " + expression + ";" + R"sql(
                SELECT Key FROM `/Root/Docs`
                WHERE Category = $search AND Text LIKE ("%"u || $search || "%"u)
                ORDER BY HybridRank(
                    FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                    ("ft_idx", "vp_idx") AS Indexes, (4, 4) AS Limits)
                LIMIT 4;
            )sql";
        };
        for (const TString& expression : {TString("$term"), TString("$filter.Term")}) {
            const TString query = queryFor(expression);
            AssertKeySet(RunKeys(db, query, params("cats"), false), {1u, 3u});
            AssertKeySet(RunKeys(db, query, params("dogs"), true), {2u});
            AssertKeySet(RunKeys(db, query, params("absent"), true), {});
        }
        AssertKeySet(RunKeys(db, queryFor("\"cats\"u"), params("dogs")), {1u, 3u});
        // A raw volatile expression is not a supported prefix binding. It must
        // fail validation instead of becoming a second, independently evaluated key.
        UNIT_ASSERT_STRING_CONTAINS(RunBadRequestIssues(db,
            queryFor("IF(Random(true) < 0.5, $term, \"dogs\"u)"), params("cats")),
            "requires equality predicates on every prefix column");
    }

    Y_UNIT_TEST_TWIN(VolatileFulltextQueryIsSharedWithLimit, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        const TString query = SearchPragma + R"sql(
            $search = IF(Random(true) < 0.5, "cats"u, "dogs"u);
            $limit = IF($search = "cats"u, 1ul, 2ul);
            SELECT Key, $search AS Search FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search), FullTextScore(Text, "love"u), (4, 4) AS Limits)
            LIMIT $limit;
        )sql";
        for (ui32 iteration = 0; iteration < 32; ++iteration) {
            const auto result = db.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            const auto& rows = result.GetResultSet(0);
            TResultSetParser parser(rows);
            UNIT_ASSERT(parser.TryNextRow());
            const TString search(parser.ColumnParser("Search").GetUtf8());
            UNIT_ASSERT_C(search == "cats" || search == "dogs", search);
            UNIT_ASSERT_VALUES_EQUAL_C(rows.RowsCount(), search == "cats" ? 1u : 2u, NYdb::FormatResultSetYson(rows));
        }
    }

    Y_UNIT_TEST_TWIN(VolatileFulltextQueryIsSharedWithPagination, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const TString select = R"sql(
            SELECT Key, $search AS Search FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search),
                FullTextScore(Text, "cats dogs birds"u, "or" AS DefaultOperator),
                (4, 4) AS Limits, (16.0, 1.0) AS Weights)
        )sql";
        const auto cats = RunKeys(db, SearchPragma + "$search = \"cats\"u;" + select + "LIMIT 4;");
        const auto dogs = RunKeys(db, SearchPragma + "$search = \"dogs\"u;" + select + "LIMIT 4;");
        UNIT_ASSERT_VALUES_EQUAL(cats.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(dogs.size(), 4);

        const TString prologue = SearchPragma + R"sql(
            $search = IF(Random(true) < 0.5, "cats"u, "dogs"u);
        )sql";
        for (bool varyLimit : {false, true}) {
            const TString query = prologue + select + (varyLimit
                ? "LIMIT IF($search = \"cats\"u, 1ul, 2ul) OFFSET 1;"
                : "LIMIT 1 OFFSET IF($search = \"cats\"u, 0ul, 2ul);");
            for (ui32 iteration = 0; iteration < 32; ++iteration) {
                const auto [search, keys] = RunSharedSearchKeys(db, query);
                const auto& all = search == "cats" ? cats : dogs;
                const size_t offset = varyLimit ? 1 : search == "cats" ? 0 : 2;
                const size_t limit = varyLimit && search == "dogs" ? 2 : 1;
                const std::vector<ui64> expected(all.begin() + offset, all.begin() + offset + limit);
                UNIT_ASSERT_VALUES_EQUAL_C(keys, expected, search << "\n" << query);
            }
        }
    }

    Y_UNIT_TEST(ReadBackedRowsetsFeedLinearFusion) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        SetupSearchTerms(db);

        const TString query = TargetDeclWith(R"sql(
            DECLARE $lo AS Uint64;
            DECLARE $hi AS Uint64;
        )sql") + R"sql(
            $terms = SELECT Term FROM `/Root/SearchTerms` WHERE Key >= $lo AND Key < $hi ORDER BY Key;
            $values = (SELECT AGGREGATE_LIST(CAST(Term AS String)) FROM $terms);
            $joined = COALESCE(String::JoinFromList($values, " "), "");
            $search = IF(LENGTH($joined) > 0, $joined, "cats");
            SELECT Key, $search AS Search FROM `/Root/Docs`
            WHERE Key >= ListLength($values)
            ORDER BY HybridRank(
                FullTextScore(Text, $search, "or" AS DefaultOperator, "1" AS MinimumShouldMatch),
                Knn::CosineDistance(Embedding, $target), "linear" AS Mode, (4, 1) AS Limits)
            LIMIT 4;
        )sql";
        const auto params = [](ui64 lo, ui64 hi) {
            return TParamsBuilder()
                .AddParam("$lo").Uint64(lo).Build()
                .AddParam("$hi").Uint64(hi).Build()
                .Build();
        };
        AssertKeySet(RunKeys(db, query, params(1, 2)), {1u, 2u, 3u});
        AssertKeySet(RunKeys(db, query, params(2, 3)), {2u});
        // The shared two-item rowset yields cats/dogs candidates 1,2,3, then the
        // residual lower bound removes key 1. Linear fusion materializes its branch too.
        AssertKeySet(RunKeys(db, query, params(1, 3)), {2u, 3u});
        AssertKeySet(RunKeys(db, query, params(3, 4)), {1u, 2u, 3u});
        AssertKeySet(RunKeys(db, query, params(4, 5)), {1u, 2u, 3u});
        AssertKeySet(RunKeys(db, query, params(2, 1)), {1u, 2u, 3u});
    }

    Y_UNIT_TEST_TWIN(FulltextQuerySharesReadWithVectorTarget, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        SetupSearchTerms(db);

        const auto params = [](ui64 key, const TString& fallback) {
            return TParamsBuilder()
                .AddParam("$termKey").Uint64(key).Build()
                .AddParam("$fallback").Utf8(fallback).Build()
                .Build();
        };
        for (bool reverse : {false, true}) {
            const TString query = SearchPragma + R"sql(
                DECLARE $termKey AS Uint64;
                DECLARE $fallback AS Utf8;
                $search = COALESCE((SELECT Term FROM `/Root/SearchTerms` WHERE Key = $termKey), $fallback);
            )sql" + "$target = IF($search = \"cats\"u, " + Emb(2) + ", " + Emb(3) + ");" + R"sql(
                SELECT Key FROM `/Root/Docs`
                ORDER BY HybridRank(
            )sql" + (reverse ? R"sql(
                    Knn::CosineDistance(Embedding, $target), FullTextScore(Text, $search),
                    (1, 4) AS Limits)
            )sql" : R"sql(
                    FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                    (4, 1) AS Limits)
            )sql") + "LIMIT 4;";

            // One vector candidate makes its shared read observable: cats select
            // vector key 2, while every other search selects vector key 3.
            AssertKeySet(RunKeys(db, query, params(1, "birds"), false), {1u, 2u, 3u});
            AssertKeySet(RunKeys(db, query, params(2, "birds"), true), {2u, 3u});
            AssertKeySet(RunKeys(db, query, params(99, "birds"), true), {3u, 4u});
            AssertKeySet(RunKeys(db, query, params(4, "cats"), true), {1u, 2u, 3u});

            ExecOk(db, R"sql(UPSERT INTO `/Root/SearchTerms` (Key, Term) VALUES (1u, "dogs"u);)sql");
            AssertKeySet(RunKeys(db, query, params(1, "birds"), true), {2u, 3u});
            ExecOk(db, R"sql(DELETE FROM `/Root/SearchTerms` WHERE Key = 1u;)sql");
            AssertKeySet(RunKeys(db, query, params(1, "birds"), true), {3u, 4u});
            ExecOk(db, R"sql(UPSERT INTO `/Root/SearchTerms` (Key, Term) VALUES (1u, "cats"u);)sql");
            AssertKeySet(RunKeys(db, query, params(1, "birds"), true), {1u, 2u, 3u});
        }
    }

    Y_UNIT_TEST_TWIN(VolatileFulltextQueryIsSharedWithVectorTarget, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        for (bool reverse : {false, true}) {
            const TString query = SearchPragma + R"sql(
                $search = IF(Random(true) < 0.5, "cats"u, "dogs"u);
            )sql" + "$target = IF($search = \"cats\"u, " + Emb(2) + ", " + Emb(3) + ");" + R"sql(
                SELECT Key, $search AS Search FROM `/Root/Docs`
                ORDER BY HybridRank(
            )sql" + (reverse ? R"sql(
                    Knn::CosineDistance(Embedding, $target), FullTextScore(Text, $search),
                    (1, 4) AS Limits)
            )sql" : R"sql(
                    FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                    (4, 1) AS Limits)
            )sql") + "LIMIT 4;";
            for (ui32 iteration = 0; iteration < 16; ++iteration) {
                const auto [search, keys] = RunSharedSearchKeys(db, query);
                if (search == "cats") {
                    AssertKeySet(keys, {1u, 2u, 3u});
                } else {
                    AssertKeySet(keys, {2u, 3u});
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(FulltextQuerySharesReadWithCustomFusion, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        SetupSearchTerms(db);

        const auto params = [](ui64 key, const TString& fallback) {
            return TParamsBuilder()
                .AddParam("$termKey").Uint64(key).Build()
                .AddParam("$fallback").Utf8(fallback).Build()
                .Build();
        };
        for (bool useScores : {false, true}) {
            const TString query = TargetDeclWith(R"sql(
                DECLARE $termKey AS Uint64;
                DECLARE $fallback AS Utf8;
            )sql") + R"sql(
                $search = COALESCE((SELECT Term FROM `/Root/SearchTerms` WHERE Key = $termKey), $fallback);
                SELECT Key AS DocKey FROM `/Root/Docs`
                ORDER BY HybridRank(
                    FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                    (4, 4) AS Limits,
            )sql" + (useScores ? R"sql(
                    ($scores) -> {
                        RETURN IF($search = "cats"u,
                            COALESCE($scores[0], -1.0), -COALESCE($scores[1], 1000000.0));
                    } AS ScoreLambda)
            )sql" : R"sql(
                    ($ranks) -> {
                        RETURN IF($search = "cats"u,
                            1.0 / (60 + COALESCE($ranks[0], 100000)),
                            1.0 / (60 + COALESCE($ranks[1], 100000)));
                    } AS RankLambda)
            )sql") + "LIMIT 2;";

            // The read controls both the fulltext candidates and the captured
            // fusion expression: cats rank by text, dogs rank by vector.
            UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u}),
                RunUint64Column(db, query, "DocKey", params(1, "dogs"), false));
            UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u}),
                RunUint64Column(db, query, "DocKey", params(2, "cats"), true));
            UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u}),
                RunUint64Column(db, query, "DocKey", params(99, "birds"), true));
            UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u}),
                RunUint64Column(db, query, "DocKey", params(99, "cats"), true));
            UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u}),
                RunUint64Column(db, query, "DocKey", params(4, "dogs"), true));

            ExecOk(db, R"sql(UPSERT INTO `/Root/SearchTerms` (Key, Term) VALUES (1u, "dogs"u);)sql");
            UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u}),
                RunUint64Column(db, query, "DocKey", params(1, "cats"), true));
            ExecOk(db, R"sql(UPSERT INTO `/Root/SearchTerms` (Key, Term) VALUES (1u, "cats"u);)sql");
            UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u}),
                RunUint64Column(db, query, "DocKey", params(1, "dogs"), true));
        }
    }

    Y_UNIT_TEST_TWIN(VolatileFulltextQueryIsSharedWithCustomFusion, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        for (bool useScores : {false, true}) {
            const TString query = TargetDecl + R"sql(
                $search = IF(Random(true) < 0.5, "cats"u, "dogs"u);
                SELECT Key, $search AS Search FROM `/Root/Docs`
                ORDER BY HybridRank(
                    FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                    (4, 4) AS Limits,
            )sql" + (useScores ? R"sql(
                    ($scores) -> {
                        RETURN IF($search = "cats"u,
                            COALESCE($scores[0], -1.0), -COALESCE($scores[1], 1000000.0));
                    } AS ScoreLambda)
            )sql" : R"sql(
                    ($ranks) -> {
                        RETURN IF($search = "cats"u,
                            1.0 / (60 + COALESCE($ranks[0], 100000)),
                            1.0 / (60 + COALESCE($ranks[1], 100000)));
                    } AS RankLambda)
            )sql") + "LIMIT 2;";
            for (ui32 iteration = 0; iteration < 16; ++iteration) {
                const auto [search, keys] = RunSharedSearchKeys(db, query);
                const std::vector<ui64> expected = search == "cats" ? std::vector<ui64>{1u, 3u} : std::vector<ui64>{2u, 1u};
                UNIT_ASSERT_VALUES_EQUAL_C(keys, expected, search << "\n" << query);
            }
        }
    }

    Y_UNIT_TEST_TWIN(ReadBackedFulltextQueryPropagatesScalarFailures, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        SetupSearchTerms(db);

        const TString query = TargetDeclWith(R"sql(
            DECLARE $termKey AS Uint64;
            DECLARE $allowed AS Bool;
        )sql") + R"sql(
            $search = Ensure(Unwrap(
                (SELECT Term FROM `/Root/SearchTerms` WHERE Key = $termKey),
                "hybrid term is missing"), $allowed, "hybrid term was rejected");
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                (4, 1) AS Limits)
            LIMIT 4;
        )sql";
        const auto params = [](ui64 key, bool allowed) {
            return TParamsBuilder()
                .AddParam("$termKey").Uint64(key).Build()
                .AddParam("$allowed").Bool(allowed).Build()
                .Build();
        };
        AssertKeySet(RunKeys(db, query, params(1, true), false), {1u, 2u, 3u});

        const auto expectFailure = [&](ui64 key, bool allowed, TStringBuf message) {
            auto result = db.ExecuteQuery(query, TTxControl::NoTx(), params(key, allowed)).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), "Vector candidates must not hide a failed scalar expression");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), message);
            // A failed execution must not retain the failing scalar in the cached plan.
            AssertKeySet(RunKeys(db, query, params(2, true), true), {2u});
        };
        expectFailure(1, false, "hybrid term was rejected");
        expectFailure(99, true, "hybrid term is missing");
        expectFailure(4, true, "hybrid term is missing");
        AssertKeySet(RunKeys(db, query, params(1, true), true), {1u, 2u, 3u});
    }

    Y_UNIT_TEST_TWIN(RejectsFulltextColumnFromStructParameter, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const auto params = TParamsBuilder()
            .AddParam("$s").BeginStruct()
                .AddMember("Text").Utf8("cats")
            .EndStruct().Build()
            .Build();
        const TString query = TargetDeclWith("DECLARE $s AS Struct<Text: Utf8>;") + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore($s.Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        UNIT_ASSERT_STRING_CONTAINS(RunBadRequestIssues(db, query, params),
            "the first argument of FullTextScore (argument 1) must reference a table column");
    }

    Y_UNIT_TEST_TWIN(RejectsInvalidFulltextQueryExpression, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto issues = RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, IF(Key = 1u, "cats"u, "dogs"u)),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues, "Fulltext search expression must not depend on the table row");
        UNIT_ASSERT_C(!issues.Contains("first argument of FullTextScore"), issues);

        issues = RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, Key),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues, "Search string must be String or Utf8");
        UNIT_ASSERT_C(!issues.Contains("first argument of FullTextScore"), issues);

        const TString declarations = TargetDeclWith(R"sql(
            DECLARE $query AS Utf8;
            DECLARE $choose AS Bool;
        )sql");
        const auto params = TParamsBuilder()
            .AddParam("$query").Utf8("cats").Build()
            .AddParam("$choose").Bool(true).Build()
            .Build();
        const TString sideEffects = declarations + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, WithSideEffectsMode(IF($choose, $query, "dogs"u), 'General')),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        UNIT_ASSERT_STRING_CONTAINS(RunBadRequestIssues(db, sideEffects, params),
            "Fulltext search expression must not have side effects");

        // A read-backed optional value needs an explicit fallback just like a parameter.
        SetupSearchTerms(db);
        const TString optionalQuery = TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, (SELECT Term FROM `/Root/SearchTerms` WHERE Key = 1u)),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        const auto result = db.ExecuteQuery(optionalQuery, TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Search string must be String or Utf8");
    }

    Y_UNIT_TEST_TWIN(RejectsEmptyComputedFulltextQuery, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const TString query = TargetDeclWith(R"sql(
            DECLARE $empty AS Bool;
        )sql") + R"sql(
            $search = IF($empty, ""u, "cats"u);
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search),
                Knn::CosineDistance(Embedding, $target),
                (4, 1) AS Limits)
            LIMIT 4;
        )sql";
        const auto params = [](bool empty) {
            return TParamsBuilder().AddParam("$empty").Bool(empty).Build().Build();
        };
        const auto issues = RunBadRequestIssues(db, query, params(true));
        UNIT_ASSERT_STRING_CONTAINS(issues, "Expected non-empty query");
        AssertKeySet(RunKeys(db, query, params(false)), {1u, 2u, 3u});
    }

    Y_UNIT_TEST_TWIN(CachedFulltextQueryObservesParameters, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const TString query = TargetDeclWith(R"sql(
            DECLARE $query AS Utf8;
            DECLARE $fallback AS Utf8;
            DECLARE $choose AS Bool;
        )sql") + R"sql(
            $search = IF($choose, $query, $fallback);
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search),
                Knn::CosineDistance(Embedding, $target),
                (4, 1) AS Limits)
            LIMIT 4;
        )sql";
        const auto params = [](const TString& query, const TString& fallback, bool choose) {
            return TParamsBuilder()
                .AddParam("$query").Utf8(query).Build()
                .AddParam("$fallback").Utf8(fallback).Build()
                .AddParam("$choose").Bool(choose).Build()
                .Build();
        };
        AssertKeySet(RunKeys(db, query, params("cats", "dogs", true), false), {1u, 2u, 3u});
        AssertKeySet(RunKeys(db, query, params("cats", "dogs", false), true), {2u});
        AssertKeySet(RunKeys(db, query, params("cats", "dogs", true), true), {1u, 2u, 3u});
    }

    Y_UNIT_TEST(RejectSampling) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const auto issues = RunBadRequestIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs` WITH (sampling_rate="0.01", sampling_seed="42")
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues, "Sampling is not supported for index reads");
    }

    Y_UNIT_TEST(FulltextFloatNamedOptionsAreApplied) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const TString query = TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats love dogs",
                    "or" AS DefaultOperator,
                    "2" AS MinimumShouldMatch,
                    1.2f AS K1,
                    0.75f AS B),
                Knn::CosineDistance(Embedding, $target),
                (4, 1) AS Limits)
            LIMIT 4;
        )sql";

        const auto keys = RunKeys(db, query);
        UNIT_ASSERT_VALUES_EQUAL(keys.size(), 2);
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u}),
            TStringBuilder() << "unexpected keys; result count: " << keys.size());

        auto explainSettings = TExecuteQuerySettings().ExecMode(EExecMode::Explain);
        auto result = db.ExecuteQuery(query, TTxControl::NoTx(), explainSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT(result.GetStats());
        auto planOpt = result.GetStats()->GetPlan();
        UNIT_ASSERT(planOpt.has_value());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*planOpt, &plan, true);
        const auto read = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
        UNIT_ASSERT_C(read.IsDefined(), TStringBuilder() << "ReadFullTextIndex operator not found in plan:\n" << *planOpt);
        UNIT_ASSERT(FindPlanNodeByKv(read, "DefaultOperator", "\"or\"").IsDefined());
        UNIT_ASSERT(FindPlanNodeByKv(read, "MinimumShouldMatch", "\"2\"").IsDefined());
        UNIT_ASSERT(FindPlanNodeByKv(read, "K1Factor", "\"1.2\"").IsDefined());
        UNIT_ASSERT(FindPlanNodeByKv(read, "BFactor", "\"0.75\"").IsDefined());
    }

    Y_UNIT_TEST(CandidateLimitsTruncateEachBranch) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                (1, 1) AS Limits)
            LIMIT 4;
        )sql");

        // The best fulltext candidate is doc1 and the best vector candidate is doc2. With one candidate
        // admitted from each branch, fusion must see exactly their two-row union even though LIMIT is 4.
        UNIT_ASSERT_VALUES_EQUAL(keys.size(), 2u);
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u}),
            "per-branch Limits must truncate before fusion");
    }

    Y_UNIT_TEST(LargeCandidateSetIsNotSilentlyTruncated) {
        constexpr ui32 DocCount = 128;
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupLargeDocs(db, DocCount);

        const auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/LargeDocs`
            ORDER BY HybridRank(
                FullTextScore(Text, "needle"),
                Knn::CosineDistance(Embedding, $target),
                (128, 128) AS Limits)
            LIMIT 128;
        )sql");

        UNIT_ASSERT_VALUES_EQUAL_C(keys.size(), static_cast<size_t>(DocCount),
            "the vector branch should contribute every row to the fused candidate set");
        const std::set<ui64> uniqueKeys(keys.begin(), keys.end());
        UNIT_ASSERT_VALUES_EQUAL_C(uniqueKeys.size(), static_cast<size_t>(DocCount),
            "large candidate fusion must not duplicate primary keys");
        for (ui64 key = 1; key <= DocCount; ++key) {
            UNIT_ASSERT_C(uniqueKeys.contains(key), TStringBuilder() << "missing Key=" << key);
        }
    }

    Y_UNIT_TEST(FulltextNamedOptionParametersAreApplied) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        SetupSearchTerms(db);

        const TString declarations = TargetDeclWith(R"sql(
            DECLARE $termKey AS Uint64;
            DECLARE $defaultOperator AS String;
            DECLARE $minimumShouldMatch AS String;
            DECLARE $k1 AS Double;
            DECLARE $b AS Double;
        )sql");
        const auto params = [](const TString& minimum, const TString& op = "or") {
            return TParamsBuilder()
                .AddParam("$termKey").Uint64(1).Build()
                .AddParam("$defaultOperator").String(op).Build()
                .AddParam("$minimumShouldMatch").String(minimum).Build()
                .AddParam("$k1").Double(1.2).Build()
                .AddParam("$b").Double(0.75).Build()
                .Build();
        };
        for (const TString& search : {TString("\"cats love dogs\"u"),
                TString("COALESCE((SELECT Term FROM `/Root/SearchTerms` WHERE Key = $termKey), \"absent\"u) || \" love dogs\"u")}) {
            const TString query = declarations + "$search = " + search + ";" + R"sql(
                SELECT Key FROM `/Root/Docs`
                ORDER BY HybridRank(
                    FullTextScore(Text, $search,
                        $defaultOperator AS DefaultOperator,
                        $minimumShouldMatch AS MinimumShouldMatch,
                        $k1 AS K1,
                        $b AS B),
                    Knn::CosineDistance(Embedding, $target),
                    (4, 1) AS Limits)
                LIMIT 4;
            )sql";
            AssertKeySet(RunKeys(db, query, params("2"), false), {1u, 2u});
            AssertKeySet(RunKeys(db, query, params("1"), true), {1u, 2u, 3u});
            AssertKeySet(RunKeys(db, query, params("", "and"), true), {2u});
            UNIT_ASSERT_STRING_CONTAINS(RunBadRequestIssues(db, query, params("1", "invalid")),
                "Unsupported default operator: `invalid`");
            AssertKeySet(RunKeys(db, query, params("2"), true), {1u, 2u});
        }
    }

    Y_UNIT_TEST(RejectsUnsupportedFulltextNamedOption) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const TString query = TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats", 1 AS Unknown),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        auto result = db.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "unsupported FullTextScore named argument 'Unknown'");

        const TString badTypeQuery = TargetDeclWith(R"sql(
            DECLARE $k1 AS Utf8;
        )sql") + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats", $k1 AS K1),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        const auto params = TParamsBuilder().AddParam("$k1").Utf8("not a number").Build().Build();
        result = db.ExecuteQuery(badTypeQuery, TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "FullTextScore named argument 'K1'");
    }

    // Regression guard: the final RRF fusion stage must keep its sort, so the result rows come back
    // ordered by the fused score and not merely as the correct top-N *set* in arbitrary order.
    //
    // The hybrid rewrite emits a TopSort (DESC by __ydb_hybrid_rrf) over the fused candidates wrapped in
    // a projection. If that projection is a plain Map (instead of OrderedMap) the sorted constraint is
    // dropped, and a downstream optimizer downgrades the TopSort to an unordered Top -- the final physical
    // plan then collects via an unordered DqCnUnionAll/WideTop with no order-preserving merge. The exact-
    // order assertions elsewhere (FusesBothBranches expects [1,3,2,4]) do not catch this because the tiny
    // single-partition fixture happens to emit Top in sorted order. So assert on the plan shape directly.
    //
    // Fingerprint of the correct (ordered) plan: a TopSort keyed on __ydb_hybrid_rrf feeding a *descending*
    // DqCnMerge. The buggy (unordered) plan has neither -- the only Merge in it is the ascending one from
    // the per-branch vector lookup, and the final fusion uses WideTop over UnionAll.
    Y_UNIT_TEST(FinalRankPreservesOrder) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto explainMode = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
        auto res = db.ExecuteQuery(TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql", NYdb::NQuery::TTxControl::NoTx(), explainMode).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());

        auto astOpt = res.GetStats()->GetAst();
        UNIT_ASSERT(astOpt.has_value());
        const TString ast = TString(*astOpt);

        // The fused candidates must be re-ranked with a TopSort (not an order-dropping Top) ...
        UNIT_ASSERT_C(ast.Contains("(TopSort (FlatMap") && ast.Contains("__ydb_hybrid_rrf"),
            TStringBuilder() << "final RRF re-rank must be a TopSort over __ydb_hybrid_rrf "
                << "(an unordered Top means OrderedMap regressed to Map); AST:\n" << ast);
        // ... and collected through an order-preserving descending merge.
        UNIT_ASSERT_C(ast.Contains("(DqCnMerge") && ast.Contains("'\"Desc\""),
            TStringBuilder() << "final fused result must flow through a descending DqCnMerge so the "
                << "RRF order survives to the result; AST:\n" << ast);
    }

    // Argument order is no longer significant: each branch is classified by inspecting the expression
    // (a FullTextScore is a fulltext branch, a Knn distance/similarity is a vector branch), so writing the
    // vector argument first fuses identically to the canonical fulltext-first order. RRF sums one term per
    // branch, so the fused score -- and the result [1, 3, 2, 4] from FusesBothBranches -- is unchanged.
    Y_UNIT_TEST(ArgumentOrderDoesNotMatter) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto forward = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        auto reversed = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(Knn::CosineDistance(Embedding, $target), FullTextScore(Text, "cats"))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u, 2u, 4u}), forward);
        UNIT_ASSERT_VALUES_EQUAL(forward, reversed);
    }

    // More than two branches fuse: a fulltext relevance branch plus two vector branches (cosine distance
    // and cosine similarity over the same vector index). Each branch resolves its index independently and
    // contributes one term to the per-document SUM. With (1, 1, 0) AS Weights the similarity branch is
    // zeroed out, recovering the two-branch [1, 3, 2, 4] order and exercising N-length Weights parsing.
    Y_UNIT_TEST(ThreeBranchFusion) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        for (const TString& mode : {TString("rrf"), TString("linear")}) {
            auto keys = RunKeys(db, TargetDecl + Sprintf(R"sql(
                SELECT Key FROM `/Root/Docs`
                ORDER BY HybridRank(
                    FullTextScore(Text, "cats"),
                    Knn::CosineDistance(Embedding, $target),
                    Knn::CosineSimilarity(Embedding, $target),
                    "%s" AS Mode)
                LIMIT 4;
            )sql", mode.c_str()));
            UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
                TStringBuilder() << "three-branch fusion (" << mode << ") returns the full candidate union");
            UNIT_ASSERT_C(keys[0] == 1u || keys[0] == 3u,
                TStringBuilder() << "a text-relevant doc must lead in three-branch fusion (" << mode << ")");
        }

        // Zeroing the third (similarity) branch via an N-length Weights tuple recovers the two-branch order.
        auto weighted = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                Knn::CosineSimilarity(Embedding, $target),
                (1, 1, 0) AS Weights)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u, 2u, 4u}), weighted);
    }

    // Branch classification and index resolution are per scoring expression, rather than restricted to
    // one branch of each kind. Use distinct columns and indexes so this cannot accidentally pass by
    // reading the same implementation twice. Documents 1 and 3 overlap the two text branches; the final
    // union must still contain each primary key exactly once.
    Y_UNIT_TEST(TwoDistinctFulltextBranches) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupMultiBranchDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/MultiDocs`
            ORDER BY HybridRank(
                FullTextScore(TextA, "alpha"),
                FullTextScore(TextB, "beta"),
                Knn::CosineDistance(EmbeddingA, $target),
                (4, 4, 4) AS Limits)
            LIMIT 10;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL_C(keys.size(), 4u,
            "overlapping candidates from two distinct fulltext indexes must be deduplicated");
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
            "two fulltext branches and a vector branch must produce their complete candidate union");
        UNIT_ASSERT_VALUES_EQUAL_C(keys.front(), 3u,
            "the document present in both fulltext branches must lead the RRF result");
    }

    // Likewise, two vector branches may target different columns and therefore different kmeans-tree
    // indexes. The text branch overlaps their candidate pools; assert the deduplicated union and avoid
    // depending on approximate-vector tie order.
    Y_UNIT_TEST(TwoDistinctVectorBranches) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupMultiBranchDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/MultiDocs`
            ORDER BY HybridRank(
                FullTextScore(TextA, "alpha"),
                Knn::CosineDistance(EmbeddingA, $target),
                Knn::CosineDistance(EmbeddingB, $target),
                (4, 4, 4) AS Limits)
            LIMIT 10;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL_C(keys.size(), 4u,
            "overlapping candidates from two distinct vector indexes must be deduplicated");
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
            "two vector branches and a fulltext branch must produce their complete candidate union");
    }

    // Alternative fusion: weighted linear combination of scores instead of RRF, with and without min-max
    // normalization. A text-relevant doc must still lead under the (default) normalized variant.
    Y_UNIT_TEST(LinearModeFuses) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto normalized = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                "linear" AS Mode)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_C((std::set<ui64>(normalized.begin(), normalized.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
            "normalized linear fusion returns the union of both branches");
        UNIT_ASSERT_C(normalized[0] == 1u || normalized[0] == 3u,
            "a text-relevant doc must lead under linear fusion too");

        // Without normalization the raw scores are fused (the magnitudes are not comparable, but the path
        // must still run and produce the candidate union).
        auto raw = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                "linear" AS Mode, (0.2, 0.8) AS Weights, false AS Normalize)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_C((std::set<ui64>(raw.begin(), raw.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
            "raw (non-normalized) linear fusion with weights must run and fuse both branches");
    }

    Y_UNIT_TEST(TiedAndBoundaryScoresKeepEveryCandidate) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupTiedScoreDocs(db);
        const TString tiedTargetDecl = SearchPragma + R"sql(
            $target = Untag(Knn::ToBinaryStringUint8(Cast([128, 128] AS List<Uint8>)), "Uint8Vector");
        )sql";

        const auto assertAllKeys = [](const std::vector<ui64>& keys, TStringBuf context) {
            UNIT_ASSERT_VALUES_EQUAL_C(keys.size(), 4u, context);
            UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
                context);
        };

        // All fulltext scores are equal and all four Euclidean distances are exactly 1. RRF may break
        // branch ties in any order, but it must retain every candidate exactly once.
        const auto rrf = RunKeysWithContext(db, tiedTargetDecl + R"sql(
            SELECT Key FROM `/Root/TiedDocs`
            ORDER BY HybridRank(
                FullTextScore(Text, "same"),
                Knn::EuclideanDistance(Embedding, $target))
            LIMIT 4;
        )sql", "equal raw scores under RRF");
        assertAllKeys(rrf, "equal raw scores under RRF");

        // Both branches have min == max. Linear normalization must take its zero-span path instead of
        // dividing by zero or losing rows; every fused contribution is consequently tied at zero.
        const auto linear = RunKeysWithContext(db, tiedTargetDecl + R"sql(
            SELECT Key FROM `/Root/TiedDocs`
            ORDER BY HybridRank(
                FullTextScore(Text, "same"),
                Knn::EuclideanDistance(Embedding, $target),
                "linear" AS Mode)
            LIMIT 4;
        )sql", "zero-span normalized linear scores");
        assertAllKeys(linear, "zero-span normalized linear scores");

        const auto zero = RunKeysWithContext(db, tiedTargetDecl + R"sql(
            SELECT Key FROM `/Root/TiedDocs`
            ORDER BY HybridRank(
                FullTextScore(Text, "same"),
                Knn::EuclideanDistance(Embedding, $target),
                ($scores) -> { RETURN 0.0; } AS ScoreLambda)
            LIMIT 4;
        )sql", "zero ScoreLambda result");
        assertAllKeys(zero, "zero ScoreLambda result");

        const auto negative = RunKeysWithContext(db, tiedTargetDecl + R"sql(
            SELECT Key FROM `/Root/TiedDocs`
            ORDER BY HybridRank(
                FullTextScore(Text, "same"),
                Knn::EuclideanDistance(Embedding, $target),
                ($scores) -> { RETURN -COALESCE($scores[1], 0.0); } AS ScoreLambda)
            LIMIT 4;
        )sql", "equal negative ScoreLambda results");
        assertAllKeys(negative, "equal negative ScoreLambda results");
    }

    // The vector signal may be a similarity (larger = better) instead of a distance: the branch is sorted
    // descending and fusion normalizes accordingly. Over a cosine index, CosineSimilarity ranks the same
    // way as CosineDistance, so the fused result matches.
    Y_UNIT_TEST(SimilarityFunctionFuses) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        for (const TString& mode : {TString("rrf"), TString("linear")}) {
            auto keys = RunKeys(db, TargetDecl + Sprintf(R"sql(
                SELECT Key FROM `/Root/Docs`
                ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineSimilarity(Embedding, $target),
                    "%s" AS Mode)
                LIMIT 4;
            )sql", mode.c_str()));
            UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
                TStringBuilder() << "CosineSimilarity (" << mode << ") must fuse both branches");
            UNIT_ASSERT_C(keys[0] == 1u || keys[0] == 3u,
                TStringBuilder() << "a text-relevant doc must lead with CosineSimilarity (" << mode << ")");
        }
    }

    // Weights take effect: a zero vector weight reduces the score to the fulltext term alone (1/(k+ftRank)
    // for RRF, normFt for linear), so ranking follows the fulltext signal and the highest-BM25 doc 1 leads
    // deterministically — in both modes.
    Y_UNIT_TEST(WeightsBiasRanking) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto rrf = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                (1, 0) AS Weights)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL_C(rrf[0], 1u, "RRF, vec weight 0 => ranked by fulltext => doc 1 (max BM25) leads");
        UNIT_ASSERT_C((std::set<ui64>{rrf[0], rrf[1]} == std::set<ui64>{1u, 3u}),
            "the two fulltext-matching docs still take the top positions");

        auto linear = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                "Linear" AS Mode, (1, 0) AS Weights)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL_C(linear[0], 1u, "linear, vec weight 0 => ranked by normFt => doc 1 (max BM25) leads");
    }

    // The spec writes Mode as "RRF"/"Linear"; the parser must accept that casing (not only lowercase).
    Y_UNIT_TEST(ModeAcceptsCanonicalCasing) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        for (const TString& mode : {TString("RRF"), TString("Linear")}) {
            auto keys = RunKeys(db, TargetDecl + Sprintf(R"sql(
                SELECT Key FROM `/Root/Docs`
                ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                    "%s" AS Mode)
                LIMIT 4;
            )sql", mode.c_str()));
            UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
                TStringBuilder() << "capitalized Mode \"" << mode << "\" must be accepted and fuse both branches");
        }
    }

    Y_UNIT_TEST(PlanShowsHybridSearch) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto explainSettings = TExecuteQuerySettings().ExecMode(EExecMode::Explain);
        auto result = db.ExecuteQuery(TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql", TTxControl::NoTx(), explainSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT(result.GetStats());
        auto planOpt = result.GetStats()->GetPlan();
        UNIT_ASSERT(planOpt.has_value());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*planOpt, &plan, true);
        auto hybrid = FindPlanNodeByKv(plan, "Name", "HybridSearch");
        UNIT_ASSERT_C(hybrid.IsDefined(), TStringBuilder() << "HybridSearch operator not found in plan:\n" << *planOpt);
    }

    // LIMIT smaller than the candidate set: only the top fused docs are returned. We assert that the LIMIT
    // is respected (exactly two rows) and that those rows come from the candidate union {1,2,3,4}.
    //
    // We deliberately do NOT assert the specific pair is {1,3}: the per-branch candidate pool scales with the
    // LIMIT (LIMIT * HybridSearchFactor), and the approximate kmeans-tree vector branch may legitimately
    // return fewer rows for a smaller pool -- a known property of approximate vector search, not a bug. So a
    // small LIMIT can drop a candidate that a larger LIMIT would keep (e.g. LIMIT 2 here yields {1,2} rather
    // than the {1,3} that LIMIT 4 ranks on top -- see FusesBothBranches). The guarantee under test is only
    // that LIMIT caps the result and the survivors are valid candidates.
    Y_UNIT_TEST(RespectsLimit) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 2;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL_C(keys.size(), 2u, "LIMIT 2 must cap the fused result at two rows");
        const std::set<ui64> got(keys.begin(), keys.end());
        UNIT_ASSERT_VALUES_EQUAL_C(got.size(), 2u, "the two returned keys must be distinct");
        for (ui64 k : keys) {
            UNIT_ASSERT_C((std::set<ui64>{1u, 2u, 3u, 4u}.contains(k)),
                TStringBuilder() << "returned key " << k << " must be one of the four candidate docs");
        }
    }

    // OFFSET is applied after the fused score order, and LIMIT+OFFSET must retain enough branch
    // candidates to produce a full page. Explicit branch limits make the expected page independent of
    // HybridSearchFactor and the approximate kmeans candidate-pool sizing.
    Y_UNIT_TEST(RespectsOffsetAfterFusion) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto offsetOnly = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                (4, 4) AS Limits)
            LIMIT 100 OFFSET 1;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{3u, 2u, 4u}), offsetOnly);

        const auto params = TParamsBuilder().AddParam("$stem").Utf8("cat").Build().Build();
        // Key 1 is in both branches. Key 2 is vector rank 1 and key 3 is fulltext rank 2.
        // The fused order is [1, 2, 3], so the page needs a candidate from each branch.
        const auto page = RunKeys(db, TargetDeclWith("DECLARE $stem AS Utf8;\n") + R"sql(
            $search = $stem || "s"u;
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search), Knn::CosineDistance(Embedding, $target),
                (2, 2) AS Limits)
            LIMIT 2 OFFSET 1;
        )sql", params);
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 3u}), page);
    }

    // Nullable indexed columns are absent from the corresponding index branch, but remain eligible via
    // another non-NULL branch. Key 5 has only a vector value and key 6 only a fulltext value; both must
    // survive fusion, while a row that is NULL in both branches contributes no candidate.
    Y_UNIT_TEST(NullableScoredColumnsUseOtherBranch) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        ExecOk(db, Sprintf(R"sql(
            UPSERT INTO `/Root/Docs` (Key, Text, Embedding, Category) VALUES
                (5u, NULL, %s, "nullable"),
                (6u, "cats nullable", NULL, "nullable"),
                (7u, NULL, NULL, "nullable");
        )sql", Emb(2).c_str()));

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                (10, 10) AS Limits)
            LIMIT 10;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL_C(keys.size(), 6u,
            "rows present in at least one nullable branch must occur once in the fused union");
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u, 5u, 6u}),
            "a NULL in one scored column must not hide a candidate supplied by another branch");
    }

    // A branch may legitimately have no candidates. The fusion result must then be exactly the other
    // branch rather than becoming empty or producing invalid normalization values. Both built-in modes
    // recover the pure vector order: doc2 exact, then doc1, doc4 and the opposite-direction doc3.
    Y_UNIT_TEST(EmptyBranchFallsBackToCandidateBranch) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        for (const TString& mode : {TString("rrf"), TString("linear")}) {
            auto keys = RunKeys(db, TargetDecl + Sprintf(R"sql(
                SELECT Key FROM `/Root/Docs`
                ORDER BY HybridRank(
                    FullTextScore(Text, "term-that-is-not-present"),
                    Knn::CosineDistance(Embedding, $target),
                    "%s" AS Mode,
                    (4, 4) AS Limits)
                LIMIT 4;
            )sql", mode.c_str()));
            UNIT_ASSERT_VALUES_EQUAL_C((std::vector<ui64>{2u, 1u, 4u, 3u}), keys,
                TStringBuilder() << "an empty fulltext branch must leave the pure vector order in " << mode);
        }
    }

    // Explicit per-branch Limits control the candidate union independently of the final LIMIT. With a
    // one-row fulltext pool (doc3 for "sleep") and a two-row vector pool ({2,1}) the branches are disjoint;
    // changing the term to "cats" makes doc1 overlap and therefore deduplicates the union to two rows.
    Y_UNIT_TEST(ExplicitLimitsCoverDisjointAndOverlappingBranches) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto disjoint = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "sleep"),
                Knn::CosineDistance(Embedding, $target),
                (1, 2) AS Limits)
            LIMIT 10;
        )sql");
        UNIT_ASSERT_C((std::set<ui64>(disjoint.begin(), disjoint.end()) == std::set<ui64>{1u, 2u, 3u}),
            "disjoint one- and two-candidate branches must produce their complete three-row union");

        auto overlapping = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                (1, 2) AS Limits)
            LIMIT 10;
        )sql");
        UNIT_ASSERT_C((std::set<ui64>(overlapping.begin(), overlapping.end()) == std::set<ui64>{1u, 2u}),
            "the document present in both truncated branches must occur only once in the fused union");
    }

    // The optimizer derives each default branch pool as final LIMIT * HybridSearchFactor. Compare that
    // path with the equivalent explicit Limits at the smallest useful factor and at a factor larger than
    // the corpus. This checks both truncation and saturation without depending on approximate tie order.
    Y_UNIT_TEST(HybridSearchFactorMatchesExplicitCandidateLimits) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const auto runWithFactor = [&](ui64 factor) {
            return RunKeys(db, SearchPragma + "pragma ydb.HybridSearchFactor = \"" + ToString(factor) + "\";\n"
                + TargetExpr + R"sql(
                    SELECT Key FROM `/Root/Docs`
                    ORDER BY HybridRank(
                        FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
                    LIMIT 2;
                )sql");
        };
        const auto runExplicit = [&](ui64 branchLimit) {
            const TString limit = ToString(branchLimit);
            return RunKeys(db, TargetDecl + Sprintf(R"sql(
                    SELECT Key FROM `/Root/Docs`
                    ORDER BY HybridRank(
                        FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                        (%s, %s) AS Limits)
                    LIMIT 2;
                )sql", limit.c_str(), limit.c_str()));
        };

        UNIT_ASSERT_VALUES_EQUAL(runExplicit(2), runWithFactor(1));
        UNIT_ASSERT_VALUES_EQUAL(runExplicit(200), runWithFactor(100));
    }

    // Manhattan distance exercises metric-aware vector-index resolution beyond the cosine distance and
    // similarity paths. For this fixture it has the same strict nearest-neighbour order as cosine.
    Y_UNIT_TEST(ManhattanDistanceFuses) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddFulltextIndex(db);
        AddManhattanVectorIndex(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "term-that-is-not-present"),
                Knn::ManhattanDistance(Embedding, $target),
                (4, 4) AS Limits)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u, 4u, 3u}), keys);
    }

    // Cover the remaining metrics accepted by vector_kmeans_tree. Euclidean is a distance (ascending),
    // while inner product is a similarity (descending); HybridRank must resolve both index shapes and
    // normalize their direction. The fixture has a strict metric order, so no tie ordering is involved.
    Y_UNIT_TEST_TWIN(EuclideanAndInnerProductFuses, InnerProduct) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddFulltextIndex(db);
        if (InnerProduct) {
            AddInnerProductVectorIndex(db);
        } else {
            AddEuclideanVectorIndex(db);
        }

        const TString function = InnerProduct ? "Knn::InnerProductSimilarity" : "Knn::EuclideanDistance";
        auto keys = RunKeys(db, TargetDecl + Sprintf(R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "term-that-is-not-present"),
                %s(Embedding, $target),
                (4, 4) AS Limits)
            LIMIT 4;
        )sql", function.c_str()));
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u, 4u, 3u}), keys);
    }

    // Equal fused scores intentionally have no secondary-order contract. Assert only completeness and
    // uniqueness; pinning a key sequence here would make the test depend on hash/join emission order.
    Y_UNIT_TEST(EqualScoresReturnCompleteUnorderedCandidateSet) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                (0, 0) AS Weights,
                (4, 4) AS Limits)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL(keys.size(), 4u);
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
            "equal scores must retain the complete deduplicated union, in unspecified order");
    }

    // A very large but finite branch weight remains supported. Zeroing the vector branch makes the
    // expected leader independent of the approximate vector order while exercising weight parsing at a
    // magnitude where accidental narrowing or integer conversion would be visible.
    Y_UNIT_TEST(LargeFiniteWeightKeepsFulltextLeader) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                (1e300, 0) AS Weights,
                (4, 4) AS Limits)
            LIMIT 1;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u}), keys);
    }

    // HybridRank must remain the complete ORDER BY key. A secondary key would otherwise be misleading:
    // the hybrid rewrite ranks its own candidate stream and cannot promise a stable tie-break contract.
    Y_UNIT_TEST(RejectsSecondaryOrderByKey) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto issues = RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                (0, 0) AS Weights), Key
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues, "must be the entire ORDER BY key");
    }

    // WHERE on a main-table column is re-applied after the fused lookup.
    Y_UNIT_TEST(AppliesWherePredicate) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = "a"
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 10;
        )sql");
        // Only docs 1 and 2 are category "a"; the WHERE is re-applied after the fused lookup.
        UNIT_ASSERT_C(!keys.empty(), "expected at least one category-a doc in the fused result");
        for (ui64 k : keys) {
            UNIT_ASSERT_C(k == 1u || k == 2u,
                TStringBuilder() << "WHERE must filter out category-b docs, but got key " << k);
        }
    }

    // A non-indexed column (Text) must be fetched via the main-table lookup.
    Y_UNIT_TEST(ProjectsNonKeyColumn) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto result = db.ExecuteQuery(TargetDecl + R"sql(
            SELECT Key, Text FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 1;
        )sql", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        const THashMap<ui64, TString> textByKey = {
            {1u, "cats cats cats love"}, {2u, "dogs and foxes run"},
            {3u, "cats sleep"}, {4u, "birds fly high"},
        };
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        const ui64 key = *parser.ColumnParser("Key").GetOptionalUint64();
        const TString text{*parser.ColumnParser("Text").GetOptionalUtf8()};
        UNIT_ASSERT_C(textByKey.contains(key), TStringBuilder() << "unexpected key " << key);
        // The non-indexed Text column must be fetched correctly via the main-table lookup.
        UNIT_ASSERT_VALUES_EQUAL(text, textByKey.at(key));
    }

    Y_UNIT_TEST(NamedIndexesOverride) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vec_idx") AS Indexes,
                (100, 200) AS Limits,
                60.0 AS K)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
            "explicit indexes produce the same fused union");
        UNIT_ASSERT_C(keys[0] == 1u || keys[0] == 3u, "a text-relevant doc must rank first");
    }

    Y_UNIT_TEST_TWIN(SnapshotConsistencyAcrossConcurrentBranchReads, Compact) {
        // Fake threads let the test stop at specific reads. Stream-index writes maintain
        // both relevance layouts while the reader's snapshot is pinned.
        auto kikimr = MakeRunner(
            /*enableHybridSearch=*/true,
            /*enableCompactFulltextIndex=*/Compact,
            /*enableIndexStreamWrite=*/true,
            /*useRealThreads=*/false);
        auto db = kikimr.GetQueryClient();
        kikimr.RunCall([&] {
            SetupDocs(db);
            SetupSearchTerms(db);
            return true;
        });

        auto writerSession = kikimr.RunCall([&] { return db.GetSession().GetValueSync().GetSession(); });
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const TString query = TargetDeclWith("DECLARE $termKey AS Uint64;\n") + R"sql(
            $search = Unwrap((SELECT Term FROM `/Root/SearchTerms` WHERE Key = $termKey));
            SELECT Key, $search AS Search FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, $search),
                Knn::CosineDistance(Embedding, $target),
                (4, 1) AS Limits, (1, 2) AS Weights)
            LIMIT 4;
        )sql";
        const auto params = TParamsBuilder().AddParam("$termKey").Uint64(1).Build().Build();
        const auto readSnapshot = [&] {
            return db.ExecuteQuery(
                query, TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), params).ExtractValueSync();
        };
        const auto parseHybrid = [](const TExecuteQueryResult& result, const TString& expectedTerm) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            std::vector<ui64> keys;
            TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
                UNIT_ASSERT_VALUES_EQUAL(TString(parser.ColumnParser("Search").GetUtf8()), expectedTerm);
            }
            return keys;
        };

        // Change the scalar term and both index branches in one write. The vector winner
        // moves from key 2 to key 4, and the fulltext hits change from keys 1 and 3 to key 1.
        const TString newSnapshot = Sprintf(R"sql(
            UPSERT INTO `/Root/SearchTerms` (Key, Term) VALUES (1u, "dogs"u);
            UPSERT INTO `/Root/Docs` (Key, Text, Embedding, Category) VALUES
                (1u, "dogs only",          %s, "a"),
                (2u, "cats cats cats new", %s, "a"),
                (3u, "cats new",           %s, "b"),
                (4u, "birds only",         %s, "b");
        )sql", Emb(3).c_str(), Emb(1).c_str(), Emb(4).c_str(), Emb(2).c_str());
        const std::vector<ui64> oldKeys{2u, 1u, 3u};
        const std::vector<ui64> newKeys{4u, 1u};

        const auto edge = runtime.AllocateEdgeActor();
        const auto pathId = [&](const TString& path) {
            return DescribeTable(&kikimr.GetTestServer(), edge, path).GetPathId();
        };
        const ui64 termPathId = pathId("/Root/SearchTerms");
        const ui64 fulltextPathId = pathId("/Root/Docs/ft_idx/indexImplTable");
        const ui64 vectorPathId = pathId("/Root/Docs/vec_idx/indexImplPostingTable");

        for (bool blockTermRead : {true, false}) {
            if (!blockTermRead) {
                kikimr.RunCall([&] {
                    UpsertDocs(db);
                    ExecOk(db, R"sql(UPSERT INTO `/Root/SearchTerms` (Key, Term) VALUES (1u, "cats"u);)sql");
                    return true;
                });
            }
            UNIT_ASSERT_VALUES_EQUAL(oldKeys, parseHybrid(kikimr.RunCall(readSnapshot), "cats"));

            size_t termReads = 0;
            size_t fulltextReads = 0;
            size_t vectorReads = 0;
            bool observeReads = true;
            bool blockReads = true;
            const ui64 blockedPathId = blockTermRead ? termPathId : vectorPathId;
            NActors::TBlockEvents<TEvDataShard::TEvRead> blockedReads(runtime, [&](const auto& ev) {
                if (!observeReads) {
                    return false;
                }
                const ui64 tableId = ev->Get()->Record.GetTableId().GetTableId();
                termReads += tableId == termPathId;
                fulltextReads += tableId == fulltextPathId;
                vectorReads += tableId == vectorPathId;
                return blockReads && tableId == blockedPathId;
            });
            Y_DEFER {
                blockedReads.Stop().Unblock();
            };

            auto future = kikimr.RunInThreadPool(readSnapshot);
            // First commit before the scalar read reaches DataShard. Then repeat with
            // the vector read held once both posting branches have issued reads.
            runtime.WaitFor(blockTermRead ? "the search term read" : "both hybrid posting reads", [&] {
                return future.IsReady() || (!blockedReads.empty() && (blockTermRead || fulltextReads > 0));
            });
            UNIT_ASSERT_C(!future.IsReady(), future.GetValueSync().GetIssues().ToString());
            UNIT_ASSERT(!blockedReads.empty());
            UNIT_ASSERT_GT(termReads, 0u);
            if (blockTermRead) {
                UNIT_ASSERT_VALUES_EQUAL(fulltextReads, 0u);
                UNIT_ASSERT_VALUES_EQUAL(vectorReads, 0u);
            }

            // Allow the writer's index maintenance reads through the barrier.
            observeReads = false;
            const auto writeResult = kikimr.RunCall([&] {
                return writerSession.ExecuteQuery(
                    newSnapshot, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(writeResult.GetStatus(), EStatus::SUCCESS, writeResult.GetIssues().ToString());

            blockReads = false;
            observeReads = true;
            blockedReads.Unblock();
            UNIT_ASSERT_VALUES_EQUAL_C(oldKeys, parseHybrid(runtime.WaitFuture(future), "cats"),
                "the scalar term and both posting branches must use the pinned snapshot");
            UNIT_ASSERT_GT(fulltextReads, 0u);
            UNIT_ASSERT_GT(vectorReads, 0u);
            UNIT_ASSERT_VALUES_EQUAL(newKeys, parseHybrid(kikimr.RunCall(readSnapshot), "dogs"));
        }
    }

    // FusesBothBranches already covers RRF with a compact relevance index. Exercise the other built-in
    // fusion path here to verify that compact BM25 scores also reach normalized linear fusion.
    Y_UNIT_TEST(CompactRelevanceLinearFusion) {
        auto kikimr = MakeRunner(/*enableHybridSearch=*/true, /*enableCompactFulltextIndex=*/true);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                "linear" AS Mode)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
            "compact relevance linear fusion must return the full candidate union");
        UNIT_ASSERT_C(keys[0] == 1u || keys[0] == 3u,
            "a text-relevant document must lead compact relevance linear fusion");
    }

    // ScoreLambda gets raw BM25 values from the compact relevance implementation. Selecting the text
    // score alone makes the observable result independent of vector-score magnitudes: doc 1 (three
    // occurrences) must lead doc 3 (one), and both must precede documents absent from the text branch.
    Y_UNIT_TEST(CompactRelevanceScoreLambda) {
        auto kikimr = MakeRunner(/*enableHybridSearch=*/true, /*enableCompactFulltextIndex=*/true);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ($scores) -> {
                    RETURN COALESCE($scores[0], -1.0);
                } AS ScoreLambda)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL_C(keys[0], 1u,
            "compact BM25 score must put the document with three occurrences first");
        UNIT_ASSERT_VALUES_EQUAL_C(keys[1], 3u,
            "the other compact fulltext match must precede documents absent from the text branch");
        UNIT_ASSERT_C((std::set<ui64>{keys[2], keys[3]} == std::set<ui64>{2u, 4u}),
            "documents absent from the compact fulltext branch must occupy the final positions");
    }

    // SchemeShard owns the index metadata used by hybrid index resolution. Restart it after both compact
    // relevance and vector indexes are ready, refresh the scheme cache, and compile the HybridRank query
    // through a fresh SDK client. This guards recovery of the compact index type and implementation-table
    // metadata rather than relying on metadata retained by the client that created the indexes.
    Y_UNIT_TEST(CompactRelevanceAfterSchemeShardRestart) {
        auto kikimr = MakeRunner(/*enableHybridSearch=*/true, /*enableCompactFulltextIndex=*/true);
        {
            auto setupDb = kikimr.GetQueryClient();
            SetupDocs(setupDb);
        }

        RestartSchemeShard(kikimr, "/Root/Docs");

        auto db = kikimr.GetQueryClient();
        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u, 2u, 4u}), keys);
    }

    Y_UNIT_TEST_TWIN(NamedIndexesDisambiguate, Compact) {
        auto kikimr = MakeRunnerWithCompact(Compact);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddFulltextIndex(db, "/Root/Docs", "ft_idx");
        AddFulltextIndex(db, "/Root/Docs", "ft_idx2");  // second fulltext index on the same column
        AddVectorIndex(db);

        // Auto-detect is ambiguous now (two fulltext indexes match column Text).
        auto issues = RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues, "multiple fulltext relevance indexes");

        // An explicit AS Indexes override resolves the ambiguity.
        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                ("ft_idx2", "vec_idx") AS Indexes)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
            "the explicit index disambiguates and produces the fused result");
    }

    Y_UNIT_TEST(AutoSelectsVectorIndexByMetric) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddFulltextIndex(db);
        AddVectorIndex(db, "/Root/Docs", "vec_cosine", "distance=cosine");
        AddVectorIndex(db, "/Root/Docs", "vec_euclidean", "distance=euclidean");

        const auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u, 2u, 4u}), keys);
    }

    Y_UNIT_TEST(NonCosineVectorMetricsExecuteEndToEnd) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        // Target [100,100]. The points deliberately have different L1, L2, and inner-product orders:
        //   Manhattan:    3,1,2,4
        //   Euclidean:    3,2,1,4
        //   InnerProduct: 4,2,1,3
        ExecOk(db, Sprintf(R"sql(
            UPSERT INTO `/Root/Docs` (Key, Text, Embedding, Category) VALUES
                (1u, "cats", %s, "a"),
                (2u, "cats", %s, "a"),
                (3u, "cats", %s, "a"),
                (4u, "cats", %s, "a");
        )sql", Emb(100, 130).c_str(), Emb(120, 120).c_str(), Emb(101, 101).c_str(), Emb(200, 200).c_str()));
        AddFulltextIndex(db);

        struct TMetricCase {
            const char* IndexName;
            const char* IndexMetric;
            const char* KnnFunction;
            const char* FusedScore;
            std::vector<ui64> ExpectedOrder;
        };
        const std::array<TMetricCase, 3> metricCases{{
            {"vec_manhattan", "distance=manhattan", "ManhattanDistance",
                "-COALESCE($scores[1], 1000000.0)", {3u, 1u, 2u, 4u}},
            {"vec_euclidean", "distance=euclidean", "EuclideanDistance",
                "-COALESCE($scores[1], 1000000.0)", {3u, 2u, 1u, 4u}},
            {"vec_inner_product", "similarity=inner_product", "InnerProductSimilarity",
                "COALESCE($scores[1], -1000000.0)", {4u, 2u, 1u, 3u}},
        }};

        for (const auto& metricCase : metricCases) {
            AddVectorIndex(db, "/Root/Docs", metricCase.IndexName, metricCase.IndexMetric);
        }

        const TString metricTargetDecl = SearchPragma + R"sql(
            $target = Untag(Knn::ToBinaryStringUint8(Cast([100, 100] AS List<Uint8>)), "Uint8Vector");
        )sql";
        for (const auto& metricCase : metricCases) {
            const TString query = metricTargetDecl + Sprintf(R"sql(
                SELECT Key FROM `/Root/Docs`
                ORDER BY HybridRank(
                    FullTextScore(Text, "cats"),
                    Knn::%s(Embedding, $target),
                    ($scores) -> { RETURN %s; } AS ScoreLambda)
                LIMIT 4;
            )sql", metricCase.KnnFunction, metricCase.FusedScore);
            const auto keys = RunKeys(db, query);
            UNIT_ASSERT_VALUES_EQUAL_C(metricCase.ExpectedOrder, keys,
                TStringBuilder() << "unexpected HybridRank order for " << metricCase.KnnFunction);

            auto explainSettings = TExecuteQuerySettings().ExecMode(EExecMode::Explain);
            auto explain = db.ExecuteQuery(query, TTxControl::NoTx(), explainSettings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explain.GetStatus(), EStatus::SUCCESS, explain.GetIssues().ToString());
            UNIT_ASSERT(explain.GetStats());
            const auto plan = explain.GetStats()->GetPlan();
            UNIT_ASSERT_C(plan.has_value(), TStringBuilder() << "missing plan for " << metricCase.KnnFunction);
            for (const auto& candidate : metricCases) {
                UNIT_ASSERT_VALUES_EQUAL_C(plan->find(candidate.IndexName) != std::string::npos,
                    TStringBuf(candidate.IndexName) == metricCase.IndexName,
                    TStringBuilder() << "wrong vector index in plan for " << metricCase.KnnFunction
                        << ":\n" << *plan);
            }
        }
    }

    Y_UNIT_TEST(RejectsExplicitVectorIndexWithIncompatibleMetric) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddFulltextIndex(db);
        AddVectorIndex(db, "/Root/Docs", "vec_euclidean", "distance=euclidean");

        const auto issues = RunBadRequestIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vec_euclidean") AS Indexes)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues, "incompatible metric");
        UNIT_ASSERT_STRING_CONTAINS(issues, "Knn::EuclideanDistance");
    }

    // Malformed HybridRank usages that share the standard fixture must each fail with a clear message.
    Y_UNIT_TEST(RejectsMalformedQueries) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        // A single scoring argument is not a hybrid query: there is nothing to fuse.
        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"))
            LIMIT 3;
        )sql"), "at least 2");

        // HybridRank nested inside a larger sort expression (would silently change the ordering).
        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY -HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql"), "must be the entire ORDER BY key");

        // A per-branch override tuple (here Weights) must have exactly one entry per scoring argument.
        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                (1, 2, 3) AS Weights)
            LIMIT 4;
        )sql"), "Weights has 3 entries but there are 2 scoring arguments");

        // An explicit index name that does not exist.
        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                ("does_not_exist", "vec_idx") AS Indexes)
            LIMIT 4;
        )sql"), "fulltext index 'does_not_exist' was not found");

        // A parameterised (non-literal) LIMIT cannot size the branch candidate pools.
        auto params = TParamsBuilder().AddParam("$lim").Uint64(3).Build().Build();
        auto limitResult = db.ExecuteQuery(TargetDeclWith("DECLARE $lim AS Uint64;\n") + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT $lim;
        )sql", TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_C(limitResult.GetStatus() != EStatus::SUCCESS, "expected failure for a parameterised LIMIT");
        UNIT_ASSERT_STRING_CONTAINS(limitResult.GetIssues().ToString(), "requires a literal LIMIT");
    }

    Y_UNIT_TEST(RejectsWrappedFulltextScore) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const auto issues = RunBadRequestIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                2.0 * FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues, "must be a bare FullTextScore expression");
        UNIT_ASSERT_STRING_CONTAINS(issues, "use Weights or ScoreLambda instead");
    }

    // The TableServiceConfig.EnableHybridSearch kill-switch. It is on by default (so every other test
    // exercises the enabled path); with it off, a HybridRank query must fail with a clear message rather
    // than being rewritten.
    Y_UNIT_TEST(DisabledByFlag) {
        auto kikimr = MakeRunner(/*enableHybridSearch=*/false);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql"), "hybrid search is disabled");
    }

    // Exercise the dynamic kill switch in one running cluster and through the same SDK client/query text.
    // Execute twice before the update so the second execution can use the compile cache. The notification
    // to the compile service must clear that cached successful plan: otherwise the disabled query would
    // keep executing and bypass the optimizer-side flag check. Re-enabling must make a fresh compilation
    // and restore the original result.
    Y_UNIT_TEST(DynamicFlagInvalidatesCompileCache) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const TString query = TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        const std::vector<ui64> expected{1u, 3u, 2u, 4u};
        UNIT_ASSERT_VALUES_EQUAL(expected, RunKeys(db, query));
        UNIT_ASSERT_VALUES_EQUAL(expected, RunKeys(db, query));

        UpdateHybridSearchConfig(kikimr, /*enabled=*/false);
        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, query), "hybrid search is disabled");

        UpdateHybridSearchConfig(kikimr, /*enabled=*/true);
        UNIT_ASSERT_VALUES_EQUAL(expected, RunKeys(db, query));
    }

    // HybridRank needs both a fulltext relevance index and a vector index; missing either is an error.
    Y_UNIT_TEST(RejectsFulltextMode) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        const auto issues = RunBadRequestIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "%cats%", "Wildcard" AS Mode),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 3;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues, "unsupported FullTextScore named argument 'Mode'");
    }

    Y_UNIT_TEST(RejectsWhenIndexMissing) {
        const TString query = TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 3;
        )sql";
        {   // vector index only -> no fulltext relevance index
            auto kikimr = MakeRunner();
            auto db = kikimr.GetQueryClient();
            CreateDocs(db);
            UpsertDocs(db);
            AddVectorIndex(db);
            UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, query), "no ready fulltext relevance index");
        }
        {   // fulltext index only -> no vector index
            auto kikimr = MakeRunner();
            auto db = kikimr.GetQueryClient();
            CreateDocs(db);
            UpsertDocs(db);
            AddFulltextIndex(db);
            UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, query), "no ready vector");
        }
    }

    Y_UNIT_TEST(UsesPrefixedVectorIndex) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddPrefixedVectorIndex(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = "a"
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vp_idx") AS Indexes)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u}), keys);
    }

    // Regression test for "TKqpTasksGraph(): requirement resultsSize == 1 failed" on hybrid search.
    // The bug only reproduced without EnableVectorSearchActor.
    Y_UNIT_TEST(ScanScriptingWithPrefixedIndexes) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true,
            /*enableVectorSearchActor=*/false);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddPrefixedVectorIndex(db);

        NScripting::TScriptingClient client(kikimr.GetDriver());
        auto it = client.StreamExecuteYqlScript(TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = "a"
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vp_idx") AS Indexes)
            LIMIT 4;
        )sql").ExtractValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        CompareYson(R"([[[1u]];[[2u]]])", CollectStreamResult(it).ResultSetYson);
    }

    Y_UNIT_TEST(UsesFullPrefixWithPkInVectorIndex) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupUserPkPrefixedDocs(db);

        const auto params = TParamsBuilder()
            .AddParam("$filter")
                .BeginStruct()
                    .AddMember("pk").Uint64(1)
                .EndStruct()
                .Build()
            .Build();
        const auto keys = RunUint64Column(db, TargetDeclWith(R"sql(
            DECLARE $filter AS Struct<pk: Uint64>;
        )sql") + R"sql(
            SELECT pk FROM `/Root/UserDocs`
            WHERE user = "alice" AND pk = $filter.pk
            ORDER BY HybridRank(
                FullTextScore(text, "cats"),
                Knn::CosineDistance(embedding, $target),
                ("ft_idx", "vec_idx") AS Indexes)
            LIMIT 4;
        )sql", "pk", params);
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u}), keys);
    }

    Y_UNIT_TEST(RejectsLeadingSubPrefixWithPkInVectorIndex) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupUserPkPrefixedDocs(db);

        const auto issues = RunBadRequestIssues(db, TargetDecl + R"sql(
            SELECT pk FROM `/Root/UserDocs`
            WHERE user = "alice"
            ORDER BY HybridRank(
                FullTextScore(text, "cats"),
                Knn::CosineDistance(embedding, $target),
                ("ft_idx", "vec_idx") AS Indexes)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues,
            "prefixed vector index 'vec_idx' requires equality predicates on every prefix column");
    }

    Y_UNIT_TEST(UsesPrefixedCompactFulltextIndexWithPlainVectorIndex) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddVectorIndex(db);
        SetupSearchTerms(db);

        const TString query = TargetDeclWith("DECLARE $termKey AS Uint64;\n") + R"sql(
            $search = Unwrap((SELECT Term FROM `/Root/SearchTerms` WHERE Key = $termKey));
            SELECT Key FROM `/Root/Docs`
            WHERE Category = "a"
            ORDER BY HybridRank(
                FullTextScore(Text, $search),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vec_idx") AS Indexes, (4, 1) AS Limits, (1, 2) AS Weights)
            LIMIT 4;
        )sql";
        const auto term = [](ui64 key) {
            return TParamsBuilder().AddParam("$termKey").Uint64(key).Build().Build();
        };
        // Cats contribute key 1 and the unprefixed vector index contributes key 2.
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u}), RunKeys(db, query, term(1), false));
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u}), RunKeys(db, query, term(2), true));
    }

    Y_UNIT_TEST(AutoDetectsPrefixedIndexes) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddPrefixedVectorIndex(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = "a"
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u}), keys);
    }

    Y_UNIT_TEST(RejectsFulltextScoreOnEqualityFilteredColumn) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        ExecOk(db, R"sql(
            ALTER TABLE `/Root/Docs` ADD INDEX ft_category
                GLOBAL USING fulltext_relevance
                ON (Category)
                WITH (tokenizer=standard, use_filter_lowercase=true);
        )sql");
        AddPrefixedFulltextIndex(db, "/Root/Docs", "ft_text_prefixed");
        AddVectorIndex(db);

        const auto params = TParamsBuilder().AddParam("$category").Utf8("a").Build().Build();
        const TString query = TargetDeclWith(R"sql(
            DECLARE $category AS Utf8;
        )sql") + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = $category
            ORDER BY HybridRank(
                FullTextScore(Category, "a"),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";

        UNIT_ASSERT_STRING_CONTAINS(RunBadRequestIssues(db, query, params),
            "FullTextScore column 'Category' is fixed by an equality predicate in WHERE");

        UNIT_ASSERT_STRING_CONTAINS(RunBadRequestIssues(db, TargetDeclWith(R"sql(
            DECLARE $category AS Utf8;
        )sql") + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE $category = Category
            ORDER BY HybridRank(
                FullTextScore(Category, "a"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_category", "vec_idx") AS Indexes)
            LIMIT 4;
        )sql", params),
            "FullTextScore column 'Category' is fixed by an equality predicate in WHERE");

        UNIT_ASSERT_STRING_CONTAINS(RunBadRequestIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = "a" AND Key > 0
            ORDER BY HybridRank(
                FullTextScore(Category, "a"),
                Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql"),
            "FullTextScore column 'Category' is fixed by an equality predicate in WHERE");
    }

    Y_UNIT_TEST(FulltextScoreOnPrefixColumnWithoutFixedValue) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        ExecOk(db, R"sql(
            ALTER TABLE `/Root/Docs` ADD INDEX ft_category
                GLOBAL USING fulltext_relevance
                ON (Category)
                WITH (tokenizer=standard, use_filter_lowercase=true);
        )sql");
        AddPrefixedFulltextIndex(db, "/Root/Docs", "ft_text_prefixed");
        AddVectorIndex(db);

        // Being another index's prefix is harmless; neither predicate fixes Category.
        for (const TString& filter : {TString{}, TString{R"sql(WHERE Category = "a" OR Category = "b")sql"}}) {
            const auto keys = RunKeys(db, TargetDecl + Sprintf(R"sql(
                SELECT Key FROM `/Root/Docs`
                %s
                ORDER BY HybridRank(
                    FullTextScore(Category, "a"),
                    Knn::CosineDistance(Embedding, $target))
                LIMIT 4;
            )sql", filter.c_str()));
            UNIT_ASSERT_C((std::set<ui64>{keys.begin(), keys.end()} == std::set<ui64>{1u, 2u, 3u, 4u}),
                TStringBuilder() << "unexpected keys for filter: " << filter);
        }
    }

    Y_UNIT_TEST(UsesParameterizedPrefix) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddPrefixedVectorIndex(db);

        const auto params = TParamsBuilder().AddParam("$category").Utf8("a").Build().Build();
        auto keys = RunKeys(db, TargetDeclWith("DECLARE $category AS Utf8;\n") + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = $category
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vp_idx") AS Indexes)
            LIMIT 4;
        )sql", params);
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u}), keys);
    }

    Y_UNIT_TEST(UsesStructParameterMemberAsPrefixValue) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddPrefixedVectorIndex(db);

        const auto params = TParamsBuilder()
            .AddParam("$filter")
                .BeginStruct()
                    .AddMember("A").Uint64(42)
                    .AddMember("Category").Utf8("a")
                .EndStruct()
                .Build()
            .Build();
        const auto keys = RunKeys(db, TargetDeclWith(R"sql(
            DECLARE $filter AS Struct<A: Uint64, Category: Utf8>;
        )sql") + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = $filter.Category
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vp_idx") AS Indexes)
            LIMIT 4;
        )sql", params);
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u}), keys);
    }

    Y_UNIT_TEST(RejectsOptionalStructParameterMemberAsPrefixValue) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddPrefixedVectorIndex(db);

        const auto params = TParamsBuilder()
            .AddParam("$filter")
                .BeginOptional()
                    .BeginStruct()
                        .AddMember("A").Uint64(42)
                        .AddMember("Category").Utf8("a")
                    .EndStruct()
                .EndOptional()
                .Build()
            .Build();
        const auto issues = RunBadRequestIssues(db, TargetDeclWith(R"sql(
            DECLARE $filter AS Struct<A: Uint64, Category: Utf8>?;
        )sql") + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = $filter.Category
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vp_idx") AS Indexes)
            LIMIT 4;
        )sql", params);
        UNIT_ASSERT_STRING_CONTAINS(issues,
            "prefixed fulltext index 'ft_idx' requires equality predicates on every prefix column");
    }

    Y_UNIT_TEST(DoesNotTreatStructParameterMemberAsTablePrefix) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddFulltextIndex(db, "/Root/Docs", "ft_plain");
        AddPrefixedFulltextIndex(db, "/Root/Docs", "ft_prefixed");
        AddVectorIndex(db, "/Root/Docs", "vec_plain");
        AddPrefixedVectorIndex(db, "/Root/Docs", "vec_prefixed");

        const auto params = TParamsBuilder()
            .AddParam("$left")
                .BeginStruct()
                    .AddMember("Category").Utf8("a")
                .EndStruct()
                .Build()
            .AddParam("$right")
                .BeginStruct()
                    .AddMember("Category").Utf8("a")
                .EndStruct()
                .Build()
            .Build();
        const auto result = db.ExecuteQuery(R"sql(
            DECLARE $left AS Struct<Category: Utf8>;
            DECLARE $right AS Struct<Category: Utf8>;

            SELECT Key FROM `/Root/Docs` VIEW `ft_prefixed`
            WHERE $left.Category = $right.Category
                AND FulltextScore(Text, "cats") > 0
            ORDER BY Key;
        )sql", TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());

        const TString hybridDecl = TargetDeclWith(R"sql(
            DECLARE $left AS Struct<Category: Utf8>;
            DECLARE $right AS Struct<Category: Utf8>;
        )sql");
        const auto fulltextIssues = RunBadRequestIssues(db, hybridDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE $left.Category = $right.Category
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_prefixed", "vec_plain") AS Indexes)
            LIMIT 4;
        )sql", params);
        UNIT_ASSERT_STRING_CONTAINS(fulltextIssues,
            "prefixed fulltext index 'ft_prefixed' requires equality predicates on every prefix column");

        const auto vectorIssues = RunBadRequestIssues(db, hybridDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE $left.Category = $right.Category
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_plain", "vec_prefixed") AS Indexes)
            LIMIT 4;
        )sql", params);
        UNIT_ASSERT_STRING_CONTAINS(vectorIssues,
            "prefixed vector index 'vec_prefixed' requires equality predicates on every prefix column");
    }

    Y_UNIT_TEST(UsesNullablePrefix) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db, "/Root/NullableDocs", /*categoryNotNull=*/false);
        UpsertDocs(db, "/Root/NullableDocs");
        AddPrefixedFulltextIndex(db, "/Root/NullableDocs");
        AddPrefixedVectorIndex(db, "/Root/NullableDocs");

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/NullableDocs`
            WHERE Category = "a"
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vp_idx") AS Indexes)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u}), keys);
    }

    Y_UNIT_TEST(UsesMultiColumnPrefixesInIndexOrder) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateMultiPrefixDocs(db);
        AddMultiPrefixedFulltextIndex(db);
        AddMultiPrefixedVectorIndex(db);

        const auto params = TParamsBuilder()
            .AddParam("$stem").Utf8("cat").Build()
            .AddParam("$category").Utf8("a").Build()
            .AddParam("$region").Utf8("r1").Build()
            .Build();
        // WHERE order is deliberately reversed relative to the index prefix (Region, Category).
        const auto keys = RunKeys(db, TargetDeclWith(R"sql(
            DECLARE $stem AS Utf8;
            DECLARE $category AS Utf8;
            DECLARE $region AS Utf8;
        )sql") + R"sql(
            $search = $stem || "s"u;
            SELECT Key FROM `/Root/MultiDocs`
            WHERE Category = $category AND Region = $region
            ORDER BY HybridRank(
                FullTextScore(Text, $search),
                Knn::CosineDistance(Embedding, $target),
                ("ft_multi", "vec_multi") AS Indexes, (4, 1) AS Limits, (1, 2) AS Weights)
            LIMIT 4;
        )sql", params);
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u}), keys);
    }

    Y_UNIT_TEST_TWIN(PrefixedVectorCrossProduct, EnableVectorSearchActor) {
        enum class EExpectedOrder {
            TextFirst,
            VectorFirst,
        };
        struct TFusionCase {
            const char* Name;
            const char* KnnFunction;
            const char* Options;
            EExpectedOrder ExpectedOrder;
        };
        const std::array fusionCases = {
            TFusionCase{"rrf", "CosineDistance", "", EExpectedOrder::TextFirst},
            TFusionCase{"linear", "CosineDistance", R"sql(,
                    "linear" AS Mode)sql", EExpectedOrder::VectorFirst},
            TFusionCase{"score_lambda", "CosineDistance", R"sql(,
                    ($scores) -> {
                        RETURN -COALESCE($scores[1], 1000000.0);
                    } AS ScoreLambda)sql", EExpectedOrder::VectorFirst},
            TFusionCase{"rank_lambda", "CosineDistance", R"sql(,
                    ($ranks) -> {
                        RETURN   1.0 / (60 + COALESCE($ranks[0], 100000))
                             + 100.0 / (60 + COALESCE($ranks[1], 100000));
                    } AS RankLambda)sql", EExpectedOrder::VectorFirst},
            TFusionCase{"cosine_similarity", "CosineSimilarity", "", EExpectedOrder::TextFirst},
        };

        ui32 executedQueries = 0;
        auto kikimr = MakeRunner(
            /*enableHybridSearch=*/true,
            /*enableCompactFulltextIndex=*/false,
            /*enableIndexStreamWrite=*/false,
            /*useRealThreads=*/true,
            /*enableVectorSearchActor=*/EnableVectorSearchActor);
        auto db = kikimr.GetQueryClient();
        const auto params = TParamsBuilder().AddParam("$stem").Utf8("cat").Build().Build();
        const TString prologue = TargetDeclWith("DECLARE $stem AS Utf8;\n") + "$search = $stem || \"s\"u;\n";
        for (const bool multiPrefix : {false, true}) {
            for (const bool nullablePrefix : {false, true}) {
                for (const bool pkSuffix : {false, true}) {
                    const THybridPrefixMatrixShape shape{multiPrefix, nullablePrefix, pkSuffix};
                    SetupHybridPrefixMatrixFixture(db, shape);
                    const TString table = HybridPrefixMatrixTable(shape);
                    TString predicates = multiPrefix
                        ? R"sql(Tenant = "a" AND Region = "r1")sql"
                        : R"sql(Tenant = "a")sql";
                    if (pkSuffix) {
                        predicates += " AND Key = 2u";
                    }

                    for (const auto& fusionCase : fusionCases) {
                        const TString context = TStringBuilder()
                            << "actor=" << EnableVectorSearchActor
                            << ", multiPrefix=" << multiPrefix
                            << ", nullablePrefix=" << nullablePrefix
                            << ", pkSuffix=" << pkSuffix
                            << ", fusion=" << fusionCase.Name;
                        const auto keys = RunKeys(db, prologue + Sprintf(R"sql(
                            SELECT Key FROM `%s`
                            WHERE %s
                            ORDER BY HybridRank(
                                FullTextScore(Text, $search),
                                Knn::%s(Embedding, $target),
                                ("ft_idx", "vec_idx") AS Indexes%s)
                            LIMIT 4;
                        )sql", table.c_str(), predicates.c_str(), fusionCase.KnnFunction,
                            fusionCase.Options), params);
                        ++executedQueries;

                        if (pkSuffix) {
                            UNIT_ASSERT_VALUES_EQUAL_C((std::vector<ui64>{2u}), keys, context);
                        } else if (fusionCase.ExpectedOrder == EExpectedOrder::TextFirst) {
                            UNIT_ASSERT_VALUES_EQUAL_C((std::vector<ui64>{1u, 2u}), keys, context);
                        } else {
                            UNIT_ASSERT_VALUES_EQUAL_C((std::vector<ui64>{2u, 1u}), keys, context);
                        }
                    }
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(executedQueries, 40u);
    }

    Y_UNIT_TEST(RejectsPartiallyBoundMultiColumnPrefixes) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateMultiPrefixDocs(db);
        AddFulltextIndex(db, "/Root/MultiDocs", "ft_plain");
        AddMultiPrefixedFulltextIndex(db);
        AddVectorIndex(db, "/Root/MultiDocs", "vec_plain");
        AddMultiPrefixedVectorIndex(db);

        auto fulltextIssues = RunBadRequestIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/MultiDocs`
            WHERE Category = "a"
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_multi", "vec_plain") AS Indexes)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(fulltextIssues,
            "prefixed fulltext index 'ft_multi' requires equality predicates on every prefix column");

        auto vectorIssues = RunBadRequestIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/MultiDocs`
            WHERE Region = "r1"
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_plain", "vec_multi") AS Indexes)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(vectorIssues,
            "prefixed vector index 'vec_multi' requires equality predicates on every prefix column");
    }

    Y_UNIT_TEST(RejectsPrefixEqualityUnderOr) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddVectorIndex(db);

        auto issues = RunBadRequestIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = "a" OR Category = "b"
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vec_idx") AS Indexes)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues,
            "prefixed fulltext index 'ft_idx' requires equality predicates on every prefix column");
    }

    Y_UNIT_TEST_TWIN(AutoDetectionPrefersBoundPrefixedVectorIndex, EnableVectorSearchActor) {
        auto kikimr = MakeRunner(
            /*enableHybridSearch=*/true,
            /*enableCompactFulltextIndex=*/false,
            /*enableIndexStreamWrite=*/false,
            /*useRealThreads=*/true,
            /*enableVectorSearchActor=*/EnableVectorSearchActor);
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        AddPrefixedVectorIndex(db);

        const TString query = TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = "a"
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u}), RunKeys(db, query));
        AssertVectorIndexInPlan(db, query, "vp_idx", {"vec_idx"});
    }

    Y_UNIT_TEST_TWIN(AutoDetectionPrefersLongestBoundVectorPrefix, EnableVectorSearchActor) {
        auto kikimr = MakeRunner(
            /*enableHybridSearch=*/true,
            /*enableCompactFulltextIndex=*/false,
            /*enableIndexStreamWrite=*/false,
            /*useRealThreads=*/true,
            /*enableVectorSearchActor=*/EnableVectorSearchActor);
        auto db = kikimr.GetQueryClient();
        CreateMultiPrefixDocs(db);
        AddFulltextIndex(db, "/Root/MultiDocs");
        AddVectorIndex(db, "/Root/MultiDocs", "vec_d_plain");
        AddPrefixedVectorIndex(db, "/Root/MultiDocs", "vec_a_short");
        AddPrefixedVectorIndex(db, "/Root/MultiDocs", "vec_b_short");
        AddMultiPrefixedVectorIndex(db, "vec_c_long");

        // A unique longer prefix resolves the tie between the two shorter prefixed indexes.
        const TString query = TargetDecl + R"sql(
            SELECT Key FROM `/Root/MultiDocs`
            WHERE Category = "a" AND Region = "r1"
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u}), RunKeys(db, query));
        AssertVectorIndexInPlan(db, query, "vec_c_long", {"vec_d_plain", "vec_a_short", "vec_b_short"});
    }

    Y_UNIT_TEST(AutoDetectionRejectsEquallySpecificVectorIndexes) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);
        AddPrefixedVectorIndex(db, "/Root/Docs", "vp_a");
        AddPrefixedVectorIndex(db, "/Root/Docs", "vp_b");

        const TString query = TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            WHERE Category = "a"
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        UNIT_ASSERT_STRING_CONTAINS(RunBadRequestIssues(db, query), "multiple vector indexes match column");

        for (const TString& index : {TString{"vp_a"}, TString{"vp_b"}}) {
            const TString explicitQuery = TargetDecl + Sprintf(R"sql(
                SELECT Key FROM `/Root/Docs`
                WHERE Category = "a"
                ORDER BY HybridRank(
                    FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                    ("ft_idx", "%s") AS Indexes)
                LIMIT 4;
            )sql", index.c_str());
            UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u}), RunKeys(db, explicitQuery));
        }
    }

    Y_UNIT_TEST(AutoDetectionSkipsPartiallyBoundVectorPrefixes) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        CreateMultiPrefixDocs(db);
        AddFulltextIndex(db, "/Root/MultiDocs");
        AddVectorIndex(db, "/Root/MultiDocs");
        ExecOk(db, R"sql(
            ALTER TABLE `/Root/MultiDocs` ADD INDEX vec_region
                GLOBAL USING vector_kmeans_tree
                ON (Region, Embedding)
                WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
        )sql");
        AddMultiPrefixedVectorIndex(db);

        // Only vec_region has its full prefix bound; vec_multi is unusable without Category.
        const TString partiallyBoundQuery = TargetDecl + R"sql(
            SELECT Key FROM `/Root/MultiDocs`
            WHERE Region = "r1"
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u, 4u}), RunKeys(db, partiallyBoundQuery));
        AssertVectorIndexInPlan(db, partiallyBoundQuery, "vec_region", {"vec_idx", "vec_multi"});

        const TString fullyBoundQuery = TargetDecl + R"sql(
            SELECT Key FROM `/Root/MultiDocs`
            WHERE Region = "r1" AND Category = "a"
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql";
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 2u}), RunKeys(db, fullyBoundQuery));
        AssertVectorIndexInPlan(db, fullyBoundQuery, "vec_multi", {"vec_idx", "vec_region"});
    }

    Y_UNIT_TEST(AutoDetectionSkipsUnboundPrefixedIndexes) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddFulltextIndex(db);
        AddPrefixedFulltextIndex(db, "/Root/Docs", "ft_prefixed");
        AddVectorIndex(db);
        AddPrefixedVectorIndex(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u, 2u, 4u}), keys);
    }

    // A prefixed vector index cannot be used without a predicate that binds its prefix.
    Y_UNIT_TEST(ReportsMissingPrefixForAutoDetectedVectorIndex) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddFulltextIndex(db);
        AddPrefixedVectorIndex(db);  // only a prefixed vector index exists

        // Auto-detect reports why the matching prefixed index is unusable.
        auto issues = RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues,
            "prefixed vector index 'vp_idx' requires equality predicates on every prefix column");

        // Naming it explicitly reports the missing prefix binding precisely.
        auto issues2 = RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                ("ft_idx", "vp_idx") AS Indexes)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues2, "prefixed vector index");
    }

    Y_UNIT_TEST(ReportsMissingPrefixForAutoDetectedFulltextIndex) {
        auto kikimr = MakeRunnerWithCompact(/*compact=*/true, /*enableFulltextPrefix=*/true);
        auto db = kikimr.GetQueryClient();
        CreateDocs(db);
        UpsertDocs(db);
        AddPrefixedFulltextIndex(db);
        AddVectorIndex(db);

        const auto issues = RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))
            LIMIT 4;
        )sql");
        UNIT_ASSERT_STRING_CONTAINS(issues,
            "prefixed fulltext index 'ft_idx' requires equality predicates on every prefix column");
    }

    // An explicit Limits override is the escape hatch: it lets a parameterised LIMIT work.
    Y_UNIT_TEST(ParameterizedLimitWithExplicitLimits) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto params = TParamsBuilder().AddParam("$lim").Uint64(4).Build().Build();
        auto result = db.ExecuteQuery(TargetDeclWith("DECLARE $lim AS Uint64;\n") + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                (100, 200) AS Limits)
            LIMIT $lim;
        )sql", TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        std::vector<ui64> keys;
        TResultSetParser parser(result.GetResultSet(0));
        while (parser.TryNextRow()) {
            keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
        }
        UNIT_ASSERT_C((std::set<ui64>(keys.begin(), keys.end()) == std::set<ui64>{1u, 2u, 3u, 4u}),
            "explicit Limits allow a parameterised LIMIT and still fuse both branches");
    }

    // A custom `... AS RankLambda` lambda receives the document's per-branch ranks as $ranks (branch index
    // -> 1-based rank; a branch the document is absent from has no entry, so $ranks[i] is NULL). Spelling RRF
    // out by hand -- equal weights, k=60, a large penalty for the absent branch via COALESCE -- must
    // reproduce the built-in rrf order [1, 3, 2, 4] from FusesBothBranches.
    Y_UNIT_TEST(RankLambdaReproducesRrf) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),                 -- branch 0
                Knn::CosineDistance(Embedding, $target),     -- branch 1
                ($ranks) -> {
                    RETURN 1.0 / (60 + COALESCE($ranks[0], 100000))
                         + 1.0 / (60 + COALESCE($ranks[1], 100000));
                } AS RankLambda)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u, 2u, 4u}), keys);
    }

    // The lambda can weight branches asymmetrically: heavily favouring the vector branch overrides the
    // text signal and recovers the pure vector order (doc2 exact < doc1 near < doc4 mid < doc3 opposite),
    // i.e. [2, 1, 4, 3] -- a different order from the balanced RRF [1, 3, 2, 4].
    Y_UNIT_TEST(RankLambdaCustomWeightsReorder) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),
                Knn::CosineDistance(Embedding, $target),
                ($ranks) -> {
                    RETURN   1.0 / (60 + COALESCE($ranks[0], 100000))
                         + 100.0 / (60 + COALESCE($ranks[1], 100000));
                } AS RankLambda)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u, 4u, 3u}), keys);
    }

    // Three branches fuse through one lambda that indexes $ranks[0..2]. Zeroing the third (cosine
    // similarity) term reduces to the two-branch RRF and recovers [1, 3, 2, 4], while still exercising the
    // full three-slot rank-vector assembly (a third rank column grouped by pk).
    Y_UNIT_TEST(RankLambdaThreeBranches) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),                 -- branch 0
                Knn::CosineDistance(Embedding, $target),     -- branch 1
                Knn::CosineSimilarity(Embedding, $target),   -- branch 2
                ($ranks) -> {
                    RETURN 1.0 / (60 + COALESCE($ranks[0], 100000))
                         + 1.0 / (60 + COALESCE($ranks[1], 100000))
                         + 0.0 / (60 + COALESCE($ranks[2], 100000));
                } AS RankLambda)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{1u, 3u, 2u, 4u}), keys);
    }

    // A genuine three-branch fusion where the *third* slot drives the outcome: heavily weighting the cosine
    // similarity branch ($ranks[2]) overrides the text signal and recovers the pure vector order
    // [2, 1, 4, 3] (doc2 exact < doc1 near < doc4 mid < doc3 opposite). Unlike RankLambdaThreeBranches,
    // which zeroes the third term, here the third branch's rank changes the result -- so the test fails if
    // the third rank column is dropped, mis-indexed, or shifted. Over the cosine index CosineSimilarity
    // ranks the same as CosineDistance, so branches 1 and 2 carry identical per-doc ranks; the 100x weight
    // on branch 2 therefore dominates the balanced text+vector contribution of branches 0 and 1.
    //   doc2: 1/(60+inf) + 1/(60+1) + 100/(60+1) = 1.6557   (best; exact vector match, weight on vector)
    //   doc1: 1/(60+1)   + 1/(60+2) + 100/(60+2) = 1.6454
    //   doc4: 1/(60+inf) + 1/(60+3) + 100/(60+3) = 1.6032
    //   doc3: 1/(60+2)   + 1/(60+4) + 100/(60+4) = 1.5943
    Y_UNIT_TEST(RankLambdaThreeBranchesThirdSlotDrives) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),                 -- branch 0
                Knn::CosineDistance(Embedding, $target),     -- branch 1
                Knn::CosineSimilarity(Embedding, $target),   -- branch 2
                ($ranks) -> {
                    RETURN   1.0 / (60 + COALESCE($ranks[0], 100000))
                         +   1.0 / (60 + COALESCE($ranks[1], 100000))
                         + 100.0 / (60 + COALESCE($ranks[2], 100000));
                } AS RankLambda)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u, 4u, 3u}), keys);
    }

    // ScoreLambda fuses the *raw* per-branch scores instead of the ranks: $scores[i] is the branch's score
    // value as a Double (the fulltext relevance, or the vector distance/similarity), NULL if the document is
    // absent from that branch. Negating the cosine *distance* (smaller is closer) makes it a larger-is-better
    // score, so ignoring text and ranking by -distance recovers the pure vector order [2, 1, 4, 3]
    // (doc2 exact < doc1 near < doc4 mid < doc3 opposite). This depends only on the fixed relative ordering
    // of the distances -- not their exact magnitudes -- so it is deterministic.
    Y_UNIT_TEST(ScoreLambdaRanksByRawVectorScore) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),                 -- branch 0 (unused by the lambda)
                Knn::CosineDistance(Embedding, $target),     -- branch 1
                ($scores) -> {
                    RETURN -COALESCE($scores[1], 1000000.0);
                } AS ScoreLambda)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u, 4u, 3u}), keys);
    }

    Y_UNIT_TEST(ScoreLambdaHandlesCompletelyMissingBranch) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        const auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "quokka"),              -- no document enters branch 0
                Knn::CosineDistance(Embedding, $target),     -- every document enters branch 1
                ($scores) -> {
                    RETURN COALESCE($scores[0], -1000000.0)
                         - COALESCE($scores[1],  1000000.0);
                } AS ScoreLambda)
            LIMIT 4;
        )sql");

        // Every text score is absent and every resulting fused score is negative. The missing dictionary
        // slot must reach COALESCE, while the vector term still determines the exact result order.
        UNIT_ASSERT_VALUES_EQUAL((std::vector<ui64>{2u, 1u, 4u, 3u}), keys);
    }

    // ScoreLambda over the fulltext relevance score: ranking by the raw BM25 alone puts the highest-relevance
    // doc 1 ("cats" x3) first, then doc 3 ("cats" x1); docs 2 and 4 have no text match, so $scores[0] is NULL
    // and the COALESCE sentinel sends them to the bottom. We assert the deterministic top (doc 1 leads, and
    // {1,3} take the two text-relevant slots) without pinning the exact BM25 magnitudes.
    Y_UNIT_TEST(ScoreLambdaRanksByRawTextScore) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        auto keys = RunKeys(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"),                 -- branch 0
                Knn::CosineDistance(Embedding, $target),     -- branch 1 (unused by the lambda)
                ($scores) -> {
                    RETURN COALESCE($scores[0], -1.0);
                } AS ScoreLambda)
            LIMIT 4;
        )sql");
        UNIT_ASSERT_VALUES_EQUAL_C(keys[0], 1u, "raw BM25 ranking puts the highest-relevance doc 1 first");
        UNIT_ASSERT_C((std::set<ui64>{keys[0], keys[1]} == std::set<ui64>{1u, 3u}),
            "the two text-relevant docs take the top positions under raw text-score fusion");
    }

    // A custom fusion lambda replaces the built-in fusion, so combining it with the built-in fusion knobs
    // (Mode / Weights / K / Normalize) is rejected with a clear message. The message names the lambda kind.
    Y_UNIT_TEST(CustomLambdaRejectsConflictingOptions) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        for (const TString& opt : {TString("\"rrf\" AS Mode"), TString("(1, 2) AS Weights"),
                                   TString("60.0 AS K"), TString("true AS Normalize")}) {
            auto issues = RunFailIssues(db, TargetDecl + Sprintf(R"sql(
                SELECT Key FROM `/Root/Docs`
                ORDER BY HybridRank(
                    FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                    %s,
                    ($ranks) -> { RETURN 1.0 / (60 + COALESCE($ranks[0], 100000)); } AS RankLambda)
                LIMIT 4;
            )sql", opt.c_str()));
            UNIT_ASSERT_STRING_CONTAINS_C(issues, "cannot be combined with a custom RankLambda",
                TStringBuilder() << "option " << opt << " should conflict with RankLambda");
        }

        // The conflict message names ScoreLambda when that is the lambda kind in play.
        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                "rrf" AS Mode,
                ($scores) -> { RETURN COALESCE($scores[0], 0.0); } AS ScoreLambda)
            LIMIT 4;
        )sql"), "cannot be combined with a custom ScoreLambda");
    }

    // At most one fusion lambda may be given: RankLambda and ScoreLambda together is rejected by the SQL
    // frontend before type checking.
    Y_UNIT_TEST(CustomLambdaRejectsBothKinds) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(
                FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                ($ranks)  -> { RETURN 1.0 / (60 + COALESCE($ranks[0], 100000)); } AS RankLambda,
                ($scores) -> { RETURN COALESCE($scores[0], 0.0); } AS ScoreLambda)
            LIMIT 4;
        )sql"), "at most one of RankLambda or ScoreLambda");
    }

    // A fusion lambda must be a lambda that returns a numeric score; a non-lambda value and a non-numeric
    // result are both rejected up front during type annotation. A non-lambda is caught by ConvertToLambda
    // ("Expected lambda"); a non-numeric return is reported with the lambda-kind name.
    Y_UNIT_TEST(CustomLambdaRejectsBadLambda) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();
        SetupDocs(db);

        // A non-lambda AS RankLambda.
        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                5 AS RankLambda)
            LIMIT 4;
        )sql"), "Expected lambda");

        // A non-lambda AS ScoreLambda.
        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                5 AS ScoreLambda)
            LIMIT 4;
        )sql"), "Expected lambda");

        // A RankLambda that returns a non-numeric value.
        UNIT_ASSERT_STRING_CONTAINS(RunFailIssues(db, TargetDecl + R"sql(
            SELECT Key FROM `/Root/Docs`
            ORDER BY HybridRank(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target),
                ($ranks) -> { RETURN "not a number"; } AS RankLambda)
            LIMIT 4;
        )sql"), "must return a numeric score");
    }

    // Composite primary keys are fused and looked up as a whole key: each branch emits every key column,
    // the fusion aggregates by all of them, and the final stream lookup joins on the full PK. Exercise
    // both the built-in RRF path and the custom-lambda path, since they assemble the key fields separately.
    Y_UNIT_TEST(CompositePrimaryKeyFuses) {
        auto kikimr = MakeRunner();
        auto db = kikimr.GetQueryClient();

        ExecOk(db, R"sql(
            CREATE TABLE `/Root/CompositeDocs` (
                Region Uint64 NOT NULL,
                Id Utf8 NOT NULL,
                Text Utf8,
                Embedding String,
                PRIMARY KEY (Region, Id)
            );
        )sql");
        ExecOk(db, Sprintf(R"sql(
            UPSERT INTO `/Root/CompositeDocs` (Region, Id, Text, Embedding) VALUES
                (1u, "a", "cats cats cats love", %s),
                (1u, "b", "dogs and foxes run",  %s),
                (2u, "a", "cats sleep",          %s),
                (2u, "b", "birds fly high",      %s);
        )sql", Emb(1).c_str(), Emb(2).c_str(), Emb(3).c_str(), Emb(4).c_str()));
        AddFulltextIndex(db, "/Root/CompositeDocs");
        AddVectorIndex(db, "/Root/CompositeDocs");

        using TKey = std::pair<ui64, TString>;
        const auto run = [&](const TString& hybridArgs) {
            auto result = db.ExecuteQuery(TargetDecl + Sprintf(R"sql(
                SELECT Region, Id FROM `/Root/CompositeDocs`
                ORDER BY HybridRank(%s)
                LIMIT 4;
            )sql", hybridArgs.c_str()), TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            std::vector<TKey> keys;
            TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                keys.emplace_back(parser.ColumnParser("Region").GetUint64(),
                    TString{parser.ColumnParser("Id").GetUtf8()});
            }
            return keys;
        };

        const TString builtinArgs = R"sql(FullTextScore(Text, "cats"), Knn::CosineDistance(Embedding, $target))sql";
        const TString lambdaArgs = builtinArgs + R"sql(,
            ($ranks) -> {
                RETURN 1.0 / (60 + COALESCE($ranks[0], 100000))
                     + 1.0 / (60 + COALESCE($ranks[1], 100000));
            } AS RankLambda)sql";

        const std::set<TKey> allKeys{
            {1u, TString("a")}, {1u, TString("b")},
            {2u, TString("a")}, {2u, TString("b")},
        };
        const std::set<TKey> leadingKeys{{1u, TString("a")}, {2u, TString("a")}};

        for (const auto& args : {builtinArgs, lambdaArgs}) {
            const auto keys = run(args);
            UNIT_ASSERT_VALUES_EQUAL(keys.size(), 4u);
            UNIT_ASSERT_C((std::set<TKey>(keys.begin(), keys.end()) == allKeys),
                "a composite-key hybrid query must return the union of both branches");
            UNIT_ASSERT_C((std::set<TKey>{keys[0], keys[1]} == leadingKeys),
                "fulltext-relevant documents must lead the fused order");
        }
    }
}

} // namespace NKikimr::NKqp
