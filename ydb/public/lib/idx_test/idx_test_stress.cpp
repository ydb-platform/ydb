#include "idx_test_stress_generator.h"
#include "idx_test_common.h"

#include <ydb/public/lib/yson_value/ydb_yson_value.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>

#include <util/generic/algorithm.h>
#include <util/generic/map.h>
#include <util/generic/yexception.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/system/fs.h>

#include <atomic>
#include <condition_variable>
#include <future>
#include <mutex>

namespace NIdxTest {
namespace {

using namespace NYdb;

bool IsKeyConflict(const TStatus& status) {
    // Other failures (including buffer exhaustion) can have the same status and issue code.
    if (status.GetStatus() != EStatus::PRECONDITION_FAILED) {
        return false;
    }
    const auto issues = status.GetIssues().ToString();
    return issues.find("Duplicated keys found.") != TString::npos
        || issues.find("Conflict with existing key.") != TString::npos;
}

TString DescribeTransaction(ui64 seed, const NStress::TTransaction& tx, size_t executed, const TStatus* status = nullptr) {
    TStringBuilder out;
    out << "Transaction seed " << seed;
    if (status) {
        out << ", " << status->GetStatus();
    }
    out << "\n";
    for (size_t i = 0; i < executed; ++i) {
        out << tx[i].Sql << "\n";
        for (const auto& [name, value] : tx[i].Params.GetValues()) {
            out << name << " = " << FormatValueYson(value) << "\n";
        }
    }
    return out;
}

std::shared_ptr<const NStress::TGenerator> MakeGenerator(const TString& table, NTable::TTableClient& tables,
        const TStressSettings& settings, const std::string& builtIndex = {}) {
    // Ordinary DescribeTable hides DEFAULT and GENERATED expressions. The
    // replication request type makes this read fail on either kind of expression
    // without imposing the dump request's restrictions on data tiering.
    auto description = DescribeTable(table, tables, NTable::TDescribeTableSettings().RequestType("replication"));
    Y_ENSURE(description, "No description for " << table);
    if (!builtIndex.empty()) {
        Y_ENSURE(AnyOf(description->GetIndexDescriptions(), [&](const auto& index) {
            return index.GetIndexName() == builtIndex;
        }), "Missing index after successful build: " << builtIndex);
    }
    return std::make_shared<NStress::TGenerator>(table, *description, settings);
}

class TStressRunner {
public:
    TStressRunner(TDriver& driver, const TString& table, const TStressSettings& settings)
        : Table(table)
        , Settings(settings)
        , Tables(driver)
        , Queries(driver, NQuery::TClientSettings().SessionPoolSettings(
            NQuery::TSessionPoolSettings().MaxActiveSessions(Max<ui32>(settings.Workers, 10))))
        , Generator(MakeGenerator(Table, Tables, Settings))
        , RemainingBuilds(ui64(settings.OnlineIndexes) + settings.OnlineUniqueIndexes)
    {
        Y_ENSURE(Settings.Workers && Settings.Transactions, "Expected positive worker and transaction counts");
        Y_ENSURE(!Settings.RequireIndex || Generator->IndexCount() || RemainingBuilds,
            "No synchronous secondary indexes on " << Table << " and no online index builds requested");
        Stats["initial_sync_indexes"] = Generator->IndexCount();
        // A stop during startup can produce a valid report without a single attempt.
        for (const auto* name : {"committed", "aborted", "key_conflicts", "dml", "successful_dml",
                                 "built_indexes", "rejected_unique_builds", "index_build_attempts",
                                 "unique_reuse_transactions", "committed_unique_reuse", "serial_duplicates_transactions",
                                 "committed_serial_duplicates", "serial_duplicates_returning",
                                 "requested_duplicate_pk", "requested_duplicate_index", "requested_duplicate_row",
                                 "forced_duplicate_pk", "forced_duplicate_index", "forced_duplicate_row"}) {
            Stats[name] = 0;
        }
        if (Settings.LogPath) {
            Log = std::make_unique<TOFStream>(Settings.LogPath);
        }
    }

    NJson::TJsonValue Run() {
        Cerr << "idx_test stress seed " << Settings.Seed << Endl;
        TVector<std::future<void>> workers;
        try {
            workers.reserve(Min(Settings.Workers, Settings.Transactions));
            for (ui32 i = 0; i < Min(Settings.Workers, Settings.Transactions); ++i) {
                workers.push_back(std::async(std::launch::async, [this] {
                    try {
                        Worker();
                    } catch (...) {
                        Stop();
                        throw;
                    }
                }));
            }
            BuildIndexes();
        } catch (...) {
            Stop();
            throw;
        }
        for (auto& worker : workers) {
            worker.get();
        }
        if (Log) {
            Log->Finish();
        }
        NJson::TJsonValue report(NJson::JSON_MAP);
        report["seed"] = Settings.Seed;
        const bool incomplete = Completed < Settings.Transactions || RemainingBuilds != 0;
        Y_ENSURE(Completed == Started && (!incomplete || Stopped), "Unexpected incomplete stress workload");
        Stats["stopped_early"] = incomplete;
        for (const auto& [name, count] : Stats) {
            report[name] = count;
        }
        return report;
    }

private:
    void Stop() {
        std::lock_guard guard(Mutex);
        Stopped = true;
        Progress.notify_all();
    }

    // Check under Mutex at dispatch boundaries only. In particular, never
    // interrupt a transaction or leave the builder waiting for a skipped one.
    bool StopRequestedLocked() {
        if (!Stopped && Settings.StopFile && NFs::Exists(Settings.StopFile)) {
            Stopped = true;
            Progress.notify_all();
        }
        return Stopped;
    }

    struct TAttempt {
        size_t Executed = 0;
        size_t Succeeded = 0;
        size_t DuringBuild = 0;
        bool ReusedPk = false;
        TString UnknownCommitReason;
    };

    TStatus Execute(NQuery::TSession& session, const NStress::TTransaction& tx, TAttempt& attempt) {
        auto begin = session.BeginTransaction(NQuery::TTxSettings::SerializableRW()).ExtractValueSync();
        if (!begin.IsSuccess()) {
            return begin;
        }
        auto transaction = begin.GetTransaction();
        for (const auto& statement : tx) {
            ++attempt.Executed;
            attempt.ReusedPk |= statement.Coverage.ReusedPkRows != 0;
            attempt.DuringBuild += Building.load();
            auto result = session.ExecuteQuery(statement.Sql, NQuery::TTxControl::Tx(transaction),
                statement.Params).ExtractValueSync();
            if (!result.IsSuccess()) {
                if (transaction.IsActive()) {
                    transaction.Rollback().GetValueSync();
                }
                return result;
            }
            ++attempt.Succeeded;
        }
        auto commit = transaction.Commit().ExtractValueSync();
        if (commit.GetStatus() == EStatus::CLIENT_RESOURCE_EXHAUSTED) {
            // gRPC can reject the request or fail to deliver the response. Only
            // a successful rollback of this same tx proves it did not commit.
            const auto rollback = transaction.Rollback().ExtractValueSync();
            if (!rollback.IsSuccess()) {
                attempt.UnknownCommitReason = TStringBuilder() << "Rollback failed: " << rollback;
            }
        } else if (commit.IsTransportError() || commit.GetStatus() == EStatus::UNDETERMINED) {
            attempt.UnknownCommitReason = "No definitive Commit response";
        }
        // Preserve the original status for attempt accounting and SDK backoff.
        return commit;
    }

    using TCounters = TMap<TString, ui64>;

    void RecordAttempt(ui64 seed, const NStress::TTransaction& tx, const TAttempt& attempt,
                       const TStatus& status, TCounters& stats) {
        if (Log) {
            const auto text = DescribeTransaction(seed, tx, attempt.Executed, &status);
            std::lock_guard guard(LogMutex);
            *Log << text;
        }
        // Count only the submitted prefix, including retries and a failing statement.
        // Input rows describe parameters, not the number of rows affected in the DB.
        ++stats["attempts"];
        stats["aborted_attempts"] += status.GetStatus() == EStatus::ABORTED;
        stats["dml"] += attempt.Executed;
        stats["successful_dml"] += attempt.Succeeded;
        stats["dml_started_during_build"] += attempt.DuringBuild;
        for (size_t i = 0; i < attempt.Executed; ++i) {
            const auto& statement = tx[i];
            ++stats[statement.Operation];
            ++stats[statement.Source];
            if (statement.RequestedDuplicates != "independent") {
                ++stats["requested_" + statement.RequestedDuplicates];
            }
            if (statement.Duplicates != "independent") {
                ++stats["forced_" + statement.Duplicates];
            } else {
                ++stats["independent"];
            }
            if (statement.Mutation) {
                ++stats[statement.Mutation];
            }
            stats["returning"] += statement.Returning;
            stats["successful_returning"] += statement.Returning && i < attempt.Succeeded;
            stats["serial_duplicates_returning"] += statement.Returning && statement.Scenario == "serial_duplicates";
            const auto& input = statement.Coverage;
            stats["input_rows"] += input.Rows;
            stats["related_queries"] += statement.Source != "random";
            // Only the first row is derived directly from a previous operation.
            stats["related_rows"] += statement.Source != "random";
            stats["reused_pk_rows"] += input.ReusedPkRows;
            stats["full_writes"] += input.FullWrite;
            stats["partial_writes"] += input.PartialWrite;
            stats["duplicate_pk"] += input.DuplicatePkRows != 0;
            stats["duplicate_index"] += input.DuplicateIndexRows != 0;
            stats["duplicate_row"] += input.DuplicateRows != 0;
            stats["duplicate_pk_rows"] += input.DuplicatePkRows;
            stats["duplicate_index_rows"] += input.DuplicateIndexRows;
            stats["duplicate_rows"] += input.DuplicateRows;
            stats["null_pk_cells"] += input.NullPk;
            stats["null_index_key_cells"] += input.NullIndexKey;
            stats["null_cover_cells"] += input.NullCover;
            stats["omitted_default_cells"] += input.OmittedDefault;
            stats["omitted_serial_cells"] += input.OmittedSerial;
            stats["omitted_serial_pk_cells"] += input.OmittedSerialPk;
        }
    }

    void Worker() {
        TCounters stats;
        while (true) {
            std::shared_ptr<const NStress::TGenerator> generator;
            ui64 seed;
            {
                std::unique_lock lock(Mutex);
                // Reserve work for the refreshed schema even if a slow build outlasts
                // the rest of the workload. Never block the first warm-up transaction.
                Progress.wait(lock, [&] {
                    return StopRequestedLocked() || Started == Settings.Transactions || !Started
                        || Started + RemainingBuilds < Settings.Transactions;
                });
                if (Stopped || Started == Settings.Transactions) {
                    for (const auto& [name, count] : stats) {
                        Stats[name] += count;
                    }
                    return;
                }
                seed = Settings.Seed + Started++;
                generator = Generator;
            }
            // Retry the entire interactive transaction with the same SQL and parameters.
            const auto tx = generator->Generate(seed);
            TAttempt attempt;
            bool reusedPk = false;
            auto status = Queries.RetryQuerySync([&](NQuery::TSession session) {
                attempt = {};
                auto result = Execute(session, tx, attempt);
                RecordAttempt(seed, tx, attempt, result, stats);
                reusedPk |= attempt.ReusedPk;
                // Never pass an ambiguous Commit outcome to the idempotent retry loop.
                if (attempt.UnknownCommitReason) {
                    ythrow yexception() << "Unknown Commit outcome, refusing to replay: " << attempt.UnknownCommitReason << "\n"
                        << DescribeTransaction(seed, tx, attempt.Executed, &result) << result.GetIssues().ToString();
                }
                return result;
            }, NQuery::TRetryOperationSettings().Idempotent(true));

            const bool aborted = status.GetStatus() == EStatus::ABORTED;
            if (!status.IsSuccess() && !aborted && !IsKeyConflict(status)) {
                ythrow yexception() << DescribeTransaction(seed, tx, attempt.Executed, &status) << status.GetIssues().ToString();
            }

            // Retries replay the same parameters. Count logical transactions once.
            if (const auto& scenario = tx.front().Scenario) {
                ++stats[scenario + "_transactions"];
                stats["committed_" + scenario] += status.IsSuccess();
            }
            stats["transactions_reusing_pk"] += reusedPk;
            stats["committed_reusing_pk"] += reusedPk && status.IsSuccess();
            ++stats[status.IsSuccess() ? "committed" : aborted ? "aborted" : "key_conflicts"];
            std::lock_guard guard(Mutex);
            ++Completed;
            if (RemainingBuilds) {
                Progress.notify_all();
            }
        }
    }

    void BuildIndexes() {
        const ui64 count = RemainingBuilds;
        TFastRng64 rng(Settings.Seed);
        // For short runs multiple builds may share the same warm-up transaction.
        const auto interval = (Settings.Transactions - 1) / (count + 1);
        for (ui64 i = 0; i < count; ++i) {
            std::unique_lock lock(Mutex);
            const auto threshold = 1 + (i + 1) * interval;
            Progress.wait(lock, [&] { return StopRequestedLocked() || Completed >= threshold; });
            if (Stopped) {
                return;
            }
            const bool unique = i >= Settings.OnlineIndexes;
            const auto index = Generator->MakeIndex(rng.GenRand(), unique);
            lock.unlock();

            Cerr << "Building " << index.GetIndexName() << " on " << Table << Endl;
            bool rejected = false;
            ui64 attempts = 0;
            auto status = Tables.RetryOperationSync([&](NTable::TSession session) {
                ++attempts;
                Building.store(true);
                auto result = session.AlterTable(Table, NTable::TAlterTableSettings().AppendAddIndexes(index)).ExtractValueSync();
                Building.store(false);
                // Table API maps a rejected build to ABORTED. Consume only a proven
                // uniqueness conflict here, before the SDK retries the whole DDL.
                if (unique && (result.GetStatus() == EStatus::ABORTED || result.GetStatus() == EStatus::PRECONDITION_FAILED)
                        && result.GetIssues().ToString().find("Duplicate key found:") != TString::npos) {
                    rejected = true;
                    return TStatus(EStatus::SUCCESS, {});
                }
                return result;
            });
            NStatusHelpers::ThrowOnError(status);
            if (rejected) {
                lock.lock();
                ++Stats["rejected_unique_builds"];
            } else {
                auto refreshed = MakeGenerator(Table, Tables, Settings, index.GetIndexName());
                lock.lock();
                Generator = std::move(refreshed);
                ++Stats["built_indexes"];
            }
            Stats["index_build_attempts"] += attempts;
            --RemainingBuilds;
            Progress.notify_all();
        }
    }

    const TString Table;
    const TStressSettings Settings;
    NTable::TTableClient Tables;
    NQuery::TQueryClient Queries;
    std::shared_ptr<const NStress::TGenerator> Generator;
    std::unique_ptr<TOFStream> Log;
    std::mutex LogMutex;
    std::atomic<bool> Building = false;
    std::mutex Mutex;
    std::condition_variable Progress;
    TCounters Stats;
    ui32 Started = 0;
    ui32 Completed = 0;
    ui64 RemainingBuilds;
    bool Stopped = false;
};

} // namespace

NJson::TJsonValue RunStress(TDriver& driver, const TString& table, const TStressSettings& settings) {
    return TStressRunner(driver, table, settings).Run();
}

void PrintStressQueries(TDriver& driver, const TString& table, const TStressSettings& settings, IOutputStream& out) {
    Y_ENSURE(settings.Transactions, "Expected a positive transaction count");
    NTable::TTableClient tables(driver);
    const auto generator = MakeGenerator(table, tables, settings);
    if (settings.OnlineIndexes || settings.OnlineUniqueIndexes) {
        out << "Printing DML for the current schema only. Online builds can change subsequent queries.\n";
    }
    // Match the worker's logical transaction seeds, independent of retries and scheduling.
    for (ui32 i = 0; i < settings.Transactions; ++i) {
        const auto seed = settings.Seed + i;
        const auto tx = generator->Generate(seed);
        out << DescribeTransaction(seed, tx, tx.size()) << "\n";
    }
}

} // namespace NIdxTest
