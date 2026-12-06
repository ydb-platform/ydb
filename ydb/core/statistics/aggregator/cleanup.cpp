#include "aggregator_impl.h"

#include <ydb/core/tx/schemeshard/schemeshard.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::STATISTICS

namespace NKikimr::NStat {

    void TStatisticsAggregator::ScheduleCleanupTick() {
        if (!CleanupTickScheduled && EnableColumnStatistics && IsStatisticsTableCreated) {
            CleanupTickScheduled = true;
            Schedule(TDuration::Minutes(5), new TEvPrivate::TEvCleanupTick);
        }
    }

    void TStatisticsAggregator::Handle(TEvPrivate::TEvCleanupTick::TPtr&) {
        CleanupTickScheduled = false;
        ScheduleCleanupTick();
        if (!CleanupTickScheduled || CleanupPass) {
            return;
        }
        auto& pass = CleanupPass.emplace();
        for (const auto& [path, table] : CleanupTables) {
            pass.Sources[table.SchemeShard].push_back(path);
        }
        std::erase_if(CleanupSources, [&](const auto& entry) { return !pass.Sources.contains(entry.first); });
        pass.DiscoverPaths = NextCleanupDiscovery <= TActivationContext::Now();
        ContinueCleanup();
    }

    void TStatisticsAggregator::QueueCleanup(TPathId path, ui64 schemeShard) {
        auto it = CleanupTables.find(path);
        if (it == CleanupTables.end()) {
            return;
        }
        if (!schemeShard) {
            it->second.Pending = true;
        } else if (it->second.SchemeShard != schemeShard) {
            it->second = TCleanupTable{.SchemeShard = schemeShard};
            if (CleanupPass && CleanupPass->Path == path) {
                // Replies from the previous manager no longer match the current query actor.
                ContinueCleanup();
            }
        }
    }

    bool TStatisticsAggregator::IsReservedForCleanup(TPathId path) const {
        return (CleanupPass && CleanupPass->Path == path) || CleanupWaiting.contains(path);
    }

    void TStatisticsAggregator::ResumeCleanupAfterTraversal(TPathId path) {
        if (!CleanupWaiting.contains(path)) {
            return;
        }
        if (CleanupPass) {
            CleanupPass->Paths.push_back(path);
        } else {
            CleanupPass.emplace().Paths.push_back(path);
            ContinueCleanup();
        }
    }

    void TStatisticsAggregator::ContinueCleanup() {
        auto& pass = *CleanupPass;
        pass.Path = {};
        while (!pass.Paths.empty()) {
            const auto path = pass.Paths.back();
            pass.Paths.pop_back();
            const auto table = CleanupTables.find(path);
            if (table == CleanupTables.end() || !table->second.Pending) {
                continue; // Already handled after a traversal finished.
            }
            if (ActiveTraversals.contains(path)) {
                CleanupWaiting.insert(path);
                continue;
            }
            CleanupWaiting.erase(path);
            pass.Path = path;
            pass.Schema.reset();
            pass.After.reset();
            pass.Query = Register(CreateStatisticsCleanupDescribe(SelfId(), table->second.SchemeShard, path,
                                                                  CleanupSources[table->second.SchemeShard].Deleted));
            return;
        }
        if (!pass.Sources.empty()) {
            const auto source = pass.Sources.begin()->first;
            pass.Query = Register(CreateStatisticsCleanupDescribe(SelfId(), source, TPathId(source, NSchemeShard::RootPathId),
                                                                  CleanupSources[source].Deleted));
            return;
        }
        if (pass.DiscoverPaths) {
            pass.DiscoverPaths = false;
            pass.Query = Register(CreateDiscoverStatisticsPathsQuery(SelfId(), Database, DiscoveryUpperBound));
            return;
        }
        CleanupPass.reset();
    }

    void TStatisticsAggregator::Handle(TEvStatisticsCleanupDescribeResult::TPtr& ev) {
        if (!CleanupPass || CleanupPass->Query != ev->Sender) {
            return;
        }
        auto& pass = *CleanupPass;
        auto& result = *ev->Get();
        for (ui64 id : result.DeletedSchemeShards) {
            CleanupSources[id].Deleted = true;
        }
        if (!pass.Path) {
            auto source = pass.Sources.extract(pass.Sources.begin());
            if (result.Status != ECleanupDescribeStatus::Root) {
                ContinueCleanup();
                return;
            }
            auto& previous = CleanupSources[source.key()].Version;
            const bool changed = !result.DatabaseSchemaVersion || previous != result.DatabaseSchemaVersion;
            previous = result.DatabaseSchemaVersion;
            for (const auto path : source.mapped()) {
                const auto it = CleanupTables.find(path);
                if (it != CleanupTables.end() && (it->second.Pending || changed)) {
                    it->second.Pending = true;
                    pass.Paths.push_back(path);
                }
            }
            ContinueCleanup();
            return;
        }
        if (result.Status == ECleanupDescribeStatus::NotFound) {
            pass.Query = Register(CreateDeleteStatisticsQuery(SelfId(), Database, pass.Path, AllocateTraversalAttempt()));
            return;
        }
        if (result.Status == ECleanupDescribeStatus::Table) {
            auto& table = CleanupTables.at(pass.Path);
            if (table.SchemeShard == result.SchemeShardId && table.TableVersion && table.SchemaVersion &&
                table.TableVersion == result.Schema.TableVersion && table.SchemaVersion == result.Schema.SchemaVersion) {
                table.Pending = false;
            } else {
                table.SchemeShard = result.SchemeShardId;
                table.TableVersion = 0;
                pass.Schema = std::move(result.Schema);
                pass.MoreKeys = true;
                // Publish the fence before listing keys. A cancelled save can still be in flight.
                pass.Attempt = AllocateTraversalAttempt();
                pass.Query = Register(CreateDeleteStatisticsQuery(SelfId(), Database, pass.Path, pass.Attempt, {}));
                return;
            }
        }
        ContinueCleanup();
    }

    void TStatisticsAggregator::ContinueCleanupTable() {
        auto& pass = *CleanupPass;
        if (!pass.Schema) {
            CleanupTables.erase(pass.Path);
        } else if (pass.MoreKeys) {
            pass.Query = Register(CreateReadStatisticsKeysQuery(SelfId(), Database, pass.Path, pass.After));
            return;
        } else {
            auto& table = CleanupTables.at(pass.Path);
            table.TableVersion = pass.Schema->TableVersion;
            table.SchemaVersion = pass.Schema->SchemaVersion;
            table.Pending = false;
        }
        ContinueCleanup();
    }

    void TStatisticsAggregator::HandleCleanupDelete(TEvStatistics::TEvDeleteStatisticsQueryResponse::TPtr& ev) {
        if (!ev->Get()->Success) {
            YDB_LOG_WARN("Statistics cleanup delete failed", {"path", CleanupPass->Path}, {"issues", ev->Get()->Issues.ToOneLineString()});
            ContinueCleanup();
            return;
        }
        ContinueCleanupTable();
    }

    void TStatisticsAggregator::Handle(TEvReadStatisticsKeysResponse::TPtr& ev) {
        if (!CleanupPass || CleanupPass->Query != ev->Sender) {
            return;
        }
        auto& pass = *CleanupPass;
        auto& page = *ev->Get();
        if (page.Status != Ydb::StatusIds::SUCCESS) {
            YDB_LOG_WARN("Statistics cleanup key scan failed", {"path", pass.Path}, {"issues", page.Issues.ToOneLineString()});
            ContinueCleanup();
            return;
        }
        if (!pass.Path) {
            for (const auto path : page.Paths) {
                if (!path) {
                    continue;
                }
                const auto it = ScheduleTraversals.find(path);
                const auto schemeShard = it == ScheduleTraversals.end() ? path.OwnerId : it->second.SchemeShardId;
                auto& table = CleanupTables.try_emplace(path, TCleanupTable{.SchemeShard = schemeShard}).first->second;
                // A legacy writer can restore obsolete keys without changing the table schema.
                table.TableVersion = 0;
                table.Pending = true;
                pass.Sources[table.SchemeShard].push_back(path);
            }
            DiscoveryUpperBound = page.NextUpperBound;
            pass.DiscoverPaths = DiscoveryUpperBound.has_value() && !NextCleanupDiscovery;
            if (!pass.DiscoverPaths) {
                // After startup, revisit one descending page per hour for late writes.
                NextCleanupDiscovery = TActivationContext::Now() + TDuration::Hours(1);
            }
            ContinueCleanup();
            return;
        }
        pass.MoreKeys = !page.End;
        if (pass.MoreKeys) {
            pass.After = page.Keys.back();
        }
        std::erase_if(page.Keys, [&](const TStatisticsKey& key) {
            return !pass.Schema->IsObsolete(key.StatType, key.ColumnTags);
        });
        if (!page.Keys.empty()) {
            pass.Query = Register(CreateDeleteStatisticsQuery(SelfId(), Database, pass.Path, pass.Attempt, std::move(page.Keys)));
            return;
        }
        ContinueCleanupTable();
    }

} // namespace NKikimr::NStat
