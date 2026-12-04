#include "service.h"
#include "table_writer.h"
#include "topic_reader.h"
#include "topic_reader_stats.h"
#include "transfer_writer_factory.h"
#include "worker.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/protos/counters_replication.pb.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/replication/common/transfer_writer_stats.h>
#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>

#include <library/cpp/openssl/crypto/sha.h>

#include <util/digest/multi.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/set.h>
#include <util/generic/map.h>
#include <util/generic/size_literals.h>

#include <util/string/hex.h>

#include <tuple>
#include <variant>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_SERVICE

namespace NKikimr::NReplication::NService {

class TSessionInfo {
    using TMetricsConfig = NKikimrProto::NMetricsConfig::TMetricsConfig;
    using TVersionTxId = NKikimrReplication::TEvTxIdResult::TVersionTxId;

    class TWorkerInfo {
        friend class TSessionInfo;

    public:
        const TActorId ActorId;
        TString CredentialInstanceId;
        const TMetricsConfig::EMetricsLevel MetricsLevel;
        TRowVersion Heartbeat = TRowVersion::Min();

        explicit TWorkerInfo(const TActorId& actorId, const NKikimrReplication::TReplicationLocationConfig& location, TMetricsConfig::EMetricsLevel metricsLevel,
            ui64 workerId, NMonitoring::TDynamicCounterPtr& countersRoot)
            : ActorId(actorId)
            , MetricsLevel(metricsLevel)
            , Location(location)
            , WorkerId(workerId)
        {
            StartTime = Now();
            EnsureCounters(countersRoot);
            if (HasCounters()) {
                WorkerCounters->Uptime->Set(0);
                WorkerCounters->Restarts->Add(1);
            }
        }

        operator TActorId() const {
            return ActorId;
        }

        bool HasCounters() const {
            return MetricsLevel == TMetricsConfig::LEVEL_DETAILED && !Location.GetPath().empty();
        }

        void EnsureCounters(NMonitoring::TDynamicCounterPtr& countersRoot) {
            if (!HasCounters()) {
                return;
            }

            auto subgroup = countersRoot->GetSubgroup("transfer_id", Location.GetPath())
                ->GetSubgroup("database_id", Location.GetYcResourceId())
                ->GetSubgroup("folder_id", Location.GetYcFolderId())
                ->GetSubgroup("cloud_id", Location.GetYcCloudId())
                ->GetSubgroup("monitoring_project_id", Location.GetMonitoringProjectId());

            WorkerCounters.ConstructInPlace(subgroup->GetSubgroup("counters", "transfer_detailed"), WorkerId);
            HostCounters.ConstructInPlace(subgroup->GetSubgroup("counters", "transfer_detailed"));
        }

        void ApplyStats(const TWorkerDetailedStats& stats) {
            if (!HasCounters()) {
                return;
            }

            if (stats.ReaderStats) {
                HostCounters->DecompressCpu->Add(stats.ReaderStats->DecompressCpu.MicroSeconds());
                WorkerCounters->DecompressCpu->Add(stats.ReaderStats->DecompressCpu.MicroSeconds());
                WorkerCounters->ReadTime->Add(stats.ReaderStats->ReadTime.MilliSeconds());
            }

            if (stats.WriterStats) {
                HostCounters->ProcessCpu->Add(stats.WriterStats->ProcessingCpu.MicroSeconds());
                WorkerCounters->ProcessCpu->Add(stats.WriterStats->ProcessingCpu.MicroSeconds());
                WorkerCounters->ProcessingTime->Add(stats.WriterStats->ProcessingTime.MilliSeconds());
                WorkerCounters->WriteTime->Add(stats.WriterStats->WriteDuration.MilliSeconds());
                WorkerCounters->WriteRows->Add(stats.WriterStats->WriteRows);
                WorkerCounters->WriteBytes->Add(stats.WriterStats->WriteBytes);
                WorkerCounters->WriteErrors->Add(stats.WriterStats->WriteErrors);
            }

            WorkerCounters->Uptime->Set((Now() - StartTime).MilliSeconds());
        }

    private:
        struct TWorkerCounters {
            NMonitoring::TDynamicCounterPtr WorkerCounters;
            NMonitoring::TDynamicCounters::TCounterPtr ReadTime;
            NMonitoring::TDynamicCounters::TCounterPtr ProcessingTime;
            NMonitoring::TDynamicCounters::TCounterPtr WriteTime;
            NMonitoring::TDynamicCounters::TCounterPtr DecompressCpu;
            NMonitoring::TDynamicCounters::TCounterPtr ProcessCpu;
            NMonitoring::TDynamicCounters::TCounterPtr WriteRows;
            NMonitoring::TDynamicCounters::TCounterPtr WriteBytes;
            NMonitoring::TDynamicCounters::TCounterPtr WriteErrors;
            NMonitoring::TDynamicCounters::TCounterPtr Uptime;
            NMonitoring::TDynamicCounters::TCounterPtr Restarts;

            TWorkerCounters(NMonitoring::TDynamicCounterPtr subgroup, ui64 workerId)
                : WorkerCounters(subgroup->GetSubgroup("host", "")->GetSubgroup("worker", ToString(workerId)))
                , ReadTime(WorkerCounters->GetExpiringNamedCounter("name", "transfer.read.duration_milliseconds", true))
                , ProcessingTime(WorkerCounters->GetExpiringNamedCounter("name", "transfer.processing.duration_milliseconds", true))
                , WriteTime(WorkerCounters->GetExpiringNamedCounter("name", "transfer.write.duration_milliseconds", true))
                , DecompressCpu(WorkerCounters->GetExpiringNamedCounter("name", "transfer.decompress.cpu_elapsed_microseconds", true))
                , ProcessCpu(WorkerCounters->GetExpiringNamedCounter("name", "transfer.process.cpu_elapsed_microseconds", true))
                , WriteRows(WorkerCounters->GetExpiringNamedCounter("name", "transfer.write_rows", true))
                , WriteBytes(WorkerCounters->GetExpiringNamedCounter("name", "transfer.write_bytes", true))
                , WriteErrors(WorkerCounters->GetNamedCounter("name", "transfer.write_errors", true))
                , Uptime(WorkerCounters->GetExpiringNamedCounter("name", "transfer.worker_uptime_milliseconds", false))
                , Restarts(WorkerCounters->GetNamedCounter("name", "transfer.worker_restarts", true))
            {
            }
        };

        struct THostCounters {
            NMonitoring::TDynamicCounterPtr HostCounters;
            NMonitoring::TDynamicCounters::TCounterPtr DecompressCpu;
            NMonitoring::TDynamicCounters::TCounterPtr ProcessCpu;

            THostCounters(NMonitoring::TDynamicCounterPtr subgroup)
                : HostCounters(subgroup)
                , DecompressCpu(HostCounters->GetExpiringNamedCounter("name", "transfer.decompress.cpu_elapsed_microseconds", true))
                , ProcessCpu(HostCounters->GetExpiringNamedCounter("name", "transfer.process.cpu_elapsed_microseconds", true))
            {
            }
        };

        TMaybe<TWorkerCounters> WorkerCounters;
        TMaybe<THostCounters> HostCounters;
        const NKikimrReplication::TReplicationLocationConfig Location;
        ui64 WorkerId;
        TInstant StartTime;
    };

public:
    explicit TSessionInfo(const TActorId& actorId, ui64 controllerTabletId)
        : ActorId(actorId)
        , Generation(0)
        , ControllerTabletId(controllerTabletId)
    {
    }

    operator TActorId() const {
        return ActorId;
    }

    ui64 GetGeneration() const {
        return Generation;
    }

    void Handle(IActorOps* ops, TEvService::TEvHandshake::TPtr& ev) {
        const ui64 generation = ev->Get()->Record.GetController().GetGeneration();
        Y_ABORT_UNLESS(Generation <= generation);

        ActorId = ev->Sender;
        Generation = generation;
        SupportsIndexMetadata = ev->Get()->Record.GetSupportsIndexMetadata();
        SupportsSourceOffsets = ev->Get()->Record.GetSupportsSourceOffsets();

        auto status = MakeHolder<TEvService::TEvStatus>();
        auto& record = status->Record;
        record.SetSupportsSourceOffsets(true);

        for (const auto& [id, _] : Workers) {
            id.Serialize(*record.AddWorkers());
        }

        ops->Send(ActorId, status.Release());

        // the previous controller (or session) might not have handled them
        for (const auto& [id, record] : DataEnded) {
            auto ev = MakeHolder<TEvService::TEvWorkerDataEnd>();
            ev->Record.CopyFrom(record);
            ops->Send(ActorId, ev.Release());
        }

        for (const auto& [id, versions] : PendingIndexTxIds) {
            if (HasWorker(id) && !versions.empty()) {
                auto request = MakeHolder<TEvService::TEvGetTxId>(versions);
                id.Serialize(*request->Record.MutableWorker());
                ops->Send(ActorId, request.Release());
            }
        }

        TVector<TRowVersion> versionsWithoutTxId;
        for (const auto& [version, _] : PendingTxId) {
            versionsWithoutTxId.push_back(version);
        }

        if (versionsWithoutTxId) {
            ops->Send(ActorId, new TEvService::TEvGetTxId(versionsWithoutTxId));
        }
    }

    void SetIndexBuildWorker(const TWorkerId& id) { IndexBuildWorkers.insert(id); }

    void Handle(const TActorContext& ctx, TEvService::TEvSourceOffsetReport::TPtr& ev) {
        if (!SupportsSourceOffsets) {
            return; // old controller: do not authorize further source commits
        }
        const auto id = GetWorkerId(ev->Sender);
        YDB_LOG_VERIFY_DEBUG(HasWorker(id),
            {"worker", id});
        auto& record = ev->Get()->Record;
        id.Serialize(*record.MutableWorker());
        ctx.Send(ev->Forward(ActorId));
    }

    void Handle(IActorOps* ops, TEvService::TEvIndexBuildProgress::TPtr& ev) {
        const auto id = GetWorkerId(ev->Sender);
        if (HasWorker(id) && IndexBuildWorkers.contains(id)) {
            id.Serialize(*ev->Get()->Record.MutableWorker());
            ops->Send(ActorId, ev->ReleaseBase().Release(), ev->Flags, ev->Cookie);
        }
    }

    bool HasWorker(const TWorkerId& id) const {
        return Workers.contains(id);
    }

    bool HasWorker(const TActorId& id) const {
        return ActorIdToWorkerId.contains(id);
    }

    TActorId GetWorkerActorId(const TWorkerId& id) const {
        auto it = Workers.find(id);
        Y_ABORT_UNLESS(it != Workers.end());
        return it->second;
    }

    TWorkerId GetWorkerId(const TActorId& id) const {
        auto it = ActorIdToWorkerId.find(id);
        Y_ABORT_UNLESS(it != ActorIdToWorkerId.end());
        return it->second;
    }

    TActorId RegisterWorker(IActorOps* ops, const TWorkerId& id, IActor* actor, ui32 poolId,
        const NKikimrReplication::TReplicationLocationConfig& replicationLocation, TMetricsConfig::EMetricsLevel metricsLevel, const TString& credentialInstanceId)
    {
        auto res = Workers.emplace(id, TWorkerInfo{
            ops->Register(actor, TMailboxType::HTSwap, poolId),
            replicationLocation, metricsLevel, id.WorkerId(), AppData()->Counters
        });

        auto& worker = res.first->second;
        worker.CredentialInstanceId = credentialInstanceId;
        if (metricsLevel == TMetricsConfig::LEVEL_DETAILED && !worker.Location.GetPath().empty()) {
            PendingStatsValues[id];
        }

        if (PendingStatsValues.size() == 1) {
            ops->Schedule(TDuration::Zero(), new TEvWorker::TEvStatsWakeup(ControllerTabletId, 0));
        }

        Y_ABORT_UNLESS(res.second);

        const auto actorId = worker.ActorId;
        ActorIdToWorkerId.emplace(actorId, id);

        SendWorkerStatus(ops, id, NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING);
        return actorId;
    }

    void StopWorker(IActorOps* ops, const TWorkerId& id) {
        auto it = Workers.find(id);
        Y_ABORT_UNLESS(it != Workers.end());

        ops->Send(it->second, new TEvents::TEvPoison());
        SendWorkerStatus(ops, id, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED);

        ActorIdToWorkerId.erase(it->second);
        PendingStatsValues.erase(id);
        if (PendingStatsValues.empty()) {
            ops->Schedule(TDuration::Zero(), new TEvWorker::TEvStatsWakeup(0, ControllerTabletId));
        }

        IndexBuildWorkers.erase(id);
        PendingIndexTxIds.erase(id);
        DataEnded.erase(id);
        RemoveWorkerHeartbeat(id);
        Workers.erase(it);
    }

    template <typename... Args>
    void StopWorker(IActorOps* ops, const TActorId& id, Args&&... args) {
        auto it = ActorIdToWorkerId.find(id);
        Y_ABORT_UNLESS(it != ActorIdToWorkerId.end());

        // actor already stopped
        SendWorkerStatus(ops, it->second, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED, std::forward<Args>(args)...);

        IndexBuildWorkers.erase(it->second);
        PendingIndexTxIds.erase(it->second);
        DataEnded.erase(it->second);
        RemoveWorkerHeartbeat(it->second);
        Workers.erase(it->second);

        PendingStatsValues.erase(it->second);
        if (PendingStatsValues.empty()) {
            ops->Schedule(TDuration::Zero(), new TEvWorker::TEvStatsWakeup(0, ControllerTabletId));
        }

        ActorIdToWorkerId.erase(it);
    }

    template <typename... Args>
    void SendWorkerStatus(IActorOps* ops, const TWorkerId& id, Args&&... args) {
        auto event = MakeHolder<TEvService::TEvWorkerStatus>(id, std::forward<Args>(args)...);
        if (const auto it = Workers.find(id); it != Workers.end()) {
            event->Record.SetCredentialInstanceId(it->second.CredentialInstanceId);
        }
        ops->Send(ActorId, event.Release());
    }

    void ApplyWorkerStats(const TWorkerId& id, const std::unique_ptr<TWorkerDetailedStats>& stats) {
        UpdateWorkerMetrics(id, *stats);
        auto& statsValues = PendingStatsValues[id];
        if (stats->ReaderStats) {
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::READ_TIME)] += stats->ReaderStats->ReadTime.MilliSeconds();
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::DECOMPRESS_ELAPSED_CPU)] += stats->ReaderStats->DecompressCpu.MicroSeconds();
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::READ_MESSAGES)] += stats->ReaderStats->Messages;
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::READ_BYTES)] += stats->ReaderStats->Bytes;

            if (stats->ReaderStats->Partition != -1) {
                statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::READ_PARTITION)] = stats->ReaderStats->Partition;
                statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::READ_OFFSET)] = stats->ReaderStats->Offset;
            }

            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::READ_ERRORS)] += stats->ReaderStats->Errors;
        }

        if (stats->WriterStats) {
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::WRITE_TIME)] += stats->WriterStats->WriteDuration.MilliSeconds();
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::WRITE_BYTES)] += stats->WriterStats->WriteBytes;
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::WRITE_ROWS)] += stats->WriterStats->WriteRows;
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::PROCESSING_ELAPSED_CPU)] += stats->WriterStats->ProcessingCpu.MicroSeconds();
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::PROCESSING_TIME)] += stats->WriterStats->ProcessingTime.MilliSeconds();
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::PROCESSING_ERRORS)] += stats->WriterStats->ProcessingErrors;
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::WRITE_ERRORS)] += stats->WriterStats->WriteErrors;
        }

        if (stats->CurrentOperation.has_value()) {
            statsValues[static_cast<ui64>(NKikimrReplication::TWorkerStats::WORK_OPERATION)] = static_cast<ui64>(*stats->CurrentOperation);
        }
    }

    void SendWorkersStats(IActorOps* ops) {
        for (auto& [id, values] : PendingStatsValues) {
            auto workerIter = Workers.find(id);
            if (workerIter.IsEnd()) {
                continue;
            }
            workerIter->second.ApplyStats({}); // Update timestamps;
            auto* ev = new TEvService::TEvWorkerStatus(id, workerIter->second.StartTime, std::move(values));
            ops->Send(ActorId, ev);
            values.clear();
        }
    }

    void SendWorkerDataEnd(IActorOps* ops, const TWorkerId& id, ui64 partitionId,
            const TVector<ui64>&& adjacentPartitionsIds, const TVector<ui64>&& childPartitionsIds)
    {
        auto ev = MakeHolder<TEvService::TEvWorkerDataEnd>();
        auto& record = ev->Record;

        id.Serialize(*record.MutableWorker());
        record.SetPartitionId(partitionId);
        for (auto id : adjacentPartitionsIds) {
            record.AddAdjacentPartitionsIds(id);
        }
        for (auto id : childPartitionsIds) {
            record.AddChildPartitionsIds(id);
        }

        DataEnded[id] = record;
        ops->Send(ActorId, ev.Release());
    }

    void UpdateWorkerMetrics(const TWorkerId& id, const TWorkerDetailedStats& stats) {
        auto it = Workers.find(id);
        Y_ABORT_UNLESS(it != Workers.end());
        if (it->second.MetricsLevel == TMetricsConfig::LEVEL_DETAILED && !it->second.Location.GetPath().empty()) {
            it->second.ApplyStats(stats);
        }
    }

    void Handle(IActorOps* ops, TEvService::TEvGetTxId::TPtr& ev) {
        const auto id = GetWorkerId(ev->Sender);
        if (IndexBuildWorkers.contains(id)) {
            id.Serialize(*ev->Get()->Record.MutableWorker());
            for (const auto& version : ev->Get()->Record.GetVersions()) {
                PendingIndexTxIds[id].insert(TRowVersion::FromProto(version));
            }
            ops->Send(ActorId, ev->ReleaseBase().Release(), ev->Flags, ev->Cookie);
            return;
        }

        TMap<TRowVersion, TVersionTxId> result;
        TVector<TRowVersion> versionsWithoutTxId;

        for (const auto& v : ev->Get()->Record.GetVersions()) {
            const auto version = TRowVersion::FromProto(v);
            if (auto it = TxIds.upper_bound(version);
                it != TxIds.end()
                && TRowVersion::FromProto(it->second.GetBegin()) <= version)
            {
                result[it->first] = it->second;
            } else {
                versionsWithoutTxId.push_back(version);
                PendingTxId[version].insert(ev->Sender);
            }
        }

        if (versionsWithoutTxId) {
            ops->Send(ActorId, new TEvService::TEvGetTxId(versionsWithoutTxId));
        }

        if (result) {
            SendTxIdResult(ops, ev->Sender, result);
        }
    }

    void Handle(IActorOps* ops, TEvService::TEvTxIdResult::TPtr& ev) {
        if (ev->Get()->Record.HasWorker()) {
            const auto id = TWorkerId::Parse(ev->Get()->Record.GetWorker());
            if (!HasWorker(id)) {
                return;
            }

            auto& pending = PendingIndexTxIds[id];
            for (const auto& assignment : ev->Get()->Record.GetVersionTxIds()) {
                const auto begin = TRowVersion::FromProto(assignment.GetBegin());
                const auto end = TRowVersion::FromProto(assignment.GetVersion());
                for (auto it = pending.lower_bound(begin); it != pending.end() && *it < end;) {
                    it = pending.erase(it);
                }
            }
            ops->Send(GetWorkerActorId(id), ev->ReleaseBase().Release(), ev->Flags, ev->Cookie);
            return;
        }

        THashMap<TActorId, TMap<TRowVersion, TVersionTxId>> results;

        for (const auto& kv : ev->Get()->Record.GetVersionTxIds()) {
            const auto begin = TRowVersion::FromProto(kv.GetBegin());
            const auto version = TRowVersion::FromProto(kv.GetVersion());
            TxIds.emplace(version, kv);

            for (auto it = PendingTxId.lower_bound(begin); it != PendingTxId.end();) {
                if (it->first >= version) {
                    break;
                }

                for (const auto& actorId : it->second) {
                    results[actorId].emplace(version, kv);
                }

                PendingTxId.erase(it++);
            }
        }

        for (const auto& [actorId, result] : results) {
            SendTxIdResult(ops, actorId, result);
        }
    }

    void Handle(IActorOps* ops, TEvService::TEvHeartbeat::TPtr& ev) {
        const auto id = GetWorkerId(ev->Sender);
        if (!Workers.contains(id)) {
            return;
        }

        auto& worker = Workers.at(id);
        auto& record = ev->Get()->Record;
        const auto version = TRowVersion::FromProto(record.GetVersion());

        if (const auto& prevVersion = worker.Heartbeat) {
            if (version <= prevVersion) {
                return;
            }

            auto it = WorkersByHeartbeat.find(prevVersion);
            if (it != WorkersByHeartbeat.end()) {
                it->second.erase(id);
                if (it->second.empty()) {
                    WorkersByHeartbeat.erase(it);
                }
            }
        }

        worker.Heartbeat = version;
        WorkersWithHeartbeat.insert(id);
        WorkersByHeartbeat[version].insert(id);

        if (Workers.size() - IndexBuildWorkers.size() == WorkersWithHeartbeat.size()) {
            while (!TxIds.empty() && WorkersByHeartbeat.begin()->first < TxIds.begin()->first) {
                TxIds.erase(TxIds.begin());
            }
        }

        id.Serialize(*record.MutableWorker());
        ops->Send(ActorId, ev->ReleaseBase().Release(), ev->Flags, ev->Cookie);
    }

    void Handle(IActorOps* ops, TEvService::TEvSchemaChangeReport::TPtr& ev) {
        const auto id = GetWorkerId(ev->Sender);
        if (!Workers.contains(id)) {
            return;
        }

        id.Serialize(*ev->Get()->Record.MutableWorker());
        if (!SupportsIndexMetadata) {
            ev->Get()->Record.MutableSchema()->ClearIndexes();
        }

        ops->Send(ActorId, ev->ReleaseBase().Release(), ev->Flags, ev->Cookie);
    }

    void Shutdown(IActorOps* ops) const {
        for (const auto& [_, actorId] : Workers) {
            ops->Send(actorId, new TEvents::TEvPoison());
        }
    }

private:
    void RemoveWorkerHeartbeat(const TWorkerId& id) {
        const auto version = Workers.at(id).Heartbeat;
        WorkersWithHeartbeat.erase(id);
        const auto it = WorkersByHeartbeat.find(version);
        if (it != WorkersByHeartbeat.end()) {
            it->second.erase(id);
            if (it->second.empty()) {
                WorkersByHeartbeat.erase(it);
            }
        }
    }

    static void SendTxIdResult(
        IActorOps* ops,
        const TActorId& recipient,
        const TMap<TRowVersion, TVersionTxId>& result)
    {
        auto ev = MakeHolder<TEvService::TEvTxIdResult>();

        for (const auto& [_, item] : result) {
            ev->Record.AddVersionTxIds()->CopyFrom(item);
        }

        ops->Send(recipient, ev.Release());
    }

private:
    TActorId ActorId;
    ui64 Generation;
    bool SupportsIndexMetadata = false;
    bool SupportsSourceOffsets = false;
    const ui64 ControllerTabletId;
    THashMap<TWorkerId, TWorkerInfo> Workers;
    THashMap<TActorId, TWorkerId> ActorIdToWorkerId;
    THashMap<TWorkerId, TMap<ui64, i64>> PendingStatsValues;

    THashSet<TWorkerId> IndexBuildWorkers;
    THashMap<TWorkerId, TSet<TRowVersion>> PendingIndexTxIds;
    THashMap<TWorkerId, NKikimrReplication::TEvWorkerDataEnd> DataEnded;
    TMap<TRowVersion, TVersionTxId> TxIds;
    TMap<TRowVersion, THashSet<TActorId>> PendingTxId;
    THashSet<TWorkerId> WorkersWithHeartbeat;
    TMap<TRowVersion, THashSet<TWorkerId>> WorkersByHeartbeat;

}; // TSessionInfo

struct TStaticCredentialsKey {
    TString User;
    TString PasswordFingerprint;

    bool operator==(const TStaticCredentialsKey&) const = default;

    size_t Hash() const {
        return MultiHash(User, PasswordFingerprint);
    }
};

struct TOAuthCredentialsKey {
    TString TokenFingerprint;

    bool operator==(const TOAuthCredentialsKey&) const = default;

    size_t Hash() const {
        return THash<TString>()(TokenFingerprint);
    }
};

struct TIamCredentialsKey {
    TString ServiceAccountId;
    TString ResourceId;

    bool operator==(const TIamCredentialsKey&) const = default;

    size_t Hash() const {
        return MultiHash(ServiceAccountId, ResourceId);
    }
};

using TCredentialsKey = std::variant<TStaticCredentialsKey, TOAuthCredentialsKey, TIamCredentialsKey>;

struct TConnectionParams: std::tuple<TString, TString, bool, TString, TCredentialsKey, TString> {
    explicit TConnectionParams(
            const TString& endpoint,
            const TString& database,
            bool ssl,
            const TString& caCert,
            TCredentialsKey credentials, const TString& credentialInstanceId)
        : std::tuple<TString, TString, bool, TString, TCredentialsKey, TString>(
            endpoint, database, ssl, caCert, std::move(credentials), credentialInstanceId)
    {
    }

    const TString& Endpoint() const {
        return std::get<0>(*this);
    }

    const TString& Database() const {
        return std::get<1>(*this);
    }

    bool EnableSsl() const {
        return std::get<2>(*this);
    }

    const TString& CaCert() const {
        return std::get<3>(*this);
    }

    size_t Hash() const {
        const auto& credentials = std::get<4>(*this);
        return MultiHash(Endpoint(), Database(), EnableSsl(), CaCert(), std::get<5>(*this), credentials.index(),
            std::visit([](const auto& key) { return key.Hash(); }, credentials));
    }

    static TString FingerprintCredential(const TString& credential) {
        const auto digest = NOpenSsl::NSha256::Calc(credential.data(), credential.size());
        return HexEncode(digest.data(), digest.size());
    }

    static TConnectionParams FromProto(const NKikimrReplication::TConnectionParams& params) {
        const auto& endpoint = params.GetEndpoint();
        const auto& database = params.GetDatabase();
        const bool ssl = params.GetEnableSsl();
        const auto& caCert = params.GetCaCert();

        switch (params.GetCredentialsCase()) {
        case NKikimrReplication::TConnectionParams::kStaticCredentials:
            return TConnectionParams(endpoint, database, ssl, caCert, TStaticCredentialsKey{
                params.GetStaticCredentials().GetUser(), FingerprintCredential(params.GetStaticCredentials().GetPassword())}, params.GetCredentialInstanceId());
        case NKikimrReplication::TConnectionParams::kOAuthToken:
            return TConnectionParams(endpoint, database, ssl, caCert, TOAuthCredentialsKey{
                FingerprintCredential(params.GetOAuthToken().GetToken())}, params.GetCredentialInstanceId());
        case NKikimrReplication::TConnectionParams::kIamCredentials:
            return TConnectionParams(endpoint, database, ssl, caCert, TIamCredentialsKey{
                params.GetIamCredentials().GetServiceAccountId(), params.GetIamCredentials().GetResourceId()}, params.GetCredentialInstanceId());
        default:
            Y_ABORT("Unexpected credentials");
        }
    }

}; // TConnectionParams

} // NKikimr::NReplication::NService

template <>
struct THash<NKikimr::NReplication::NService::TConnectionParams> {
    size_t operator()(const NKikimr::NReplication::NService::TConnectionParams& params) const {
        return params.Hash();
    }
};

namespace NKikimr::NReplication {

namespace NService {

class TReplicationService: public TActorBootstrapped<TReplicationService> {

    NActors::NStructuredLog::TStructuredMessage GetLogPrefix() const {
        return YDB_LOG_CREATE_MESSAGE(
            {"actorClassName", "TReplicationService"},
            {"actorActivityType", ActorActivityType()},
            {"selfId", SelfId()});
    }

    void RunBoardPublisher() {
        const auto& tenant = AppData()->TenantName;

        auto* domainInfo = AppData()->DomainsInfo->GetDomainByName(ExtractDomain(tenant));
        if (!domainInfo) {
            return PassAway();
        }

        const auto boardPath = MakeDiscoveryPath(tenant);
        BoardPublisher = Register(CreateBoardPublishActor(boardPath, TString(), SelfId(), 0, true));
    }

    void Handle(TEvService::TEvHandshake::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& record = ev->Get()->Record;
        const auto& controller = record.GetController();

        auto it = Sessions.find(controller.GetTabletId());
        if (it == Sessions.end()) {
            it = Sessions.emplace(controller.GetTabletId(), TSessionInfo{ev->Sender, controller.GetTabletId()}).first;
        }

        auto& session = it->second;

        if (session.GetGeneration() > controller.GetGeneration()) {
            YDB_LOG_WARN("Ignore stale controller",
                {"controller", controller.GetTabletId()},
                {"generation", controller.GetGeneration()});
            return;
        }

        session.Handle(this, ev);
    }

    void CleanupYdbProxies() {
        for (;;) {
            co_await NActors::AsyncSleepFor(TDuration::Seconds(30));
            if (CurrentStateFunc() != &TThis::StateWork) {
                co_return;
            }

            for (auto it = YdbProxies.begin(); it != YdbProxies.end();) {
                // A reader can outlive its worker and release the last external
                // reference between service events. Only the cache can hand a
                // remote proxy to a new factory once it owns the sole reference.
                if (std::holds_alternative<TConnectionParams>(it->first) && it->second.use_count() == 1) {
                    Send(*it->second, new TEvents::TEvPoison());
                    YdbProxies.erase(it++);
                } else {
                    ++it;
                }
            }
        }
    }

    template <typename... Args>
    std::shared_ptr<const TActorId> GetOrCreateYdbProxy(const TString& database, TConnectionParams&& params, Args&&... args) {
        auto key = params.Endpoint().empty() ? TYdbProxyKey{database} : TYdbProxyKey{params};
        auto it = YdbProxies.find(key);
        if (it == YdbProxies.end()) {
            auto* actor = params.Endpoint().empty()
                ? CreateLocalYdbProxy(database)
                : CreateYdbProxy(params.Endpoint(), params.Database(), params.EnableSsl(), params.CaCert(), std::forward<Args>(args)...);
            auto ydbProxy = std::make_shared<const TActorId>(Register(actor));
            auto res = YdbProxies.emplace(std::move(key), std::move(ydbProxy));
            Y_ABORT_UNLESS(res.second);
            it = res.first;
        }

        return it->second;
    }

    std::function<IActor*(void)> ReaderFn(const TString& database, const NKikimrReplication::TRemoteTopicReaderSettings& settings,
        bool autoCommit, bool reportStats, bool failOnDataLoss
    ) {
        std::shared_ptr<const TActorId> ydbProxy;
        auto authFailurePolicy = EAuthFailurePolicy::SourceRejectionOnly;
        const auto& params = settings.GetConnectionParams();
        switch (params.GetCredentialsCase()) {
        case NKikimrReplication::TConnectionParams::kStaticCredentials:
            ydbProxy = GetOrCreateYdbProxy(database, TConnectionParams::FromProto(params), params.GetStaticCredentials());
            if (!params.GetEndpoint().empty()) {
                authFailurePolicy = EAuthFailurePolicy::StaticLoginInitialization;
            }
            break;
        case NKikimrReplication::TConnectionParams::kOAuthToken:
            ydbProxy = GetOrCreateYdbProxy(database, TConnectionParams::FromProto(params), params.GetOAuthToken().GetToken());
            break;
        case NKikimrReplication::TConnectionParams::kIamCredentials:
            ydbProxy = GetOrCreateYdbProxy(database, TConnectionParams::FromProto(params), params.GetIamCredentials());
            break;
        default:
            Y_ABORT("Unexpected credentials");
        }

        auto topicReaderSettings = TEvYdbProxy::TTopicReaderSettings()
            .MaxMemoryUsageBytes(1_MB)
            .ConsumerName(settings.GetConsumerName())
            .RetryOnSchemeError(settings.GetRetryOnSchemeError())
            .AutoCommit(autoCommit)
            .ReportStats(reportStats)
            .FailOnDataLoss(failOnDataLoss)
            .CheckStatusForDataLoss(failOnDataLoss && AppData()->ReplicationConfig.GetEnableStatusBasedDataLossDetection())
            .AppendTopics(NYdb::NTopic::TTopicReadSettings()
                .Path(settings.GetTopicPath())
                .AppendPartitionIds(settings.GetTopicPartitionId())
            );

        if (AppData()->FeatureFlags.GetTransferInternalDataDecompression()) {
            topicReaderSettings.Decompress(false);
        }

        return [ydbProxy, settings = std::move(topicReaderSettings), authFailurePolicy]() {
            return CreateRemoteTopicReader(ydbProxy, settings, authFailurePolicy);
        };
    }

    static std::function<IActor*(void)> WriterFn(
            const TString& database,
            const NKikimrReplication::TLocalTableWriterSettings& writerSettings,
            const NKikimrReplication::TConsistencySettings& consistencySettings)
    {
        const auto mode = consistencySettings.HasGlobal()
            ? EWriteMode::Consistent
            : EWriteMode::Simple;
        return [database, writerSettings, mode]() {
            return CreateLocalTableWriter(database, TPathId::FromProto(writerSettings.GetPathId()), mode, &writerSettings);
        };
    }

    std::function<IActor*(void)> TransferWriterFn(
            const TString& database,
            const NKikimrReplication::TTransferWriterSettings& writerSettings,
            const ITransferWriterFactory* transferWriterFactory)
    {
        if (!CompilationService) {
            CompilationService = Register(transferWriterFactory->CreateCompilationService());
        }

        return [
            tablePathId = TPathId::FromProto(writerSettings.GetPathId()),
            transformLambda = writerSettings.GetTransformLambda(),
            compilationService = *CompilationService,
            batchingSettings = writerSettings.GetBatching(),
            transferWriterFactory = transferWriterFactory,
            runAsUser = writerSettings.GetRunAsUser(),
            directoryPath = writerSettings.GetDirectoryPath(),
            database = database
        ]() {
            return transferWriterFactory->Create({transformLambda, tablePathId, compilationService, batchingSettings, runAsUser, directoryPath, database});
        };
    }

    void Handle(TEvService::TEvRunWorker::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& record = ev->Get()->Record;
        const auto& controller = record.GetController();
        const auto& id = TWorkerId::Parse(record.GetWorker());

        auto it = Sessions.find(controller.GetTabletId());
        if (it == Sessions.end()) {
            YDB_LOG_WARN("Cannot run worker",
                {"controller", controller.GetTabletId()},
                {"worker", id},
                {"reason", R"("unknown session")"});
            return;
        }

        auto& session = it->second;
        if (session.GetGeneration() != controller.GetGeneration()) {
            YDB_LOG_WARN("Cannot run worker",
                {"controller", controller.GetTabletId()},
                {"generation", controller.GetGeneration()},
                {"worker", id},
                {"reason", R"("generation mismatch")"});
            return;
        }

        if (record.GetCommand().GetLocalTableWriter().GetIndexBuild()) {
            session.SetIndexBuildWorker(id);
        }

        if (session.HasWorker(id)) {
            return session.SendWorkerStatus(this, id, NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING);
        }

        YDB_LOG_INFO("Run worker",
            {"worker", id});

        const auto& cmd = record.GetCommand();
        // TODO: validate settings
        const auto& readerSettings = cmd.GetRemoteTopicReader();
        bool autoCommit = !cmd.GetTrackSourceOffsets();
        bool reportStats = false;
        ui32 poolId = AppData()->UserPoolId;
        std::function<IActor*(void)> writerFn;
        if (cmd.HasLocalTableWriter()) {
            const auto& writerSettings = cmd.GetLocalTableWriter();
            const auto& consistencySettings = cmd.GetConsistencySettings();
            writerFn = WriterFn(cmd.GetDatabase(), writerSettings, consistencySettings);
        } else if (cmd.HasTransferWriter()) {
            const auto& writerSettings = cmd.GetTransferWriter();
            const auto* transferWriterFactory = AppData()->TransferWriterFactory.get();
            if (!transferWriterFactory) {
                YDB_LOG_CRIT("Run transfer but TransferWriterFactory does not exists");
                return;
            }
            autoCommit = false;
            reportStats = true;
            poolId = AppData()->BatchPoolId;
            writerFn = TransferWriterFn(cmd.GetDatabase(), writerSettings, transferWriterFactory);
        } else {
            Y_ABORT("Unsupported");
        }
        const auto actorId = session.RegisterWorker(this, id,
            CreateWorker(
                SelfId(),
                ReaderFn(cmd.GetDatabase(), readerSettings, autoCommit, reportStats,
                    cmd.HasLocalTableWriter() && AppData()->ReplicationConfig.GetEnableDataLossDetection()),
                std::move(writerFn), cmd.GetTrackSourceOffsets(),
                cmd.HasProcessedSourceOffset() ? TMaybe<ui64>(cmd.GetProcessedSourceOffset()) : Nothing()),
            poolId,
            cmd.GetReplicationLocation(),
            cmd.GetMetricsLevel(),
            readerSettings.GetConnectionParams().GetCredentialInstanceId()
        );
        WorkerActorIdToSession[actorId] = controller.GetTabletId();
    }

    void Handle(TEvService::TEvStopWorker::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& record = ev->Get()->Record;
        const auto& controller = record.GetController();
        const auto& id = TWorkerId::Parse(record.GetWorker());

        auto it = Sessions.find(controller.GetTabletId());
        if (it == Sessions.end()) {
            YDB_LOG_WARN("Cannot stop worker",
                {"controller", controller.GetTabletId()},
                {"worker", id},
                {"reason", R"("unknown session")"});
            return;
        }

        auto& session = it->second;
        if (session.GetGeneration() != controller.GetGeneration()) {
            YDB_LOG_WARN("Cannot stop worker",
                {"controller", controller.GetTabletId()},
                {"generation", controller.GetGeneration()},
                {"worker", id},
                {"reason", R"("generation mismatch")"});
            return;
        }

        if (!session.HasWorker(id)) {
            return session.SendWorkerStatus(this, id, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED);
        }

        YDB_LOG_INFO("Stop worker",
            {"worker", id});
        WorkerActorIdToSession.erase(session.GetWorkerActorId(id));
        session.StopWorker(this, id);
    }

    void Handle(TEvService::TEvGetTxId::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        auto* session = SessionFromWorker(ev->Sender);
        if (!session) {
            return;
        }

        if (!session->HasWorker(ev->Sender)) {
            YDB_LOG_ERROR("Cannot find worker",
                {"worker", ev->Sender});
            return;
        }

        session->Handle(this, ev);
    }

    void Handle(TEvService::TEvTxIdResult::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& record = ev->Get()->Record;
        const auto& controller = record.GetController();

        auto it = Sessions.find(controller.GetTabletId());
        if (it == Sessions.end()) {
            YDB_LOG_WARN("Cannot process tx id result",
                {"controller", controller.GetTabletId()},
                {"reason", R"("unknown session")"});
            return;
        }

        auto& session = it->second;
        if (session.GetGeneration() != controller.GetGeneration()) {
            YDB_LOG_WARN("Cannot process tx id result",
                {"controller", controller.GetTabletId()},
                {"generation", controller.GetGeneration()},
                {"reason", R"("generation mismatch")"});
            return;
        }

        session.Handle(this, ev);
    }

    void Handle(TEvService::TEvHeartbeat::TPtr& ev) {
        YDB_LOG_DEBUG("Handle",
            {"ev", ev->Get()->ToString()});

        auto* session = SessionFromWorker(ev->Sender);
        if (!session) {
            return;
        }

        if (!session->HasWorker(ev->Sender)) {
            YDB_LOG_ERROR("Cannot find worker",
                {"worker", ev->Sender});
            return;
        }

        YDB_LOG_INFO("Heartbeat",
            {"worker", ev->Sender},
            {"version", TRowVersion::FromProto(ev->Get()->Record.GetVersion())});
        session->Handle(this, ev);
    }

    void Handle(TEvService::TEvSourceOffsetReport::TPtr& ev) {
        auto* session = SessionFromWorker(ev->Sender);
        if (session && session->HasWorker(ev->Sender)) {
            session->Handle(ActorContext(), ev);
        }
    }

    void Handle(TEvService::TEvIndexBuildProgress::TPtr& ev) {
        auto* session = SessionFromWorker(ev->Sender);
        if (session && session->HasWorker(ev->Sender)) {
            session->Handle(this, ev);
        }
    }

    void Handle(TEvService::TEvIndexBuildProgressResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const auto session = Sessions.find(record.GetController().GetTabletId());
        if (record.HasWorker() && record.HasController() && session != Sessions.end()
            && session->second.GetGeneration() == record.GetController().GetGeneration())
        {
            const auto id = TWorkerId::Parse(record.GetWorker());
            if (session->second.HasWorker(id)) {
                Send(session->second.GetWorkerActorId(id), ev->ReleaseBase().Release(), ev->Flags, ev->Cookie);
            }
        }
    }

    void Handle(TEvService::TEvSchemaChangeReport::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto* session = SessionFromWorker(ev->Sender);
        if (!session || !session->HasWorker(ev->Sender)) {
            return;
        }

        session->Handle(this, ev);
    }

    void Handle(TEvService::TEvSchemaChangeResult::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto& record = ev->Get()->Record;
        if (!record.HasWorker() || !record.HasController()) {
            return;
        }

        const auto& controller = record.GetController();
        const auto session = Sessions.find(controller.GetTabletId());
        if (session != Sessions.end() && session->second.GetGeneration() == controller.GetGeneration()) {
            const auto id = TWorkerId::Parse(record.GetWorker());
            if (session->second.HasWorker(id)) {
                Send(session->second.GetWorkerActorId(id), ev->ReleaseBase().Release(), ev->Flags, ev->Cookie);
            }
        }
    }

    void Handle(TEvWorker::TEvDataEnd::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto* session = SessionFromWorker(ev->Sender);
        if (!session) {
            return;
        }

        if (!session->HasWorker(ev->Sender)) {
            YDB_LOG_ERROR("Cannot find worker",
                {"worker", ev->Sender});
            return;
        }

        YDB_LOG_INFO("Worker has ended",
            {"worker", ev->Sender});
        session->SendWorkerDataEnd(this, session->GetWorkerId(ev->Sender), ev->Get()->PartitionId,
            std::move(ev->Get()->AdjacentPartitionsIds), std::move(ev->Get()->ChildPartitionsIds));
    }

    void Handle(TEvWorker::TEvStatsWakeup::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (ev->Get()->SessionToAdd) {
            SessionsToWake.insert(ev->Get()->SessionToAdd);
        } else if (ev->Get()->SessionToRemove) {
            SessionsToWake.erase(ev->Get()->SessionToRemove);
        } else {
            StatsWakeupScheduled = false;
        }

        if (!SessionsToWake.empty() && !StatsWakeupScheduled) {
            Schedule(StatsWakeupInterval, new TEvWorker::TEvStatsWakeup());
            StatsWakeupScheduled = true;
        }

        if (!NextStatsUpdate || NextStatsUpdate <= Now()) {
            for (const auto& sessionId : SessionsToWake) {
                auto sessionIter = Sessions.find(sessionId);
                if (sessionIter != Sessions.end()) {
                    sessionIter->second.SendWorkersStats(this);
                }
            }
            NextStatsUpdate = Now() + StatsWakeupInterval;
        }
    }

    void Handle(TEvWorker::TEvGone::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto* session = SessionFromWorker(ev->Sender);
        if (!session) {
            return;
        }

        if (!session->HasWorker(ev->Sender)) {
            YDB_LOG_ERROR("Cannot find worker",
                {"worker", ev->Sender});
            return;
        }

        YDB_LOG_INFO("Worker has gone",
            {"worker", ev->Sender});
        WorkerActorIdToSession.erase(ev->Sender);
        session->StopWorker(this, ev->Sender, ToReason(ev->Get()->Status), ev->Get()->ErrorDescription, Nothing(),
            ev->Get()->Status == TEvWorker::TEvGone::AUTH_ERROR
                ? NKikimrReplication::TEvWorkerStatus::ERROR_KIND_SOURCE_AUTHENTICATION
                : NKikimrReplication::TEvWorkerStatus::ERROR_KIND_UNSPECIFIED);
    }

    void Handle(TEvWorker::TEvStatus::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        auto* session = SessionFromWorker(ev->Sender);
        if (session && session->HasWorker(ev->Sender)) {
            const auto& workerId = session->GetWorkerId(ev->Sender);
            if (!ev->Get()->SourceOffsetMismatch.empty()) {
                session->SendWorkerStatus(this, workerId,
                    NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING,
                    NKikimrReplication::TEvWorkerStatus::REASON_SOURCE_OFFSET_MISMATCH,
                    ev->Get()->SourceOffsetMismatch, ev->Get()->SourceCommittedOffset);
            } else if (ev->Get()->DetailedStats) {
                session->ApplyWorkerStats(workerId, std::move(ev->Get()->DetailedStats));
            } else {
                session->SendWorkerStatus(this, workerId, ev->Get()->Lag);
            }
        }
    }

    TSessionInfo* SessionFromWorker(const TActorId& id) {
        auto wit = WorkerActorIdToSession.find(id);
        if (wit == WorkerActorIdToSession.end()) {
            YDB_LOG_WARN("Unknown worker has gone",
                {"worker", id});
            return nullptr;
        }

        auto it = Sessions.find(wit->second);
        if (it == Sessions.end()) {
            YDB_LOG_ERROR("Cannot find session",
                {"worker", id},
                {"session", wit->second});
            return nullptr;
        }

        return &it->second;
    }

    static NKikimrReplication::TEvWorkerStatus::EReason ToReason(TEvWorker::TEvGone::EStatus status) {
        switch (status) {
        case TEvWorker::TEvGone::SCHEME_ERROR:
        case TEvWorker::TEvGone::DATA_ERROR:
        case TEvWorker::TEvGone::DATA_LOSS:
        case TEvWorker::TEvGone::AUTH_ERROR:
            return NKikimrReplication::TEvWorkerStatus::REASON_ERROR;
        default:
            return NKikimrReplication::TEvWorkerStatus::REASON_UNSPECIFIED;
        }
    }

    void PassAway() override {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix());
        Become(&TThis::StateDying);
        if (auto actorId = std::exchange(BoardPublisher, {})) {
            Send(actorId, new TEvents::TEvPoison());
        }

        for (const auto& [_, session] : Sessions) {
            session.Shutdown(this);
        }

        for (const auto& [_, actorId] : YdbProxies) {
            Send(*actorId, new TEvents::TEvPoison());
        }

        if (CompilationService) {
            Send(*CompilationService, new TEvents::TEvPoison());
        }

        TActorBootstrapped<TReplicationService>::PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_SERVICE;
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix());
        Become(&TThis::StateWork);
        CleanupYdbProxies();
        RunBoardPublisher();
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(GetLogPrefix(),
            {"actorStateFunc", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvService::TEvHandshake, Handle);
            hFunc(TEvService::TEvRunWorker, Handle);
            hFunc(TEvService::TEvStopWorker, Handle);
            hFunc(TEvService::TEvGetTxId, Handle);
            hFunc(TEvService::TEvTxIdResult, Handle);
            hFunc(TEvService::TEvHeartbeat, Handle);
            hFunc(TEvService::TEvSchemaChangeReport, Handle);
            hFunc(TEvService::TEvIndexBuildProgress, Handle);
            hFunc(TEvService::TEvSourceOffsetReport, Handle);
            hFunc(TEvService::TEvIndexBuildProgressResult, Handle);
            hFunc(TEvService::TEvSchemaChangeResult, Handle);
            hFunc(TEvWorker::TEvDataEnd, Handle);
            hFunc(TEvWorker::TEvStatsWakeup, Handle)
            hFunc(TEvWorker::TEvGone, Handle);
            hFunc(TEvWorker::TEvStatus, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    STATEFN(StateDying) {
        Y_UNUSED(ev);
    }

private:
    TActorId BoardPublisher;
    THashMap<ui64, TSessionInfo> Sessions;

    using TYdbProxyKey = std::variant<TString, TConnectionParams>;

    struct TYdbProxyKeyHash {
        size_t operator()(const TYdbProxyKey& key) const {
            switch (key.index()) {
                case 0:
                    return THash<TString>()(std::get<TString>(key));
                case 1:
                    return THash<TConnectionParams>()(std::get<TConnectionParams>(key));
                default:
                    Y_ABORT("unreachable");
            }
        }
    };

    THashMap<TYdbProxyKey, std::shared_ptr<const TActorId>, TYdbProxyKeyHash> YdbProxies;
    THashMap<TActorId, ui64> WorkerActorIdToSession;

    mutable TMaybe<TActorId> CompilationService;

    bool StatsWakeupScheduled = false;
    TInstant NextStatsUpdate = TInstant::Zero();
    constexpr const static TDuration StatsWakeupInterval = TDuration::Seconds(1);
    THashSet<ui64> SessionsToWake;

}; // TReplicationService

} // NService

IActor* CreateReplicationService() {
    return new NService::TReplicationService();
}

}
