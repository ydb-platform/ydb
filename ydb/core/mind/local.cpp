#include "local.h"
#include "tablet_memory_host.h"

#include <ydb/core/protos/config.pb.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/hive.h>
#include <ydb/core/base/memory_controller_iface.h>
#include <ydb/core/base/memory_controller_iface.h_serialized.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/scheme_board/scheme_board.h>
#include <ydb/core/util/tuples.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>

#include <util/system/info.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/string/vector.h>

#include <unordered_map>
#include <unordered_set>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::LOCAL

template <>
void Out<std::pair<ui64, ui32>>(IOutputStream& out, const std::pair<ui64, ui32>& p) {
    out << '(' << p.first << ',' << p.second << ')';
}

namespace NKikimr {

using NNodeWhiteboard::TTabletId;

class TLocalNodeRegistrar : public TActorBootstrapped<TLocalNodeRegistrar> {
    struct TEvPrivate {
        enum EEv {
            EvRegisterTimeout = EventSpaceBegin(TEvents::ES_PRIVATE),
            EvSendTabletMetrics,
            EvUpdateSystemUsage,
            EvLocalDrainTimeout,
            EvUpdateTabletMemoryShares,
            EvEnd
        };

        static_assert(EvEnd < EventSpaceEnd(TEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TEvents::ES_PRIVATE)");

        struct TEvSendTabletMetrics : TEventLocal<TEvSendTabletMetrics, EvSendTabletMetrics> {
            const ui64 Generation;
            explicit TEvSendTabletMetrics(ui64 generation)
                : Generation(generation)
            {}
        };
        struct TEvUpdateSystemUsage : TEventLocal<TEvUpdateSystemUsage, EvUpdateSystemUsage> {};
        struct TEvUpdateTabletMemoryShares : TEventLocal<TEvUpdateTabletMemoryShares, EvUpdateTabletMemoryShares> {};
        struct TEvLocalDrainTimeout : TEventLocal<TEvLocalDrainTimeout, EvLocalDrainTimeout> {};
    };

    struct TTablet {
        TActorId Tablet;
        ui32 Generation;
        TTabletTypes::EType TabletType;
        NKikimrLocal::EBootMode BootMode;

        TTablet()
            : Tablet()
            , Generation(0)
            , TabletType()
            , BootMode(NKikimrLocal::EBootMode::BOOT_MODE_LEADER)
        {}
    };

    struct TPendingMemoryReport {
        TActorId Executor;
        NMemory::TConsumerReport Report;
    };

    struct TTabletEntry : TTablet {
        std::optional<TPendingMemoryReport> PendingMemoryReport;
        TInstant From;
        bool IsPromoting = false;
        ui32 PromotingFromFollower = 0;

        TTabletEntry()
            : From(TInstant::MicroSeconds(0))
        {}
    };

    struct TOnlineTabletEntry : TTabletEntry {
        NKikimrTabletBase::TMetrics ResourceValues; // changes not yet acknowledged by Hive, cleared on ack
        // the tablet's last reported values as counted in TabletsCpuSum / TabletsMemSum / TabletsNetSum;
        // kept apart from ResourceValues because that one is cleared once Hive acknowledges the batch
        ui64 AccountedCpu = 0;
        ui64 AccountedMem = 0;
        ui64 AccountedNet = 0;

        TOnlineTabletEntry() = default;
        TOnlineTabletEntry(TTabletEntry& tablet)
            : TTabletEntry(tablet)
        {}
    };

    const TActorId Owner;
    const ui64 HiveId;
    TVector<TSubDomainKey> ServicedDomains;
    TBridgePileId BridgePileId;

    TActorId HivePipeClient;
    bool Connected;

    TIntrusivePtr<TLocalConfig> Config;

    TActorId BootQueue;
    ui32 HiveGeneration;
    NKikimrLocal::THiveCapabilities HiveCapabilities;
    NKikimrLocal::THiveSettings HiveSettings;

    TActorId KnownHiveLeader;

    using TTabletId = std::pair<ui64, ui32>; // <TTabletId, TFollowerId>
    TInstant StartTime;
    std::unordered_map<TTabletId, TTabletEntry> InbootTablets;
    std::unordered_map<TTabletId, TOnlineTabletEntry> OnlineTablets;
    struct TUpdatedTabletMetrics {
        bool InFlight = false;
        bool UpdatedAfterSend = false;
    };
    std::unordered_map<TTabletId, TUpdatedTabletMetrics> UpdatedTabletMetrics;
    // Legacy ACKs identify tablets, but not batches or tablet incarnations.
    // Keep their conservative counters across tablet death and replacement.
    std::unordered_map<TTabletId, ui32> LegacyPendingTabletMetrics;
    ui64 NextTabletMetricsCookie = 0;
    ui64 TabletMetricsInFlightCookie = 0;
    ui64 TabletMetricsScheduleGeneration = 0;
    bool TabletMetricsAckCookiesSupported = false;
    // Promotion keeps the same actor online as a follower and in boot as a
    // leader, so each state needs its own reverse index.
    THashMap<TActorId, TTabletId> InbootTabletsByActor;
    THashMap<TActorId, TTabletId> OnlineTabletsByActor;

    bool SendTabletMetricsInProgress;
    TInstant SendTabletMetricsTime;
    TDuration LastSendTabletMetricsDuration = {};
    constexpr static TDuration TABLET_METRICS_BATCH_INTERVAL = TDuration::MilliSeconds(5000);
    constexpr static TDuration UPDATE_SYSTEM_USAGE_INTERVAL = TDuration::MilliSeconds(1000);
    // running sums of the last reported CPU, Memory and Network over the tablets in OnlineTablets, updated
    // when a tablet reports or leaves so that exporting them costs nothing per send; see SubtractFromTabletMetricsSums
    ui64 TabletsCpuSum = 0;
    ui64 TabletsMemSum = 0;
    ui64 TabletsNetSum = 0;
    ui64 UserPoolUsage = 0; // (usage uS x threads) / sec
    ui64 UserPoolLimit = 0; // PotentialMaxThreadCount of UserPool
    ui64 MemUsage = 0;
    ui64 MemLimit = 0;
    double NodeUsage = 0;
    double CpuUsage = 0; // Cores used by all pools of the actor system / cores available to the node

    // Resource broker queue usage, reported to Hive as named resources
    struct TQueueUsageValue {
        ui64 Value = 0;
        bool Transferable = true; // nothing is running yet

        bool operator==(const TQueueUsageValue&) const = default;
    };
    // Usage reported for online tablets: tablet -> resource name -> value. Names stay (with zero value) after
    // the usage is gone, and everything is resent periodically and on reconnect: Hive keeps a reported value
    // until it is changed, so a lost update (e.g. acked by Hive but not persisted before its restart) has to be
    // repaired by a resend.
    std::unordered_map<TTabletId, THashMap<TString, TQueueUsageValue>> ReportedQueueUsage;
    TInstant LastQueueUsageResend;
    constexpr static TDuration QUEUE_USAGE_RESEND_INTERVAL = TDuration::Seconds(60);
    // Queue limits (only for queues limited by CPU): resource name -> limit
    TMap<TString, ui64> QueueLimits;

    bool SentDrainNode = false;
    bool DrainResultReceived = false;
    i32 PrevEstimate = 0;

    TIntrusivePtr<TDrainProgress> LastDrainRequest;

    // Retained cut-history events awaiting forwarding to Hive after reconnect.
    // One event is kept per (tablet, channel, fromGeneration) tuple; a newer
    // arrival for the same tuple replaces the stored one.  On reconnect a copy
    // of each stored event is sent through the pipe; the master copy is kept
    // for subsequent reconnects.  Hive sends no ack; TTxCutTabletHistory is a
    // no-op for an already-erased entry, so replay-on-reconnect is safe.
    // Memory is bounded by one tablet incarnation's cut entries (TEvTabletDead
    // cleans up).
    using TCutHistoryEvent = std::unique_ptr<TEvTablet::TEvCutTabletHistory>;
    static constexpr size_t MaxRetainedCutHistoryPerTablet = 1024;
    THashMap<ui64, TVector<TCutHistoryEvent>> RetainedCutHistory;

    // All this registrar needs to host the tablet memory slots of its node
    struct TNodeMemoryHostContext {
        NMemory::TTabletMemoryHost Host;
        // Own subgroup: several registrars of one node share the tablets counters group
        ::NMonitoring::TDynamicCounterPtr Counters;
        TIntrusivePtr<NMemory::IMemoryConsumer> TabletsConsumer;
        TIntrusivePtr<NMemory::IMemoryConsumer> TabletsElasticConsumer;
        NMemory::EMemoryZone NodeMemoryZone = NMemory::EMemoryZone::Green;
        std::optional<ui64> ElasticLimit;
        bool ShareUpdateScheduled = false;
    };

    bool TabletMemoryHostEnabled = false;
    TNodeMemoryHostContext MemoryHost;

    NKikimrTabletBase::TMetrics ResourceLimit;
    TResourceProfilesPtr ResourceProfiles;
    TSharedQuotaPtr TxCacheQuota;
    ::NMonitoring::TDynamicCounterPtr Counters;

    // Node usage counters, exported while Hive's CountersExportMode is at least LOCAL_PER_NODE_COUNTERS (see UpdateSettings).
    // Labels: node_id, hive_id (one group per registrar: a node registers in several Hives).
    struct TNodeUsageCounters {
        using TCounterPtr = ::NMonitoring::TDynamicCounters::TCounterPtr;

        // The node-wide values this node reports to Hive.
        // These metrics are updated just before reporting to Hive.
        //
        // Naming conventions:
        // - Node* - means that this metric is about the whole node, not only about tablets.
        // - Tablets* - means that this metric includes only the resource usage reported by tablets.
        TCounterPtr NodeUsagePercent; // TotalNodeUsage reported to Hive: max{pool usage among monitored pools (System,User,IC by default), node memory usage over memory limit (if the limit is known)}.
        TCounterPtr NodeCpuUsagePercent; // TotalNodeCpuUsage reported to Hive: overall CPU usage by all pools of the actor system divided by the number of cores available to the node.
        TCounterPtr NodeUserPoolUsageUs; // TotalResourceUsage.CPU in μs per second reported to Hive.
        TCounterPtr NodeUserPoolLimitUs; // User pool limit in μs per second.
        TCounterPtr NodeUsageUserPoolPercent; // Usage of user pool over ResourceMaximum.CPU, consistent with Hive's NodeUsageAvgCpuPercent.
        TCounterPtr NodeMemUsageBytes; // TotalResourceUsage.Memory reported to Hive: overall memory usage taken from the allocator, without the shared cache if Hive excludes it.
        TCounterPtr NodeMemLimitBytes; // Memory limit.
        TCounterPtr NodeUsageMemPercent; // MemUsage over ResourceMaximum.Memory, consistent with Hive's NodeUsageAvgMemPercent.
        TCounterPtr NodeResourceMaximumCpuUs; // ResourceMaximum reported to Hive.
        TCounterPtr NodeResourceMaximumMemBytes; // ResourceMaximum reported to Hive.
        TCounterPtr NodeResourceMaximumNetBytesPerSec; // ResourceMaximum reported to Hive.
        // Sums of the last reported per-tablet metrics over the tablets online on this node, the raw material Hive sums up.
        TCounterPtr TabletsUsageCpuUs;
        TCounterPtr TabletsUsageMemBytes;
        TCounterPtr TabletsUsageNetBytesPerSec;
        // Percents over ResourceMaximum (0 if there is no maximum), consistent with Hive's metrics.
        TCounterPtr TabletsUsageCpuPercent;
        TCounterPtr TabletsUsageMemPercent;
        TCounterPtr TabletsUsageNetPercent;
    };
    std::unique_ptr<TNodeUsageCounters> NodeUsageCounters;
    ::NMonitoring::TDynamicCounterPtr LocalNodeCounters;

    // Cumulative event counters for the node.
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterStartAttempts;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterFollowerAttempts;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterRestored;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelLocked;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelSSTimeout;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelRace;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelError;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelBootBSError;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelOutdated;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelBootSSError;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelPoisonPill;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelDemotedBySS;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelBSError;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelInconsistentCommit;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelIsolated;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelDemotedByBS;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterCancelUnknownReason;

    template <class TTablets>
    static auto FindTabletByActor(TTablets& tablets, const THashMap<TActorId, TTabletId>& index, TActorId actor) {
        auto it = index.find(actor);
        if (it == index.end()) {
            return tablets.end();
        }
        auto tablet = tablets.find(it->second);
        Y_ABORT_UNLESS(tablet != tablets.end() && tablet->second.Tablet == actor);
        return tablet;
    }

    template <class TTablets>
    static void EraseTablet(TTablets& tablets, THashMap<TActorId, TTabletId>& index, typename TTablets::iterator it) {
        index.erase(it->second.Tablet);
        tablets.erase(it);
    }

    static TTabletId LeaderId(TTabletId tabletId) {
        return {tabletId.first, 0};
    }

    void RegisterInMemoryController(const TActorContext &ctx) {
        if (!TabletMemoryHostEnabled) {
            return;
        }
        MemoryHost.Counters = Counters->GetSubgroup("hive", ToString(HiveId));
        const TActorId memoryController = NMemory::MakeMemoryControllerId();
        ctx.Send(memoryController, new NMemory::TEvConsumerRegister(NMemory::EMemoryConsumerKind::Tablets));
        ctx.Send(memoryController, new NMemory::TEvConsumerRegister(NMemory::EMemoryConsumerKind::TabletsElastic));
    }

    void UnregisterFromMemoryController(const TActorContext &ctx) {
        if (!TabletMemoryHostEnabled) {
            return;
        }
        const TActorId memoryController = NMemory::MakeMemoryControllerId();
        ctx.Send(memoryController, new NMemory::TEvConsumerUnregister(NMemory::EMemoryConsumerKind::Tablets));
        ctx.Send(memoryController, new NMemory::TEvConsumerUnregister(NMemory::EMemoryConsumerKind::TabletsElastic));
        MemoryHost.TabletsConsumer.Reset();
        MemoryHost.TabletsElasticConsumer.Reset();
        MemoryHost.Host.Clear(MemoryHost.Counters);
    }

    void PublishTabletMemory() {
        if (MemoryHost.TabletsConsumer) {
            MemoryHost.TabletsConsumer->SetReport(MemoryHost.Host.GetReport());
        }
        if (MemoryHost.TabletsElasticConsumer) {
            MemoryHost.TabletsElasticConsumer->SetReport(MemoryHost.Host.GetElasticReport());
        }
    }

    void ForgetTabletMemory(TTabletId tabletId, const TActorContext& ctx) {
        if (!TabletMemoryHostEnabled) {
            return;
        }
        const auto result = MemoryHost.Host.Forget(tabletId);
        if (result.Withdrawal) {
            ctx.Send(result.Withdrawal->Executor,
                new NMemory::TEvMemoryZone(MemoryHost.NodeMemoryZone, std::nullopt, true));
        }
        if (result.SumsChanged) {
            PublishTabletMemory();
            ScheduleTabletMemoryShares(ctx);
        }
    }

    void UpdateTabletMemory(TTabletId tabletId, const TActorId &executor, TTabletTypes::EType tabletType,
                            const std::optional<NMemory::TConsumerReport>& report, const TActorContext &ctx) {
        if (!TabletMemoryHostEnabled || !executor || !report) {
            return;
        }
        const NMemory::TTabletMemoryHost::TReportUpdate update{
            .Used = report->Used, .Demand = report->Demand, .Reclaimable = report->Reclaimable};
        const auto result = MemoryHost.Host.SetReport(tabletId, executor, tabletType, update);
        if (result.SumsChanged) {
            PublishTabletMemory();
        }
        // A tablet that boots onto a node already under pressure learns the zone with its first report
        if (result.NewSlot || result.ExecutorChanged) {
            ctx.Send(executor, new NMemory::TEvMemoryZone(MemoryHost.NodeMemoryZone));
        }
        if (result.SharesChanged) {
            ScheduleTabletMemoryShares(ctx);
        }
    }

    void ScheduleTabletMemoryShares(const TActorContext& ctx) {
        if (!MemoryHost.ElasticLimit || MemoryHost.ShareUpdateScheduled) {
            return;
        }
        MemoryHost.ShareUpdateScheduled = true;
        ctx.Schedule(TDuration::MilliSeconds(100), new TEvPrivate::TEvUpdateTabletMemoryShares());
    }

    void Handle(TEvPrivate::TEvUpdateTabletMemoryShares::TPtr&, const TActorContext& ctx) {
        MemoryHost.ShareUpdateScheduled = false;
        if (!MemoryHost.ElasticLimit) {
            return;
        }
        for (const auto& share : MemoryHost.Host.ApplyElasticLimit(*MemoryHost.ElasticLimit)) {
            ctx.Send(share.Executor, new NMemory::TEvMemoryZone(MemoryHost.NodeMemoryZone, share.Bytes, !share.Bytes));
        }
    }

    void Handle(NMemory::TEvConsumerRegistered::TPtr &ev, const TActorContext &ctx) {
        auto *msg = ev->Get();
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar: registered as a memory consumer",
            {"kind", ToString(msg->Kind)});
        if (msg->Kind == NMemory::EMemoryConsumerKind::TabletsElastic) {
            MemoryHost.TabletsElasticConsumer = std::move(msg->Consumer);
        } else {
            MemoryHost.TabletsConsumer = std::move(msg->Consumer);
        }
        PublishTabletMemory();
    }

    // The zone is a node-level fact every limit of the tick carries, so it is taken from whichever kind arrives first
    void ApplyNodeMemoryZone(NMemory::EMemoryZone zone, const TActorContext &ctx) {
        if (MemoryHost.NodeMemoryZone == zone) {
            return;
        }
        MemoryHost.NodeMemoryZone = zone;
        YDB_LOG_NOTICE_CTX(ctx, "TLocalNodeRegistrar: node memory zone changed",
            {"zone", ToString(zone)},
            {"slotCount", MemoryHost.Host.GetSlotsCount()});
        for (const TActorId& executor : MemoryHost.Host.GetExecutors()) {
            ctx.Send(executor, new NMemory::TEvMemoryZone(zone));
        }
    }

    void Handle(NMemory::TEvConsumerLimit::TPtr &ev, const TActorContext &ctx) {
        const auto *msg = ev->Get();
        ApplyNodeMemoryZone(msg->Zone, ctx);
        if (msg->Kind != NMemory::EMemoryConsumerKind::TabletsElastic) {
            return;
        }
        MemoryHost.Host.UpdateCounters(MemoryHost.Counters);
        if (MemoryHost.ElasticLimit != msg->LimitBytes) {
            MemoryHost.ElasticLimit = msg->LimitBytes;
            ScheduleTabletMemoryShares(ctx);
        }
    }

    void Die(const TActorContext &ctx) override {
        UnregisterFromMemoryController(ctx);
        if (HivePipeClient) {
            if (Connected) {
                NTabletPipe::SendData(ctx, HivePipeClient, new TEvLocal::TEvStatus(TEvLocal::TEvStatus::StatusDead));
            }
            NTabletPipe::CloseClient(ctx, HivePipeClient);
        }
        HivePipeClient = TActorId();

        for (const auto &xpair : OnlineTablets) {
            ctx.Send(xpair.second.Tablet, new TEvents::TEvPoisonPill());
        }
        OnlineTablets.clear();
        OnlineTabletsByActor.clear();
        TabletsCpuSum = TabletsMemSum = TabletsNetSum = 0;

        for (const auto &xpair : InbootTablets) {
            ctx.Send(xpair.second.Tablet, new TEvents::TEvPoisonPill());
        }
        InbootTablets.clear();
        InbootTabletsByActor.clear();

        TActor::Die(ctx);
    }

    void MarkDeadTablet(TTabletId tabletId,
                        ui32 generation,
                        TEvLocal::TEvTabletStatus::EStatus status,
                        TEvTablet::TEvTabletDead::EReason reason,
                        const TActorContext &ctx) {
        if (Connected) { // must be 'connected' check
            NTabletPipe::SendData(ctx, HivePipeClient, new TEvLocal::TEvTabletStatus(status, reason, tabletId, generation));
        }
    }

    // Called from the TEvPing handler only, which sends the status and the tablet metrics afterwards
    void UpdateSettings(const NKikimrLocal::THiveSettings& settings, const TActorContext& ctx) {
        // Replace the full snapshot. Apply individual settings here when added.
        const bool previousTrackResourceBrokerUsage = HiveSettings.GetTrackResourceBrokerUsage();
        HiveSettings.CopyFrom(settings);
        if (HiveSettings.GetCountersExportMode() >= NKikimrConfig::THiveConfig::COUNTERS_EXPORT_MODE_LOCAL_PER_NODE_COUNTERS) {
            CreateNodeUsageCounters(); // the values appear with the next metrics sent to Hive
        } else {
            NodeUsageCounters.reset();
        }
        if (previousTrackResourceBrokerUsage != HiveSettings.GetTrackResourceBrokerUsage()) {
            if (HiveSettings.GetTrackResourceBrokerUsage()) {
                StartQueueUsageTracking(ctx);
            } else {
                StopQueueUsageTracking(ctx);
            }
        }
    }

    void StartQueueUsageTracking(const TActorContext& ctx) {
        YDB_LOG_INFO_CTX(ctx, "TLocalNodeRegistrar: resource broker usage tracking enabled");
        // the next poll of the resource broker reports everything
        LastQueueUsageResend = TInstant::Zero();
    }

    // The status and the tablet metrics are sent by the caller (TEvPing handler)
    void StopQueueUsageTracking(const TActorContext& ctx) {
        YDB_LOG_INFO_CTX(ctx, "TLocalNodeRegistrar: resource broker usage tracking disabled");
        // Hive keeps reported values until they are changed: reset them. The names stay, for ResendQueueUsageZeros
        for (auto& [tabletId, reported] : ReportedQueueUsage) {
            for (auto& [name, value] : reported) {
                if (value != TQueueUsageValue{}) {
                    value = TQueueUsageValue{};
                    ReportQueueUsage(tabletId, name, value);
                }
            }
        }
        QueueLimits.clear();
    }

    void CreateNodeUsageCounters() {
        if (NodeUsageCounters) {
            return;
        }
        NodeUsageCounters = std::make_unique<TNodeUsageCounters>();
        TNodeUsageCounters& c = *NodeUsageCounters;
        auto group = LocalNodeCounters->GetSubgroup("hive_id", ToString(HiveId));
        c.NodeUsagePercent = group->GetExpiringCounter("Local_NodeUsagePercent");
        c.NodeCpuUsagePercent = group->GetExpiringCounter("Local_NodeCpuUsagePercent");
        c.NodeUserPoolUsageUs = group->GetExpiringCounter("Local_NodeUserPoolUsageUs");
        c.NodeUserPoolLimitUs = group->GetExpiringCounter("Local_NodeUserPoolLimitUs");
        c.NodeUsageUserPoolPercent = group->GetExpiringCounter("Local_NodeUsageUserPoolPercent");
        c.NodeMemUsageBytes = group->GetExpiringCounter("Local_NodeMemUsageBytes");
        c.NodeMemLimitBytes = group->GetExpiringCounter("Local_NodeMemLimitBytes");
        c.NodeUsageMemPercent = group->GetExpiringCounter("Local_NodeUsageMemPercent");
        c.NodeResourceMaximumCpuUs = group->GetExpiringCounter("Local_NodeResourceMaximumCpuUs");
        c.NodeResourceMaximumMemBytes = group->GetExpiringCounter("Local_NodeResourceMaximumMemBytes");
        c.NodeResourceMaximumNetBytesPerSec = group->GetExpiringCounter("Local_NodeResourceMaximumNetBytesPerSec");
        c.TabletsUsageCpuUs = group->GetExpiringCounter("Local_TabletsUsageCpuUs");
        c.TabletsUsageMemBytes = group->GetExpiringCounter("Local_TabletsUsageMemBytes");
        c.TabletsUsageNetBytesPerSec = group->GetExpiringCounter("Local_TabletsUsageNetBytesPerSec");
        c.TabletsUsageCpuPercent = group->GetExpiringCounter("Local_TabletsUsageCpuPercent");
        c.TabletsUsageMemPercent = group->GetExpiringCounter("Local_TabletsUsageMemPercent");
        c.TabletsUsageNetPercent = group->GetExpiringCounter("Local_TabletsUsageNetPercent");
    }

    void TryToRegister(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::TryToRegister");

        Y_DEBUG_ABORT_UNLESS(!HivePipeClient);

        // A reconnect may reach an old Hive with no capability advertisement.
        HiveCapabilities.Clear();

        // pipe client is in use for convenience, real info update come from EvPing
        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = {
            .MinRetryTime = TDuration::MilliSeconds(100),
            .MaxRetryTime = TDuration::Seconds(5),
            .BackoffMultiplier = 2,
            .DoFirstRetryInstantly = true
        };
        HivePipeClient = ctx.RegisterWithSameMailbox(NTabletPipe::CreateClient(ctx.SelfID, HiveId, pipeConfig));

        THolder<TEvLocal::TEvRegisterNode> request = MakeHolder<TEvLocal::TEvRegisterNode>(HiveId);
        request->Record.MutableCapabilities();
        for (auto &domain: ServicedDomains) {
            *request->Record.AddServicedDomains() = NKikimrSubDomains::TDomainKey(domain);
        }
        for (const auto& [tabletType, tabletInfo] : Config->TabletClassInfo) {
            NKikimrLocal::TTabletAvailability* tabletAvailability = request->Record.AddTabletAvailability();
            tabletAvailability->SetType(tabletType);
            if (tabletInfo.MaxCount) {
                tabletAvailability->SetMaxCount(*tabletInfo.MaxCount);
            }
            tabletAvailability->SetPriority(tabletInfo.Priority);
        }
        if (const TString& nodeName = AppData(ctx)->NodeName; !nodeName.empty()) {
            request->Record.SetName(nodeName);
        }
        BridgePileId.CopyToProto(&request->Record, &decltype(request->Record)::SetBridgePileId);

        NTabletPipe::SendData(ctx, HivePipeClient, request.Release());

        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::TryToRegister: registered pipe to hive",
            {"hivePipeClient", HivePipeClient});
    }

    void HandlePipeDestroyed(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::HandlePipeDestroyed: disconnected from hive");
        HivePipeClient = TActorId();
        Connected = false;
        TabletMetricsInFlightCookie = 0;
        TabletMetricsAckCookiesSupported = false;
        ++TabletMetricsScheduleGeneration; // Ignore timers from the old pipe.
        SendTabletMetricsInProgress = false;
        for (auto& [_, state] : UpdatedTabletMetrics) {
            state.InFlight = false;
        }
        TryToRegister(ctx);
        if (SentDrainNode && !DrainResultReceived) {
            YDB_LOG_NOTICE_CTX(ctx, "TLocalNodeRegistrar: drain complete, hive pipe destroyed",
                {"hiveId", HiveId});
            DrainResultReceived = true;
            LastDrainRequest->OnReceive();
            UpdateEstimate();
        }
    }

    void Handle(TEvLocal::TEvEnumerateTablets::TPtr &ev, const TActorContext &ctx) {
        const NKikimrLocal::TEvEnumerateTablets &record = ev->Get()->Record;

        THolder<TEvLocal::TEvEnumerateTabletsResult> result(
            new TEvLocal::TEvEnumerateTabletsResult(NKikimrProto::OK));

        bool isFilteringNeeded = false;
        TTabletTypes::EType tabletType = TTabletTypes::Unknown;
        if (record.HasTabletType()) {
            isFilteringNeeded = true;
            tabletType = record.GetTabletType();
        }

        for (const auto &tablet: OnlineTablets) {
            if (!isFilteringNeeded || tablet.second.TabletType == tabletType) {
                auto *info = result->Record.AddTabletInfo();
                info->SetTabletId(tablet.first.first);
                info->SetFollowerId(tablet.first.second);
                info->SetTabletType(tablet.second.TabletType);
                info->SetBootMode(tablet.second.BootMode);
            }
        }

        ctx.Send(ev->Sender, result.Release());
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev, const TActorContext &ctx) {
        TEvTabletPipe::TEvClientConnected *msg = ev->Get();
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvTabletPipe::TEvClientConnected",
            {"tabletId", msg->TabletId},
            {"status", msg->Status},
            {"clientId", msg->ClientId});
        if (msg->ClientId != HivePipeClient)
            return;
        if (msg->Status == NKikimrProto::OK) {
            return;
        }
        HandlePipeDestroyed(ctx);
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr &ev, const TActorContext &ctx) {
        TEvTabletPipe::TEvClientDestroyed *msg = ev->Get();
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvTabletPipe::TEvClientDestroyed",
            {"tabletId", msg->TabletId},
            {"clientId", msg->ClientId});
        if (msg->ClientId != HivePipeClient)
            return;
        HandlePipeDestroyed(ctx);
    }

    static void SetNamedResource(NKikimrTabletBase::TMetrics& metrics, const TString& name, ui64 value, bool transferable = true) {
        NKikimrTabletBase::TNamedResource* resource = nullptr;
        for (auto& r : *metrics.MutableNamedResources()) {
            if (r.GetName() == name) {
                resource = &r;
                break;
            }
        }
        if (resource == nullptr) {
            resource = metrics.AddNamedResources();
            resource->SetName(name);
        }
        resource->SetValue(value);
        if (transferable) {
            resource->ClearTransferable(); // the default
        } else {
            resource->SetTransferable(false);
        }
    }

    void FillResourceMaximum(NKikimrTabletBase::TMetrics* record) {
        record->CopyFrom(ResourceLimit);
        for (const auto& [name, limit] : QueueLimits) {
            bool overridden = false;
            for (const auto& r : record->GetNamedResources()) {
                overridden |= (r.GetName() == name);
            }
            if (!overridden) {
                SetNamedResource(*record, name, limit);
            }
        }
        if (!record->HasCPU()) {
            if (UserPoolLimit != 0) {
                record->SetCPU(UserPoolLimit);
            }
        }
        if (!record->HasMemory()) {
            if (MemLimit != 0) {
                record->SetMemory(MemLimit);
            } else {
                record->SetMemory(NSystemInfo::TotalMemorySize());
            }
        }
        if (NodeUsageCounters) {
            NodeUsageCounters->NodeResourceMaximumCpuUs->Set(record->GetCPU());
            NodeUsageCounters->NodeResourceMaximumMemBytes->Set(record->GetMemory());
            NodeUsageCounters->NodeResourceMaximumNetBytesPerSec->Set(record->GetNetwork());
        }
    }

    static ui64 Percent(ui64 value, ui64 maximum) {
        return maximum ? value * 100 / maximum : 0;
    }

    void SendStatusOk(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::SendStatusOk");
        TAutoPtr<TEvLocal::TEvStatus> eventStatus = new TEvLocal::TEvStatus(TEvLocal::TEvStatus::StatusOk);
        auto& record = eventStatus->Record;
        record.SetStartTime(StartTime.GetValue());
        FillResourceMaximum(record.MutableResourceMaximum());
        NTabletPipe::SendData(ctx, HivePipeClient, eventStatus.Release());
    }

    void Handle(TEvLocal::TEvReconnect::TPtr& ev, const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvReconnect");
        const TActorId& sender = ev->Sender;
        const NKikimrLocal::TEvReconnect& record = ev->Get()->Record;
        Y_ABORT_UNLESS(HiveId == record.GetHiveId());
        const ui32 hiveGen = record.GetHiveGeneration();
        if (hiveGen < HiveGeneration) {
            YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvReconnect - outdated");
            ctx.Send(sender, new TEvLocal::TEvStatus(TEvLocal::TEvStatus::StatusOutdated));
            return;
        }
        if (HivePipeClient) {
            NTabletPipe::CloseClient(ctx, HivePipeClient); // called automatically HandlePipeDestroyed(ctx);
        } else {
            HandlePipeDestroyed(ctx);
        }
    }

    void Handle(TEvLocal::TEvPing::TPtr &ev, const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvPing");
        const TActorId &sender = ev->Sender;
        const NKikimrLocal::TEvPing &record = ev->Get()->Record;
        Y_ABORT_UNLESS(HiveId == record.GetHiveId());

        const ui32 hiveGen = record.GetHiveGeneration();
        if (hiveGen < HiveGeneration) {
            YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvPing - outdated");
            ctx.Send(sender, new TEvLocal::TEvStatus(TEvLocal::TEvStatus::StatusOutdated));
            return;
        }

        if (HiveGeneration && hiveGen > HiveGeneration) {
            // The pipe may already be connecting to this Hive. Let it discard
            // an obsolete retry delay without interrupting that connection.
            HiveGeneration = hiveGen;
            // Report both starting and running tablets to the new Hive.
            Connected = false;
            if (HivePipeClient) {
                ctx.Send(HivePipeClient, new TEvTabletPipe::TEvClientUpdateGeneration(hiveGen, sender));
            }
        }

        if (!HivePipeClient) {
            TryToRegister(ctx);
            return;
        }

        if (hiveGen != HiveGeneration || sender != BootQueue) {
            HiveCapabilities.Clear();
        }
        if (record.HasCapabilities()) {
            HiveCapabilities.CopyFrom(record.GetCapabilities());
        }
        // Updates also apply while connected; an ordinary ping changes nothing.
        if (record.HasHiveSettings()) {
            UpdateSettings(record.GetHiveSettings(), ctx);
        }

        if (!Connected) {
            if (record.GetPurge()) {
                for (const auto &x : InbootTablets)
                    ctx.Send(x.second.Tablet, new TEvents::TEvPoisonPill());
                InbootTablets.clear();
                InbootTabletsByActor.clear();

                for (const auto &x : OnlineTablets) {
                    ctx.Send(x.second.Tablet, new TEvents::TEvPoisonPill());
                    if (x.first.second == 0) { // leader
                        RetainedCutHistory.erase(x.first.first);
                    }
                    ForgetTabletMemory(x.first, ctx);
                }
                OnlineTablets.clear();
                OnlineTabletsByActor.clear();
                UpdatedTabletMetrics.clear();
                TabletsCpuSum = TabletsMemSum = TabletsNetSum = 0;
            }

            ResourceProfiles = new TResourceProfiles;
            ResourceProfiles->LoadProfiles(record.GetConfig().GetResourceProfiles());

            // we send starting and running tablets
            TAutoPtr<TEvLocal::TEvSyncTablets> eventSyncTablets = new TEvLocal::TEvSyncTablets();
            for (const auto& pr : InbootTablets) {
                auto* tablet = eventSyncTablets->Record.AddInbootTablets();
                tablet->SetTabletId(pr.first.first);
                tablet->SetFollowerId(pr.first.second);
                tablet->SetGeneration(pr.second.Generation);
                tablet->SetBootMode(pr.second.BootMode);

                ctx.Send(pr.second.Tablet, new TEvTablet::TEvUpdateConfig(ResourceProfiles));
            }
            for (const auto& pr : OnlineTablets) {
                if (pr.second.IsPromoting) {
                    // StartPromotion already reported this follower as superseded and added its in-boot leader.
                    continue;
                }
                auto* tablet = eventSyncTablets->Record.AddOnlineTablets();
                tablet->SetTabletId(pr.first.first);
                tablet->SetFollowerId(pr.first.second);
                tablet->SetGeneration(pr.second.Generation);
                tablet->SetBootMode(pr.second.BootMode);

                ctx.Send(pr.second.Tablet, new TEvTablet::TEvUpdateConfig(ResourceProfiles));
            }
            NTabletPipe::SendData(ctx, HivePipeClient, eventSyncTablets.Release());

            Connected = true;
            if (HiveSettings.GetTrackResourceBrokerUsage()) {
                LastQueueUsageResend = TInstant::Zero(); // resend all queue usage with the next update
            } else {
                ResendQueueUsageZeros(); // sent by ScheduleSendTabletMetrics below
            }
            YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvPing: connected to hive");
            for (const auto& tabletEntries : RetainedCutHistory) {
                for (const auto& e : tabletEntries.second) {
                    NTabletPipe::SendData(ctx, HivePipeClient, new TEvTablet::TEvCutTabletHistory(e->Record));
                }
            }
        }

        HiveGeneration = hiveGen;
        if (sender != BootQueue) {
            LegacyPendingTabletMetrics.clear();
        }
        BootQueue = sender;

        // we send status of the 'local' to become online and available for new tablets
        SendStatusOk(ctx);

        ScheduleSendTabletMetrics(ctx);
    }

    void StartPromotion(TTabletId tabletId, TOnlineTabletEntry& followerEntry, ui32 suggestedGen, TInstant now) {
        TTabletId leaderId = LeaderId(tabletId);
        TTabletEntry& leaderEntry = InbootTablets[leaderId];
        followerEntry.IsPromoting = true;
        InbootTabletsByActor.erase(leaderEntry.Tablet);
        leaderEntry = followerEntry;
        InbootTabletsByActor[leaderEntry.Tablet] = leaderId;
        leaderEntry.From = now;
        leaderEntry.BootMode = NKikimrLocal::EBootMode::BOOT_MODE_LEADER;
        leaderEntry.Generation = suggestedGen;
        leaderEntry.PromotingFromFollower = tabletId.second;
    }

    void FinishPromotion(TTabletId tabletId, TTabletEntry& entry, const TActorContext& ctx) {
        TTabletId promotedTablet{tabletId.first, entry.PromotingFromFollower};
        ForgetTabletMemory(promotedTablet, ctx);
        UpdatedTabletMetrics.erase(promotedTablet);
        auto it = OnlineTablets.find(promotedTablet);
        if (it != OnlineTablets.end()) {
            SubtractFromTabletMetricsSums(it->second);
            EraseTablet(OnlineTablets, OnlineTabletsByActor, it);
        }
        entry.IsPromoting = false;
        entry.PromotingFromFollower = 0;
    }

    void Handle(TEvLocal::TEvBootTablet::TPtr &ev, const TActorContext &ctx) {
        NKikimrLocal::TEvBootTablet &record = ev->Get()->Record;
        TIntrusivePtr<TTabletStorageInfo> info(TabletStorageInfoFromProto(record.GetInfo()));
        info->HiveId = HiveId;
        TTabletId tabletId(info->TabletID, record.GetFollowerId());
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvBootTablet",
            {"tabletId", tabletId},
            {"bootMode", (record.HasBootMode() && record.GetBootMode() == NKikimrLocal::EBootMode::BOOT_MODE_FOLLOWER ? ".Follower" : ".Leader")},
            {"storage", info->ToString()});
        Y_ABORT_UNLESS(!info->Channels.empty() && !info->Channels[0].History.empty());
        auto tabletType = info->TabletType;
        Y_ABORT_UNLESS(tabletType != TTabletTypes::TypeInvalid);
        ui32 suggestedGen = record.GetSuggestedGeneration();

        if (ev->Sender != BootQueue) {
            YDB_LOG_NOTICE_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvBootTablet: unexpected sender",
                {"sender", ev->Sender});
            ctx.Send(ev->Sender, new TEvLocal::TEvTabletStatus(
                TEvLocal::TEvTabletStatus::StatusBootQueueUnknown, tabletId, suggestedGen));
            return;
        }

        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvBootTablet: booting tablet",
            {"tabletType", tabletType},
            {"tabletId", tabletId},
            {"suggestedGen", suggestedGen});

        TMap<TTabletTypes::EType, TLocalConfig::TTabletClassInfo>::const_iterator it = Config->TabletClassInfo.find(tabletType);
        if (it == Config->TabletClassInfo.end()) {
            YDB_LOG_ERROR_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvBootTablet: unknown tablet type",
                {"tabletType", tabletType},
                {"tabletId", tabletId});
            ctx.Send(ev->Sender, new TEvLocal::TEvTabletStatus(
                TEvLocal::TEvTabletStatus::StatusTypeUnknown, tabletId, suggestedGen));
            return;
        }

        {
            auto it = OnlineTablets.find(tabletId);
            if (it != OnlineTablets.end()) {
                if (it->second.BootMode == NKikimrLocal::EBootMode::BOOT_MODE_FOLLOWER
                        && record.GetBootMode() == NKikimrLocal::EBootMode::BOOT_MODE_LEADER) {
                    StartPromotion(tabletId, it->second, suggestedGen, ctx.Now());
                    ctx.Send(it->second.Tablet, new TEvTablet::TEvPromoteToLeader(suggestedGen, info));
                    MarkDeadTablet(it->first, 0, TEvLocal::TEvTabletStatus::StatusSupersededByLeader, TEvTablet::TEvTabletDead::ReasonError, ctx);
                    YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvBootTablet follower tablet promoted to leader",
                        {"tabletId", tabletId});
                    return;
                }
                ctx.Send(it->second.Tablet, new TEvTablet::TEvTabletStop(tabletId.first, TEvTablet::TEvTabletStop::ReasonStop));
                ForgetTabletMemory(it->first, ctx);
                UpdatedTabletMetrics.erase(tabletId);
                SubtractFromTabletMetricsSums(it->second);
                EraseTablet(OnlineTablets, OnlineTabletsByActor, it);
            }
        }

        if (record.GetBootMode() == NKikimrLocal::EBootMode::BOOT_MODE_LEADER && tabletId.second != 0) {
            YDB_LOG_WARN_CTX(ctx, "TLocalNodeRegistrar: unsuccessful attempt to promote follower",
                {"tabletId", tabletId},
                {"suggestedGen", suggestedGen});
            tabletId.second = 0; // we change tabletid to leader because it was unsuccessful attempt to boot leader, not a follower
            ctx.Send(ev->Sender, new TEvLocal::TEvTabletStatus(TEvLocal::TEvTabletStatus::StatusFailed, tabletId, suggestedGen));
            return;
        }

        TTabletEntry &entry = InbootTablets[tabletId];
        if (entry.Tablet && entry.Generation != suggestedGen) {
            ctx.Send(entry.Tablet, new TEvents::TEvPoisonPill());
        }

        entry.PendingMemoryReport.reset();
        InbootTabletsByActor.erase(entry.Tablet);
        TTabletSetupInfo *setupInfo = it->second.SetupInfo.Get();
        switch (record.GetBootMode()) {
        case NKikimrLocal::BOOT_MODE_LEADER:
            entry.Tablet = setupInfo->Tablet(info.Get(), ctx.SelfID, ctx, suggestedGen, ResourceProfiles, TxCacheQuota);
            CounterStartAttempts->Inc();
            break;
        case NKikimrLocal::BOOT_MODE_FOLLOWER:
            entry.Tablet = setupInfo->Follower(info.Get(), ctx.SelfID, ctx, tabletId.second, ResourceProfiles, TxCacheQuota);
            CounterFollowerAttempts->Inc();
            break;
        }

        InbootTabletsByActor[entry.Tablet] = tabletId;
        entry.Generation = suggestedGen;
        entry.From = ctx.Now();
        entry.TabletType = tabletType;
        entry.BootMode = record.GetBootMode();

        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvBootTablet tablet entry created",
            {"tabletId", tabletId});

        if (record.GetBootMode() == NKikimrLocal::BOOT_MODE_FOLLOWER) {
            MarkRunningTablet(tabletId, suggestedGen, ctx);
        }
    }

    void Handle(TEvLocal::TEvStopTablet::TPtr &ev, const TActorContext &ctx) {
        const NKikimrLocal::TEvStopTablet &record = ev->Get()->Record;
        Y_ABORT_UNLESS(record.HasTabletId());
        TTabletId tabletId(record.GetTabletId(), record.GetFollowerId());
        ui32 generation(record.GetGeneration());
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvStopTablet",
            {"tabletId", tabletId},
            {"generation", generation});

        auto onlineTabletIt = OnlineTablets.find(tabletId);
        if (onlineTabletIt != OnlineTablets.end()) {
            if (onlineTabletIt->second.IsPromoting) {
                // The follower is superseded. The same actor now handles the in-boot leader.
                return;
            }
            if (generation == 0 || onlineTabletIt->second.Generation <= generation) {
                ctx.Send(onlineTabletIt->second.Tablet, new TEvTablet::TEvTabletStop(tabletId.first, TEvTablet::TEvTabletStop::ReasonStop));
            }
        } else {
            auto inbootTabletIt = InbootTablets.find(tabletId);
            if (inbootTabletIt != InbootTablets.end()) {
                if (generation == 0 || inbootTabletIt->second.Generation <= generation) {
                    ctx.Send(inbootTabletIt->second.Tablet, new TEvTablet::TEvTabletStop(tabletId.first, TEvTablet::TEvTabletStop::ReasonStop));
                }
            }
        }
    }

    void Handle(TEvLocal::TEvDeadTabletAck::TPtr &ev, const TActorContext &ctx) {
        const NKikimrLocal::TEvDeadTabletAck &record = ev->Get()->Record;
        Y_ABORT_UNLESS(record.HasTabletId());
        TTabletId tabletId(record.GetTabletId(), record.GetFollowerId());
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvLocal::TEvDeadTabletAck",
            {"tabletId", tabletId});
    }

    void Handle(TEvLocal::TEvTabletMetrics::TPtr& ev, const TActorContext& ctx) {
        TEvLocal::TEvTabletMetrics* msg = ev->Get();
        const TTabletId tabletId(msg->TabletId, msg->FollowerId);
        auto it = OnlineTablets.find(tabletId);
        if (it != OnlineTablets.end()) {
            // Executor and user-tablet actors may both send metrics. The stable system
            // tablet identifies the incarnation even while an old instance stops gracefully.
            if (TabletMemoryHostEnabled && msg->SystemTablet && msg->SystemTablet != it->second.Tablet) {
                return;
            }
            const auto& metrics(msg->ResourceValues);
            const bool hiveMetrics = metrics.HasCPU() || metrics.HasMemory() || metrics.HasNetwork() ||
                metrics.HasStorage() || metrics.GroupReadThroughputSize() || metrics.GroupWriteThroughputSize() ||
                metrics.GroupReadIopsSize() || metrics.GroupWriteIopsSize() || metrics.NamedResourcesSize();
            if (metrics.HasCPU()) {
                TabletsCpuSum += metrics.GetCPU() - it->second.AccountedCpu;
                it->second.AccountedCpu = metrics.GetCPU();
                it->second.ResourceValues.SetCPU(metrics.GetCPU());
            }
            if (metrics.HasMemory()) {
                TabletsMemSum += metrics.GetMemory() - it->second.AccountedMem;
                it->second.AccountedMem = metrics.GetMemory();
                it->second.ResourceValues.SetMemory(metrics.GetMemory());
            }
            if (metrics.HasNetwork()) {
                TabletsNetSum += metrics.GetNetwork() - it->second.AccountedNet;
                it->second.AccountedNet = metrics.GetNetwork();
                it->second.ResourceValues.SetNetwork(metrics.GetNetwork());
            }
            if (metrics.HasStorage()) {
                it->second.ResourceValues.SetStorage(metrics.GetStorage());
            }
            if (metrics.GroupReadThroughputSize() > 0) {
                it->second.ResourceValues.ClearGroupReadThroughput();
                for (const auto& v : metrics.GetGroupReadThroughput()) {
                    it->second.ResourceValues.AddGroupReadThroughput()->CopyFrom(v);
                }
            }
            if (metrics.GroupWriteThroughputSize() > 0) {
                it->second.ResourceValues.ClearGroupWriteThroughput();
                for (const auto& v : metrics.GetGroupWriteThroughput()) {
                    it->second.ResourceValues.AddGroupWriteThroughput()->CopyFrom(v);
                }
            }
            if (metrics.GroupReadIopsSize() > 0) {
                it->second.ResourceValues.ClearGroupReadIops();
                for (const auto& v : metrics.GetGroupReadIops()) {
                    it->second.ResourceValues.AddGroupReadIops()->CopyFrom(v);
                }
            }
            if (metrics.GroupWriteIopsSize() > 0) {
                it->second.ResourceValues.ClearGroupWriteIops();
                for (const auto& v : metrics.GetGroupWriteIops()) {
                    it->second.ResourceValues.AddGroupWriteIops()->CopyFrom(v);
                }
            }
            for (const auto& v : metrics.GetNamedResources()) {
                SetNamedResource(it->second.ResourceValues, v.GetName(), v.GetValue(), v.GetTransferable());
            }
            UpdateTabletMemory(tabletId, msg->Executor, it->second.TabletType, msg->TabletMemoryReport, ctx);
            // Owner-only updates must not dirty cached placement metrics awaiting a Hive ack.
            if (!hiveMetrics) {
                return;
            }
            if (!TabletMetricsAckCookiesSupported) {
                auto [legacy, inserted] = LegacyPendingTabletMetrics.emplace(tabletId, 1);
                if (!inserted) {
                    legacy->second = 2;
                }
            }
            auto uit = UpdatedTabletMetrics.find(tabletId);
            if (uit == UpdatedTabletMetrics.end()) {
                UpdatedTabletMetrics.emplace(tabletId, TUpdatedTabletMetrics{});
            } else if (uit->second.InFlight) {
                uit->second.UpdatedAfterSend = true;
            }
            if (Connected) {
                ScheduleSendTabletMetrics(ctx);
            }
        } else if (TabletMemoryHostEnabled && msg->Executor && msg->TabletMemoryReport && msg->SystemTablet) {
            const auto inboot = InbootTablets.find(tabletId);
            if (inboot != InbootTablets.end() && inboot->second.Tablet == msg->SystemTablet) {
                // Owner reports can arrive before readiness via the system tablet.
                // Keep only this incarnation's latest report until it is online.
                inboot->second.PendingMemoryReport = TPendingMemoryReport{msg->Executor, *msg->TabletMemoryReport};
            }
        }
    }

    void Handle(TEvPrivate::TEvSendTabletMetrics::TPtr& ev, const TActorContext& ctx) {
        if (ev->Get()->Generation != TabletMetricsScheduleGeneration || TabletMetricsInFlightCookie != 0) {
            return;
        }
        if (Connected) {
            TAutoPtr<TEvHive::TEvTabletMetrics> event = new TEvHive::TEvTabletMetrics;
            NKikimrHive::TEvTabletMetrics& record = event->Record;
            for (auto it = UpdatedTabletMetrics.begin(); it != UpdatedTabletMetrics.end();) {
                if (!OnlineTablets.contains(it->first)) {
                    it = UpdatedTabletMetrics.erase(it);
                    continue;
                }
                AddTabletMetrics(it->first, record);
                if (!TabletMetricsAckCookiesSupported) {
                    LegacyPendingTabletMetrics.emplace(it->first, 1);
                }
                it->second.InFlight = true;
                it->second.UpdatedAfterSend = false;
                ++it;
            }
            if (UserPoolUsage != 0) {
                record.MutableTotalResourceUsage()->SetCPU(UserPoolUsage);
            }
            if (MemUsage != 0) {
                record.MutableTotalResourceUsage()->SetMemory(MemUsage);
            }
            record.SetTotalNodeUsage(NodeUsage);
            record.SetTotalNodeCpuUsage(CpuUsage);
            FillResourceMaximum(record.MutableResourceMaximum());
            if (NodeUsageCounters) {
                TNodeUsageCounters& c = *NodeUsageCounters;
                const NKikimrTabletBase::TMetrics& maximum = record.GetResourceMaximum();
                c.NodeUsagePercent->Set(NodeUsage * 100);
                c.NodeCpuUsagePercent->Set(CpuUsage * 100);
                c.NodeUserPoolUsageUs->Set(UserPoolUsage);
                c.NodeUserPoolLimitUs->Set(UserPoolLimit);
                c.NodeUsageUserPoolPercent->Set(Percent(UserPoolUsage, maximum.GetCPU()));
                c.NodeMemUsageBytes->Set(MemUsage);
                c.NodeMemLimitBytes->Set(MemLimit);
                c.NodeUsageMemPercent->Set(Percent(MemUsage, maximum.GetMemory()));
                c.TabletsUsageCpuUs->Set(TabletsCpuSum);
                c.TabletsUsageMemBytes->Set(TabletsMemSum);
                c.TabletsUsageNetBytesPerSec->Set(TabletsNetSum);
                c.TabletsUsageCpuPercent->Set(Percent(TabletsCpuSum, maximum.GetCPU()));
                c.TabletsUsageMemPercent->Set(Percent(TabletsMemSum, maximum.GetMemory()));
                c.TabletsUsageNetPercent->Set(Percent(TabletsNetSum, maximum.GetNetwork()));
            }
            TabletMetricsInFlightCookie = ++NextTabletMetricsCookie;
            Y_ABORT_UNLESS(TabletMetricsInFlightCookie != 0);
            NTabletPipe::SendData(ctx, HivePipeClient, event.Release(), TabletMetricsInFlightCookie);
            SendTabletMetricsTime = ctx.Now();
        } else {
            SendTabletMetricsInProgress = false;
        }
    }

    void ScheduleSendTabletMetrics(const TActorContext& ctx) {
        if (!SendTabletMetricsInProgress) {
            TDuration schedulePeriod = LastSendTabletMetricsDuration * 2 + TABLET_METRICS_BATCH_INTERVAL;
            schedulePeriod = Max(schedulePeriod, TABLET_METRICS_BATCH_INTERVAL);
            schedulePeriod = Min(schedulePeriod, TDuration::Seconds(60));
            ctx.Schedule(schedulePeriod, new TEvPrivate::TEvSendTabletMetrics(++TabletMetricsScheduleGeneration));
            SendTabletMetricsInProgress = true;
        }
    }

    void AddTabletMetrics(TTabletId tabletId, NKikimrHive::TEvTabletMetrics& record) {
        auto it = OnlineTablets.find(tabletId);
        if (it != OnlineTablets.end()) {
            TOnlineTabletEntry& tablet = it->second;
            auto& metrics = *record.AddTabletMetrics();
            metrics.SetTabletID(tabletId.first);
            metrics.SetFollowerID(tabletId.second);
            metrics.MutableResourceUsage()->MergeFrom(tablet.ResourceValues);
        }
    }

    // a tablet leaves OnlineTablets: its last reported metrics leave the sums
    void SubtractFromTabletMetricsSums(const TOnlineTabletEntry& tablet) {
        TabletsCpuSum -= tablet.AccountedCpu;
        TabletsMemSum -= tablet.AccountedMem;
        TabletsNetSum -= tablet.AccountedNet;
    }

    void Handle(TEvLocal::TEvTabletMetricsAck::TPtr& ev, const TActorContext& ctx) {
        TEvLocal::TEvTabletMetricsAck* msg = ev->Get();
        if (TabletMetricsInFlightCookie == 0 || ev->Sender != BootQueue) {
            return;
        }
        const bool versioned = ev->Cookie != 0;
        if (versioned ? ev->Cookie != TabletMetricsInFlightCookie : TabletMetricsAckCookiesSupported) {
            return;
        }
        if (versioned && !TabletMetricsAckCookiesSupported) {
            TabletMetricsAckCookiesSupported = true;
            LegacyPendingTabletMetrics.clear();
        }
        auto size = msg->Record.TabletIdSize();
        Y_ABORT_UNLESS(msg->Record.FollowerIdSize() == size);
        for (decltype(size) i = 0; i < size; ++i) {
            TTabletId tabletId(msg->Record.GetTabletId(i), msg->Record.GetFollowerId(i));
            bool clear = false;
            if (!versioned) {
                auto legacy = LegacyPendingTabletMetrics.find(tabletId);
                if (legacy == LegacyPendingTabletMetrics.end()) {
                    continue;
                }
                clear = --legacy->second == 0;
                if (clear) {
                    LegacyPendingTabletMetrics.erase(legacy);
                }
            }
            auto uit = UpdatedTabletMetrics.find(tabletId);
            if (uit == UpdatedTabletMetrics.end() || !uit->second.InFlight) {
                continue;
            }
            auto& state = uit->second;
            state.InFlight = false;
            if (versioned) {
                clear = !state.UpdatedAfterSend;
            }
            if (clear) {
                UpdatedTabletMetrics.erase(uit);
                auto it = OnlineTablets.find(tabletId);
                if (it != OnlineTablets.end()) {
                    it->second.ResourceValues.Clear();
                }
            }
        }
        // A partial/empty ACK leaves unacknowledged snapshots pending for retry.
        for (auto& [_, state] : UpdatedTabletMetrics) {
            state.InFlight = false;
        }
        TabletMetricsInFlightCookie = 0;
        LastSendTabletMetricsDuration = ctx.Now() - SendTabletMetricsTime;
        SendTabletMetricsInProgress = false;
        if (!UpdatedTabletMetrics.empty()) {
            ScheduleSendTabletMetrics(ctx);
        }
    }

    void Handle(TEvPrivate::TEvUpdateSystemUsage::TPtr&, const TActorContext&) {
        static constexpr auto REQUIRED_FIELDS = std::to_array<i32>({
            NKikimrWhiteboard::TSystemStateInfo::kNumberOfCpusFieldNumber,
            NKikimrWhiteboard::TSystemStateInfo::kPoolStatsFieldNumber,
            NKikimrWhiteboard::TSystemStateInfo::kCoresUsedFieldNumber,
            NKikimrWhiteboard::TSystemStateInfo::kCoresTotalFieldNumber,
            NKikimrWhiteboard::TSystemStateInfo::kMemoryUsedInAllocFieldNumber,
            NKikimrWhiteboard::TSystemStateInfo::kMemoryLimitFieldNumber,
            NKikimrWhiteboard::TSystemStateInfo::kSharedCacheStatsFieldNumber,
        });
        auto req = std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvSystemStateRequest>();
        req->Record.MutableFieldsRequired()->Assign(REQUIRED_FIELDS.begin(), REQUIRED_FIELDS.end());
        Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(SelfId().NodeId()), req.release());
        if (HiveSettings.GetTrackResourceBrokerUsage()) {
            Send(NResourceBroker::MakeResourceBrokerID(), new NResourceBroker::TEvResourceBroker::TEvQueueUsageRequest());
        }
        Schedule(UPDATE_SYSTEM_USAGE_INTERVAL, new TEvPrivate::TEvUpdateSystemUsage());
    }

    // Queues the usage of a resource broker queue by an online tablet to be sent to Hive
    bool ReportQueueUsage(const TTabletId& tabletId, const TString& name, const TQueueUsageValue& value) {
        auto it = OnlineTablets.find(tabletId);
        if (it == OnlineTablets.end()) {
            return false;
        }
        SetNamedResource(it->second.ResourceValues, name, value.Value, value.Transferable);
        // same bookkeeping as for TEvTabletMetrics
        if (!TabletMetricsAckCookiesSupported) {
            auto [legacy, inserted] = LegacyPendingTabletMetrics.emplace(tabletId, 1);
            if (!inserted) {
                legacy->second = 2;
            }
        }
        auto uit = UpdatedTabletMetrics.find(tabletId);
        if (uit == UpdatedTabletMetrics.end()) {
            UpdatedTabletMetrics.emplace(tabletId, TUpdatedTabletMetrics{});
        } else if (uit->second.InFlight) {
            uit->second.UpdatedAfterSend = true;
        }
        return true;
    }

    // While the tracking is disabled, the zeros it left are resent on every connect (instead of the periodic
    // resend): Hive acks metrics before it persists named resources (TTxProcessTabletMetrics), so a zero acked
    // just before a Hive restart may be lost, and nothing else would ever repair it.
    void ResendQueueUsageZeros() {
        std::erase_if(ReportedQueueUsage, [&](const auto& item) { return !OnlineTablets.contains(item.first); });
        for (const auto& [tabletId, reported] : ReportedQueueUsage) {
            for (const auto& [name, value] : reported) {
                ReportQueueUsage(tabletId, name, value);
            }
        }
    }

    void Handle(NResourceBroker::TEvResourceBroker::TEvQueueUsageResponse::TPtr& ev, const TActorContext& ctx) {
        if (!HiveSettings.GetTrackResourceBrokerUsage()) {
            return; // requested before the tracking was disabled
        }
        const auto& queues = ev->Get()->Queues;

        TMap<TString, ui64> queueLimits;
        std::unordered_map<TTabletId, THashMap<TString, TQueueUsageValue>> currentUsage;
        for (const auto& queue : queues) {
            TString name = NResourceBroker::MakeQueueResourceName(queue.Name);
            if (queue.Limit != Max<ui64>()) {
                queueLimits[name] = queue.Limit;
            }
            for (const auto& tablet : queue.Tablets) {
                TTabletId tabletId(tablet.TabletId, tablet.FollowerId);
                if (!OnlineTablets.contains(tabletId)) {
                    continue; // will be reported once the tablet is online
                }
                currentUsage[tabletId][name] = TQueueUsageValue{
                    .Value = tablet.Waiting + tablet.Running,
                    .Transferable = tablet.Running == 0, // a move would restart running tasks
                };
            }
        }

        if (queueLimits != QueueLimits) {
            QueueLimits = std::move(queueLimits);
            YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar: resource broker queue limits changed");
            if (Connected) {
                SendStatusOk(ctx);
            }
        }

        bool changed = false;
        auto reportChange = [&](const TTabletId& tabletId, const TString& name, const TQueueUsageValue& value) {
            changed |= ReportQueueUsage(tabletId, name, value);
        };

        // Tablets which went offline are forgotten, see also the (re)start of a tablet
        std::erase_if(ReportedQueueUsage, [&](const auto& item) { return !OnlineTablets.contains(item.first); });

        // Usage which disappeared becomes zero, but the name stays for the resend
        for (auto& [tabletId, reported] : ReportedQueueUsage) {
            auto current = currentUsage.find(tabletId);
            for (auto& [name, value] : reported) {
                if (current == currentUsage.end() || !current->second.contains(name)) {
                    if (value != TQueueUsageValue{}) {
                        value = TQueueUsageValue{};
                        reportChange(tabletId, name, value);
                    }
                }
            }
        }

        // New and changed usage
        for (auto& [tabletId, usage] : currentUsage) {
            auto& reported = ReportedQueueUsage[tabletId];
            for (auto& [name, value] : usage) {
                auto& prev = reported[name];
                if (prev != value) {
                    prev = value;
                    reportChange(tabletId, name, value);
                }
            }
        }

        // Periodic resend of everything, including zeros
        if (Connected && ctx.Now() - LastQueueUsageResend >= QUEUE_USAGE_RESEND_INTERVAL) {
            LastQueueUsageResend = ctx.Now();
            for (const auto& [tabletId, reported] : ReportedQueueUsage) {
                for (const auto& [name, value] : reported) {
                    reportChange(tabletId, name, value);
                }
            }
        }

        if (changed && Connected) {
            ScheduleSendTabletMetrics(ctx);
        }
    }

    void Handle(NNodeWhiteboard::TEvWhiteboard::TEvSystemStateResponse::TPtr& ev, const TActorContext& ctx) {
        const NKikimrWhiteboard::TEvSystemStateResponse& record = ev->Get()->Record;
        if (!record.GetSystemStateInfo().empty()) {
            const NKikimrWhiteboard::TSystemStateInfo& info = record.GetSystemStateInfo(0);

            // NumberOfCpus is the whole machine when no cgroup CPU quota is visible, while the actor system may be
            // configured for fewer cores (CoresTotal). The threads may also outnumber the CPUs, so take the lesser.
            ui32 availableCores = info.GetNumberOfCpus();
            if (info.GetCoresTotal() != 0 && (availableCores == 0 || info.GetCoresTotal() < availableCores)) {
                availableCores = info.GetCoresTotal();
            }
            if (availableCores != 0) {
                double coresUsed = 0;
                if (info.HasCoresUsed()) {
                    coresUsed = info.GetCoresUsed();
                } else {
                    for (const auto& poolInfo : info.poolstats()) {
                        coresUsed += poolInfo.usage() * poolInfo.limit();
                    }
                }
                CpuUsage = coresUsed / availableCores;
            }

            if (static_cast<ui32>(info.PoolStatsSize()) > AppData()->UserPoolId) {
                const auto& poolStats(info.GetPoolStats(AppData()->UserPoolId));
                UserPoolLimit = poolStats.limit() * 1'000'000; // microseconds
                UserPoolUsage = poolStats.usage() * UserPoolLimit; // microseconds
            }

            // Note: we use allocated memory because MemoryUsed(AnonRSS) has lag
            if (info.HasMemoryUsedInAlloc()) {
                MemUsage = info.GetMemoryUsedInAlloc();
                if (HiveSettings.GetExcludeSharedCacheFromNodeMemoryUsage()) {
                    const ui64 sharedCache = info.GetSharedCacheStats().GetUsedBytes();
                    MemUsage -= std::min(MemUsage, sharedCache);
                }
            }

            double usage = 0;

            if (info.HasMemoryLimit()) {
                if (MemLimit != info.GetMemoryLimit()) {
                    MemLimit = info.GetMemoryLimit();
                    YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar: memory limit changed");
                    if (Connected) {
                        SendStatusOk(ctx);
                    }
                }
                usage = static_cast<double>(MemUsage) / MemLimit;
            }

            TVector<TString> poolsToMonitorForUsage = SplitString(AppData()->HiveConfig.GetPoolsToMonitorForUsage(), ",");

            for (const auto& poolInfo : info.poolstats()) {
                if (Find(poolsToMonitorForUsage, poolInfo.GetName()) != poolsToMonitorForUsage.end()) {
                    usage = std::max(usage, poolInfo.usage());
                }
            }

            NodeUsage = usage;

            ScheduleSendTabletMetrics(ctx);
        }
    }

    void Handle(TEvLocal::TEvAlterTenant::TPtr &ev, const TActorContext &ctx) {
        auto &info = ev->Get()->TenantInfo;
        ResourceLimit = info.ResourceLimit;

        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar: updated resource limit",
            {"resourceLimit", ResourceLimit.ShortDebugString()});

        UpdateCacheQuota();

        SendStatusOk(ctx);
    }

    void MarkRunningTablet(TTabletId tabletId, ui32 generation, const TActorContext& ctx) {
        auto inbootIt = InbootTablets.find(tabletId);
        if (inbootIt == InbootTablets.end())
            return;
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar: tablet marked as running",
            {"tabletId", tabletId},
            {"generation", generation});
        NTabletPipe::SendData(ctx, HivePipeClient, new TEvLocal::TEvTabletStatus(TEvLocal::TEvTabletStatus::StatusOk, tabletId, generation));
        if (inbootIt->second.IsPromoting) {
            FinishPromotion(tabletId, inbootIt->second, ctx);
        }
        auto& entry = inbootIt->second;
        if (entry.PendingMemoryReport) {
            UpdateTabletMemory(tabletId, entry.PendingMemoryReport->Executor, entry.TabletType,
                entry.PendingMemoryReport->Report, ctx);
            entry.PendingMemoryReport.reset();
        }
        auto [onlineIt, inserted] = OnlineTablets.emplace(tabletId, inbootIt->second);
        if (inserted) {
            OnlineTabletsByActor[onlineIt->second.Tablet] = tabletId;
        }
        EraseTablet(InbootTablets, InbootTabletsByActor, inbootIt);
        // Hive only has estimates for a (re)started tablet until it is reported, so everything has to be reported again
        ReportedQueueUsage.erase(tabletId);
    }

    void Handle(TEvTablet::TEvRestored::TPtr &ev, const TActorContext&) {
        TEvTablet::TEvRestored *msg = ev->Get();

        if (msg->Follower) // ignore follower notifications
            return;

        CounterRestored->Inc(); // always update counter for every tablet, even out-of-date ones. it's about tracking not resource allocation
    }

    void Handle(TEvTablet::TEvReady::TPtr &ev, const TActorContext &ctx) {
        TEvTablet::TEvReady *msg = ev->Get();

        const auto tabletId = msg->TabletID;
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Handle TEvTablet::TEvReady: tablet ready",
            {"tabletId", tabletId},
            {"generation", msg->Generation});
        auto inbootIt = FindTabletByActor(InbootTablets, InbootTabletsByActor, ev->Sender);
        if (inbootIt == InbootTablets.end())
            return;
        TTabletEntry &entry = inbootIt->second;
        if (msg->Generation < entry.Generation) {
            YDB_LOG_WARN_CTX(ctx, "TLocalNodeRegistrar::Handle TEvTablet::TEvReady: unexpected generation, ignored",
                {"tabletId", tabletId},
                {"generation", msg->Generation},
                {"expectedGeneration", entry.Generation});
            return;
        }
        MarkRunningTablet(inbootIt->first, msg->Generation, ctx);
    }

    void Handle(TEvTablet::TEvCutTabletHistory::TPtr &ev, const TActorContext &ctx) {
        const auto& record = ev->Get()->Record;
        const ui64 tabletId = record.GetTabletID();
        const ui32 channel = record.GetChannel();
        const ui32 fromGen = record.GetFromGeneration();
        auto& entries = RetainedCutHistory[tabletId];
        auto* existing = FindIfPtr(entries, [&](const TCutHistoryEvent& e) {
            return e->Record.GetChannel() == channel && e->Record.GetFromGeneration() == fromGen;
        });
        if (Connected) {
            // Keep a copy for future reconnects; the original goes to Hive now.
            auto copy = std::make_unique<TEvTablet::TEvCutTabletHistory>(record);
            if (existing) {
                *existing = std::move(copy);
            } else if (entries.size() < MaxRetainedCutHistoryPerTablet) {
                entries.push_back(std::move(copy));
            } else {
                // The per-tablet buffer is capped because the tuple space is sender-controlled.
                // On overflow the copy is not retained; the cut reaches Hive this time but will
                // not be replayed on reconnect, so it must be re-derived after tablet restart.
                YDB_LOG_WARN_CTX(ctx, "TLocalNodeRegistrar: retained cut-history overflow, dropping",
                    {"tabletId", tabletId},
                    {"channel", channel},
                    {"fromGeneration", fromGen});
            }
            NTabletPipe::SendData(ctx, HivePipeClient, ev.Get()->Release().Release());
        } else {
            // Not connected: move the event directly into the store (zero copy).
            auto owned = TCutHistoryEvent(ev.Get()->Release().Release());
            if (existing) {
                *existing = std::move(owned);
            } else if (entries.size() < MaxRetainedCutHistoryPerTablet) {
                entries.push_back(std::move(owned));
            } else {
                // The per-tablet buffer is capped because the tuple space is sender-controlled.
                // On overflow the request is dropped with a warning; the cut for this
                // (channel, fromGeneration) entry is delivered to Hive only after the tablet
                // restarts and re-derives it.
                YDB_LOG_WARN_CTX(ctx, "TLocalNodeRegistrar: retained cut-history overflow, dropping",
                    {"tabletId", tabletId},
                    {"channel", channel},
                    {"fromGeneration", fromGen});
            }
        }
    }

    void Handle(TEvTablet::TEvTabletDead::TPtr &ev, const TActorContext &ctx) {
        TEvTablet::TEvTabletDead *msg = ev->Get();
        const auto tabletId = msg->TabletID;
        const ui32 generation = msg->Generation;
        // a poison pill is a requested stop and a demotion happens when a new instance takes over (e.g. on a tablet move),
        // any other reason is a failure worth seeing in the node's log
        const bool regularDeath = msg->Reason == TEvTablet::TEvTabletDead::ReasonPill
            || msg->Reason == TEvTablet::TEvTabletDead::ReasonDemotedByStateStorage
            || msg->Reason == TEvTablet::TEvTabletDead::ReasonDemotedByBlobStorage;
        YDB_LOG_CTX(ctx, regularDeath ? PRI_DEBUG : PRI_NOTICE, "Tablet is dead",
            {"nodeId", ctx.SelfID.NodeId()},
            {"tabletId", tabletId},
            {"generation", generation},
            {"reason", msg->Reason});

        switch (msg->Reason) {
        case TEvTablet::TEvTabletDead::ReasonBootLocked:
            CounterCancelLocked->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonBootSSTimeout:
            CounterCancelSSTimeout->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonBootRace:
            CounterCancelRace->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonBootBSError:
            CounterCancelBootBSError->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonBootSuggestOutdated:
            CounterCancelOutdated->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonBootSSError:
            CounterCancelBootSSError->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonPill:
            CounterCancelPoisonPill->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonDemotedByStateStorage:
            CounterCancelDemotedBySS->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonBSError:
            CounterCancelBSError->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonInconsistentCommit:
            CounterCancelInconsistentCommit->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonIsolated:
            CounterCancelIsolated->Inc();
            break;
        case TEvTablet::TEvTabletDead::ReasonDemotedByBlobStorage:
            CounterCancelDemotedByBS->Inc();
            break;
        default:
            CounterCancelUnknownReason->Inc();
            break;
        }

        // known tablets should be in online-tablets or in inboot-tablets (with correct generation).
        auto onlineIt = FindTabletByActor(OnlineTablets, OnlineTabletsByActor, ev->Sender);
        if (onlineIt != OnlineTablets.end()) { // from online list
            MarkDeadTablet(onlineIt->first, generation, TEvLocal::TEvTabletStatus::StatusFailed, msg->Reason, ctx);
            if (onlineIt->second.IsPromoting) {
                TTabletId leader = LeaderId(onlineIt->first);
                auto inbootIt = InbootTablets.find(leader);
                if (inbootIt != InbootTablets.end()) {
                    MarkDeadTablet(leader, inbootIt->second.Generation, TEvLocal::TEvTabletStatus::StatusFailed, msg->Reason, ctx);
                    EraseTablet(InbootTablets, InbootTabletsByActor, inbootIt);
                }
            }
            if (onlineIt->first.second == 0) { // leader
                RetainedCutHistory.erase(onlineIt->first.first);
            }
            ForgetTabletMemory(onlineIt->first, ctx);
            UpdatedTabletMetrics.erase(onlineIt->first);
            SubtractFromTabletMetricsSums(onlineIt->second);
            EraseTablet(OnlineTablets, OnlineTabletsByActor, onlineIt);
            UpdateEstimate();
            return;
        }

        auto inbootIt = FindTabletByActor(InbootTablets, InbootTabletsByActor, ev->Sender);
        if (inbootIt != InbootTablets.end() && inbootIt->second.Generation <= generation) {
            MarkDeadTablet(inbootIt->first, generation, TEvLocal::TEvTabletStatus::StatusBootFailed, msg->Reason, ctx);
            if (inbootIt->first.second == 0) { // leader
                RetainedCutHistory.erase(inbootIt->first.first);
            }
            EraseTablet(InbootTablets, InbootTabletsByActor, inbootIt);
            return;
        }

        // deprecated tablet, we don't care
    }

    void HandlePoison(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::HandlePoison");
        Die(ctx);
    }

    void HandleDrainNodeResult(TEvHive::TEvDrainNodeResult::TPtr &ev, const TActorContext &ctx) {
        YDB_LOG_NOTICE_CTX(ctx, "TLocalNodeRegistrar: drain node result received",
            {"onlineTabletCount", OnlineTablets.size()});
        Y_ABORT_UNLESS(SentDrainNode);
        Y_UNUSED(ev);
        UpdateEstimate();
        if (!DrainResultReceived) {
            DrainResultReceived = true;
            LastDrainRequest->OnReceive();
        }
    }

    void UpdateEstimate() {
        if (SentDrainNode) {
            i32 diff = static_cast<i32>(OnlineTablets.size()) - PrevEstimate;
            PrevEstimate = OnlineTablets.size();
            LastDrainRequest->UpdateEstimate(diff);
        }
    }

    void HandleDrainTimeout(TEvPrivate::TEvLocalDrainTimeout::TPtr &ev, const TActorContext& ctx) {
        YDB_LOG_NOTICE_CTX(ctx, "TLocalNodeRegistrar: drain node result timed out",
            {"onlineTabletCount", OnlineTablets.size()});
        Y_ABORT_UNLESS(SentDrainNode);
        Y_UNUSED(ev);
        UpdateEstimate();
        if (!DrainResultReceived) {
            DrainResultReceived = true;
            LastDrainRequest->OnReceive();
        }
    }

    void SendDrain(const TActorContext &ctx) {
        YDB_LOG_NOTICE_CTX(ctx, "TLocalNodeRegistrar: send drain node request",
            {"hiveId", HiveId},
            {"onlineTabletCount", OnlineTablets.size()});
        SentDrainNode = true;
        LastDrainRequest->OnSend();
        UpdateEstimate();
        NTabletPipe::SendData(ctx, HivePipeClient, new TEvHive::TEvDrainNode(SelfId().NodeId()));
        ctx.Schedule(Config->DrainNodeTimeout, new TEvPrivate::TEvLocalDrainTimeout());
    }

    void HandleDrain(TEvLocal::TEvLocalDrainNode::TPtr &ev, const TActorContext &ctx) {
        if (!HivePipeClient) {
            TryToRegister(ctx);
        }

        if (!SentDrainNode) {
            LastDrainRequest = ev->Get()->DrainProgress;
            SendDrain(ctx);
            LastDrainRequest->OnReceive();
        } else {
            ev->Get()->DrainProgress->OnReceive();
        }
    }

    void HandleInit(TEvLocal::TEvLocalDrainNode::TPtr &ev, const TActorContext&) {
        LastDrainRequest = ev->Get()->DrainProgress;
        LastDrainRequest->OnReceive();
    }

    void Handle(TEvNodeWardenStorageConfig::TPtr &ev, const TActorContext &ctx) {
        auto bridgeInfo = ev->Get()->BridgeInfo;
        if (bridgeInfo == nullptr) {
            // There will be an update with bridge info later
            return;
        }
        auto pileInfo = bridgeInfo->SelfNodePile;
        if (pileInfo) {
            BridgePileId = pileInfo->BridgePileId;
        }
        TryToRegister(ctx);
        if (LastDrainRequest) {
            SendDrain(ctx);
        }
        Send(SelfId(), new TEvPrivate::TEvUpdateSystemUsage());
        RegisterInMemoryController(ctx);
        Become(&TThis::StateWork);
    }

    void UpdateCacheQuota() {
        ui64 mem = ResourceLimit.GetMemory();
        if (mem)
            TxCacheQuota->ChangeQuota(mem / 4);
        else
            TxCacheQuota->ChangeQuota(Max<i64>());
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::LOCAL_ACTOR;
    }

    TLocalNodeRegistrar(const TActorId &owner, ui64 hiveId, TVector<TSubDomainKey> servicedDomains,
                        const NKikimrTabletBase::TMetrics &resourceLimit, TIntrusivePtr<TLocalConfig> config,
                        ::NMonitoring::TDynamicCounterPtr counters)
        : Owner(owner)
        , HiveId(hiveId)
        , ServicedDomains(std::move(servicedDomains))
        , Connected(false)
        , Config(config)
        , HiveGeneration(0)
        , SendTabletMetricsInProgress(false)
        , ResourceLimit(resourceLimit)
        , Counters(counters)
    {
        Y_ABORT_UNLESS(!ServicedDomains.empty());
        TxCacheQuota = new TSharedQuota(Counters->GetCounter("UsedTxDataCache"),
                                        Counters->GetCounter("TxDataCacheSize"));

        LocalNodeCounters = Counters->GetSubgroup("node_id", ToString(Owner.NodeId()));
        CounterStartAttempts = LocalNodeCounters->GetCounter("Local_StartAttempts", true);
        CounterFollowerAttempts = LocalNodeCounters->GetCounter("Local_FollowerAttempts", true);
        CounterRestored = LocalNodeCounters->GetCounter("Local_Restored", true);
        CounterCancelLocked = LocalNodeCounters->GetCounter("Local_CancelLocked", true);
        CounterCancelSSTimeout = LocalNodeCounters->GetCounter("Local_CancelSSTimeout", true);
        CounterCancelRace = LocalNodeCounters->GetCounter("Local_CancelRace", true);
        CounterCancelBootBSError = LocalNodeCounters->GetCounter("Local_CancelBootBSError", true);
        CounterCancelOutdated = LocalNodeCounters->GetCounter("Local_CancelOutdated", true);
        CounterCancelBootSSError = LocalNodeCounters->GetCounter("Local_CancelBootSSError", true);
        CounterCancelPoisonPill = LocalNodeCounters->GetCounter("Local_CancelPoisonPill", true);
        CounterCancelDemotedBySS = LocalNodeCounters->GetCounter("Local_CancelDemotedBySS", true);
        CounterCancelBSError = LocalNodeCounters->GetCounter("Local_CancelBSError", true);
        CounterCancelInconsistentCommit = LocalNodeCounters->GetCounter("Local_CancelInconsistentCommit", true);
        CounterCancelIsolated = LocalNodeCounters->GetCounter("Local_CancelIsolated", true);
        CounterCancelDemotedByBS = LocalNodeCounters->GetCounter("Local_CancelDemotedByBS", true);
        CounterCancelUnknownReason = LocalNodeCounters->GetCounter("Local_CancelUnknownReason", true);

        UpdateCacheQuota();
    }

    void Bootstrap(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TLocalNodeRegistrar::Bootstrap");
        StartTime = ctx.Now();
        TabletMemoryHostEnabled = AppData(ctx)->FeatureFlags.GetEnableTabletMemoryHost();
        const TActorId wardenId = MakeBlobStorageNodeWardenID(SelfId().NodeId());
        if (IsBridgeMode(ctx)) {
            Send(wardenId, new TEvNodeWardenQueryStorageConfig(true));
            Become(&TThis::StateInit);
        } else {
            TryToRegister(ctx);
            Send(SelfId(), new TEvPrivate::TEvUpdateSystemUsage());
            RegisterInMemoryController(ctx);
            Become(&TThis::StateWork);
        }
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTablet::TEvRestored, Handle); // tablet restored, update counter
            HFunc(TEvTablet::TEvReady, Handle); // tablet ready, notify hive about update
            HFunc(TEvTablet::TEvTabletDead, Handle); // tablet dead, notify queue about update
            HFunc(TEvTablet::TEvCutTabletHistory, Handle);
            HFunc(TEvLocal::TEvBootTablet, Handle); // command to boot tablet
            HFunc(TEvLocal::TEvPing, Handle); // command to update link to per-local boot-queue
            HFunc(TEvLocal::TEvStopTablet, Handle); // stop tablet
            HFunc(TEvLocal::TEvDeadTabletAck, Handle);
            HFunc(TEvLocal::TEvEnumerateTablets, Handle);
            HFunc(TEvLocal::TEvTabletMetrics, Handle);
            HFunc(TEvLocal::TEvTabletMetricsAck, Handle);
            HFunc(TEvLocal::TEvAlterTenant, Handle);
            HFunc(TEvLocal::TEvReconnect, Handle);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            HFunc(TEvPrivate::TEvSendTabletMetrics, Handle);
            HFunc(TEvPrivate::TEvUpdateTabletMemoryShares, Handle);
            HFunc(TEvPrivate::TEvUpdateSystemUsage, Handle);
            HFunc(TEvPrivate::TEvLocalDrainTimeout, HandleDrainTimeout);
            HFunc(TEvLocal::TEvLocalDrainNode, HandleDrain);
            HFunc(TEvHive::TEvDrainNodeResult, HandleDrainNodeResult);
            HFunc(NNodeWhiteboard::TEvWhiteboard::TEvSystemStateResponse, Handle);
            HFunc(NMemory::TEvConsumerRegistered, Handle);
            HFunc(NMemory::TEvConsumerLimit, Handle);
            HFunc(NResourceBroker::TEvResourceBroker::TEvQueueUsageResponse, Handle);
            CFunc(TEvents::TSystem::PoisonPill, HandlePoison);
            default:
                YDB_LOG_DEBUG_CTX(*TlsActivationContext, "TLocalNodeRegistrar: Unhandled in StateWork",
                    {"type", ev->GetTypeRewrite()},
                    {"event", ev->ToString().data()});
                break;
        }
    }

    STFUNC(StateInit) {
        switch(ev->GetTypeRewrite()) {
            HFunc(TEvNodeWardenStorageConfig, Handle);
            HFunc(TEvLocal::TEvEnumerateTablets, Handle);
            HFunc(TEvLocal::TEvLocalDrainNode, HandleInit);
            CFunc(TEvents::TSystem::PoisonPill, HandlePoison);
            default:
                Y_DEBUG_ABORT("TLocalNodeRegistrar: Unhandled in StateInit type: %" PRIx32
                    " event: %s", ev->GetTypeRewrite(), ev->ToString().data());
                break;
        }
    }

};

class TDomainLocal : public TActorBootstrapped<TDomainLocal> {
    struct TResolveTask {
        TRegistrationInfo Info;
        TVector<TActorId> Senders;
    };

    struct TTenantInfo {
        TTenantInfo(const TRegistrationInfo &info, const TSubDomainKey &domainKey)
            : Info(info)
            , DomainKey(domainKey)
        {}

        TTenantInfo(const TTenantInfo &other) = default;
        TTenantInfo(TTenantInfo &&other) = default;

        TRegistrationInfo Info;
        TVector<TActorId> Locals;
        TActorId Subscriber;
        std::set<TTabletId> HiveIds;
        THashMap<TString, TString> Attributes;
        TSubDomainKey DomainKey;
    };

    TString Domain;
    ui64 SchemeRoot;
    TVector<ui64> HiveIds;
    TActorId SchemeShardPipe;
    NTabletPipe::TClientConfig PipeConfig;
    THashMap<TString, TResolveTask> ResolveTasks;
    TIntrusivePtr<TLocalConfig> Config;
    THashMap<TString, TTenantInfo> RunningTenants;
    TString LogPrefix;

    void OpenPipe(const TActorContext &ctx)
    {
        ClosePipe(ctx);
        SchemeShardPipe = ctx.RegisterWithSameMailbox(NTabletPipe::CreateClient(ctx.SelfID, SchemeRoot, PipeConfig));
    }

    void ClosePipe(const TActorContext &ctx)
    {
        if (SchemeShardPipe) {
            NTabletPipe::CloseClient(ctx, SchemeShardPipe);
            SchemeShardPipe = TActorId();
        }
    }

    void SendResolveRequest(const TRegistrationInfo &info, const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::SendResolveRequest: send resolve request to schemeshard",
            {"logPrefix", LogPrefix},
            {"tenantName", info.TenantName},
            {"schemeRoot", SchemeRoot});

        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeScheme>(info.TenantName);
        NTabletPipe::SendData(ctx.SelfID, SchemeShardPipe, request.Release());
    }

    void SendStatus(const TString &tenant,
                    TActorId recipient,
                    const TActorContext &ctx)
    {
        TAutoPtr<TEvLocal::TEvTenantStatus> ev;

        auto it = RunningTenants.find(tenant);
        if (it != RunningTenants.end())
            ev = new TEvLocal::TEvTenantStatus(tenant,
                                               TEvLocal::TEvTenantStatus::STARTED,
                                               it->second.Info.ResourceLimit,
                                               it->second.Attributes,
                                               it->second.DomainKey);

        else
            ev = new TEvLocal::TEvTenantStatus(tenant,
                                               TEvLocal::TEvTenantStatus::STOPPED);

        ctx.Send(recipient, ev.Release());
    }

    void SendStatus(const TString &tenant,
                    TEvLocal::TEvTenantStatus::EStatus status,
                    const TString &msg,
                    TActorId recipient,
                    const TActorContext &ctx)
    {
        TAutoPtr<TEvLocal::TEvTenantStatus> ev = new TEvLocal::TEvTenantStatus(tenant, status, msg);
        ctx.Send(recipient, ev.Release());
    }

    void SendStatus(const TString &tenant,
                    const TVector<TActorId> &recipients,
                    const TActorContext &ctx)
    {
        for (auto &r : recipients)
            SendStatus(tenant, r, ctx);
    }

    void SendStatus(const TString &tenant,
                    TEvLocal::TEvTenantStatus::EStatus status,
                    const TString &msg,
                    const TVector<TActorId> &recipients,
                    const TActorContext &ctx)
    {
        for (auto &r : recipients)
            SendStatus(tenant, status, msg, r, ctx);
    }

    void RegisterLocalNode(const TString &tenant,
                           const NKikimrTabletBase::TMetrics &resourceLimit,
                           ui64 hiveId,
                           const TVector<TSubDomainKey> &servicedDomains,
                           const TActorContext &ctx)
    {
        auto counters = GetServiceCounters(AppData(ctx)->Counters, "tablets");
        auto actor = new TLocalNodeRegistrar(SelfId(), hiveId, servicedDomains, resourceLimit, Config, counters);
        TActorId actorId = ctx.Register(actor);

        RunningTenants.at(tenant).Locals.push_back(actorId);

        TActorId localRegistrarServiceId = MakeLocalRegistrarID(ctx.SelfID.NodeId(), hiveId);
        ctx.ActorSystem()->RegisterLocalService(localRegistrarServiceId, actorId);
    }

    void RegisterAsDomain(const TRegistrationInfo &info,
                          const TActorContext &ctx)
    {
        Y_ABORT_UNLESS(!RunningTenants.contains(info.TenantName));
        const auto domainKey = TSubDomainKey(SchemeRoot, 1);
        RunningTenants.emplace(std::make_pair(info.TenantName, TTenantInfo(info, domainKey)));
        for (auto id : HiveIds) {
            RegisterLocalNode(info.TenantName, info.ResourceLimit, id, {domainKey}, ctx);

            YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::RegisterAsDomain: binding tenant to hive",
                {"logPrefix", LogPrefix},
                {"hiveId", id},
                {"domainName", info.DomainName},
                {"resourceLimit", info.ResourceLimit.ShortDebugString()});
        }
    }

    void RegisterAsSubDomain(const NKikimrScheme::TEvDescribeSchemeResult &rec,
                             const TResolveTask &task,
                             const std::set<TTabletId> hiveIds,
                             const TActorContext &ctx)
    {
        const auto &domainDesc = rec.GetPathDescription().GetDomainDescription();
        const auto domainKey = TSubDomainKey(domainDesc.GetDomainKey());

        Y_ABORT_UNLESS(!RunningTenants.contains(task.Info.TenantName));
        TTenantInfo info(task.Info, domainKey);
        for (auto &attr : rec.GetPathDescription().GetUserAttributes())
            info.Attributes.emplace(std::make_pair(attr.GetKey(), attr.GetValue()));
        RunningTenants.emplace(std::make_pair(task.Info.TenantName, info));
        const TActorId whiteboardServiceId(NNodeWhiteboard::MakeNodeWhiteboardServiceId(SelfId().NodeId()));
        Send(whiteboardServiceId, new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateSetTenant(task.Info.TenantName));
        for (TTabletId hId : hiveIds) {
            YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::RegisterAsSubDomain: binding tenant to hive",
                {"logPrefix", LogPrefix},
                {"tenantName", task.Info.TenantName},
                {"hiveId", hId},
                {"resourceLimit", task.Info.ResourceLimit.ShortDebugString()});
            RegisterLocalNode(task.Info.TenantName, task.Info.ResourceLimit, hId, {domainKey}, ctx);
        }
    }

    void HandlePoison(const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::HandlePoison",
            {"logPrefix", LogPrefix});

        for (auto &pr : RunningTenants) {
            for (auto aid : pr.second.Locals) {
                YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal: send poison pill to tenant local",
                    {"logPrefix", LogPrefix},
                    {"tenantName", pr.second.Info.TenantName});
                ctx.Send(aid, new TEvents::TEvPoisonPill);
            }
            if (pr.second.Subscriber) {
                YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal: send poison pill to scheme subscriber",
                    {"logPrefix", LogPrefix},
                    {"tenantName", pr.second.Info.TenantName});
                ctx.Send(pr.second.Subscriber, new TEvents::TEvPoisonPill);
                pr.second.Subscriber = TActorId();
            }
            ctx.Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(ctx.SelfID.NodeId()),
                     new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateRemoveTenant(pr.first));
        }

        ClosePipe(ctx);
        Die(ctx);
    }

    void HandlePipe(TEvTabletPipe::TEvClientConnected::TPtr ev, const TActorContext &ctx)
    {
        TEvTabletPipe::TEvClientConnected *msg = ev->Get();

        YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::Handle TEvTabletPipe::TEvClientConnected for shard",
            {"logPrefix", LogPrefix},
            {"domain", Domain},
            {"tabletId", msg->TabletId});

        if (msg->Status != NKikimrProto::EReplyStatus::OK) {
            OpenPipe(ctx);
            return;
        }

        for (auto &pr : ResolveTasks)
            SendResolveRequest(pr.second.Info, ctx);
    }

    void HandlePipe(TEvTabletPipe::TEvClientDestroyed::TPtr ev, const TActorContext &ctx)
    {
        TEvTabletPipe::TEvClientDestroyed *msg = ev->Get();

        YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::Handle TEvTabletPipe::TEvClientDestroyed from tablet",
            {"logPrefix", LogPrefix},
            {"tabletId", msg->TabletId});

        OpenPipe(ctx);
    }

    void HandleResolve(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr ev, const TActorContext &ctx)
    {
        const NKikimrScheme::TEvDescribeSchemeResult &rec = ev->Get()->GetRecord();

        YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::HandleResolve: received response from schemeshard",
            {"logPrefix", LogPrefix},
            {"schemeRoot", SchemeRoot},
            {"schemeResult", rec.ShortDebugString()});

        if (!ResolveTasks.contains(rec.GetPath())) {
            YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::HandleResolve: missing resolve task for path",
                {"logPrefix", LogPrefix},
                {"path", rec.GetPath()});
            return;
        }

        const TResolveTask &task = ResolveTasks.find(rec.GetPath())->second;

        using EDescStatus = NKikimrScheme::EStatus;
        if (rec.GetStatus() != EDescStatus::StatusSuccess) {
            YDB_LOG_ERROR_CTX(ctx, "TDomainLocal::HandleResolve: scheme description failed while resolving subdomain",
                {"logPrefix", LogPrefix},
                {"schemeStatus", NKikimrScheme::EStatus_Name(rec.GetStatus())},
                {"reason", rec.GetReason()},
                {"domainName", task.Info.DomainName});

            SendStatus(rec.GetPath(), TEvLocal::TEvTenantStatus::UNKNOWN_TENANT,
                       rec.GetReason(), task.Senders, ctx);
            ResolveTasks.erase(rec.GetPath());
            return;
        }

        Y_ABORT_UNLESS(rec.HasPathDescription());
        Y_ABORT_UNLESS(rec.GetPathDescription().HasSelf());
        if (rec.GetPathDescription().GetSelf().GetPathType() != NKikimrSchemeOp::EPathTypeSubDomain
            && rec.GetPathDescription().GetSelf().GetPathType() != NKikimrSchemeOp::EPathTypeExtSubDomain) {
            YDB_LOG_CRIT_CTX(ctx, "TDomainLocal::HandleResolve: invalid path type while resolving subdomain",
                {"logPrefix", LogPrefix},
                {"domainName", task.Info.DomainName},
                {"pathType", NKikimrSchemeOp::EPathType_Name(rec.GetPathDescription().GetSelf().GetPathType())});

            SendStatus(rec.GetPath(), TEvLocal::TEvTenantStatus::UNKNOWN_TENANT,
                       rec.GetPath() + " is not a tenant path", task.Senders, ctx);
            ResolveTasks.erase(rec.GetPath());
            return;
        }
        Y_ABORT_UNLESS(rec.GetPathDescription().HasDomainDescription());
        const auto &domainDesc = rec.GetPathDescription().GetDomainDescription();
        Y_ABORT_UNLESS(domainDesc.GetDomainKey().GetSchemeShard() == SchemeRoot);

        std::set<TTabletId> hiveIds(HiveIds.begin(), HiveIds.end());
        TTabletId hiveId = domainDesc.GetProcessingParams().GetHive();
        if (hiveId) {
            hiveIds.emplace(hiveId);
        }
        TTabletId sharedHiveId = domainDesc.GetSharedHive();
        if (sharedHiveId) {
            hiveIds.emplace(sharedHiveId);
        }
        RegisterAsSubDomain(rec, task, hiveIds, ctx);

        const TString &path = rec.GetPath();
        auto itTenant = RunningTenants.find(path);
        if (itTenant != RunningTenants.end()) {
            TTenantInfo& tenant = itTenant->second;

            tenant.HiveIds = hiveIds;

            SendStatus(path, task.Senders, ctx);
            ResolveTasks.erase(path);

            // subscribe for schema updates
            THolder<IActor> subscriber(CreateSchemeBoardSubscriber(SelfId(), path, ESchemeBoardSubscriberDeletionPolicy::Majority));
            tenant.Subscriber = Register(subscriber.Release());
        } else {
            YDB_LOG_WARN_CTX(ctx, "TDomainLocal::HandleResolve: local tenant info not found for path",
                {"logPrefix", LogPrefix},
                {"domainName", task.Info.DomainName},
                {"path", rec.GetPath()});
        }
    }

    void HandleSchemeBoard(TSchemeBoardEvents::TEvNotifyUpdate::TPtr &ev, const TActorContext &ctx)
    {
        TString path = ev->Get()->DescribeSchemeResult.GetPath();
        auto itTenant = RunningTenants.find(path);
        if (itTenant != RunningTenants.end()) {
            TTenantInfo& tenant = itTenant->second;
            TTabletId hiveId = ev->Get()->DescribeSchemeResult.GetPathDescription().GetDomainDescription().GetProcessingParams().GetHive();
            if (hiveId) {
                auto itHiveId = tenant.HiveIds.find(hiveId);
                if (itHiveId == tenant.HiveIds.end()) {
                    const auto &domainDesc = ev->Get()->DescribeSchemeResult.GetPathDescription().GetDomainDescription();
                    TVector<TSubDomainKey> servicedDomains = {TSubDomainKey(domainDesc.GetDomainKey())};

                    YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::HandleSchemeBoard: binding tenant to hive",
                        {"logPrefix", LogPrefix},
                        {"tenantName", tenant.Info.TenantName},
                        {"hiveId", hiveId},
                        {"resourceLimit", tenant.Info.ResourceLimit.ShortDebugString()});
                    RegisterLocalNode(tenant.Info.TenantName, tenant.Info.ResourceLimit, hiveId, servicedDomains, ctx);
                    tenant.HiveIds.emplace(hiveId);
                }
            }
        }
    }

    void HandleSchemeBoard(TSchemeBoardEvents::TEvNotifyDelete::TPtr &ev, const TActorContext &ctx)
    {
        Y_UNUSED(ev);
        Y_UNUSED(ctx);
    }

    void HandleTenant(TEvLocal::TEvAddTenant::TPtr &ev, const TActorContext &ctx)
    {
        auto &info = ev->Get()->TenantInfo;

        // Already started?
        if (RunningTenants.contains(info.TenantName)) {
            SendStatus(info.TenantName, ev->Sender, ctx);
            return;
        }

        // In-fly?
        auto it = ResolveTasks.find(info.TenantName);
        if (it != ResolveTasks.end()) {
            it->second.Senders.push_back(ev->Sender);
            return;
        }

        if (info.TenantIsDomain()) {
            RegisterAsDomain(info, ctx);
            SendStatus(info.TenantName, ev->Sender, ctx);
        } else {
            ResolveTasks.emplace(info.TenantName, TResolveTask{info, {ev->Sender}});
            if (SchemeShardPipe)
                SendResolveRequest(info, ctx);
            else
                OpenPipe(ctx);
        }
    }

    void HandleTenant(TEvLocal::TEvRemoveTenant::TPtr &ev, const TActorContext &ctx)
    {
        auto &tenant = ev->Get()->TenantName;

        // In-fly?
        auto it = ResolveTasks.find(tenant);
        if (it != ResolveTasks.end()) {
            Y_ABORT_UNLESS(!RunningTenants.contains(tenant));
            SendStatus(tenant, it->second.Senders, ctx);
            ResolveTasks.erase(it);
        } else {
            auto it = RunningTenants.find(tenant);
            if (it != RunningTenants.end()) {
                for (auto aid : it->second.Locals)
                    ctx.Send(aid, new TEvents::TEvPoisonPill());
                if (it->second.Subscriber) {
                    ctx.Send(it->second.Subscriber, new TEvents::TEvPoisonPill());
                    it->second.Subscriber = TActorId();
                }
                ctx.Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(ctx.SelfID.NodeId()),
                         new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateRemoveTenant(it->first));
                RunningTenants.erase(it);
            }
        }
        SendStatus(ev->Get()->TenantName, ev->Sender, ctx);
    }

    void HandleDrain(TEvLocal::TEvLocalDrainNode::TPtr &ev, const TActorContext& ctx) {
        for(auto& hiveId: HiveIds) {
            YDB_LOG_NOTICE_CTX(ctx, "TDomainLocal::HandleDrain: forward drain node request to local registrar",
                {"hiveId", hiveId});
            ev->Get()->DrainProgress->OnSend();
            TActorId localRegistrarServiceId = MakeLocalRegistrarID(ctx.SelfID.NodeId(), hiveId);
            ctx.Send(localRegistrarServiceId, new TEvLocal::TEvLocalDrainNode(ev->Get()->DrainProgress));
        }
        ev->Get()->DrainProgress->OnReceive();
    }

    void HandleTenant(TEvLocal::TEvAlterTenant::TPtr &ev, const TActorContext &ctx)
    {
        auto &info = ev->Get()->TenantInfo;

        YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::HandleTenant: alter tenant",
            {"logPrefix", LogPrefix},
            {"tenantName", info.TenantName});

        auto it = RunningTenants.find(info.TenantName);
        if (it != RunningTenants.end()) {
            it->second.Info = info;
            for (auto &aid : it->second.Locals)
                ctx.Send(aid, new TEvLocal::TEvAlterTenant(info));
        }

        SendStatus(info.TenantName, ev->Sender, ctx);
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::LOCAL_ACTOR;
    }

    TDomainLocal(const TDomainsInfo &domainsInfo, const TDomainsInfo::TDomain &domain,
                 TIntrusivePtr<TLocalConfig> config)
        : Domain(domain.Name)
        , SchemeRoot(domain.SchemeRoot)
        , Config(config)
    {
        if (const ui64 tabletId = domainsInfo.GetHive(); tabletId != TDomainsInfo::BadTabletId) {
            HiveIds.push_back(tabletId);
        }

        PipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();

        LogPrefix = Sprintf("TDomainLocal(%s): ", Domain.data());
    }

    void Bootstrap(const TActorContext &ctx)
    {
        YDB_LOG_DEBUG_CTX(ctx, "TDomainLocal::Bootstrap",
            {"logPrefix", LogPrefix});

        Become(&TThis::StateWork);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            CFunc(TEvents::TSystem::PoisonPill, HandlePoison);

            HFunc(TEvTabletPipe::TEvClientConnected, HandlePipe);
            HFunc(TEvTabletPipe::TEvClientDestroyed, HandlePipe);

            HFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, HandleResolve);

            HFunc(TEvLocal::TEvAddTenant, HandleTenant);
            HFunc(TEvLocal::TEvRemoveTenant, HandleTenant);
            HFunc(TEvLocal::TEvAlterTenant, HandleTenant);

            HFunc(TSchemeBoardEvents::TEvNotifyUpdate, HandleSchemeBoard);
            HFunc(TSchemeBoardEvents::TEvNotifyDelete, HandleSchemeBoard);

            HFunc(TEvLocal::TEvLocalDrainNode, HandleDrain);
        default:
            Y_ABORT("Unexpected event for TDomainLocal");
            break;
        }
    }
};

class TLocal : public TActorBootstrapped<TLocal> {
    TIntrusivePtr<TLocalConfig> Config;
    THashMap<TString, TActorId> DomainLocals;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::LOCAL_ACTOR;
    }

    TLocal(TLocalConfig *cfg)
        : Config(cfg)
    {}

    void HandlePoison(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TLocal: HandlePoison");
        for (auto &pr : DomainLocals)
            ctx.Send(pr.second, new TEvents::TEvPoisonPill());
        Die(ctx);
    }

    void Bootstrap(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "TLocal::Bootstrap");
        Become(&TThis::StateWork);
    }

    bool ForwardToDomainLocal(TAutoPtr<IEventHandle> ev, const TString &domainName, const TActorContext &ctx)
    {
        auto &domainsInfo = *AppData(ctx)->DomainsInfo;
        auto *domain = domainsInfo.GetDomainByName(domainName);
        if (!domain) {
            YDB_LOG_ERROR_CTX(ctx, "TLocal::ForwardToDomainLocal: unknown domain",
                {"domainName", domainName});
            return false;
        }

        if (!DomainLocals.contains(domainName)) {
            auto actor = new TDomainLocal(domainsInfo, *domain, Config);
            DomainLocals[domainName] = ctx.Register(actor);
        }
        ctx.Forward(ev, DomainLocals[domainName]);
        return true;
    }

    void SendUnknownDomain(const TString &tenant, TActorId sender, const TActorContext &ctx)
    {
        TAutoPtr<TEvLocal::TEvTenantStatus> ev
            = new TEvLocal::TEvTenantStatus(tenant, TEvLocal::TEvTenantStatus::UNKNOWN_TENANT,
                                            "Tenant is in unknown domain");
        ctx.Send(sender, ev.Release());
    }

    void ForwardOrReplyError(TAutoPtr<IEventHandle> ev, const TRegistrationInfo &info, const TActorContext &ctx)
    {
        auto sender = ev->Sender;

        if (!ForwardToDomainLocal(std::move(ev), info.DomainName, ctx))
            SendUnknownDomain(info.TenantName, sender, ctx);
    }

    void HandleTenant(TEvLocal::TEvAddTenant::TPtr &ev, const TActorContext &ctx)
    {
        TRegistrationInfo info = ev->Get()->TenantInfo;
        ForwardOrReplyError(ev.Release(), info, ctx);
    }

    void HandleTenant(TEvLocal::TEvRemoveTenant::TPtr &ev, const TActorContext &ctx)
    {
        TRegistrationInfo info(ev->Get()->TenantName);
        ForwardOrReplyError(ev.Release(), info, ctx);
    }

    void HandleDrain(TEvLocal::TEvLocalDrainNode::TPtr &ev, const TActorContext& ctx) {
        for(auto& x: DomainLocals) {
            ev->Get()->DrainProgress->OnSend();
            ctx.Send(x.second, new TEvLocal::TEvLocalDrainNode(ev->Get()->DrainProgress));
        }
        ev->Get()->DrainProgress->OnReceive();
    }

    void HandleTenant(TEvLocal::TEvAlterTenant::TPtr &ev, const TActorContext &ctx)
    {
        TRegistrationInfo info = ev->Get()->TenantInfo;
        ForwardOrReplyError(ev.Release(), info, ctx);
    }

    void HandleTenant(TEvLocal::TEvTenantStatus::TPtr &ev, const TActorContext &/*ctx*/)
    {
        Y_ABORT_UNLESS(ev->Get()->Status != TEvLocal::TEvTenantStatus::UNKNOWN_TENANT,
                 "Unknown tenant %s", ev->Get()->TenantName.data());
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            CFunc(TEvents::TSystem::PoisonPill, HandlePoison);

            HFunc(TEvLocal::TEvAddTenant, HandleTenant);
            HFunc(TEvLocal::TEvRemoveTenant, HandleTenant);
            HFunc(TEvLocal::TEvAlterTenant, HandleTenant);
            HFunc(TEvLocal::TEvTenantStatus, HandleTenant);
            HFunc(TEvLocal::TEvLocalDrainNode, HandleDrain);

        default:
            YDB_LOG_DEBUG("TLocal: Unhandled in StateResolveSubDomain",
                {"type", ev->GetTypeRewrite()},
                {"event", ev->ToString()});
            break;
        }
    }
};

IActor* CreateLocal(TLocalConfig *config) {
    return new TLocal(config);
}

}
