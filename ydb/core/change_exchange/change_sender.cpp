#include "change_sender.h"
#include "change_sender_monitoring.h"

#include <ydb/core/base/appdata.h>
#include <ydb/library/aclib/user_context.h>

#include <library/cpp/monlib/service/pages/mon_page.h>
#include <library/cpp/monlib/service/pages/templates.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>

namespace NKikimr::NChangeExchange {

ui64 TChangeSender::GetRecordMemUsage(ui64 bodySize) {
    // Use the known fixed overhead as a floor, including for empty heartbeats.
    // The concrete record type and partition count are not known at admission.
    constexpr ui64 minUsage = sizeof(TChangeRecordBase) + sizeof(NACLib::TUserContext) + sizeof(TBroadcast);
    return Max(bodySize, minUsage);
}

void TChangeSender::LazyCreateSender(THashMap<ui64, TSender>& senders, ui64 partitionId) {
    ++UninitSenders;
    auto res = senders.emplace(partitionId, TSender{});
    Y_ABORT_UNLESS(res.second);

    for (const auto& [order, broadcast] : Broadcasting) {
        if (AddBroadcastPartition(order, partitionId)) {
            // Replay the retained body in order with any re-enqueued data changes.
            PendingSent.emplace(order, broadcast.Record);
        }
    }
}

void TChangeSender::RegisterSender(ui64 partitionId) {
    Y_ABORT_UNLESS(Senders.contains(partitionId));
    auto& sender = Senders.at(partitionId);

    Y_ABORT_UNLESS(!sender.ActorId);
    sender.ActorId = ActorOps->RegisterWithSameMailbox(SenderFactory->CreateSender(partitionId));
    --UninitSenders;

    ScheduleReleaseIdleSenders();
}

void TChangeSender::CreateMissingSenders(const TVector<ui64>& partitionIds) {
    THashMap<ui64, TSender> senders;

    for (const auto& partitionId : partitionIds) {
        auto it = Senders.find(partitionId);
        if (it != Senders.end()) {
            senders.emplace(partitionId, std::move(it->second));
            Senders.erase(it);
        } else {
            LazyCreateSender(senders, partitionId);
        }
    }

    for (const auto& [_, sender] : Senders) {
        ReEnqueueRecords(sender);
        if (sender.ActorId) {
            ActorOps->Send(sender.ActorId, new TEvents::TEvPoisonPill());
        }
    }

    // Remove only partitions that actually left the topology. This also covers
    // partitions already erased from Senders by OnGone while resolving.
    // Completed partitions no longer have a delivery obligation and must not
    // complete the same broadcast again after its last pending partition is removed.
    THashMap<ui64, TVector<ui64>> removedPartitions;
    for (const auto& [order, broadcast] : Broadcasting) {
        for (const auto partitionId : broadcast.Partitions) {
            if (!senders.contains(partitionId) && !broadcast.CompletedPartitions.contains(partitionId)) {
                removedPartitions[partitionId].push_back(order);
            }
        }
    }
    for (const auto& [partitionId, broadcasts] : removedPartitions) {
        ProcessBroadcasting(&TChangeSender::RemoveBroadcastPartition, partitionId, broadcasts);
    }

    Senders = std::move(senders);
}

void TChangeSender::RecreateSenders(const TVector<ui64>& partitionIds) {
    for (const auto& partitionId : partitionIds) {
        LazyCreateSender(Senders, partitionId);
    }
}

void TChangeSender::CreateSendersImpl(const TVector<ui64>& partitionIds) {
    if (partitionIds) {
        CreateMissingSenders(partitionIds);
    } else {
        RecreateSenders(GonePartitions);
    }

    GonePartitions.clear();

    SendRecords();
}

void TChangeSender::CreateSenders(const TVector<ui64>& partitionIds) {
    Y_ABORT_UNLESS(partitionIds);
    CreateSendersImpl(partitionIds);
}

void TChangeSender::CreateSenders() {
    CreateSendersImpl({});
}

void TChangeSender::KillSenders() {
    for (const auto& [_, sender] : std::exchange(Senders, {})) {
        if (sender.ActorId) {
            ActorOps->Send(sender.ActorId, new TEvents::TEvPoisonPill());
        }
    }

    ReadySenders = 0;
    UninitSenders = 0;
}

void TChangeSender::SetIdleSenderTimeout(TDuration timeout) {
    IdleSenderTimeout = timeout;
}

void TChangeSender::ScheduleReleaseIdleSenders() {
    if (!IdleSenderTimeout || ReleaseIdleSendersScheduled) {
        return;
    }

    ActorOps->Schedule(IdleSenderTimeout, new TEvChangeExchangePrivate::TEvReleaseIdleSenders());
    ReleaseIdleSendersScheduled = true;
}

void TChangeSender::ReleaseIdleSenders() {
    ReleaseIdleSendersScheduled = false;

    bool hasRunningSenders = false;
    for (auto& [_, sender] : Senders) {
        if (!sender.ActorId) {
            continue;
        }

        const bool recentlyUsed = std::exchange(sender.RecentlyUsed, false);
        if (recentlyUsed || !sender.Ready) {
            hasRunningSenders = true;
            continue;
        }

        ActorOps->Send(std::exchange(sender.ActorId, {}), new TEvents::TEvPoisonPill());
        sender.Ready = false;
        --ReadySenders;
        ++UninitSenders;
    }

    if (hasRunningSenders) {
        ScheduleReleaseIdleSenders();
    }
}

bool TChangeSender::IsRunningSender(ui64 partitionId, const TActorId& actorId) const {
    const auto* sender = Senders.FindPtr(partitionId);
    return sender && sender->ActorId == actorId;
}

void TChangeSender::EnqueueRecords(TVector<TEvChangeExchange::TEvEnqueueRecords::TRecordInfo>&& records) {
    for (auto& record : records) {
        Y_ABORT_UNLESS(Identity->GetChangeSenderIdentity() == record.PathId);
        Enqueued.emplace(record.Order, record.BodySize);
    }

    RequestRecords();
}

void TChangeSender::RequestRecords() {
    if (!Enqueued) {
        return;
    }

    auto it = Enqueued.begin();
    TVector<TIncompleteRecord> records;

    bool exceeded = false;
    while (it != Enqueued.end()) {
        const auto memUsage = GetRecordMemUsage(it->BodySize);
        if (MemUsage && (MemUsage + memUsage) > MemLimit) {
            if (!it->ReEnqueued || exceeded) {
                break;
            }

            exceeded = true;
        }

        MemUsage += memUsage;

        records.emplace_back(it->Order, it->BodySize);
        PendingBody.emplace(it->Order, it->BodySize);
        it = Enqueued.erase(it);
    }

    if (records) {
        ActorOps->Send(GetChangeServer(), new TEvChangeExchange::TEvRequestRecords(std::move(records)));
    }
}

void TChangeSender::ProcessRecords(TVector<IChangeRecord::TPtr>&& records) {
    for (auto& record : records) {
        auto it = PendingBody.find(record->GetOrder());
        if (it == PendingBody.end()) {
            continue;
        }

        if (it->BodySize != record->GetBodySize()) {
            MemUsage -= GetRecordMemUsage(it->BodySize);
            MemUsage += GetRecordMemUsage(record->GetBodySize());
        }

        PendingSent.emplace(record->GetOrder(), std::move(record));
        PendingBody.erase(it);
    }

    SendRecords();
}

void TChangeSender::SendRecords() {
    if (!PathResolver->IsResolved() || !PendingSent) {
        return RequestRecords();
    }

    auto it = PendingSent.begin();
    THashSet<ui64> sendTo;
    THashSet<ui64> registrations;
    bool needToResolve = false;

    while (it != PendingSent.end()) {
        if (Enqueued && Enqueued.begin()->Order <= it->first) {
            break;
        }

        if (PendingBody && PendingBody.begin()->Order <= it->first) {
            break;
        }

        if (!it->second->IsBroadcast()) {
            it->second->Accept(*PartitionResolver);
            const ui64 partitionId = PartitionResolver->GetPartitionId();
            if (!Senders.contains(partitionId)) {
                needToResolve = true;
                ++it;
                continue;
            }

            auto& sender = Senders.at(partitionId);
            sender.Prepared.push_back(std::move(it->second));
            if (!sender.ActorId) {
                Y_ABORT_UNLESS(!sender.Ready);
                registrations.insert(partitionId);
            }
            if (sender.Ready) {
                sendTo.insert(partitionId);
            }
        } else {
            auto& broadcast = EnsureBroadcast(it->second);
            EraseNodesIf(broadcast.PendingPartitions, [&](ui64 partitionId) {
                if (Senders.contains(partitionId)) {
                    auto& sender = Senders.at(partitionId);
                    sender.Prepared.push_back(it->second);
                    if (!sender.ActorId) {
                        Y_ABORT_UNLESS(!sender.Ready);
                        registrations.insert(partitionId);
                    }
                    if (sender.Ready) {
                        sendTo.insert(partitionId);
                    }

                    return true;
                }

                return false;
            });
        }

        it = PendingSent.erase(it);
    }

    for (const auto partitionId : registrations) {
        RegisterSender(partitionId);
    }

    for (const auto partitionId : sendTo) {
        SendPreparedRecords(partitionId);
    }

    if (needToResolve && !PathResolver->IsResolving()) {
        PathResolver->Resolve();
    }

    RequestRecords();
}

void TChangeSender::ForgetRecords(TVector<ui64>&& records) {
    for (const auto& record : records) {
        auto it = PendingBody.find(record);
        if (it == PendingBody.end()) {
            continue;
        }

        MemUsage -= GetRecordMemUsage(it->BodySize);
        PendingBody.erase(it);
    }

    SendRecords();
}

void TChangeSender::OnReady(ui64 partitionId) {
    auto it = Senders.find(partitionId);
    if (it == Senders.end()) {
        return;
    }

    auto& sender = it->second;
    sender.Ready = true;
    sender.RecentlyUsed = true;
    ReadySenders++;

    if (sender.Pending) {
        RemoveRecords(std::exchange(sender.Pending, {}));
    }

    if (sender.Broadcasting) {
        ProcessBroadcasting(&TChangeSender::CompleteBroadcastPartition,
            partitionId, std::exchange(sender.Broadcasting, {}));
    }

    if (sender.Prepared) {
        SendPreparedRecords(partitionId);
    }

    RequestRecords();
}

void TChangeSender::SendPreparedRecords(ui64 partitionId) {
    Y_ABORT_UNLESS(Senders.contains(partitionId));
    auto& sender = Senders.at(partitionId);

    Y_ABORT_UNLESS(sender.Ready);
    sender.Ready = false;
    ReadySenders--;

    // Hold back records after a schema-change broadcast so post-schema data cannot share
    // a write batch with a delayed-ACK schema change. Heartbeats stay non-blocking:
    // they ACK immediately and must not introduce an extra OnReady round-trip.
    TVector<IChangeRecord::TPtr> toSend;
    TVector<IChangeRecord::TPtr> rest;
    bool seenSchemaChangeBarrier = false;
    for (auto& record : sender.Prepared) {
        if (seenSchemaChangeBarrier) {
            rest.push_back(std::move(record));
            continue;
        }
        if (record->GetKind() == IChangeRecord::EKind::CdcSchemaChange ||
            record->GetKind() == IChangeRecord::EKind::CdcChecksumCheckpoint)
        {
            seenSchemaChangeBarrier = true;
        }
        toSend.push_back(std::move(record));
    }
    sender.Prepared = std::move(rest);

    sender.Pending.reserve(toSend.size());
    for (const auto& record : toSend) {
        if (!record->IsBroadcast()) {
            sender.Pending.emplace_back(record->GetOrder(), record->GetBodySize());
            MemUsage -= GetRecordMemUsage(record->GetBodySize());
        } else {
            sender.Broadcasting.push_back(record->GetOrder());
        }
    }

    Y_ABORT_UNLESS(sender.ActorId);
    ActorOps->Send(sender.ActorId, new TEvChangeExchange::TEvRecords(std::move(toSend)));
}

void TChangeSender::OnGone(ui64 partitionId) {
    auto it = Senders.find(partitionId);
    if (it == Senders.end()) {
        return;
    }

    ReEnqueueRecords(it->second);
    if (it->second.Ready) {
        --ReadySenders;
    }

    Senders.erase(it);
    GonePartitions.push_back(partitionId);

    if (PathResolver->IsResolving()) {
        return;
    }

    PathResolver->Resolve();
}

void TChangeSender::ReEnqueueRecords(const TSender& sender) {
    for (const auto& record : sender.Pending) {
        Enqueued.insert(ReEnqueue(record));
    }

    for (const auto& record : sender.Prepared) {
        if (!record->IsBroadcast()) {
            Enqueued.insert(ReEnqueue(record->GetOrder(), record->GetBodySize()));
            MemUsage -= GetRecordMemUsage(record->GetBodySize());
        }
    }
    // Keep broadcasts in Broadcasting until the partition is recreated.
    // LazyCreateSender will replay them, including unsent Prepared records.
}

TChangeSender::TBroadcast& TChangeSender::EnsureBroadcast(const IChangeRecord::TPtr& record) {
    Y_ABORT_UNLESS(record->IsBroadcast());

    auto it = Broadcasting.find(record->GetOrder());
    if (it != Broadcasting.end()) {
        return it->second;
    }

    THashSet<ui64> partitionIds;
    for (const auto& [partitionId, _] : Senders) {
        partitionIds.insert(partitionId);
    }
    for (const auto partitionId : GonePartitions) {
        partitionIds.insert(partitionId);
    }

    auto res = Broadcasting.emplace(record->GetOrder(), TBroadcast{
        .Record = record,
        .Partitions = partitionIds,
        .PendingPartitions = partitionIds,
    });

    return res.first->second;
}

bool TChangeSender::AddBroadcastPartition(ui64 order, ui64 partitionId) {
    auto it = Broadcasting.find(order);
    Y_ABORT_UNLESS(it != Broadcasting.end());

    auto& broadcast = it->second;
    if (broadcast.CompletedPartitions.contains(partitionId)) {
        return false;
    }

    broadcast.Partitions.insert(partitionId);
    broadcast.PendingPartitions.insert(partitionId);

    return true;
}

bool TChangeSender::RemoveBroadcastPartition(ui64 order, ui64 partitionId) {
    auto it = Broadcasting.find(order);
    Y_ABORT_UNLESS(it != Broadcasting.end());

    auto& broadcast = it->second;
    broadcast.Partitions.erase(partitionId);
    broadcast.PendingPartitions.erase(partitionId);
    broadcast.CompletedPartitions.erase(partitionId);

    return MaybeCompleteBroadcast(order);
}

bool TChangeSender::CompleteBroadcastPartition(ui64 order, ui64 partitionId)  {
    auto it = Broadcasting.find(order);
    Y_ABORT_UNLESS(it != Broadcasting.end());

    auto& broadcast = it->second;
    broadcast.CompletedPartitions.insert(partitionId);

    return MaybeCompleteBroadcast(order);
}

bool TChangeSender::MaybeCompleteBroadcast(ui64 order) {
    auto it = Broadcasting.find(order);
    Y_ABORT_UNLESS(it != Broadcasting.end());

    auto& broadcast = it->second;
    if (broadcast.PendingPartitions || broadcast.Partitions.size() != broadcast.CompletedPartitions.size()) {
        return false;
    }

    MemUsage -= GetRecordMemUsage(broadcast.Record->GetBodySize());
    // A partition may have been removed while its replay was waiting for an earlier record.
    PendingSent.erase(order);
    Broadcasting.erase(it);
    return true;
}

void TChangeSender::ProcessBroadcasting(std::function<bool(TChangeSender*, ui64, ui64)> f, ui64 partitionId, const TVector<ui64>& broadcasting) {
    TVector<ui64> remove;
    for (const auto order : broadcasting) {
        if (std::invoke(f, this, order, partitionId)) {
            remove.push_back(order);
        }
    }

    if (remove) {
        RemoveRecords(std::move(remove));
    }
}

void TChangeSender::RemoveRecords() {
    THashSet<ui64> remove;

    for (const auto& record : std::exchange(Enqueued, {})) {
        remove.insert(record.Order);
    }

    for (const auto& record : std::exchange(PendingBody, {})) {
        remove.insert(record.Order);
    }

    for (const auto& [order, _] : std::exchange(PendingSent, {})) {
        remove.insert(order);
    }

    for (const auto& [order, _] : std::exchange(Broadcasting, {})) {
        remove.insert(order);
    }

    for (const auto& [_, sender] : Senders) {
        for (const auto& record : sender.Pending) {
            remove.insert(record.Order);
        }

        for (const auto& record : sender.Prepared) {
            remove.insert(record->GetOrder());
        }
    }

    if (remove) {
        RemoveRecords(TVector<ui64>(remove.begin(), remove.end()));
    }
}

TChangeSender::TChangeSender(
        IActorOps* const actorOps,
        IChangeSenderIdentity* const identity,
        IChangeSenderPathResolver* const pathResolver,
        IChangeSenderFactory* const senderFactory,
        const TActorId changeServer)
    : ActorOps(actorOps)
    , Identity(identity)
    , PathResolver(pathResolver)
    , SenderFactory(senderFactory)
    , ChangeServer(changeServer)
    , MemLimit(192_KB)
    , MemUsage(0)
{
}

void TChangeSender::RenderHtmlPage(ui64 tabletId, NMon::TEvRemoteHttpInfo::TPtr& ev, const TActorContext& ctx) {
    const auto& cgi = ev->Get()->Cgi();
    if (const auto& str = cgi.Get("partitionId")) {
        ui64 partitionId = 0;
        if (TryFromString(str, partitionId)) {
            auto it = Senders.find(partitionId);
            if (it != Senders.end()) {
                if (const auto& to = it->second.ActorId) {
                    ctx.Send(ev->Forward(to));
                } else {
                    ActorOps->Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(TStringBuilder()
                        << "Change sender '" << Identity->GetChangeSenderIdentity() << ":" << partitionId << "' is not running"));
                }
            } else {
                ActorOps->Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes(NMonitoring::HTTPNOTFOUND));
            }
        } else {
            ActorOps->Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes("Invalid partitionId"));
        }

        return;
    }

    const bool securePathMode = AppData(ctx)->FeatureFlags.GetEnableTabletDevUiSecurePath();
    const auto tabletAppPath = securePathMode ? ETabletAppPath::Secure : ETabletAppPath::Plain;

    TStringStream html;

    HTML(html) {
        Header(html, "Change sender", tabletId, tabletAppPath);

        SimplePanel(html, "Info", [this](IOutputStream& html) {
            HTML(html) {
                DL_CLASS("dl-horizontal") {
                    TermDesc(html, "MemLimit", MemLimit);
                    TermDesc(html, "MemUsage", MemUsage);
                }
            }
        });

        SimplePanel(html, "Partition senders", [this, tabletId, tabletAppPath](IOutputStream& html) {
            HTML(html) {
                TABLE_CLASS("table table-hover") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() { html << "#"; }
                            TABLEH() { html << "PartitionId"; }
                            TABLEH() { html << "Ready"; }
                            TABLEH() { html << "Pending"; }
                            TABLEH() { html << "Prepared"; }
                            TABLEH() { html << "Broadcasting"; }
                            TABLEH() { html << "Actor"; }
                        }
                    }
                    TABLEBODY() {
                        ui32 i = 0;
                        for (const auto& [partitionId, sender] : Senders) {
                            TABLER() {
                                TABLED() { html << ++i; }
                                TABLED() { html << partitionId; }
                                TABLED() { html << sender.Ready; }
                                TABLED() { html << sender.Pending.size(); }
                                TABLED() { html << sender.Prepared.size(); }
                                TABLED() { html << sender.Broadcasting.size(); }
                                TABLED() { ActorLink(html, tabletId, Identity->GetChangeSenderIdentity(), partitionId, tabletAppPath); }
                            }
                        }
                    }
                }
            }
        });

        CollapsedPanel(html, "Enqueued", "enqueued", [this](IOutputStream& html) {
            HTML(html) {
                TABLE_CLASS("table table-hover") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() { html << "#"; }
                            TABLEH() { html << "Order"; }
                            TABLEH() { html << "BodySize"; }
                        }
                    }
                    TABLEBODY() {
                        ui32 i = 0;
                        for (const auto& record : Enqueued) {
                            TABLER() {
                                TABLED() { html << ++i; }
                                TABLED() { html << record.Order; }
                                TABLED() { html << record.BodySize; }
                            }
                        }
                    }
                }
            }
        });

        CollapsedPanel(html, "PendingBody", "pendingBody", [this](IOutputStream& html) {
            HTML(html) {
                TABLE_CLASS("table table-hover") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() { html << "#"; }
                            TABLEH() { html << "Order"; }
                            TABLEH() { html << "BodySize"; }
                        }
                    }
                    TABLEBODY() {
                        ui32 i = 0;
                        for (const auto& record : PendingBody) {
                            TABLER() {
                                TABLED() { html << ++i; }
                                TABLED() { html << record.Order; }
                                TABLED() { html << record.BodySize; }
                            }
                        }
                    }
                }
            }
        });

        CollapsedPanel(html, "PendingSent", "pendingSent", [this](IOutputStream& html) {
            HTML(html) {
                TABLE_CLASS("table table-hover") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() { html << "#"; }
                            TABLEH() { html << "Order"; }
                            TABLEH() { html << "Group"; }
                            TABLEH() { html << "Step"; }
                            TABLEH() { html << "TxId"; }
                            TABLEH() { html << "Kind"; }
                            TABLEH() { html << "Source"; }
                        }
                    }
                    TABLEBODY() {
                        ui32 i = 0;
                        for (const auto& [order, record] : PendingSent) {
                            TABLER() {
                                TABLED() { html << ++i; }
                                TABLED() { html << order; }
                                TABLED() { html << record->GetGroup(); }
                                TABLED() { html << record->GetStep(); }
                                TABLED() { html << record->GetTxId(); }
                                TABLED() { html << record->GetKind(); }
                                TABLED() { html << record->GetSource(); }
                            }
                        }
                    }
                }
            }
        });

        CollapsedPanel(html, "Broadcasting", "broadcasting", [this](IOutputStream& html) {
            HTML(html) {
                TABLE_CLASS("table table-hover") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() { html << "#"; }
                            TABLEH() { html << "Order"; }
                            TABLEH() { html << "BodySize"; }
                            TABLEH() { html << "Partitions"; }
                            TABLEH() { html << "PendingPartitions"; }
                            TABLEH() { html << "CompletedPartitions"; }
                        }
                    }
                    TABLEBODY() {
                        ui32 i = 0;
                        for (const auto& [order, broadcast] : Broadcasting) {
                            TABLER() {
                                TABLED() { html << ++i; }
                                TABLED() { html << order; }
                                TABLED() { html << broadcast.Record->GetBodySize(); }
                                TABLED() { html << broadcast.Partitions.size(); }
                                TABLED() { html << broadcast.PendingPartitions.size(); }
                                TABLED() { html << broadcast.CompletedPartitions.size(); }
                            }
                        }
                    }
                }
            }
        });
    }

    ActorOps->Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(html.Str()));
}

}
