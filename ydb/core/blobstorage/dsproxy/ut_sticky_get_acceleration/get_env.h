#pragma once

#include <ydb/core/blobstorage/dsproxy/dsproxy.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy_nodemon.h>
#include <ydb/core/blobstorage/dsproxy/group_sessions.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/erasure/erasure.h>
#include <ydb/core/util/actorsys_test/testactorsys.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

// Runs TEvGet requests through the real DS proxy of a block-4-2 group in virtual time. The BS queues are replaced by the
// Responder: it decides when and how every TEvVGet is answered, so an arbitrary group behaviour can be scripted.
class TGetEnv {
public:
    struct TReadItem {
        ui32 Part;
        ui32 Shift;
        ui32 Size;
    };

    struct TRead {
        ui32 Disk; // order number
        TDuration SentAt; // since the beginning of the Get
        TVector<TReadItem> Items;
    };

    struct TReply {
        TDuration RepliedAt; // since the beginning of the Get
        bool Error = false; // the whole TEvVGet fails
        TVector<NKikimrProto::EReplyStatus> Statuses; // per item
    };

    struct TResult {
        bool Finished = false;
        NKikimrProto::EReplyStatus Status = NKikimrProto::UNKNOWN;
        bool DataIsCorrect = false;
        TDuration Duration;
        TVector<TRead> Reads;

        ui32 CountReads(ui32 disk, ui32 part) const {
            ui32 res = 0;
            for (const auto& read : Reads) {
                for (const auto& item : read.Items) {
                    res += read.Disk == disk && item.Part == part;
                }
            }
            return res;
        }
    };

    using TResponder = std::function<TReply(const TRead&)>;

private:
    TTestActorSystem Runtime{1};
    TActorId Edge;
    TActorId QueueStub;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    struct TProxy {
        TActorId ActorId;
        TIntrusivePtr<TGroupQueues> Queues;
    };
    TVector<TProxy> Proxies;

    TInstant Start;
    TResponder Responder;
    TVector<TRope> Parts;
    TResult Result;
    TString Data;
    ui32 QueryShift = 0;
    ui32 QuerySize = 0;
    ui64 GetCookie = 0;

public:
    using TSetup = std::function<void(TBlobStorageProxyControlWrappers&)>;

    // Creates a proxy for each setup. All of them serve the same group.
    TGetEnv(const TVector<TSetup>& setups) {
        Runtime.Start();
        Edge = Runtime.AllocateEdgeActor(1);
        QueueStub = Runtime.AllocateEdgeActor(1);
        TVector<TActorId> disks;
        for (ui32 disk = 0; disk < 8; ++disk) {
            const auto service = MakeBlobStorageVDiskID(1, disk + 1, 1);
            Runtime.RegisterService(service, Runtime.AllocateEdgeActor(1));
            disks.push_back(service);
        }
        Info = new TBlobStorageGroupInfo(TErasureType::Erasure4Plus2Block, 1, 8, 1, &disks, TBlobStorageGroupInfo::EEM_NONE);

        Runtime.FilterFunction = [this](ui32, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvVCheckReadiness:
                    Runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
                        new TEvBlobStorage::TEvVCheckReadinessResult(NKikimrProto::OK, false), 0, ev->Cookie), 1);
                    return false;
                case TEvBlobStorage::EvVGet:
                    HandleVGet(*ev);
                    return false;
                case TEvBlobStorage::EvGetResult:
                    HandleGetResult(*ev);
                    return false;
            }
            return true;
        };

        for (const auto& setup : setups) {
            CreateProxy(setup);
        }
    }

    ~TGetEnv() {
        Runtime.FilterFunction = {};
        Runtime.Stop();
    }

    // Order numbers of the disks of the blob: 0-3 data, 4-5 parity, 6-7 handoff
    TVector<ui32> GetSubgroup(const TLogoBlobID& id) const {
        TBlobStorageGroupInfo::TOrderNums nums;
        Info->GetTopology().PickSubgroup(id.Hash(), nums);
        return {nums.begin(), nums.end()};
    }

    ui32 GetPartSize(const TLogoBlobID& id) const {
        return Info->Type.PartSize(id);
    }

    TResult Get(ui32 proxyIdx, const TLogoBlobID& id, ui32 shift, ui32 size, const std::array<TDuration, 8>& predictions, TResponder responder,
            TDuration limit = TDuration::Seconds(100)) {
        const auto& proxy = Proxies[proxyIdx];
        Result = {};
        Responder = std::move(responder);
        QueryShift = shift;
        QuerySize = size;
        Data = TString::Uninitialized(id.BlobSize());
        for (size_t i = 0; i < Data.size(); ++i) {
            Data[i] = static_cast<char>(i * 37 + i / 257);
        }
        Parts.assign(Info->Type.TotalPartCount(), {});
        ErasureSplit((TErasureType::ECrcMode)id.CrcMode(), Info->Type, TRope(Data), Parts, nullptr,
            GetDefaultRcBufAllocator());
        for (ui32 disk = 0; disk < 8; ++disk) {
            proxy.Queues->DisksByOrderNumber[disk]->Queues.GetQueue(NKikimrBlobStorage::GetFastRead)
                .FlowRecord->SetPredictedDelayNs(predictions[disk].NanoSeconds());
        }
        Start = Runtime.GetClock();
        Runtime.Send(new IEventHandle(proxy.ActorId, Edge, new TEvBlobStorage::TEvGet(id, shift, size, TInstant::Max(),
            NKikimrBlobStorage::FastRead), 0, ++GetCookie), 1);
        const TInstant barrier = Start + limit;
        Runtime.Schedule(barrier, nullptr, new TFakeSchedulerCookie, 1);
        Runtime.Sim([&] { return !Result.Finished && Runtime.GetClock() < barrier; });
        Responder = {};
        return std::move(Result);
    }

private:
    void CreateProxy(const TSetup& setup) {
        TBlobStorageProxyControlWrappers controls{
            .EnablePutBatching = TControlWrapper(DefaultEnablePutBatching),
            .EnableVPatch = TControlWrapper(DefaultEnableVPatch),
        };
        setup(controls);
        auto counters = Runtime.GetNode(1)->AppData->Counters;
        TIntrusivePtr<TDsProxyNodeMon> nodeMon = new TDsProxyNodeMon(counters, true);
        TDsProxyPerPoolCounters pools(counters);
        TProxy proxy;
        proxy.ActorId = Runtime.Register(CreateBlobStorageGroupProxyConfigured(TIntrusivePtr(Info), nullptr, true, nodeMon,
            pools.GetPoolCounters("test"), TBlobStorageProxyParameters{
                .UseActorSystemTimeInBSQueue = true,
                .Controls = std::move(controls),
            }), {}, 0, std::nullopt, 1);
        Runtime.Send(new IEventHandle(proxy.ActorId, Edge, new TEvRequestProxySessionsState), 1);
        proxy.Queues = Runtime.WaitForEdgeActorEvent<TEvProxySessionsState>(Edge, false)->Get()->GroupQueues;
        SimFor(TDuration::Seconds(1));

        // From now on the queue actors neither see the requests nor change the predictions.
        for (auto *vdisk : proxy.Queues->DisksByOrderNumber) {
            auto& queue = vdisk->Queues.GetQueue(NKikimrBlobStorage::GetFastRead);
            queue.ActorId = QueueStub;
            queue.FlowRecord = MakeIntrusive<NBackpressure::TFlowRecord>();
        }
        Proxies.push_back(std::move(proxy));
    }

    void SimFor(TDuration duration) {
        const TInstant barrier = Runtime.GetClock() + duration;
        Runtime.Schedule(barrier, nullptr, new TFakeSchedulerCookie, 1);
        Runtime.Sim([&] { return Runtime.GetClock() < barrier; });
    }

    void HandleVGet(IEventHandle& ev) {
        const auto& record = ev.Get<TEvBlobStorage::TEvVGet>()->Record;
        const TVDiskID vdiskId = VDiskIDFromVDiskID(record.GetVDiskID());
        TRead read{.Disk = Info->GetOrderNumber(vdiskId), .SentAt = Runtime.GetClock() - Start, .Items = {}};
        for (const auto& query : record.GetExtremeQueries()) {
            read.Items.push_back({LogoBlobIDFromLogoBlobID(query.GetId()).PartId(), (ui32)query.GetShift(),
                (ui32)query.GetSize()});
        }
        Y_ABORT_UNLESS(Responder);
        const TReply reply = Responder(read);
        Y_ABORT_UNLESS(reply.RepliedAt >= read.SentAt);

        auto res = std::make_unique<TEvBlobStorage::TEvVGetResult>();
        if (reply.Error) {
            res->MakeError(NKikimrProto::ERROR, "scripted error", record);
        } else {
            res->Record.SetStatus(NKikimrProto::OK);
            VDiskIDFromVDiskID(vdiskId, res->Record.MutableVDiskID());
            for (ui32 i = 0; i < record.ExtremeQueriesSize(); ++i) {
                const auto& query = record.GetExtremeQueries(i);
                const TLogoBlobID id = LogoBlobIDFromLogoBlobID(query.GetId());
                const ui64 cookieValue = query.GetCookie();
                const ui64 *cookie = query.HasCookie() ? &cookieValue : nullptr;
                switch (reply.Statuses[i]) {
                    case NKikimrProto::OK: {
                        const TRope& part = Parts[id.PartId() - 1];
                        const auto begin = part.begin() + query.GetShift();
                        TRope data(begin, begin + query.GetSize());
                        res->AddResult(NKikimrProto::OK, id, query.GetShift(), std::move(data), cookie);
                        break;
                    }
                    case NKikimrProto::NOT_YET:
                        res->AddResult(NKikimrProto::NOT_YET, id, query.GetShift(), static_cast<ui32>(query.GetSize()), cookie);
                        break;
                    default:
                        res->AddResult(reply.Statuses[i], id, cookie);
                        break;
                }
            }
        }
        Runtime.Schedule(Start + reply.RepliedAt, new IEventHandle(ev.Sender, ev.GetRecipientRewrite(), res.release(), 0,
            ev.Cookie), nullptr, 1);
        Result.Reads.push_back(std::move(read));
    }

    void HandleGetResult(IEventHandle& ev) {
        if (ev.Cookie != GetCookie) {
            return;
        }
        auto& msg = *ev.Get<TEvBlobStorage::TEvGetResult>();
        Result.Finished = true;
        Result.Duration = Runtime.GetClock() - Start;
        Result.Status = msg.Status == NKikimrProto::OK ? msg.Responses[0].Status : msg.Status;
        Result.DataIsCorrect = Result.Status == NKikimrProto::OK
            && msg.Responses[0].Buffer.ConvertToString() == Data.substr(QueryShift, QuerySize);
    }
};

} // NKikimr
