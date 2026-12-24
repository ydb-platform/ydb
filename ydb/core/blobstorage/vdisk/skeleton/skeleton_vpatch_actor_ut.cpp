#include "skeleton_vpatch_actor.h"
#include "skeleton_vmovedpatch_actor.h"

#include <ydb/core/blobstorage/backpressure/queue_backpressure_client.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>

#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/basics/appdata.h>


#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

    enum {
        Begin = EventSpaceBegin(TEvents::ES_USERSPACE),
        EvRequestEnd
    };

    struct TEvRequestEnd : TEventLocal<TEvRequestEnd, EvRequestEnd> {
        TEvRequestEnd() = default;
    };

    struct TVPatchDecoratorArgs {
        TActorId EdgeActor;
        bool IsCheckingEvents;
        TVector<ui64> SequenceOfReceivingEvents;
        TVector<ui64> SequenceOfSendingEvents;
    };

    struct TVPatchDecorator : public TTestDecorator {

        static constexpr bool CheckDyingState = false;
        bool InStateFunc = false;

        TActorId EdgeActor;

        TVector<ui64> SequenceOfReceivingEvents;
        TVector<ui64> SequenceOfSendingEvents;
        ui64 ReceivingIdx = 0;
        ui64 SendingIdx = 0;
        bool IsCheckingEvents = false;

        TVPatchDecorator(THolder<IActor> &&actor, TVPatchDecoratorArgs &args)
            : TTestDecorator(std::move(actor))
            , EdgeActor(args.EdgeActor)
            , SequenceOfReceivingEvents(std::move(args.SequenceOfReceivingEvents))
            , SequenceOfSendingEvents(std::move(args.SequenceOfSendingEvents))
            , IsCheckingEvents(args.IsCheckingEvents)
        {
        }

        virtual ~TVPatchDecorator() {
            if (NActors::TlsActivationContext) {
                std::unique_ptr<IEventBase> ev = NActors::MakeEventUnique<TEvRequestEnd>();
                TActivationContext::Send(IEventHandle::Create(EdgeActor, EdgeActor, ev.release()));
            }
        }

        bool DoBeforeSending(TAutoPtr<IEventHandle> &ev) override {
            if (ev->HasEvent()) {
                Cerr << "Send " << ev->GetTypeName() << Endl;
            } else {
                Cerr << "Send " << ev->Type << Endl;
            }
            if (IsCheckingEvents) {
                UNIT_ASSERT_LT_C(SendingIdx, SequenceOfSendingEvents.size(), "SequenceOfSendingEvents overbounded");
                UNIT_ASSERT_VALUES_EQUAL_C(SequenceOfSendingEvents[SendingIdx], ev->Type, "sending idx " << SendingIdx);
            }

            SendingIdx++;
            return true;
        }

        bool DoBeforeReceiving(TAutoPtr<IEventHandle> &ev, const TActorContext &/*ctx*/) override {
            if (ev->Type == TEvents::TSystem::PoisonPill) {
                PassAway();
                return false;
            }
            if (ev->HasEvent()) {
                Cerr << "Recv " << ev->GetTypeName() << Endl;
            } else {
                Cerr << "Recv " << ev->Type << Endl;
            }

            InStateFunc = true;
            if (IsCheckingEvents) {
                UNIT_ASSERT_LT_C(ReceivingIdx, SequenceOfReceivingEvents.size(), "SequenceOfReceivingEvents overbounded");
                UNIT_ASSERT_VALUES_EQUAL_C(SequenceOfReceivingEvents[ReceivingIdx], ev->Type, "receive idx " << ReceivingIdx);
            }

            ReceivingIdx++;
            return true;
        }

        void DoAfterReceiving(const TActorContext &/*ctx*/) override {
            InStateFunc = false;
        }
    };

    bool ScheduledFilterFunc(NActors::TTestActorRuntimeBase& runtime, TAutoPtr<NActors::IEventHandle>& event,
            TDuration delay, TInstant& deadline) {
        if (runtime.IsScheduleForActorEnabled(event->GetRecipientRewrite())) {
            deadline = runtime.GetTimeProvider()->Now() + delay;
            return false;
        }
        return true;
    }

    struct TVPatchTestGeneralData {
        TBlobStorageGroupType GType;
        TTestBasicRuntime Runtime; // TODO(kruall): change to lighter
        TVector<TActorId> EdgeActors;
        TLogoBlobID OriginalBlobId;
        TLogoBlobID PatchedBlobId;

        TInstant Deadline;
        TInstant Now;

        TVector<ui64> SequenceOfReceivingEvents;
        TVector<ui64> SequenceOfSendingEvents;
        bool IsCheckingEventsByDecorator = false;

        TVector<TActorId> VPatchActorIds;
        TVector<TVDiskID> VDiskIds;

        float ApproximateFreeSpaceShare = 0.1;
        ui32 StatusFlags = 1;

        // Response counters of the patch actor; the same ones that the skeleton passes to the actor in production code.
        TIntrusivePtr<::NMonitoring::TDynamicCounters> PatchCounters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        ::NMonitoring::TDynamicCounters::TCounterPtr PatchResMsgs = PatchCounters->GetCounter("PatchResMsgs");
        ::NMonitoring::TDynamicCounters::TCounterPtr PatchXorDiffResMsgs = PatchCounters->GetCounter("PatchXorDiffResMsgs");

        TVPatchTestGeneralData(const TBlobStorageGroupType &gType, ui32 blobSize, ui32 nodeCount = 1)
            : GType(gType)
            , Runtime(nodeCount, false)
            , OriginalBlobId(1, 2, 3, 4, blobSize, 6)
            , PatchedBlobId(1, 3, 3, 4, blobSize, 6)
            , Deadline()
        {
            InitLogLevels();
            Runtime.SetScheduledEventFilter(&ScheduledFilterFunc);
            Runtime.SetEventFilter([](NActors::TTestActorRuntimeBase&, TAutoPtr<NActors::IEventHandle>&) {
                return false;
            });

            TAppPrepare app;
            app.ClearDomainsAndHive();
            Runtime.Initialize(app.Unwrap());

            for (ui32 nodeIdx = 0; nodeIdx < nodeCount; ++nodeIdx) {
                EdgeActors.push_back(Runtime.AllocateEdgeActor(nodeIdx));
                TVDiskIdShort shortId(0, nodeIdx, 0);
                VDiskIds.emplace_back(0, 1, shortId);
            }

            Now = Runtime.GetCurrentTime();
        }

        void InitLogLevels() {
            Runtime.SetLogPriority(NKikimrServices::BS_VDISK_PATCH, NLog::PRI_DEBUG);
            Runtime.SetLogPriority(NActorsServices::TEST, NLog::PRI_DEBUG);
        }

        std::unique_ptr<TEvBlobStorage::TEvVPatchStart> CreateVPatchStart(TMaybe<ui64> cookie, ui32 nodeId = 0) const {
            return std::make_unique<TEvBlobStorage::TEvVPatchStart>(OriginalBlobId, PatchedBlobId, VDiskIds[nodeId], Deadline,
                    cookie, false);
        }

        std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> CreateVPatchDiff(ui8 partId, ui8 waitedXorDiffs,
                const TVector<TDiff> &diffs, TMaybe<ui64> cookie, ui8 nodeId = 0) const {
            std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = std::make_unique<TEvBlobStorage::TEvVPatchDiff>(TLogoBlobID(OriginalBlobId, partId),
                    TLogoBlobID(PatchedBlobId, partId), VDiskIds[nodeId], waitedXorDiffs, Deadline, cookie);
            for (auto &diffBlock : diffs) {
                diff->AddDiff(diffBlock.Offset, diffBlock.Buffer);
            }
            return std::move(diff);
        }

        std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> CreateForceEndVPatchDiff(ui8 partId, TMaybe<ui64> cookie) const {
            std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = std::make_unique<TEvBlobStorage::TEvVPatchDiff>(TLogoBlobID(OriginalBlobId, partId),
                    TLogoBlobID(PatchedBlobId, partId), VDiskIds[partId - 1], false, Deadline, cookie);
            diff->SetForceEnd();
            return std::move(diff);
        }

        template <typename DecoratorType = void>
        TActorId CreateTVPatchActor(TEvBlobStorage::TEvVPatchStart::TPtr &&ev, ui32 nodeId = 0,
                TIntrusivePtr<TVPatchCtx> patchCtx = {}) {
            if (!patchCtx) {
                patchCtx = MakeIntrusive<TVPatchCtx>();
                for (ui32 idx = 0; idx < VDiskIds.size(); ++idx) {
                    TVDiskIdShort id(VDiskIds[idx]);
                    patchCtx->AsyncBlobQueues.emplace(id, EdgeActors[idx]);
                }
            }

            THolder<IActor> actor{CreateSkeletonVPatchActor(EdgeActors[nodeId], GType,
                    ev, TInstant(), nullptr, nullptr, PatchResMsgs, PatchXorDiffResMsgs, nullptr, nullptr, patchCtx, VDiskIds[nodeId].ToString(), 0, nullptr)};

            if constexpr (!std::is_void_v<DecoratorType>) {
                TVPatchDecoratorArgs args{EdgeActors[nodeId], IsCheckingEventsByDecorator,
                        SequenceOfReceivingEvents, SequenceOfSendingEvents};
                actor = MakeHolder<DecoratorType>(std::move(actor), args);
            }

            VPatchActorIds.emplace_back(Runtime.Register(actor.Release(), nodeId));
            return VPatchActorIds.back();
        }

        void WaitEndTest() {
            for (TActorId &edgeActor : EdgeActors) {
                Runtime.GrabEdgeEventRethrow<TEvRequestEnd>({edgeActor});
            }
        }

        void ForceEndTest() {
            ui32 nodeCount = Runtime.GetNodeCount();
            for (ui32 nodeId = 0; nodeId < nodeCount; ++nodeId) {
                Runtime.Send(IEventHandle::Create(VPatchActorIds[nodeId], EdgeActors[nodeId],
                        new NActors::TEvents::TEvPoisonPill));
            }
            WaitEndTest();
        }
    };

    template<typename EventType>
    typename EventType::TPtr CreateEventHandle(const TActorId &recipient, const TActorId &sender,
            std::unique_ptr<EventType> &&ev)
    {
        return static_cast<TEventHandle<EventType>*>(IEventHandle::Create(recipient, sender, ev.release()));
    }



    Y_UNIT_TEST_SUITE(TVPatchTests) {

        void CheckMovedPatchPutStatus(NKikimrProto::EReplyStatus putStatus, ui32 flags, float share,
                ui32 expectedFlags, float expectedShare) {
            TVPatchTestGeneralData testData(TBlobStorageGroupType(TErasureType::ErasureNone), 4);
            TTestBasicRuntime& runtime = testData.Runtime;
            TActorId edge = testData.EdgeActors.front();
            TVDiskID disk = testData.VDiskIds.front();
            ui32 group = disk.GroupID.GetRawId();
            runtime.RegisterService(MakeBlobStorageProxyID(group), edge);
            TVDiskContextPtr vctx = MakeIntrusive<TVDiskContext>(edge,
                    std::make_shared<TBlobStorageGroupInfo::TTopology>(testData.GType, 1, 1, 1, true),
                    MakeIntrusive<::NMonitoring::TDynamicCounters>(), disk, nullptr, NPDisk::DEVICE_TYPE_SSD);
            TEvBlobStorage::TEvVMovedPatch::TPtr request = CreateEventHandle(edge, edge,
                    std::make_unique<TEvBlobStorage::TEvVMovedPatch>(group, group, testData.OriginalBlobId,
                        testData.PatchedBlobId, disk, false, 1, TInstant::Max()));
            request->Get()->AddDiff(0, TString("b"));
            request->Get()->AddDiff(2, TString("\0c", 2));
            TActorId actor = runtime.Register(CreateSkeletonVMovedPatchActor(edge,
                    {NKikimrBlobStorage::StatusIsValid, 0.5f}, request, nullptr, nullptr, 1, vctx));

            TEvBlobStorage::TEvGet::TPtr get = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvGet>(edge);
            UNIT_ASSERT(get);
            auto reply = NActors::MakeEventUnique<TEvBlobStorage::TEvGetResult>(NKikimrProto::OK, 1, group);
            reply->Responses[0].Status = NKikimrProto::OK;
            reply->Responses[0].Buffer = TRope(TString("aaaa"));
            runtime.Send(IEventHandle::Create(actor, edge, reply.release(), 0, get->Cookie));
            TEvBlobStorage::TEvPut::TPtr put = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvPut>(edge);
            UNIT_ASSERT(put);
            UNIT_ASSERT_VALUES_EQUAL(put->Get()->Buffer.ConvertToString(), TString("ba\0c", 4));
            runtime.Send(IEventHandle::Create(actor, edge,
                    NActors::NewEvent<TEvBlobStorage::TEvPutResult>(putStatus, testData.PatchedBlobId, flags, group, share), 0, put->Cookie));
            TEvBlobStorage::TEvVMovedPatchResult::TPtr result =
                    runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVMovedPatchResult>(edge);
            UNIT_ASSERT(result);
            const NKikimrBlobStorage::TEvVMovedPatchResult& record = result->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), putStatus);
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatusFlags(), expectedFlags);
            UNIT_ASSERT(record.HasApproximateFreeSpaceShare());
            UNIT_ASSERT_VALUES_EQUAL(record.GetApproximateFreeSpaceShare(), expectedShare);
        }

        Y_UNIT_TEST(MovedPatchReportsSuccessfulPutStatus) {
            ui32 cyan = NKikimrBlobStorage::StatusIsValid | NKikimrBlobStorage::StatusDiskSpaceCyan;
            CheckMovedPatchPutStatus(NKikimrProto::OK, cyan, 0.125f, cyan, 0.125f);
        }

        Y_UNIT_TEST(MovedPatchPutWithoutFreeSpaceMeasurement) {
            ui32 cyan = NKikimrBlobStorage::StatusIsValid | NKikimrBlobStorage::StatusDiskSpaceCyan;
            CheckMovedPatchPutStatus(NKikimrProto::OK, cyan, 0.0f, cyan, 0.0f);
        }

        Y_UNIT_TEST(MovedPatchUnchangedPutStatus) {
            CheckMovedPatchPutStatus(NKikimrProto::OK, NKikimrBlobStorage::StatusIsValid, 0.5f,
                    NKikimrBlobStorage::StatusIsValid, 0.5f);
        }

        Y_UNIT_TEST(MovedPatchFailedPutPreservesDiskStatus) {
            CheckMovedPatchPutStatus(NKikimrProto::ERROR,
                    NKikimrBlobStorage::StatusIsValid | NKikimrBlobStorage::StatusDiskSpaceCyan, 0.125f,
                    NKikimrBlobStorage::StatusIsValid, 0.5f);
        }

        struct TBlob {
            TLogoBlobID BlobId;
            TString Buffer;

            TBlob(const TLogoBlobID &blob, ui8 partId, const TString &buffer = "")
                : BlobId(blob, partId)
                , Buffer(buffer)
            {
            }

            TBlob(const TLogoBlobID &blob, ui8 partId, const TRope &buffer)
                : BlobId(blob, partId)
                , Buffer(buffer.ConvertToString())
            {
            }

            TBlob(const TLogoBlobID &blob, ui8 partId, ui32 bufferSize)
                : BlobId(blob, partId)
            {
                TStringBuilder str;
                for (ui32 idx = 0; idx < bufferSize; ++idx) {
                    str << 'a';
                }
                Buffer = str;
            }
        };

        bool PassFindingParts(TVPatchTestGeneralData &testData, NKikimrProto::EReplyStatus vGetStatus,
                const TVector<ui8> &foundParts, ui32 nodeId = 0, bool emptyRange = false) {
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[nodeId];
            TActorId vPatchActorId = testData.VPatchActorIds[nodeId];

            TAutoPtr<IEventHandle> handle;
            auto evVGetRange = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVGet>(handle);

            UNIT_ASSERT(evVGetRange->Record.HasCookie());
            UNIT_ASSERT(evVGetRange->Record.HasIndexOnly() && evVGetRange->Record.GetIndexOnly());
            std::unique_ptr<TEvBlobStorage::TEvVGetResult> evVGetRangeResult = std::make_unique<TEvBlobStorage::TEvVGetResult>(
                    vGetStatus, testData.VDiskIds[nodeId], testData.Now, evVGetRange->GetCachedByteSize(), &evVGetRange->Record,
                    nullptr, nullptr, nullptr, evVGetRange->Record.GetCookie(), handle->GetChannel(), 0);

            if (!emptyRange) {
                evVGetRangeResult->AddResult(NKikimrProto::OK, TLogoBlobID(testData.OriginalBlobId, 0));
                for (ui8 partId : foundParts) {
                    evVGetRangeResult->Record.MutableResult(0)->AddParts(partId);
                }
            }
            handle = IEventHandle::Create(vPatchActorId, edgeActor, evVGetRangeResult.release());
            runtime.Send(handle.Release());

            auto evVPatchFoundParts = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchFoundParts>(handle);
            NKikimrBlobStorage::TEvVPatchFoundParts &vPatchFoundParts = evVPatchFoundParts->Record;
            UNIT_ASSERT(vPatchFoundParts.HasCookie());
            UNIT_ASSERT(vPatchFoundParts.GetCookie() == nodeId);
            UNIT_ASSERT(vPatchFoundParts.HasStatus());
            UNIT_ASSERT_VALUES_EQUAL(vPatchFoundParts.GetStatus(),
                    vGetStatus == NKikimrProto::OK ? NKikimrProto::OK : NKikimrProto::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(vPatchFoundParts.OriginalPartsSize(), foundParts.size());
            if (vPatchFoundParts.OriginalPartsSize()) {
                TVector<ui8> parts;
                parts.reserve(vPatchFoundParts.OriginalPartsSize());
                for (ui64 part : vPatchFoundParts.GetOriginalParts()) {
                    UNIT_ASSERT(part <= TLogoBlobID::MaxPartId);
                    parts.push_back(part);
                }
                UNIT_ASSERT(foundParts == parts);
                return false;
            } else {
                return true;
            }
        }

        Y_UNIT_TEST(PeerQueuesFollowVPatchGenerationLifetime) {
            TVPatchTestGeneralData testData(TBlobStorageGroupType(TErasureType::Erasure4Plus2Block), 10);
            TTestBasicRuntime& runtime = testData.Runtime;
            TActorId edge = testData.EdgeActors.front();
            TActorId peer = runtime.AllocateEdgeActor();
            TDuration timeout = TDuration::Seconds(1);
            ui32 disks = testData.GType.BlobSubgroupSize();
            TVDiskContextPtr vCtx = MakeIntrusive<TVDiskContext>(edge,
                    std::make_shared<TBlobStorageGroupInfo::TTopology>(testData.GType, 1, disks, 1, true),
                    MakeIntrusive<::NMonitoring::TDynamicCounters>(), testData.VDiskIds.front(), nullptr, NPDisk::DEVICE_TYPE_SSD);
            TIntrusivePtr<TVPatchCtx> current;

            auto nextGeneration = [&](ui32 generation) {
                TBlobStorageGroupInfo::TDynamicInfo dynamic(testData.VDiskIds.front().GroupID, generation);
                dynamic.PushBackActorId(edge);
                for (ui32 i = 1; i < disks; ++i) {
                    dynamic.PushBackActorId(peer);
                }
                TIntrusivePtr<TBlobStorageGroupInfo> info = MakeIntrusive<TBlobStorageGroupInfo>(vCtx->Top,
                        std::move(dynamic), TString(), TMaybe<TKikimrScopeId>(), NPDisk::DEVICE_TYPE_SSD);
                info->Group.emplace().SetGroupGeneration(generation);
                size_t queueCount = runtime.RunCall([&] {
                    // Drop the skeleton's reference, then allocate queues for the next patch.
                    current = nullptr;
                    current = MakeIntrusive<TOwnedVPatchCtx>(edge, info, vCtx, false);
                    return current->AsyncBlobQueues.size();
                });
                UNIT_ASSERT_VALUES_EQUAL(queueCount, disks - 1);
                for (ui32 i = 1; i < disks; ++i) {
                    TEvBlobStorage::TEvVCheckReadiness::TPtr request =
                            runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVCheckReadiness>(peer, timeout);
                    UNIT_ASSERT(request);
                    runtime.Send(new IEventHandle(request->Sender, peer,
                            new TEvBlobStorage::TEvVCheckReadinessResult(NKikimrProto::OK, false), 0, request->Cookie));
                    TEvProxyQueueState::TPtr state = runtime.GrabEdgeEventRethrow<TEvProxyQueueState>(edge, timeout);
                    UNIT_ASSERT(state && state->Sender == request->Sender && state->Get()->IsConnected);
                }
                return current->AsyncBlobQueues; // Only copy IDs, not ownership.
            };
            auto checkLive = [&](const TQueueActorMap& queues, ui32 generation) {
                for (const auto& [disk, id] : queues) {
                    UNIT_ASSERT(runtime.FindActor(id));
                    runtime.SendAsync(new IEventHandle(id, edge, new TEvRequestProxyQueueState));
                    TEvProxyQueueState::TPtr state = runtime.GrabEdgeEventRethrow<TEvProxyQueueState>(edge, timeout);
                    UNIT_ASSERT(state && state->Sender == id && state->Get()->IsConnected);
                    UNIT_ASSERT(state->Get()->VDiskId == TVDiskID(0, generation, disk));
                    UNIT_ASSERT(state->Get()->QueueId == NKikimrBlobStorage::EVDiskQueueId::PutAsyncBlob);
                }
            };
            auto checkStopped = [&](const TQueueActorMap& queues) {
                for (const auto& [disk, id] : queues) {
                    // Go through the mailbox so the request follows any pending poison.
                    runtime.SendAsync(new IEventHandle(id, edge, new TEvRequestProxyQueueState, IEventHandle::FlagTrackDelivery));
                    TEvents::TEvUndelivered::TPtr reply = runtime.GrabEdgeEventRethrow<TEvents::TEvUndelivered>(edge, timeout);
                    UNIT_ASSERT(reply && reply->Get()->Reason == TEvents::TEvUndelivered::ReasonActorUnknown);
                    UNIT_ASSERT(reply->Get()->SourceType == TEvRequestProxyQueueState::EventType);
                    UNIT_ASSERT(!runtime.FindActor(id));
                }
            };

            TQueueActorMap first = nextGeneration(1);
            checkLive(first, 1);
            TEvBlobStorage::TEvVPatchStart::TPtr start = CreateEventHandle(edge, edge, testData.CreateVPatchStart(0));
            TActorId patch = testData.CreateTVPatchActor<TVPatchDecorator>(std::move(start), 0, current);
            TQueueActorMap second = nextGeneration(2);
            checkLive(first, 1); // The patch is still waiting for its index query.
            checkLive(second, 2);

            TQueueActorMap third = nextGeneration(3);
            checkStopped(second);
            checkLive(first, 1);
            checkLive(third, 3);

            UNIT_ASSERT(PassFindingParts(testData, NKikimrProto::OK, {}));
            runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(edge);
            runtime.Send(new IEventHandle(patch, edge, new TEvVPatchDyingConfirm));
            testData.WaitEndTest();
            checkStopped(first);
            checkLive(third, 3);
            bool released = runtime.RunCall([&] {
                current = nullptr;
                return !current;
            });
            UNIT_ASSERT(released);
            checkStopped(third);
        }

        void MakeVPatchFindingPartsTest(NKikimrProto::EReplyStatus vGetStatus, const TVector<ui8> &foundParts,
                TVector<ui64> &&receivingEvents, TVector<ui64> &&sendingEvents, bool emptyRange = false)
        {
            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            TVPatchTestGeneralData testData(type, 10);
            TActorId edgeActor = testData.EdgeActors[0];

            testData.IsCheckingEventsByDecorator = true;
            testData.SequenceOfReceivingEvents = std::move(receivingEvents);
            testData.SequenceOfSendingEvents = std::move(sendingEvents);

            std::unique_ptr<TEvBlobStorage::TEvVPatchStart> start = testData.CreateVPatchStart(0);
            TEvBlobStorage::TEvVPatchStart::TPtr ev = CreateEventHandle(edgeActor, edgeActor, std::move(start));
            TActorId vPatchActorId = testData.CreateTVPatchActor<TVPatchDecorator>(std::move(ev));

            bool isKilled = PassFindingParts(testData, vGetStatus, foundParts, 0, emptyRange);
            TAutoPtr<IEventHandle> handle;
            if (!isKilled) {
                std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = testData.CreateForceEndVPatchDiff(1, 0);
                handle = IEventHandle::Create(vPatchActorId, edgeActor, diff.release());
                testData.Runtime.Send(handle.Release());

                auto result = testData.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchResult>(handle);
                UNIT_ASSERT(result->Record.GetStatus() == NKikimrProto::OK);
                auto diyngRequest = testData.Runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(handle);
                UNIT_ASSERT(diyngRequest->PatchedBlobId == testData.PatchedBlobId);
                handle = IEventHandle::Create(vPatchActorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>());
                testData.Runtime.Send(handle.Release());
            } else {
                auto diyngRequest = testData.Runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(handle);
                UNIT_ASSERT(diyngRequest->PatchedBlobId == testData.PatchedBlobId);
                handle = IEventHandle::Create(vPatchActorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>());
                testData.Runtime.Send(handle.Release());
            }

            testData.WaitEndTest();
        }

        Y_UNIT_TEST(FindingPartsWithEmptyRange) {
            for (NKikimrProto::EReplyStatus status : {NKikimrProto::OK, NKikimrProto::ERROR}) {
                MakeVPatchFindingPartsTest(status, {}, {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchDyingConfirm,
                }, {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVPatchDyingRequest,
                }, /*emptyRange=*/true);
            }
        }

        Y_UNIT_TEST(FindingPartsWhenPartsAreDontExist) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVPatchDyingRequest};
            MakeVPatchFindingPartsTest(NKikimrProto::OK, {}, std::move(receivingEvents), std::move(sendingEvents));
        }

        Y_UNIT_TEST(FindingPartsWhenOnlyOnePartExists) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchDiff,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVPatchResult,
                    TEvBlobStorage::EvVPatchDyingRequest};
            MakeVPatchFindingPartsTest(NKikimrProto::OK, {1}, std::move(receivingEvents), std::move(sendingEvents));
        }

        Y_UNIT_TEST(FindingPartsWhenSeveralPartsExist) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchDiff,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVPatchResult,
                    TEvBlobStorage::EvVPatchDyingRequest};
            MakeVPatchFindingPartsTest(NKikimrProto::OK, {1, 2}, std::move(receivingEvents), std::move(sendingEvents));
        }

        Y_UNIT_TEST(FindingPartsWhenError) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVPatchDyingRequest};
            MakeVPatchFindingPartsTest(NKikimrProto::ERROR, {}, std::move(receivingEvents), std::move(sendingEvents));
        }

        Y_UNIT_TEST(FindingPartsWithTimeout) {
            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            TVPatchTestGeneralData testData(type, 10);
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[0];

            testData.IsCheckingEventsByDecorator = true;
            testData.SequenceOfReceivingEvents = {
                    TEvents::TSystem::Bootstrap,
                    TKikimrEvents::TSystem::Wakeup,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            testData.SequenceOfSendingEvents = {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVPatchDyingRequest};

            std::unique_ptr<TEvBlobStorage::TEvVPatchStart> start = testData.CreateVPatchStart(0);
            TEvBlobStorage::TEvVPatchStart::TPtr ev = CreateEventHandle(edgeActor, edgeActor, std::move(start));
            TActorId actorId = testData.CreateTVPatchActor<TVPatchDecorator>(std::move(ev));

            runtime.EnableScheduleForActor(actorId);

            TAutoPtr<IEventHandle> handle;
            auto evVPatchFoundParts = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchFoundParts>(handle);
            NKikimrBlobStorage::TEvVPatchFoundParts &vPatchFoundParts = evVPatchFoundParts->Record;
            UNIT_ASSERT_VALUES_EQUAL(vPatchFoundParts.GetStatus(), NKikimrProto::ERROR);

            auto dyingRequest = runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(handle);
            UNIT_ASSERT_VALUES_EQUAL(dyingRequest->PatchedBlobId, testData.PatchedBlobId);
            handle = IEventHandle::Create(actorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>());
            testData.Runtime.Send(handle.Release());
            testData.WaitEndTest();
        }

        Y_UNIT_TEST(RejectsDistributedPatchBlock82) {
            TVPatchTestGeneralData testData(TErasureType::Erasure8Plus2Block, 10);
            auto edge = testData.EdgeActors[0];
            auto ev = CreateEventHandle(edge, edge, testData.CreateVPatchStart(0));
            auto actor = testData.CreateTVPatchActor<TVPatchDecorator>(std::move(ev));
            TAutoPtr<IEventHandle> handle;
            auto result = testData.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchFoundParts>(handle);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::ERROR);
            auto dying = testData.Runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(handle);
            UNIT_ASSERT_VALUES_EQUAL(dying->PatchedBlobId, testData.PatchedBlobId);
            testData.Runtime.Send(IEventHandle::Create(actor, edge, NActors::NewEvent<TEvVPatchDyingConfirm>()));
            testData.WaitEndTest();
        }

        Y_UNIT_TEST(FiniteDeadlineIsPreserved) {
            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            TVPatchTestGeneralData testData(type, 10);
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[0];

            runtime.AdvanceCurrentTime(TDuration::Seconds(100));
            testData.Deadline = runtime.GetCurrentTime() + TDuration::Seconds(10);

            std::unique_ptr<TEvBlobStorage::TEvVPatchStart> start = testData.CreateVPatchStart(0);
            TEvBlobStorage::TEvVPatchStart::TPtr ev = CreateEventHandle(edgeActor, edgeActor, std::move(start));
            testData.CreateTVPatchActor<TVPatchDecorator>(std::move(ev));

            auto vGet = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVGet>({edgeActor});
            const auto& record = vGet->Get()->Record;
            UNIT_ASSERT(record.HasMsgQoS());
            UNIT_ASSERT(record.GetMsgQoS().HasDeadlineSeconds());
            UNIT_ASSERT_VALUES_EQUAL(record.GetMsgQoS().GetDeadlineSeconds(), testData.Deadline.Seconds());

            testData.ForceEndTest();
        }

        void CheckWakeupDuringTeardown(bool wakeupFirst) {
            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            TVPatchTestGeneralData testData(type, 10);
            TTestActorRuntimeBase& runtime = testData.Runtime;
            TActorId edge = testData.EdgeActors[0];

            testData.IsCheckingEventsByDecorator = true;
            testData.SequenceOfReceivingEvents = {
                TEvents::TSystem::Bootstrap,
                TEvBlobStorage::EvVGetResult,
                TEvBlobStorage::EvVPatchDiff,
            };
            if (wakeupFirst) {
                testData.SequenceOfReceivingEvents.push_back(TKikimrEvents::TSystem::Wakeup);
            }
            testData.SequenceOfReceivingEvents.push_back(TEvBlobStorage::EvVPatchDyingConfirm);
            testData.SequenceOfSendingEvents = {
                TEvBlobStorage::EvVGet,
                TEvBlobStorage::EvVPatchFoundParts,
                TEvBlobStorage::EvVPatchResult,
                TEvBlobStorage::EvVPatchDyingRequest,
            };

            TEvBlobStorage::TEvVPatchStart::TPtr start = CreateEventHandle(edge, edge, testData.CreateVPatchStart(0));
            TActorId actor = testData.CreateTVPatchActor<TVPatchDecorator>(std::move(start));
            UNIT_ASSERT(!PassFindingParts(testData, NKikimrProto::OK, {1}));
            runtime.Send(new IEventHandle(actor, edge, testData.CreateForceEndVPatchDiff(1, 0).release()));
            TEvBlobStorage::TEvVPatchResult::TPtr result = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrProto::OK);
            TEvVPatchDyingRequest::TPtr dying = runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(edge);
            UNIT_ASSERT(dying->Get()->PatchedBlobId == testData.PatchedBlobId);
            UNIT_ASSERT(runtime.FindActor(actor));

            if (wakeupFirst) {
                runtime.Send(new IEventHandle(actor, edge, new TKikimrEvents::TEvWakeup));
            }
            runtime.Send(new IEventHandle(actor, edge, new TEvVPatchDyingConfirm));
            testData.WaitEndTest();
            UNIT_ASSERT(!runtime.FindActor(actor));

            if (!wakeupFirst) {
                // A wakeup arriving after confirmation must find no registered patch actor.
                runtime.Send(new IEventHandle(actor, edge, new TKikimrEvents::TEvWakeup, IEventHandle::FlagTrackDelivery));
                TEvents::TEvUndelivered::TPtr undelivered = runtime.GrabEdgeEventRethrow<TEvents::TEvUndelivered>(edge);
                UNIT_ASSERT(undelivered->Get()->SourceType == TKikimrEvents::TSystem::Wakeup);
                UNIT_ASSERT(undelivered->Get()->Reason == TEvents::TEvUndelivered::ReasonActorUnknown);
            }
        }

        Y_UNIT_TEST(LateWakeupBeforeDyingConfirm) {
            CheckWakeupDuringTeardown(true);
        }

        Y_UNIT_TEST(LateWakeupAfterDyingConfirm) {
            CheckWakeupDuringTeardown(false);
        }

        bool PassPullingPart(TVPatchTestGeneralData &testData, NKikimrProto::EReplyStatus vGetStatus,
                const TBlob &blob, ui32 nodeId = 0) {
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[nodeId];
            TActorId vPatchActorId = testData.VPatchActorIds[nodeId];


            auto vGetHandle = testData.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVGet>({edgeActor});
            auto evVGet = vGetHandle->Get();

            UNIT_ASSERT(evVGet->Record.HasCookie());
            UNIT_ASSERT(!evVGet->Record.HasIndexOnly() || !evVGet->Record.GetIndexOnly());

            std::unique_ptr<TEvBlobStorage::TEvVGetResult> evVGetResult = std::make_unique<TEvBlobStorage::TEvVGetResult>(
                    vGetStatus, testData.VDiskIds[nodeId], testData.Now, evVGet->GetCachedByteSize(), &evVGet->Record,
                    nullptr, nullptr, nullptr, evVGet->Record.GetCookie(), vGetHandle->GetChannel(), 0);
            evVGetResult->AddResult(NKikimrProto::OK, blob.BlobId, 0, TRope(blob.Buffer));

            runtime.Send(IEventHandle::Create(vPatchActorId, edgeActor, evVGetResult.release()));

            return vGetStatus != NKikimrProto::OK;
        }

        bool PassStoringPart(TVPatchTestGeneralData &testData, NKikimrProto::EReplyStatus vPutStatus, const TBlob &blob,
                ui32 nodeId = 0)
        {
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[nodeId];
            TActorId vPatchActorId = testData.VPatchActorIds[nodeId];

            TAutoPtr<IEventHandle> handle;
            auto vPut = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPut>(handle);
            NKikimrBlobStorage::TEvVPut &record = vPut->Record;

            UNIT_ASSERT(record.HasCookie());
            ui64 cookie = record.GetCookie();
            TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(record.GetBlobID());
            UNIT_ASSERT_VALUES_EQUAL(blobId, blob.BlobId);
            UNIT_ASSERT_C(vPut->GetBuffer() == blob.Buffer, "NodeId# " << nodeId);

            TOutOfSpaceStatus oos = TOutOfSpaceStatus(testData.StatusFlags, testData.ApproximateFreeSpaceShare);
            std::unique_ptr<TEvBlobStorage::TEvVPutResult> vPutResult = std::make_unique<TEvBlobStorage::TEvVPutResult>(
                    vPutStatus, blobId, testData.VDiskIds[nodeId], &cookie, oos, testData.Now,
                    0, &record, nullptr, nullptr, nullptr, vPut->GetBufferBytes(), 0, "");

            handle = IEventHandle::Create(vPatchActorId, edgeActor, vPutResult.release());
            runtime.Send(handle.Release());
            return true;
        }

        void MakeVPatchTest(NKikimrProto::EReplyStatus pullingStatus, NKikimrProto::EReplyStatus storingStatus,
                ui32 partSize, const TVector<ui8> &foundPartIds, ui8 pullingPart, ui32 xorReceiverCount,
                TVector<ui64> &&receivingEvents, TVector<ui64> &&sendingEvents)
        {
            Y_UNUSED(xorReceiverCount);
            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            TVPatchTestGeneralData testData(type, 10);
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[0];

            testData.IsCheckingEventsByDecorator = true;
            testData.SequenceOfReceivingEvents = std::move(receivingEvents);
            testData.SequenceOfSendingEvents = std::move(sendingEvents);

            std::unique_ptr<TEvBlobStorage::TEvVPatchStart> start = testData.CreateVPatchStart(0);
            TEvBlobStorage::TEvVPatchStart::TPtr ev = CreateEventHandle(edgeActor, edgeActor, std::move(start));
            TActorId vPatchActorId = testData.CreateTVPatchActor<TVPatchDecorator>(std::move(ev));


            bool isKilled = false;
            isKilled = PassFindingParts(testData, NKikimrProto::OK, foundPartIds);
            UNIT_ASSERT(!isKilled);

            std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = testData.CreateVPatchDiff(pullingPart, false, {}, 0);
            TAutoPtr<IEventHandle> handle;

            handle = IEventHandle::Create(vPatchActorId, edgeActor, diff.release());
            runtime.Send(handle.Release());
            TBlob pullingBlob(testData.OriginalBlobId, pullingPart, partSize);

            isKilled = PassPullingPart(testData, pullingStatus, pullingBlob);
            if (isKilled) {
                auto result = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchResult>(handle);
                UNIT_ASSERT(result->Record.GetStatus() == NKikimrProto::ERROR);
                handle = IEventHandle::Create(vPatchActorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>());
                runtime.Send(handle.Release());
                testData.WaitEndTest();
                return;
            }

            TBlob storingBlob = pullingBlob;
            storingBlob.BlobId = TLogoBlobID(testData.PatchedBlobId, pullingPart);
            isKilled = PassStoringPart(testData, storingStatus, storingBlob);
            NKikimrProto::EReplyStatus expectedResultStatus =
                    (storingStatus != NKikimrProto::OK) ? NKikimrProto::ERROR : NKikimrProto::OK;

            auto result = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchResult>(handle);
            UNIT_ASSERT(result->Record.GetStatus() == expectedResultStatus);
            UNIT_ASSERT(result->Record.GetStatusFlags() == testData.StatusFlags);
            UNIT_ASSERT(result->Record.GetApproximateFreeSpaceShare() == testData.ApproximateFreeSpaceShare);


            auto diyngRequest = testData.Runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(handle);
            UNIT_ASSERT(diyngRequest->PatchedBlobId == testData.PatchedBlobId);
            handle = IEventHandle::Create(vPatchActorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>());
            testData.Runtime.Send(handle.Release());
            testData.WaitEndTest();
        }

        Y_UNIT_TEST(PatchPartOk) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchDiff,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPutResult,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPut,
                    TEvBlobStorage::EvVPatchResult,
                    TEvBlobStorage::EvVPatchDyingRequest};

            TVector<ui8> foundPartIds = {1};
            MakeVPatchTest(NKikimrProto::OK, NKikimrProto::OK, 100, {1}, 1, 0,
                    std::move(receivingEvents), std::move(sendingEvents));
        }

        Y_UNIT_TEST(PatchPartGetError) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchDiff,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchResult,
                    TEvBlobStorage::EvVPatchDyingRequest};

            TVector<ui8> foundPartIds = {1};
            MakeVPatchTest(NKikimrProto::ERROR, NKikimrProto::OK, 100, {1}, 1, 0,
                    std::move(receivingEvents), std::move(sendingEvents));
        }

        Y_UNIT_TEST(PatchPartPutError) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchDiff,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPutResult,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPut,
                    TEvBlobStorage::EvVPatchResult,
                    TEvBlobStorage::EvVPatchDyingRequest};

            TVector<ui8> foundPartIds = {1};
            MakeVPatchTest(NKikimrProto::OK, NKikimrProto::ERROR, 100, {1}, 1, 0,
                    std::move(receivingEvents), std::move(sendingEvents));
        }

        void SendXorDiff(TVPatchTestGeneralData &testData, const TVector<TDiff> &xorDiffs, ui32 toPart, ui32 nodeId = 0) {
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[nodeId];
            TActorId vPatchActorId = testData.VPatchActorIds[nodeId];
            TVDiskID vDiskId = testData.VDiskIds[nodeId];

            std::unique_ptr<TEvBlobStorage::TEvVPatchXorDiff> xorDiff = std::make_unique<TEvBlobStorage::TEvVPatchXorDiff>(
                    TLogoBlobID(testData.OriginalBlobId, toPart),
                    TLogoBlobID(testData.PatchedBlobId, toPart),
                    vDiskId, toPart, testData.Deadline, 0);
            for (auto &diff : xorDiffs) {
                xorDiff->AddDiff(diff.Offset, diff.Buffer);
            }

            runtime.Send(IEventHandle::Create(vPatchActorId, edgeActor, xorDiff.release()));
        }

        void ReceiveVPatchResult(TVPatchTestGeneralData &testData, NKikimrProto::EReplyStatus status) {
            TAutoPtr<IEventHandle> handle;
            auto result = testData.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchResult>(handle);
            UNIT_ASSERT(result->Record.GetStatus() == status);
        }

        void MakeXorDiffFaultToleranceTest(NKikimrProto::EReplyStatus status, ui64 partSize,
                const TVector<TDiff> &diffs, TVector<ui64> &&receivingEvents, TVector<ui64> &&sendingEvents)
        {
            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            TVPatchTestGeneralData testData(type, partSize);
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[0];

            testData.IsCheckingEventsByDecorator = true;
            testData.SequenceOfReceivingEvents = std::move(receivingEvents);
            testData.SequenceOfSendingEvents = std::move(sendingEvents);

            std::unique_ptr<TEvBlobStorage::TEvVPatchStart> start = testData.CreateVPatchStart(0);
            TEvBlobStorage::TEvVPatchStart::TPtr ev = CreateEventHandle(edgeActor, edgeActor, std::move(start));
            TActorId vPatchActorId = testData.CreateTVPatchActor<TVPatchDecorator>(std::move(ev));

            ui8 partId = type.DataParts() + 1;
            bool isKilled = false;
            isKilled = PassFindingParts(testData, NKikimrProto::OK, {partId});
            UNIT_ASSERT(!isKilled);

            SendXorDiff(testData, diffs, type.DataParts());
            std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = testData.CreateVPatchDiff(partId, 1, {}, 0);

            runtime.Send(IEventHandle::Create(vPatchActorId, edgeActor, diff.release()));

            if (status != NKikimrProto::OK) {
                TAutoPtr<IEventHandle> handle;
                testData.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchXorDiffResult>(handle);
                ReceiveVPatchResult(testData, status);
                handle = IEventHandle::Create(vPatchActorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>());
                runtime.Send(handle.Release());

                auto diyngRequest = testData.Runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(handle);
                UNIT_ASSERT(diyngRequest->PatchedBlobId == testData.PatchedBlobId);
                handle = IEventHandle::Create(vPatchActorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>());
                testData.Runtime.Send(handle.Release());

                testData.WaitEndTest();
            } else {
                testData.ForceEndTest();
            }

        }

        Y_UNIT_TEST(PatchPartFastXorDiffWithEmptyDiffBuffer) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchXorDiff,
                    TEvBlobStorage::EvVPatchDiff,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPutResult,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVPatchXorDiffResult,
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPut,
                    TEvBlobStorage::EvVPatchResult,
                    TEvBlobStorage::EvVPatchDyingRequest};

            TVector<TDiff> diffs;
            diffs.emplace_back("", 0, true, false);
            MakeXorDiffFaultToleranceTest(NKikimrProto::OK, 100, diffs,
                    std::move(receivingEvents), std::move(sendingEvents));
        }

        Y_UNIT_TEST(PatchPartFastXorDiffBeyoundBlob) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchXorDiff,
                    TEvBlobStorage::EvVPatchDiff,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVPatchXorDiffResult,
                    TEvBlobStorage::EvVPatchDyingRequest,
                    TEvBlobStorage::EvVPatchResult};

            TVector<TDiff> diffs;
            diffs.emplace_back("", 100, true, false);
            MakeXorDiffFaultToleranceTest(NKikimrProto::ERROR, 100, diffs,
                    std::move(receivingEvents), std::move(sendingEvents));
        }

        Y_UNIT_TEST(PatchPartFastXorDiffDisorder) {
            TVector<ui64> receivingEvents {
                    TEvents::TSystem::Bootstrap,
                    TEvBlobStorage::EvVGetResult,
                    TEvBlobStorage::EvVPatchXorDiff,
                    TEvBlobStorage::EvVPatchDiff,
                    TEvBlobStorage::EvVPatchDyingConfirm};
            TVector<ui64> sendingEvents {
                    TEvBlobStorage::EvVGet,
                    TEvBlobStorage::EvVPatchFoundParts,
                    TEvBlobStorage::EvVPatchXorDiffResult,
                    TEvBlobStorage::EvVPatchDyingRequest,
                    TEvBlobStorage::EvVPatchResult};

            TVector<TDiff> diffs;
            diffs.emplace_back("aa", 3, true, false);
            diffs.emplace_back("aa", 0, true, false);
            MakeXorDiffFaultToleranceTest(NKikimrProto::ERROR, 100, diffs,
                    std::move(receivingEvents), std::move(sendingEvents));
        }

        // Checks that responses to TEvVPatchXorDiff are counted as PatchXorDiffResMsgs and the final TEvVPatchResult as
        // PatchResMsgs; before the fix both were counted as PatchResMsgs.
        Y_UNIT_TEST(PatchXorDiffResMsgsCountedSeparately) {
            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            ui32 partSize = 100;
            TVPatchTestGeneralData testData(type, partSize);
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[0];

            std::unique_ptr<TEvBlobStorage::TEvVPatchStart> start = testData.CreateVPatchStart(0);
            TEvBlobStorage::TEvVPatchStart::TPtr ev = CreateEventHandle(edgeActor, edgeActor, std::move(start));
            TActorId vPatchActorId = testData.CreateTVPatchActor<TVPatchDecorator>(std::move(ev));

            ui8 partId = type.DataParts() + 1;
            bool isKilled = PassFindingParts(testData, NKikimrProto::OK, {partId});
            UNIT_ASSERT(!isKilled);

            TVector<TDiff> xorDiffs;
            // Non-empty aligned xor mask (zeros) so that ApplyXorDiff does not hit VERIFY(begin < end);
            // xoring with zeros leaves the part data unchanged for PassStoringPart.
            xorDiffs.emplace_back(TString(8, '\0'), 0, true, true);
            for (ui32 xorIdx = 0; xorIdx < 2; ++xorIdx) {
                SendXorDiff(testData, xorDiffs, type.DataParts());
                TEvBlobStorage::TEvVPatchXorDiffResult::TPtr xorResult =
                    runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchXorDiffResult>({edgeActor});
                UNIT_ASSERT_VALUES_EQUAL(xorResult->Get()->Record.GetStatus(), NKikimrProto::OK);
            }

            std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = testData.CreateVPatchDiff(partId, 2, {}, 0);
            TAutoPtr<IEventHandle> handle;
            runtime.Send(IEventHandle::Create(vPatchActorId, edgeActor, diff.release()));

            TBlob pullingBlob(testData.OriginalBlobId, partId, partSize);
            isKilled = PassPullingPart(testData, NKikimrProto::OK, pullingBlob);
            UNIT_ASSERT(!isKilled);

            // PassStoringPart always returns true; the success is checked by the OK VPatchResult below.
            TBlob storingBlob(testData.PatchedBlobId, partId, pullingBlob.Buffer);
            PassStoringPart(testData, NKikimrProto::OK, storingBlob);

            ReceiveVPatchResult(testData, NKikimrProto::OK);
            TEvVPatchDyingRequest *dying = runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(handle);
            UNIT_ASSERT(dying->PatchedBlobId == testData.PatchedBlobId);
            runtime.Send(IEventHandle::Create(vPatchActorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>()));
            testData.WaitEndTest();

            UNIT_ASSERT_VALUES_EQUAL(testData.PatchResMsgs->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(testData.PatchXorDiffResMsgs->Val(), 2);
        }

        // A single erroneous response to TEvVPatchXorDiff (the diff arrived when the actor was already in ErrorState)
        // is counted only as PatchXorDiffResMsgs; the final TEvVPatchResult is counted as PatchResMsgs.
        Y_UNIT_TEST(PatchXorDiffErrorCountedSeparately) {
            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            ui32 partSize = 100;
            TVPatchTestGeneralData testData(type, partSize);
            TTestActorRuntimeBase &runtime = testData.Runtime;
            TActorId edgeActor = testData.EdgeActors[0];

            std::unique_ptr<TEvBlobStorage::TEvVPatchStart> start = testData.CreateVPatchStart(0);
            TEvBlobStorage::TEvVPatchStart::TPtr ev = CreateEventHandle(edgeActor, edgeActor, std::move(start));
            TActorId vPatchActorId = testData.CreateTVPatchActor<TVPatchDecorator>(std::move(ev));

            ui8 partId = type.DataParts() + 1;
            bool isKilled = PassFindingParts(testData, NKikimrProto::OK, {partId});
            UNIT_ASSERT(!isKilled);

            // The diff goes beyond the blob part, so the actor replies with ERROR and falls into ErrorState.
            TVector<TDiff> badDiffs;
            badDiffs.emplace_back("", partSize, true, false);
            std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = testData.CreateVPatchDiff(partId, 0, badDiffs, 0);
            TAutoPtr<IEventHandle> handle;
            runtime.Send(IEventHandle::Create(vPatchActorId, edgeActor, diff.release()));
            ReceiveVPatchResult(testData, NKikimrProto::ERROR);
            TEvVPatchDyingRequest *dying = runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(handle);
            UNIT_ASSERT(dying->PatchedBlobId == testData.PatchedBlobId);
            // The final TEvVPatchResult is already counted, the xor diff response is not counted yet.
            UNIT_ASSERT_VALUES_EQUAL(testData.PatchResMsgs->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(testData.PatchXorDiffResMsgs->Val(), 0);
            // The actor stays in ErrorState until TEvVPatchDyingConfirm, do not confirm it yet.

            TVector<TDiff> xorDiffs;
            // Non-empty aligned xor mask (zeros) so that ApplyXorDiff does not hit VERIFY(begin < end);
            // xoring with zeros leaves the part data unchanged for PassStoringPart.
            xorDiffs.emplace_back(TString(8, '\0'), 0, true, true);
            SendXorDiff(testData, xorDiffs, type.DataParts());
            TEvBlobStorage::TEvVPatchXorDiffResult *xorResult =
                runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchXorDiffResult>(handle);
            UNIT_ASSERT_VALUES_EQUAL(xorResult->Record.GetStatus(), NKikimrProto::ERROR);

            runtime.Send(IEventHandle::Create(vPatchActorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>()));
            testData.WaitEndTest();

            UNIT_ASSERT_VALUES_EQUAL(testData.PatchResMsgs->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(testData.PatchXorDiffResMsgs->Val(), 1);
        }

        void MakeFullVPatchTest(const TBlobStorageGroupType &type, const TString &data, const TVector<TDiff> &diffs,
                bool quickXorDiffs = false)
        {
            ui32 nodeCount = type.TotalPartCount();
            TVPatchTestGeneralData testData(type, data.size(), nodeCount);

            for (ui32 nodeIdx = 0; nodeIdx < nodeCount; ++nodeIdx) {
                std::unique_ptr<TEvBlobStorage::TEvVPatchStart> start = testData.CreateVPatchStart(nodeIdx, nodeIdx);
                TActorId edgeActor = testData.EdgeActors[nodeIdx];
                TEvBlobStorage::TEvVPatchStart::TPtr ev = CreateEventHandle(edgeActor, edgeActor, std::move(start));
                testData.CreateTVPatchActor<TVPatchDecorator>(std::move(ev), nodeIdx);
            }

            TString savedData = TString::Uninitialized(data.size());
            memcpy(savedData.begin(), data.begin(), data.size());

            TString result = TString::Uninitialized(data.size());
            memcpy(result.begin(), data.begin(), data.size());
            ui8 *resultBytes = reinterpret_cast<ui8*>(const_cast<char*>(result.data()));
            type.ApplyDiff(TErasureType::CrcModeNone, resultBytes, diffs);
            TDataPartSet partSet;
            TDataPartSet resultPartSet;
            TDataPartSet savedPartSet;
            type.SplitData(TErasureType::CrcModeNone, data, partSet);
            type.SplitData(TErasureType::CrcModeNone, savedData, savedPartSet);
            type.SplitData(TErasureType::CrcModeNone, result, resultPartSet);

            TPartDiffSet diffSet;
            type.SplitDiffs(TErasureType::CrcModeNone, data.size(), diffs, diffSet);

            for (ui32 nodeIdx = 0; nodeIdx < nodeCount; ++nodeIdx) {
                ui8 partId = nodeIdx + 1;
                if (PassFindingParts(testData, NKikimrProto::OK, {partId}, nodeIdx)) {
                    TActorId edgeActor = testData.EdgeActors[nodeIdx];
                    TActorId vPatchActorId = testData.VPatchActorIds[nodeIdx];
                    TAutoPtr<IEventHandle> handle;
                    auto diyngRequest = testData.Runtime.GrabEdgeEventRethrow<TEvVPatchDyingRequest>(handle);
                    UNIT_ASSERT(diyngRequest->PatchedBlobId == testData.PatchedBlobId);
                    handle = IEventHandle::Create(vPatchActorId, edgeActor, NActors::NewEvent<TEvVPatchDyingConfirm>());
                    testData.Runtime.Send(handle.Release());
                }
            }

            ui32 dataPartCount = type.DataParts();
            ui32 totalPartCount = type.TotalPartCount();

            ui32 dataDiffCount = 0;
            for (ui32 partIdx = 0; partIdx < dataPartCount; ++partIdx) {
                ui32 partId = partIdx + 1;
                std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = testData.CreateVPatchDiff(partId, 0,
                        diffSet.PartDiffs[partIdx].Diffs, 0, partIdx);

                for (ui32 parityPartIdx = dataPartCount; parityPartIdx < totalPartCount; ++parityPartIdx) {
                    diff->AddXorReceiver(testData.VDiskIds[parityPartIdx], parityPartIdx + 1);
                }

                testData.Runtime.Send(IEventHandle::Create(testData.VPatchActorIds[partIdx], testData.EdgeActors[partIdx],
                        diff.release()));
                dataDiffCount++;
            }

            for (ui32 partIdx = 0; partIdx < dataPartCount; ++partIdx) {
                ui32 partId = partIdx + 1;
                TBlob pullingBlob(testData.OriginalBlobId, partId, partSet.Parts[partIdx].OwnedString);
                PassPullingPart(testData, NKikimrProto::OK, pullingBlob, partIdx);
            }

            if (!quickXorDiffs) {
                for (ui32 partIdx = dataPartCount; partIdx < totalPartCount; ++partIdx) {
                    ui32 partId = partIdx + 1;
                    std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = testData.CreateVPatchDiff(partId, dataDiffCount,
                            {}, 0, partIdx);
                    testData.Runtime.Send(IEventHandle::Create(testData.VPatchActorIds[partIdx], testData.EdgeActors[partIdx],
                            diff.release()));
                }

                for (ui32 partIdx = dataPartCount; partIdx < totalPartCount; ++partIdx) {
                    ui32 partId = partIdx + 1;
                    TBlob pullingBlob(testData.OriginalBlobId, partId, savedPartSet.Parts[partIdx].OwnedString);
                    PassPullingPart(testData, NKikimrProto::OK, pullingBlob, partIdx);
                }
            }

            for (ui32 partIdx = dataPartCount; partIdx < totalPartCount; ++partIdx) {
                for (ui32 dataDiffIdx = 0; dataDiffIdx < dataDiffCount; ++dataDiffIdx) {
                    TActorId edgeActor = testData.EdgeActors[partIdx];
                    auto handle = testData.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchXorDiff>({edgeActor});
                    auto &record = handle->Get()->Record;

                    ui8 fromPartId = record.GetFromPartId();
                    ui32 patchedPartId = LogoBlobIDFromLogoBlobID(record.GetPatchedPartBlobId()).PartId();

                    TVector<TDiff> xorDiffs;
                    const ui8 *buffer = reinterpret_cast<const ui8*>(partSet.Parts[fromPartId - 1].OwnedString.GetContiguousSpan().data());
                    testData.GType.MakeXorDiff(TErasureType::CrcModeNone, data.size(), buffer, diffSet.PartDiffs[fromPartId - 1].Diffs, &xorDiffs);

                    UNIT_ASSERT_VALUES_EQUAL_C(xorDiffs.size(), record.DiffsSize(), "from# " << (ui32)fromPartId);
                    for (ui32 idx = 0; idx < xorDiffs.size(); ++idx) {
                        UNIT_ASSERT_VALUES_EQUAL_C(xorDiffs[idx].Offset, record.GetDiffs(idx).GetOffset(), "from# " << (ui32)fromPartId);
                        UNIT_ASSERT_EQUAL(xorDiffs[idx].Buffer, record.GetDiffs(idx).GetBuffer());
                    }

                    TActorId patchActor = testData.VPatchActorIds[patchedPartId - 1];
                    testData.Runtime.Send(IEventHandle::Create(patchActor, edgeActor, handle->Release().Release(), handle->Flags,
                            handle->Cookie, nullptr));
                    testData.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVPatchXorDiffResult>({edgeActor});
                }
            }

            for (ui32 partIdx = dataPartCount; partIdx < totalPartCount; ++partIdx) {
                UNIT_ASSERT_EQUAL(partSet.Parts[partIdx].OwnedString, savedPartSet.Parts[partIdx].OwnedString);
            }

            if (quickXorDiffs) {
                for (ui32 partIdx = dataPartCount; partIdx < totalPartCount; ++partIdx) {
                    ui32 partId = partIdx + 1;
                    std::unique_ptr<TEvBlobStorage::TEvVPatchDiff> diff = testData.CreateVPatchDiff(partId, dataDiffCount,
                            {}, 0, partIdx);
                    testData.Runtime.Send(IEventHandle::Create(testData.VPatchActorIds[partIdx], testData.EdgeActors[partIdx],
                            diff.release()));
                }

                for (ui32 partIdx = dataPartCount; partIdx < totalPartCount; ++partIdx) {
                    ui32 partId = partIdx + 1;
                    TBlob pullingBlob(testData.OriginalBlobId, partId, savedPartSet.Parts[partIdx].OwnedString);
                    PassPullingPart(testData, NKikimrProto::OK, pullingBlob, partIdx);
                }
            }

            for (ui32 partIdx = 0; partIdx < totalPartCount; ++partIdx) {
                ui32 partId = partIdx + 1;
                TBlob storingBlob(testData.PatchedBlobId, partId, resultPartSet.Parts[partIdx].OwnedString);
                PassStoringPart(testData, NKikimrProto::OK, storingBlob, partIdx);
            }

            testData.ForceEndTest();
            Y_UNUSED(partSet, resultPartSet, diffSet);
        }

       Y_UNIT_TEST(FullPatchTest) {
            return;
            ui32 dataSize = 2079;
            TString data = TString::Uninitialized(dataSize);
            Fill(data.begin(), data.vend(), 'a');

            ui32 diffSize = 31;
            UNIT_ASSERT(dataSize % (diffSize + 1) == diffSize);
            ui32 diffCount = dataSize / (diffSize + 1) + 1;
            TVector<TDiff> diffs;
            diffs.reserve(diffCount);
            ui32 left = 0;
            for (ui32 idx = 0; idx < diffCount; ++idx) {
                TString buffer = TString::Uninitialized(diffSize);
                Fill(buffer.begin(), buffer.vend(), 'a' + 1 + (idx % 25));
                diffs.emplace_back(buffer, left);
                left += diffSize + 1;
            }

            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            MakeFullVPatchTest(type, data, diffs);
        }

       Y_UNIT_TEST(FullPatchTestXorDiffFasterVGetResult) {
            return;
            ui32 dataSize = 2079;
            TString data = TString::Uninitialized(dataSize);
            Fill(data.begin(), data.vend(), 'a');

            ui32 diffSize = 31;
            UNIT_ASSERT(dataSize % (diffSize + 1) == diffSize);
            ui32 diffCount = dataSize / (diffSize + 1) + 1;
            TVector<TDiff> diffs;
            diffs.reserve(diffCount);
            ui32 left = 0;
            for (ui32 idx = 0; idx < diffCount; ++idx) {
                TString buffer = TString::Uninitialized(diffSize);
                Fill(buffer.begin(), buffer.vend(), 'a' + 1 + (idx % 25));
                diffs.emplace_back(buffer, left);
                left += diffSize + 1;
            }

            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            MakeFullVPatchTest(type, data, diffs, true);
        }

       Y_UNIT_TEST(FullPatchTestSpecialCase1) {
            return;
            ui32 dataSize = 100;
            TString data = TString::Uninitialized(dataSize);
            Fill(data.begin(), data.vend(), 'a');

            TVector<TDiff> diffs;
            diffs.reserve(2);
            diffs.emplace_back("b", 0);
            diffs.emplace_back("b", 99);

            TBlobStorageGroupType type(TErasureType::Erasure4Plus2Block);
            MakeFullVPatchTest(type, data, diffs, true);
        }
    }

} // NKikimr
