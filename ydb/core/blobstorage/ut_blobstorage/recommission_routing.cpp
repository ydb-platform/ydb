#include "blob_depot_test_functions.h"

#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>

Y_UNIT_TEST_SUITE(BlobDepotRecommission) {
    using BS = TEvBlobStorage;

    template<typename TResult, typename TRequest>
    auto Query(TRecommissionFixture& f, std::unique_ptr<TRequest> request, std::optional<ui32> generation = {},
            ui32 node = 1) {
        auto& runtime = *f.Env.Runtime;
        const auto edge = runtime.AllocateEdgeActor(node, __FILE__, __LINE__);
        request->ForceGroupGeneration = generation;
        runtime.WrapInActorContext(edge, [&] { SendToBSProxy(edge, f.Group, request.release()); });
        auto response = f.Env.WaitForEdgeActorEvent<TResult>(edge, true, runtime.GetClock() + TDuration::Seconds(30));
        UNIT_ASSERT(response);
        return response;
    }

    void CheckRead(TRecommissionFixture& f, ui32 node, const TBlobInfo& blob, std::optional<ui32> generation = {}) {
        auto request = std::make_unique<BS::TEvGet>(blob.Id, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead);
        const auto result = Query<BS::TEvGetResult>(f, std::move(request), generation, node);
        const auto& msg = *result->Get();
        UNIT_ASSERT_VALUES_EQUAL_C(msg.Status, NKikimrProto::OK, msg.ToString());
        UNIT_ASSERT_VALUES_EQUAL(msg.ResponseSz, 1);
        const auto& item = msg.Responses[0];
        UNIT_ASSERT_VALUES_EQUAL(item.Id, blob.Id);
        UNIT_ASSERT_VALUES_EQUAL_C(item.Status, generation ? NKikimrProto::NODATA : NKikimrProto::OK, msg.ToString());
        if (!generation) {
            UNIT_ASSERT_VALUES_EQUAL(item.Buffer.ConvertToString(), blob.Data);
        }
    }

    void CheckMixedMultiPut(TRecommissionFixture& f) {
        const auto info = f.Env.GetGroupInfo(f.Group);
        const TLogoBlobID id(f.Tablet, 3, 1, 0, 16, 0, 1);
        const auto disk = info->GetVDiskInSubgroup(0, id.Hash());
        const auto actor = info->GetActorId(info->GetOrderNumber(disk));
        const auto edge = f.Env.Runtime->AllocateEdgeActor(actor.NodeId(), __FILE__, __LINE__);
        auto request = std::make_unique<BS::TEvVMultiPut>(disk, TInstant::Max(), NKikimrBlobStorage::TabletLog, true);
        request->AddVPut(id, TRcBuf(TString(16, 'a')), nullptr, false, true, false, nullptr, {}, false,
            TWriteSource::BlobDepotRestore);
        request->AddVPut(TLogoBlobID(f.Tablet, 3, 1, 0, 17, 0, 1), TRcBuf(TString(17, 'b')), nullptr, false, true,
            false, nullptr, {}, false, TWriteSource::BlobDepotPut);
        f.Env.Runtime->Send(new IEventHandle(actor, edge, request.release()), edge.NodeId());
        const auto result = f.Env.WaitForEdgeActorEvent<BS::TEvVMultiPutResult>(edge, true,
            f.Env.Runtime->GetClock() + TDuration::Seconds(30));
        UNIT_ASSERT(result);
        const auto& record = result->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), NKikimrProto::ERROR, record.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(record.ItemsSize(), 2);
        for (const auto& item : record.GetItems()) {
            UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), NKikimrProto::ERROR);
        }
    }

    Y_UNIT_TEST(RecommissionTargetReassignment) {
        std::optional<ui32> first;
        std::optional<ui32> replacement;
        TRecommissionFixture f(false, 9);
        f.Decommit();
        f.WriteThroughDepot();
        // Keep the first worker waiting for its PUT. Reassignment must supersede
        // that worker and cause a complete replay on the replacement layout.
        f.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == BS::EvPut) {
                const auto& put = *ev->Get<BS::TEvPut>();
                if (put.WriteSource == TWriteSource::BlobDepotRestore && put.Id == f.Blobs.front().Id) {
                    UNIT_ASSERT(put.ForceGroupGeneration);
                    if (!first) {
                        first = put.ForceGroupGeneration;
                    }
                    if (first == put.ForceGroupGeneration) {
                        return false;
                    }
                    replacement = put.ForceGroupGeneration;
                }
            }
            return true;
        };
        f.Recommission();
        f.WaitFor([&](const auto&) { return first.has_value(); });
        NKikimrBlobStorage::TConfigRequest request;
        auto* reassign = request.AddCommand()->MutableReassignGroupDisk();
        reassign->SetGroupId(f.Group);
        reassign->SetGroupGeneration(*first);
        reassign->SetFailRealmIdx(0);
        reassign->SetFailDomainIdx(0);
        reassign->SetVDiskIdx(0);
        const auto result = f.Env.Invoke(request);
        UNIT_ASSERT_C(result.GetSuccess(), result.ShortDebugString());
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        f.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT(replacement && *replacement > *first);
        f.CheckReads();
    }

    Y_UNIT_TEST(RecommissionPrivateRoutingAndLateCleanup) {
        std::unique_ptr<BS::TEvCollectGarbage> cleanup;
        std::unique_ptr<IEventHandle> held;
        ui32 heldNode = 0;
        TRecommissionFixture f;
        auto& runtime = *f.Env.Runtime;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (!cleanup && ev->GetTypeRewrite() == BS::EvCollectGarbage) {
                const auto& msg = *ev->Get<BS::TEvCollectGarbage>();
                if (msg.Decommission && msg.TabletId == f.Tablet) {
                    cleanup = std::make_unique<BS::TEvCollectGarbage>(BS::CloneEventPolicy, msg);
                }
            } else if (!held && ev->GetTypeRewrite() == BS::EvPut) {
                const auto& msg = *ev->Get<BS::TEvPut>();
                if (msg.WriteSource == TWriteSource::BlobDepotRestore && msg.Id == f.Blobs.front().Id) {
                    held = std::move(ev);
                    heldNode = node;
                    return false;
                }
            }
            return true;
        };
        f.Decommit();
        f.WriteThroughDepot();
        UNIT_ASSERT(cleanup);
        UNIT_ASSERT_VALUES_EQUAL(cleanup->DecommissionTabletId, f.Describe().GetVirtualGroupInfo().GetBlobDepotId());
        f.Recommission();
        f.WaitFor([&](const auto&) { return !!held; });
        runtime.FilterFunction = {};
        const auto generation = f.Describe().GetGroupGeneration();
        UNIT_ASSERT(held->Get<BS::TEvPut>()->ForceGroupGeneration == generation);
        const auto& blob = f.Blobs.front();

        // The worker has read the logical payload but the target has never seen this ID.
        for (ui32 node : {1u, 8u}) {
            CheckRead(f, node, blob);
            CheckRead(f, node, blob, generation);
        }

        auto put = [&](TWriteSource source, std::optional<ui32> fence) {
            auto msg = std::make_unique<BS::TEvPut>(BS::TEvPut::TParameters{
                .BlobId = blob.Id,
                .Buffer = TRope(blob.Data),
                .Deadline = TInstant::Max(),
                .WriteSource = source,
                .IgnoreBlock = true,
            });
            return Query<BS::TEvPutResult>(f, std::move(msg), fence)->Get()->Status;
        };
        UNIT_ASSERT_VALUES_EQUAL(put(TWriteSource::BlobDepotPut, generation), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(put(TWriteSource::BlobDepotRestore, {}), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(put(TWriteSource::BlobDepotRestore, generation - 1), NKikimrProto::RACE);
        auto block = std::make_unique<BS::TEvBlock>(f.Tablet, 5, TInstant::Max(), TWriteSource::BlobDepotBlock);
        UNIT_ASSERT_VALUES_EQUAL(Query<BS::TEvBlockResult>(f, std::move(block), generation)->Get()->Status,
            NKikimrProto::ERROR);
        auto hard = std::make_unique<BS::TEvCollectGarbage>(BS::CloneEventPolicy, *cleanup);
        hard->Decommission = false;
        hard->DecommissionTabletId = 0;
        UNIT_ASSERT_VALUES_EQUAL(Query<BS::TEvCollectGarbageResult>(f, std::move(hard), generation)->Get()->Status,
            NKikimrProto::ERROR);
        CheckMixedMultiPut(f);
        CheckRead(f, 1, blob, generation);

        runtime.Send(held.release(), heldNode);
        f.WaitFor([](const auto& group) {
            return group.GetVirtualGroupInfo().GetDecommitStatus() == TRecommissionFixture::D::NONE && group.VSlotIdSize();
        });
        f.Env.Sim(TDuration::Seconds(1));
        const auto published = f.Describe().GetGroupGeneration();
        UNIT_ASSERT(published > generation);
        UNIT_ASSERT_VALUES_EQUAL(put(TWriteSource::BlobDepotRestore, published), NKikimrProto::ERROR);

        // A delayed assimilation barrier and a tablet deletion can have identical barrier coordinates.
        auto obsolete = std::make_unique<BS::TEvCollectGarbage>(BS::CloneEventPolicy, *cleanup);
        obsolete->DecommissionTabletId = 0;
        UNIT_ASSERT_VALUES_EQUAL(Query<BS::TEvCollectGarbageResult>(f, std::move(obsolete))->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(Query<BS::TEvCollectGarbageResult>(f, std::move(cleanup), published)->Get()->Status,
            NKikimrProto::ERROR);
        for (const auto& item : f.Blobs) {
            CheckRead(f, 1, item);
            CheckRead(f, 8, item);
        }
        auto deletion = BS::TEvCollectGarbage::CreateHardBarrier(f.Tablet, Max<ui32>(), Max<ui32>(), 0, Max<ui32>(),
            Max<ui32>(), TInstant::Max(), TWriteSource::DeleteHardBarrier);
        UNIT_ASSERT_VALUES_EQUAL(Query<BS::TEvCollectGarbageResult>(f, std::unique_ptr<BS::TEvCollectGarbage>(
            deletion.Release()))->Get()->Status, NKikimrProto::OK);
    }
}
