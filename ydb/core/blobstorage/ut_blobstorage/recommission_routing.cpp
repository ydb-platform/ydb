#include "blob_depot_test_functions.h"

#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/repl/blobstorage_repl.h>
#include <ydb/library/testlib/helpers.h>

#include <util/system/type_name.h>

#include <set>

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
        auto request = NActors::MakeEventUnique<BS::TEvGet>(blob.Id, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead);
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

    // All the target disks are considered ready. The depot can finish copying before that.
    bool IsTargetReady(const NKikimrBlobStorage::TBaseConfig::TGroup& group) {
        return group.GetOperatingStatus() == NKikimrBlobStorage::TGroupStatus::FULL;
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
        f.Env.Runtime->Send(IEventHandle::New(actor, edge, request.release()), edge.NodeId());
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

    Y_UNIT_TEST(RecommissionWithoutBlockLeases) {
        TRecommissionFixture f;
        f.Decommit();
        f.Env.Sim(TDuration::Seconds(65)); // leases from any previous tablet generation have expired
        const auto started = f.Env.Runtime->GetClock();
        f.Recommission();
        f.WaitFor([](const auto& group) { return group.VSlotIdSize(); });
        UNIT_ASSERT(f.Env.Runtime->GetClock() < started + TDuration::Seconds(15));
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        f.CheckReads();
    }

    Y_UNIT_TEST_TWIN(RecommissionRevokesBlockLeases, legacyAck) {
        std::set<ui32> queried, notified, acknowledged;
        std::unique_ptr<IEventHandle> delayed;
        ui32 ttlMs = 0;
        ui32 renewedTtlMs = 0;
        TInstant prepared = TInstant::Max();
        TRecommissionFixture f;
        auto& runtime = *f.Env.Runtime;
        f.Decommit();
        f.Env.Sim(TDuration::Seconds(65));
        const auto depot = f.Describe().GetVirtualGroupInfo().GetBlobDepotId();
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvBlockResult && node == 1) {
                ttlMs = ev->Get<TEvBlobDepot::TEvBlockResult>()->Record.GetTimeToLiveMs();
            } else if (ev->GetTypeRewrite() == TEvBlobDepot::EvQueryBlocks) {
                queried.insert(ev->Sender.NodeId());
            } else if (ev->GetTypeRewrite() == TEvBlobDepot::EvPushNotify &&
                    ev->Get<TEvBlobDepot::TEvPushNotify>()->Record.GetRevokeBlockLeases()) {
                notified.insert(node);
                if (legacyAck && node == 1) {
                    ev->Get<TEvBlobDepot::TEvPushNotify>()->Record.ClearRevokeBlockLeases();
                }
            } else if (ev->GetTypeRewrite() == TEvBlobDepot::EvPushNotifyResult &&
                    ev->Get<TEvBlobDepot::TEvPushNotifyResult>()->Record.GetBlockLeasesRevoked()) {
                acknowledged.insert(ev->Sender.NodeId());
            } else if (ev->GetTypeRewrite() == TEvBlobDepot::EvQueryBlocksResult) {
                if (node == 1) {
                    renewedTtlMs = ev->Get<TEvBlobDepot::TEvQueryBlocksResult>()->Record.GetTimeToLiveMs();
                } else if (legacyAck && node == 2 && !notified.contains(2) && !delayed) {
                    delayed = std::move(ev);
                    return false;
                }
            } else if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfigResult) {
                const auto& record = ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record;
                if (record.GetTabletId() == depot && record.HasRecommissionBytes()) {
                    prepared = Min(prepared, runtime.GetClock());
                }
            }
            return true;
        };

        // Node 1 caches the successful BLOCK itself. Only node 2 gets a lease through QueryBlocks.
        const auto issued = runtime.GetClock();
        VerifiedBlock(f.Env, 1, f.Group, f.Tablet, 1, f.State);
        UNIT_ASSERT_VALUES_EQUAL(f.State[f.Tablet].BlockedGen, 1);
        UNIT_ASSERT(ttlMs > 0);
        const auto expires = issued + TDuration::MilliSeconds(ttlMs);
        auto checkBlock = [&](ui32 node) {
            const auto result = Query<BS::TEvGetBlockResult>(f,
                NActors::MakeEventUnique<BS::TEvGetBlock>(f.Tablet, TInstant::Max()), {}, node);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->BlockedGeneration, 1);
        };
        TActorId reader;
        if (legacyAck) {
            // Keep a query in flight on the upgraded agent while the other agent delays preparation.
            reader = runtime.AllocateEdgeActor(2, __FILE__, __LINE__);
            runtime.WrapInActorContext(reader, [&] {
                SendToBSProxy(reader, f.Group, NActors::NewEvent<BS::TEvGetBlock>(f.Tablet, TInstant::Max()));
            });
            f.WaitFor([&](const auto&) { return !!delayed; });
        } else {
            checkBlock(2);
        }
        UNIT_ASSERT(queried == std::set<ui32>{2});

        f.Env.Sim(TDuration::Seconds(20));
        const auto started = runtime.GetClock();
        f.Recommission();
        if (legacyAck) {
            // The replacement query must complete without the reply to the revoked query.
            const auto result = f.Env.WaitForEdgeActorEvent<BS::TEvGetBlockResult>(reader, true,
                runtime.GetClock() + TDuration::Seconds(10));
            UNIT_ASSERT(result && result->Get()->Status == NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->BlockedGeneration, 1);
            runtime.Send(delayed.release(), 2);

            f.Env.Sim(TDuration::Seconds(25));
            UNIT_ASSERT(!f.Describe().VSlotIdSize());
            // A legacy agent ignores the push and tries to renew its lease in the second half of the TTL.
            checkBlock(1);
            f.WaitFor([&](const auto&) { return renewedTtlMs != 0; });
            UNIT_ASSERT(renewedTtlMs < ttlMs / 2);
        } else {
            f.WaitFor([](const auto& group) { return group.VSlotIdSize(); });
            UNIT_ASSERT(runtime.GetClock() < started + TDuration::Seconds(15));
        }
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        runtime.FilterFunction = {};
        UNIT_ASSERT(notified.contains(1) && notified.contains(2));
        UNIT_ASSERT(acknowledged.contains(2) && acknowledged.contains(1) == !legacyAck);
        UNIT_ASSERT(prepared != TInstant::Max());
        UNIT_ASSERT(legacyAck ? prepared >= expires : prepared < expires);
        UNIT_ASSERT(prepared < expires + TDuration::Seconds(5));
        checkBlock(1);
        f.CheckReads();
    }

    Y_UNIT_TEST_TWIN(RecommissionRetriesLegacyConfigReply, cancel) {
        bool prepared = false;
        bool confirmed = false;
        TRecommissionFixture f;
        f.Decommit();
        const ui64 depot = f.Describe().GetVirtualGroupInfo().GetBlobDepotId();
        // Emulate an older depot on the first reply to each config, then allow the upgraded reply through.
        f.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfigResult) {
                auto& record = ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record;
                if (record.GetTabletId() == depot) {
                    if (record.HasRecommissionBytes() && !std::exchange(prepared, true)) {
                        record.ClearRecommissionBytes();
                    }
                    if (record.HasRecommissionedGeneration() && !std::exchange(confirmed, true)) {
                        record.ClearRecommissionedGeneration();
                    }
                }
            }
            return true;
        };
        f.Recommission();
        f.WaitFor([&](const auto&) { return prepared; });
        UNIT_ASSERT_VALUES_EQUAL(f.Describe().GetVirtualGroupInfo().GetRecommissionPhase(), "preparing");
        if (cancel) {
            f.Recommission(true); // supersede the pending prepare retry
        }
        f.WaitFor([&](const auto&) { return confirmed; });
        UNIT_ASSERT_VALUES_EQUAL(f.Describe().GetVirtualGroupInfo().GetRecommissionPhase(), cancel ? "cancelling" : "copying");
        f.WaitFor([](const auto& group) {
            return cancel ? group.GetVirtualGroupInfo().GetRecommissionPhase() == "decommitted" :
                !group.HasVirtualGroupInfo() && group.VSlotIdSize();
        });
        f.Env.Runtime->FilterFunction = {};
        f.CheckReads();
    }

    ui64 HoldRecommissionReply(TRecommissionFixture& f, bool sealed, std::unique_ptr<IEventHandle>& held, ui32& heldNode) {
        f.Decommit();
        f.WriteThroughDepot();
        const ui64 depot = f.Describe().GetVirtualGroupInfo().GetBlobDepotId();
        f.Env.Runtime->FilterFunction = [&, depot, sealed](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfigResult) {
                const auto& record = ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record;
                if (record.GetTabletId() == depot &&
                        (sealed ? record.HasRecommissionedGeneration() : record.GetRecommissionSealToken() != 0)) {
                    held = std::move(ev);
                    heldNode = node;
                    return false;
                }
            }
            return true;
        };
        f.Recommission();
        f.WaitFor([&](const auto& group) { return held && IsTargetReady(group); });
        return depot;
    }

    Y_UNIT_TEST(RecommissionQueuesUntilPublication) {
        std::unique_ptr<IEventHandle> held;
        ui32 heldNode = 0;
        TRecommissionFixture f;
        auto& runtime = *f.Env.Runtime;
        HoldRecommissionReply(f, true, held, heldNode);
        f.Env.Sim(TDuration::Seconds(1)); // deliver the seal notification while publication is blocked

        const auto writer = runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        const auto reader = runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        const TBlobInfo written(f.Test.DataGen(128), f.Tablet, 3, 3);
        const TBlobInfo expired(f.Test.DataGen(256), f.Tablet, 4, 3);
        const auto& original = f.Blobs.back();
        const auto until = runtime.GetClock() + TDuration::Seconds(30);
        runtime.WrapInActorContext(writer, [&] {
            SendToBSProxy(writer, f.Group, NActors::NewEvent<BS::TEvPut>(written.Id, written.Data, until), 42);
            SendToBSProxy(reader, f.Group, NActors::NewEvent<BS::TEvGet>(original.Id, 0, 0, until, NKikimrBlobStorage::FastRead), 43);
        });

        // Expire the last request without releasing the two ahead of it.
        const auto deadline = runtime.GetClock() + TDuration::MilliSeconds(100);
        const auto timeout = Query<BS::TEvPutResult>(f, NActors::MakeEventUnique<BS::TEvPut>(expired.Id, expired.Data, deadline));
        UNIT_ASSERT_VALUES_EQUAL(timeout->Get()->Status, NKikimrProto::TIMEOUT);
        UNIT_ASSERT(runtime.GetClock() >= deadline);

        runtime.FilterFunction = {};
        runtime.Send(held.release(), heldNode);
        // The physical proxy may complete the two requests in either order.
        runtime.Schedule(until, IEventHandle::New(writer, {}, NActors::NewEvent<TEvents::TEvWakeup>()), nullptr, writer.NodeId());
        auto put = runtime.WaitForEdgeActorEvent({writer, reader});
        UNIT_ASSERT(put->GetTypeRewrite() != TEvents::TSystem::Wakeup);
        auto get = runtime.WaitForEdgeActorEvent({writer, reader});
        if (put->GetTypeRewrite() == BS::EvGetResult) {
            std::swap(put, get);
        }
        UNIT_ASSERT(put->GetTypeRewrite() == BS::EvPutResult && put->Recipient == writer && put->Cookie == 42);
        UNIT_ASSERT(get->GetTypeRewrite() == BS::EvGetResult && get->Recipient == reader && get->Cookie == 43);
        runtime.DestroyActor(writer);
        runtime.DestroyActor(reader);
        UNIT_ASSERT_VALUES_EQUAL(put->Get<BS::TEvPutResult>()->Status, NKikimrProto::OK);
        const auto& result = *get->Get<BS::TEvGetResult>();
        UNIT_ASSERT_VALUES_EQUAL_C(result.Status, NKikimrProto::OK, result.ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.ResponseSz, 1);
        const auto& item = result.Responses[0];
        UNIT_ASSERT_VALUES_EQUAL(item.Id, original.Id);
        UNIT_ASSERT_VALUES_EQUAL(item.Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(item.Buffer.ConvertToString(), original.Data);
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        CheckRead(f, 2, written);
        CheckRead(f, 2, expired, f.Describe().GetGroupGeneration());
    }

    Y_UNIT_TEST(RecommissionDrainsAndReopens) {
        std::unique_ptr<IEventHandle> ready, commit, copied;
        ui32 readyNode = 0, commitNode = 0, copiedNode = 0;
        bool draining = false;
        TRecommissionFixture f;
        auto& runtime = *f.Env.Runtime;
        const ui64 depot = HoldRecommissionReply(f, false, ready, readyNode);

        const TBlobInfo first(f.Test.DataGen(128), f.Tablet, 3, 3);
        const TBlobInfo second(f.Test.DataGen(128), f.Tablet, 4, 3);
        const auto until = runtime.GetClock() + TDuration::Seconds(30);
        const auto writer = runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvCommitBlobSeq) {
                for (const auto& item : ev->Get<TEvBlobDepot::TEvCommitBlobSeq>()->Record.GetItems()) {
                    if (item.GetKey() == first.Id.AsBinaryString()) {
                        commitNode = node;
                        commit = std::move(ev);
                        return false;
                    }
                }
            }
            return true;
        };
        runtime.WrapInActorContext(writer, [&] {
            SendToBSProxy(writer, f.Group, NActors::NewEvent<BS::TEvPut>(first.Id, first.Data, until));
        });
        f.WaitFor([&](const auto&) { return !!commit; });

        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (node == 1 && ev->GetTypeRewrite() == TEvBlobDepot::EvPushNotify) {
                draining |= ev->Get<TEvBlobDepot::TEvPushNotify>()->Record.GetRecommissionAdmission() ==
                    NKikimrBlobDepot::RECOMMISSION_DRAINING;
            } else if (ev->GetTypeRewrite() == BS::EvPutResult && ev->Recipient != writer &&
                    ev->Get<BS::TEvPutResult>()->Id == first.Id) {
                copiedNode = node;
                copied = std::move(ev);
                return false;
            }
            return true;
        };
        runtime.Send(ready.release(), readyNode);
        f.Env.Sim(TDuration::MilliSeconds(100));
        UNIT_ASSERT(draining);
        // A PUT already executing at the agent must still be able to commit.
        runtime.Send(commit.release(), commitNode);
        auto result = f.Env.WaitForEdgeActorEvent<BS::TEvPutResult>(writer, false, until);
        UNIT_ASSERT(result && result->Get()->Status == NKikimrProto::OK);
        f.WaitFor([&](const auto&) { return !!copied; });
        runtime.FilterFunction = {};
        runtime.WrapInActorContext(writer, [&] {
            SendToBSProxy(writer, f.Group, NActors::NewEvent<BS::TEvPut>(second.Id, second.Data, until));
        });
        UNIT_ASSERT(!f.Env.WaitForEdgeActorEvent<BS::TEvPutResult>(writer, false, runtime.GetClock() + TDuration::MilliSeconds(5)));

        // A failed final batch reopens the depot and releases the queued PUT.
        copied->Get<BS::TEvPutResult>()->Status = NKikimrProto::ERROR;
        runtime.Send(copied.release(), copiedNode);
        result = f.Env.WaitForEdgeActorEvent<BS::TEvPutResult>(writer, true, until);
        UNIT_ASSERT(result && result->Get()->Status == NKikimrProto::OK && result->Get()->Id == second.Id);
        UNIT_ASSERT_VALUES_EQUAL(f.Describe().GetVirtualGroupInfo().GetBlobDepotId(), depot);
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        CheckRead(f, 2, first);
        CheckRead(f, 2, second);
    }

    Y_UNIT_TEST_TWIN(RecommissionLosesTargetNode, sealed) {
        std::unique_ptr<IEventHandle> held;
        ui32 heldNode = 0;
        TRecommissionFixture f;
        auto& runtime = *f.Env.Runtime;
        const ui64 depot = HoldRecommissionReply(f, sealed, held, heldNode);

        // Keep the controller, depot and both reader nodes alive.
        const auto group = f.Describe();
        ui32 stopped = 0;
        for (const auto& slot : group.GetVSlotId()) {
            const ui32 node = slot.GetNodeId();
            if (node > 2 && node != f.Env.Settings.ControllerNodeId && node != held->Sender.NodeId()) {
                stopped = node;
                break;
            }
        }
        UNIT_ASSERT(stopped);
        f.Env.StopNode(stopped);
        f.WaitFor([](const auto& group) { return group.GetOperatingStatus() != NKikimrBlobStorage::TGroupStatus::FULL; });
        const auto token = held->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record.GetRecommissionSealToken();
        held.reset();
        f.Env.RebootTablet(MakeBSControllerID());
        f.WaitFor([&](const auto&) { return !!held; });
        if (!sealed) {
            // A delayed approval to the previous controller must not authorize this attempt.
            UNIT_ASSERT_UNEQUAL(token, held->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record.GetRecommissionSealToken());
        }
        runtime.FilterFunction = {};
        runtime.Send(held.release(), heldNode);
        if (sealed) {
            // No slot is ready for the restarted controller yet. It must wait for them without asking the depot repeatedly.
            ui32 numRequests = 0;
            runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                numRequests += ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfig;
                return true;
            };
            f.Env.Sim(TDuration::Seconds(1));
            runtime.FilterFunction = {};
            const auto target = f.Describe();
            UNIT_ASSERT_C(target.GetOperatingStatus() == NKikimrBlobStorage::TGroupStatus::DISINTEGRATED &&
                target.GetVirtualGroupInfo().GetDecommitStatus() == TRecommissionFixture::D::RECOMMISSIONING,
                target.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(numRequests, 0);
        } else {
            f.Env.Sim(TDuration::Seconds(1));
            auto& blob = f.Blobs.emplace_back(f.Test.DataGen(128), f.Tablet, 3, 3);
            VerifiedPut(f.Env, 1, f.Group, blob, f.State);
            UNIT_ASSERT(blob.Status == TBlobInfo::WRITTEN);
            f.CheckReads();
            UNIT_ASSERT_VALUES_EQUAL(f.Describe().GetVirtualGroupInfo().GetBlobDepotId(), depot);
            f.Env.StartNode(stopped);
        }
        f.WaitFor([](const auto& group) {
            return group.VSlotIdSize() && group.GetVirtualGroupInfo().GetDecommitStatus() == TRecommissionFixture::D::NONE &&
                (sealed || !group.HasVirtualGroupInfo());
        });
        f.Env.Sim(TDuration::Seconds(1));
        f.CheckReads();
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
        f.WaitFor([&](const auto& group) { return first && IsTargetReady(group); });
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

    void ReplaceTargetDisks(TRecommissionFixture& f, const std::vector<TVDiskID>& disks) {
        const ui32 generation = f.Describe().GetGroupGeneration();
        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupFailModelChecks(true);
        request.SetIgnoreDegradedGroupsChecks(true);
        request.SetIgnoreDisintegratedGroupsChecks(true);
        for (const auto& disk : disks) {
            auto* reassign = request.AddCommand()->MutableReassignGroupDisk();
            reassign->SetGroupId(f.Group);
            reassign->SetGroupGeneration(generation);
            reassign->SetFailRealmIdx(disk.FailRealm);
            reassign->SetFailDomainIdx(disk.FailDomain);
            reassign->SetVDiskIdx(disk.VDisk);
            reassign->SetSuppressDonorMode(true);
        }
        const auto result = f.Env.Invoke(request);
        UNIT_ASSERT_C(result.GetSuccess(), result.ShortDebugString());
    }

    // The target disks having the parts of a copied blob are replaced one by one, and none of the new ones gets its part before
    // the next one is replaced. They can't get ready without the blob, so the depot has to copy it again while the target is
    // still DISINTEGRATED.
    Y_UNIT_TEST(RecommissionRestoresDisintegratedTarget) {
        TRecommissionFixture f(false, 11, TBlobStorageGroupType::Erasure4Plus2Block);
        auto& runtime = *f.Env.Runtime;
        f.Decommit();
        const TBlobInfo& blob = f.Blobs.front();

        bool copied = false, hold = false;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> held;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            const ui32 type = ev->GetTypeRewrite();
            if (type == TEvBlobDepot::EvApplyConfigResult &&
                    ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record.GetRecommissionSealToken()) {
                copied = true;
                return false; // keep the depot open
            } else if (hold && (type == BS::EvQueryReplToken || (type == BS::EvPut &&
                    ev->Get<BS::TEvPut>()->WriteSource == TWriteSource::BlobDepotRestore))) {
                held.emplace_back(node, std::move(ev));
                return false;
            }
            return true;
        };
        f.Recommission();
        f.WaitFor([&](const auto& group) { return copied && IsTargetReady(group); });

        hold = true;
        const auto info = f.Env.GetGroupInfo(f.Group);
        for (ui32 idx = 0; idx < 3; ++idx) {
            ReplaceTargetDisks(f, {info->GetVDiskInSubgroup(idx, blob.Id.Hash())});
            f.Env.Sim(TDuration::Minutes(1)); // the new disk gets the metadata
        }
        const auto target = f.Describe();
        UNIT_ASSERT_C(target.GetOperatingStatus() == NKikimrBlobStorage::TGroupStatus::DISINTEGRATED, target.ShortDebugString());

        runtime.FilterFunction = {};
        for (auto& [node, ev] : held) {
            runtime.Send(ev.release(), node);
        }
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        f.CheckReads();
    }

    // The target loses too many disks at once after the depot has been sealed for it. The new disks can't even recover their
    // metadata then, so the depot has to serve the group again until the restore is cancelled.
    Y_UNIT_TEST(RecommissionReopensWhenTargetIsLost) {
        std::unique_ptr<IEventHandle> held;
        ui32 heldNode = 0;
        TRecommissionFixture f(false, 11, TBlobStorageGroupType::Erasure4Plus2Block);
        HoldRecommissionReply(f, true, held, heldNode);
        f.Env.Runtime->FilterFunction = {};

        const auto info = f.Env.GetGroupInfo(f.Group);
        ReplaceTargetDisks(f, {info->GetVDiskId(0), info->GetVDiskId(1), info->GetVDiskId(2)});
        f.Env.Sim(TDuration::Seconds(1)); // the depot restarts with the new generation
        CheckRead(f, 2, f.Blobs.back());

        f.Recommission(true);
        f.WaitFor([](const auto& group) { return group.GetVirtualGroupInfo().GetRecommissionPhase() == "decommitted"; });
        UNIT_ASSERT(!f.Describe().VSlotIdSize());
        f.CheckReads();
    }

    // The target disks having the parts of a copied blob are replaced one by one before replication gets to it. The scan is
    // started over then and copies the blob again. Replication may take the blob for a phantom, if the target has lost too
    // many of the parts, but the source still has it. The blob missing in the source is a phantom indeed, and it must not hold
    // the disks, as the group is published only when they are ready.
    Y_UNIT_TEST_TWIN(RecommissionRestoresPartsLostByTarget, recoverable) {
        TRecommissionFixture f(false, 11, TBlobStorageGroupType::Erasure4Plus2Block);
        auto& runtime = *f.Env.Runtime;
        f.Decommit();
        f.WriteThroughDepot();
        const TBlobInfo& blob = f.Blobs.front(); // the kept one below the barrier
        const ui64 depot = f.Describe().GetVirtualGroupInfo().GetBlobDepotId();

        bool holdSeal = true, holdReplication = false, holdCopy = false;
        bool scanned = false;
        std::set<TLogoBlobID> phantoms;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> tokens, copies;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvBlobDepot::EvApplyConfigResult:
                    if (const auto& record = ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record;
                            holdSeal && record.GetTabletId() == depot && record.GetRecommissionSealToken()) {
                        scanned = true; // the worker has sent the barriers too
                        return false;
                    }
                    break;
                case BS::EvDetectedPhantomBlob: {
                    const auto& detected = ev->Get<TEvDetectedPhantomBlob>()->Phantoms;
                    phantoms.insert(detected.begin(), detected.end());
                    break;
                }
                case BS::EvQueryReplToken:
                    if (holdReplication) {
                        tokens.emplace_back(node, std::move(ev));
                        return false;
                    }
                    break;
                case BS::EvGetResult:
                    if (const auto& get = *ev->Get<BS::TEvGetResult>(); holdCopy && get.ResponseSz == 1 &&
                            get.Responses[0].Id == blob.Id) {
                        if (IActor *actor = runtime.GetActor(ev->GetRecipientRewrite()); actor &&
                                TypeName(*actor).Contains("TRecommissioner")) {
                            copies.emplace_back(node, std::move(ev)); // the scan hasn't got to this blob yet
                            return false;
                        }
                    }
                    break;
            }
            return true;
        };
        auto release = [&](auto& events) {
            for (auto& [node, ev] : std::exchange(events, {})) {
                runtime.Send(ev.release(), node);
            }
        };

        f.Recommission();
        f.WaitFor([&](const auto&) { return scanned; });

        const auto info = f.Env.GetGroupInfo(f.Group);
        TLogoBlobID missingInSource = blob.Id;
        const auto sameDisks = [&](const TLogoBlobID& id) {
            for (ui32 idx = 0; idx < 3; ++idx) {
                if (info->GetIdxInSubgroup(info->GetVDiskInSubgroup(idx, blob.Id.Hash()), id.Hash()) != idx) {
                    return false;
                }
            }
            return true;
        };
        do {
            missingInSource = TLogoBlobID(blob.Id.TabletID(), blob.Id.Generation(), blob.Id.Step(), blob.Id.Channel(),
                blob.Id.BlobSize(), missingInSource.Cookie() + 1);
        } while (!sameDisks(missingInSource));
        const auto put = Query<BS::TEvPutResult>(f, NActors::MakeEventUnique<BS::TEvPut>(BS::TEvPut::TParameters{
            .BlobId = missingInSource,
            .Buffer = TRope(TString(missingInSource.BlobSize(), 'x')),
            .Deadline = TInstant::Max(),
            .WriteSource = TWriteSource::BlobDepotRestore,
            .IssueKeepFlag = true,
            .IgnoreBlock = true,
        }), f.Describe().GetGroupGeneration());
        UNIT_ASSERT_VALUES_EQUAL_C(put->Get()->Status, NKikimrProto::OK, put->Get()->ToString());
        f.Env.Sim(TDuration::Minutes(1)); // let the metadata spread over the target

        holdSeal = false;
        holdReplication = holdCopy = true;
        for (ui32 idx = 0; idx < (recoverable ? 2 : 3); ++idx) {
            ReplaceTargetDisks(f, {info->GetVDiskInSubgroup(idx, blob.Id.Hash())});
            f.Env.Sim(TDuration::Minutes(1)); // the new disk gets the metadata
        }
        UNIT_ASSERT(!tokens.empty());
        UNIT_ASSERT(!copies.empty());
        CheckRead(f, 2, blob);
        if (!recoverable) {
            CheckRead(f, 2, blob, f.Describe().GetGroupGeneration()); // the target has lost the blob
        }

        holdReplication = false;
        release(tokens);
        f.Env.Sim(TDuration::Minutes(5));
        UNIT_ASSERT(!phantoms.contains(blob.Id));
        UNIT_ASSERT_VALUES_EQUAL(phantoms.contains(missingInSource), !recoverable);

        holdCopy = false;
        release(copies);
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        runtime.FilterFunction = {};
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
                    cleanup = NActors::MakeEventUnique<BS::TEvCollectGarbage>(BS::CloneEventPolicy, msg);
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
            auto msg = NActors::MakeEventUnique<BS::TEvPut>(BS::TEvPut::TParameters{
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
        auto block = NActors::MakeEventUnique<BS::TEvBlock>(f.Tablet, 5, TInstant::Max(), TWriteSource::BlobDepotBlock);
        UNIT_ASSERT_VALUES_EQUAL(Query<BS::TEvBlockResult>(f, std::move(block), generation)->Get()->Status,
            NKikimrProto::ERROR);
        auto hard = NActors::MakeEventUnique<BS::TEvCollectGarbage>(BS::CloneEventPolicy, *cleanup);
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
        auto obsolete = NActors::MakeEventUnique<BS::TEvCollectGarbage>(BS::CloneEventPolicy, *cleanup);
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
