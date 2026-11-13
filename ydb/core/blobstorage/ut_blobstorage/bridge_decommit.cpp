#include "bridge_common.h"

#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/scheme_cache_stub.h>
#include <ydb/core/blob_depot/blob_depot_tablet.h>
#include <ydb/library/testlib/helpers.h>

#include <util/system/type_name.h>

#include <algorithm>
#include <deque>
#include <iterator>

using namespace NBridgeTest;

namespace {

    NKikimrBlobStorage::TConfigResponse DecommitGroup(TEnvironmentSetup& env, ui32 groupId) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *cmd = request.AddCommand()->MutableDecommitGroups();
        cmd->AddGroupIds(groupId);
        cmd->SetDatabase(TStringBuilder() << '/' << env.Runtime->GetDomainsInfo()->GetDomain()->Name);
        return env.Invoke(request); // channel profiles are generated from the group's own pool
    }

    NKikimrBlobStorage::TConfigResponse RecommissionGroup(TEnvironmentSetup& env, ui32 groupId) {
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableRecommissionGroups()->AddGroupIds(groupId);
        return env.Invoke(request);
    }

    NKikimrBlobStorage::TGroupDecommitStatus::E GetDecommitStatus(TEnvironmentSetup& env, ui32 groupId) {
        return FindGroup(env.FetchBaseConfig(), groupId).GetVirtualGroupInfo().GetDecommitStatus();
    }

    void WaitForDecommitStatus(TEnvironmentSetup& env, ui32 groupId, NKikimrBlobStorage::TGroupDecommitStatus::E expected) {
        WaitUntil(env, [&] { return GetDecommitStatus(env, groupId) == expected; },
            TStringBuilder() << "decommit status " << NKikimrBlobStorage::TGroupDecommitStatus::E_Name(expected));
    }

    // BlobDepot agent forwards assimilation requests to the proxy serving the physical part of the decommitted group,
    // which is the bridge proxy in case of bridge proxy group; remember it, as it is not reachable through service id
    void CaptureBridgeProxyBehindAgent(TFilterChain& chain, std::optional<TActorId>& res) {
        chain.Add([&res](ui32, std::unique_ptr<IEventHandle>& ev) {
            // the agent forwards to the actor id; requests sent through the service id before the agent was started may
            // come to node warden as undelivered ones (runtime resolves service ids at send, so original recipient is used)
            const TActorId recipient = ev->Recipient;
            if (!res && ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilate && !recipient.IsService() &&
                    recipient != MakeBlobStorageNodeWardenID(recipient.NodeId())) {
                res.emplace(recipient);
            }
            return true;
        });
    }

    std::vector<ui32> GetPileGroupIds(TEnvironmentSetup& env, ui32 proxyGroupId) {
        // piles of bridge proxy group get subsequent group ids
        const auto baseConfig = env.FetchBaseConfig();
        UNIT_ASSERT(FindGroup(baseConfig, proxyGroupId).GetIsProxyGroup());
        std::vector<ui32> res;
        for (ui32 i = 0; i < env.Settings.NumPiles; ++i) {
            const auto& group = FindGroup(baseConfig, proxyGroupId + 1 + i);
            UNIT_ASSERT(!group.GetIsProxyGroup());
            UNIT_ASSERT(group.VSlotIdSize());
            res.push_back(group.GetGroupId());
        }
        return res;
    }

    TEnvironmentSetup::TSettings MakeBridgedSettings(const TFeatureFlags& flags = {}, bool localLeases = false) {
        return {
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .PrepareRuntime = [localLeases](TTestActorSystem& runtime) {
                runtime.GetAppDataBridgeConfig().SetEnableLocalLeaseConfirmation(localLeases);
            },
            .LocationGenerator = GetBridgedLocation,
            .SetupHive = true,
            .FeatureFlags = flags,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        };
    }

    // Create two bridge groups and write the checker's data to the first one.
    std::pair<ui32, ui32> PrepareBridgedGroups(TEnvironmentSetup& env, TDataChecker& checker) {
        env.CreatePool(2);
        env.Sim(TDuration::Seconds(30));

        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const ui32 groupId = groups.front();

        for (ui32 i = 0; i < 10; ++i) {
            checker.Write(groupId);
        }
        checker.CheckAll();
        return {groupId, groups.back()};
    }

    ui32 PrepareBridgedCluster(TEnvironmentSetup& env, TDataChecker& checker) {
        return PrepareBridgedGroups(env, checker).first;
    }

    struct TPoolSnapshot {
        std::set<ui32> Groups;
        THashMap<ui32, ui32> NumVSlots; // group id -> number of VDisks
    };

    TPoolSnapshot MakePoolSnapshot(TEnvironmentSetup& env) {
        TPoolSnapshot res;
        const auto baseConfig = env.FetchBaseConfig();
        for (const auto *group : GetPoolGroups(baseConfig, 1)) {
            res.Groups.insert(group->GetGroupId());
        }
        for (const auto& vslot : baseConfig.GetVSlot()) {
            ++res.NumVSlots[vslot.GetGroupId()];
        }
        return res;
    }

    struct TDecommitHooks {
        std::function<void()> InProgress; // called when decommission is in progress, while data still resides in the group
        std::function<void()> Done; // called right after decommission is over
    };

    // decommit the whole bridged group, checking data through restarted nodes while decommission is in progress; returns
    // the groups that vanished during decommission
    std::set<ui32> RunDecommission(TEnvironmentSetup& env, TFilterChain& chain, TDataChecker& checker, ui32 groupId,
            const std::vector<ui32>& nodesToRestart, const TDecommitHooks& hooks = {}) {
        SetupSchemeCacheStub(env);

        const TPoolSnapshot before = MakePoolSnapshot(env);
        UNIT_ASSERT(before.Groups.contains(groupId));

        // keep decommission in IN_PROGRESS state by holding the puts copying assimilated data into BlobDepot channels;
        // blocks and barriers get assimilated meanwhile, so the BlobDepot is ready for agent queries, while the data still
        // resides in the group being decommitted
        TEventHold& hold = chain.AddHold([&env](IEventHandle& ev) {
            if (ev.GetTypeRewrite() != TEvBlobStorage::EvPut ||
                    ev.Get<TEvBlobStorage::TEvPut>()->WriteSource != TWriteSource::BlobDepotPut) {
                return false;
            }
            auto *sender = env.Runtime->GetActor(ev.Sender);
            return sender && TypeName(*sender).EndsWith("::TGroupAssimilator");
        });
        // remember the latest group info reported to nodes
        auto reportedGroupInfo = std::make_shared<TGroupInfoTracker>();
        chain.Add([reportedGroupInfo](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            return reportedGroupInfo->Filter(nodeId, ev);
        });

        const auto response = DecommitGroup(env, groupId);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        WaitForDecommitStatus(env, groupId, NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS);
        hold.WaitForHeld();

        // the data is not copied yet, so it is read from the piles through the BlobDepot agent; restarted nodes start
        // proxies of the group being decommitted from scratch
        checker.CheckAll();
        for (ui32 nodeId : nodesToRestart) {
            Cerr << "*** restarting node " << nodeId << " during decommission" << Endl;
            env.RestartNode(nodeId);
            env.Sim(TDuration::Seconds(30));
            checker.CheckAll(nodeId);
        }
        if (hooks.InProgress) {
            hooks.InProgress();
        }

        hold.Release();
        WaitForDecommitStatus(env, groupId, NKikimrBlobStorage::TGroupDecommitStatus::DONE);
        if (hooks.Done) {
            hooks.Done();
        }
        env.Sim(TDuration::Seconds(10));

        const TPoolSnapshot after = MakePoolSnapshot(env);
        UNIT_ASSERT(after.Groups.contains(groupId));
        UNIT_ASSERT(!after.NumVSlots.contains(groupId));
        std::set<ui32> vanished;
        std::ranges::set_difference(before.Groups, after.Groups, std::inserter(vanished, vanished.end()));
        UNIT_ASSERT(std::ranges::includes(before.Groups, after.Groups));
        for (ui32 id : vanished) {
            UNIT_ASSERT(!after.NumVSlots.contains(id)); // VDisks of vanished piles are released too
        }
        for (ui32 id : after.Groups) {
            if (id != groupId) {
                UNIT_ASSERT_VALUES_EQUAL(before.NumVSlots.Value(id, 0), after.NumVSlots.Value(id, 0));
            }
        }

        const auto baseConfig = env.FetchBaseConfig();
        const auto& group = FindGroup(baseConfig, groupId);
        UNIT_ASSERT(!group.GetIsProxyGroup());
        UNIT_ASSERT_VALUES_EQUAL(group.VSlotIdSize(), 0);

        // nodes see it as an ordinary decommitted group, without any bridge part (inline pile loses it too)
        const auto& info = reportedGroupInfo->Get(groupId);
        UNIT_ASSERT_C(info.GetDecommitStatus() == NKikimrBlobStorage::TGroupDecommitStatus::DONE, info.ShortDebugString());
        UNIT_ASSERT_C(!info.HasBridgeGroupState() && !info.HasBridgeProxyGroupId() && !info.HasBridgePileId(),
            info.ShortDebugString());

        // data is served by the BlobDepot now, including the nodes that were restarted
        checker.CheckAll();
        checker.Write(groupId);
        for (ui32 nodeId : nodesToRestart) {
            checker.Write(groupId, nodeId);
            checker.CheckAll(nodeId);
        }

        // controller has to load the decommitted group correctly
        Cerr << "*** restarting controller node" << Endl;
        env.RestartNode(env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(30));
        UNIT_ASSERT(GetDecommitStatus(env, groupId) == NKikimrBlobStorage::TGroupDecommitStatus::DONE);
        checker.Write(groupId);
        checker.CheckAll();

        return vanished;
    }

    void CheckIntegrityAfterDecommit(bool lateResolve) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);
        // The checker warms up the agent using other keys; this key is first resolved by the integrity check below.
        const TString data = "integrity check across decommission";
        const TLogoBlobID id(100501, 1, 1, 0, data.size(), 0);
        const ui32 nodeId = 1;
        const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
        });
        UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false)->Get()->Status,
            NKikimrProto::OK);
        TActorId agent;
        bool doneConfigured = false;
        bool staleMappingRetried = false;
        bool freshMappingResolved = false;
        TFilterChain chain(env);
        chain.Add([&](ui32 eventNodeId, std::unique_ptr<IEventHandle>& ev) {
            if (eventNodeId != nodeId) {
                return true;
            }
            if (ev->GetTypeRewrite() == TEvBlobDepot::TEvResolveResult::EventType) {
                for (const auto& key : ev->Get<TEvBlobDepot::TEvResolveResult>()->Record.GetResolvedKeys()) {
                    if (key.GetKey() == id.AsBinaryString() && key.ValueChainSize()) {
                        agent = ev->Recipient;
                        if (staleMappingRetried && key.GetValueChain(0).GetGroupId() != groupId) {
                            freshMappingResolved = true;
                        }
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvConfigureProxy && ev->Recipient == agent) {
                const auto& info = ev->Get<TEvBlobStorage::TEvConfigureProxy>()->Info;
                doneConfigured |= info && info->GroupID.GetRawId() == groupId &&
                    info->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvCheckIntegrityResult && ev->Sender == agent &&
                    ev->Recipient == agent) {
                const auto& msg = *ev->Get<TEvBlobStorage::TEvCheckIntegrityResult>();
                UNIT_ASSERT(doneConfigured);
                UNIT_ASSERT_VALUES_EQUAL(msg.Status, NKikimrProto::NODATA);
                UNIT_ASSERT_VALUES_EQUAL(msg.Id, id);
                UNIT_ASSERT(msg.ExecutionRelay);
                staleMappingRetried = true;
            }
            return true;
        });
        TEventHold *resolveHold = nullptr;
        if (lateResolve) {
            resolveHold = &chain.AddHold([&](IEventHandle& ev) {
                if (ev.GetTypeRewrite() != TEvBlobDepot::TEvResolveResult::EventType ||
                        ev.Recipient.NodeId() != nodeId) {
                    return false;
                }
                for (const auto& key : ev.Get<TEvBlobDepot::TEvResolveResult>()->Record.GetResolvedKeys()) {
                    if (key.GetKey() == id.AsBinaryString() && key.ValueChainSize() &&
                            key.GetValueChain(0).GetGroupId() == groupId) {
                        return true;
                    }
                }
                return false;
            });
        }
        auto sendCheck = [&] {
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvCheckIntegrity>(id, TInstant::Max(),
                    NKikimrBlobStorage::FastRead));
            });
        };
        auto expectSuccess = [&] {
            auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCheckIntegrityResult>(edge, false,
                env.Runtime->GetClock() + TDuration::Minutes(1));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
            agent = result->Sender;
        };
        RunDecommission(env, chain, checker, groupId, {}, {
            .InProgress = [&] {
                sendCheck();
                if (lateResolve) {
                    resolveHold->WaitForHeld();
                } else {
                    expectSuccess(); // retain the old mapping in the agent's cache
                }
                UNIT_ASSERT(agent);
            },
            .Done = [&] {
                WaitUntil(env, [&] { return doneConfigured; }, "agent configured after decommission");
                env.Sim(TDuration::MilliSeconds(1)); // allow the config handler to remove the physical proxy
                if (lateResolve) {
                    resolveHold->Release();
                } else {
                    sendCheck();
                }
                expectSuccess();
                UNIT_ASSERT(staleMappingRetried);
                UNIT_ASSERT(freshMappingResolved);
            },
        });
    }

    void CheckDecommitResolveDeadline(bool holdPut) {
        TEnvironmentSetup env(MakeUnbridgedSettings(true));
        env.CreatePool(2);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        TDataChecker checker(env);
        checker.Write(groupId);
        const TLogoBlobID id = std::get<1>(checker.GetWritten().back());
        const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        TActorId resolver;
        std::optional<TInstant> physicalDeadline;
        bool timedOut = false;
        bool resolveTimedOut = false;
        TFilterChain chain(env);
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            UNIT_ASSERT_C(!timedOut || ev->Recipient != edge || ev->GetTypeRewrite() != TEvBlobStorage::EvGetResult,
                "late physical response completed the expired resolve again");
            const auto type = ev->GetTypeRewrite();
            if (type == TEvBlobDepot::TEvResolveResult::EventType) {
                const auto& record = ev->Get<TEvBlobDepot::TEvResolveResult>()->Record;
                resolveTimedOut |= record.GetStatus() == NKikimrProto::ERROR &&
                    record.GetErrorReason().Contains("decommission resolve deadline exceeded");
            } else if (type == TEvBlobStorage::EvGet || type == TEvBlobStorage::EvPut) {
                auto *sender = env.Runtime->GetActor(ev->Sender);
                if (sender && TypeName(*sender).EndsWith("::TResolveDecommitActor")) {
                    resolver = ev->Sender;
                    const auto deadline = type == TEvBlobStorage::EvGet
                        ? ev->Get<TEvBlobStorage::TEvGet>()->Deadline : ev->Get<TEvBlobStorage::TEvPut>()->Deadline;
                    if (physicalDeadline) {
                        UNIT_ASSERT_VALUES_EQUAL(deadline, *physicalDeadline);
                    }
                    physicalDeadline = deadline;
                }
            }
            return true;
        });
        TEventHold& responseHold = chain.AddHold([&](IEventHandle& ev) {
            return resolver && ev.Recipient == resolver && ev.GetTypeRewrite() ==
                (holdPut ? TEvBlobStorage::EvPutResult : TEvBlobStorage::EvGetResult);
        });
        RunDecommission(env, chain, checker, groupId, {}, {
            .InProgress = [&] {
                const auto deadline = env.Runtime->GetClock() + TDuration::Minutes(1);
                env.Runtime->WrapInActorContext(edge, [&] {
                    SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, deadline,
                        NKikimrBlobStorage::FastRead, true /*mustRestoreFirst*/));
                });
                // The physical replies never come: the tablet-side actor must stop at the caller's deadline.
                auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false,
                    deadline + TDuration::Seconds(5));
                UNIT_ASSERT_C(result, "decommission read outlived its deadline");
                const auto *msg = result->Get();
                UNIT_ASSERT_C(msg->Status != NKikimrProto::OK || msg->Responses[0].Status != NKikimrProto::OK,
                    msg->ToString());
                WaitUntil(env, [&] { return resolveTimedOut; }, "tablet-side resolve failure");
                UNIT_ASSERT(responseHold.HasHeld());
                UNIT_ASSERT(physicalDeadline);
                UNIT_ASSERT_VALUES_EQUAL(*physicalDeadline, deadline);
                UNIT_ASSERT(!env.Runtime->GetActor(resolver));
                timedOut = true;
                responseHold.Release();
                env.Sim(TDuration::Seconds(1));
            },
        });
    }

}

Y_UNIT_TEST_SUITE(BridgeDecommit) {

    Y_UNIT_TEST_TWIN(ResolveFollowsCallerDeadline, holdPut) {
        CheckDecommitResolveDeadline(holdPut);
    }

    Y_UNIT_TEST(CheckIntegrityUsesCachedMappingAfterDone) {
        CheckIntegrityAfterDecommit(false);
    }

    Y_UNIT_TEST(CheckIntegrityUsesLateMappingAfterDone) {
        CheckIntegrityAfterDecommit(true);
    }

    // parts of the decommitted group stop getting blocks, so the group fence goes to every one of them first
    Y_UNIT_TEST(DecommitFencesGroupFirst) {
        TEnvironmentSetup env(MakeBridgedSettings({}, true));
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);
        SetupSchemeCacheStub(env);
        const auto parts = GetPileGroups(env, groupId);
        TSet<ui32> fenced;
        TFilterChain chain(env);
        auto& fence = HoldGroupFence(chain, fenced, parts.at(1));
        const auto response = DecommitGroup(env, groupId);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        fence.WaitForHeld();
        env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(fenced, TSet<ui32>(parts.begin(), parts.end()));
        UNIT_ASSERT_EQUAL(GetDecommitStatus(env, groupId), NKikimrBlobStorage::TGroupDecommitStatus::PENDING);
        fence.Release();
        WaitForDecommitStatus(env, groupId, NKikimrBlobStorage::TGroupDecommitStatus::DONE);
        checker.CheckAll();
    }

    // bridge proxy group with its own pile groups is decommitted as a whole, pile groups vanish along with their VDisks
    Y_UNIT_TEST(DecommitProxyGroup) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);

        // single pile of the bridged group can't be decommitted
        const auto response = DecommitGroup(env, GetPileGroupIds(env, groupId).front());
        UNIT_ASSERT(!response.GetSuccess());
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "pile");

        TFilterChain chain(env);
        const auto vanished = RunDecommission(env, chain, checker, groupId, {4, 12});
        UNIT_ASSERT_VALUES_EQUAL(vanished.size(), 2);
    }

    Y_UNIT_TEST(RestartedBlockCountsOnceAcrossDecommission) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const auto [groupId, backingGroup] = PrepareBridgedGroups(env, checker);
        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        constexpr ui64 tabletId = 100601;
        auto sendBlock = [&](ui32 group, ui32 generation) {
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, group, NActors::NewEvent<TEvBlobStorage::TEvBlock>(tabletId, generation, TInstant::Max()));
            });
        };
        auto expectBlock = [&](NKikimrProto::EReplyStatus status) {
            auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge, false,
                env.Runtime->GetClock() + TDuration::Minutes(1));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, status, result->Get()->ToString());
        };
        // Only the backing group knows about generation 5. Its ALREADY reply must reach the original caller.
        sendBlock(backingGroup, 5);
        expectBlock(NKikimrProto::OK);

        const auto service = MakeBlobStorageProxyID(groupId);
        const auto proxy = env.Runtime->GetNode(1)->ActorSystem->LookupLocalService(service);
        const auto group = GetGroupInfo(env, groupId);
        auto configure = [&](const NKikimrBlobStorage::TGroupInfo& info) {
            env.Runtime->Send(IEventHandle::Create(proxy, edge, NActors::NewEvent<TEvBlobStorage::TEvConfigureProxy>(
                TBlobStorageGroupInfo::Parse(info, nullptr, nullptr), nullptr)), 1);
        };
        auto ahead = group;
        for (auto& pile : *ahead.MutableBridgeGroupState()->MutablePile()) {
            pile.SetGroupGeneration(pile.GetGroupGeneration() + 1);
        }
        TFilterChain chain(env);
        auto& retry = chain.AddHold([&](IEventHandle& ev) {
            if (ev.Recipient != service || ev.GetTypeRewrite() != TEvBlobStorage::EvBlock) {
                return false;
            }
            const auto& block = *ev.Get<TEvBlobStorage::TEvBlock>();
            return block.TabletId == tabletId && block.RestartCounter;
        });
        configure(ahead); // the piles return RACE before applying the block
        sendBlock(groupId, 1);
        retry.WaitForHeld();
        configure(group);

        SetupSchemeCacheStub(env);
        const auto response = DecommitGroup(env, groupId);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        WaitForDecommitStatus(env, groupId, NKikimrBlobStorage::TGroupDecommitStatus::DONE);
        checker.CheckAll();
        UNIT_ASSERT_UNEQUAL(env.Runtime->GetNode(1)->ActorSystem->LookupLocalService(service), proxy);

        auto alreadyCount = [&] {
            ui64 total = 0;
            for (ui32 nodeId : env.Runtime->GetNodes()) {
                const auto block = GetBridgeRequestCounters(env, nodeId)->GetSubgroup("operation", "Block");
                total += GetBridgeCompletedRequests(block, "ALREADY")->Val();
            }
            return total;
        };
        const ui64 before = alreadyCount();
        retry.Release(); // the group service now belongs to the BlobDepot agent
        expectBlock(NKikimrProto::ALREADY);
        UNIT_ASSERT_VALUES_EQUAL(alreadyCount(), before + 1);

        // A direct agent request has no bridge observer. Its backing operation is the first bridge admission.
        sendBlock(groupId, 2);
        expectBlock(NKikimrProto::ALREADY);
        UNIT_ASSERT_VALUES_EQUAL(alreadyCount(), before + 2);
    }

    Y_UNIT_TEST(PatchReadsThroughDecommittingSource) {
        TFeatureFlags flags;
        flags.SetEnableVPatch(false); // the naive PATCH reads the source through its public group service
        TEnvironmentSetup env(MakeBridgedSettings(flags));
        TDataChecker checker(env);
        const auto [sourceGroup, targetGroup] = PrepareBridgedGroups(env, checker);
        const auto [_, originalId, data] = checker.GetWritten().front();

        TFilterChain chain(env);
        std::optional<TActorId> bridge;
        CaptureBridgeProxyBehindAgent(chain, bridge);
        TActorId backingReader;
        ui32 backingReads = 0;
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (bridge && ev->GetRecipientRewrite() == *bridge && ev->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                const auto& get = *ev->Get<TEvBlobStorage::TEvGet>();
                if (get.GetHandleClass == NKikimrBlobStorage::AsyncRead && get.QuerySize == 1 &&
                        get.Queries[0].Id == originalId) {
                    backingReader = ev->Sender;
                    ++backingReads;
                }
            }
            return true;
        });
        RunDecommission(env, chain, checker, sourceGroup, {}, {.InProgress = [&] {
            UNIT_ASSERT(bridge);
            const ui32 nodeId = bridge->NodeId();
            const auto edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
            const auto get = GetBridgeHandleCounters(GetBridgeRequestCounters(env, nodeId), "GetAsync", "262144");
            const auto completed = GetBridgeCompletedRequests(get, "OK");
            const auto bytes = get->GetCounter("bridgeRequestBytes", true);
            const auto completedBefore = completed->Val();
            const auto bytesBefore = bytes->Val();
            const auto readsBeforePatch = backingReads;

            CheckCrossGroupPatch(env, edge, sourceGroup, targetGroup, originalId);
            UNIT_ASSERT_GT(backingReads, readsBeforePatch);
            UNIT_ASSERT_VALUES_EQUAL(completed->Val(), completedBefore);
            UNIT_ASSERT_VALUES_EQUAL(bytes->Val(), bytesBefore);

            // An ordinary GET through the same agent and bridge contributes one sample.
            const auto agent = backingReader;
            const auto readsAfterPatch = backingReads;
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, sourceGroup, NActors::NewEvent<TEvBlobStorage::TEvGet>(originalId, 0, 0, TInstant::Max(),
                    NKikimrBlobStorage::AsyncRead));
            });
            const auto getResult = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false);
            CheckGetResult(*getResult->Get(), data);
            UNIT_ASSERT_VALUES_EQUAL(getResult->Sender, agent);
            UNIT_ASSERT_VALUES_EQUAL(backingReads, readsAfterPatch + 1);
            UNIT_ASSERT_VALUES_EQUAL(completed->Val(), completedBefore + 1);
            UNIT_ASSERT_VALUES_EQUAL(bytes->Val(), bytesBefore + data.size());
        }});
    }

    Y_UNIT_TEST(PatchResolvesColdDecommittingSource) {
        TFeatureFlags flags;
        flags.SetEnableVPatch(false);
        TEnvironmentSetup env(MakeBridgedSettings(flags));
        TDataChecker checker(env);
        const auto [sourceGroup, targetGroup] = PrepareBridgedGroups(env, checker);
        const auto& originalId = std::get<1>(checker.GetWritten()[1]);
        const auto& controlId = std::get<1>(checker.GetWritten()[2]);
        SetupSchemeCacheStub(env);

        TFilterChain chain(env);
        std::optional<TActorId> bridge;
        CaptureBridgeProxyBehindAgent(chain, bridge);
        TLogoBlobID expectedLookup = originalId;
        ui32 metadataReads = 0;
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (bridge && ev->Sender == *bridge && ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilateResult) {
                // A page ending at the first blob finishes block and barrier assimilation. Leave both test keys
                // beyond its cursor so that resolving them requires a physical index lookup.
                auto& blobs = ev->Get<TEvBlobStorage::TEvAssimilateResult>()->Blobs;
                if (!blobs.empty() && blobs.front().Id < originalId) {
                    blobs.resize(1);
                }
            } else if (bridge && ev->GetRecipientRewrite() == *bridge && ev->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                const auto& get = *ev->Get<TEvBlobStorage::TEvGet>();
                if (get.QuerySize == 1 && get.Queries[0].Id == expectedLookup && get.Decommission && get.IsIndexOnly &&
                        get.GetHandleClass == NKikimrBlobStorage::FastRead) {
                    ++metadataReads;
                }
            }
            return true;
        });
        auto& nextPage = chain.AddHold([&](IEventHandle& ev) {
            return bridge && ev.GetRecipientRewrite() == *bridge && ev.GetTypeRewrite() == TEvBlobStorage::EvAssimilate &&
                ev.Get<TEvBlobStorage::TEvAssimilate>()->SkipBlobsUpTo.has_value();
        });
        const auto response = DecommitGroup(env, sourceGroup);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        nextPage.WaitForHeld();

        const auto edge = env.Runtime->AllocateEdgeActor(bridge->NodeId(), __FILE__, __LINE__);
        const auto get = GetBridgeHandleCounters(GetBridgeRequestCounters(env, bridge->NodeId()), "GetFast", "256");
        const auto completed = GetBridgeCompletedRequests(get, "OK");
        const auto bytes = get->GetCounter("bridgeRequestBytes", true);
        const auto completedBefore = completed->Val();
        const auto bytesBefore = bytes->Val();

        CheckCrossGroupPatch(env, edge, sourceGroup, targetGroup, originalId);
        UNIT_ASSERT_GT(metadataReads, 0);
        UNIT_ASSERT_VALUES_EQUAL(completed->Val(), completedBefore);
        UNIT_ASSERT_VALUES_EQUAL(bytes->Val(), bytesBefore);

        expectedLookup = controlId;
        const auto readsBefore = metadataReads;
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, sourceGroup, NActors::NewEvent<TEvBlobStorage::TEvGet>(controlId, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::FastRead, false /*mustRestoreFirst*/, true /*isIndexOnly*/));
        });
        CheckGetResult(*env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false)->Get(), {});
        UNIT_ASSERT_VALUES_EQUAL(metadataReads, readsBefore + 1);
        UNIT_ASSERT_VALUES_EQUAL(completed->Val(), completedBefore + 1);
        UNIT_ASSERT_VALUES_EQUAL(bytes->Val(), bytesBefore + controlId.BlobSize());
        nextPage.Release();
    }

    // recommission is not supported in bridge mode: the group in progress keeps its VDisks in piles, and the decommitted
    // one would get them outside of any pile
    Y_UNIT_TEST(RecommissionRefused) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);

        auto expectRefused = [&] {
            const auto response = RecommissionGroup(env, groupId);
            UNIT_ASSERT(!response.GetSuccess());
            UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "bridge mode");
        };
        TFilterChain chain(env);
        RunDecommission(env, chain, checker, groupId, {}, {.InProgress = expectRefused, .Done = expectRefused});
    }

    // A restore can start only after decommissioning finishes. A rejected request during the copy must
    // leave the forward path intact so a subsequent bridge conversion can finish.
    Y_UNIT_TEST(RecommissionUnbridgedGroupRefused) {
        TEnvironmentSetup env(MakeUnbridgedSettings(true));
        env.CreatePool(2);
        env.Sim(TDuration::Seconds(30));
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const ui32 groupId = groups.front();

        TDataChecker checker(env);
        for (ui32 i = 0; i < 10; ++i) {
            checker.Write(groupId);
        }
        checker.CheckAll();

        auto expectRefused = [&] {
            const auto response = RecommissionGroup(env, groupId);
            UNIT_ASSERT(!response.GetSuccess());
            UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(),
                "group is not fully decommitted");
        };
        {
            TFilterChain chain(env);
            RunDecommission(env, chain, checker, groupId, {}, {
                .InProgress = expectRefused,
            });
        }

        RollingRestartWithSinglePileBridgeConfig(env, checker, groupId);
        const auto response = ConvertToBridge(env);
        UNIT_ASSERT_EQUAL_C(response.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            response.GetErrorReason());
        WaitUntil(env, [&] {
            return !QueryStorageConfig(env).GetClusterStateDetails().GetBscConversionPending();
        }, "BSC bridge conversion finished");
        checker.CheckAll();
    }

    // the node that has no info of the inline pile being decommitted starts its DS proxy without configuration, and the
    // requests queued there go to the BlobDepot agent, which is in front of the group then, not to the bridge proxy
    // behind the agent: the blob written through the agent resides in the channels of the BlobDepot only
    Y_UNIT_TEST(QueuedRequestOfInlinePileReachesAgent) {
        TEnvironmentSetup env(MakeUnbridgedSettingsWithSpareNode(true));
        TDataChecker checker(env);
        const ui32 groupId = ConvertCluster(env, checker, 2);
        const ui32 nodeId = PickNodeWithoutGroupVDisks(env, groupId);

        TFilterChain chain(env);
        RunDecommission(env, chain, checker, groupId, {}, {.InProgress = [&] {
            checker.Write(groupId); // through the agent, into the channels of the BlobDepot
            const auto [writtenGroupId, id, data] = checker.GetWritten().back();

            // the node is restarted, and the info of the group doesn't get there until the request is queued
            TEventHold& infoHold = chain.AddHold([&](IEventHandle& ev) {
                return IsGroupInfoForNode(ev, groupId, nodeId);
            });
            Cerr << "*** restarting node " << nodeId << " having no VDisks of the group" << Endl;
            env.RestartNode(nodeId);
            env.Sim(TDuration::Seconds(30));
            const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                    NKikimrBlobStorage::FastRead));
            });
            infoHold.WaitForHeld();
            infoHold.Release();
            CheckGetResult(*env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false)->Get(), data);
        }});
    }

    // decommission cancelled before the BlobDepot starts leaves the bridged group as it was: the bridge proxy group has no
    // VDisks of its own, but its data stays in its parts
    Y_UNIT_TEST(CancelledDecommitKeepsProxyGroup) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);
        const auto parts = GetPileGroups(env, groupId);

        NKikimrBlobStorage::TConfigRequest request;
        auto *decommit = request.AddCommand()->MutableDecommitGroups();
        decommit->AddGroupIds(groupId);
        decommit->SetDatabase(TStringBuilder() << '/' << env.Runtime->GetDomainsInfo()->GetDomain()->Name);
        request.AddCommand()->MutableCancelVirtualGroup()->SetGroupId(groupId);
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        WaitUntil(env, [&] {
            const auto config = env.FetchBaseConfig(); // the proxy group stays there all along
            return !FindGroup(config, groupId).HasVirtualGroupInfo();
        }, "decommission cancelled");

        const auto config = env.FetchBaseConfig();
        UNIT_ASSERT(GetPileGroups(env, groupId) == parts);
        for (const ui32 part : parts) {
            FindGroup(config, part);
        }

        // the group works as before, and so it does after BS_CONTROLLER restarts
        checker.CheckAll();
        checker.Write(groupId);
        env.RestartNode(env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(30));
        env.FetchBaseConfig();
        checker.CheckAll();
    }

    // group converted into an inline pile keeps its id, so it stays in place as the virtual group, but loses its VDisks
    Y_UNIT_TEST(DecommitInlinePile) {
        TEnvironmentSetup env(MakeUnbridgedSettings(true));
        TDataChecker checker(env);
        const ui32 groupId = ConvertCluster(env, checker, 2);
        for (ui32 i = 0; i < 10; ++i) {
            checker.Write(groupId);
        }
        checker.CheckAll();

        TFilterChain chain(env);
        const auto vanished = RunDecommission(env, chain, checker, groupId, {5});
        UNIT_ASSERT(vanished.empty());
    }

    // service id of the inline pile being decommitted points to the BlobDepot agent, while requests with forced
    // generation (like the ones of the syncer of another pile) are addressed to the physical group; the agent must not
    // serve them by itself
    Y_UNIT_TEST(ForcedGenerationReachesInlinePile) {
        TEnvironmentSetup env(MakeUnbridgedSettings(true));
        TDataChecker checker(env);
        const ui32 groupId = ConvertCluster(env, checker, 2);
        for (ui32 i = 0; i < 10; ++i) {
            checker.Write(groupId);
        }
        checker.CheckAll();

        // the blob kept by the tablet; Keep flag is known to the physical group only
        const auto [writtenGroupId, id, data] = checker.GetWritten().back();
        UNIT_ASSERT_VALUES_EQUAL(writtenGroupId, groupId);
        {
            const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(id.TabletID(), id.Generation(), 0,
                    id.Channel(), false, 0, 0, new TVector<TLogoBlobID>{id}, nullptr, TInstant::Max(), false));
            });
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ToString());
        }

        TFilterChain chain(env);
        RunDecommission(env, chain, checker, groupId, {}, {.InProgress = [&] {
            auto res = QueryPileGroup<TEvBlobStorage::TEvGetResult>(env, groupId, 1,
                NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead));
            UNIT_ASSERT_VALUES_EQUAL_C(res->Status, NKikimrProto::OK, res->ToString());
            UNIT_ASSERT_VALUES_EQUAL(res->ResponseSz, 1);
            UNIT_ASSERT_VALUES_EQUAL_C(res->Responses[0].Status, NKikimrProto::OK, res->ToString());
            UNIT_ASSERT_VALUES_EQUAL(res->Responses[0].Buffer.ConvertToString(), data);
            UNIT_ASSERT_C(res->Responses[0].Keep, res->ToString()); // the agent knows nothing of keep flags

            // the generation fence of the physical group works as well
            const ui32 generation = GetNodeGroupGeneration(env, groupId, 1);
            const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(edge, [&] {
                auto *request = NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead);
                request->ForceGroupGeneration = generation - 1;
                SendToBSProxy(edge, groupId, request);
            });
            auto stale = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL_C(stale->Get()->Status, NKikimrProto::RACE, stale->Get()->ToString());
        }});
    }

    // piles don't know that their bridge proxy group is being decommitted, so writes not coming from the BlobDepot are
    // blocked by the bridge proxy
    Y_UNIT_TEST(BridgeProxyBlocksWrites) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);

        TFilterChain chain(env);
        std::optional<TActorId> bridgeProxyId;
        CaptureBridgeProxyBehindAgent(chain, bridgeProxyId);

        RunDecommission(env, chain, checker, groupId, {}, {.InProgress = [&] {
            UNIT_ASSERT(bridgeProxyId);
            const TActorId edge = env.Runtime->AllocateEdgeActor(bridgeProxyId->NodeId(), __FILE__, __LINE__);
            auto send = [&](IEventBase *ev) {
                env.Runtime->Send(IEventHandle::Create(*bridgeProxyId, edge, ev), edge.NodeId());
            };
            auto checkBlocked = [&](const auto& res) {
                UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::ERROR, res->Get()->ToString());
                UNIT_ASSERT_STRING_CONTAINS(res->Get()->ErrorReason, "decommitted");
            };

            const TString data = "write behind the agent";
            send(NActors::NewEvent<TEvBlobStorage::TEvPut>(TLogoBlobID(100501, 1, 1, 0, data.size(), 0), data, TInstant::Max()));
            checkBlocked(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false));

            send(NActors::NewEvent<TEvBlobStorage::TEvBlock>(100501, 2, TInstant::Max()));
            checkBlocked(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge, false));

            send(NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(100501, 1, 0, 0, true, 1, 1, nullptr, nullptr, TInstant::Max(),
                false));
            checkBlocked(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(edge, false));

            // reads are served as usual, the agent needs them
            const auto& [_, id, expected] = checker.GetWritten().front();
            send(NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead));
            CheckGetResult(*env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false)->Get(), expected);
        }});
    }

    // request of the agent racing with the pile proxy, which hasn't got the new configuration yet, is restarted by the
    // bridge proxy itself rather than through the service id of the group, which belongs to the agent
    Y_UNIT_TEST(RaceRestartedInBridgeProxy) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);
        const auto pileGroupIds = GetPileGroupIds(env, groupId);

        TFilterChain chain(env);
        std::optional<TActorId> bridgeProxyId;
        CaptureBridgeProxyBehindAgent(chain, bridgeProxyId);

        RunDecommission(env, chain, checker, groupId, {}, {.InProgress = [&] {
            UNIT_ASSERT(bridgeProxyId);
            const TActorId bridgeProxy = *bridgeProxyId;
            const ui32 nodeId = bridgeProxy.NodeId();
            const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
            const TLogoBlobID id = std::get<1>(checker.GetWritten().back());
            const TString expected = std::get<2>(checker.GetWritten().back());

            // the filter outlives this function, so its state is shared
            struct TRaceState {
                bool GetSent = false;
                bool RaceSeen = false;
                std::vector<std::unique_ptr<IEventHandle>> HeldConfigs;
            };
            auto state = std::make_shared<TRaceState>();
            chain.Add([&env, state, pileGroupIds, bridgeProxy, nodeId, edge, id](ui32 eventNodeId,
                    std::unique_ptr<IEventHandle>& ev) {
                if (state->RaceSeen) {
                    return true;
                } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvConfigureProxy) {
                    const auto& info = ev->Get<TEvBlobStorage::TEvConfigureProxy>()->Info;
                    if (eventNodeId == nodeId && info && std::ranges::count(pileGroupIds, info->GroupID.GetRawId())) {
                        state->HeldConfigs.push_back(std::move(ev)); // pile proxies lag behind
                        return false;
                    } else if (ev->GetRecipientRewrite() == bridgeProxy && info && !state->GetSent) {
                        // bridge proxy gets new configuration, so the request issued right after it races
                        state->GetSent = true;
                        env.Runtime->Send(IEventHandle::Create(bridgeProxy, edge, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0,
                            TInstant::Max(), NKikimrBlobStorage::FastRead)), nodeId);
                    }
                } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult && state->GetSent &&
                        ev->GetRecipientRewrite() == bridgeProxy && ev->HasEvent()) {
                    const auto& msg = *ev->Get<TEvBlobStorage::TEvGetResult>();
                    if (msg.Status == NKikimrProto::RACE && msg.ResponseSz == 1 && msg.Responses[0].Id == id) {
                        state->RaceSeen = true;
                        for (auto& config : std::exchange(state->HeldConfigs, {})) {
                            env.Runtime->Send(config.release(), nodeId);
                        }
                    }
                }
                return true;
            });

            // pile state change spins generation of the whole bridged group
            SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);

            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false);
            UNIT_ASSERT(state->GetSent);
            UNIT_ASSERT(state->RaceSeen);
            CheckGetResult(*res->Get(), expected);
            // the agent would answer itself, if it got the restarted request
            UNIT_ASSERT_VALUES_EQUAL(res->Sender, bridgeProxy);
        }});
    }

    // pile of the group being decommitted gets synced as usual: piles don't block writes, so syncers proceed
    Y_UNIT_TEST(PileSyncDuringDecommit) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);

        // let the second pile miss some data
        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        for (ui32 i = 0; i < 10; ++i) {
            checker.Write(groupId);
        }

        TFilterChain chain(env);
        RunDecommission(env, chain, checker, groupId, {}, {.InProgress = [&] {
            SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
            WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
            UNIT_ASSERT(GetDecommitStatus(env, groupId) == NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS);
            checker.CheckAll(9);
        }});
    }

    // decommission is over while the pile is still being synced; the pile becomes synchronized, as there is nothing to sync
    // for the decommitted group anymore
    Y_UNIT_TEST(DoneWhilePileUnsynced) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);
        const auto pileGroupIds = GetPileGroupIds(env, groupId);

        SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        for (ui32 i = 0; i < 10; ++i) {
            checker.Write(groupId);
        }

        TFilterChain chain(env);
        // stop syncing piles of the group being decommitted, while the other group gets synced
        TEventHold& syncerHold = chain.AddHold([&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() != TEvBlobStorage::EvAssimilate || !ev.Get<TEvBlobStorage::TEvAssimilate>()->Reverse) {
                return false;
            }
            // recipient rewrite is resolved already, so the original recipient is checked
            return std::ranges::any_of(pileGroupIds, [&](ui32 id) { return ev.Recipient == MakeBlobStorageProxyID(id); });
        });

        RunDecommission(env, chain, checker, groupId, {}, {
            .InProgress = [&] {
                SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
                syncerHold.WaitForHeld();
                env.Sim(TDuration::Minutes(1)); // the other group gets synced meanwhile
                UNIT_ASSERT(GetPileState(env, 1) != NKikimrBridge::TClusterState::SYNCHRONIZED);
            },
            .Done = [&] {
                syncerHold.Release();
                WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
            },
        });
        checker.CheckAll(9);
    }

    // ordinary group of not bridged cluster goes the same way through decommission
    Y_UNIT_TEST(DecommitUnbridgedGroup) {
        TEnvironmentSetup env(MakeUnbridgedSettings(true));
        env.CreatePool(2);
        env.Sim(TDuration::Seconds(30));

        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const ui32 groupId = groups.front();

        TDataChecker checker(env);
        for (ui32 i = 0; i < 10; ++i) {
            checker.Write(groupId);
        }
        checker.CheckAll();

        TFilterChain chain(env);
        const auto vanished = RunDecommission(env, chain, checker, groupId, {5});
        UNIT_ASSERT(vanished.empty());
    }

    // requests the bridge proxy holds when the group loses its piles are answered with error: the agent stops the proxy
    // right after the group is decommitted, and a request either still waits for pile response or waits for the next
    // generation, when the pile proxy has got newer configuration than the bridge proxy
    Y_UNIT_TEST(RequestsAnsweredWhenDone) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);

        TFilterChain chain(env);
        std::optional<TActorId> bridgeProxyId;
        CaptureBridgeProxyBehindAgent(chain, bridgeProxyId);

        const TLogoBlobID inFlightId = std::get<1>(checker.GetWritten()[0]);
        const TLogoBlobID pendingId = std::get<1>(checker.GetWritten()[1]);
        std::optional<TActorId> edge; // both requests are sent from it, it has to be waiting for any response it gets
        TEventHold *raceHold = nullptr;
        TEventHold *doneHold = nullptr;

        RunDecommission(env, chain, checker, groupId, {}, {
            .InProgress = [&] {
                UNIT_ASSERT(bridgeProxyId);
                const TActorId bridgeProxy = *bridgeProxyId;
                const ui32 nodeId = bridgeProxy.NodeId();
                edge.emplace(env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__));

                auto send = [&](const TLogoBlobID& id) {
                    env.Runtime->Send(IEventHandle::Create(bridgeProxy, *edge, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0,
                        TInstant::Max(), NKikimrBlobStorage::FastRead)), nodeId);
                };
                auto isResultFor = [bridgeProxy](IEventHandle& ev, const TLogoBlobID& id) {
                    // results from pile proxies of the same node are local events
                    if (ev.GetTypeRewrite() != TEvBlobStorage::EvGetResult || ev.GetRecipientRewrite() != bridgeProxy ||
                            !ev.HasEvent()) {
                        return false;
                    }
                    const auto& msg = *ev.Get<TEvBlobStorage::TEvGetResult>();
                    return msg.ResponseSz == 1 && msg.Responses[0].Id == id;
                };

                // the first request never gets responses from piles
                TEventHold& pileResultHold = chain.AddHold([=](IEventHandle& ev) { return isResultFor(ev, inFlightId); });
                send(inFlightId);
                pileResultHold.WaitForHeld();

                // the second one races with the pile proxy, which gets newer configuration (spun by pile state change)
                // than the bridge proxy has, so it is going to wait for the next generation; this expires in 2 seconds,
                // so the race result is held until the bridge proxy is about to be stopped
                chain.AddHold([=](IEventHandle& ev) {
                    return ev.GetTypeRewrite() == TEvBlobStorage::EvConfigureProxy && ev.GetRecipientRewrite() == bridgeProxy;
                });
                raceHold = &chain.AddHold([=](IEventHandle& ev) {
                    return isResultFor(ev, pendingId) && ev.Get<TEvBlobStorage::TEvGetResult>()->Status == NKikimrProto::RACE;
                });
                SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
                env.Sim(TDuration::Seconds(5));
                send(pendingId);
                raceHold->WaitForHeld();

                // final configuration of the agent, which makes it stop the bridge proxy, is held too
                doneHold = &chain.AddHold([=](IEventHandle& ev) {
                    if (ev.GetTypeRewrite() != TEvBlobStorage::EvConfigureProxy || ev.GetRecipientRewrite() == bridgeProxy ||
                            !ev.HasEvent()) {
                        return false;
                    }
                    const auto& info = ev.Get<TEvBlobStorage::TEvConfigureProxy>()->Info;
                    return info && info->GroupID.GetRawId() == groupId &&
                        info->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE;
                });
            },
            .Done = [&] {
                doneHold->WaitForHeld();

                // now the second request waits for the next generation, and the bridge proxy gets stopped right away
                raceHold->Release();
                doneHold->Release();

                std::set<TLogoBlobID> answered;
                for (ui32 i = 0; i < 2; ++i) {
                    auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(*edge, false,
                        env.Runtime->GetClock() + TDuration::Minutes(1));
                    UNIT_ASSERT_C(res, "no response from stopped bridge proxy");
                    const auto& msg = *res->Get();
                    UNIT_ASSERT_VALUES_EQUAL_C(msg.Status, NKikimrProto::ERROR, msg.ToString());
                    UNIT_ASSERT_STRING_CONTAINS(msg.ErrorReason, "stopped");
                    UNIT_ASSERT_VALUES_EQUAL(msg.ResponseSz, 1);
                    answered.insert(msg.Responses[0].Id);
                }
                UNIT_ASSERT(answered == std::set<TLogoBlobID>({inFlightId, pendingId}));
            },
        });
    }

    // the request the bridge proxy restarts itself, as it races with the pile proxy lagging behind, is answered as well
    // when the agent has already told the bridge proxy to stop by that moment
    Y_UNIT_TEST(RestartedRequestAnsweredWhenDone) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);
        const auto pileGroupIds = GetPileGroupIds(env, groupId);

        std::unique_ptr<IEventHandle> raceResult;
        std::unique_ptr<IEventHandle> reply;
        bool stopping = false;

        TFilterChain chain(env);
        std::optional<TActorId> bridgeProxyId;
        CaptureBridgeProxyBehindAgent(chain, bridgeProxyId);

        RunDecommission(env, chain, checker, groupId, {}, {
            .InProgress = [&] {
                UNIT_ASSERT(bridgeProxyId);
                const TActorId bridgeProxy = *bridgeProxyId;
                const ui32 nodeId = bridgeProxy.NodeId();
                const TActorId edge = env.Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
                const TLogoBlobID id = std::get<1>(checker.GetWritten().front());

                // pile state change spins group generation, and the pile proxies of this node don't get it
                std::set<TActorId> pileProxies;
                for (ui32 pileGroupId : pileGroupIds) {
                    pileProxies.insert(env.Runtime->GetNode(nodeId)->ActorSystem->LookupLocalService(
                        MakeBlobStorageProxyID(pileGroupId)));
                }
                chain.AddHold([=](IEventHandle& ev) {
                    return ev.GetTypeRewrite() == TEvBlobStorage::EvConfigureProxy &&
                        pileProxies.contains(ev.GetRecipientRewrite());
                });
                SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
                env.Sim(TDuration::Seconds(5));

                chain.Add([&, bridgeProxy, edge, id](ui32, std::unique_ptr<IEventHandle>& ev) {
                    if (ev->GetRecipientRewrite() == edge) {
                        UNIT_ASSERT_C(!reply, "duplicate response");
                        reply = std::move(ev);
                        return false;
                    } else if (ev->GetRecipientRewrite() != bridgeProxy || stopping) {
                        return true;
                    } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult && ev->HasEvent()) {
                        const auto& msg = *ev->Get<TEvBlobStorage::TEvGetResult>();
                        if (msg.Status == NKikimrProto::RACE && msg.ResponseSz == 1 && msg.Responses[0].Id == id) {
                            raceResult = std::move(ev);
                            return false;
                        }
                    } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvConfigureProxy) {
                        const auto& info = ev->Get<TEvBlobStorage::TEvConfigureProxy>()->Info;
                        if (info && info->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE) {
                            // the agent sends poison along with this configuration, which the bridge proxy ignores; the
                            // result handled instead of it makes the bridge proxy restart the request with poison queued
                            UNIT_ASSERT(raceResult);
                            ev = std::move(raceResult);
                            stopping = true;
                        }
                    }
                    return true;
                });
                env.Runtime->Send(IEventHandle::Create(bridgeProxy, edge, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0,
                    TInstant::Max(), NKikimrBlobStorage::FastRead)), nodeId);
                WaitUntil(env, [&] { return !!raceResult; }, "racing read", TDuration::MilliSeconds(100), 100);
            },
            .Done = [&] {
                WaitUntil(env, [&] { return !!reply; }, "response from stopped bridge proxy", TDuration::Seconds(1), 60);
                UNIT_ASSERT(stopping);
                const auto& msg = *reply->Get<TEvBlobStorage::TEvGetResult>();
                UNIT_ASSERT_VALUES_EQUAL_C(msg.Status, NKikimrProto::ERROR, msg.ToString());
                UNIT_ASSERT_STRING_CONTAINS(msg.ErrorReason, "stopped");
            },
        });
    }

    // Removing a group during decommission stops both the agent and its owned physical bridge proxy.
    Y_UNIT_TEST(OwnedProxyStopsWhenGroupIsRemoved) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);
        SetupSchemeCacheStub(env);

        TFilterChain chain(env);
        std::optional<TActorId> bridgeProxyId;
        CaptureBridgeProxyBehindAgent(chain, bridgeProxyId);
        TEventHold& copyHold = chain.AddHold([&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() != TEvBlobStorage::EvPut ||
                    ev.Get<TEvBlobStorage::TEvPut>()->WriteSource != TWriteSource::BlobDepotPut) {
                return false;
            }
            auto *sender = env.Runtime->GetActor(ev.Sender);
            return sender && TypeName(*sender).EndsWith("::TGroupAssimilator");
        });
        const auto response = DecommitGroup(env, groupId);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        WaitForDecommitStatus(env, groupId, NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS);
        copyHold.WaitForHeld();
        UNIT_ASSERT(bridgeProxyId);
        const TActorId proxy = *bridgeProxyId;

        // Observe the agent serving this node through its public group service.
        std::optional<TActorId> agent;
        chain.Add([&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (nodeId == proxy.NodeId() && ev->GetTypeRewrite() == TEvBlobStorage::EvGet &&
                    ev->Recipient == MakeBlobStorageProxyID(groupId)) {
                const TActorId recipient = ev->GetRecipientRewrite();
                auto *actor = env.Runtime->GetActor(recipient);
                if (actor && TypeName(*actor).EndsWith("::TBlobDepotAgent")) {
                    agent = recipient;
                }
            }
            return true;
        });
        checker.CheckAll(proxy.NodeId());
        UNIT_ASSERT(agent);

        const TLogoBlobID id = std::get<1>(checker.GetWritten().front());
        const TActorId edge = env.Runtime->AllocateEdgeActor(proxy.NodeId(), __FILE__, __LINE__);
        TEventHold& replies = chain.AddHold([=](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvGetResult && ev.GetRecipientRewrite() == proxy;
        });
        env.Runtime->Send(IEventHandle::Create(proxy, edge, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0,
            TInstant::Max(), NKikimrBlobStorage::FastRead)), proxy.NodeId());
        replies.WaitForHeld();

        // The agent has resolved this key and is waiting for its backing read when the group is removed.
        const auto agentEdge = env.Runtime->AllocateEdgeActor(proxy.NodeId(), __FILE__, __LINE__);
        const auto relay = std::make_shared<TEvBlobStorage::TExecutionRelay>();
        constexpr ui64 agentCookie = 42;
        bool agentReadInFlight = false;
        ui32 agentReplies = 0;
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet && ev->Sender == *agent &&
                    ev->GetRecipientRewrite() == proxy) {
                const auto& get = *ev->Get<TEvBlobStorage::TEvGet>();
                agentReadInFlight |= get.QuerySize == 1 && get.Queries[0].Id == id;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult && ev->GetRecipientRewrite() == agentEdge) {
                const auto& result = *ev->Get<TEvBlobStorage::TEvGetResult>();
                UNIT_ASSERT_VALUES_EQUAL(ev->Sender, *agent);
                UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, agentCookie);
                UNIT_ASSERT_VALUES_EQUAL(result.Status, NKikimrProto::ERROR);
                UNIT_ASSERT_VALUES_EQUAL(result.ResponseSz, 1);
                UNIT_ASSERT_VALUES_EQUAL(result.Responses[0].Id, id);
                UNIT_ASSERT_STRING_CONTAINS(result.ErrorReason, "agent destroyed");
                UNIT_ASSERT(result.ExecutionRelay == relay);
                ++agentReplies;
                return false;
            }
            return true;
        });
        env.Runtime->WrapInActorContext(agentEdge, [&] {
            auto get = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(), NKikimrBlobStorage::FastRead);
            get->ExecutionRelay = relay;
            SendToBSProxy(agentEdge, groupId, get.release(), agentCookie);
        });
        WaitUntil(env, [&] { return agentReadInFlight; }, "agent issued backing read", TDuration::MilliSeconds(10), 100);

        // The controller's actual DESTROY update reaches NodeWarden while both reads are still in flight.
        const auto pool = ReadStoragePool(env, 1);
        NKikimrBlobStorage::TConfigRequest request;
        auto *cmd = request.AddCommand()->MutableDeleteStoragePool();
        cmd->SetBoxId(pool.GetBoxId());
        cmd->SetStoragePoolId(pool.GetStoragePoolId());
        cmd->SetItemConfigGeneration(pool.GetItemConfigGeneration());
        TEventHold& completion = chain.AddHold([=](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvGetResult && ev.GetRecipientRewrite() == edge;
        });
        const auto deleted = env.Invoke(request);
        UNIT_ASSERT_C(deleted.GetSuccess(), deleted.GetErrorDescription());
        WaitUntil(env, [&] { return !env.Runtime->GetActor(*agent); }, "removed BlobDepot agent");
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_C(!env.Runtime->GetActor(proxy), "owned bridge proxy survived removal of its agent");

        completion.Release();
        const auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false,
            env.Runtime->GetClock() + TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->ErrorReason, "stopped");
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[0].Id, id);
        replies.Release();
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(!env.Runtime->GetActor(proxy));
        UNIT_ASSERT_VALUES_EQUAL(agentReplies, 1);
    }

    // BlobDepot retries notification of decommission finish with a delay when BS_CONTROLLER fails to process it
    Y_UNIT_TEST(DecommittedNotifyRetried) {
        TEnvironmentSetup env(MakeBridgedSettings());
        TDataChecker checker(env);
        const ui32 groupId = PrepareBridgedCluster(env, checker);

        TFilterChain chain(env);
        constexpr ui32 numErrors = 3;
        struct TNotifyState {
            std::vector<TInstant> NotifyTimestamps;
            ui32 NumErrorsInjected = 0;
        };
        auto state = std::make_shared<TNotifyState>();
        chain.Add([&env, state](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerGroupDecommittedNotify) {
                state->NotifyTimestamps.push_back(env.Runtime->GetClock());
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerGroupDecommittedResponse &&
                    state->NumErrorsInjected < numErrors) {
                ev->Get<TEvBlobStorage::TEvControllerGroupDecommittedResponse>()->Record.SetStatus(NKikimrProto::ERROR);
                ++state->NumErrorsInjected;
            }
            return true;
        });

        // BS_CONTROLLER finishes decommission on the first notification, while BlobDepot keeps retrying; wait for the retries
        // to finish before the controller restart
        RunDecommission(env, chain, checker, groupId, {}, {.Done = [&] {
            WaitUntil(env, [&] { return state->NotifyTimestamps.size() > numErrors; }, "notification retries");
            env.Sim(TDuration::Seconds(10));
        }});
        UNIT_ASSERT_VALUES_EQUAL(state->NumErrorsInjected, numErrors);
        const auto& timestamps = state->NotifyTimestamps;
        UNIT_ASSERT_VALUES_EQUAL(timestamps.size(), numErrors + 1);
        for (size_t i = 1; i < timestamps.size(); ++i) {
            UNIT_ASSERT_GE_C(timestamps[i] - timestamps[i - 1], TDuration::Seconds(5), "notify# " << i);
        }
    }

    // successful source reads must back off too when the destination has no space to allocate a copy
    Y_UNIT_TEST(ChannelAllocationFailureBacksOff) {
        TEnvironmentSetup env(MakeUnbridgedSettings(true));
        env.CreatePool(2);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        TDataChecker checker(env);
        checker.Write(groupId);
        SetupSchemeCacheStub(env);

        bool noCapacity = true;
        ui32 spaceReports = 0;
        std::vector<TInstant> copyReads;
        TFilterChain chain(env);
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (noCapacity && ev->GetTypeRewrite() == TEvBlobStorage::EvStatusResult) {
                auto *actor = env.Runtime->GetActor(ev->GetRecipientRewrite());
                if (actor && TypeName(*actor).EndsWith("::TBlobDepot")) {
                    auto& msg = *ev->Get<TEvBlobStorage::TEvStatusResult>();
                    UNIT_ASSERT_VALUES_EQUAL(msg.Status, NKikimrProto::OK);
                    msg.StatusFlags = NKikimrBlobStorage::StatusIsValid |
                        NKikimrBlobStorage::StatusDiskSpaceLightYellowMove | NKikimrBlobStorage::StatusDiskSpaceYellowStop;
                    ++spaceReports;
                }
            } else if (noCapacity && ev->GetTypeRewrite() == TEvBlobStorage::EvPut) {
                UNIT_ASSERT_C(ev->Get<TEvBlobStorage::TEvPut>()->WriteSource != TWriteSource::BlobDepotPut,
                    "copy should wait until a destination channel is available");
            }
            return true;
        });
        // Keep the destination assignment stable while the monitor reports that it has no capacity.
        TEventHold& reassignHold = chain.AddHold([](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvHive::TEvReassignTabletSpace::EventType;
        });
        auto isCopyRead = [&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() != TEvBlobStorage::EvGetResult) {
                return false;
            }
            auto *actor = env.Runtime->GetActor(ev.GetRecipientRewrite());
            return actor && TypeName(*actor).EndsWith("::TGroupAssimilator");
        };
        TEventHold& readHold = chain.AddHold(isCopyRead);
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (noCapacity && isCopyRead(*ev)) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get<TEvBlobStorage::TEvGetResult>()->Status, NKikimrProto::OK);
                const auto now = env.Runtime->GetClock();
                if (!copyReads.empty()) {
                    UNIT_ASSERT_GE_C(now - copyReads.back(), TDuration::MilliSeconds(10),
                        "source was reread immediately after channel allocation failed");
                }
                copyReads.push_back(now);
            }
            return true;
        });
        UNIT_ASSERT(DecommitGroup(env, groupId).GetSuccess());
        readHold.WaitForHeld();
        WaitUntil(env, [&] { return spaceReports != 0; }, "destination capacity report");
        env.Sim(TDuration::MilliSeconds(1));
        readHold.Release();
        WaitUntil(env, [&] { return copyReads.size() >= 6; }, "copy retries after channel allocation failure");
        UNIT_ASSERT(GetDecommitStatus(env, groupId) == NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS);

        noCapacity = false; // the next space-monitor poll permits allocation and copying resumes
        reassignHold.Release();
        WaitForDecommitStatus(env, groupId, NKikimrBlobStorage::TGroupDecommitStatus::DONE);
        checker.CheckAll();
    }

    // the copy of the decommitted group's blob into BlobDepot fails; it never gets bound to the key, and the retry writes
    // another blob, so the failed one must not hold BlobDepot garbage collection back
    Y_UNIT_TEST(FailedCopyReleasesGarbageCollection) {
        TEnvironmentSetup env(MakeUnbridgedSettings(true));
        env.CreatePool(2);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();

        TDataChecker checker(env);
        for (ui32 i = 0; i < 10; ++i) {
            checker.Write(groupId);
        }

        TFilterChain chain(env);
        bool failed = false;
        TActorId blobDepotId;
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            IActor *actor = env.Runtime->GetActor(ev->GetRecipientRewrite());
            if (!actor) {
                return true;
            } else if (TypeName(*actor).EndsWith("::TBlobDepot")) {
                blobDepotId = ev->GetRecipientRewrite();
            } else if (!failed && ev->GetTypeRewrite() == TEvBlobStorage::EvPutResult && ev->HasEvent() &&
                    TypeName(*actor).EndsWith("::TGroupAssimilator")) {
                ev->Get<TEvBlobStorage::TEvPutResult>()->Status = NKikimrProto::ERROR;
                failed = true;
            }
            return true;
        });
        RunDecommission(env, chain, checker, groupId, {});
        UNIT_ASSERT(failed);
        UNIT_ASSERT(blobDepotId);

        size_t pinned = 0;
        UNIT_ASSERT(env.Runtime->WrapInActorContext(blobDepotId, [&](IActor *actor) {
            auto *blobDepot = dynamic_cast<NBlobDepot::TBlobDepot*>(actor);
            UNIT_ASSERT(blobDepot);
            for (const auto& channel : blobDepot->Channels) {
                pinned += channel.AssimilatedBlobsInFlight.size();
            }
        }));
        UNIT_ASSERT_VALUES_EQUAL(pinned, 0);
    }

    // BlobDepot restarts while blobs of the decommitted group are being assimilated; it goes on from where it was, rather
    // than from the beginning of the group, and it knows which blobs are indexed already, so a read of the key indexed as
    // absent doesn't go to the group
    Y_UNIT_TEST(AssimilationResumedAfterRestart) {
        TEnvironmentSetup env(MakeUnbridgedSettings(true));
        env.CreatePool(2);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        SetupSchemeCacheStub(env);

        const TString data = "blob";
        for (ui32 step : {1, 2, 4, 5}) {
            const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(TLogoBlobID(100500, 1, step, 0, data.size(), 0),
                    data, TInstant::Max()));
            });
            UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false)->Get()->Status,
                NKikimrProto::OK);
        }

        // the assimilator gets the page with the blobs, and nothing more, so the blobs never get finished
        bool blobsAssimilated = false;
        bool restarted = false;
        std::optional<std::optional<TLogoBlobID>> resumedFrom; // SkipBlobsUpTo of the first request after restart
        ui32 sourceReads = 0;
        TActorId blobDepotId;
        TFilterChain chain(env);
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (!ev->HasEvent()) {
                return true;
            }
            const auto typeOf = [&](const TActorId& actorId) {
                IActor *actor = env.Runtime->GetActor(actorId);
                return actor ? TypeName(*actor) : TString();
            };
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilateResult &&
                    typeOf(ev->GetRecipientRewrite()).EndsWith("::TGroupAssimilator")) {
                if (blobsAssimilated) {
                    return false;
                }
                blobsAssimilated = !ev->Get<TEvBlobStorage::TEvAssimilateResult>()->Blobs.empty();
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilate && typeOf(ev->Sender).EndsWith("::TGroupAssimilator")) {
                if (restarted && !resumedFrom) {
                    resumedFrom.emplace(ev->Get<TEvBlobStorage::TEvAssimilate>()->SkipBlobsUpTo);
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet && typeOf(ev->Sender).Contains("TResolveDecommitActor")) {
                ++sourceReads;
            } else if (typeOf(ev->GetRecipientRewrite()).EndsWith("::TBlobDepot")) {
                blobDepotId = ev->GetRecipientRewrite();
            }
            return true;
        });

        const auto response = DecommitGroup(env, groupId);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        WaitUntil(env, [&] { return blobsAssimilated; }, "blobs assimilated", TDuration::Seconds(1), 120);
        env.Sim(TDuration::Seconds(5)); // let the assimilation state be stored
        UNIT_ASSERT(blobDepotId);

        const ui32 blobDepotNodeId = blobDepotId.NodeId();
        restarted = true;
        env.RestartNode(blobDepotNodeId);
        WaitUntil(env, [&] { return resumedFrom.has_value(); }, "assimilation resumed", TDuration::Seconds(1), 120);
        UNIT_ASSERT(*resumedFrom);
        UNIT_ASSERT_VALUES_EQUAL(**resumedFrom, TLogoBlobID(100500, 1, 5, 0, data.size(), 0));

        const ui32 readerNodeId = blobDepotNodeId == 1 ? 2 : 1;
        const TActorId edge = env.Runtime->AllocateEdgeActor(readerNodeId, __FILE__, __LINE__);
        sourceReads = 0;
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(TLogoBlobID(100500, 1, 3, 0, data.size(), 0), 0, 0,
                TInstant::Max(), NKikimrBlobStorage::FastRead));
        });
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Responses[0].Status, NKikimrProto::NODATA);
        UNIT_ASSERT_VALUES_EQUAL(sourceReads, 0);
    }

    // reads of the group being decommitted fail for a while; the assimilator retries them with a backoff instead of
    // rescanning its data in a loop, and copies the blobs once reads succeed again
    Y_UNIT_TEST(FailedReadsRetriedWithBackoff) {
        TEnvironmentSetup env(MakeUnbridgedSettings(true));
        env.CreatePool(2);
        env.Sim(TDuration::Seconds(30));
        const ui32 groupId = env.GetGroups().front();
        SetupSchemeCacheStub(env);

        TDataChecker checker(env);
        for (ui32 i = 0; i < 10; ++i) {
            checker.Write(groupId);
        }

        bool failReads = true;
        ui32 numReads = 0;
        TFilterChain chain(env);
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (!ev->HasEvent()) {
                return true;
            }
            const auto typeOf = [&](const TActorId& actorId) {
                IActor *actor = env.Runtime->GetActor(actorId);
                return actor ? TypeName(*actor) : TString();
            };
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet && typeOf(ev->Sender).EndsWith("::TGroupAssimilator")) {
                if (failReads && ++numReads == 1000) {
                    failReads = false; // no backoff, don't spin the test forever
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult && failReads &&
                    typeOf(ev->GetRecipientRewrite()).EndsWith("::TGroupAssimilator")) {
                auto *msg = ev->Get<TEvBlobStorage::TEvGetResult>();
                for (ui32 i = 0; i < msg->ResponseSz; ++i) {
                    msg->Responses[i].Status = NKikimrProto::ERROR;
                }
            }
            return true;
        });

        const auto response = DecommitGroup(env, groupId);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        WaitUntil(env, [&] { return numReads != 0; }, "assimilator reads", TDuration::Seconds(1), 120);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(failReads);
        UNIT_ASSERT_LE_C(numReads, 100, numReads);
        UNIT_ASSERT(GetDecommitStatus(env, groupId) == NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS);

        failReads = false;
        WaitForDecommitStatus(env, groupId, NKikimrBlobStorage::TGroupDecommitStatus::DONE);
        checker.CheckAll();
    }
}
