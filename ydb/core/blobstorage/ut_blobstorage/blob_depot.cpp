#include <ydb/core/blobstorage/base/blobstorage_console_events.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/scheme_cache_stub.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>
#include <ydb/core/blob_depot/events.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/hive.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/testlib/helpers.h>

#ifndef KIKIMR_DISABLE_S3_OPS
#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/blob_depot/blob_limits.h>
#include <ydb/core/blob_depot/s3_router_events.h>
#include <ydb/core/blob_depot/schema.h>
#include <ydb/core/tablet_flat/shared_cache_events.h>
#include <ydb/core/tablet_flat/shared_sausagecache.h>
#include <ydb/core/tablet_flat/test/libs/exec/s3_part.h>
#include <ydb/core/tablet_flat/test/libs/exec/dummy.h>
#include <ydb/core/blob_depot/types.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/protos/tx_proxy.pb.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <util/generic/scope.h>
#include <util/string/hex.h>
#include <util/string/printf.h>
#include <ydb/core/wrappers/fake_storage.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/actors/http/http_proxy.h>
#include <ydb/library/aws_init/aws.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <util/datetime/base.h>
#endif

#include "blob_depot_test_functions.h"

#include <algorithm>
#include <array>

using namespace NKikimr::NBlobDepot;

namespace {

std::optional<ui64> TryGetBlobDepotTabletId(TEnvironmentSetup& env, ui32 groupId) {
    const NKikimrBlobStorage::TBaseConfig baseConfig = env.FetchBaseConfig();
    for (const auto& group : baseConfig.GetGroup()) {
        if (group.GetGroupId() != groupId) {
            continue;
        }
        const ui64 depotTabletId = group.GetVirtualGroupInfo().GetBlobDepotId();
        if (depotTabletId) {
            return depotTabletId;
        }
    }
    return std::nullopt;
}

void SetAllNodesBlobDepotMaxLoadedTrashRecords(TEnvironmentSetup& env, ui64 limit) {
    for (const ui32 node : env.Runtime->GetNodes()) {
        TControlBoard::SetValue(limit,
            env.Runtime->GetNode(node)->AppData->Icb->BlobDepotControls.MaxLoadedTrashRecords);
    }
}

void RebootBlobDepotTablet(TEnvironmentSetup& env, ui64 blobDepotTabletId) {
    auto& runtime = *env.Runtime;
    const TActorId sender = runtime.AllocateEdgeActor(1);

    auto* poison = new NActors::TEvents::TEvPoison();
    auto* nested = IEventHandle::Create(TActorId(), sender, poison);
    runtime.Send(IEventHandle::Create(MakeTabletResolverID(), sender, NActors::NewEvent<TEvTabletResolver::TEvForward>(blobDepotTabletId, nested)),
        sender.NodeId());

    {
        auto forwardResult = env.WaitForEdgeActorEvent<TEvTabletResolver::TEvForwardResult>(sender, false);
        UNIT_ASSERT(forwardResult);
        UNIT_ASSERT_VALUES_EQUAL_C(forwardResult->Get()->Status, NKikimrProto::OK, forwardResult->Get()->ToString());
    }

    env.Sim(TDuration::Seconds(5));
    runtime.Send(IEventHandle::Create(MakeTabletResolverID(), sender, NActors::NewEvent<TEvTabletResolver::TEvTabletProblem>(blobDepotTabletId, TActorId())), sender.NodeId());
    env.Sim(TDuration::MilliSeconds(100));
    runtime.DestroyActor(sender);
}

// RoCompleted + RwCompleted of a tx type, e.g. txName = "BlobDepot/TTxPrepare"
ui64 GetTxCompleted(TEnvironmentSetup& env, ui64 tabletId, const TString& txName) {
    const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
    env.Runtime->SendToPipe(tabletId, edge, new TEvTablet::TEvGetCounters, 0, TTestActorSystem::GetPipeConfigWithRetries());
    const auto ev = env.WaitForEdgeActorEvent<TEvTablet::TEvGetCountersResponse>(edge, true,
        env.Runtime->GetClock() + TDuration::Seconds(10));
    UNIT_ASSERT_C(ev, "no counters from tablet " << tabletId);
    const TString ro = txName + "/RoCompleted";
    const TString rw = txName + "/RwCompleted";
    ui64 completed = 0;
    ui32 found = 0;
    for (const auto& counter : ev->Get()->Record.GetTabletCounters().GetAppCounters().GetCumulativeCounters()) {
        if (counter.GetName() == ro || counter.GetName() == rw) {
            completed += counter.GetValue();
            ++found;
        }
    }
    UNIT_ASSERT_VALUES_EQUAL_C(found, 2, "no completed counters for " << txName);
    return completed;
}

void LoadSeed(ui32& seed) {
    ui32 constantSeed = 0;
    if (TryIntFromString<10, ui32>(GetEnv("MERSENNE_SEED"), constantSeed)) {
        seed = constantSeed;
    } else {
        Seed().LoadOrFail(&seed, sizeof(seed));
    }
}

void CheckRangeWaitsForFinalResolve(bool reverse, bool finalError) {
    ui32 seed;
    LoadSeed(seed);
    TBlobDepotTestEnvironment tenv(seed);
    auto& env = *tenv.Env;
    const TString data = "paginated range body";
    const std::array<TLogoBlobID, 2> ids{
        TLogoBlobID(100500, 1, 1, 0, data.size(), 0),
        TLogoBlobID(100500, 1, 2, 0, data.size(), 0),
    };
    const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
    for (const auto& id : ids) {
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
        });
        auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
    }

    TActorId agent;
    std::unique_ptr<IEventHandle> lastPage;
    ui32 lastPageNodeId = 0;
    bool firstReadCompleted = false;
    bool rangeReplied = false;
    env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        if (!lastPage && ev->GetTypeRewrite() == TEvBlobDepot::TEvResolveResult::EventType) {
            auto& record = ev->Get<TEvBlobDepot::TEvResolveResult>()->Record;
            if (record.GetStatus() == NKikimrProto::OK && record.ResolvedKeysSize() == 2 &&
                    record.GetResolvedKeys(0).GetKey() == ids[reverse ? 1 : 0].AsBinaryString() &&
                    record.GetResolvedKeys(1).GetKey() == ids[reverse ? 0 : 1].AsBinaryString()) {
                // Split a real tablet response at a smaller page boundary, keeping the stream's request cookie.
                auto final = NActors::MakeEventUnique<TEvBlobDepot::TEvResolveResult>();
                final->Record.CopyFrom(record);
                final->Record.MutableResolvedKeys()->DeleteSubrange(0, 1);
                if (finalError) {
                    final->Record.SetStatus(NKikimrProto::ERROR);
                    final->Record.SetErrorReason("final resolve page failed");
                    final->Record.ClearResolvedKeys();
                }
                agent = ev->Recipient;
                lastPage = IEventHandle::CreateUnique(ev->Recipient, ev->Sender, final.release(), ev->Flags, ev->Cookie);
                lastPageNodeId = nodeId;
                record.SetStatus(NKikimrProto::OVERRUN);
                record.MutableResolvedKeys()->DeleteSubrange(1, 1);
            }
        } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult && ev->Recipient == agent) {
            firstReadCompleted = true;
        } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvRangeResult && ev->Recipient == edge) {
            rangeReplied = true;
            return false; // the edge actor is not waiting yet; assert the premature completion below
        }
        return true;
    };
    env.Runtime->WrapInActorContext(edge, [&] {
        SendToBSProxy(edge, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvRange>(ids[0].TabletID(),
            ids[reverse ? 1 : 0], ids[reverse ? 0 : 1], false, TInstant::Max(), false));
    });
    for (ui32 i = 0; i < 100 && !firstReadCompleted; ++i) {
        env.Sim(TDuration::MilliSeconds(100));
    }
    UNIT_ASSERT(lastPage);
    UNIT_ASSERT(firstReadCompleted);
    env.Sim(TDuration::MilliSeconds(100)); // process the physical completion and any resulting client reply
    UNIT_ASSERT_C(!rangeReplied, "Range completed before the terminal Resolve page");

    env.Runtime->FilterFunction = {};
    env.Runtime->Send(lastPage.release(), lastPageNodeId);
    auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvRangeResult>(edge, false,
        env.Runtime->GetClock() + TDuration::Seconds(30));
    UNIT_ASSERT(result);
    if (finalError) {
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->ErrorReason, "final resolve page failed");
    } else {
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses.size(), ids.size());
        for (size_t i = 0; i < ids.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[i].Id, ids[reverse ? 1 - i : i]);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[i].Buffer, data);
        }
    }
}

enum class EReadFailure { HeldResolve, HeldRead, PhysicalTimeout, ResolveError };

template<typename TRequest, typename TResult>
void CheckReadFailure(EReadFailure failure) {
    const bool holdResolve = failure == EReadFailure::HeldResolve;
    const bool physicalTimeout = failure == EReadFailure::PhysicalTimeout;
    const bool resolveError = failure == EReadFailure::ResolveError;
    ui32 seed;
    LoadSeed(seed);
    TBlobDepotTestEnvironment tenv(seed);
    auto& env = *tenv.Env;
    const TString data = "read with a deadline";
    const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
    const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
    env.Runtime->WrapInActorContext(edge, [&] {
        SendToBSProxy(edge, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
    });
    UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false)->Get()->Status,
        NKikimrProto::OK);

    auto sendRead = [&](TInstant deadline) {
        env.Runtime->WrapInActorContext(edge, [&] {
            TRequest *request;
            if constexpr (std::is_same_v<TRequest, TEvBlobStorage::TEvGet>) {
                request = new TRequest(id, 0, 0, deadline, NKikimrBlobStorage::FastRead);
            } else if constexpr (std::is_same_v<TRequest, TEvBlobStorage::TEvRange>) {
                request = new TRequest(id.TabletID(), id, id, false, deadline, false);
            } else if constexpr (std::is_same_v<TRequest, TEvBlobStorage::TEvDiscover>) {
                request = new TRequest(id.TabletID(), 0, true, false, deadline, 0, false);
            } else {
                request = new TRequest(id, deadline, NKikimrBlobStorage::FastRead);
            }
            SendToBSProxy(edge, tenv.BlobDepot, request);
        });
    };
    TActorId agent;
    std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> held;
    std::optional<TInstant> physicalDeadline;
    bool timedOut = false;
    bool timeoutInjected = false;
    const TInstant deadline = env.Runtime->GetClock() + TDuration::Seconds(2);
    env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
        if (timedOut) {
            UNIT_ASSERT_C(ev->Recipient != edge || ev->GetTypeRewrite() != TResult::EventType,
                "late dependency response completed the timed-out query again");
            return true;
        }
        bool hold = false;
        if (ev->GetTypeRewrite() == TEvBlobDepot::TEvResolveResult::EventType) {
            auto& record = ev->Get<TEvBlobDepot::TEvResolveResult>()->Record;
            if (record.ResolvedKeysSize() == 1 && record.GetResolvedKeys(0).GetKey() == id.AsBinaryString()) {
                agent = ev->Recipient;
                if (resolveError) {
                    record.SetStatus(NKikimrProto::ERROR);
                    record.SetErrorReason("resolve failed before enumerating keys");
                    record.ClearResolvedKeys();
                } else {
                    hold = holdResolve;
                }
            }
        } else if (agent && ev->Sender == agent && ev->GetTypeRewrite() == TEvBlobStorage::EvGet) {
            physicalDeadline = ev->Get<TEvBlobStorage::TEvGet>()->Deadline;
        } else if (agent && ev->Sender == agent && ev->GetTypeRewrite() == TEvBlobStorage::EvCheckIntegrity) {
            physicalDeadline = ev->Get<TEvBlobStorage::TEvCheckIntegrity>()->Deadline;
        } else if (agent && ev->Recipient == agent &&
                (ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult ||
                    ev->GetTypeRewrite() == TEvBlobStorage::EvCheckIntegrityResult)) {
            if (physicalTimeout) {
                UNIT_ASSERT(ev->GetTypeRewrite() == TEvBlobStorage::EvCheckIntegrityResult);
                auto& msg = *ev->Get<TEvBlobStorage::TEvCheckIntegrityResult>();
                msg.Status = NKikimrProto::TIMEOUT;
                msg.ErrorReason = "physical integrity check timed out";
                timeoutInjected = true;
            } else {
                hold = !holdResolve;
            }
        }
        if (hold) {
            held.emplace_back(nodeId, std::move(ev));
            return false;
        }
        return true;
    };
    sendRead(deadline);
    auto result = env.WaitForEdgeActorEvent<TResult>(edge, false, deadline + TDuration::Seconds(2));
    UNIT_ASSERT_C(result, "read did not finish at its caller's deadline");
    if (resolveError) {
        if constexpr (std::is_same_v<TResult, TEvBlobStorage::TEvGetResult>) {
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, 1);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[0].Status, NKikimrProto::ERROR);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->ErrorReason, "resolve failed before enumerating keys");
        }
    } else {
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::TIMEOUT, result->Get()->ToString());
        UNIT_ASSERT(physicalTimeout ? timeoutInjected : !held.empty());
    }
    if (!holdResolve && !resolveError) {
        UNIT_ASSERT(physicalDeadline);
        UNIT_ASSERT_VALUES_EQUAL(*physicalDeadline, deadline);
    }
    timedOut = true;
    for (auto& [nodeId, ev] : held) {
        env.Runtime->Send(ev.release(), nodeId);
    }
    env.Sim(TDuration::Seconds(1));

    env.Runtime->FilterFunction = {};
    sendRead(TInstant::Max());
    auto retry = env.WaitForEdgeActorEvent<TResult>(edge, false, env.Runtime->GetClock() + TDuration::Seconds(30));
    UNIT_ASSERT(retry);
    UNIT_ASSERT_VALUES_EQUAL_C(retry->Get()->Status, NKikimrProto::OK, retry->Get()->ToString());
    if constexpr (std::is_same_v<TResult, TEvBlobStorage::TEvGetResult>) {
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->Responses[0].Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->Responses[0].Buffer.ConvertToString(), data);
    }
}

} // namespace

Y_UNIT_TEST_SUITE(BlobDepot) {
    Y_UNIT_TEST(HiveStartsWithFakeConfigDispatcher) {
        TEnvironmentSetup env({.NodeCount = 1, .SetupHive = true, .UseFakeConfigDispatcher = true});
        const auto hive = env.Runtime->GetDomainsInfo()->GetHive();
        const auto expectHiveReady = [&] {
            const auto edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId, __FILE__, __LINE__);
            env.Runtime->SendToPipe(hive, edge, NActors::NewEvent<TEvHive::TEvRequestHiveInfo>(), 0,
                TTestActorSystem::GetPipeConfigWithRetries());
            UNIT_ASSERT(env.WaitForEdgeActorEvent<TEvHive::TEvResponseHiveInfo>(edge, true, env.Now() + TDuration::Seconds(10)));
        };

        expectHiveReady();
        env.RebootTablet(hive);
        expectHiveReady();
    }

    Y_UNIT_TEST_TWIN(GetDeadline, holdResolve) {
        CheckReadFailure<TEvBlobStorage::TEvGet, TEvBlobStorage::TEvGetResult>(
            holdResolve ? EReadFailure::HeldResolve : EReadFailure::HeldRead);
    }

    Y_UNIT_TEST_TWIN(RangeDeadline, holdResolve) {
        CheckReadFailure<TEvBlobStorage::TEvRange, TEvBlobStorage::TEvRangeResult>(
            holdResolve ? EReadFailure::HeldResolve : EReadFailure::HeldRead);
    }

    Y_UNIT_TEST_TWIN(DiscoverDeadline, holdResolve) {
        CheckReadFailure<TEvBlobStorage::TEvDiscover, TEvBlobStorage::TEvDiscoverResult>(
            holdResolve ? EReadFailure::HeldResolve : EReadFailure::HeldRead);
    }

    Y_UNIT_TEST_TWIN(CheckIntegrityDeadline, holdResolve) {
        CheckReadFailure<TEvBlobStorage::TEvCheckIntegrity, TEvBlobStorage::TEvCheckIntegrityResult>(
            holdResolve ? EReadFailure::HeldResolve : EReadFailure::HeldRead);
    }

    Y_UNIT_TEST(CheckIntegrityPhysicalTimeoutIsNotSuccess) {
        CheckReadFailure<TEvBlobStorage::TEvCheckIntegrity, TEvBlobStorage::TEvCheckIntegrityResult>(EReadFailure::PhysicalTimeout);
    }

    Y_UNIT_TEST(GetResolveFailureIsNotAbsence) {
        CheckReadFailure<TEvBlobStorage::TEvGet, TEvBlobStorage::TEvGetResult>(EReadFailure::ResolveError);
    }

    Y_UNIT_TEST(CheckIntegrityResolveFailureIsNotAbsence) {
        CheckReadFailure<TEvBlobStorage::TEvCheckIntegrity, TEvBlobStorage::TEvCheckIntegrityResult>(EReadFailure::ResolveError);
    }

    Y_UNIT_TEST(RangeWaitsForFinalResolvePage) {
        CheckRangeWaitsForFinalResolve(false, false);
    }

    Y_UNIT_TEST(ReverseRangeWaitsForFinalResolvePage) {
        CheckRangeWaitsForFinalResolve(true, false);
    }

    Y_UNIT_TEST(RangeReportsFinalResolveError) {
        CheckRangeWaitsForFinalResolve(false, true);
    }

    void TestMaxGenerationBlock(bool dropBarriers) {
        ui32 seed;
        LoadSeed(seed);
        TFeatureFlags featureFlags;
        featureFlags.SetEnableCollectByCompleteDeletionBlock(dropBarriers);
        TBlobDepotTestEnvironment tenv(seed, 1, 8, TBlobStorageGroupType::ErasureMirror3of4, featureFlags);

        auto& env = *tenv.Env;
        const ui32 nodeId = 1;
        const ui32 groupId = tenv.BlobDepot;
        const ui64 tabletId = 100;
        auto sender = env.Runtime->AllocateEdgeActor(nodeId);

        const TString data = tenv.DataGen(100);
        const TLogoBlobID id(tabletId, 1, 1, 0, data.size(), 0);

        auto checkBlob = [&](NKikimrProto::EReplyStatus expected) {
            SendTEvGet(env, sender, groupId, id);
            auto getResult = CaptureTEvGetResult(env, sender, false);
            UNIT_ASSERT_VALUES_EQUAL_C(getResult->Get()->Status, NKikimrProto::OK, getResult->Get()->ToString());
            UNIT_ASSERT_VALUES_EQUAL(getResult->Get()->ResponseSz, 1);
            UNIT_ASSERT_VALUES_EQUAL_C(getResult->Get()->Responses[0].Status, expected, getResult->Get()->ToString());
        };

        auto hardBarrier = [&](ui32 generation, ui32 step, bool ignoreBlock = false,
                NKikimrProto::EReplyStatus expected = NKikimrProto::OK) {
            env.Runtime->WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, groupId, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(tabletId, generation, generation,
                    id.Channel(), true, generation, step, nullptr, nullptr, TInstant::Max(), false,
                    TWriteSource::Unknown, /*hard=*/true, ignoreBlock));
            });
            auto res = CaptureTEvCollectGarbageResult(env, sender, false);
            UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, expected, res->Get()->ToString());
            if (expected == NKikimrProto::ERROR) {
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->ErrorReason, "repeated command with different collect parameters received");
            }
        };

        SendTEvPut(env, sender, groupId, id, data);
        auto putResult = CaptureTEvPutResult(env, sender, false);
        UNIT_ASSERT_VALUES_EQUAL_C(putResult->Get()->Status, NKikimrProto::OK, putResult->Get()->ToString());

        hardBarrier(1, 0);
        checkBlob(NKikimrProto::OK);

        SendTEvBlock(env, sender, groupId, tabletId, Max<ui32>());
        auto blockResult = CaptureTEvBlockResult(env, sender, false);
        UNIT_ASSERT_VALUES_EQUAL_C(blockResult->Get()->Status, NKikimrProto::OK, blockResult->Get()->ToString());

        env.Sim(TDuration::Seconds(1));

        checkBlob(NKikimrProto::NODATA);

        // A retained barrier rejects the same command number with a different collect step.
        const auto retryStatus = dropBarriers ? NKikimrProto::OK : NKikimrProto::ERROR;
        hardBarrier(1, 1, /*ignoreBlock=*/true, retryStatus);

        // Hive can retry the final barrier after the block has collected the data.
        const ui32 max = Max<ui32>();
        hardBarrier(max, max);
        hardBarrier(max, max);

        const auto depotTablet = TryGetBlobDepotTabletId(env, groupId);
        UNIT_ASSERT(depotTablet);
        RebootBlobDepotTablet(env, *depotTablet);
        checkBlob(NKikimrProto::NODATA);

        hardBarrier(max, max - 1, /*ignoreBlock=*/true, retryStatus);
    }

    Y_UNIT_TEST(BasicPutAndGet) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        TestBasicPutAndGet(tenv, 1, tenv.RegularGroups[0]);
        TestBasicPutAndGet(tenv, 11, tenv.BlobDepot);
    }

    Y_UNIT_TEST(TestBlockedEvGetRequest) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        constexpr ui32 tabletId = 10;
        constexpr ui32 cookie = 1;
        constexpr ui32 tabletGeneration = 3;

        TBlobInfo blob(tenv.DataGen(100), tabletId, cookie, tabletGeneration);

        auto& env = *tenv.Env;
        constexpr ui32 nodeId = 1;
        auto groupId = tenv.BlobDepot;

        TBSState state;
        state[tabletId];

        // write blob to blob depot
        VerifiedPut(env, nodeId, groupId, blob, state);

        // block all tablet generations <= tabletGeneration
        VerifiedBlock(env, nodeId, groupId, tabletId, tabletGeneration, state);

        // do TEvGet with Reader* params
        auto mustRestoreFirst = false;
        auto isIndexOnly = false;

        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(
            blob.Id,
            0,
            blob.Id.BlobSize(),
            TInstant::Max(),
            NKikimrBlobStorage::EGetHandleClass::FastRead,
            mustRestoreFirst,
            isIndexOnly);
        ev->ReaderTabletData = {tabletId, tabletGeneration};

        auto sender = tenv.Env->Runtime->AllocateEdgeActor(nodeId);
        env.Runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(sender, groupId, ev.release(), cookie);
        });

        auto res = CaptureTEvGetResult(env, sender, true, true);

        // check that TEvGet returns BLOCKED
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::BLOCKED);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Responses[0].Status, NKikimrProto::BLOCKED);
    }

    Y_UNIT_TEST(BasicRange) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        TestBasicRange(tenv, 1, tenv.RegularGroups[0]);
        TestBasicRange(tenv, 100, tenv.BlobDepot);
    }

    Y_UNIT_TEST(BasicDiscover) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        TestBasicDiscover(tenv, 1000, tenv.RegularGroups[0]);
        TestBasicDiscover(tenv, 100, tenv.BlobDepot);
    }

    Y_UNIT_TEST(BasicBlock) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        TestBasicBlock(tenv, 15, tenv.RegularGroups[0]);
        TestBasicBlock(tenv, 100, tenv.BlobDepot);
    }

    Y_UNIT_TEST(BlockCacheInvalidatedOnUpdateAndReboot) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);
        auto& env = *tenv.Env;
        constexpr ui64 tabletId = 100;
        auto blockAndRead = [&](ui32 issuerNode, ui32 generation) {
            const auto issuer = env.Runtime->AllocateEdgeActor(issuerNode);
            SendTEvBlock(env, issuer, tenv.BlobDepot, tabletId, generation);
            const auto block = CaptureTEvBlockResult(env, issuer);
            UNIT_ASSERT_VALUES_EQUAL(block->Get()->Status, NKikimrProto::OK);

            const auto reader = env.Runtime->AllocateEdgeActor(1);
            env.Runtime->WrapInActorContext(reader, [&] {
                SendToBSProxy(reader, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvGetBlock>(tabletId, TInstant::Max()));
            });
            const auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetBlockResult>(reader);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->BlockedGeneration, generation);
        };

        blockAndRead(1, 1);
        // A successful BLOCK on node 1 granted a lease even though it never queried the tablet.
        blockAndRead(2, 2);
        const auto depot = TryGetBlobDepotTabletId(env, tenv.BlobDepot);
        UNIT_ASSERT(depot);
        RebootBlobDepotTablet(env, *depot);
        // The new depot generation cannot notify node 1 about its QueryBlocks lease from before the reboot.
        blockAndRead(2, 3);
    }

    Y_UNIT_TEST(StorageInfoVersion) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        auto& env = *tenv.Env;
        const TActorId sender = env.Runtime->AllocateEdgeActor(1);
        const ui64 tabletId = 100;
        const ui64 issuerGuid = 1;

        auto block = [&](ui32 generation, ui32 version) {
            env.Runtime->WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvBlock>(tabletId, generation,
                    TInstant::Max(), issuerGuid, TWriteSource::Unknown, version));
            });
            return CaptureTEvBlockResult(env, sender, false);
        };

        auto result = block(10, 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(20, 0);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(result->Get()->IsTabletStorageInfoVersionObsolete);

        result = block(11, 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(10, 2);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(!result->Get()->IsTabletStorageInfoVersionObsolete);

        // The rejected version bump must not mutate either value.
        result = block(12, 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(13, 2);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        env.Runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(sender, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvBlock>(~tabletId, 4, TInstant::Max(),
                TWriteSource::SyncerMergeBlock));
        });
        result = CaptureTEvBlockResult(env, sender, false);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        const std::optional<ui64> blobDepotTabletId = TryGetBlobDepotTabletId(env, tenv.BlobDepot);
        UNIT_ASSERT(blobDepotTabletId);
        RebootBlobDepotTablet(env, *blobDepotTabletId);

        result = block(14, 3);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(result->Get()->IsTabletStorageInfoVersionObsolete);

        env.Runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(sender, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvBlock>(tabletId, 16,
                TInstant::Max(), issuerGuid));
        });
        result = CaptureTEvBlockResult(env, sender, false);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(17, 3);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(result->Get()->IsTabletStorageInfoVersionObsolete);
    }

    Y_UNIT_TEST(BasicCollectGarbage) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        TestBasicCollectGarbage(tenv, 15, tenv.RegularGroups[0]);
        TestBasicCollectGarbage(tenv, 100, tenv.BlobDepot);
    }

    Y_UNIT_TEST(CollectGarbageAfterMaxGenerationBlock) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        auto& env = *tenv.Env;
        const ui32 nodeId = 1;
        const ui32 groupId = tenv.BlobDepot;
        const ui64 tabletId = 100;
        const ui32 channel = 0;
        auto sender = env.Runtime->AllocateEdgeActor(nodeId);

        SendTEvBlock(env, sender, groupId, tabletId, Max<ui32>());
        auto blockResult = CaptureTEvBlockResult(env, sender, false);
        UNIT_ASSERT_VALUES_EQUAL(blockResult->Get()->Status, NKikimrProto::OK);

        SendTEvCollectGarbage(env, sender, groupId, tabletId, Max<ui32>(), Max<ui32>(), channel,
            true, Max<ui32>(), Max<ui32>(), nullptr, nullptr, false, true);
        auto collectResult = CaptureTEvCollectGarbageResult(env, sender);
        UNIT_ASSERT_VALUES_EQUAL_C(collectResult->Get()->Status, NKikimrProto::OK, collectResult->Get()->ToString());
    }

    Y_UNIT_TEST(MaxGenerationBlockCollectsBlobs) {
        TestMaxGenerationBlock(true);
    }

    Y_UNIT_TEST(MaxGenerationBlockRetainsHardBarrierWhenDisabled) {
        TestMaxGenerationBlock(false);
    }

    Y_UNIT_TEST(TrashBatchReloadAfterRestartWithTinyLimit) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        auto& env = *tenv.Env;
        const ui32 nodeId = 1;
        const ui32 groupId = tenv.BlobDepot;

        std::vector<TBlobInfo> blobs;
        constexpr ui64 tabletId = 100;
        const ui64 tablet2 = tabletId + 1;
        TBSState state;
        state[tabletId];
        state[tablet2];

        for (ui32 i = 0; i < 10; ++i) {
            blobs.push_back(TBlobInfo(tenv.DataGen(100), tabletId, 1, 1, i + 1, 0));
        }
        for (ui32 i = 10; i < 20; ++i) {
            blobs.push_back(TBlobInfo(tenv.DataGen(100), tabletId, 1, 1, i + 1, (i % 2)));
        }
        for (ui32 i = 0; i < 10; ++i) {
            blobs.push_back(TBlobInfo(tenv.DataGen(100), tabletId, 1, 2, i + 1, 0));
        }
        for (ui32 i = 0; i < 10; ++i) {
            blobs.push_back(TBlobInfo(tenv.DataGen(100), tabletId, 1, 3 + i, 1, 0));
        }
        for (ui32 i = 0; i < 5; ++i) {
            blobs.push_back(TBlobInfo(tenv.DataGen(100), tablet2, 1, 1, 1 + i, 0));
        }
        for (ui32 i = 0; i < 5; ++i) {
            blobs.push_back(TBlobInfo(tenv.DataGen(100), tablet2, 1, 2 + i, 1, 0));
        }

        for (auto& blob : blobs) {
            VerifiedPut(env, nodeId, groupId, blob, state);
        }

        ui32 gen = 2;
        ui32 perGenCtr = 1;

        VerifiedCollectGarbage(env, nodeId, groupId, tabletId, gen, perGenCtr++, 0, true, 1, 2, nullptr, nullptr, false,
            false, blobs, state);

        SetAllNodesBlobDepotMaxLoadedTrashRecords(env, 1);

        const auto blobDepotTabletId = TryGetBlobDepotTabletId(env, groupId);
        UNIT_ASSERT_C(blobDepotTabletId.has_value(), "blob depot virtual group must report BlobDepotId in base config");

        RebootBlobDepotTablet(env, *blobDepotTabletId);

        VerifiedGet(env, nodeId, groupId, blobs[1], false, false, std::nullopt, state);
        VerifiedGet(env, nodeId, groupId, blobs[2], false, false, std::nullopt, state);

        VerifiedGet(env, nodeId, groupId, blobs[20], false, false, std::nullopt, state);
        VerifiedGet(env, nodeId, groupId, blobs[30], false, false, std::nullopt, state);
        VerifiedGet(env, nodeId, groupId, blobs[31], false, false, std::nullopt, state);
        VerifiedGet(env, nodeId, groupId, blobs[40], false, false, std::nullopt, state);

        VerifiedCollectGarbage(env, nodeId, groupId, tabletId, gen, perGenCtr++, 0, true, 1, 1, nullptr, nullptr, false, false, blobs, state);

        {
            TBlobInfo blob(tenv.DataGen(100), tabletId, 99, 1, 1, 0);
            VerifiedPut(env, nodeId, groupId, blob, state);
            blobs.push_back(blob);
        }

        VerifiedCollectGarbage(env, nodeId, groupId, tabletId, gen, perGenCtr++, 0, true, 1, 3, nullptr, nullptr, false, true, blobs, state);

        {
            TBlobInfo blob(tenv.DataGen(100), tabletId, 99, 1, 3, 0);
            VerifiedPut(env, nodeId, groupId, blob, state);
            blobs.push_back(blob);
        }
        VerifiedRange(env, nodeId, groupId, tabletId, blobs[1].Id, blobs[1].Id, false, false, blobs, state);

        VerifiedGet(env, nodeId, groupId, blobs[1], false, false, std::nullopt, state);
        VerifiedGet(env, nodeId, groupId, blobs[2], false, false, std::nullopt, state);
        VerifiedGet(env, nodeId, groupId, blobs[3], false, false, std::nullopt, state);

        VerifiedGet(env, nodeId, groupId, blobs[20], false, false, std::nullopt, state);
        VerifiedGet(env, nodeId, groupId, blobs[30], false, false, std::nullopt, state);
        VerifiedGet(env, nodeId, groupId, blobs[31], false, false, std::nullopt, state);
        VerifiedGet(env, nodeId, groupId, blobs[40], false, false, std::nullopt, state);

        VerifiedCollectGarbage(env, nodeId, groupId, tabletId, gen, perGenCtr++, 0, true, 1, 1, nullptr, nullptr, false, true, blobs, state);
    }

    Y_UNIT_TEST(VerifiedRandom) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        // TestVerifiedRandom(tenv, 8, 15, tenv.RegularGroups[0], 1000);
        TestVerifiedRandom(tenv, 8, 100, tenv.BlobDepot, 1000);
    }

    Y_UNIT_TEST(LoadPutAndRead) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        // TestLoadPutAndGet(tenv, 100, tenv.BlobDepot, 1 << 10, 1 << 15, 500);
        TestLoadPutAndGet(tenv, 100, tenv.BlobDepot, 100, 1 << 10, 500);
    }

    Y_UNIT_TEST(DecommitPutAndRead) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        TestLoadPutAndGet(tenv, 15, tenv.RegularGroups[0], 100, 1 << 10, 500, true, 10, { 5, 1, 5, 1, 1, 0 });
        // no blob depot restarts performed
    }

    Y_UNIT_TEST(DecommitVerifiedRandom) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);

        TestVerifiedRandom(tenv, 8, 15, tenv.RegularGroups[0], 1000, 500, 10, { 10, 10, 3, 3, 2, 1, 1, 3, 3, 0 });
        // no blob depot restarts performed
    }

    Y_UNIT_TEST(CheckIntegrity) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed, 1, 8, TBlobStorageGroupType::Erasure4Plus2Block);

        TestBasicCheckIntegrity(tenv, 1, tenv.RegularGroups[0]);
        TestBasicCheckIntegrity(tenv, 1, tenv.BlobDepot);
    }

    // The agent does not forward the write, it re-originates it under a blob id of its own, so
    // every field the underlying group needs has to be copied across by hand. Without that a system
    // tablet writing through a virtual group reaches the disks as user data.
    Y_UNIT_TEST(DataKindSurvivesTheAgent) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);
        auto& env = *tenv.Env;

        ui64 tabletId = 100500;
        for (const auto dataKind : {NKikimrBlobStorage::TDataKind::USER, NKikimrBlobStorage::TDataKind::SYSTEM}) {
            const TString data = TStringBuilder() << "data_" << static_cast<int>(dataKind);

            // Both the original write into the virtual group and the one the agent relays into a
            // real group carry this exact buffer, so matching on it picks up both hops.
            std::vector<NKikimrBlobStorage::TDataKind::E> seen;
            env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvPut) {
                    auto *put = ev->Get<TEvBlobStorage::TEvPut>();
                    if (put->Buffer.ConvertToString() == data) {
                        seen.push_back(put->DataKind);
                    }
                }
                return true;
            };

            const TLogoBlobID id(tabletId++, 1, 1, 0, data.size(), 0);
            const TActorId sender = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                    .BlobId = id,
                    .Buffer = TRope(data),
                    .Deadline = TInstant::Max(),
                    .DataKind = dataKind,
                }));
            });
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);

            env.Runtime->FilterFunction = nullptr;

            UNIT_ASSERT_C(seen.size() >= 2, "the agent did not relay the write, nothing was proven");
            for (const auto kind : seen) {
                UNIT_ASSERT_EQUAL(kind, dataKind);
            }
        }
    }

    // A read that asks for MustRestoreFirst turns into a resolve, and in decommission mode the
    // tablet answers it by copying the blob into its own storage. The kind of the read is the only
    // thing that can tell that copy whether it is allowed to happen in a group short of space, so
    // it has to travel with the resolve.
    Y_UNIT_TEST(DataKindReachesTheResolve) {
        ui32 seed;
        LoadSeed(seed);
        TBlobDepotTestEnvironment tenv(seed);
        auto& env = *tenv.Env;

        ui64 tabletId = 100600;
        for (const auto dataKind : {NKikimrBlobStorage::TDataKind::USER, NKikimrBlobStorage::TDataKind::SYSTEM}) {
            const TString data = "hello";
            const TLogoBlobID id(tabletId, 1, 1, 0, data.size(), 0);
            const TActorId sender = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
            });
            auto putRes = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false);
            UNIT_ASSERT_VALUES_EQUAL(putRes->Get()->Status, NKikimrProto::OK);

            // A range resolve names the tablet it scans, which keeps unrelated resolves -- the agent
            // issues them for its own housekeeping too -- out of the measurement.
            std::vector<NKikimrBlobStorage::TDataKind::E> seen;
            env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobDepot::EvResolve) {
                    const auto& record = ev->Get<TEvBlobDepot::TEvResolve>()->Record;
                    for (const auto& item : record.GetItems()) {
                        if (item.GetTabletId() == tabletId) {
                            seen.push_back(record.GetDataKind());
                        }
                    }
                }
                return true;
            };

            const TLogoBlobID from(tabletId, 0, 0, 0, 0, 0);
            const TLogoBlobID to(tabletId, Max<ui32>(), Max<ui32>(), TLogoBlobID::MaxChannel,
                TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie);
            env.Runtime->WrapInActorContext(sender, [&] {
                auto range = NActors::MakeEventUnique<TEvBlobStorage::TEvRange>(tabletId, from, to,
                    true /*mustRestoreFirst*/, TInstant::Max(), false /*isIndexOnly*/);
                range->DataKind = dataKind;
                SendToBSProxy(sender, tenv.BlobDepot, range.release());
            });
            auto rangeRes = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvRangeResult>(sender, false);
            UNIT_ASSERT_VALUES_EQUAL(rangeRes->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(rangeRes->Get()->Responses.size(), 1);

            env.Runtime->FilterFunction = nullptr;

            UNIT_ASSERT_C(!seen.empty(), "the read did not resolve anything, so it proves nothing");
            for (const auto kind : seen) {
                UNIT_ASSERT_EQUAL(kind, dataKind);
            }

            ++tabletId;
        }
    }

    Y_UNIT_TEST(RecommissionAfterTabletRestart) {
        TRecommissionFixture f;
        f.Decommit();
        f.WriteThroughDepot();
        const auto restarted = f.Env.Runtime->GetClock();
        RebootBlobDepotTablet(f.Env, f.Describe().GetVirtualGroupInfo().GetBlobDepotId());
        // The tablet lost its list of lease holders. Count the unknown lease from restart, even
        // when the controller asks for preparation later.
        f.Env.Sim(TDuration::Seconds(25));
        f.Recommission();
        f.Env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT(!f.Describe().VSlotIdSize());
        f.WaitFor([](const auto& group) { return group.VSlotIdSize(); });
        UNIT_ASSERT(f.Env.Runtime->GetClock() < restarted + TDuration::Seconds(75));
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        f.CheckReads();
    }

    Y_UNIT_TEST(RecommissionLostForwardReply) {
        bool hold = true;
        ui32 replies = 0;
        TRecommissionFixture f;
        f.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerGroupDecommittedResponse) {
                ++replies;
                if (hold) {
                    ev->Get<TEvBlobStorage::TEvControllerGroupDecommittedResponse>()->Record.SetStatus(NKikimrProto::ERROR);
                }
            }
            return true;
        };
        f.Decommit();
        f.WaitFor([&](const auto&) { return replies != 0; });
        f.WriteThroughDepot();
        f.Recommission();
        f.Env.Sim(TDuration::Seconds(5));
        UNIT_ASSERT(!f.Describe().VSlotIdSize());
        const auto failed = replies;
        hold = false;
        f.WaitFor([&](const auto&) { return replies > failed; });
        f.Env.Runtime->FilterFunction = {};
        f.WaitFor([](const auto& group) {
            return group.GetVirtualGroupInfo().GetDecommitStatus() == TRecommissionFixture::D::RECOMMISSIONING &&
                group.VSlotIdSize();
        });
        // Unlike a legacy interrupted decommission, this restore has a generation-bound destination.
        // The bridge preflight must allow it to finish or be cancelled.
        {
            auto& env = f.Env;
            const TActorId sender = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId, __FILE__, __LINE__);
            auto request = std::make_unique<TEvBlobStorage::TEvControllerDistconfRequest>();
            request->Record.SetOperation(NKikimrBlobStorage::TEvControllerDistconfRequest::ValidateBridgeConversion);
            env.Runtime->SendToPipe(env.TabletId, sender, request.release(), 0,
                TTestActorSystem::GetPipeConfigWithRetries());
            const auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerDistconfResponse>(sender);
            const auto& record = response->Get()->Record;
            UNIT_ASSERT_C(record.GetStatus() == NKikimrBlobStorage::TEvControllerDistconfResponse::OK, record.DebugString());
        }
        const auto generation = f.Describe().GetGroupGeneration();
        f.Recommission();
        UNIT_ASSERT_VALUES_EQUAL(f.Describe().GetGroupGeneration(), generation);
        f.Recommission(true);
        f.WaitFor([](const auto& group) {
            return group.GetVirtualGroupInfo().GetDecommitStatus() == TRecommissionFixture::D::DONE && !group.VSlotIdSize();
        });
        f.Env.Sim(TDuration::Seconds(10));
        f.CheckReads();
    }

    Y_UNIT_TEST(RecommissionRoundTrip) {
        bool sealed = false;
        ui32 cleanupNode = 0;
        std::unique_ptr<IEventHandle> cleanup;
        TRecommissionFixture f;
        f.Decommit();
        f.WriteThroughDepot();
        const ui64 depot = f.Describe().GetVirtualGroupInfo().GetBlobDepotId();
        f.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfigResult) {
                const auto& record = ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record;
                if (record.GetTabletId() == depot && record.HasRecommissionedGeneration()) {
                    sealed = true;
                    return false;
                }
            }
            return true;
        };
        f.Recommission();
        f.WaitFor([&](const auto&) { return sealed; });
        UNIT_ASSERT_VALUES_EQUAL(f.Describe().GetVirtualGroupInfo().GetBlobDepotId(), depot);
        f.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvHive::EvGetTabletStorageInfoResult &&
                    ev->Get<TEvHive::TEvGetTabletStorageInfoResult>()->Record.GetTabletID() == depot) {
                cleanupNode = node;
                cleanup = std::move(ev);
                return false;
            }
            return true;
        };
        RebootBlobDepotTablet(f.Env, depot);
        f.WaitFor([&](const auto&) { return !!cleanup; });
        f.Env.Runtime->FilterFunction = {};
        const auto group = f.Describe();
        UNIT_ASSERT(group.GetVirtualGroupInfo().GetState() == NKikimrBlobStorage::EVirtualGroupState::DELETING);
        UNIT_ASSERT(!group.GetVirtualGroupInfo().GetBlobDepotId());
        f.CheckReads();
        f.Env.Runtime->Send(cleanup.release(), cleanupNode);
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        f.CheckReads();
        const auto edge = f.Env.Runtime->AllocateEdgeActor(1);
        f.Env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, f.Group, NActors::NewEvent<TEvBlobStorage::TEvGetBlock>(f.Tablet, TInstant::Max()));
        });
        auto result = f.Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetBlockResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->BlockedGeneration, 1);
        f.Blobs.emplace_back(f.Test.DataGen(4096), f.Tablet, 3, 3);
        VerifiedPut(f.Env, 1, f.Group, f.Blobs.back(), f.State);
        f.Env.RestartNode(f.Env.Settings.ControllerNodeId);
        f.Env.Sim(TDuration::Seconds(30));
        f.CheckReads();
    }

    void CheckRecommissionConcurrentChanges(bool restart) {
        std::unique_ptr<IEventHandle> copied;
        ui32 copiedNode = 0;
        TRecommissionFixture f;
        f.Decommit();
        f.WriteThroughDepot();
        const auto depot = f.Describe().GetVirtualGroupInfo().GetBlobDepotId();

        // The destination has the Keep, but the worker has not acknowledged the batch.
        f.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvPutResult) {
                const auto& result = *ev->Get<TEvBlobStorage::TEvPutResult>();
                if (result.Id == f.Blobs.front().Id && result.Status == NKikimrProto::OK) {
                    copied = std::move(ev);
                    copiedNode = node;
                    return false;
                }
            }
            return true;
        };
        f.Recommission();
        f.WaitFor([&](const auto&) { return !!copied; });
        f.Env.Runtime->FilterFunction = {};

        TBlobInfo earlier(f.Test.DataGen(128), f.Tablet - 1, 1);
        f.State[f.Tablet - 1];
        VerifiedPut(f.Env, 2, f.Group, earlier, f.State);
        UNIT_ASSERT(earlier.Status == TBlobInfo::WRITTEN);
        VerifiedCollectGarbage(f.Env, 1, f.Group, f.Tablet, 3, 1, 0, true, 1, 1,
            nullptr, new TVector<TLogoBlobID>{f.Blobs.front().Id}, false, false, f.Blobs, f.State);
        UNIT_ASSERT(f.Blobs.front().Status == TBlobInfo::COLLECTED);
        VerifiedBlock(f.Env, 1, f.Group, f.Tablet, 2, f.State);
        UNIT_ASSERT_VALUES_EQUAL(f.State[f.Tablet].BlockedGen, 2);
        if (restart) {
            RebootBlobDepotTablet(f.Env, depot);
        } else {
            f.Env.Runtime->Send(copied.release(), copiedNode);
        }
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        f.CheckReads();

        const auto edge = f.Env.Runtime->AllocateEdgeActor(1);
        SendTEvGet(f.Env, edge, f.Group, earlier.Id);
        auto inserted = CaptureTEvGetResult(f.Env, edge, false);
        UNIT_ASSERT_VALUES_EQUAL(inserted->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(inserted->Get()->Responses[0].Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(inserted->Get()->Responses[0].Buffer.ConvertToString(), earlier.Data);
        SendTEvGet(f.Env, edge, f.Group, f.Blobs.front().Id, false, true);
        auto result = CaptureTEvGetResult(f.Env, edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        const auto& item = result->Get()->Responses[0];
        UNIT_ASSERT(item.Status == NKikimrProto::NODATA || (item.Status == NKikimrProto::OK && item.DoNotKeep));
    }

    Y_UNIT_TEST(RecommissionConcurrentChanges) {
        CheckRecommissionConcurrentChanges(false);
    }

    Y_UNIT_TEST(RecommissionConcurrentChangesAfterRestart) {
        CheckRecommissionConcurrentChanges(true);
    }

    Y_UNIT_TEST_TWIN(RecommissionBusyGroup, insertBeforeEnd) {
        std::unique_ptr<IEventHandle> held;
        ui32 heldNode = 0;
        bool closing = false;
        ui32 step = 1;
        TRecommissionFixture f;
        f.Decommit();
        if (insertBeforeEnd) {
            // Leave an idle key beyond the first batch. New writes sort before it.
            for (ui32 i = 2; i <= 65; ++i) {
                auto& blob = f.Blobs.emplace_back(f.Test.DataGen(128), f.Tablet, i, 1, i == 65 ? 100 : 1);
                VerifiedPut(f.Env, 2, f.Group, blob, f.State);
            }
        }
        f.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfigResult) {
                if (ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record.GetRecommissionSealToken()) {
                    closing = true;
                }
            } else if (!closing && !held && ev->GetTypeRewrite() == TEvBlobStorage::EvPut) {
                const auto& put = *ev->Get<TEvBlobStorage::TEvPut>();
                if (put.WriteSource == TWriteSource::BlobDepotRestore && put.Id.TabletID() == f.Tablet &&
                        put.Id.Step() == step) {
                    held = std::move(ev);
                    heldNode = node;
                    return false;
                }
            }
            return true;
        };
        f.Recommission();
        for (;;) {
            f.WaitFor([&](const auto&) { return closing || held; });
            if (closing) {
                break;
            }
            UNIT_ASSERT_C(step <= 8, "busy group never reached the final pass");
            // Insert more than a batch ahead of the current cursor.
            ++step;
            for (ui32 i = 0; i < 65; ++i) {
                auto& blob = f.Blobs.emplace_back(f.Test.DataGen(128), f.Tablet, i, 1, step);
                VerifiedPut(f.Env, 2, f.Group, blob, f.State);
                UNIT_ASSERT(blob.Status == TBlobInfo::WRITTEN);
            }
            f.Env.Runtime->Send(held.release(), heldNode);
        }
        f.Env.Runtime->FilterFunction = {};
        UNIT_ASSERT(step > 2);
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        f.CheckReads();
    }

    Y_UNIT_TEST(RecommissionTwoCycles) {
        bool stale = false;
        bool rejected = false;
        TRecommissionFixture f;
        f.Decommit();
        const auto firstDepot = f.Describe().GetVirtualGroupInfo().GetBlobDepotId();
        f.Blobs.emplace_back(f.Test.DataGen(1 << 20), f.Tablet, 2, 2);
        VerifiedPut(f.Env, 1, f.Group, f.Blobs.back(), f.State);
        auto block = [&](ui64 tablet, ui32 generation, ui32 version) {
            const auto edge = f.Env.Runtime->AllocateEdgeActor(1);
            f.Env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, f.Group, NActors::NewEvent<TEvBlobStorage::TEvBlock>(tablet, generation,
                    TInstant::Max(), TWriteSource::Unknown, version));
            });
            return CaptureTEvBlockResult(f.Env, edge);
        };
        UNIT_ASSERT_VALUES_EQUAL(block(f.Tablet + 1, 10, 5)->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(block(f.Tablet + 2, Max<ui32>(), 5)->Get()->Status, NKikimrProto::OK);
        for (ui32 pass = 0; pass < 2; ++pass) {
            if (pass) {
                f.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                    if (!stale && ev->GetTypeRewrite() == TEvBlobStorage::EvControllerGroupDecommittedNotify) {
                        auto& record = ev->Get<TEvBlobStorage::TEvControllerGroupDecommittedNotify>()->Record;
                        UNIT_ASSERT_UNEQUAL(record.GetBlobDepotId(), firstDepot);
                        record.SetBlobDepotId(firstDepot);
                        stale = true;
                    } else if (stale && ev->GetTypeRewrite() == TEvBlobStorage::EvControllerGroupDecommittedResponse) {
                        rejected |= ev->Get<TEvBlobStorage::TEvControllerGroupDecommittedResponse>()->Record.GetStatus()
                            == NKikimrProto::ERROR;
                    }
                    return true;
                };
                DecommitGroup(f.Test, f.Group, false);
                f.WaitFor([](const auto& group) {
                    return group.GetVirtualGroupInfo().GetDecommitStatus() == TRecommissionFixture::D::DONE;
                });
                f.Env.Runtime->FilterFunction = {};
                UNIT_ASSERT(stale && rejected);
            }
            f.Recommission();
            f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
            f.CheckReads();
            const auto obsolete = block(f.Tablet + 1, 11, 4);
            UNIT_ASSERT_VALUES_EQUAL(obsolete->Get()->Status, NKikimrProto::ERROR);
            UNIT_ASSERT(obsolete->Get()->IsTabletStorageInfoVersionObsolete);
            UNIT_ASSERT_VALUES_EQUAL(block(f.Tablet + 2, 11, 5)->Get()->Status, NKikimrProto::ALREADY);
        }
    }

    Y_UNIT_TEST(RecommissionEncryptedGroup) {
        TRecommissionFixture f(true);
        f.Decommit();
        f.WriteThroughDepot();
        f.Recommission();
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        f.CheckReads();
        VerifiedRange(f.Env, 2, f.Group, f.Tablet, f.Blobs.front().Id, f.Blobs.back().Id, true, false, f.Blobs, f.State);
        VerifiedDiscover(f.Env, 2, f.Group, f.Tablet, 1, true, true, 0, false, f.Blobs, f.State);
        VerifiedCheckIntegrity(f.Env, 2, f.Group, f.Blobs.front(), f.State);
    }

    Y_UNIT_TEST(RecommissionWaitsForCleanDisks) {
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> slays;
        TRecommissionFixture f;
        f.Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NPDisk::TEvSlayResult::EventType &&
                    ev->Get<NPDisk::TEvSlayResult>()->VDiskId.GroupID.GetRawId() == f.Group) {
                slays.emplace_back(node, std::move(ev));
                return false;
            }
            return true;
        };
        f.Decommit();
        f.WaitFor([&](const auto&) { return !slays.empty(); });
        f.Recommission();
        f.WaitFor([](const auto& group) {
            const auto& info = group.GetVirtualGroupInfo();
            return info.GetRecommissionPhase() == "decommitted" && !info.GetErrorReason().empty();
        });
        UNIT_ASSERT(!f.Describe().VSlotIdSize());
        f.CheckReads();
        f.Env.Runtime->FilterFunction = {};
        for (auto& [node, ev] : slays) {
            f.Env.Runtime->Send(ev.release(), node);
        }
        f.Env.Sim(TDuration::Seconds(10));
        f.Recommission();
        f.WaitFor([](const auto& group) { return !group.HasVirtualGroupInfo() && group.VSlotIdSize(); });
        f.CheckReads();
    }

    Y_UNIT_TEST(DecommitTxTypeCounters) {
        TActorId assimilator; // read by the filter below, so it must outlive tenv
        TBlobDepotTestEnvironment tenv;
        auto& env = *tenv.Env;
        const ui32 groupId = tenv.RegularGroups[0];

        constexpr ui64 tabletId = 100500;
        TBSState state;
        state[tabletId];
        TBlobInfo blob(tenv.DataGen(100), tabletId, 1);
        VerifiedPut(env, 1, groupId, blob, state);

        // the assimilator never gets its copy reads back, so decommit stays at BlobsFinished: agents are served and each
        // resolve runs TTxPrepare
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilate) {
                assimilator = ev->Sender;
            }
            return ev->GetTypeRewrite() != TEvBlobStorage::EvGetResult || ev->GetRecipientRewrite() != assimilator;
        };
        SetupSchemeCacheStub(env, {DecommitBlobDepotPool});
        DecommitGroup(tenv, groupId);

        std::optional<ui64> blobDepotTabletId;
        for (ui32 i = 0; i < 60 && !(blobDepotTabletId = TryGetBlobDepotTabletId(env, groupId)); ++i) {
            env.Sim(TDuration::Seconds(1));
        }
        UNIT_ASSERT(blobDepotTabletId);

        ui64 prepared = 0;
        for (ui32 i = 0; i < 60 && !prepared; ++i) {
            const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
            SendTEvGet(env, edge, groupId, blob.Id);
            if (!env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, true, env.Runtime->GetClock() + TDuration::Seconds(1))) {
                env.Runtime->DestroyActor(edge); // a late reply must not reach an edge actor that is not waiting
            }
            prepared = GetTxCompleted(env, *blobDepotTabletId, "BlobDepot/TTxPrepare");
        }
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_C(prepared, "no TTxPrepare counted for the decommitting group");
        UNIT_ASSERT(GetTxCompleted(env, *blobDepotTabletId, "BlobDepot/TTxDataLoad"));
    }

    // the agent of the virtual group with no physical group behind it has nothing to assimilate; it answers with error
    // rather than forwarding the request nowhere
    Y_UNIT_TEST(AssimilateWithoutPhysicalGroup) {
        TBlobDepotTestEnvironment tenv;
        auto& env = *tenv.Env;
        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        const TString data = "written through the virtual group";
        const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
        });
        UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false)->Get()->Status,
            NKikimrProto::OK);

        std::optional<NKikimrProto::EReplyStatus> status;
        bool undelivered = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() != edge) {
                return true;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilateResult) {
                status = ev->Get<TEvBlobStorage::TEvAssimilateResult>()->Status;
            } else if (ev->GetTypeRewrite() == TEvents::TSystem::Undelivered) {
                undelivered = true;
            }
            return false;
        };
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvAssimilate>(std::nullopt, std::nullopt, std::nullopt,
                true, false));
        });
        env.Sim(TDuration::Minutes(1));
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT(!undelivered);
        UNIT_ASSERT(status);
        UNIT_ASSERT_VALUES_EQUAL(*status, NKikimrProto::ERROR);
    }

    // the put waits for BlobSeqId allocation when the BlobDepot tablet goes away; the allocation is lost along with the
    // connection, so the put ends with error, as the other queries waiting for the tablet do, instead of waiting for
    // the agent to reconnect
    Y_UNIT_TEST(PutWaitingForIdEndsOnDisconnect) {
        TBlobDepotTestEnvironment tenv;
        auto& env = *tenv.Env;
        const std::optional<ui64> tabletId = TryGetBlobDepotTabletId(env, tenv.BlobDepot);
        UNIT_ASSERT(tabletId);

        bool dropAllocations = true;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            return !dropAllocations || ev->GetTypeRewrite() != TEvBlobDepot::EvAllocateIdsResult;
        };

        // write until the agent runs out of BlobSeqIds
        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        const TString data = "data";
        auto put = [&](ui32 step) {
            env.Runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, tenv.BlobDepot, NActors::NewEvent<TEvBlobStorage::TEvPut>(TLogoBlobID(100500, 1, step, 0,
                    data.size(), 0), data, TInstant::Max()));
            });
        };
        auto waitPut = [&](TDuration timeout) {
            const TInstant deadline = env.Runtime->GetClock() + timeout;
            return env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false, deadline);
        };
        ui32 step = 1;
        for (;; ++step) {
            UNIT_ASSERT_C(step <= 10000, "agent does not run out of BlobSeqIds");
            put(step);
            if (auto res = waitPut(TDuration::Seconds(10))) {
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            } else {
                break; // this put waits for allocation
            }
        }
        Cerr << "*** put of step " << step << " waits for BlobSeqId" << Endl;

        env.Runtime->WrapInActorContext(edge, [&] {
            TActivationContext::Register(CreateTabletKiller(*tabletId));
        });
        auto res = waitPut(TDuration::Minutes(1));
        UNIT_ASSERT_C(res, "put waiting for BlobSeqId got no answer after the tablet disconnected");
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::ERROR, res->Get()->ToString());

        // the agent reconnects and allocates BlobSeqIds again
        dropAllocations = false;
        put(step + 1);
        res = waitPut(TDuration::Minutes(1));
        UNIT_ASSERT(res);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ToString());
        env.Runtime->FilterFunction = {};
    }

#ifndef KIKIMR_DISABLE_S3_OPS
    void WaitForS3Condition(TEnvironmentSetup& env, auto predicate, TDuration timeout = TDuration::Seconds(30)) {
        const auto deadline = env.Runtime->GetClock() + timeout;
        env.Runtime->Sim([&] { return !predicate() && env.Runtime->GetClock() < deadline; });
        UNIT_ASSERT_C(predicate() && env.Runtime->GetClock() <= deadline, "timed out waiting for S3 condition");
    }

    void SetupTabletCompactionServices(TEnvironmentSetup& env) {
        auto& runtime = *env.Runtime;
        // The blob-storage fixture normally keeps tablet tables in memory.
        for (const auto node : runtime.GetNodes()) {
            const auto& counters = runtime.GetNode(node)->AppData->Counters;
            runtime.RegisterService(NResourceBroker::MakeResourceBrokerID(),
                runtime.Register(NResourceBroker::CreateResourceBrokerActor(NResourceBroker::MakeDefaultConfig(), counters), node));
            runtime.RegisterService(NSharedCache::MakeSharedPageCacheId(),
                runtime.Register(NSharedCache::CreateSharedPageCache({}, counters), node));
        }
    }

    TLogoBlobID CompactBlobDepotTable(TEnvironmentSetup& env, ui64 tabletId, ui32 tableId) {
        SetupTabletCompactionServices(env);
        auto& runtime = *env.Runtime;
        TLogoBlobID collection;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSharedCache::TEvAttach::EventType) {
                const auto label = ev->Get<NSharedCache::TEvAttach>()->PageCollection->Label();
                if (label.TabletID() == tabletId) {
                    collection = label;
                }
            }
            return true;
        };
        const auto tabletEdge = runtime.AllocateEdgeActor(1);
        auto* request = new NMon::TEvRemoteHttpInfo(TStringBuilder() << "/executorInternals?force_compaction=" << tableId);
        runtime.SendToPipe(tabletId, tabletEdge, request, 0, TTestActorSystem::GetPipeConfigWithRetries());
        const auto deadline = runtime.GetClock() + TDuration::Seconds(10);
        const auto reply = env.WaitForEdgeActorEvent<NMon::TEvRemoteHttpInfoRes>(tabletEdge, true, deadline);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_STRING_CONTAINS(reply->Get()->Html, "Table will be compacted");
        WaitForS3Condition(env, [&] { return bool(collection); });
        runtime.FilterFunction = {};
        return collection;
    }

    bool IsBlobDepotTablePage(IEventHandle& ev, TLogoBlobID collection) {
        if (ev.GetTypeRewrite() == NSharedCache::TEvResult::EventType) {
            const auto& page = *ev.Get<NSharedCache::TEvResult>();
            return page.WaitPad && page.PageCollection->Label() == collection;
        }
        return false;
    }

    void SetDataCoolingEnabled(TTestActorSystem& runtime, bool enabled) {
        for (const auto node : runtime.GetNodes()) {
            runtime.GetNode(node)->AppData->FeatureFlags.SetEnableBlobDepotDataCooling(enabled);
        }
    }

    TEnvironmentSetup::TSettings MakeCoolingTestSettings(bool enabled = true) {
        TFeatureFlags flags;
        flags.SetEnableBlobDepotDataCooling(enabled);
        return {
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::ErasureMirror3of4,
            .SetupHive = true,
            .FeatureFlags = flags,
        };
    }

    NKikimrBlobDepot::TS3BackendSettings MakeS3Settings(const TString& bucket,
            const NKikimrBlobDepot::TS3BackendSettings::TAsyncMode* async = nullptr, const TString& keyPrefix = {}) {
        NKikimrBlobDepot::TS3BackendSettings s3;
        s3.MutableSettings()->SetEndpoint("fake.fake");
        s3.MutableSettings()->SetBucket(bucket);
        s3.MutableSettings()->SetObjectKeyPattern(keyPrefix);
        if (async) {
            s3.MutableAsyncMode()->CopyFrom(*async);
        } else {
            s3.MutableSyncMode();
        }
        return s3;
    }

    auto TryReconfigureS3Group(TEnvironmentSetup& env, const NKikimrBlobDepot::TS3BackendSettings& settings,
            bool confirmRouteChange = false) {
        NKikimrBlobStorage::TConfigRequest request;
        auto* change = request.AddCommand()->MutableReconfigureVirtualGroup();
        change->SetName("vg");
        change->SetConfirmS3RouteChange(confirmRouteChange);
        *change->MutableS3BackendSettings() = settings;
        return env.Invoke(request);
    }

    void ReconfigureS3Group(TEnvironmentSetup& env, const NKikimrBlobDepot::TS3BackendSettings& settings) {
        const auto response = TryReconfigureS3Group(env, settings);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
    }

    void AddS3VirtualGroup(TEnvironmentSetup& env, NKikimrBlobStorage::TConfigRequest& request,
            NKikimrBlobDepot::TS3BackendSettings settings, const TString& name = "vg") {
        auto *cmd = request.AddCommand()->MutableAllocateVirtualGroup();
        cmd->SetName(name);
        cmd->SetHiveId(env.Runtime->GetDomainsInfo()->GetHive());
        cmd->SetStoragePoolName("virtual_pool");
        auto *prof = cmd->AddChannelProfiles();
        prof->SetStoragePoolName(env.StoragePoolName);
        prof->SetCount(2);
        prof = cmd->AddChannelProfiles();
        prof->SetStoragePoolName(env.StoragePoolName);
        prof->SetChannelKind(NKikimrBlobDepot::TChannelKind::Data);
        prof->SetCount(2);
        *cmd->MutableS3BackendSettings() = std::move(settings);
    }

    ui64 WaitForS3VirtualGroup(TEnvironmentSetup& env, ui32 groupId) {
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(30);
        for (;;) {
            if (const auto tabletId = TryGetBlobDepotTabletId(env, groupId)) {
                return *tabletId;
            }
            UNIT_ASSERT_C(env.Runtime->GetClock() < deadline, "BSC did not publish the BlobDepot tablet ID");
            env.Sim(TDuration::MilliSeconds(100));
        }
    }

    ui32 CreateS3VirtualGroup(TEnvironmentSetup& env, NKikimrBlobDepot::TS3BackendSettings settings,
            const TString& name = "vg") {
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(20));
        Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->Clear();

        NKikimrBlobStorage::TConfigRequest request;
        {
            auto *cmd = request.AddCommand()->MutableDefineStoragePool();
            cmd->SetBoxId(1);
            cmd->SetName("virtual_pool");
            cmd->SetErasureSpecies("none");
            cmd->SetVDiskKind("Default");
        }
        AddS3VirtualGroup(env, request, std::move(settings), name);
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        const ui32 groupId = response.GetStatus(1).GetGroupId(0);
        WaitForS3VirtualGroup(env, groupId);
        return groupId;
    }

    ui32 CreateS3VirtualGroup(TEnvironmentSetup& env, const TString& bucket,
            const NKikimrBlobDepot::TS3BackendSettings::TAsyncMode* async = nullptr, const TString& keyPrefix = {}) {
        return CreateS3VirtualGroup(env, MakeS3Settings(bucket, async, keyPrefix));
    }

    template<class TResult>
    TAutoPtr<TEventHandle<TResult>> WaitForS3GroupReply(TEnvironmentSetup& env, TActorId edge,
            TInstant deadline, bool waitForHttp) {
        for (;;) {
            // Real HTTP callbacks run on an SDK thread outside the simulated actor clock.
            const auto until = waitForHttp ? Min(deadline, env.Runtime->GetClock() + TDuration::MilliSeconds(5)) : deadline;
            auto reply = env.WaitForEdgeActorEvent<TResult>(edge, false, until);
            if (reply || until == deadline) {
                return reply;
            }
            Sleep(TDuration::MilliSeconds(5));
        }
    }

    Y_UNIT_TEST(ManagedBridgeInventoryAndGenerationFence) {
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        ui32 generation = 10;
        bool staleCommit = false;
        bool holdReadResult = false;
        ui32 heldNode = 0;
        std::unique_ptr<IEventHandle> heldResolve;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfig) {
                auto *config = ev->Get<TEvBlobDepot::TEvApplyConfig>()->Record.MutableConfig();
                config->SetBridgeGroupGeneration(generation);
                config->SetBackupConfigRevision(1);
            } else if (holdReadResult && ev->GetTypeRewrite() == TEvBlobDepot::EvResolveResult) {
                holdReadResult = false;
                heldNode = node;
                heldResolve = std::move(ev);
                return false;
            } else if (staleCommit && ev->GetTypeRewrite() == TEvBlobDepot::EvCommitBlobSeq) {
                // A prepared foreground write arrives after the controller has advanced its child's generation.
                ev->Get<TEvBlobDepot::TEvCommitBlobSeq>()->Record.SetBridgeGroupGeneration(generation - 1);
            }
            return true;
        };
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        const ui32 group = CreateS3VirtualGroup(env, "bridge-inventory", &async);
        const auto edge = runtime.AllocateEdgeActor(1);
        const auto deadline = runtime.GetClock() + TDuration::Minutes(2);
        auto send = [&]<class TResult>(auto request, std::optional<ui32> fence, std::type_identity<TResult>) {
            request->ForceGroupGeneration = fence;
            runtime.WrapInActorContext(edge, [&] { SendToBSProxy(edge, group, request.release()); });
            auto response = env.WaitForEdgeActorEvent<TResult>(edge, false, deadline);
            UNIT_ASSERT(response);
            return response;
        };
        const TString body = "kept payload";
        const ui64 tablet = 100500;
        const TLogoBlobID id(tablet, 1, 1, 0, body.size(), 0);
        auto put = [&](const TLogoBlobID& blob, std::optional<ui32> fence) {
            auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                .BlobId = blob,
                .Buffer = TRope(body),
                .Deadline = deadline,
                .IssueKeepFlag = true,
                .IgnoreBlock = true,
            });
            return send(std::move(request), fence, std::type_identity<TEvBlobStorage::TEvPutResult>{});
        };

        auto block = NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(tablet, 1, deadline, TWriteSource::SyncerMergeBlock);
        block->IsIdempotent = true;
        UNIT_ASSERT_VALUES_EQUAL(send(std::move(block), generation,
            std::type_identity<TEvBlobStorage::TEvBlockResult>{})->Get()->Status, NKikimrProto::OK);

        auto versionBlock = NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(~tablet, 7, deadline, TWriteSource::SyncerMergeBlock);
        versionBlock->IsIdempotent = true;
        UNIT_ASSERT_VALUES_EQUAL(send(std::move(versionBlock), generation,
            std::type_identity<TEvBlobStorage::TEvBlockResult>{})->Get()->Status, NKikimrProto::OK);

        auto flags = std::make_unique<TVector<TLogoBlobID>>();
        for (ui32 step = 2; step <= 1025; ++step) {
            flags->emplace_back(tablet, 1, step, 0, body.size(), 0);
        }
        // Install the barrier before the restore PUT. Only the PUT's keep flag can keep this key alive.
        auto gc = NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(tablet, 1, 1, 0, true, 1, 1025,
            flags.release(), nullptr, deadline, true, TWriteSource::SyncerMergeGC, false, true);
        UNIT_ASSERT_VALUES_EQUAL(send(std::move(gc), generation,
            std::type_identity<TEvBlobStorage::TEvCollectGarbageResult>{})->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(put(id, generation)->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(put(id, std::nullopt)->Get()->Status, NKikimrProto::ERROR);

        auto scan = [&](std::optional<TLogoBlobID> cursor, ui32 fence) {
            auto request = NActors::MakeEventUnique<TEvBlobStorage::TEvAssimilate>(
                cursor ? std::optional<ui64>(0) : std::nullopt,
                cursor ? std::optional(std::tuple<ui64, ui8>{}) : std::nullopt, cursor, true, true);
            return send(std::move(request), fence, std::type_identity<TEvBlobStorage::TEvAssimilateResult>{});
        };
        auto first = scan(std::nullopt, generation);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Blocks.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Blocks.front().TabletId, ~tablet);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Blocks.front().BlockedGeneration, 7);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Blocks.back().TabletId, tablet);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Barriers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Barriers.front().Soft.CollectStep, 1025);
        UNIT_ASSERT(!first->Get()->Blobs.empty());
        UNIT_ASSERT(first->Get()->Blobs.front().Keep);
        UNIT_ASSERT(!first->Get()->Blobs.front().HasData);
        const TLogoBlobID last = first->Get()->Blobs.back().Id;
        auto next = scan(last, generation);
        UNIT_ASSERT_VALUES_EQUAL(next->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(!next->Get()->Blobs.empty());
        UNIT_ASSERT(next->Get()->Blobs.front().Id < last);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Blobs.size() + next->Get()->Blobs.size(), 1025);
        UNIT_ASSERT_VALUES_EQUAL(next->Get()->Blobs.back().Id, id);
        UNIT_ASSERT(next->Get()->Blobs.back().HasData);
        UNIT_ASSERT(next->Get()->Blobs.back().Keep);
        UNIT_ASSERT(scan(id, generation)->Get()->Blobs.empty());

        // A flag-only row sorts after the last readable blob. Discover must skip those rows in its max-keys scan.
        auto discover = NActors::MakeEventUnique<TEvBlobStorage::TEvDiscover>(tablet, 1, true, true, deadline, 0, true);
        const auto discovered = send(std::move(discover), generation, std::type_identity<TEvBlobStorage::TEvDiscoverResult>{});
        UNIT_ASSERT_VALUES_EQUAL(discovered->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(discovered->Get()->Id, id);
        UNIT_ASSERT_VALUES_EQUAL(discovered->Get()->Buffer, body);
        UNIT_ASSERT_VALUES_EQUAL(discovered->Get()->BlockedGeneration, 1);

        const TLogoBlobID patched(tablet, 2, 4, 0, body.size(), 0);
        TArrayHolder<TEvBlobStorage::TEvPatch::TDiff> diffs(new TEvBlobStorage::TEvPatch::TDiff[1]);
        diffs[0].Set(TString("test"), 0);
        auto patch = NActors::MakeEventUnique<TEvBlobStorage::TEvPatch>(group, id, patched, 0, std::move(diffs), 1, deadline);
        UNIT_ASSERT_VALUES_EQUAL(send(std::move(patch), generation,
            std::type_identity<TEvBlobStorage::TEvPatchResult>{})->Get()->Status, NKikimrProto::OK);
        auto read = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(patched, 2, 5, deadline, NKikimrBlobStorage::FastRead);
        const auto result = send(std::move(read), generation, std::type_identity<TEvBlobStorage::TEvGetResult>{});
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[0].Buffer.ConvertToString(), "st pa");

        // Hold the lookup reply while the tablet applies the next generation.
        const auto reader = runtime.AllocateEdgeActor(2);
        holdReadResult = true;
        runtime.WrapInActorContext(reader, [&] {
            auto get = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(id, 1, 4, deadline, NKikimrBlobStorage::FastRead);
            get->ForceGroupGeneration = generation;
            SendToBSProxy(reader, group, get.release());
        });
        WaitForS3Condition(env, [&] { return bool(heldResolve); });
        ++generation;
        ReconfigureS3Group(env, MakeS3Settings("bridge-inventory", &async));
        WaitForS3Condition(env, [&] { return scan(id, generation)->Get()->Status == NKikimrProto::OK; });
        runtime.Send(std::move(heldResolve), heldNode);
        auto staleRead = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(reader, false, deadline);
        UNIT_ASSERT(staleRead);
        UNIT_ASSERT_VALUES_EQUAL(staleRead->Get()->Status, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(staleRead->Get()->RacingGeneration, generation);

        auto rejected = put(id, generation - 1);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Status, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->RacingGeneration, generation);
        staleCommit = true;
        auto delayed = put(TLogoBlobID(tablet, 2, 1, 0, body.size(), 0), generation);
        UNIT_ASSERT_VALUES_EQUAL(delayed->Get()->Status, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(delayed->Get()->RacingGeneration, generation);
        runtime.FilterFunction = {};
    }

    void PutToS3VirtualGroup(TEnvironmentSetup& env, const TActorId& edge, ui32 groupId, const TLogoBlobID& id,
            const TString& data, bool waitForHttp = false) {
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(30);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, deadline));
        });
        auto result = WaitForS3GroupReply<TEvBlobStorage::TEvPutResult>(env, edge, deadline + TDuration::Seconds(1), waitForHttp);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
    }

    TActorId ConnectToVirtualGroupAgent(TEnvironmentSetup& env, TActorId edge, ui32 groupId) {
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(30);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvStatus>(deadline));
        });
        const auto reply = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvStatusResult>(edge, false, deadline);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Status, NKikimrProto::OK, reply->Get()->ToString());
        return reply->Sender;
    }

    NKikimrProto::EReplyStatus CheckS3VirtualGroupIntegrity(TEnvironmentSetup& env, const TActorId& edge, ui32 groupId,
            TLogoBlobID id) {
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(10);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvCheckIntegrity>(id, deadline, NKikimrBlobStorage::FastRead));
        });
        auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCheckIntegrityResult>(edge, false,
            deadline + TDuration::Seconds(1));
        UNIT_ASSERT(result);
        return result->Get()->Status;
    }

    bool IsBlobDepotRouterRequest(TTestActorSystem& runtime, const IEventHandle& event, ui64 tabletId) {
        const auto recipient = event.GetRecipientRewrite();
        return recipient.NodeId() && recipient == runtime.GetNode(recipient.NodeId())->ActorSystem->LookupLocalService(
            MakeBlobDepotS3RouterID(tabletId));
    }

    ui64 GetUnfinishedPutWatchCount(TEnvironmentSetup& env, ui64 tabletId) {
        const auto sender = env.Runtime->AllocateEdgeActor(1);
        env.Runtime->SendToPipe(tabletId, sender, new TEvTablet::TEvGetCounters, 0,
            TTestActorSystem::GetPipeConfigWithRetries());
        const auto reply = env.WaitForEdgeActorEvent<TEvTablet::TEvGetCountersResponse>(sender);
        for (const auto& counter : reply->Get()->Record.GetTabletCounters().GetAppCounters().GetSimpleCounters()) {
            if (counter.GetName() == "BlobDepot/Cooling/UnfinishedPutWatches") {
                return counter.GetValue();
            }
        }
        UNIT_FAIL("missing BlobDepot/Cooling/UnfinishedPutWatches counter");
        return 0;
    }

    NKikimrBlobDepot::TEvResolveResult WaitForPublishedS3Range(TEnvironmentSetup& env, const TActorId& reader,
            ui32 groupId, TLogoBlobID first, TLogoBlobID second) {
        auto& runtime = *env.Runtime;
        const auto firstKey = first.AsBinaryString();
        const auto secondKey = second.AsBinaryString();
        std::optional<NKikimrBlobDepot::TEvResolveResult> packedResolve;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::TEvResolveResult::EventType) {
                const auto& record = ev->Get<TEvBlobDepot::TEvResolveResult>()->Record;
                if (record.GetStatus() == NKikimrProto::OK && record.ResolvedKeysSize() &&
                        record.GetResolvedKeys(0).GetKey() == firstKey && record.GetResolvedKeys().rbegin()->GetKey() == secondKey &&
                        std::ranges::all_of(record.GetResolvedKeys(), [](const auto& key) {
                            return key.ValueChainSize() == 1 && key.GetValueChain(0).HasS3Locator();
                        })) {
                    packedResolve = record;
                }
            }
            return true;
        };
        const auto packDeadline = runtime.GetClock() + TDuration::Seconds(30);
        while (!packedResolve && runtime.GetClock() < packDeadline) {
            runtime.WrapInActorContext(reader, [&] {
                SendToBSProxy(reader, groupId, NActors::NewEvent<TEvBlobStorage::TEvRange>(first.TabletID(), first, second,
                    false /* mustRestoreFirst */, packDeadline, true /* indexOnly */));
            });
            const auto reply = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvRangeResult>(reader, false, packDeadline);
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Status, NKikimrProto::OK, reply->Get()->ToString());
            if (!packedResolve) {
                env.Sim(TDuration::MilliSeconds(10));
            }
        }
        UNIT_ASSERT_C(packedResolve, "the resolved range did not acquire S3 locators");
        runtime.FilterFunction = {};
        return std::move(*packedResolve);
    }

    void CollectS3GroupThrough(TEnvironmentSetup& env, const TActorId& edge, ui32 groupId, TLogoBlobID id) {
        SendTEvCollectGarbage(env, edge, groupId, id.TabletID(), id.Generation(), id.Step(), id.Channel(), true,
            id.Generation(), id.Step(), nullptr, nullptr, false, true);
        const auto result = CaptureTEvCollectGarbageResult(env, edge, false);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
    }

    void SetS3KeepFlagTwice(TEnvironmentSetup& env, const TActorId& edge, ui32 groupId, TLogoBlobID id) {
        for (ui32 counter = 1; counter <= 2; ++counter) {
            SendTEvCollectGarbage(env, edge, groupId, id.TabletID(), id.Generation(), counter, id.Channel(), false,
                id.Generation(), id.Step(), new TVector<TLogoBlobID>{id}, nullptr, false, false);
            const auto result = CaptureTEvCollectGarbageResult(env, edge, false);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
        }
    }

    TString ReadFromS3VirtualGroup(TEnvironmentSetup& env, const TActorId& edge, ui32 groupId, TLogoBlobID id,
            ui32 shift = 0, ui32 size = 0, bool waitForHttp = false) {
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(10);
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, shift, size, deadline, NKikimrBlobStorage::FastRead));
        });
        auto result = WaitForS3GroupReply<TEvBlobStorage::TEvGetResult>(env, edge, deadline + TDuration::Seconds(1), waitForHttp);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Responses[0].Status, NKikimrProto::OK, result->Get()->ToString());
        return result->Get()->Responses[0].Buffer.ConvertToString();
    }

    Y_UNIT_TEST(VirtualGroupRetriesHiveDeletion) {
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        const ui32 group = CreateS3VirtualGroup(env, "retire-after-hive");
        std::vector<TInstant> replies;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvHive::TEvDeleteTabletReply::EventType) {
                auto& reply = ev->Get<TEvHive::TEvDeleteTabletReply>()->Record;
                if (reply.ShardLocalIdxSize() == 1 && reply.GetShardLocalIdx(0) == group) {
                    replies.push_back(env.Runtime->GetClock());
                    if (replies.size() == 1) {
                        reply.SetStatus(NKikimrProto::INVALID_OWNER);
                        reply.MutableForwardRequest()->SetHiveTabletId(reply.GetOrigin());
                    } else if (replies.size() <= 3) {
                        reply.SetStatus(NKikimrProto::ERROR);
                    }
                }
            }
            return true;
        };

        NKikimrBlobStorage::TConfigRequest remove;
        remove.AddCommand()->MutableDeleteSpecificGroups()->AddGroupIds(group);
        const auto result = env.Invoke(remove);
        UNIT_ASSERT_C(result.GetSuccess(), result.GetErrorDescription());
        // Follow Hive's redirect immediately, then retry the transient failure on its timer.
        WaitForS3Condition(env, [&] { return replies.size() == 2; });
        WaitForS3Condition(env, [&] { return replies.size() == 3; }, TDuration::Minutes(2));
        UNIT_ASSERT(replies[2] >= replies[1] + TDuration::Minutes(1));
        // A rejected delete must also survive BSC recovery, which retries the durable queue.
        env.RebootTablet(MakeBSControllerID());
        WaitForS3Condition(env, [&] { return replies.size() == 4; });
        env.Runtime->FilterFunction = {};
    }

    struct TDelayedCoolingPut {
        TString Key;
        TString Body;
    };

    TDelayedCoolingPut DelayCoolingPut(TEnvironmentSetup& env, const TActorId& edge, ui32 group, TLogoBlobID id,
            const TString& body) {
        using namespace NWrappers::NExternalStorage;
        TDelayedCoolingPut delayed;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPutObjectRequest::EventType) {
                const auto& put = *ev->Get<TEvPutObjectRequest>();
                delayed.Key = put.GetRequest().GetKey();
                delayed.Body = put.Body;
                return false;
            }
            return true;
        };
        PutToS3VirtualGroup(env, edge, group, id, body);
        WaitForS3Condition(env, [&] { return !delayed.Key.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(delayed.Body, body);
        env.Runtime->FilterFunction = {};
        return delayed;
    }

    Y_UNIT_TEST(S3UsesConfiguredPrefixAndVirtualGroupNameAfterRestart) {
        NKikimr::InitAwsAPI();
        Y_DEFER { NKikimr::ShutdownAwsAPI(); };
        TPortManager ports;
        const ui16 port = ports.GetPort();
        using TS3Mock = NWrappers::NTestHelpers::TS3Mock;
        TS3Mock server{TS3Mock::TSettings(port)};
        UNIT_ASSERT_C(server.Start(), server.GetError());

        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        const TString bucket = "s3-group-path";
        auto settings = MakeS3Settings(bucket, nullptr, "archive");
        settings.MutableSettings()->SetScheme(NKikimrSchemeOp::TS3Settings::HTTP);
        settings.MutableSettings()->SetUseVirtualAddressing(false);
        settings.MutableSettings()->SetEndpoint(TStringBuilder() << "127.0.0.1:" << port);
        const ui32 group = CreateS3VirtualGroup(env, settings, "team/vg");
        const auto writer = env.Runtime->AllocateEdgeActor(1);
        const auto reader = env.Runtime->AllocateEdgeActor(2);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, writer, group, id, "original", true);
        const auto resolve = WaitForPublishedS3Range(env, reader, group, id, id);
        const auto locator = TS3Locator::FromProto(resolve.GetResolvedKeys(0).GetValueChain(0).GetS3Locator());
        const TString path = TStringBuilder() << '/' << bucket << '/' << locator.MakeObjectName("archive/team/vg");
        UNIT_ASSERT_VALUES_EQUAL(server.GetData().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.GetData().begin()->first, path);
        UNIT_ASSERT_VALUES_EQUAL(server.GetData().begin()->second, "original");

        RebootBlobDepotTablet(env, WaitForS3VirtualGroup(env, group));
        const auto newReader = env.Runtime->AllocateEdgeActor(3);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, newReader, group, id, 0, 0, true), "original");
    }

    Y_UNIT_TEST_QUAD(RowTablePartsOnS3AfterRestart, keyIndexInDescriptor, groupIndexesInDescriptor) {
        namespace T = NFake::NS3PartTest;
        using NTable::NPage::EPage;
        using namespace NWrappers::NExternalStorage;
        const TString bucket = "row-table-parts";
        const ui64 tabletId = MakeTabletID(false, 61294);
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        auto& runtime = *env.Runtime;
        const ui32 s3Group = CreateS3VirtualGroup(env, bucket);
        const ui32 hotGroup = env.GetGroups().at(0);
        SetupTabletCompactionServices(env);
        for (const auto node : runtime.GetNodes()) {
            auto& flags = runtime.GetNode(node)->AppData->FeatureFlags;
            flags.SetEnableDataTiering(true);
            flags.SetEnableLocalDBBtreeIndex(true);
            flags.SetEnableLocalDBBtreeIndexV2(false);
            flags.SetEnableLocalDBFlatIndex(false);
        }

        TActorId owner, tablet, bootstrapper;
        auto boot = [&](ui32 node) {
            owner = runtime.AllocateEdgeActor(node);
            auto* info = TTestActorSystem::CreateTestTabletInfo(tabletId, TTabletTypes::Dummy,
                env.Settings.Erasure.GetErasure(), hotGroup, 4);
            info->Channels[3].History[0].GroupID = s3Group;
            bootstrapper = runtime.CreateTestBootstrapper(info, [owner](TActorId tablet, TTabletStorageInfo* info) {
                return new NFake::TDummy(tablet, info, owner, ui32(NFake::TDummy::EFlg::Comp));
            }, node);
            auto ready = env.WaitForEdgeActorEvent<NFake::TEvReady>(owner, false, runtime.GetClock() + TDuration::Seconds(30));
            UNIT_ASSERT_C(ready, "test tablet did not boot on node " << node);
            tablet = ready->Get()->ActorId;
        };
        auto run = [&](T::EAction action) {
            runtime.Send(IEventHandle::Create(tablet, owner,
                T::MakeRequest(action, owner, keyIndexInDescriptor, groupIndexesInDescriptor)), owner.NodeId());
            UNIT_ASSERT(env.WaitForEdgeActorEvent<TEvents::TEvWakeup>(owner, false, runtime.GetClock() + TDuration::Seconds(30)));
        };

        boot(1);
        run(T::EAction::Create);
        run(T::EAction::WriteHot);
        run(T::EAction::WriteCold);
        THashSet<TLogoBlobID> coldData;
        bool hotData = false;
        bool hotDescriptor = false;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSharedCache::TEvAttach::EventType) {
                const auto& collection = *ev->Get<NSharedCache::TEvAttach>()->PageCollection;
                if (collection.Label().TabletID() == tabletId) {
                    UNIT_ASSERT_VALUES_EQUAL(collection.Label().Channel(), 2u);
                    for (ui32 page = 0; page < collection.MetaPages(); ++page) {
                        const auto type = EPage(collection.Page(page).Type);
                        if (type == EPage::DataPage || type == EPage::Schem2) {
                            const auto glob = collection.Glob(collection.Bounds(page).Lo.Blob);
                            if (type == EPage::DataPage && glob.Group == s3Group) {
                                coldData.insert(glob.Logo);
                            } else {
                                UNIT_ASSERT_VALUES_EQUAL(glob.Group, hotGroup);
                                hotData |= type == EPage::DataPage;
                                hotDescriptor |= type == EPage::Schem2;
                            }
                        }
                    }
                }
            }
            return true;
        };
        runtime.Send(IEventHandle::Create(tablet, owner, NActors::NewEvent<NFake::TEvCompact>(T::TableId, true)), owner.NodeId());
        UNIT_ASSERT(env.WaitForEdgeActorEvent<NFake::TEvCompacted>(owner, false, runtime.GetClock() + TDuration::Seconds(30)));
        WaitForS3Condition(env, [&] { return hotData && hotDescriptor && !coldData.empty(); });
        runtime.FilterFunction = {};
        run(T::EAction::Read);

        THashSet<TString> dataObjects;
        const auto& objects = Singleton<TFakeExternalStorage>()->GetBucket(bucket);
        for (const auto& blob : coldData) {
            const auto resolved = WaitForPublishedS3Range(env, owner, s3Group, blob, blob);
            const auto locator = TS3Locator::FromProto(resolved.GetResolvedKeys(0).GetValueChain(0).GetS3Locator());
            const auto key = locator.MakeObjectName("vg");
            UNIT_ASSERT_C(objects.GetObject(key), "missing S3 object for data blob " << blob);
            dataObjects.insert(key);
        }

        // The second node has never cached pages from this tablet.
        runtime.Send(IEventHandle::Create(bootstrapper, owner, new TEvents::TEvPoisonPill), owner.NodeId());
        WaitForS3Condition(env, [&] { return !runtime.GetActor(tablet); });
        runtime.DestroyActor(owner);
        boot(2);
        bool readDataObject = false;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvGetObjectRequest::EventType) {
                const auto& request = ev->Get<TEvGetObjectRequest>()->GetRequest();
                if (request.GetBucket() == bucket && dataObjects.contains(TString(request.GetKey().c_str()))) {
                    UNIT_ASSERT_STRING_CONTAINS(request.GetRange().c_str(), "bytes=");
                    readDataObject = true;
                }
            }
            return true;
        };
        run(T::EAction::ReadHot);
        run(T::EAction::ReadCold);
        run(T::EAction::Read);
        UNIT_ASSERT_C(readDataObject, "cold-cache reads did not fetch any row data object from S3");
        runtime.FilterFunction = {};
    }

    Y_UNIT_TEST(S3ScannerRetriesATimedOutPageAndCollectsTheOrphan) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        const TString bucketName = "retry-live-orphan-list";
        auto& storage = *Singleton<TFakeExternalStorage>();
        TString key;
        TActorId firstScanner;
        bool retried = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvListObjectsRequest::EventType) {
                const auto& request = ev->Get<TEvListObjectsRequest>()->GetRequest();
                if (request.GetBucket() == bucketName) {
                    if (!firstScanner) {
                        firstScanner = ev->Sender;
                        key = TString(request.GetPrefix().c_str()) + TS3Locator{.Generation = 0, .KeyId = 17}.MakeObjectName({});
                        storage.MutableBucket(bucketName).PutObject(key, "orphan");
                        return false;
                    }
                    retried |= ev->Sender != firstScanner;
                }
            }
            return true;
        };
        CreateS3VirtualGroup(env, bucketName);
        WaitForS3Condition(env, [&] { return bool(firstScanner); });
        const auto& bucket = storage.GetBucket(bucketName);
        UNIT_ASSERT(bucket.GetObject(key));
        WaitForS3Condition(env, [&] { return retried && !bucket.GetObject(key); }, TDuration::Minutes(4));
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(AsyncS3CoolsExistingGroupAfterFlagEnabled) {
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        const TString bucketName = "cooling-flag-toggle";
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        async.SetMaxPendingBytes(MaxWriteCreditBytes);
        const ui32 group = CreateS3VirtualGroup(env, bucketName, &async);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        bool requestedCredit = false;
        auto observeCredit = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvHotWriteCredit &&
                    ev->Get<TEvBlobDepot::TEvHotWriteCredit>()->Record.HasMinBytes()) {
                requestedCredit = true;
            }
            return true;
        };
        env.Runtime->FilterFunction = observeCredit;
        PutToS3VirtualGroup(env, edge, group, id, "hot-data");
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT(!requestedCredit);
        const auto& bucket = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket(bucketName);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id), "hot-data");
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 0);

        SetDataCoolingEnabled(*env.Runtime, true);
        RebootBlobDepotTablet(env, WaitForS3VirtualGroup(env, group));
        const auto reader = env.Runtime->AllocateEdgeActor(2);
        WaitForPublishedS3Range(env, reader, group, id, id);
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, group, id), "hot-data");
        env.Runtime->FilterFunction = observeCredit;
        PutToS3VirtualGroup(env, reader, group, TLogoBlobID(100500, 1, 2, 0, 8, 0), "new-data");
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT(requestedCredit);
    }

    Y_UNIT_TEST(S3CredentialsStayInConfigurationAndOutOfOperationLogs) {
        const auto registry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
        TEnvironmentSetup env(MakeCoolingTestSettings());
        for (const ui32 node : env.Runtime->GetNodes()) {
            env.Runtime->GetNode(node)->AppData->FunctionRegistry = registry.Get();
        }
        const TString bucket = "history-bucket";
        const TString access = "history-access-key";
        const TString secret = "history-secret-key";
        auto backend = MakeS3Settings(bucket);
        backend.MutableSettings()->SetAccessKey(access);
        backend.MutableSettings()->SetSecretKey(secret);
        backend.MutableSettings()->MutableSecretableSecretKey()->MutableValue()->SetData("history-inline-key");
        auto* storage = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>();
        const auto previousKey = storage->GetSecretKey();
        Y_DEFER { storage->SetSecretKey(previousKey); };
        storage->SetSecretKey(secret);
        const auto group = CreateS3VirtualGroup(env, backend);
        backend.SetMetricsPushIntervalMs(12345);
        ReconfigureS3Group(env, backend);

        const auto current = RunTabletLocalQuery(env, env.TabletId, Sprintf(R"(
            ((let key '('('ID (Uint32 '%u))))
             (return (AsList (SetResult 'row (SelectRow 'Group key '('BlobDepotConfig))))))
        )", group)).GetValue().SerializeAsString();
        UNIT_ASSERT(current.Contains(access) && current.Contains(secret) && current.Contains("history-inline-key"));

        const auto index = RunTabletLocalQuery(env, env.TabletId, R"(
            ((let key '('('FixedKey (Bool 'true))))
             (return (AsList (SetResult 'row (SelectRow 'State key '('NextOperationLogIndex))))))
        )").GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetUint64() - 1;
        const auto logged = RunTabletLocalQuery(env, env.TabletId, Sprintf(R"(
            ((let key '('('Index (Uint64 '%s))))
             (return (AsList (SetResult 'row (SelectRow 'OperationLog key '('Request))))))
        )", ToString(index).c_str())).GetValue().SerializeAsString();
        auto checkRedacted = [&](const TString& value) {
            UNIT_ASSERT(value.Contains(bucket));
            UNIT_ASSERT(!value.Contains(access) && !value.Contains(secret) && !value.Contains("history-inline-key"));
        };
        checkRedacted(logged);

        // A database upgraded from an earlier version can still have unredacted history.
        NKikimrBlobStorage::TConfigRequest oldRequest;
        *oldRequest.AddCommand()->MutableReconfigureVirtualGroup()->MutableS3BackendSettings() = backend;
        RunTabletLocalQuery(env, env.TabletId, Sprintf(R"(
            ((return (AsList (UpdateRow 'OperationLog '('('Index (Uint64 '%s)))
                '('('Request (String 'x"%s")))))))
        )", ToString(index).c_str(), HexEncode(oldRequest.SerializeAsString()).c_str()));
        for (const auto* page : {"OperationLog", "OperationLogEntry"}) {
            const auto edge = env.Runtime->AllocateEdgeActor(1);
            auto* request = new NMon::TEvRemoteHttpInfo(TStringBuilder() << "/app?page=" << page << "&RowIndex=" << index);
            env.Runtime->SendToPipe(env.TabletId, edge, request, 0, TTestActorSystem::GetPipeConfigWithRetries());
            const auto result = env.WaitForEdgeActorEvent<NMon::TEvRemoteHttpInfoRes>(edge, true,
                env.Runtime->GetClock() + TDuration::Seconds(10));
            UNIT_ASSERT(result);
            checkRedacted(result->Get()->Html);
        }
    }

    Y_UNIT_TEST(PartialS3UpdateRestartsVirtualGroupWithItsExistingNamespace) {
        TEnvironmentSetup env(MakeCoolingTestSettings());
        const TString bucket = "update-group-s3";
        auto settings = MakeS3Settings(bucket, nullptr, "prefix");
        auto* storage = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>();
        const auto previousKey = storage->GetSecretKey();
        Y_DEFER { storage->SetSecretKey(previousKey); };
        settings.MutableSettings()->SetAccessKey("initial-access");
        settings.MutableSettings()->SetSecretKey("initial-secret");
        storage->SetSecretKey("initial-secret");
        const auto id = CreateS3VirtualGroup(env, settings);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const auto agent = ConnectToVirtualGroupAgent(env, edge, id);
        const TLogoBlobID before(100500, 1, 1, 0, 4, 0);
        PutToS3VirtualGroup(env, edge, id, before, "data");

        NKikimrBlobStorage::TConfigRequest request;
        auto* cmd = request.AddCommand()->MutableUpdateBlobDepotS3();
        cmd->SetVirtualGroupName("vg");
        auto* update = cmd->MutableUpdate();
        update->MutableCredentials()->SetAccessKey("group-access");
        update->MutableCredentials()->SetSecretKey("group-secret");
        auto* route = update->MutableRoute()->MutableSettings();
        route->SetEndpoint("fake.fake");
        route->SetRegion("updated-region");
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        cmd->SetConfirmS3RouteChange(true);
        route->SetBucket("different-bucket");
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        route->ClearBucket();

        bool reconnected = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvRegisterAgentResult && ev->GetRecipientRewrite() == agent) {
                const auto& backend = ev->Get<TEvBlobDepot::TEvRegisterAgentResult>()->Record.GetS3BackendSettings();
                UNIT_ASSERT(backend.GetSettings().GetSecretKey() == "group-secret");
                UNIT_ASSERT_VALUES_EQUAL(backend.GetSettings().GetBucket(), bucket);
                UNIT_ASSERT_VALUES_EQUAL(backend.GetSettings().GetObjectKeyPattern(), "prefix");
                UNIT_ASSERT_VALUES_EQUAL(backend.GetSettings().GetRegion(), "updated-region");
                UNIT_ASSERT(backend.HasSyncMode());
                reconnected = true;
            }
            return true;
        };
        storage->SetSecretKey("group-secret");
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        WaitForS3Condition(env, [&] { return reconnected; });
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, id, before), "data");
        const TLogoBlobID after(100500, 1, 2, 0, 3, 0);
        PutToS3VirtualGroup(env, edge, id, after, "new");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, id, after), "new");
    }

    Y_UNIT_TEST(AsyncS3ConfirmedRouteChangePreservesPublishedData) {
        TEnvironmentSetup env(MakeCoolingTestSettings());
        const TString bucket = "confirmed-s3-route";
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const auto groupId = CreateS3VirtualGroup(env, bucket, &async);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, groupId, id, "original");
        WaitForPublishedS3Range(env, edge, groupId, id, id);

        auto rerouted = MakeS3Settings(bucket);
        rerouted.MutableSettings()->SetRegion("new-region");
        const auto denied = TryReconfigureS3Group(env, rerouted);
        UNIT_ASSERT(!denied.GetSuccess());
        UNIT_ASSERT_STRING_CONTAINS(denied.GetErrorDescription(), "ConfirmS3RouteChange");

        const auto tabletId = WaitForS3VirtualGroup(env, groupId);
        bool applied = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenAcquireBlobDepotS3Router) {
                const auto& acquire = *ev->Get<NStorage::TEvNodeWardenAcquireBlobDepotS3Router>();
                applied |= acquire.TabletId == tabletId && acquire.Settings.HasSyncMode() &&
                    acquire.Settings.GetSettings().GetRegion() == "new-region";
            }
            return true;
        };
        const auto confirmed = TryReconfigureS3Group(env, rerouted, true /*confirmRouteChange*/);
        UNIT_ASSERT_C(confirmed.GetSuccess(), confirmed.GetErrorDescription());
        WaitForS3Condition(env, [&] { return applied; });
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, groupId, id), "original");

        // The operator's confirmation applies to one command, including after the change to SyncMode.
        rerouted.MutableSettings()->SetEndpoint("unconfirmed-host");
        UNIT_ASSERT(!TryReconfigureS3Group(env, rerouted).GetSuccess());
    }

    Y_UNIT_TEST(S3RouterTracksConsumerGenerations) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        const ui32 node = 1;
        const ui64 tablet = 100500;
        const auto warden = MakeBlobStorageNodeWardenID(node);
        const auto service = MakeBlobDepotS3RouterID(tablet);
        const auto first = runtime.AllocateEdgeActor(node);
        const auto second = runtime.AllocateEdgeActor(node);
        const auto getRouter = [&] { return runtime.GetNode(node)->ActorSystem->LookupLocalService(service); };
        auto acquire = [&](TActorId sender, ui32 generation, const TString& bucket) {
            runtime.Send(IEventHandle::Create(warden, sender, NActors::NewEvent<NStorage::TEvNodeWardenAcquireBlobDepotS3Router>(
                tablet, generation, MakeS3Settings(bucket))), node);
            auto reply = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenBlobDepotS3RouterReady>(sender, false,
                runtime.GetClock() + TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Generation, generation);
            return reply->Get()->Router;
        };
        auto release = [&](TActorId sender, ui32 generation) {
            runtime.Send(IEventHandle::Create(warden, sender, NActors::NewEvent<NStorage::TEvNodeWardenReleaseBlobDepotS3Router>(
                tablet, generation)), node);
        };

        const TString source = "router-migration-source";
        const TString destination = "router-migration-destination";
        const auto old = acquire(first, 1, source);
        UNIT_ASSERT(old && getRouter() == old);
        const auto current = acquire(second, 2, destination);
        UNIT_ASSERT(current && current != old && getRouter() == current);

        ui32 releases = 0;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            releases += ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenReleaseBlobDepotS3Router;
            return true;
        };
        UNIT_ASSERT(!acquire(second, 1, source)); // delayed acquire from the agent's older registration
        release(second, 1);
        release(first, 1);
        WaitForS3Condition(env, [&] { return releases == 2; });
        runtime.FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(getRouter(), current);
        auto request = Aws::S3::Model::PutObjectRequest().WithBucket(destination).WithKey("new-key");
        runtime.Send(IEventHandle::Create(service, second, new TEvPutObjectRequest(request, "value")), node);
        const auto result = env.WaitForEdgeActorEvent<TEvPutObjectResponse>(second, false, runtime.GetClock() + TDuration::Seconds(10));
        UNIT_ASSERT(result && result->Get()->IsSuccess());
        auto* storage = Singleton<TFakeExternalStorage>();
        UNIT_ASSERT(!storage->GetBucket(source).GetObject("new-key"));
        UNIT_ASSERT_VALUES_EQUAL(storage->GetBucket(destination).GetObject("new-key").value(), "value");

        release(second, 2);
        WaitForS3Condition(env, [&] { return !getRouter(); });
    }

    Y_UNIT_TEST(S3TabletRestartReusesConfirmedEndpointOnlyForTheSameRoute) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env({.NodeCount = 1, .SetupHive = true});
        auto& runtime = *env.Runtime;
        bool balancerAvailable = true;
        bool tabletReleased = false;
        bool reacquiredAfterLastRelease = false;
        const TString bucket = "restart-handoff";
        auto settings = MakeS3Settings(bucket);
        settings.SetBalancerHost("handoff.test");
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NHttp::TEvHttpProxy::EvHttpOutgoingRequest) {
                const auto request = ev->Get<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>()->Request;
                if (request->Host == "handoff.test") {
                    if (balancerAvailable) {
                        auto incoming = request->Reverse();
                        incoming->Endpoint = std::make_shared<NHttp::THttpEndpointInfo>();
                        auto reply = incoming->CreateResponseOK("proxy.test:3128", "text/plain");
                        runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                            NActors::NewEvent<NHttp::TEvHttpProxy::TEvHttpIncomingResponse>(request, reply->Reverse(request))), node);
                    }
                    return false;
                }
            } else if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenReleaseBlobDepotS3Router::EventType) {
                tabletReleased |= ev->Get<NStorage::TEvNodeWardenReleaseBlobDepotS3Router>()->RestartingForConfigChange;
            } else if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenAcquireBlobDepotS3Router::EventType && tabletReleased) {
                const auto id = ev->Get<NStorage::TEvNodeWardenAcquireBlobDepotS3Router>()->TabletId;
                reacquiredAfterLastRelease |= !runtime.GetNode(node)->ActorSystem->LookupLocalService(MakeBlobDepotS3RouterID(id));
            }
            return true;
        };
        Y_DEFER { runtime.FilterFunction = {}; };
        const ui64 tablet = WaitForS3VirtualGroup(env, CreateS3VirtualGroup(env, settings));
        const auto router = [&] { return runtime.GetNode(1)->ActorSystem->LookupLocalService(MakeBlobDepotS3RouterID(tablet)); };
        const auto edge = runtime.AllocateEdgeActor(1);
        const auto put = [&](const TString& data) {
            runtime.WrapInActorContext(edge, [&] {
                auto req = Aws::S3::Model::PutObjectRequest().WithBucket(bucket).WithKey("probe");
                auto ctx = std::make_shared<TS3PutContext>(TActivationContext::Monotonic() + TDuration::Seconds(1),
                    TS3PutContext::ESource::Agent);
                TActivationContext::Send(IEventHandle::Create(router(), edge, new TEvPutObjectRequest(req, TString(data), std::move(ctx))));
            });
            auto reply = env.WaitForEdgeActorEvent<TEvPutObjectResponse>(edge, false, runtime.GetClock() + TDuration::Seconds(2));
            UNIT_ASSERT(reply);
            return reply->Get()->IsSuccess();
        };
        WaitForS3Condition(env, [&] { return bool(router()); });
        const auto original = router();
        UNIT_ASSERT(put("initial"));

        balancerAvailable = false;
        settings.SetMetricsPushIntervalMs(100);
        settings.MutableSettings()->SetAccessKey("rotated");
        ReconfigureS3Group(env, settings);
        WaitForS3Condition(env, [&] { return router() && router() != original; });
        UNIT_ASSERT(reacquiredAfterLastRelease);
        UNIT_ASSERT(put("same-route"));

        const auto previous = router();
        settings.MutableSettings()->SetRegion("new-region");
        const auto result = TryReconfigureS3Group(env, settings, true /*confirmRouteChange*/);
        UNIT_ASSERT_C(result.GetSuccess(), result.GetErrorDescription());
        WaitForS3Condition(env, [&] { return router() && router() != previous; });
        UNIT_ASSERT(!put("different-route"));
        UNIT_ASSERT_VALUES_EQUAL(Singleton<TFakeExternalStorage>()->GetBucket(bucket).GetObject("probe").value(), "same-route");
    }

    Y_UNIT_TEST(ForegroundPutWaitsForItsS3Router) {
        NKikimr::InitAwsAPI();
        Y_DEFER { NKikimr::ShutdownAwsAPI(); };
        TPortManager ports;
        const ui16 port = ports.GetPort();
        using TS3Mock = NWrappers::NTestHelpers::TS3Mock;
        TS3Mock destination{TS3Mock::TSettings(port)};
        UNIT_ASSERT_C(destination.Start(), destination.GetError());
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        auto& runtime = *env.Runtime;
        const TString bucket = "acquire-race";
        const auto oldSettings = MakeS3Settings(bucket);
        auto settings = oldSettings;
        settings.MutableSettings()->SetScheme(NKikimrSchemeOp::TS3Settings::HTTP);
        settings.MutableSettings()->SetUseVirtualAddressing(false);
        settings.MutableSettings()->SetEndpoint(TStringBuilder() << "127.0.0.1:" << port);
        const auto group = CreateS3VirtualGroup(env, settings);
        const auto tablet = WaitForS3VirtualGroup(env, group);
        const auto service = MakeBlobDepotS3RouterID(tablet);

        // Leave an older generation's router registered at a node receiving its first foreground request.
        ui32 node = 0;
        for (const auto candidate : runtime.GetNodes()) {
            if (!runtime.GetNode(candidate)->ActorSystem->LookupLocalService(service)) {
                node = candidate;
                break;
            }
        }
        UNIT_ASSERT(node);
        const auto oldOwner = runtime.AllocateEdgeActor(node);
        runtime.Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(node), oldOwner,
            NActors::NewEvent<NStorage::TEvNodeWardenAcquireBlobDepotS3Router>(tablet, 0, oldSettings)), node);
        const auto oldRoute = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenBlobDepotS3RouterReady>(oldOwner, false,
            runtime.GetClock() + TDuration::Seconds(2));
        UNIT_ASSERT(oldRoute && oldRoute->Get()->Router);

        std::unique_ptr<IEventHandle> acquire;
        runtime.FilterFunction = [&](ui32 recipientNode, std::unique_ptr<IEventHandle>& ev) {
            if (recipientNode == node && ev->GetTypeRewrite() == NStorage::TEvNodeWardenAcquireBlobDepotS3Router::EventType &&
                    ev->Get<NStorage::TEvNodeWardenAcquireBlobDepotS3Router>()->TabletId == tablet) {
                acquire = std::move(ev);
                return false;
            }
            return true;
        };
        const auto edge = runtime.AllocateEdgeActor(node);
        const auto deadline = runtime.GetClock() + TDuration::Seconds(30);
        runtime.WrapInActorContext(edge, [&] { SendToBSProxy(edge, group, NActors::NewEvent<TEvBlobStorage::TEvStatus>(deadline)); });
        WaitForS3Condition(env, [&] { return bool(acquire); });
        const TString data = "acknowledged";
        const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        runtime.WrapInActorContext(edge, [&] { SendToBSProxy(edge, group, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, deadline)); });
        const auto pending = GetServiceCounters(runtime.GetNode(node)->AppData->Counters, "blob_depot_agent")
            ->GetSubgroup("group", ToString(group))->GetSubgroup("subsystem", "pendingEventQueue")->GetCounter("Items");
        const auto& source = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket(bucket);
        WaitForS3Condition(env, [&] { return pending->Val() == 2 || source.GetSize(); });
        UNIT_ASSERT_VALUES_EQUAL(source.GetSize(), 0);
        UNIT_ASSERT(destination.GetData().empty());
        runtime.FilterFunction = {};
        runtime.Send(acquire.release(), node);
        const auto put = WaitForS3GroupReply<TEvBlobStorage::TEvPutResult>(env, edge, deadline, true);
        UNIT_ASSERT(put);
        UNIT_ASSERT_VALUES_EQUAL_C(put->Get()->Status, NKikimrProto::OK, put->Get()->ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(source.GetSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(destination.GetData().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(destination.GetData().begin()->second, data);
    }

    Y_UNIT_TEST(MissingHotReadResolvesWhileWaitingForS3Router) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        auto& runtime = *env.Runtime;
        const TString bucket = "reconnect-missing-hot-read";
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        const ui32 group = CreateS3VirtualGroup(env, bucket, &async);
        const auto reader = runtime.AllocateEdgeActor(1);
        const auto agent = ConnectToVirtualGroupAgent(env, reader, group);
        const TString data = "immutable-value";
        const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        PutToS3VirtualGroup(env, reader, group, id, data);

        std::unique_ptr<IEventHandle> hotReply;
        std::unique_ptr<IEventHandle> ready;
        ui32 s3Reads = 0;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Recipient == agent && ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult && !ready) {
                auto& reply = *ev->Get<TEvBlobStorage::TEvGetResult>();
                UNIT_ASSERT_VALUES_EQUAL(reply.ResponseSz, 1);
                reply.Responses[0].Status = NKikimrProto::NODATA;
                hotReply = std::move(ev);
                return false;
            } else if (ev->Recipient == agent && ev->GetTypeRewrite() == NStorage::TEvNodeWardenBlobDepotS3RouterReady::EventType) {
                ready = std::move(ev);
                return false;
            } else if (ev->GetTypeRewrite() == TEvGetObjectRequest::EventType) {
                ++s3Reads;
            }
            return true;
        };
        const auto deadline = runtime.GetClock() + TDuration::Minutes(2);
        runtime.WrapInActorContext(reader, [&] {
            SendToBSProxy(reader, group, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, deadline, NKikimrBlobStorage::FastRead));
        });
        WaitForS3Condition(env, [&] { return bool(hotReply); });
        ReconfigureS3Group(env, MakeS3Settings(bucket));
        WaitForS3Condition(env, [&] { return bool(ready); });

        // Replay the immutable value on the new sync route while the original read is still pending.
        PutToS3VirtualGroup(env, runtime.AllocateEdgeActor(2), group, id, data);
        const auto queued = GetServiceCounters(runtime.GetNode(agent.NodeId())->AppData->Counters, "blob_depot_agent")
            ->GetSubgroup("group", ToString(group))->GetSubgroup("subsystem", "s3")->GetCounter("GetsPendingQueueSize");
        runtime.Send(hotReply.release(), agent.NodeId());
        WaitForS3Condition(env, [&] { return queued->Val() == 1 || s3Reads; });
        UNIT_ASSERT_VALUES_EQUAL(s3Reads, 0);
        runtime.FilterFunction = {};
        runtime.Send(ready.release(), agent.NodeId());
        auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(reader, false, deadline);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Responses[0].Status, NKikimrProto::OK, result->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[0].Buffer.ConvertToString(), data);
    }

    Y_UNIT_TEST(SynchronousS3EndpointRotationRequiresConfirmation) {
        NKikimr::InitAwsAPI();
        Y_DEFER { NKikimr::ShutdownAwsAPI(); };
        TPortManager ports;
        const ui16 port = ports.GetPort();
        using TS3Mock = NWrappers::NTestHelpers::TS3Mock;
        TS3Mock server{TS3Mock::TSettings(port)};
        UNIT_ASSERT_C(server.Start(), server.GetError());
        auto settings = MakeS3Settings("sync-route");
        settings.MutableSettings()->SetScheme(NKikimrSchemeOp::TS3Settings::HTTP);
        settings.MutableSettings()->SetUseVirtualAddressing(false);
        settings.MutableSettings()->SetEndpoint(TStringBuilder() << "localhost:" << port);
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        auto& runtime = *env.Runtime;
        const ui32 group = CreateS3VirtualGroup(env, settings);
        const auto edge = runtime.AllocateEdgeActor(1);
        const auto agent = ConnectToVirtualGroupAgent(env, edge, group);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, group, id, "ack-data", true);

        // Both endpoints address the same HTTP server. BSC still requires an explicit acknowledgement.
        const TString endpoint = TStringBuilder() << "127.0.0.1:" << port;
        settings.MutableSettings()->SetEndpoint(endpoint);
        const auto denied = TryReconfigureS3Group(env, settings);
        UNIT_ASSERT(!denied.GetSuccess());
        UNIT_ASSERT_STRING_CONTAINS(denied.GetErrorDescription(), "ConfirmS3RouteChange");
        bool reconnected = false;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() == agent && ev->GetTypeRewrite() == TEvBlobDepot::EvRegisterAgentResult) {
                const auto& applied = ev->Get<TEvBlobDepot::TEvRegisterAgentResult>()->Record.GetS3BackendSettings();
                reconnected = applied.GetSettings().GetEndpoint() == endpoint;
            }
            return true;
        };
        const auto accepted = TryReconfigureS3Group(env, settings, true /*confirmRouteChange*/);
        UNIT_ASSERT_C(accepted.GetSuccess(), accepted.GetErrorDescription());
        WaitForS3Condition(env, [&] { return reconnected; });
        runtime.FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id, 0, 0, true), "ack-data");
    }

    Y_UNIT_TEST(S3WrongBucketDoesNotDeleteForeignObjects) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        const auto group = CreateS3VirtualGroup(env, "source", nullptr, "archive");
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, group, id, "original");

        auto& foreign = Singleton<TFakeExternalStorage>()->MutableBucket("foreign");
        const TString key = TS3Locator{.Generation = 1, .KeyId = 2}.MakeObjectName("archive/vg");
        foreign.PutObject(key, "foreign-data");
        for (bool confirm : {false, true}) {
            for (const auto& settings : {MakeS3Settings("foreign", nullptr, "archive"),
                    MakeS3Settings("source", nullptr, "another"), MakeS3Settings("source")}) {
                const auto result = TryReconfigureS3Group(env, settings, confirm);
                UNIT_ASSERT(!result.GetSuccess());
                UNIT_ASSERT_STRING_CONTAINS(result.GetErrorDescription(), "S3 bucket or key prefix");
            }
        }

        RebootBlobDepotTablet(env, WaitForS3VirtualGroup(env, group));
        const auto reader = env.Runtime->AllocateEdgeActor(2);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, group, id), "original");
        UNIT_ASSERT_VALUES_EQUAL(foreign.GetObject(key).value(), "foreign-data");
    }

    Y_UNIT_TEST(ClearingS3SettingsDisablesBackend) {
        TEnvironmentSetup env(MakeCoolingTestSettings());
        const TString bucket = "misspelled-bucket";
        const auto group = CreateS3VirtualGroup(env, bucket);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const auto agent = ConnectToVirtualGroupAgent(env, edge, group);
        const NKikimrBlobDepot::TS3BackendSettings disabled;
        bool registeredWithoutS3 = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfig) {
                UNIT_ASSERT(!ev->Get<TEvBlobDepot::TEvApplyConfig>()->Record.GetConfig().HasS3BackendSettings());
            } else if (ev->GetTypeRewrite() == TEvBlobDepot::EvRegisterAgentResult && ev->GetRecipientRewrite() == agent) {
                const auto& config = ev->Get<TEvBlobDepot::TEvRegisterAgentResult>()->Record;
                registeredWithoutS3 = !config.HasS3BackendSettings();
            }
            return true;
        };
        ReconfigureS3Group(env, disabled);
        WaitForS3Condition(env, [&] { return registeredWithoutS3; });
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, group, id, "new-data");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id), "new-data");
        UNIT_ASSERT_VALUES_EQUAL(Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket(bucket).GetSize(), 0);
        env.Runtime->FilterFunction = {};
        ReconfigureS3Group(env, disabled);
    }

    void ReattachS3Group(TEnvironmentSetup& env, const NKikimrBlobDepot::TS3BackendSettings& settings) {
        bool attached = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenAcquireBlobDepotS3Router) {
                const auto& msg = *ev->Get<NStorage::TEvNodeWardenAcquireBlobDepotS3Router>();
                attached |= msg.Settings.GetSettings().GetBucket() == settings.GetSettings().GetBucket();
            }
            return true;
        };
        ReconfigureS3Group(env, settings);
        WaitForS3Condition(env, [&] { return attached; });
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(S3DestinationCorrectionRequiresTabletConfirmation) {
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        const auto group = CreateS3VirtualGroup(env, "misspelled");
        const auto corrected = MakeS3Settings("correct", nullptr, "archive");
        UNIT_ASSERT(!TryReconfigureS3Group(env, corrected).GetSuccess());

        // A tablet predating the empty check acknowledges removal without confirming that S3 is unused.
        size_t replies = 0;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfigResult) {
                auto& record = ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record;
                UNIT_ASSERT(record.GetS3Empty());
                if (++replies == 1) {
                    record.ClearS3Empty();
                }
            }
            return true;
        };
        ReconfigureS3Group(env, {});
        WaitForS3Condition(env, [&] { return replies == 1; });
        UNIT_ASSERT(!TryReconfigureS3Group(env, corrected).GetSuccess());

        ReconfigureS3Group(env, {});
        WaitForS3Condition(env, [&] { return replies == 2; });
        env.Runtime->FilterFunction = {};
        ReattachS3Group(env, corrected);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, group, id, "new-data");
        const auto& bucket = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket("correct");
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        UNIT_ASSERT(bucket.GetObjectKeys().front().StartsWith("archive/vg/"));
    }

    void DetachS3WithPendingWork(TEnvironmentSetup& env) {
        bool checked = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfigResult) {
                const auto& record = ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record;
                UNIT_ASSERT(record.HasS3Empty() && !record.GetS3Empty());
                checked = true;
            }
            return true;
        };
        ReconfigureS3Group(env, {});
        WaitForS3Condition(env, [&] { return checked; });
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST_TWIN(DetachedS3KeepsDestination, unfinishedPut) {
        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const auto settings = MakeS3Settings("source", &async, "archive");
        const auto group = CreateS3VirtualGroup(env, settings);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        if (unfinishedPut) {
            DelayCoolingPut(env, edge, group, id, "original");
        } else {
            PutToS3VirtualGroup(env, edge, group, id, "original");
            WaitForPublishedS3Range(env, edge, group, id, id);
        }

        DetachS3WithPendingWork(env);
        if (unfinishedPut) {
            UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(env, WaitForS3VirtualGroup(env, group)), 1);
        }
        env.RebootTablet(MakeBSControllerID());
        UNIT_ASSERT(!TryReconfigureS3Group(env, MakeS3Settings("other", &async, "archive"), true).GetSuccess());
        UNIT_ASSERT(!TryReconfigureS3Group(env, MakeS3Settings("source", &async), true).GetSuccess());
        auto rerouted = settings;
        rerouted.MutableSettings()->SetRegion("another-region");
        UNIT_ASSERT(!TryReconfigureS3Group(env, rerouted).GetSuccess());
        ReattachS3Group(env, settings);
        const auto reader = env.Runtime->AllocateEdgeActor(2);
        WaitForPublishedS3Range(env, reader, group, id, id);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, group, id), "original");
    }

    Y_UNIT_TEST(DetachedS3KeepsDestinationUntilTrashIsCollected) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        const auto group = CreateS3VirtualGroup(env, "source");
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, group, id, "original");
        bool deleting = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDeleteObjectRequest::EventType) {
                deleting = true;
                return false;
            }
            return true;
        };
        CollectS3GroupThrough(env, edge, group, id);
        WaitForS3Condition(env, [&] { return deleting; });
        DetachS3WithPendingWork(env);
        UNIT_ASSERT(!TryReconfigureS3Group(env, MakeS3Settings("foreign")).GetSuccess());
        ReconfigureS3Group(env, MakeS3Settings("source"));
        const auto& source = Singleton<TFakeExternalStorage>()->GetBucket("source");
        WaitForS3Condition(env, [&] { return !source.GetSize(); });
    }

    Y_UNIT_TEST(AsyncS3AppliesLatestBackendConfiguration) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const TString bucket = "s3-config-source";
        const auto group = CreateS3VirtualGroup(env, bucket, &async, "archive");
        const auto tablet = WaitForS3VirtualGroup(env, group);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, group, id, "original");
        WaitForPublishedS3Range(env, edge, group, id, id);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id), "original");
        const auto& source = Singleton<TFakeExternalStorage>()->GetBucket(bucket);
        UNIT_ASSERT_VALUES_EQUAL(source.GetSize(), 1);
        const TString key = source.GetObjectKeys().front();
        auto settings = MakeS3Settings(bucket, &async, "/archive//");
        settings.MutableSettings()->SetRegion("destination-region");
        bool acquired = false;
        bool readOriginalKey = false;
        std::unique_ptr<IEventHandle> earlierConfig;
        ui32 configNode = 0;
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (!configNode && ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfig) {
                configNode = node;
                earlierConfig = std::move(ev);
                return false;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenAcquireBlobDepotS3Router) {
                const auto& msg = *ev->Get<NStorage::TEvNodeWardenAcquireBlobDepotS3Router>();
                acquired |= msg.TabletId == tablet && msg.Settings.GetSettings().GetBucket() == bucket &&
                    msg.Settings.GetSettings().GetRegion() == "destination-region";
            } else if (ev->GetTypeRewrite() == TEvGetObjectRequest::EventType) {
                readOriginalKey |= TStringBuf(ev->Get<TEvGetObjectRequest>()->GetRequest().GetKey().c_str()) == key;
            }
            return true;
        };
        // The earlier credential rotation is already committed at BSC, but has not reached the tablet yet.
        auto credentials = MakeS3Settings(bucket, &async, "archive");
        credentials.MutableSettings()->SetAccessKey("rotated");
        ReconfigureS3Group(env, credentials);
        WaitForS3Condition(env, [&] { return bool(earlierConfig); });
        const auto confirmed = TryReconfigureS3Group(env, settings, true /*confirmRouteChange*/);
        UNIT_ASSERT_C(confirmed.GetSuccess(), confirmed.GetErrorDescription());
        env.Runtime->Send(std::move(earlierConfig), configNode);
        WaitForS3Condition(env, [&] { return acquired; });
        const auto reader = env.Runtime->AllocateEdgeActor(2);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, group, id), "original");
        UNIT_ASSERT(readOriginalKey);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(AsyncS3PacksAndRepacks) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(16);
        const TString bucketName = "async-pack-and-repack";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto& bucket = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket(bucketName);
        const ui64 tabletId = 100500;
        const TLogoBlobID large(tabletId, 1, 1, 0, 8, 0);
        const TLogoBlobID middle(tabletId, 1, 2, 0, 4, 0);
        const TLogoBlobID small(tabletId, 1, 3, 0, 4, 0);
        const auto writer = env.Runtime->AllocateEdgeActor(1);
        const auto reader = env.Runtime->AllocateEdgeActor(2);
        const auto checker = env.Runtime->AllocateEdgeActor(3);

        PutToS3VirtualGroup(env, writer, groupId, large, "abcdefgh");
        PutToS3VirtualGroup(env, writer, groupId, middle, "ijkl");
        PutToS3VirtualGroup(env, writer, groupId, small, "wxyz");
        WaitForPublishedS3Range(env, reader, groupId, large, small);
        const auto objects = bucket.GetObjectKeys();
        UNIT_ASSERT_VALUES_EQUAL(objects.size(), 1);
        const auto packed = bucket.GetObject(objects.front());
        UNIT_ASSERT(packed);
        UNIT_ASSERT_VALUES_EQUAL(*packed, "abcdefghijklwxyz");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, large), "abcdefgh");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, small, 1, 2), "xy");
        UNIT_ASSERT_VALUES_EQUAL(CheckS3VirtualGroupIntegrity(env, checker, groupId, small), NKikimrProto::OK);

        auto s3 = MakeS3Settings(bucketName, &async);
        s3.MutableSettings()->SetEndpoint("another.fake");
        const auto redirected = TryReconfigureS3Group(env, s3);
        UNIT_ASSERT_C(!redirected.GetSuccess(), "reconfiguration redirected existing objects to another S3 endpoint");
        UNIT_ASSERT_C(TStringBuf(redirected.GetErrorDescription()).Contains("configured S3 route"), redirected.DebugString());

        CollectS3GroupThrough(env, writer, groupId, large);
        env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        UNIT_ASSERT(bucket.GetObject(objects.front())); // Exactly 50% is still live.

        // Stall the first repack read at router ingress and let the next uploader retry it.
        const auto tablet = WaitForS3VirtualGroup(env, groupId);
        Aws::Http::ContinueRequestHandler canContinue;
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvGetObjectRequest::EventType && IsBlobDepotRouterRequest(*env.Runtime, *ev, tablet)) {
                const auto& get = *ev->Get<TEvGetObjectRequest>();
                const auto context = std::dynamic_pointer_cast<TS3GetContext>(get.GetRequestContext());
                UNIT_ASSERT(context && context->Source == TS3GetContext::ESource::Cooling);
                const auto now = env.Runtime->GetNode(node)->ActorSystem->Monotonic();
                UNIT_ASSERT_VALUES_EQUAL(context->Deadline - now, TDuration::Minutes(2));
                canContinue = get.GetRequest().GetContinueRequestHandler();
                UNIT_ASSERT(canContinue && canContinue(nullptr));
                return false;
            }
            return true;
        };
        CollectS3GroupThrough(env, writer, groupId, middle);
        WaitForS3Condition(env, [&] { return bool(canContinue); });
        env.Runtime->FilterFunction = {};
        WaitForS3Condition(env, [&] { return !canContinue(nullptr); }, TDuration::Minutes(3));
        WaitForS3Condition(env, [&] { return bucket.GetSize() == 1 && !bucket.GetObject(objects.front()); });
        const auto compacted = bucket.GetObjectKeys();
        UNIT_ASSERT_VALUES_EQUAL(compacted.size(), 1);
        const auto remaining = bucket.GetObject(compacted.front());
        UNIT_ASSERT(remaining);
        UNIT_ASSERT_VALUES_EQUAL(*remaining, "wxyz");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, small), "wxyz");
        UNIT_ASSERT_VALUES_EQUAL(CheckS3VirtualGroupIntegrity(env, checker, groupId, small), NKikimrProto::OK);
    }

    Y_UNIT_TEST(AsyncS3ConcurrentRepacksRespectGarbageCollection) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        const TString bucketName = "concurrent-cold-repacks";
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(64);
        async.SetRepackBelowLivePercent(0);
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto& bucket = Singleton<TFakeExternalStorage>()->GetBucket(bucketName);
        const auto edge = runtime.AllocateEdgeActor(1);
        const ui64 tabletId = 100500;
        const auto small = [&](ui32 i) { return TLogoBlobID(tabletId, 1, 2 + i, 0, 5, 0); };
        const auto body = [](ui32 i) { return TString(5, 'a' + i); };
        auto writePack = [&](ui32 first, ui32 count) {
            const ui32 fillerSize = async.GetTargetObjectBytes() - 5 * count;
            const TLogoBlobID filler(tabletId, 1, 1, 0, fillerSize, first);
            PutToS3VirtualGroup(env, edge, groupId, filler, TString(fillerSize, 'x'));
            for (ui32 i = first; i < first + count; ++i) {
                PutToS3VirtualGroup(env, edge, groupId, small(i), body(i));
            }
            WaitForPublishedS3Range(env, edge, groupId, small(first), small(first + count - 1));
            return filler;
        };
        writePack(0, 3);
        const auto lastFiller = writePack(3, 2);
        const auto originals = bucket.GetObjectKeys();
        UNIT_ASSERT_VALUES_EQUAL(originals.size(), 2);
        const auto remainingOriginals = [&] {
            return std::ranges::count_if(originals, [&](const TString& key) { return bucket.GetObject(key).has_value(); });
        };
        CollectS3GroupThrough(env, edge, groupId, lastFiller);
        env.Sim(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(remainingOriginals(), 2); // Repacking is disabled.

        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> replies;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPutObjectResponse::EventType) {
                replies.emplace_back(node, std::move(ev));
                return false;
            }
            return true;
        };
        async.SetTargetObjectBytes(11); // The third 5-byte key must be retried in the next pack.
        async.SetRepackBelowLivePercent(50);
        async.SetUploadPutsInFlight(3);
        ReconfigureS3Group(env, MakeS3Settings(bucketName, &async));
        WaitForS3Condition(env, [&] { return replies.size() == 3; });
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 5);
        // At least one replacement combines live ranges from both original objects.
        UNIT_ASSERT(std::ranges::any_of(bucket.GetObjectKeys(), [&](const TString& key) {
            const auto data = bucket.GetObject(key);
            return data && data->find_first_of("abc") != TString::npos && data->find_first_of("de") != TString::npos;
        }));
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, groupId, small(1)), body(1));
        CollectS3GroupThrough(env, edge, groupId, small(0));
        UNIT_ASSERT_VALUES_EQUAL(remainingOriginals(), 2);
        runtime.FilterFunction = {};
        for (auto& [node, reply] : replies) {
            runtime.Send(std::move(reply), node);
        }
        WaitForS3Condition(env, [&] { return remainingOriginals() == 0; });
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 3);
        const auto reader = runtime.AllocateEdgeActor(2);
        SendTEvGet(env, reader, groupId, small(0));
        const auto missing = CaptureTEvGetResult(env, reader, false);
        UNIT_ASSERT_VALUES_EQUAL(missing->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(missing->Get()->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL(missing->Get()->Responses[0].Status, NKikimrProto::NODATA);
        const auto checkSurvivors = [&](TActorId client) {
            for (ui32 i = 1; i < 5; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, client, groupId, small(i)), body(i));
            }
        };
        checkSurvivors(edge);

        // A fresh agent must be able to resolve the repacked ranges from the recovered mappings.
        RebootBlobDepotTablet(env, WaitForS3VirtualGroup(env, groupId));
        const auto fresh = runtime.AllocateEdgeActor(3);
        checkSurvivors(fresh);
        CollectS3GroupThrough(env, fresh, groupId, small(4));
        WaitForS3Condition(env, [&] { return bucket.GetSize() == 0; });
    }

    Y_UNIT_TEST(AsyncS3RejectsLimitsBelowOneMaximumWrite) {
        TEnvironmentSetup env(MakeCoolingTestSettings());
        const TString bucket = "async-write-limit";
        CreateS3VirtualGroup(env, bucket);
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetMaxPendingBytes(MaxWriteCreditBytes - 1);
        const auto rejected = TryReconfigureS3Group(env, MakeS3Settings(bucket, &async));
        UNIT_ASSERT(!rejected.GetSuccess());
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetErrorDescription(), "maximum-sized blob");
        async.SetMaxPendingBytes(MaxWriteCreditBytes);
        ReconfigureS3Group(env, MakeS3Settings(bucket, &async));
    }

    Y_UNIT_TEST(AsyncS3CoolsBelowThrottleStart) {
        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetMaxPendingBytes(MaxWriteCreditBytes);
        async.SetHotTargetBytes(32);
        async.SetThrottleStartBytes(16);
        async.SetThrottleMaxBytesPerSecond(64);
        async.SetTargetObjectBytes(16);
        const ui32 group = CreateS3VirtualGroup(env, "throttle-target", &async);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 16, 0);
        const TString data(16, 'x');
        PutToS3VirtualGroup(env, edge, group, id, data);
        WaitForPublishedS3Range(env, edge, group, id, id);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id), data);
    }

    Y_UNIT_TEST(AsyncS3AdmissionWaitsForDurableMapping) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetMaxPendingBytes(MaxWriteCreditBytes);
        async.SetHotTargetBytes(8);
        async.SetTargetObjectBytes(MaxBlobSize);
        const TString bucketName = "async-admission";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto tablet = WaitForS3VirtualGroup(env, groupId);
        const auto& bucket = Singleton<TFakeExternalStorage>()->GetBucket(bucketName);
        const auto first = env.Runtime->AllocateEdgeActor(1);
        const auto second = env.Runtime->AllocateEdgeActor(2);
        const TString firstValue(MaxBlobSize, 'h');
        const TString waitingValue(32, 'w');
        const TLogoBlobID firstId(100500, 1, 1, 0, firstValue.size(), 0);
        const TLogoBlobID finiteHead(100500, 1, 2, 0, waitingValue.size(), 0);
        const TLogoBlobID unlimitedHead(100500, 1, 3, 0, waitingValue.size(), 0);
        const TLogoBlobID finiteTail(100500, 1, 4, 0, waitingValue.size(), 0);

        std::unique_ptr<IEventHandle> uploadReply;
        ui32 uploadReplyNode = 0;
        ui32 uploadRequests = 0;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPutObjectRequest::EventType && IsBlobDepotRouterRequest(*env.Runtime, *ev, tablet)) {
                ++uploadRequests;
            } else if (ev->GetTypeRewrite() == TEvPutObjectResponse::EventType && !uploadReply) {
                uploadReplyNode = nodeId;
                uploadReply = std::move(ev);
                return false;
            }
            return true;
        };

        PutToS3VirtualGroup(env, first, groupId, firstId, firstValue);
        WaitForS3Condition(env, [&] { return bool(uploadReply); });
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, second, groupId, firstId, 0, 8), firstValue.substr(0, 8));

        auto send = [&](TLogoBlobID id, TInstant deadline) {
            env.Runtime->WrapInActorContext(second, [&] {
                SendToBSProxy(second, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, waitingValue, deadline));
            });
        };
        auto wait = [&](TDuration timeout) {
            return env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(second, false, env.Runtime->GetClock() + timeout);
        };
        auto expectTimeout = [&](TLogoBlobID id) {
            const auto result = wait(TDuration::Seconds(4));
            UNIT_ASSERT(result);
            UNIT_ASSERT_EQUAL(result->Get()->Id, id);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::TIMEOUT, result->Get()->ToString());
        };

        send(finiteHead, env.Runtime->GetClock() + TDuration::Seconds(2));
        UNIT_ASSERT(!wait(TDuration::MilliSeconds(200)));
        expectTimeout(finiteHead);

        send(unlimitedHead, TInstant::Max());
        send(finiteTail, env.Runtime->GetClock() + TDuration::Seconds(2));
        expectTimeout(finiteTail);

        // A slow successful PUT keeps its slot and hot-write charge until it can publish.
        UNIT_ASSERT(!wait(TDuration::Seconds(320)));
        UNIT_ASSERT_VALUES_EQUAL(uploadRequests, 1);
        env.Runtime->FilterFunction = {};
        env.Runtime->Send(uploadReply.release(), uploadReplyNode);

        const auto put = wait(TDuration::Seconds(10));
        UNIT_ASSERT(put);
        UNIT_ASSERT_EQUAL(put->Get()->Id, unlimitedHead);
        UNIT_ASSERT_VALUES_EQUAL_C(put->Get()->Status, NKikimrProto::OK, put->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, second, groupId, firstId, 0, 8), firstValue.substr(0, 8));
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, second, groupId, unlimitedHead), waitingValue);
    }

    Y_UNIT_TEST(AsyncS3TimedOutPutReleasesCreditAndCollectsLateObject) {
        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetMaxPendingBytes(MaxWriteCreditBytes);
        async.SetTargetObjectBytes(MaxBlobSize);
        const TString bucketName = "async-put-timeout";
        const auto group = CreateS3VirtualGroup(env, bucketName, &async);
        const auto tablet = WaitForS3VirtualGroup(env, group);
        const auto writer = env.Runtime->AllocateEdgeActor(1);
        const auto waiter = env.Runtime->AllocateEdgeActor(2);
        const TString body(MaxBlobSize, 'h');
        // The credit ceiling includes room for a footer, even when this data channel omits it.
        const TString waitingBody(MaxWriteCreditBytes - body.size() + 1, 'w');
        const TLogoBlobID hot(100500, 1, 1, 0, body.size(), 0);
        const TLogoBlobID next(100500, 1, 2, 0, waitingBody.size(), 0);
        const auto delayed = DelayCoolingPut(env, writer, group, hot, body);
        env.Runtime->WrapInActorContext(waiter, [&] {
            SendToBSProxy(waiter, group, NActors::NewEvent<TEvBlobStorage::TEvPut>(next, waitingBody, TInstant::Max()));
        });
        auto wait = [&](TDuration duration) {
            return env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(waiter, false,
                env.Runtime->GetClock() + duration);
        };
        UNIT_ASSERT(!wait(TDuration::Seconds(1)));
        const auto reply = wait(TDuration::Minutes(11));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_EQUAL(reply->Get()->Id, next);
        UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Status, NKikimrProto::OK, reply->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(env, tablet), 1);

        auto& bucket = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->MutableBucket(bucketName);
        bucket.PutObject(delayed.Key, delayed.Body);
        WaitForS3Condition(env, [&] { return !bucket.GetObject(delayed.Key); });
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, writer, group, hot, 0, 4), "hhhh");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, waiter, group, next), waitingBody);
    }

    Y_UNIT_TEST(AsyncS3ReplayDuringRecoveryPreservesSibling) {
        using namespace NWrappers::NExternalStorage;

        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(16);
        const TString bucketName = "async-replay-during-recovery";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto tabletId = TryGetBlobDepotTabletId(env, groupId);
        UNIT_ASSERT(tabletId);
        const auto& bucket = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket(bucketName);
        const TLogoBlobID first(100500, 1, 1, 0, 8, 0);
        const TLogoBlobID second(100500, 1, 2, 0, 8, 0);
        const auto writer = runtime.AllocateEdgeActor(1);
        const auto replayer = runtime.AllocateEdgeActor(2);
        const auto reader = runtime.AllocateEdgeActor(3);

        PutToS3VirtualGroup(env, writer, groupId, first, "abcdefgh");
        PutToS3VirtualGroup(env, writer, groupId, second, "ijklmnop");
        WaitForS3Condition(env, [&] { return bucket.GetSize() == 1; });

        const auto packedResolve = WaitForPublishedS3Range(env, reader, groupId, first, second);
        UNIT_ASSERT_VALUES_EQUAL(packedResolve.ResolvedKeysSize(), 2);
        const auto& firstLink = packedResolve.GetResolvedKeys(0).GetValueChain(0);
        const auto& secondLink = packedResolve.GetResolvedKeys(1).GetValueChain(0);
        const auto locator = TS3Locator::FromProto(firstLink.GetS3Locator());
        UNIT_ASSERT(locator == TS3Locator::FromProto(secondLink.GetS3Locator()));
        UNIT_ASSERT_VALUES_EQUAL(locator.Len, 16);
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        const auto packed = bucket.GetObjectKeys().front();
        UNIT_ASSERT(packed.EndsWith("/" + locator.MakeObjectName({})));
        const auto object = bucket.GetObject(packed);
        UNIT_ASSERT(object);
        UNIT_ASSERT_VALUES_EQUAL(*object, "abcdefghijklmnop");

        const TLogoBlobID single(first.TabletID(), 1, 3, 0, 16, 0);
        const TString singleBody(16, 's');
        PutToS3VirtualGroup(env, writer, groupId, single, singleBody);
        WaitForPublishedS3Range(env, reader, groupId, single, single);
        const auto keys = bucket.GetObjectKeys();
        UNIT_ASSERT_VALUES_EQUAL(keys.size(), 2);
        const TString singleObject = keys.front() == packed ? keys.back() : keys.front();

        // Compact a staged cooling PUT. Recovery needs this page before scanning Data, while
        // foreground point lookups remain free to fault in exactly the rows touched by the replays.
        bool putInFlight = false;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPutObjectRequest::EventType) {
                putInFlight = true;
                return false;
            }
            return true;
        };
        const TLogoBlobID staged(first.TabletID(), 1, 4, 0, 16, 0);
        PutToS3VirtualGroup(env, writer, groupId, staged, TString(16, 'x'));
        WaitForS3Condition(env, [&] { return putInFlight; });
        const auto collection = CompactBlobDepotTable(env, *tabletId, NBlobDepot::Schema::CoolingS3Puts::TableId);
        SetDataCoolingEnabled(runtime, false);
        std::unique_ptr<IEventHandle> dataLoad;
        ui32 loadNode = 0;
        runtime.FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (!dataLoad && IsBlobDepotTablePage(*ev, collection)) {
                loadNode = nodeId;
                dataLoad = std::move(ev);
                return false;
            }
            return true;
        };
        RebootBlobDepotTablet(env, *tabletId);
        WaitForS3Condition(env, [&] { return bool(dataLoad); });

        // Both objects lose their only loaded reference. The shared pack still has an unloaded sibling.
        PutToS3VirtualGroup(env, replayer, groupId, first, "abcdefgh");
        PutToS3VirtualGroup(env, replayer, groupId, single, singleBody);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, replayer, groupId, first), "abcdefgh");
        UNIT_ASSERT(bucket.GetObject(packed));
        UNIT_ASSERT(bucket.GetObject(singleObject));

        // Crash before deferred reference checks can complete. Block the scanner on restart so
        // collection of the single-owner object must come from the durable candidate.
        runtime.FilterFunction = [](ui32, std::unique_ptr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() != TEvListObjectsRequest::EventType;
        };
        RebootBlobDepotTablet(env, *tabletId);
        runtime.Send(std::move(dataLoad), loadNode);
        WaitForS3Condition(env, [&] { return !bucket.GetObject(singleObject); });
        const auto newReader = runtime.AllocateEdgeActor(4);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, newReader, groupId, second), "ijklmnop");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, newReader, groupId, single), singleBody);
        UNIT_ASSERT(bucket.GetObject(packed));
        runtime.FilterFunction = {};
    }

    Y_UNIT_TEST(AsyncS3RestartsBeforePublishing) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const TString bucketName = "async-restart";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto tabletId = TryGetBlobDepotTabletId(env, groupId);
        UNIT_ASSERT(tabletId);
        const auto& bucket = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket(bucketName);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);

        Aws::Http::ContinueRequestHandler canContinue;
        bool held = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            // Observe the uploader's cancellation at router ingress. The forwarded SDK callback
            // owns the physical slot and is released when the fake storage finishes its PUT.
            if (ev->GetTypeRewrite() == TEvPutObjectRequest::EventType && IsBlobDepotRouterRequest(*env.Runtime, *ev, *tabletId)) {
                canContinue = ev->Get<TEvPutObjectRequest>()->GetRequest().GetContinueRequestHandler();
            } else if (ev->GetTypeRewrite() == TEvPutObjectResponse::EventType) {
                held = true;
                return false;
            }
            return true;
        };
        PutToS3VirtualGroup(env, edge, groupId, id, "abcdefgh");
        WaitForS3Condition(env, [&] { return held; });
        UNIT_ASSERT(canContinue && canContinue(nullptr));
        const auto unpublished = bucket.GetObjectKeys();
        UNIT_ASSERT_VALUES_EQUAL(unpublished.size(), 1);

        env.Runtime->FilterFunction = {};
        RebootBlobDepotTablet(env, *tabletId);
        UNIT_ASSERT(!canContinue(nullptr));
        WaitForS3Condition(env, [&] { return bucket.GetSize() == 1 && !bucket.GetObject(unpublished.front()); });

        UNIT_ASSERT(!bucket.GetObject(unpublished.front()));
        const auto objects = bucket.GetObjectKeys();
        UNIT_ASSERT_VALUES_EQUAL(objects.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, groupId, id), "abcdefgh");
    }

    Y_UNIT_TEST(AsyncS3RecoversStagedPutBeforeColdDataScan) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const TString bucketName = "async-staged-put-cold-recovery";
        const auto group = CreateS3VirtualGroup(env, bucketName, &async);
        const auto tablet = WaitForS3VirtualGroup(env, group);
        const auto edge = runtime.AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        auto& bucket = Singleton<TFakeExternalStorage>()->MutableBucket(bucketName);

        const auto [lateKey, lateBody] = DelayCoolingPut(env, edge, group, id, "abcdefgh");
        // The staged PUT fits in the last migration batch. Data precharge in the
        // next phase must fault on a real page and restart its transaction.
        const auto collection = CompactBlobDepotTable(env, tablet, NBlobDepot::Schema::Data::TableId);
        SetDataCoolingEnabled(runtime, false);
        bool dataPageRead = false;
        bool probed = false;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            dataPageRead |= IsBlobDepotTablePage(*ev, collection);
            if (ev->GetTypeRewrite() == TEvHeadObjectRequest::EventType) {
                const auto& request = ev->Get<TEvHeadObjectRequest>()->GetRequest();
                probed |= TStringBuf(request.GetKey().c_str()) == lateKey;
            }
            // Only the recovered watch can discover the late object.
            return ev->GetTypeRewrite() != TEvListObjectsRequest::EventType;
        };
        RebootBlobDepotTablet(env, tablet);
        WaitForS3Condition(env, [&] { return dataPageRead && probed; });
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(env, tablet), 1);

        RebootBlobDepotTablet(env, tablet);
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(env, tablet), 1);
        bucket.PutObject(lateKey, lateBody);
        WaitForS3Condition(env, [&] { return !bucket.GetObject(lateKey); });
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id), "abcdefgh");
        runtime.FilterFunction = {};
    }

    void CheckAbandonedSyncPutCleanup(bool restartTablet) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        const TString bucketName = "sync-abandoned-put";
        const ui32 group = CreateS3VirtualGroup(env, bucketName);
        const ui64 tablet = WaitForS3VirtualGroup(env, group);
        SetDataCoolingEnabled(runtime, false);

        const auto writer = runtime.AllocateEdgeActor(1);
        const auto agent = ConnectToVirtualGroupAgent(env, writer, group);
        const TLogoBlobID live(100500, 1, 1, 0, 4, 0);
        PutToS3VirtualGroup(env, writer, group, live, "live");
        auto& bucket = Singleton<TFakeExternalStorage>()->MutableBucket(bucketName);
        const auto liveKey = bucket.GetObjectKeys().front();

        TString key, body;
        TActorId pipe, deleter;
        bool firstDeleteCompleted = false;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            const auto type = ev->GetTypeRewrite();
            if (type == TEvBlobDepot::EvPrepareWriteS3Result && ev->Recipient == agent) {
                pipe = ev->Sender;
            } else if (type == TEvPutObjectRequest::EventType && key.empty()) {
                const auto& put = *ev->Get<TEvPutObjectRequest>();
                key = put.GetRequest().GetKey();
                body = put.Body;
                return false;
            } else if (type == TEvDeleteObjectRequest::EventType && IsBlobDepotRouterRequest(runtime, *ev, tablet) &&
                    TString(ev->Get<TEvDeleteObjectRequest>()->GetRequest().GetKey()) == key) {
                deleter = ev->Sender;
            } else if (type == TEvDeleteObjectResponse::EventType && deleter && ev->GetRecipientRewrite() == deleter) {
                firstDeleteCompleted |= ev->Get<TEvDeleteObjectResponse>()->IsSuccess();
            }
            return true;
        };

        const TLogoBlobID abandoned(100500, 1, 2, 0, 4, 0);
        runtime.WrapInActorContext(writer, [&] {
            SendToBSProxy(writer, group, NActors::NewEvent<TEvBlobStorage::TEvPut>(abandoned, "late", TInstant::Max()));
        });
        WaitForS3Condition(env, [&] { return !key.empty() && pipe; });
        UNIT_ASSERT_VALUES_EQUAL(body, "late");
        UNIT_ASSERT(key != liveKey);
        UNIT_ASSERT(!bucket.GetObject(key));
        if (restartTablet) {
            RebootBlobDepotTablet(env, tablet);
        } else {
            runtime.Send(IEventHandle::Create(pipe, writer, new TEvents::TEvPoisonPill), writer.NodeId());
        }
        WaitForS3Condition(env, [&] { return firstDeleteCompleted; });

        bucket.PutObject(key, body);
        WaitForS3Condition(env, [&] { return !bucket.GetObject(key); }, TDuration::Minutes(2));
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, runtime.AllocateEdgeActor(2), group, live), "live");
        runtime.FilterFunction = {};
    }

    Y_UNIT_TEST(SyncS3CollectsLatePutAfterAgentDisconnect) {
        CheckAbandonedSyncPutCleanup(false);
    }

    Y_UNIT_TEST(SyncS3RecoversAndCollectsUnfinishedPut) {
        CheckAbandonedSyncPutCleanup(true);
    }

    Y_UNIT_TEST(AsyncS3CollectsLatePutByExactKey) {
        using namespace NWrappers::NExternalStorage;

        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const TString bucketName = "async-late-put";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto tabletId = TryGetBlobDepotTabletId(env, groupId);
        UNIT_ASSERT(tabletId);
        auto& bucket = Singleton<TFakeExternalStorage>()->MutableBucket(bucketName);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID first(100500, 1, 1, 0, 8, 0);
        const TLogoBlobID second(100500, 1, 2, 0, 8, 0);

        PutToS3VirtualGroup(env, edge, groupId, first, "abcdefgh");
        WaitForS3Condition(env, [&] { return bucket.GetSize() == 1; });
        const TString liveKey = bucket.GetObjectKeys().front();
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, groupId, first), "abcdefgh");
        RebootBlobDepotTablet(env, *tabletId);

        TString lateKey;
        TString lateBody;
        bool recoveryProbed = false;
        bool changingMode = false;
        bool modeChangeApplied = false;
        TActorId startupScanner;
        bool startupScanCompleted = false;
        bool sawSecondPage = false;
        ui32 postStartupLists = 0;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvPutObjectRequest::EventType:
                    if (lateKey.empty()) {
                        const auto& put = *ev->Get<TEvPutObjectRequest>();
                        lateKey = put.GetRequest().GetKey();
                        lateBody = put.Body;
                        return false;
                    }
                    break;
                case TEvHeadObjectRequest::EventType: {
                    const auto& head = ev->Get<TEvHeadObjectRequest>()->GetRequest();
                    recoveryProbed |= !lateKey.empty() && TStringBuf(head.GetKey().c_str()) == lateKey;
                    break;
                }
                case TEvBlobDepot::EvApplyConfigResult:
                    modeChangeApplied |= changingMode &&
                        ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record.GetTabletId() == *tabletId;
                    break;
                case TEvListObjectsRequest::EventType: {
                    auto& list = ev->Get<TEvListObjectsRequest>()->MutableRequest();
                    if (changingMode && list.GetBucket() == bucketName) {
                        if (IsBlobDepotRouterRequest(*env.Runtime, *ev, *tabletId)) {
                            startupScanner = ev->Sender;
                        }
                        list.SetMaxKeys(1);
                        sawSecondPage |= list.GetMarker() == liveKey;
                    }
                    if (startupScanCompleted) {
                        ++postStartupLists;
                    }
                    break;
                }
                case TEvListObjectsResponse::EventType: {
                    const auto& list = *ev->Get<TEvListObjectsResponse>();
                    startupScanCompleted |= startupScanner && ev->GetRecipientRewrite() == startupScanner &&
                        list.IsSuccess() && !list.Result.GetResult().GetIsTruncated();
                    break;
                }
            }
            return true;
        };

        PutToS3VirtualGroup(env, edge, groupId, second, "ijklmnop");
        WaitForS3Condition(env, [&] { return !lateKey.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(lateBody, "ijklmnop");
        UNIT_ASSERT(liveKey < lateKey);
        UNIT_ASSERT(!bucket.GetObject(lateKey));

        RebootBlobDepotTablet(env, *tabletId);
        WaitForS3Condition(env, [&] { return recoveryProbed && bucket.GetSize() == 2; });
        UNIT_ASSERT(bucket.GetObject(liveKey));
        UNIT_ASSERT(!bucket.GetObject(lateKey));

        changingMode = true;
        ReconfigureS3Group(env, MakeS3Settings(bucketName));
        WaitForS3Condition(env, [&] { return modeChangeApplied && startupScanCompleted; });
        UNIT_ASSERT(sawSecondPage);

        // An already issued PUT and a later retry can both land after the sync-mode startup scan.
        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            bucket.PutObject(lateKey, lateBody);
            WaitForS3Condition(env, [&] { return !bucket.GetObject(lateKey); }, TDuration::Minutes(2));
        }
        env.Sim(TDuration::Minutes(16));
        UNIT_ASSERT_VALUES_EQUAL(postStartupLists, 0);
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, groupId, first), "abcdefgh");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, groupId, second), "ijklmnop");
    }

    Y_UNIT_TEST(AsyncS3GivesEachIORequestItsOwnDeadline) {
        using namespace NWrappers::NExternalStorage;

        TEnvironmentSetup env(MakeCoolingTestSettings());
        constexpr ui32 numBlobs = 17;
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(numBlobs);
        async.SetHotTargetBytes(numBlobs);
        const TString bucketName = "async-io-deadlines";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto tabletId = TryGetBlobDepotTabletId(env, groupId);
        UNIT_ASSERT(tabletId);
        const auto& bucket = Singleton<TFakeExternalStorage>()->GetBucket(bucketName);
        auto& runtime = *env.Runtime;
        const auto writer = runtime.AllocateEdgeActor(1);

        TActorId uploader;
        THashSet<ui64> delayedReads;
        bool delayedPut = false;
        bool receivedPut = false;
        runtime.FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            const auto delay = TDuration::Seconds(70);
            switch (ev->GetTypeRewrite()) {
                case TEvBlobStorage::EvGet: {
                    const auto& get = *ev->Get<TEvBlobStorage::TEvGet>();
                    if (get.GetHandleClass == NKikimrBlobStorage::EGetHandleClass::LowRead && get.QuerySize == 1 &&
                            get.Queries[0].Id.TabletID() == *tabletId) {
                        if (!uploader) {
                            uploader = ev->Sender;
                        }
                        UNIT_ASSERT_VALUES_EQUAL(ev->Sender, uploader);
                    }
                    break;
                }
                case TEvBlobStorage::EvGetResult:
                    if (uploader && ev->GetRecipientRewrite() == uploader && delayedReads.insert(ev->Cookie).second) {
                        runtime.Schedule(delay, ev.release(), nullptr, nodeId);
                        return false;
                    }
                    break;
                case TEvPutObjectResponse::EventType:
                    if (uploader && ev->GetRecipientRewrite() == uploader) {
                        if (!std::exchange(delayedPut, true)) {
                            runtime.Schedule(delay, ev.release(), nullptr, nodeId);
                            return false;
                        }
                        receivedPut = true;
                    }
                    break;
            }
            return true;
        };

        for (ui32 step = 1; step <= numBlobs; ++step) {
            PutToS3VirtualGroup(env, writer, groupId, TLogoBlobID(100500, 1, step, 0, 1, 0), "x");
        }
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 0);

        async.SetHotTargetBytes(0);
        ReconfigureS3Group(env, MakeS3Settings(bucketName, &async));

        WaitForS3Condition(env, [&] { return receivedPut; }, TDuration::Minutes(4));
        UNIT_ASSERT_VALUES_EQUAL(delayedReads.size(), numBlobs);
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        const auto object = bucket.GetObject(bucket.GetObjectKeys().front());
        UNIT_ASSERT(object);
        UNIT_ASSERT_VALUES_EQUAL(*object, TString(numBlobs, 'x'));
    }

    Y_UNIT_TEST_TWIN(AsyncS3SourceTimeoutsDoNotStarveHealthyKeys, proxyDeadline) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const TString bucketName = "async-source-timeouts";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const ui64 tabletId = WaitForS3VirtualGroup(env, groupId);
        const auto& bucket = Singleton<TFakeExternalStorage>()->GetBucket(bucketName);
        auto& runtime = *env.Runtime;
        const auto writer = runtime.AllocateEdgeActor(1);
        const TLogoBlobID first(100500, 1, 1, 0, 4, 0);
        const TLogoBlobID second(100500, 1, 2, 0, 4, 0);
        const TLogoBlobID healthy(100500, 1, 3, 0, 2, 0);

        // Stall both reads in the first pack, including any retries, but let the smaller blob through.
        THashSet<TLogoBlobID> stalled;
        runtime.FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                auto& get = *ev->Get<TEvBlobStorage::TEvGet>();
                if (get.GetHandleClass == NKikimrBlobStorage::EGetHandleClass::LowRead && get.QuerySize == 1 &&
                        get.Queries[0].Id.TabletID() == tabletId && get.Queries[0].Size == first.BlobSize()) {
                    stalled.insert(get.Queries[0].Id);
                    if (proxyDeadline) {
                        // Let the proxy deadline reach the uploader just before its own wakeup.
                        auto result = get.MakeErrorResponse(NKikimrProto::DEADLINE, "source timeout",
                            TGroupId::FromValue(GroupIDFromBlobStorageProxyID(ev->Recipient)));
                        runtime.Schedule(get.Deadline - runtime.GetClock() - TDuration::MilliSeconds(1),
                            IEventHandle::Create(ev->Sender, ev->Recipient, result.release(), 0, ev->Cookie), nullptr, nodeId);
                    }
                    return false;
                }
            }
            return true;
        };
        PutToS3VirtualGroup(env, writer, groupId, first, "abcd");
        PutToS3VirtualGroup(env, writer, groupId, second, "efgh");
        WaitForS3Condition(env, [&] { return stalled.size() == 2; });
        PutToS3VirtualGroup(env, writer, groupId, healthy, "ok");

        WaitForS3Condition(env, [&] { return bucket.GetSize() == 1; }, TDuration::Minutes(3));
        const auto object = bucket.GetObject(bucket.GetObjectKeys().front());
        UNIT_ASSERT(object);
        UNIT_ASSERT_VALUES_EQUAL(*object, "ok");

        runtime.FilterFunction = {};
        const auto reader = runtime.AllocateEdgeActor(2);
        WaitForPublishedS3Range(env, reader, groupId, first, healthy);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, first), "abcd");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, second), "efgh");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, healthy), "ok");
    }

    Y_UNIT_TEST(AsyncS3KeepsSourceBackoffThroughKeepUpdates) {
        using namespace NWrappers::NExternalStorage;

        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const TString bucketName = "async-keep-backoff";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto tabletId = TryGetBlobDepotTabletId(env, groupId);
        UNIT_ASSERT(tabletId);
        const auto& bucket = Singleton<TFakeExternalStorage>()->GetBucket(bucketName);
        auto& runtime = *env.Runtime;
        const auto edge = runtime.AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);

        std::vector<TInstant> attempts;
        TActorId uploader;
        bool injectedError = false;
        bool deleteIssued = false;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvGet) {
                const auto& get = *ev->Get<TEvBlobStorage::TEvGet>();
                if (get.GetHandleClass == NKikimrBlobStorage::EGetHandleClass::LowRead && get.QuerySize == 1 &&
                        get.Queries[0].Id.TabletID() == *tabletId && ev->Sender != uploader) {
                    uploader = ev->Sender;
                    attempts.push_back(runtime.GetClock());
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult && uploader &&
                    ev->GetRecipientRewrite() == uploader && !injectedError) {
                ev->Get<TEvBlobStorage::TEvGetResult>()->Status = NKikimrProto::ERROR;
                injectedError = true;
            } else if (ev->GetTypeRewrite() == TEvDeleteObjectRequest::EventType ||
                    ev->GetTypeRewrite() == TEvDeleteObjectsRequest::EventType) {
                deleteIssued = true;
            }
            return true;
        };

        PutToS3VirtualGroup(env, edge, groupId, id, "abcdefgh");
        WaitForS3Condition(env, [&] { return injectedError; });
        SetS3KeepFlagTwice(env, edge, groupId, id);

        WaitForS3Condition(env, [&] { return bucket.GetSize() == 1; });
        UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 2);
        UNIT_ASSERT(attempts[1] - attempts[0] >= TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, groupId, id), "abcdefgh");
        UNIT_ASSERT_C(!deleteIssued, "a failed source read requested deletion of an object it never uploaded");
    }

    void RetryFirstS3Put(IEventHandle& ev, TString& key) {
        using namespace NWrappers::NExternalStorage;
        if (ev.GetTypeRewrite() == TEvPutObjectRequest::EventType && key.empty()) {
            // The SDK copies the request before invoking its retry handler on the worker thread.
            const auto request = ev.Get<TEvPutObjectRequest>()->GetRequest();
            key = request.GetKey();
            UNIT_ASSERT(request.GetRequestRetryHandler());
            request.GetRequestRetryHandler()(request);
        }
    }

    Y_UNIT_TEST_TWIN(SyncS3CollectsRetriedPutAfterLastReference, legacyAgent) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        const TString bucketName = legacyAgent ? "sync-retired-retry-legacy" : "sync-retired-retry";
        const ui32 group = CreateS3VirtualGroup(env, bucketName);
        const ui64 tablet = WaitForS3VirtualGroup(env, group);
        SetDataCoolingEnabled(runtime, false);
        const auto edge = runtime.AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 4, 0);
        TString key;
        bool omittedRetryFlag = false;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            RetryFirstS3Put(*ev, key);
            if (legacyAgent && ev->GetTypeRewrite() == TEvBlobDepot::TEvCommitBlobSeq::EventType) {
                for (auto& item : *ev->Get<TEvBlobDepot::TEvCommitBlobSeq>()->Record.MutableItems()) {
                    if (item.HasS3Locator() && item.HasS3PutMayArriveLate()) {
                        UNIT_ASSERT(item.GetS3PutMayArriveLate());
                        item.ClearS3PutMayArriveLate();
                        omittedRetryFlag = true;
                    }
                }
            }
            return true;
        };
        PutToS3VirtualGroup(env, edge, group, id, "data");
        runtime.FilterFunction = {};
        UNIT_ASSERT(key);
        UNIT_ASSERT_VALUES_EQUAL(omittedRetryFlag, legacyAgent);
        RebootBlobDepotTablet(env, tablet);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id), "data");
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(env, tablet), 0);

        CollectS3GroupThrough(env, edge, group, id);
        auto& bucket = Singleton<TFakeExternalStorage>()->MutableBucket(bucketName);
        WaitForS3Condition(env, [&] { return !bucket.GetObject(key); });
        bucket.PutObject(key, "data");
        WaitForS3Condition(env, [&] { return !bucket.GetObject(key); });
    }

    Y_UNIT_TEST(SyncS3ReplaysRetriedPutDuringRecovery) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        SetDataCoolingEnabled(runtime, false);
        const TString bucketName = "sync-replay-during-retry-recovery";
        const ui32 group = CreateS3VirtualGroup(env, bucketName);
        const ui64 tablet = WaitForS3VirtualGroup(env, group);
        const auto writer = runtime.AllocateEdgeActor(1);
        const auto replayer = runtime.AllocateEdgeActor(2);
        const TLogoBlobID id(100500, 1, 1, 0, 4, 0);
        TString oldKey;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            RetryFirstS3Put(*ev, oldKey);
            return true;
        };
        PutToS3VirtualGroup(env, writer, group, id, "data");
        auto& bucket = Singleton<TFakeExternalStorage>()->MutableBucket(bucketName);
        UNIT_ASSERT(bucket.GetObject(oldKey));

        const auto collection = CompactBlobDepotTable(env, tablet, NBlobDepot::Schema::CoolingS3Puts::TableId);
        std::unique_ptr<IEventHandle> retryMetadata;
        ui32 loadNode = 0;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (!retryMetadata && IsBlobDepotTablePage(*ev, collection)) {
                loadNode = node;
                retryMetadata = std::move(ev);
                return false;
            }
            return true;
        };
        RebootBlobDepotTablet(env, tablet);
        WaitForS3Condition(env, [&] { return bool(retryMetadata); });
        PutToS3VirtualGroup(env, replayer, group, id, "data");

        // Only exact-key cleanup may remove the old PUT after its delayed retry lands.
        runtime.FilterFunction = [](ui32, std::unique_ptr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() != TEvListObjectsRequest::EventType;
        };
        runtime.Send(std::move(retryMetadata), loadNode);
        WaitForS3Condition(env, [&] { return !bucket.GetObject(oldKey); });
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(env, tablet), 1);
        bucket.PutObject(oldKey, "data");
        WaitForS3Condition(env, [&] { return !bucket.GetObject(oldKey); });
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, runtime.AllocateEdgeActor(3), group, id), "data");
        runtime.FilterFunction = {};
    }

    Y_UNIT_TEST_TWIN(AsyncS3CleansUpAnAmbiguousSingleAttempt, requestTimeout) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const TString bucketName = requestTimeout ? "async-put-408" : "async-put-403";
        const ui32 group = CreateS3VirtualGroup(env, bucketName, &async);
        const auto tablet = WaitForS3VirtualGroup(env, group);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        bool refused = false;
        bool cleanup = false;
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            const auto type = ev->GetTypeRewrite();
            if (!refused && type == TEvPutObjectRequest::EventType && IsBlobDepotRouterRequest(*env.Runtime, *ev, tablet)) {
                refused = true;
                Aws::Client::AWSError<Aws::S3::S3Errors> error(requestTimeout ? Aws::S3::S3Errors::REQUEST_TIMEOUT
                    : Aws::S3::S3Errors::ACCESS_DENIED, requestTimeout ? "RequestTimeout" : "AccessDenied", "failed", false);
                error.SetResponseCode(requestTimeout ? Aws::Http::HttpResponseCode::REQUEST_TIMEOUT : Aws::Http::HttpResponseCode::FORBIDDEN);
                const auto& key = ev->Get<TEvPutObjectRequest>()->GetRequest().GetKey();
                auto* reply = new TEvPutObjectResponse(TString(key.data(), key.size()), Aws::S3::S3Error(std::move(error)));
                env.Runtime->Send(IEventHandle::Create(ev->Sender, ev->GetRecipientRewrite(), reply, 0, ev->Cookie), node);
                return false;
            }
            cleanup |= type == TEvHeadObjectRequest::EventType || type == TEvDeleteObjectRequest::EventType ||
                type == TEvDeleteObjectsRequest::EventType;
            return true;
        };
        PutToS3VirtualGroup(env, edge, group, id, "abcdefgh");
        const auto& bucket = Singleton<TFakeExternalStorage>()->GetBucket(bucketName);
        WaitForS3Condition(env, [&] { return refused && bucket.GetSize() == 1 && (!requestTimeout || cleanup); });
        UNIT_ASSERT_VALUES_EQUAL(cleanup, requestTimeout);
        env.Runtime->FilterFunction = {};
        WaitForPublishedS3Range(env, edge, group, id, id);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id), "abcdefgh");
    }

    Y_UNIT_TEST(AsyncS3WatchesFailedPutAfterSdkRetry) {
        using namespace NWrappers::NExternalStorage;

        TEnvironmentSetup env(MakeCoolingTestSettings());
        const TString bucketName = "async-retried-put";
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        auto& bucket = Singleton<TFakeExternalStorage>()->MutableBucket(bucketName);

        TString failedKey;
        bool rejected = false;
        bool probed = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            RetryFirstS3Put(*ev, failedKey);
            if (ev->GetTypeRewrite() == TEvPutObjectResponse::EventType && !rejected) {
                auto& put = *ev->Get<TEvPutObjectResponse>();
                if (put.Key && *put.Key == failedKey) {
                    Aws::Client::AWSError<Aws::S3::S3Errors> error(
                        Aws::S3::S3Errors::ACCESS_DENIED, "AccessDenied", "denied", false);
                    error.SetResponseCode(Aws::Http::HttpResponseCode::FORBIDDEN);
                    put.Result = TEvPutObjectResponse::TResult(Aws::S3::S3Error(std::move(error)));
                    rejected = true;
                }
            } else if (ev->GetTypeRewrite() == TEvHeadObjectRequest::EventType) {
                probed |= ev->Get<TEvHeadObjectRequest>()->GetRequest().GetKey() == failedKey;
            }
            return true;
        };
        PutToS3VirtualGroup(env, edge, groupId, id, "abcdefgh");
        WaitForS3Condition(env, [&] { return rejected && probed && !bucket.GetObject(failedKey) && bucket.GetSize() == 1; });
        // An attempt preceding the authorization failure lands after the first cleanup.
        bucket.PutObject(failedKey, "abcdefgh");
        WaitForS3Condition(env, [&] { return !bucket.GetObject(failedKey); });
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, groupId, id), "abcdefgh");
        env.Runtime->FilterFunction = {};
    }

    struct TRetriedCoolingPut {
        TEnvironmentSetup Env{MakeCoolingTestSettings()};
        const TString BucketName = "async-retried-success";
        const TLogoBlobID Id{100500, 1, 1, 0, 8, 0};
        ui32 Group;
        TActorId Edge;
        TString Key;
        std::unique_ptr<IEventHandle> Reply;
        ui32 Node = 0;

        TRetriedCoolingPut() {
            using namespace NWrappers::NExternalStorage;
            NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
            async.SetTargetObjectBytes(8);
            Group = CreateS3VirtualGroup(Env, BucketName, &async);
            Edge = Env.Runtime->AllocateEdgeActor(1);
            CaptureRetriedPut(Id);
        }

        void CaptureRetriedPut(TLogoBlobID id) {
            using namespace NWrappers::NExternalStorage;
            Key.clear();
            Env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
                RetryFirstS3Put(*ev, Key);
                if (ev->GetTypeRewrite() == TEvPutObjectResponse::EventType) {
                    const auto& result = *ev->Get<TEvPutObjectResponse>();
                    if (result.Key && *result.Key == Key) {
                        UNIT_ASSERT(result.IsSuccess());
                        Node = node;
                        Reply = std::move(ev);
                        return false;
                    }
                }
                return true;
            };
            PutToS3VirtualGroup(Env, Edge, Group, id, "abcdefgh");
            WaitForS3Condition(Env, [&] { return bool(Reply); });
            Env.Runtime->FilterFunction = {};
        }

        void DeliverReply() {
            Env.Runtime->Send(std::move(Reply), Node);
        }

        void CheckLatePutCollected() {
            auto& bucket = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->MutableBucket(BucketName);
            WaitForS3Condition(Env, [&] { return !bucket.GetObject(Key); });
            bucket.PutObject(Key, "abcdefgh");
            WaitForS3Condition(Env, [&] { return !bucket.GetObject(Key); });
        }
    };

    Y_UNIT_TEST(DetachedS3KeepsDestinationForLatePutScan) {
        using namespace NWrappers::NExternalStorage;
        TRetriedCoolingPut f;
        f.DeliverReply();
        WaitForPublishedS3Range(f.Env, f.Edge, f.Group, f.Id, f.Id);
        const auto tablet = WaitForS3VirtualGroup(f.Env, f.Group);
        CollectS3GroupThrough(f.Env, f.Edge, f.Group, f.Id);

        // Hold the first reconciliation scan after the last exact-key watch retires.
        bool scanning = false;
        f.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvListObjectsRequest::EventType && IsBlobDepotRouterRequest(*f.Env.Runtime, *ev, tablet)) {
                scanning = true;
                return false;
            }
            return true;
        };
        WaitForS3Condition(f.Env, [&] { return scanning; }, TDuration::Minutes(65));
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(f.Env, tablet), 0);
        auto& source = Singleton<TFakeExternalStorage>()->MutableBucket(f.BucketName);
        UNIT_ASSERT_VALUES_EQUAL(source.GetSize(), 0);
        DetachS3WithPendingWork(f.Env);
        UNIT_ASSERT(!TryReconfigureS3Group(f.Env, MakeS3Settings("foreign")).GetSuccess());

        source.PutObject(f.Key, "abcdefgh");
        ReconfigureS3Group(f.Env, MakeS3Settings(f.BucketName));
        WaitForS3Condition(f.Env, [&] { return !source.GetObject(f.Key); });
    }

    Y_UNIT_TEST(AsyncS3WatchesRetriedPutAfterFailedPublication) {
        TRetriedCoolingPut f;
        // Invalidate the pack's compare-and-swap while the successful reply is still in flight.
        PutToS3VirtualGroup(f.Env, f.Edge, f.Group, f.Id, "abcdefgh");
        f.DeliverReply();
        f.CheckLatePutCollected();
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(f.Env, f.Edge, f.Group, f.Id), "abcdefgh");
    }

    Y_UNIT_TEST(AsyncS3WatchesRetriedPutAfterLastReferenceIsCollected) {
        using namespace NWrappers::NExternalStorage;
        TRetriedCoolingPut f;
        f.DeliverReply();
        WaitForPublishedS3Range(f.Env, f.Edge, f.Group, f.Id, f.Id);

        bool probedLive = false;
        f.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvHeadObjectRequest::EventType) {
                probedLive |= ev->Get<TEvHeadObjectRequest>()->GetRequest().GetKey() == f.Key;
            }
            return true;
        };
        const auto tablet = TryGetBlobDepotTabletId(f.Env, f.Group);
        UNIT_ASSERT(tablet);
        RebootBlobDepotTablet(f.Env, *tablet);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(f.Env, f.Edge, f.Group, f.Id), "abcdefgh");
        UNIT_ASSERT(!probedLive);
        f.Env.Runtime->FilterFunction = {};
        CollectS3GroupThrough(f.Env, f.Edge, f.Group, f.Id);
        f.CheckLatePutCollected();
    }

    void RebootAndCheckPutWatchBackoff(TRetriedCoolingPut& f, ui64 tablet, THashMap<TString, TInstant> lastHeads,
            const TString& lastProbedKey) {
        using namespace NWrappers::NExternalStorage;
        auto& runtime = *f.Env.Runtime;
        const auto count = lastHeads.size();
        // The serial probe worker may still be committing the last HEAD's next due time when we reboot.
        lastHeads.erase(lastProbedKey);
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvHeadObjectRequest::EventType && IsBlobDepotRouterRequest(runtime, *ev, tablet)) {
                const auto& key = ev->Get<TEvHeadObjectRequest>()->GetRequest().GetKey();
                if (auto it = lastHeads.find(TString(key.c_str())); it != lastHeads.end()) {
                    UNIT_ASSERT(runtime.GetClock() >= it->second + TDuration::Seconds(8));
                    lastHeads.erase(it);
                }
            }
            return true;
        };
        SetDataCoolingEnabled(runtime, false);
        RebootBlobDepotTablet(f.Env, tablet);
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(f.Env, tablet), count);
        WaitForS3Condition(f.Env, [&] { return lastHeads.empty(); }, TDuration::Minutes(2));
        runtime.FilterFunction = {};
    }

    void CheckLatePutsAfterWatchRetirement(TRetriedCoolingPut& f, ui64 tablet, const std::array<TString, 2>& lateKeys) {
        using namespace NWrappers::NExternalStorage;
        auto& runtime = *f.Env.Runtime;
        auto& bucket = Singleton<TFakeExternalStorage>()->MutableBucket(f.BucketName);
        std::unique_ptr<IEventHandle> heldList;
        ui32 listNode = 0;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvListObjectsRequest::EventType && IsBlobDepotRouterRequest(runtime, *ev, tablet)) {
                heldList = std::move(ev);
                listNode = node;
                return false;
            }
            return true;
        };
        // Put the old bytes back after the final HEADs but before the next LIST. No restart triggers collection.
        WaitForS3Condition(f.Env, [&] { return bool(heldList); }, TDuration::Minutes(65));
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(f.Env, tablet), 0);
        for (const auto& key : lateKeys) {
            bucket.PutObject(key, "abcdefgh");
        }
        std::vector<TInstant> listPages;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvListObjectsRequest::EventType && IsBlobDepotRouterRequest(runtime, *ev, tablet)) {
                listPages.push_back(runtime.GetClock());
                ev->Get<TEvListObjectsRequest>()->MutableRequest().SetMaxKeys(1);
            }
            return true;
        };
        runtime.Send(std::move(heldList), listNode);
        WaitForS3Condition(f.Env, [&] {
            return listPages.size() >= 3 && std::ranges::none_of(lateKeys, [&](const TString& key) {
                return bucket.GetObject(key).has_value();
            });
        }, TDuration::Minutes(5));
        for (size_t i = 1; i < listPages.size(); ++i) {
            UNIT_ASSERT(listPages[i] >= listPages[i - 1] + TDuration::Minutes(1));
        }
        runtime.FilterFunction = {};
    }

    Y_UNIT_TEST(AsyncS3RetiresHistoricalPutWatchesWithoutDelayingGC) {
        using namespace NWrappers::NExternalStorage;
        TRetriedCoolingPut f;
        auto& runtime = *f.Env.Runtime;
        const auto tablet = WaitForS3VirtualGroup(f.Env, f.Group);
        auto& bucket = Singleton<TFakeExternalStorage>()->MutableBucket(f.BucketName);

        const TString freshKey = f.Key;
        f.DeliverReply();
        WaitForPublishedS3Range(f.Env, f.Edge, f.Group, f.Id, f.Id);

        // Produce a backlog larger than one watch page using real retried PUTs and final-reference GC.
        constexpr ui32 count = 33;
        const auto historicalTablet = f.Id.TabletID() + 1;
        TLogoBlobID lastHistorical;
        for (ui32 i = 1; i <= count; ++i) {
            lastHistorical = TLogoBlobID(historicalTablet, 1, i, 0, 8, 0);
            f.CaptureRetriedPut(lastHistorical);
            f.DeliverReply();
            WaitForPublishedS3Range(f.Env, f.Edge, f.Group, lastHistorical, lastHistorical);
        }
        const auto historicalKey = f.Key;
        const TLogoBlobID live(historicalTablet + 1, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(f.Env, f.Edge, f.Group, live, "survives");
        WaitForPublishedS3Range(f.Env, f.Edge, f.Group, live, live);
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(f.Env, tablet), 0);

        bool stall = true;
        std::unique_ptr<IEventHandle> heldHead;
        ui32 heldNode = 0;
        THashMap<TString, ui32> attempts;
        THashMap<TString, TInstant> lastHead;
        TString lastProbedKey;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvHeadObjectRequest::EventType && IsBlobDepotRouterRequest(runtime, *ev, tablet)) {
                const TString key(ev->Get<TEvHeadObjectRequest>()->GetRequest().GetKey().c_str());
                ++attempts[key];
                lastHead[key] = runtime.GetClock();
                lastProbedKey = key;
            } else if (stall && !heldHead && ev->GetTypeRewrite() == TEvHeadObjectResponse::EventType) {
                heldNode = node;
                heldHead = std::move(ev);
                return false;
            }
            return true;
        };

        CollectS3GroupThrough(f.Env, f.Edge, f.Group, lastHistorical);
        WaitForS3Condition(f.Env, [&] { return heldHead && bucket.GetSize() == 2; });
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(f.Env, tablet), count);
        CollectS3GroupThrough(f.Env, f.Edge, f.Group, f.Id);
        WaitForS3Condition(f.Env, [&] { return !bucket.GetObject(freshKey); });
        UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetUnfinishedPutWatchCount(f.Env, tablet), count + 1);

        stall = false;
        runtime.Send(std::move(heldHead), heldNode);
        WaitForS3Condition(f.Env, [&] {
            return attempts.size() == count + 1 && std::ranges::all_of(attempts, [](const auto& entry) {
                return entry.second >= 5;
            });
        }, TDuration::Minutes(2));

        RebootAndCheckPutWatchBackoff(f, tablet, std::move(lastHead), lastProbedKey);
        CheckLatePutsAfterWatchRetirement(f, tablet, {freshKey, historicalKey});
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(f.Env, f.Edge, f.Group, live), "survives");
    }

    Y_UNIT_TEST(S3RetriesOnlyUnresolvedBatchDeletes) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        const TString bucketName = "partial-batch-delete";
        const auto group = CreateS3VirtualGroup(env, bucketName);
        const auto tablet = WaitForS3VirtualGroup(env, group);
        const auto edge = runtime.AllocateEdgeActor(1);
        const auto id = [](ui32 step) { return TLogoBlobID(100500, 1, step, 0, 4, 0); };
        for (ui32 step = 1; step <= 6; ++step) {
            PutToS3VirtualGroup(env, edge, group, id(step), "drop");
        }
        PutToS3VirtualGroup(env, edge, group, id(7), "keep");
        // The tablet registers its controls on activation. Let one delete run while the other five keys queue together.
        for (const auto node : runtime.GetNodes()) {
            TControlBoard::SetValue(1, runtime.GetNode(node)->AppData->Icb->BlobDepotControls.S3MaxDeletesInFlight);
        }
        auto& bucket = Singleton<TFakeExternalStorage>()->MutableBucket(bucketName);
        THashSet<TString> outstanding;
        bool partial = false;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvDeleteObjectsRequest::EventType || !IsBlobDepotRouterRequest(runtime, *ev, tablet)) {
                return true;
            }
            const auto& objects = ev->Get<TEvDeleteObjectsRequest>()->GetRequest().GetDelete().GetObjects();
            if (partial) {
                UNIT_ASSERT_VALUES_EQUAL(objects.size(), outstanding.size());
                for (const auto& object : objects) {
                    UNIT_ASSERT(outstanding.erase(TString(object.GetKey())));
                }
                return true;
            }
            UNIT_ASSERT_VALUES_EQUAL(objects.size(), 5);
            Aws::S3::Model::DeleteObjectsResult result;
            result.AddDeleted(Aws::S3::Model::DeletedObject().WithKey(objects[0].GetKey()));
            result.AddErrors(Aws::S3::Model::Error().WithKey(objects[1].GetKey()).WithCode("NoSuchKey"));
            result.AddErrors(Aws::S3::Model::Error().WithKey(objects[2].GetKey()).WithCode("AccessDenied"));
            result.AddErrors(Aws::S3::Model::Error().WithKey(objects[3].GetKey()).WithCode("SlowDown"));
            // The final key is missing from both lists.
            bucket.Remove(TString(objects[0].GetKey()));
            bucket.Remove(TString(objects[1].GetKey()));
            for (size_t i = 2; i < objects.size(); ++i) {
                outstanding.emplace(objects[i].GetKey());
            }
            partial = true;
            runtime.Send(IEventHandle::Create(ev->Sender, ev->GetRecipientRewrite(), new TEvDeleteObjectsResponse(result)), node);
            return false;
        };
        CollectS3GroupThrough(env, edge, group, id(6));
        WaitForS3Condition(env, [&] { return partial && outstanding.empty() && bucket.GetSize() == 1; });
        runtime.FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id(7)), "keep");
    }

    Y_UNIT_TEST(AsyncS3BacksOffFailedDeletes) {
        using namespace NWrappers::NExternalStorage;

        TEnvironmentSetup env(MakeCoolingTestSettings());
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        async.SetTargetObjectBytes(8);
        const TString bucketName = "async-delete-backoff";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName, &async);
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        const TLogoBlobID live(100500, 1, 2, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, groupId, id, "abcdefgh");
        WaitForPublishedS3Range(env, edge, groupId, id, id);
        const auto& bucket = Singleton<TFakeExternalStorage>()->GetBucket(bucketName);
        const TString garbageKey = bucket.GetObjectKeys().at(0);
        PutToS3VirtualGroup(env, edge, groupId, live, "survives");
        WaitForPublishedS3Range(env, edge, groupId, live, live);

        Aws::Client::AWSError<Aws::S3::S3Errors> error(Aws::S3::S3Errors::ACCESS_DENIED, "AccessDenied", "denied", false);
        error.SetResponseCode(Aws::Http::HttpResponseCode::FORBIDDEN);
        const Aws::S3::S3Error denied(std::move(error));
        std::vector<TInstant> deleteReplies;
        std::unique_ptr<IEventHandle> lateReply;
        ui32 lateNode = 0;
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDeleteObjectResponse::EventType) {
                auto& deletion = *ev->Get<TEvDeleteObjectResponse>();
                if (deletion.IsSuccess() && deletion.Key && *deletion.Key == garbageKey) {
                    deleteReplies.push_back(env.Runtime->GetClock());
                    if (deleteReplies.size() <= 2) {
                        deletion.Result = TEvDeleteObjectResponse::TResult(denied);
                    } else if (deleteReplies.size() == 3) {
                        lateReply = std::move(ev);
                        lateNode = node;
                        return false;
                    }
                }
            }
            return true;
        };

        CollectS3GroupThrough(env, edge, groupId, id);
        WaitForS3Condition(env, [&] { return deleteReplies.size() >= 4; }, TDuration::Minutes(3));
        UNIT_ASSERT(deleteReplies[1] - deleteReplies[0] >= TDuration::MilliSeconds(100));
        UNIT_ASSERT(deleteReplies[2] - deleteReplies[1] >= TDuration::MilliSeconds(100));
        UNIT_ASSERT(deleteReplies[3] - deleteReplies[2] >= TDuration::Minutes(2));
        env.Runtime->FilterFunction = {};
        env.Runtime->Send(std::move(lateReply), lateNode);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, groupId, live), "survives");
    }

    Y_UNIT_TEST(RemovingS3RetiresThrottledReadsAndCachedLocators) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        auto& runtime = *env.Runtime;
        const TString bucketName = "removed-read-route";
        const ui32 group = CreateS3VirtualGroup(env, bucketName);
        const auto edge = runtime.AllocateEdgeActor(1);
        const auto agent = ConnectToVirtualGroupAgent(env, edge, group);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, group, id, "old-data");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id), "old-data");
        auto s3 = GetServiceCounters(runtime.GetNode(agent.NodeId())->AppData->Counters, "blob_depot_agent")
            ->GetSubgroup("group", ToString(group))->GetSubgroup("subsystem", "s3");
        const auto queued = s3->GetCounter("GetsPendingQueueSize", false);
        const auto slowDown = Aws::S3::S3Error(Aws::Client::AWSError<Aws::S3::S3Errors>(
            Aws::S3::S3Errors::SLOW_DOWN, "SlowDown", "retry later", true));
        std::unique_ptr<IEventHandle> held;
        bool parked = false;
        bool deleted = false;
        bool removed = false;
        ui32 unexpectedS3Reads = 0;
        ui32 freshResolves = 0;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (!parked && ev->GetTypeRewrite() == TEvGetObjectResponse::EventType) {
                auto& reply = *ev->Get<TEvGetObjectResponse>();
                reply.Result = TEvGetObjectResponse::TResult(slowDown);
                if (reply.GetReadInterval().first == 0) {
                    held = std::move(ev);
                    return false;
                }
            } else if (parked && ev->GetTypeRewrite() == TEvGetObjectRequest::EventType) {
                ++unexpectedS3Reads;
            } else if (ev->GetTypeRewrite() == TEvDeleteObjectResponse::EventType) {
                deleted = ev->Get<TEvDeleteObjectResponse>()->IsSuccess();
            } else if (ev->GetTypeRewrite() == TEvDeleteObjectsResponse::EventType) {
                deleted = ev->Get<TEvDeleteObjectsResponse>()->IsSuccess();
            } else if (ev->GetTypeRewrite() == TEvBlobDepot::EvRegisterAgentResult && ev->GetRecipientRewrite() == agent) {
                removed = !ev->Get<TEvBlobDepot::TEvRegisterAgentResult>()->Record.HasS3BackendSettings();
            } else if (removed && ev->GetTypeRewrite() == TEvBlobDepot::EvResolve) {
                const auto& record = ev->Get<TEvBlobDepot::TEvResolve>()->Record;
                freshResolves += record.ItemsSize() == 1 && record.GetItems(0).GetExactKey() == id.AsBinaryString();
            }
            return true;
        };

        auto read = [&](TActorId sender, ui32 shift) {
            runtime.WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, group, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, shift, 1,
                    runtime.GetClock() + TDuration::Minutes(2), NKikimrBlobStorage::FastRead));
            });
        };
        auto expect = [&](TActorId sender, NKikimrProto::EReplyStatus status) {
            auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(sender, false,
                runtime.GetClock() + TDuration::Seconds(10));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, 1);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Responses[0].Status, status, result->Get()->ToString());
        };
        read(edge, 0);
        WaitForS3Condition(env, [&] { return bool(held); });
        const auto queuedEdge = runtime.AllocateEdgeActor(1);
        read(queuedEdge, 1);
        // SlowDown reduces concurrency to one; the held GET occupies that slot throughout reconfiguration.
        WaitForS3Condition(env, [&] { return queued->Val() == 1; });
        parked = true;
        const auto gcEdge = runtime.AllocateEdgeActor(2);
        SendTEvCollectGarbage(env, gcEdge, group, id.TabletID(), 2, 1, id.Channel(), true,
            id.Generation(), id.Step(), nullptr, nullptr, false, true);
        const auto gc = CaptureTEvCollectGarbageResult(env, gcEdge);
        UNIT_ASSERT_VALUES_EQUAL_C(gc->Get()->Status, NKikimrProto::OK, gc->Get()->ToString());
        WaitForS3Condition(env, [&] { return deleted; });
        UNIT_ASSERT_VALUES_EQUAL(Singleton<TFakeExternalStorage>()->GetBucket(bucketName).GetSize(), 0);

        const auto disable = TryReconfigureS3Group(env, NKikimrBlobDepot::TS3BackendSettings{});
        UNIT_ASSERT_C(disable.GetSuccess(), disable.GetErrorDescription());
        expect(queuedEdge, NKikimrProto::ERROR);
        UNIT_ASSERT(removed);
        UNIT_ASSERT_VALUES_EQUAL(queued->Val(), 0);
        const auto node = held->GetRecipientRewrite().NodeId();
        runtime.Send(held.release(), node);
        expect(edge, NKikimrProto::ERROR);

        read(edge, 0);
        expect(edge, NKikimrProto::NODATA);
        UNIT_ASSERT(freshResolves);
        UNIT_ASSERT_VALUES_EQUAL(unexpectedS3Reads, 0);
        runtime.FilterFunction = {};
    }

    Y_UNIT_TEST(ReconnectingAgentRefreshesS3MappingAfterMissedRemoval) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        auto& runtime = *env.Runtime;
        const TString oldBucket = "missed-removal-source";
        const TString newBucket = "missed-removal-destination";
        const ui32 group = CreateS3VirtualGroup(env, oldBucket);
        const auto reader = runtime.AllocateEdgeActor(1);
        const auto agent = ConnectToVirtualGroupAgent(env, reader, group);
        const TString data = "available-locally";
        const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        PutToS3VirtualGroup(env, reader, group, id, data);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, group, id), data);
        const auto& source = Singleton<TFakeExternalStorage>()->GetBucket(oldBucket);
        const auto keys = source.GetObjectKeys();
        UNIT_ASSERT_VALUES_EQUAL(keys.size(), 1);

        bool switchedToHotWrites = false;
        bool removed = false;
        bool empty = false;
        bool reassigned = false;
        ui32 s3Reads = 0;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Recipient == agent && ev->GetTypeRewrite() == TEvBlobDepot::EvRegisterAgentResult) {
                const auto& config = ev->Get<TEvBlobDepot::TEvRegisterAgentResult>()->Record;
                const auto& s3 = config.GetS3BackendSettings();
                // This agent cannot observe either intermediate configuration on its disconnected pipe.
                if (!config.HasS3BackendSettings()) {
                    removed = true;
                    return false;
                } else if (s3.GetSettings().GetBucket() == oldBucket && s3.HasAsyncMode()) {
                    switchedToHotWrites = true;
                    return false;
                }
                reassigned = s3.GetSettings().GetBucket() == newBucket;
            } else if (ev->GetTypeRewrite() == TEvBlobDepot::EvApplyConfigResult) {
                empty |= ev->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record.GetS3Empty();
            } else if (ev->GetTypeRewrite() == TEvGetObjectRequest::EventType) {
                ++s3Reads;
            }
            return true;
        };
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        ReconfigureS3Group(env, MakeS3Settings(oldBucket, &async));
        WaitForS3Condition(env, [&] { return switchedToHotWrites; });
        PutToS3VirtualGroup(env, runtime.AllocateEdgeActor(2), group, id, data);
        WaitForS3Condition(env, [&] { return !source.GetObject(keys.front()); });
        const auto disable = TryReconfigureS3Group(env, NKikimrBlobDepot::TS3BackendSettings{});
        UNIT_ASSERT_C(disable.GetSuccess(), disable.GetErrorDescription());
        WaitForS3Condition(env, [&] { return removed && empty; });
        ReconfigureS3Group(env, MakeS3Settings(newBucket, &async));
        WaitForS3Condition(env, [&] { return reassigned; });
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, group, id), data);
        UNIT_ASSERT_VALUES_EQUAL(s3Reads, 0);
        runtime.FilterFunction = {};
    }

    Y_UNIT_TEST_TWIN(S3GetResolvesOnlyAnExplicitMissingKey, noSuchKey) {
        using namespace NWrappers::NExternalStorage;
        TEnvironmentSetup env(MakeCoolingTestSettings());
        const ui32 group = CreateS3VirtualGroup(env, "get-missing-key");
        const auto edge = env.Runtime->AllocateEdgeActor(1);
        const TLogoBlobID id(100500, 1, 1, 0, 8, 0);
        PutToS3VirtualGroup(env, edge, group, id, "abcdefgh");
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(30);
        bool failed = false;
        ui32 resolvesAfterFailure = 0;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvGetObjectResponse::EventType) {
                Aws::Client::AWSError<Aws::S3::S3Errors> error(
                    noSuchKey ? Aws::S3::S3Errors::NO_SUCH_KEY : Aws::S3::S3Errors::RESOURCE_NOT_FOUND,
                    noSuchKey ? "NoSuchKey" : "", "not found", false);
                error.SetResponseCode(Aws::Http::HttpResponseCode::NOT_FOUND);
                ev->Get<TEvGetObjectResponse>()->Result = TEvGetObjectResponse::TResult(Aws::S3::S3Error(std::move(error)));
                failed = true;
            } else if (failed && ev->GetTypeRewrite() == TEvBlobDepot::EvResolve) {
                const auto& resolve = ev->Get<TEvBlobDepot::TEvResolve>()->Record;
                if (resolve.ItemsSize() == 1 && resolve.GetItems(0).GetExactKey() == id.AsBinaryString()) {
                    UNIT_ASSERT_EQUAL(resolve.GetDataKind(), NKikimrBlobStorage::TDataKind::SYSTEM);
                    UNIT_ASSERT_VALUES_EQUAL(resolve.GetDeadlineUs(), deadline.MicroSeconds());
                    UNIT_ASSERT(resolve.GetSkipBridgeAccountingForSubrequests());
                    ++resolvesAfterFailure;
                }
            }
            return true;
        };
        env.Runtime->WrapInActorContext(edge, [&] {
            auto get = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(id, 0, 0, deadline, NKikimrBlobStorage::FastRead);
            get->DataKind = NKikimrBlobStorage::TDataKind::SYSTEM;
            get->IsProxySubrequest = true;
            SendToBSProxy(edge, group, get.release());
        });
        const auto result = CaptureTEvGetResult(env, edge, false);
        UNIT_ASSERT(result);
        UNIT_ASSERT(failed);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[0].Status, NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(bool(resolvesAfterFailure), noSuchKey);
        env.Runtime->FilterFunction = {};
    }

    void CheckPackedS3MultiGet(TEnvironmentSetup& env, const TActorId& edge, ui32 groupId,
            TLogoBlobID first, TLogoBlobID second) {
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(10);
        env.Runtime->WrapInActorContext(edge, [&] {
            using TGet = TEvBlobStorage::TEvGet;
            TArrayHolder<TGet::TQuery> queries(new TGet::TQuery[2]);
            queries[0].Set(first, 3, 4);
            queries[1].Set(second, 1, 0);
            SendToBSProxy(edge, groupId, new TGet(queries, 2, deadline, NKikimrBlobStorage::FastRead));
        });
        auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false, deadline);
        UNIT_ASSERT(result);
        const auto& reply = *result->Get();
        UNIT_ASSERT_VALUES_EQUAL_C(reply.Status, NKikimrProto::OK, reply.ErrorReason);
        UNIT_ASSERT_VALUES_EQUAL(reply.ResponseSz, 2);
        const auto& tail = reply.Responses[0];
        UNIT_ASSERT_VALUES_EQUAL(tail.Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(tail.Id, first);
        UNIT_ASSERT_VALUES_EQUAL(tail.Shift, 3);
        UNIT_ASSERT_VALUES_EQUAL(tail.RequestedSize, 4);
        UNIT_ASSERT_VALUES_EQUAL(tail.Buffer.ConvertToString(), "d");
        const auto& suffix = reply.Responses[1];
        UNIT_ASSERT_VALUES_EQUAL(suffix.Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(suffix.Id, second);
        UNIT_ASSERT_VALUES_EQUAL(suffix.Shift, 1);
        UNIT_ASSERT_VALUES_EQUAL(suffix.RequestedSize, 0);
        UNIT_ASSERT_VALUES_EQUAL(suffix.Buffer.ConvertToString(), "xyz");
    }

    Y_UNIT_TEST(LastS3ReleaseDuringRecoveryBatchDrain) {
        using namespace NWrappers::NExternalStorage;
        const auto registry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        for (const ui32 node : runtime.GetNodes()) {
            runtime.GetNode(node)->AppData->FunctionRegistry = registry.Get();
        }
        const TString bucketName = "s3-recovery-batch-drain";
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        const ui32 group = CreateS3VirtualGroup(env, bucketName, &async);
        const ui64 tabletId = WaitForS3VirtualGroup(env, group);
        // One owner sorts after the first 1,000 deferred checks. Its foreground PUT can
        // replace that mapping as soon as the scan has accounted for the entire keyspace.
        const TLogoBlobID id(100500, 1, 1, 0, 1, 0);
        NKikimrBlobDepot::TValue value;
        TS3Locator{.Len = 1, .Generation = 1, .KeyId = 1001}.ToProto(value.AddValueChain()->MutableS3Locator());
        RunTabletLocalQuery(env, tabletId, Sprintf(R"(
            ((return (AsList (UpdateRow 'Data '('('Key (String 'x"%s")))
                '('('Value (String 'x"%s")))))))
        )", HexEncode(id.AsBinaryString()).c_str(), HexEncode(value.SerializeAsString()).c_str()));
        RunTabletLocalQuery(env, tabletId, R"(
            ((let mark (lambda '(id) (UpdateRow 'TrashS3 '('('Generation (Uint32 '1)) '('KeyId id))
                '('('Len (Uint32 '1)) '('CheckReferences (Bool 'true))))))
             (return (Map (ListFromRange (Uint64 '1) (Uint64 '1002)) mark)))
        )");

        const auto counter = [&](TStringBuf name) {
            const auto edge = runtime.AllocateEdgeActor(1);
            runtime.SendToPipe(tabletId, edge, new TEvTablet::TEvGetCounters, 0, TTestActorSystem::GetPipeConfigWithRetries());
            const auto reply = env.WaitForEdgeActorEvent<TEvTablet::TEvGetCountersResponse>(edge, true,
                runtime.GetClock() + TDuration::Seconds(5));
            UNIT_ASSERT(reply);
            const auto& counters = reply->Get()->Record.GetTabletCounters().GetAppCounters().GetSimpleCounters();
            const auto it = std::ranges::find_if(counters, [&](const auto& entry) { return entry.GetName() == name; });
            UNIT_ASSERT_C(it != counters.end(), name);
            return it->GetValue();
        };

        ui32 generation = 0;
        bool resume = false;
        bool scanStarted = false;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> acks;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            const auto type = ev->GetTypeRewrite();
            if (type == NStorage::TEvNodeWardenAcquireBlobDepotS3Router::EventType) {
                const auto& request = *ev->Get<NStorage::TEvNodeWardenAcquireBlobDepotS3Router>();
                if (request.TabletId == tabletId) {
                    generation = request.Generation; // StartDataLoad has scheduled the key scan
                }
            } else if (!resume && generation && type == TEvTablet::EvCommitResult) {
                const auto& ack = *ev->Get<TEvTablet::TEvCommitResult>();
                if (ack.TabletID == tabletId && ack.Generation == generation) {
                    acks.emplace_back(node, std::move(ev));
                    return false;
                }
            } else if (type == TEvListObjectsRequest::EventType) {
                scanStarted |= resume;
                return false;
            }
            // Keep every collected object in the tablet's counters until the final check.
            return type != TEvDeleteObjectRequest::EventType && type != TEvDeleteObjectsRequest::EventType;
        };

        RebootBlobDepotTablet(env, tabletId);
        WaitForS3Condition(env, [&] { return !acks.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(counter("BlobDepot/InFlightTrashSize"), 1000);
        const auto writer = runtime.AllocateEdgeActor(2);
        const auto deadline = runtime.GetClock() + TDuration::Seconds(10);
        runtime.WrapInActorContext(writer, [&] {
            // A fresh agent's block query would wait behind the deliberately held recovery commit.
            SendToBSProxy(writer, group, NActors::NewEvent<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                .BlobId = id,
                .Buffer = TRope(TString("x")),
                .Deadline = deadline,
                .IgnoreBlock = true,
            }));
        });
        while (counter("BlobDepot/TotalS3DataObjects") != 0) {
            UNIT_ASSERT(runtime.GetClock() < deadline);
            env.Sim(TDuration::MilliSeconds(1));
        }
        UNIT_ASSERT_VALUES_EQUAL(counter("BlobDepot/InFlightTrashSize"), 1001);

        resume = true;
        for (auto& [node, ack] : acks) {
            runtime.Send(std::move(ack), node);
        }
        const auto put = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(writer, true, deadline);
        UNIT_ASSERT(put && put->Get()->Status == NKikimrProto::OK);
        WaitForS3Condition(env, [&] { return scanStarted; });
        UNIT_ASSERT_VALUES_EQUAL(counter("BlobDepot/TotalS3TrashObjects"), 1001);
        runtime.FilterFunction = {};
        const auto reader = runtime.AllocateEdgeActor(3);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, group, id), "x");
    }

    Y_UNIT_TEST(SharedS3RangesSurviveRestartAndLastReferenceDeletion) {
        using namespace NWrappers::NExternalStorage;
        const auto registry = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
        TEnvironmentSetup env(MakeCoolingTestSettings());
        auto& runtime = *env.Runtime;
        for (const ui32 node : runtime.GetNodes()) {
            runtime.GetNode(node)->AppData->FunctionRegistry = registry.Get();
        }
        const TString bucketName = "shared-ranges-on-recovery";
        const ui32 groupId = CreateS3VirtualGroup(env, bucketName);
        const auto tabletId = WaitForS3VirtualGroup(env, groupId);
        const auto edge = runtime.AllocateEdgeActor(1);
        const TLogoBlobID original(100500, 1, 1, 0, 8, 0);
        const TLogoBlobID second(100500, 1, 2, 0, 4, 0);
        const TLogoBlobID first(100500, 1, 3, 0, 4, 0);
        const TLogoBlobID single(100500, 1, 4, 0, 4, 0);

        auto putObject = [&](TLogoBlobID id, const TString& body) {
            std::optional<TS3Locator> locator;
            runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobDepot::EvCommitBlobSeq) {
                    for (const auto& item : ev->Get<TEvBlobDepot::TEvCommitBlobSeq>()->Record.GetItems()) {
                        if (item.GetKey() == id.AsBinaryString() && item.HasS3Locator()) {
                            locator = TS3Locator::FromProto(item.GetS3Locator());
                        }
                    }
                }
                return true;
            };
            PutToS3VirtualGroup(env, edge, groupId, id, body);
            runtime.FilterFunction = {};
            UNIT_ASSERT(locator);
            return *locator;
        };
        const auto pack = putObject(original, "abcdwxyz");
        const auto& bucket = Singleton<TFakeExternalStorage>()->GetBucket(bucketName);
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        const TString packKey = bucket.GetObjectKeys().front();

        // The pack writer is a separate feature. Seed its two mappings, with one owner
        // in a compacted page and the other in the log for independent point recovery.
        auto storeRange = [&](TLogoBlobID id, ui32 begin, ui32 end) {
            NKikimrBlobDepot::TValue value;
            auto* link = value.AddValueChain();
            pack.ToProto(link->MutableS3Locator());
            link->SetSubrangeBegin(begin);
            link->SetSubrangeEnd(end);
            RunTabletLocalQuery(env, tabletId, Sprintf(R"(
                ((return (AsList (UpdateRow 'Data '('('Key (String 'x"%s")))
                    '('('Value (String 'x"%s")))))))
            )", HexEncode(id.AsBinaryString()).c_str(), HexEncode(value.SerializeAsString()).c_str()));
        };
        RunTabletLocalQuery(env, tabletId, Sprintf(R"(
            ((return (AsList (EraseRow 'Data '('('Key (String 'x"%s")))))))
        )", HexEncode(original.AsBinaryString()).c_str()));
        storeRange(second, 4, 8);
        const auto collection = CompactBlobDepotTable(env, tabletId, NBlobDepot::Schema::Data::TableId);
        storeRange(first, 0, 4);
        const auto singleLocator = putObject(single, "only");
        const auto keys = bucket.GetObjectKeys();
        UNIT_ASSERT_VALUES_EQUAL(keys.size(), 2);
        const TString singleKey = keys.front() == packKey ? keys.back() : keys.front();
        RebootBlobDepotTablet(env, tabletId);
        CheckPackedS3MultiGet(env, edge, groupId, first, second);

        // Authorizing cooling restarts the tablet. Hold the key scan on the sibling's
        // page while normal foreground PUTs replace both objects' only loaded owners.
        std::unique_ptr<IEventHandle> dataPage;
        ui32 dataNode = 0;
        runtime.FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (!dataNode && IsBlobDepotTablePage(*ev, collection)) {
                dataNode = node;
                dataPage = std::move(ev);
                return false;
            }
            return ev->GetTypeRewrite() != TEvListObjectsRequest::EventType;
        };
        NKikimrBlobDepot::TS3BackendSettings::TAsyncMode async;
        ReconfigureS3Group(env, MakeS3Settings(bucketName, &async));
        WaitForS3Condition(env, [&] { return bool(dataPage); });
        const auto replayer = runtime.AllocateEdgeActor(2);
        PutToS3VirtualGroup(env, replayer, groupId, first, "abcd");
        PutToS3VirtualGroup(env, replayer, groupId, single, "only");
        for (const auto& locator : {pack, singleLocator}) {
            const auto result = RunTabletLocalQuery(env, tabletId, Sprintf(R"(
                ((let key '('('Generation (Uint32 '%u)) '('KeyId (Uint64 '%s))))
                 (return (AsList (SetResult 'row (SelectRow 'TrashS3 key '('CheckReferences))))))
            )", locator.Generation, ToString(locator.KeyId).c_str()));
            const auto& row = result.GetValue().GetStruct(0).GetOptional().GetOptional();
            UNIT_ASSERT_VALUES_EQUAL(row.StructSize(), 1);
            UNIT_ASSERT(row.GetStruct(0).GetOptional().GetBool());
        }
        UNIT_ASSERT(bucket.GetObject(packKey));
        UNIT_ASSERT(bucket.GetObject(singleKey));

        // Crash with both markers durable. Keep the orphan scanner out of the way so
        // deletion of the single-owner object can only come from checking its marker.
        runtime.FilterFunction = [](ui32, std::unique_ptr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() != TEvListObjectsRequest::EventType;
        };
        RebootBlobDepotTablet(env, tabletId);
        runtime.Send(std::move(dataPage), dataNode);
        WaitForS3Condition(env, [&] { return !bucket.GetObject(singleKey); });
        // The last owner must retain the pack both when the keep flag changes and when it is repeated.
        SetS3KeepFlagTwice(env, edge, groupId, second);
        const auto reader = runtime.AllocateEdgeActor(3);
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, first), "abcd");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, second), "wxyz");
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, single), "only");
        UNIT_ASSERT(bucket.GetObject(packKey));
        PutToS3VirtualGroup(env, replayer, groupId, second, "wxyz");
        WaitForS3Condition(env, [&] { return !bucket.GetObject(packKey); });
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, reader, groupId, second), "wxyz");
        runtime.FilterFunction = {};
    }

    // the value written to S3 has no blob parts; its integrity is checked by reading it from S3, and the check gets its
    // answer
    Y_UNIT_TEST(CheckIntegrityOfS3Value) {
        TEnvironmentSetup env({
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::ErasureMirror3of4,
            .SetupHive = true,
        });
        const TString bucket = "check-integrity";
        const ui32 groupId = CreateS3VirtualGroup(env, bucket);
        auto& storage = *Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>();

        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        const TString data = "stored in S3";
        const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        PutToS3VirtualGroup(env, edge, groupId, id, data);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetBucket(bucket).GetSize(), 1);

        UNIT_ASSERT_VALUES_EQUAL(CheckS3VirtualGroupIntegrity(env, edge, groupId, id), NKikimrProto::OK);

        storage.Clear(); // the object disappears from S3
        UNIT_ASSERT_VALUES_EQUAL(CheckS3VirtualGroupIntegrity(env, edge, groupId, id), NKikimrProto::ERROR);
    }

    Y_UNIT_TEST_TWIN(S3ReadAfterSettingsRemoval, checkIntegrity) {
        TEnvironmentSetup env(MakeCoolingTestSettings(false));
        auto& runtime = *env.Runtime;
        const TString bucketName = "detached-read";
        const auto group = CreateS3VirtualGroup(env, bucketName);
        const auto edge = runtime.AllocateEdgeActor(1);
        const auto agent = ConnectToVirtualGroupAgent(env, edge, group);
        const TString data = "stored in S3";
        const TLogoBlobID id(100500, 1, 1, 0, data.size(), 0);
        PutToS3VirtualGroup(env, edge, group, id, data);
        const auto& bucket = Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->GetBucket(bucketName);
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        const auto key = bucket.GetObjectKeys().front();

        using TResult = std::conditional_t<checkIntegrity, TEvBlobStorage::TEvCheckIntegrityResult, TEvBlobStorage::TEvRangeResult>;
        bool hasS3 = true;
        ui32 replies = 0;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() == agent && ev->GetTypeRewrite() == TEvBlobDepot::EvRegisterAgentResult) {
                hasS3 = ev->Get<TEvBlobDepot::TEvRegisterAgentResult>()->Record.HasS3BackendSettings();
            } else if (ev->Recipient == edge && ev->GetTypeRewrite() == TResult::EventType) {
                ++replies;
            }
            return true;
        };
        ReconfigureS3Group(env, {});
        WaitForS3Condition(env, [&] { return !hasS3; });

        const auto deadline = runtime.GetClock() + TDuration::Seconds(10);
        runtime.WrapInActorContext(edge, [&] {
            if constexpr (checkIntegrity) {
                SendToBSProxy(edge, group, NActors::NewEvent<TEvBlobStorage::TEvCheckIntegrity>(id, deadline, NKikimrBlobStorage::FastRead));
            } else {
                SendToBSProxy(edge, group, NActors::NewEvent<TEvBlobStorage::TEvRange>(id.TabletID(), id, id, false, deadline, false));
            }
        });
        const auto result = env.WaitForEdgeActorEvent<TResult>(edge, false, deadline);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::ERROR, result->Get()->ToString());
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->ErrorReason, "S3 route changed before read");
        UNIT_ASSERT_VALUES_EQUAL(ConnectToVirtualGroupAgent(env, edge, group), agent);
        UNIT_ASSERT_VALUES_EQUAL(bucket.GetSize(), 1);
        UNIT_ASSERT(bucket.GetObject(key) == data);

        ReconfigureS3Group(env, MakeS3Settings(bucketName));
        WaitForS3Condition(env, [&] { return hasS3; });
        UNIT_ASSERT_VALUES_EQUAL(ReadFromS3VirtualGroup(env, edge, group, id), data);
        runtime.FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(replies, 1);
    }

    // the range query ends with error as soon as one of its S3 reads fails; the other reads complete after that, and
    // their results are dropped instead of going to the query that is gone
    Y_UNIT_TEST(S3ReadsCompletingAfterQueryEnd) {
        TEnvironmentSetup env({
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::ErasureMirror3of4,
            .SetupHive = true,
        });
        const ui32 groupId = CreateS3VirtualGroup(env, "query-end");

        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        const TString data = "stored in S3";
        for (ui32 step = 1; step <= 5; ++step) {
            PutToS3VirtualGroup(env, edge, groupId, TLogoBlobID(100500, 1, step, 0, data.size(), 0), data);
        }

        // the first S3 read of the range fails, as if the wrapper was gone; the rest are held until the query ends with
        // error and is gone
        bool failed = false;
        bool holdReads = true;
        std::vector<std::unique_ptr<IEventHandle>> held;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != NWrappers::NExternalStorage::TEvGetObjectResponse::EventType || !holdReads) {
                return true;
            } else if (failed) {
                held.push_back(std::move(ev));
                return false;
            }
            failed = true;
            const TActorId recipient = ev->GetRecipientRewrite();
            env.Runtime->Send(IEventHandle::Create(recipient, ev->Sender, new TEvents::TEvUndelivered(
                NWrappers::NExternalStorage::EvGetObjectRequest, TEvents::TEvUndelivered::ReasonActorUnknown)),
                recipient.NodeId());
            return false;
        };

        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvRange>(100500, TLogoBlobID(100500, 0, 0, 0, 0, 0),
                TLogoBlobID(100500, Max<ui32>(), Max<ui32>(), 0, TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie),
                false, TInstant::Max()));
        });
        auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvRangeResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::ERROR, res->Get()->ToString());
        UNIT_ASSERT(failed);
        env.Sim(TDuration::Seconds(1)); // let the agent finish with the query
        UNIT_ASSERT(!held.empty());

        // the reads complete after the query is gone
        holdReads = false;
        for (auto& ev : held) {
            const ui32 nodeId = ev->GetRecipientRewrite().NodeId();
            env.Runtime->Send(ev.release(), nodeId);
        }
        env.Sim(TDuration::Seconds(10));
        env.Runtime->FilterFunction = {};

        // the agent goes on serving queries
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(TLogoBlobID(100500, 1, 1, 0, data.size(), 0), 0, 0,
                TInstant::Max(), NKikimrBlobStorage::FastRead));
        });
        auto getResult = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(getResult->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(getResult->Get()->Responses[0].Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(getResult->Get()->Responses[0].Buffer.ConvertToString(), data);
    }
#endif
}
