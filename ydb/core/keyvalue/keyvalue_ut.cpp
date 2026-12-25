#include "defs.h"
#include "keyvalue.h"
#include "keyvalue_flat_impl.h"
#include "keyvalue_intermediate.h"
#include "keyvalue_state.h"
#include "ut/keyvalue_test_enums.h"
#include <ydb/public/lib/base/msgbus.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/yellow_stop.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/blobstorage/dsproxy/mock/model.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/random/fast.h>
#include <util/generic/serialized_enum.h>
#include <ydb/core/base/blobstorage.h>
#include <array>
#include <bitset>

const bool ENABLE_DETAILED_KV_LOG = false;
const bool ENABLE_TESTLOG_OUTPUT = false;

namespace NKikimr {
namespace {

template <typename... TArgs>
void TestLog(TArgs&&... args) {
    if constexpr (ENABLE_TESTLOG_OUTPUT || ENABLE_DETAILED_KV_LOG) {
        Cerr << ((TStringBuilder() << ... << args) << Endl);
    }
}

void SetupLogging(TTestActorRuntime& runtime) {
    NActors::NLog::EPriority priority = ENABLE_DETAILED_KV_LOG ? NLog::PRI_DEBUG : NLog::PRI_ERROR;
    NActors::NLog::EPriority otherPriority = NLog::PRI_ERROR;

    runtime.SetLogPriority(NKikimrServices::KEYVALUE, priority);
    runtime.SetLogPriority(NKikimrServices::KEYVALUE_GC, priority);
    runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, priority);
    runtime.SetLogPriority(NKikimrServices::TABLET_MAIN, priority);
    runtime.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, priority);
    runtime.SetLogPriority(NKikimrServices::BS_PROXY, priority);
    runtime.SetLogPriority(NKikimrServices::BS_PROXY_STATUS, priority);

    runtime.SetLogPriority(NKikimrServices::HIVE, otherPriority);
    runtime.SetLogPriority(NKikimrServices::LOCAL, otherPriority);
    runtime.SetLogPriority(NKikimrServices::BS_NODE, otherPriority);
    runtime.SetLogPriority(NKikimrServices::BS_CONTROLLER, otherPriority);
    runtime.SetLogPriority(NKikimrServices::PIPE_CLIENT, otherPriority);
    runtime.SetLogPriority(NKikimrServices::TABLET_RESOLVER, otherPriority);
}

class TInitialEventsFilter: TNonCopyable {
    bool IsDone;

public:
    TInitialEventsFilter()
        : IsDone(false)
    {
    }

    TTestActorRuntime::TEventFilter Prepare() {
        IsDone = false;
        return [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            return (*this)(runtime, event);
        };
    }

    bool operator()(TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
        Y_UNUSED(runtime);
        Y_UNUSED(event);
        return false;
    }
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(TKeyValueTest) {

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// SETUP
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct TTestContext {
    TTabletTypes::EType TabletType;
    ui64 TabletId;
    TInitialEventsFilter InitialEventsFilter;
    TVector<ui64> TabletIds;
    THolder<TTestActorRuntime> Runtime;
    TActorId Edge;
    TVector<TIntrusivePtr<NFake::TProxyDS>> DsProxies;
    TIntrusivePtr<NFake::TProxyDS> MainGroup; // a separate mock group for the main channel
    TIntrusivePtr<NFake::TProxyDS> ExtraGroup; // and for the other data channels
    bool EnableTabletSchedule = false;

    TTestContext() {
        TabletType = TTabletTypes::KeyValue;
        TabletId = MakeTabletID(false, 1);
        TabletIds.push_back(TabletId);
    }

    void Prepare(const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &outActiveZone, bool mockGroup = false) {
        Y_UNUSED(dispatchName);
        outActiveZone = false;
        Runtime.Reset(new TTestBasicRuntime);
        Runtime->SetScheduledLimit(200);
        Runtime->SetDispatchedEventsLimit(25'000'000);
        SetupLogging(*Runtime);
        DsProxies.clear();
        if (mockGroup) {
            DsProxies.emplace_back(new NFake::TProxyDS(TGroupId::FromValue(0)));
            DsProxies.emplace_back(new NFake::TProxyDS(TGroupId::FromValue(2181038080)));
            DsProxies.emplace_back(new NFake::TProxyDS(TGroupId::FromValue(4294967295)));
            if (MainGroup) {
                DsProxies.push_back(MainGroup);
                DsProxies.push_back(ExtraGroup);
            }
        }
        SetupTabletServices(
            *Runtime,
            /*app*/ nullptr,
            /*mockDisk*/ true,
            /*storage*/ {},
            /*sharedCacheConfig*/ {},
            /*forceFollowers*/ false,
            DsProxies);
        setup(*Runtime);
        TTabletStorageInfo *info = CreateTestTabletInfo(TabletId, TabletType, TErasureType::ErasureNone);
        if (MainGroup) {
            for (ui32 channel = NKeyValue::BLOB_CHANNEL; channel < info->Channels.size(); ++channel) {
                const TIntrusivePtr<NFake::TProxyDS> &group = channel == NKeyValue::BLOB_CHANNEL ? MainGroup : ExtraGroup;
                info->Channels[channel].History[0].GroupID = group->GetGroupId().GetRawId();
            }
        }
        const TActorId bootstrapper = CreateTestBootstrapper(*Runtime, info, &CreateKeyValueFlat);
        if (EnableTabletSchedule) {
            Runtime->EnableScheduleForActor(bootstrapper);
        }

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        Runtime->DispatchEvents(options);

        Edge = Runtime->AllocateEdgeActor();
        outActiveZone = true;
    }

    void Finalize() {
        Runtime.Reset(nullptr);
    }
};

struct TFinalizer {
    TTestContext &TestContext;

    TFinalizer(TTestContext &testContext)
        : TestContext(testContext)
    {}

    ~TFinalizer() {
        TestContext.Finalize();
    }
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// SINGLE COMMAND TEST FUNCTIONS
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

void DoWithRetry(std::function<bool(void)> action, i32 retryCount = 2) {
    bool isEnd = false;
    for (i32 retriesLeft = retryCount; !isEnd && retriesLeft > 0; --retriesLeft) {
        try {
            isEnd = action();
        } catch (NActors::TSchedulingLimitReachedException) {
            UNIT_ASSERT(retriesLeft != 1);
        }
    }
    UNIT_ASSERT(isEnd);
}

void EnableRejectNonExistentStorageChannel(TTestContext &tc) {
    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper rejectNonExistentStorageChannel(0, 0, 1);
    TControlBoard::RegisterSharedControl(rejectNonExistentStorageChannel, icb->KeyValueVolumeControls.RejectNonExistentStorageChannel);
    rejectNonExistentStorageChannel = 1;
}

void CmdWrite(const TDeque<TString> &keys, const TDeque<TString> &values,
        const NKikimrClient::TKeyValueRequest::EStorageChannel storageChannel,
        const NKikimrClient::TKeyValueRequest::EPriority priority,
        const TDeque<ui64>& creationUnixTimes,
        TTestContext &tc) {
    Y_ABORT_UNLESS(keys.size() == values.size());
    Y_ABORT_UNLESS(creationUnixTimes.empty() || (creationUnixTimes.size() == keys.size()));
    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;
    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        for (ui64 idx = 0; idx < keys.size(); ++idx) {
            auto write = request->Record.AddCmdWrite();
            write->SetKey(keys[idx]);
            write->SetValue(values[idx]);
            write->SetStorageChannel(storageChannel);
            write->SetPriority(priority);
            if (idx < creationUnixTimes.size()) {
                write->SetCreationUnixTime(creationUnixTimes[idx]);
            }
        }
        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Record.HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.WriteResultSize(), values.size());
        for (ui64 idx = 0; idx < values.size(); ++idx) {
            const auto &writeResult = result->Record.GetWriteResult(idx);
            UNIT_ASSERT(writeResult.HasStatus());
            UNIT_ASSERT_EQUAL(writeResult.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(writeResult.HasStatusFlags());
            if (values[idx].size()) {
                UNIT_ASSERT(writeResult.GetStatusFlags() & ui32(NKikimrBlobStorage::StatusIsValid));
            }
        }
        return true;
    });
}

void CmdWrite(const TDeque<TString> &keys, const TDeque<TString> &values,
        const NKikimrClient::TKeyValueRequest::EStorageChannel storageChannel,
        const NKikimrClient::TKeyValueRequest::EPriority priority,
        TTestContext &tc) {
    CmdWrite(keys, values,
             storageChannel,
             priority,
             {},
             tc);
}

struct TDiff {
    ui32 Offset;
    TString Buffer;
};

void CmdPatch(const TString &originalKey, const TString &patchedKey, const TVector<TDiff> &diffs,
        const NKikimrClient::TKeyValueRequest::EStorageChannel storageChannel, TTestContext &tc) {
    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;
    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        auto *patch = request->Record.AddCmdPatch();
        patch->SetOriginalKey(originalKey);
        patch->SetPatchedKey(patchedKey);
        patch->SetStorageChannel(storageChannel);
        for (ui64 idx = 0; idx < diffs.size(); ++idx) {
            auto diff = patch->AddDiffs();
            diff->SetOffset(diffs[idx].Offset);
            diff->SetValue(diffs[idx].Buffer);
        }
        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Record.HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.PatchResultSize(), 1);

        const auto &patchResult = result->Record.GetPatchResult(0);
        UNIT_ASSERT(patchResult.HasStatus());
        UNIT_ASSERT_EQUAL(patchResult.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT(patchResult.HasStatusFlags());
        UNIT_ASSERT(patchResult.GetStatusFlags() & ui32(NKikimrBlobStorage::StatusIsValid));
        return true;
    });
}

void CmdWrite(const TString &key, const TString &value,
        const NKikimrClient::TKeyValueRequest::EStorageChannel storageChannel,
        const NKikimrClient::TKeyValueRequest::EPriority priority,
        const ui64 creationUnixTime,
        TTestContext &tc) {
    TDeque<TString> keys = {key};
    TDeque<TString> values = {value};
    TDeque<ui64> creationUnixTimes = {creationUnixTime};
    CmdWrite(keys, values, storageChannel, priority, creationUnixTimes, tc);
}

void CmdWrite(const TString &key, const TString &value,
        const NKikimrClient::TKeyValueRequest::EStorageChannel storageChannel,
        const NKikimrClient::TKeyValueRequest::EPriority priority, TTestContext &tc) {
    TDeque<TString> keys = {key};
    TDeque<TString> values = {value};
    CmdWrite(keys, values, storageChannel, priority, {}, tc);
}

void CmdRead(const TDeque<TString> &keys,
             const NKikimrClient::TKeyValueRequest::EPriority priority,
             const TDeque<TString> &expectedValues, const TDeque<bool> &expectedNodatas, const TDeque<ui64> &expectedCreationUnixTimes,
             TTestContext &tc)
{
    Y_ABORT_UNLESS(keys.size() == expectedValues.size());
    Y_ABORT_UNLESS(expectedNodatas.size() == 0 || expectedNodatas.size() == keys.size());
    Y_ABORT_UNLESS(expectedCreationUnixTimes.empty() || (expectedCreationUnixTimes.size() == keys.size()));

    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;

    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        for (const auto &key: keys) {
            auto read = request->Record.AddCmdRead();
            read->SetKey(key);
            read->SetPriority(priority);
        }

        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);

        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Record.HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.ReadResultSize(), keys.size());

        for (ui64 idx = 0; idx < expectedValues.size(); ++idx) {
            const auto &readResult = result->Record.GetReadResult(idx);
            UNIT_ASSERT(readResult.HasStatus());
            if (expectedNodatas.size() == 0 || !expectedNodatas[idx]) {
                UNIT_ASSERT_EQUAL(readResult.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT(readResult.HasValue());
                UNIT_ASSERT_VALUES_EQUAL(readResult.GetValue(), expectedValues[idx]);
            } else {
                UNIT_ASSERT_EQUAL(readResult.GetStatus(), NKikimrProto::NODATA);
            }
            if (idx < expectedCreationUnixTimes.size()) {
                UNIT_ASSERT_VALUES_EQUAL(readResult.GetCreationUnixTime(), expectedCreationUnixTimes[idx]);
            }
        }

        return true;
    });
}

void CmdRead(const TDeque<TString> &keys,
        const NKikimrClient::TKeyValueRequest::EPriority priority,
        const TDeque<TString> &expectedValues, const TDeque<bool> expectedNodatas, TTestContext &tc) {
    CmdRead(keys, priority, expectedValues, expectedNodatas, {}, tc);
}

void CmdRename(const TDeque<TString> &oldKeys, const TDeque<TString> &newKeys, const TDeque<ui64>& renameUnixTimes,
               TTestContext &tc, bool expectOk = true)
{
    Y_ABORT_UNLESS(oldKeys.size() == newKeys.size());
    Y_ABORT_UNLESS(renameUnixTimes.empty() || (oldKeys.size() == renameUnixTimes.size()));
    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;

    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        for (ui64 idx = 0; idx < oldKeys.size(); ++idx) {
            auto cmd = request->Record.AddCmdRename();
            cmd->SetOldKey(oldKeys[idx]);
            cmd->SetNewKey(newKeys[idx]);
            if (idx < renameUnixTimes.size()) {
                cmd->SetCreationUnixTime(renameUnixTimes[idx]);
            }
        }
        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Record.HasStatus());
        if (expectOk) {
            UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.RenameResultSize(), oldKeys.size());
            for (ui64 idx = 0; idx < oldKeys.size(); ++idx) {
                const auto &renameResult = result->Record.GetRenameResult(idx);
                UNIT_ASSERT(renameResult.HasStatus());
                UNIT_ASSERT_EQUAL(renameResult.GetStatus(), NKikimrProto::OK);
            }
        } else {
            UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_ERROR);
        }

        return true;
    });
}

void CmdRename(const TDeque<TString> &oldKeys, const TDeque<TString> &newKeys, TTestContext &tc,
        bool expectOk = true) {
    CmdRename(oldKeys, newKeys, {}, tc, expectOk);
}

void CmdRename(const TString &oldKey, const TString &newKey, const ui64 renameUnixTime,
               TTestContext &tc, bool expectOk = true) {
    TDeque<TString> oldKeys = {oldKey};
    TDeque<TString> newKeys = {newKey};
    TDeque<ui64> renameUnixTimes = {renameUnixTime};
    CmdRename(oldKeys, newKeys, renameUnixTimes, tc, expectOk);
}

void CmdRename(const TString &oldKey, const TString &newKey, TTestContext &tc, bool expectOk = true) {
    TDeque<TString> oldKeys = {oldKey};
    TDeque<TString> newKeys = {newKey};
    CmdRename(oldKeys, newKeys, {}, tc, expectOk);
}

void CmdConcat(const TDeque<TString> &inputKeys, const TString &outputKey, const bool keepInputs, TTestContext &tc) {
    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;

    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        auto cmd = request->Record.AddCmdConcat();
        for (ui64 idx = 0; idx < inputKeys.size(); ++idx) {
            cmd->AddInputKeys(inputKeys[idx]);
        }
        cmd->SetOutputKey(outputKey);
        cmd->SetKeepInputs(keepInputs);
        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Record.HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.ConcatResultSize(), 1);
        UNIT_ASSERT(result->Record.GetConcatResult(0).HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetConcatResult(0).GetStatus(), NKikimrProto::OK);

        return true;
    });
}

void CmdDeleteRange(const TString &from, const bool includeFrom, const TString &to, const bool includeTo,
        TTestContext &tc, ui32 expectedStatus = (ui32)NMsgBusProxy::MSTATUS_OK) {
    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;

    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        auto deleteRange = request->Record.AddCmdDeleteRange();
        deleteRange->MutableRange()->SetFrom(from);
        deleteRange->MutableRange()->SetIncludeFrom(includeFrom);
        deleteRange->MutableRange()->SetTo(to);
        deleteRange->MutableRange()->SetIncludeTo(includeTo);
        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Record.HasStatus());
        if (expectedStatus == NMsgBusProxy::MSTATUS_OK) {
            UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.DeleteRangeResultSize(), 1);
            UNIT_ASSERT(result->Record.GetDeleteRangeResult(0).HasStatus());
            UNIT_ASSERT_EQUAL(result->Record.GetDeleteRangeResult(0).GetStatus(), NKikimrProto::OK);
        } else {
            UNIT_ASSERT_EQUAL_C(result->Record.GetStatus(), expectedStatus,
                    "Expected# " << (ui32)expectedStatus
                    << " Got# " << (ui32)result->Record.GetStatus()
                    << " ErrorReason# \"" << result->Record.GetErrorReason() << "\"");
        }

        return true;
    });
}

void CmdCopyRange(const TString &from, const bool includeFrom, const TString &to, const bool includeTo,
        const TString &prefixToAdd, const TString &prefixToRemove, TTestContext &tc) {
    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;

    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        auto copyRange = request->Record.AddCmdCopyRange();
        copyRange->MutableRange()->SetFrom(from);
        copyRange->MutableRange()->SetIncludeFrom(includeFrom);
        copyRange->MutableRange()->SetTo(to);
        copyRange->MutableRange()->SetIncludeTo(includeTo);
        copyRange->SetPrefixToAdd(prefixToAdd);
        copyRange->SetPrefixToRemove(prefixToRemove);
        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Record.HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.CopyRangeResultSize(), 1);
        UNIT_ASSERT(result->Record.GetCopyRangeResult(0).HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetCopyRangeResult(0).GetStatus(), NKikimrProto::OK);

        return true;
    });
}

template <typename TRequest>
struct TDesiredPair {
    typename TRequest::ProtoRecordType Request;
    typename TRequest::TResponse::ProtoRecordType Response;
};

template <>
struct TDesiredPair<TEvKeyValue::TEvRequest> {
    NKikimrClient::TKeyValueRequest Request;
    NKikimrClient::TKeyValueResponse Response;
};

void CheckResponse(NKikimrClient::TResponse &ar, NKikimrClient::TKeyValueResponse &er, ui64 line) {
    UNIT_ASSERT_VALUES_EQUAL_C(ar.ReadRangeResultSize(), er.ReadRangeResultSize(), "Line# " << line);
    for (size_t readRangeIdx = 0; readRangeIdx < ar.ReadRangeResultSize(); ++readRangeIdx) {
        const auto &aRange = ar.GetReadRangeResult(readRangeIdx);
        const auto &eRange = er.GetReadRangeResult(readRangeIdx);
        UNIT_ASSERT_C(aRange.HasStatus(), "Line# " << line);
        UNIT_ASSERT_C(eRange.HasStatus(), "Line# " << line);
        UNIT_ASSERT_EQUAL_C(aRange.GetStatus(), eRange.GetStatus(),
                NKikimrProto::EReplyStatus_Name((NKikimrProto::EReplyStatus)aRange.GetStatus()) << " Line# " << line);
        UNIT_ASSERT_VALUES_EQUAL_C(aRange.PairSize(), eRange.PairSize(), "Line# " << line);
        for (ui64 idx = 0; idx < aRange.PairSize(); ++idx) {
            const auto &aPair = aRange.GetPair(idx);
            const auto &ePair = eRange.GetPair(idx);
            UNIT_ASSERT_C(aPair.HasKey(), "Line# " << line);
            UNIT_ASSERT_C(ePair.HasKey(), "Line# " << line);
            if (ePair.HasValue()) {
                UNIT_ASSERT_C(aPair.HasValue(), "Line# " << line);
            } else {
                UNIT_ASSERT_C(!aPair.HasValue(), "Line# " << line);
            }
            UNIT_ASSERT_C(aPair.HasValueSize(), "Line# " << line);
            UNIT_ASSERT_VALUES_EQUAL_C(aPair.GetKey(), ePair.GetKey(), "Line# " << line);
            if (ePair.HasValue()) {
                UNIT_ASSERT_VALUES_EQUAL_C(aPair.GetValue(), ePair.GetValue(), "Line# " << line);
            }
            UNIT_ASSERT_C(aPair.HasCreationUnixTime(), "Line# " << line);
            //TODO: UNIT_ASSERT(aPair.GetCreationUnixTime() >= unixTime);
            if (ePair.HasCreationUnixTime()) {
                UNIT_ASSERT_VALUES_EQUAL_C(aPair.GetCreationUnixTime(), ePair.GetCreationUnixTime(), "Line# " << line);
            }
        }
    }
}

void RunRequest(TDesiredPair<TEvKeyValue::TEvRequest> &dp, TTestContext &tc, ui64 line) {
    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;

    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        request->Record = dp.Request;

        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);

        UNIT_ASSERT_C(result, "Line# " << line);
        UNIT_ASSERT_C(result->Record.HasStatus(), "Line# " << line);
        UNIT_ASSERT_EQUAL_C(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK, "Line# " << line);

        CheckResponse(result->Record, dp.Response, line);

        return true;
    });
}

void AddCmdReadRange(const TString &from, const bool includeFrom, const TString &to, const bool includeTo,
        const bool includeData, const ui64 limitBytes,
        const NKikimrClient::TKeyValueRequest::EPriority priority,
        const TDeque<TString> &expectedKeys, const TDeque<TString> &expectedValues, const TDeque<ui64>& expectedCreationUnixTimes,
        const NKikimrProto::EReplyStatus expectedStatus, TTestContext &tc, TDesiredPair<TEvKeyValue::TEvRequest> &dp) {
    Y_UNUSED(tc);
    Y_ABORT_UNLESS(!includeData || expectedKeys.size() == expectedValues.size());
    Y_ABORT_UNLESS(expectedCreationUnixTimes.empty() || (expectedCreationUnixTimes.size() == expectedKeys.size()));

    {
        auto cmd = dp.Request.AddCmdReadRange();
        auto range = cmd->MutableRange();
        range->SetFrom(from);
        range->SetIncludeFrom(includeFrom);
        range->SetTo(to);
        range->SetIncludeTo(includeTo);
        cmd->SetIncludeData(includeData);
        cmd->SetLimitBytes(limitBytes);
        cmd->SetPriority(priority);
    }
    {
        auto res = dp.Response.AddReadRangeResult();
        res->SetStatus(expectedStatus);
        size_t itemCount = std::max(expectedKeys.size(), expectedValues.size());
        for (size_t i = 0; i < itemCount; ++i) {
            auto pair = res->AddPair();
            if (i < expectedKeys.size()) {
                pair->SetKey(expectedKeys[i]);
            }
            if (i < expectedValues.size()) {
                pair->SetValue(expectedValues[i]);
            }
            if (i < expectedCreationUnixTimes.size()) {
                pair->SetCreationUnixTime(expectedCreationUnixTimes[i]);
            }
        }
    }
}

void AddCmdReadRange(const TString &from, const bool includeFrom, const TString &to, const bool includeTo,
        const bool includeData, const ui64 limitBytes,
        const NKikimrClient::TKeyValueRequest::EPriority priority,
        const TDeque<TString> &expectedKeys, const TDeque<TString> &expectedValues,
        const NKikimrProto::EReplyStatus expectedStatus, TTestContext &tc, TDesiredPair<TEvKeyValue::TEvRequest> &dp) {
    AddCmdReadRange(from, includeFrom,
                    to, includeTo,
                    includeData,
                    limitBytes,
                    priority,
                    expectedKeys, expectedValues, {},
                    expectedStatus,
                    tc,
                    dp);
}

void CmdGetStatus(const NKikimrClient::TKeyValueRequest::EStorageChannel storageChannel,
        const ui32 expectedStatusFlags, TTestContext &tc) {
    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;

    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        auto getStatus = request->Record.AddCmdGetStatus();
        getStatus->SetStorageChannel(storageChannel);
        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Record.HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatusResultSize(), 1);
        UNIT_ASSERT(result->Record.GetGetStatusResult(0).HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetGetStatusResult(0).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT(result->Record.GetGetStatusResult(0).HasStatusFlags());
        UNIT_ASSERT_EQUAL(result->Record.GetGetStatusResult(0).GetStatusFlags(), expectedStatusFlags);

        return true;
    });
}

void CmdSetExecutorFastLogPolicy(bool isAllowed, TTestContext &tc) {
    TAutoPtr<IEventHandle> handle;
    TEvKeyValue::TEvResponse *result;
    THolder<TEvKeyValue::TEvRequest> request;

    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        request.Reset(new TEvKeyValue::TEvRequest);
        auto cmd = request->Record.MutableCmdSetExecutorFastLogPolicy();
        cmd->SetIsAllowed(isAllowed);
        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Record.HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        UNIT_ASSERT(result->Record.HasSetExecutorFastLogPolicyResult());
        UNIT_ASSERT(result->Record.GetSetExecutorFastLogPolicyResult().HasStatus());
        UNIT_ASSERT_EQUAL(result->Record.GetSetExecutorFastLogPolicyResult().GetStatus(), NKikimrProto::OK);

        return true;
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// NEW SINGLE COMMAND TEST FUNCTIONS
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

template <typename T>
struct NotEq {
    T Value;

    bool Check(const T &value) const {
        return Value != value;
    }
};

struct TKeyValuePair {
    TString Key;
    TString Value;
    std::variant<std::monostate, ui64, NotEq<ui64>> CreationUnixTime = std::monostate();
};

template <typename TRequestEvent>
void SendRequest(const decltype(std::declval<TRequestEvent>().Record) &record, TTestContext &tc) {
    auto request = std::make_unique<TRequestEvent>();
    request->Record = record;
    TestLog("Send event# ", TypeName(*request));
    tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.release(), 0, GetPipeConfigWithRetries());
}

template <typename TRequestEvent>
void SendRequestEvent(std::unique_ptr<TRequestEvent> request, TTestContext &tc) {
    TestLog("Send event# ", TypeName(*request));
    tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.release(), 0, GetPipeConfigWithRetries());
}

template <typename TResponseEvent>
auto ReceiveResponse(TTestContext &tc) -> decltype(std::declval<TResponseEvent>().Record) {
    TestLog("Grab event# ", TypeName<TResponseEvent>());
    TAutoPtr<IEventHandle> handle;
    TResponseEvent *response = tc.Runtime->GrabEdgeEvent<TResponseEvent>(handle);
    TestLog("Received event# ", TypeName(*response));
    return response->Record;
}

std::unique_ptr<TEvKeyValue::TEvRequest> MakeReadRequest(ui64 cookie, const TVector<TString> &keys) {
    auto request = std::make_unique<TEvKeyValue::TEvRequest>();
    request->Record.SetCookie(cookie);
    for (const TString& key : keys) {
        auto read = request->Record.AddCmdRead();
        read->SetKey(key);
        read->SetPriority(NKikimrClient::TKeyValueRequest::REALTIME);
    }
    return request;
}

std::unique_ptr<TEvKeyValue::TEvRequest> MakeWriteRequest(ui64 cookie, const TString &key, const TString &value,
        NKikimrClient::TKeyValueRequest::EStorageChannel storageChannel) {
    auto request = std::make_unique<TEvKeyValue::TEvRequest>();
    request->Record.SetCookie(cookie);
    auto write = request->Record.AddCmdWrite();
    write->SetKey(key);
    write->SetValue(value);
    write->SetStorageChannel(storageChannel);
    write->SetPriority(NKikimrClient::TKeyValueRequest::REALTIME);
    return request;
}

NKikimrClient::TResponse ReceiveKeyValueResponse(TTestContext &tc) {
    return ReceiveResponse<TEvKeyValue::TEvResponse>(tc);
}

void CheckReadResponse(const NKikimrClient::TResponse &response, ui64 cookie, const TVector<TString> &values) {
    UNIT_ASSERT(response.HasCookie());
    UNIT_ASSERT_VALUES_EQUAL(response.GetCookie(), cookie);
    UNIT_ASSERT(response.HasStatus());
    UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), NMsgBusProxy::MSTATUS_OK);
    UNIT_ASSERT_VALUES_EQUAL(response.ReadResultSize(), values.size());
    for (ui32 i = 0; i < values.size(); ++i) {
        const auto& result = response.GetReadResult(i);
        UNIT_ASSERT(result.HasStatus());
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), static_cast<ui32>(NKikimrProto::OK));
        UNIT_ASSERT(result.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(result.GetValue(), values[i]);
    }
}

void CheckWriteResponse(const NKikimrClient::TResponse &response, ui64 cookie) {
    UNIT_ASSERT(response.HasCookie());
    UNIT_ASSERT_VALUES_EQUAL(response.GetCookie(), cookie);
    UNIT_ASSERT(response.HasStatus());
    UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), NMsgBusProxy::MSTATUS_OK);
    UNIT_ASSERT_VALUES_EQUAL(response.WriteResultSize(), 1);
    const auto& result = response.GetWriteResult(0);
    UNIT_ASSERT(result.HasStatus());
    UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), static_cast<ui32>(NKikimrProto::OK));
}

class TGetBlocker {
public:
    explicit TGetBlocker(TTestActorRuntime& runtime)
        : Runtime(runtime)
        , Holder(Runtime.AddObserver<TEvBlobStorage::TEvGet>(
            [this](TEvBlobStorage::TEvGet::TPtr& ev) {
                Process(ev);
            }))
    {}

    void BlockChannel(ui32 channel) {
        Y_ABORT_UNLESS(channel < BlockedChannels.size());
        BlockedChannels.set(channel);
    }

    ui32 Seen(ui32 channel) const {
        Y_ABORT_UNLESS(channel < SeenByChannel.size());
        return SeenByChannel[channel];
    }

    ui32 TotalSeen() const {
        ui32 total = 0;
        for (ui32 count : SeenByChannel) {
            total += count;
        }
        return total;
    }

    size_t BlockedSize() const {
        return Blocked.size();
    }

    size_t BlockedCount(ui32 channel) const {
        size_t count = 0;
        for (const auto& ev : Blocked) {
            if (TouchesChannel(ev, channel)) {
                ++count;
            }
        }
        return count;
    }

    void UnblockOne() {
        Y_ABORT_UNLESS(!Blocked.empty());
        auto ev = std::move(Blocked.front());
        Blocked.pop_front();
        SendBlocked(std::move(ev));
    }

    void UnblockAll() {
        while (!Blocked.empty()) {
            UnblockOne();
        }
    }

private:
    static bool TouchesChannel(const TEvBlobStorage::TEvGet::TPtr& ev, ui32 channel) {
        const auto *msg = ev->Get();
        for (ui32 i = 0; i < msg->QuerySize; ++i) {
            if (msg->Queries[i].Id.Channel() == channel) {
                return true;
            }
        }
        return false;
    }

    void Process(TEvBlobStorage::TEvGet::TPtr& ev) {
        IEventHandle *ptr = ev.Get();
        if (UnblockedOnce.erase(ptr)) {
            return;
        }

        bool shouldBlock = false;
        const auto *msg = ev->Get();
        for (ui32 i = 0; i < msg->QuerySize; ++i) {
            const ui32 channel = msg->Queries[i].Id.Channel();
            Y_ABORT_UNLESS(channel < SeenByChannel.size());
            ++SeenByChannel[channel];
            if (channel < BlockedChannels.size() && BlockedChannels.test(channel)) {
                shouldBlock = true;
            }
        }

        if (shouldBlock) {
            Blocked.emplace_back(std::move(ev));
        }
    }

    void SendBlocked(TEvBlobStorage::TEvGet::TPtr ev) {
        IEventHandle *ptr = ev.Get();
        UnblockedOnce.insert(ptr);
        const ui32 nodeIdx = ev->GetRecipientRewrite().NodeId() - Runtime.GetFirstNodeId();
        Runtime.Send(ev.Release(), nodeIdx, /* viaActorSystem */ true);
    }

private:
    TTestActorRuntime& Runtime;
    TTestActorRuntime::TEventObserverHolder Holder;
    std::array<ui32, 256> SeenByChannel = {};
    std::bitset<256> BlockedChannels;
    TDeque<TEvBlobStorage::TEvGet::TPtr> Blocked;
    THashSet<IEventHandle*> UnblockedOnce;
};

template <typename TRequestEvent>
void ExecuteEvent(TDesiredPair<TRequestEvent> &dp, TTestContext &tc) {
    DoWithRetry([&] {
        tc.Runtime->ResetScheduledCount();
        SendRequest<TRequestEvent>(dp.Request, tc);
        dp.Response = ReceiveResponse<typename TRequestEvent::TResponse>(tc);
        return true;
    });
}

NKikimrKeyValue::VacuumResponse SendVacuumRequest(ui64 generation, TTestContext &tc) {
    TDesiredPair<TEvKeyValue::TEvVacuumRequest> dp;
    dp.Request.set_generation(generation);
    ExecuteEvent(dp, tc);
    return dp.Response;
}


void SendWrite(TTestContext &tc, const TDeque<TKeyValuePair> &pairs, ui64 lockedGeneration, ui64 storageChannel,
        NKikimrKeyValue::Priorities::Priority priority)
{
    NKikimrKeyValue::ExecuteTransactionRequest et;

    for (auto &[key, value, creationUnixTime] : pairs) {
        NKikimrKeyValue::ExecuteTransactionRequest::Command *cmd = et.add_commands();
        NKikimrKeyValue::ExecuteTransactionRequest::Command::Write *write = cmd->mutable_write();

        write->set_key(key);
        write->set_value(value);
        write->set_storage_channel(storageChannel);
        write->set_priority(priority);
    }

    et.set_tablet_id(tc.TabletId);
    et.set_lock_generation(lockedGeneration);

    SendRequest<TEvKeyValue::TEvExecuteTransaction>(et, tc);
}

template <NKikimrKeyValue::Statuses::ReplyStatus ExpectedStatus = NKikimrKeyValue::Statuses::RSTATUS_OK>
void ExecuteWrite(TTestContext &tc, const TDeque<TKeyValuePair> &pairs, ui64 lockedGeneration, ui64 storageChannel,
        NKikimrKeyValue::Priorities::Priority priority)
{
    TDesiredPair<TEvKeyValue::TEvExecuteTransaction> dp;

    for (auto &[key, value, creationUnixTime] : pairs) {
        NKikimrKeyValue::ExecuteTransactionRequest::Command *cmd = dp.Request.add_commands();
        NKikimrKeyValue::ExecuteTransactionRequest::Command::Write *write = cmd->mutable_write();

        write->set_key(key);
        write->set_value(value);
        write->set_storage_channel(storageChannel);
        write->set_priority(priority);
    }

    dp.Request.set_tablet_id(tc.TabletId);
    dp.Request.set_lock_generation(lockedGeneration);

    ExecuteEvent(dp, tc);
    UNIT_ASSERT_C(dp.Response.status() == ExpectedStatus,
            "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
            << " exp# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(ExpectedStatus)
            << " msg# " << dp.Response.msg());
}

enum class EBorderKind {
    Include,
    Exclude,
    Without
};

template <bool IsSuccess = true>
void ExecuteDeleteRange(TTestContext &tc,
        const TString &from, EBorderKind fromKind,
        const TString &to, EBorderKind toKind,
        ui64 lock_generation)
{
    TDesiredPair<TEvKeyValue::TEvExecuteTransaction> dp;
    dp.Request.set_lock_generation(lock_generation);
    dp.Request.set_tablet_id(tc.TabletId);

    NKikimrKeyValue::ExecuteTransactionRequest::Command *cmd = dp.Request.add_commands();
    NKikimrKeyValue::ExecuteTransactionRequest::Command::DeleteRange *deleteRange = cmd->mutable_delete_range();

    auto *r = deleteRange->mutable_range();

    switch (fromKind) {
    case EBorderKind::Include:
        r->set_from_key_inclusive(from);
        break;
    case EBorderKind::Exclude:
        r->set_from_key_exclusive(from);
        break;
    case EBorderKind::Without:
        break;
    }

    switch (toKind) {
    case EBorderKind::Include:
        r->set_to_key_inclusive(to);
        break;
    case EBorderKind::Exclude:
        r->set_to_key_exclusive(to);
        break;
    case EBorderKind::Without:
        break;
    }

    ExecuteEvent(dp, tc);
    if constexpr (IsSuccess) {
        UNIT_ASSERT_C(dp.Response.status() == NKikimrKeyValue::Statuses::RSTATUS_OK,
                "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
                << " msg# " << dp.Response.msg());
    } else {
        UNIT_ASSERT_C(dp.Response.status() == NKikimrKeyValue::Statuses::RSTATUS_INTERNAL_ERROR,
                "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
                << " msg# " << dp.Response.msg());
    }
}


template <bool IsSuccess = true>
void ExecuteCopyRange(TTestContext &tc,
        const TString &from, EBorderKind fromKind,
        const TString &to, EBorderKind toKind,
        ui64 lock_generation, const TString &prefixToAdd, const TString &prefixToRemove)
{
   TDesiredPair<TEvKeyValue::TEvExecuteTransaction> dp;
    dp.Request.set_lock_generation(lock_generation);
    dp.Request.set_tablet_id(tc.TabletId);

    NKikimrKeyValue::ExecuteTransactionRequest::Command *cmd = dp.Request.add_commands();
    NKikimrKeyValue::ExecuteTransactionRequest::Command::CopyRange *copyRange = cmd->mutable_copy_range();

    auto *r = copyRange->mutable_range();
    switch (fromKind) {
    case EBorderKind::Include:
        r->set_from_key_inclusive(from);
        break;
    case EBorderKind::Exclude:
        r->set_from_key_exclusive(from);
        break;
    case EBorderKind::Without:
        break;
    }

    switch (toKind) {
    case EBorderKind::Include:
        r->set_to_key_inclusive(to);
        break;
    case EBorderKind::Exclude:
        r->set_to_key_exclusive(to);
        break;
    case EBorderKind::Without:
        break;
    }

    copyRange->set_prefix_to_remove(prefixToRemove);
    copyRange->set_prefix_to_add(prefixToAdd);

    ExecuteEvent(dp, tc);
    if constexpr (IsSuccess) {
        UNIT_ASSERT_C(dp.Response.status() == NKikimrKeyValue::Statuses::RSTATUS_OK,
                "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
                << " msg# " << dp.Response.msg());
    } else {
        UNIT_ASSERT_C(dp.Response.status() == NKikimrKeyValue::Statuses::RSTATUS_INTERNAL_ERROR,
                "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
                << " msg# " << dp.Response.msg());
    }
}


struct TKeyRenamePair {
    TString OldKey;
    TString NewKey;
};

template <NKikimrKeyValue::Statuses::ReplyStatus ExpectedStatus = NKikimrKeyValue::Statuses::RSTATUS_OK>
void ExecuteRename(TTestContext &tc, const TDeque<TKeyRenamePair> &pairs, ui64 lockedGeneration)
{
    TDesiredPair<TEvKeyValue::TEvExecuteTransaction> dp;

    for (auto &[oldKey, newKey] : pairs) {
        NKikimrKeyValue::ExecuteTransactionRequest::Command *cmd = dp.Request.add_commands();
        NKikimrKeyValue::ExecuteTransactionRequest::Command::Rename *rename = cmd->mutable_rename();

        rename->set_old_key(oldKey);
        rename->set_new_key(newKey);
    }

    dp.Request.set_tablet_id(tc.TabletId);
    dp.Request.set_lock_generation(lockedGeneration);

    ExecuteEvent(dp, tc);
    UNIT_ASSERT_C(dp.Response.status() == ExpectedStatus,
            "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
            << " msg# " << dp.Response.msg());
}

template <bool IsSuccess = true>
void ExecuteConcat(TTestContext &tc, const TString &newKey, const TDeque<TString> &inputKeys, ui64 lockedGeneration,
        bool keepKeys)
{
    TDesiredPair<TEvKeyValue::TEvExecuteTransaction> dp;

    NKikimrKeyValue::ExecuteTransactionRequest::Command *cmd = dp.Request.add_commands();
    NKikimrKeyValue::ExecuteTransactionRequest::Command::Concat *concat = cmd->mutable_concat();

    concat->set_output_key(newKey);
    concat->set_keep_inputs(keepKeys);
    for (auto &key : inputKeys) {
        concat->add_input_keys(key);
    }

    dp.Request.set_tablet_id(tc.TabletId);
    dp.Request.set_lock_generation(lockedGeneration);

    ExecuteEvent(dp, tc);
    if constexpr (IsSuccess) {
        UNIT_ASSERT_C(dp.Response.status() == NKikimrKeyValue::Statuses::RSTATUS_OK,
                "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
                << " msg# " << dp.Response.msg());
    } else {
        UNIT_ASSERT_C(dp.Response.status() == NKikimrKeyValue::Statuses::RSTATUS_INTERNAL_ERROR,
                "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
                << " msg# " << dp.Response.msg());
    }
}


template <NKikimrKeyValue::Statuses::ReplyStatus ExpectedStatus = NKikimrKeyValue::Statuses::RSTATUS_OK>
void ExecuteRead(TTestContext &tc, const TString &key, const TString &expectedValue, ui64 offset, ui32 size,
        ui64 lock_generation, ui64 limit_bytes=0)
{
    TDesiredPair<TEvKeyValue::TEvRead> dp;
    dp.Request.set_key(key);
    dp.Request.set_offset(offset);
    dp.Request.set_size(size);
    dp.Request.set_lock_generation(lock_generation);
    dp.Request.set_tablet_id(tc.TabletId);
    dp.Request.set_limit_bytes(limit_bytes);
    ExecuteEvent(dp, tc);

    UNIT_ASSERT_C(dp.Response.status() == ExpectedStatus,
            "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
            << " exp# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(ExpectedStatus)
            << " msg# " << dp.Response.msg());
    if constexpr (ExpectedStatus == NKikimrKeyValue::Statuses::RSTATUS_OK
            || ExpectedStatus == NKikimrKeyValue::Statuses::RSTATUS_OVERRUN)
    {
        UNIT_ASSERT(dp.Response.value() == expectedValue);
        if (size) {
            UNIT_ASSERT_VALUES_EQUAL(dp.Response.requested_size(), size);
        }
    } else {
        UNIT_ASSERT(dp.Response.value() == "");
    }
    UNIT_ASSERT_VALUES_EQUAL(dp.Response.requested_key(), key);
    UNIT_ASSERT_VALUES_EQUAL(dp.Response.requested_offset(), offset);
}


template <NKikimrKeyValue::Statuses::ReplyStatus ExpectedStatus = NKikimrKeyValue::Statuses::RSTATUS_OK>
void ExecuteReadRange(TTestContext &tc,
        const TString &from, EBorderKind fromKind,
        const TString &to, EBorderKind toKind,
        const TDeque<TKeyValuePair> &expectedPairs,
        ui64 lock_generation, bool includeData, ui64 limitBytes)
{
    TDesiredPair<TEvKeyValue::TEvReadRange> dp;

    dp.Request.set_lock_generation(lock_generation);
    dp.Request.set_include_data(includeData);
    dp.Request.set_limit_bytes(limitBytes);
    dp.Request.set_tablet_id(tc.TabletId);

    auto *r = dp.Request.mutable_range();
    switch (fromKind) {
    case EBorderKind::Include:
        r->set_from_key_inclusive(from);
        break;
    case EBorderKind::Exclude:
        r->set_from_key_exclusive(from);
        break;
    case EBorderKind::Without:
        break;
    }

    switch (toKind) {
    case EBorderKind::Include:
        r->set_to_key_inclusive(to);
        break;
    case EBorderKind::Exclude:
        r->set_to_key_exclusive(to);
        break;
    case EBorderKind::Without:
        break;
    }

    ExecuteEvent(dp, tc);
    UNIT_ASSERT_C(dp.Response.status() == ExpectedStatus,
            "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
            << " exp# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(ExpectedStatus)
            << " msg# " << dp.Response.msg());
    if constexpr (ExpectedStatus == NKikimrKeyValue::Statuses::RSTATUS_OK) {
        UNIT_ASSERT_VALUES_EQUAL(dp.Response.pair_size(), expectedPairs.size());
        for (ui32 idx = 0; idx < expectedPairs.size(); ++idx) {
            auto &pair = dp.Response.pair(idx);
            UNIT_ASSERT_C(pair.status() == NKikimrKeyValue::Statuses::RSTATUS_OK ||
                    pair.status() == NKikimrKeyValue::Statuses::RSTATUS_ERROR,
                    "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(pair.status())
                    << " msg# " << dp.Response.msg());
            UNIT_ASSERT_VALUES_EQUAL_C(pair.key(), expectedPairs[idx].Key, "msg# " << dp.Response.msg());
            UNIT_ASSERT_VALUES_EQUAL_C(pair.value(), expectedPairs[idx].Value, "msg# " << dp.Response.msg());

            if (std::holds_alternative<ui64>(expectedPairs[idx].CreationUnixTime)) {
                UNIT_ASSERT_VALUES_EQUAL_C(pair.creation_unix_time(), std::get<ui64>(expectedPairs[idx].CreationUnixTime), "msg# " << dp.Response.msg());
            } else if (std::holds_alternative<NotEq<ui64>>(expectedPairs[idx].CreationUnixTime)) {
                UNIT_ASSERT_VALUES_UNEQUAL_C(pair.creation_unix_time(), std::get<NotEq<ui64>>(expectedPairs[idx].CreationUnixTime).Value, "msg# " << dp.Response.msg());
            }
        }
    }
}


template <NKikimrKeyValue::Statuses::ReplyStatus ExpectedStatus = NKikimrKeyValue::Statuses::RSTATUS_OK>
void ExecuteGetStatus(TTestContext &tc, const TDeque<ui32> &channels, ui64 lock_generation) {
    TDesiredPair<TEvKeyValue::TEvGetStorageChannelStatus> dp;
    dp.Request.set_lock_generation(lock_generation);
    dp.Request.set_tablet_id(tc.TabletId);
    for (ui32 channel : channels) {
        dp.Request.add_storage_channel(channel);
    }

    ExecuteEvent(dp, tc);
    UNIT_ASSERT_C(dp.Response.status() == ExpectedStatus,
            "got# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(dp.Response.status())
            << " exp# " << NKikimrKeyValue::Statuses_ReplyStatus_Name(ExpectedStatus)
            << " msg# " << dp.Response.msg());
    if constexpr (ExpectedStatus == NKikimrKeyValue::Statuses::RSTATUS_OK) {
        for (auto &channel : dp.Response.storage_channel()) {
            UNIT_ASSERT(channel.status() == NKikimrKeyValue::Statuses::RSTATUS_OK);
        }
    }
}

void ExecuteObtainLock(TTestContext &tc, ui64 expectedLockGeneration) {
    TDesiredPair<TEvKeyValue::TEvAcquireLock> dp;
    dp.Request.set_tablet_id(tc.TabletId);
    ExecuteEvent(dp, tc);
    UNIT_ASSERT_VALUES_EQUAL(dp.Response.lock_generation(), expectedLockGeneration);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TEST CASES
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST(TestBasicWriteRead) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteWrite(tc, {{"key", "value"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRead(tc, "key", "value", 0, 0, 0);
    });
}

Y_UNIT_TEST(TestBasicWriteReadWithOffset) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteWrite(tc, {{"key", "value"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRead(tc, "key", "lue", 2, 0, 0);
        ExecuteRead(tc, "key", "al", 1, 2, 0);
        ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_NOT_FOUND>(tc, "missing", "", (1ULL << 32) + 3, 0, 0);
    });
}

Y_UNIT_TEST(TestBasicWriteReadOverrun) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteWrite(tc, {{"key", "value"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ui64 limitBytes = 1 + 5 + 3 // Key id, length
                    + 1 + 5 + 1 // Value id, length, value
                    + 1 + 8 // Offset id, value
                    + 1 + 8 // Size id, value
                    + 1 + 1 // Status id, value
                    ;
        ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_OVERRUN>(tc, "key", "v", 0, 0, 0, limitBytes);
    });
}

Y_UNIT_TEST(TestBasicWriteReadOverrunLimitBeyondRequest) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteWrite(tc, {{"key", "value"}, {"empty", ""}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        // the limit covers the read result metadata and the requested data, but not the error message reservation
        constexpr ui64 limitBytes = 64;
        ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_OVERRUN>(tc, "key", "value", 0, 0, 0, limitBytes);
        ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_OVERRUN>(tc, "key", "va", 0, 2, 0, limitBytes);
        ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_OVERRUN>(tc, "empty", "", 0, 0, 0, limitBytes);
        ExecuteRead(tc, "key", "value", 0, 0, 0);
    });
}

Y_UNIT_TEST(TestWriteReadDeleteWithRestartsThenResponseOk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdWrite("key", "value", NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {"value"}, {}, tc);
        CmdDeleteRange("key", true, "key", true, tc);
        CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {""}, {true}, tc);
    });
}

Y_UNIT_TEST(TestWriteReadPatchRead) {
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);
    CmdWrite("key", "value", NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
        {"value"}, {}, tc);
    TVector<TDiff> diffs = {TDiff{0, "m"}, TDiff{2, "t"}, TDiff{4, "r"}};
    CmdPatch("key", "key2", diffs, NKikimrClient::TKeyValueRequest::MAIN, tc);
    CmdRead({"key2"}, NKikimrClient::TKeyValueRequest::REALTIME,
        {"matur"}, {}, tc);
}

Y_UNIT_TEST(TestWriteReadDeleteWithRestartsAndCatchCollectGarbageEvents) {
    TTestContext tc;
    TMaybe<TActorId> tabletActor;
    bool firstCollect = true;
    auto setup = [&] (TTestActorRuntime &runtime) {
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (tabletActor && *tabletActor == event->Recipient && event->GetTypeRewrite() == TEvBlobStorage::TEvCollectGarbageResult::EventType) {
                TestLog("CollectGarbageResult!!! ", event->Sender, "->", event->Recipient, " Cookie# ", event->Cookie);
            }
            if (tabletActor && *tabletActor == event->Sender && event->GetTypeRewrite() == TEvBlobStorage::TEvCollectGarbage::EventType) {
                TestLog("CollectGarbage!!! ", event->Sender, "->", event->Recipient, " Cookie# ", event->Cookie);
                if (!firstCollect) {
                    TestLog("Drop!");
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            if (tabletActor && *tabletActor == event->Recipient && event->GetTypeRewrite() == TEvKeyValue::TEvCollect::EventType) {
                TestLog("Collect!!! ", event->Sender, "->", event->Recipient, " Cookie# ", event->Cookie);
                if (firstCollect) {
                    TestLog("Drop!");
                    runtime.Send(new IEventHandle(event->Recipient, event->Recipient, new TKikimrEvents::TEvPoisonPill));
                    firstCollect = false;
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        runtime.SetRegistrationObserverFunc([&](TTestActorRuntimeBase& runtime, const TActorId& /*parentId*/, const TActorId& actorId) {
            if (TypeName(*runtime.FindActor(actorId)) == "NKikimr::NKeyValue::TKeyValueFlat") {
                tabletActor = actorId;
                TestLog("KV tablet was created ", actorId);
            }
        });
    };
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, setup, activeZone);
    ExecuteWrite(tc, {{"key", "value"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    tc.Runtime->Send(new IEventHandle(*tabletActor, *tabletActor, new TKikimrEvents::TEvPoisonPill));
    TestLog("After the first death");
    ExecuteWrite(tc, {{"key1", "value1"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    ExecuteWrite(tc, {{"key2", "value2"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    ExecuteRead(tc, "key", "value", 0, 0, 0);
    TestLog("Before delete range");
    ExecuteDeleteRange(tc, "key", EBorderKind::Include, "key", EBorderKind::Include, 0);
    TestLog("After delete range");
    ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_NOT_FOUND>(tc, "key", "", 0, 0, 0);
    ExecuteRead(tc, "key1", "value1", 0, 0, 0);
}


Y_UNIT_TEST(TestBlockedEvGetRequest) {
    std::optional<TActorId> tabletActor;
    std::optional<TActorId> dsProxyActor;
    std::optional<ui64> keyValueTabletId;
    std::optional<ui32> keyValueTabletGeneration;
    auto setup = [&] (TTestActorRuntime &runtime) {
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::TEvGet::EventType) {
                if (tabletActor && *tabletActor == event->Sender) {
                    // key value tablet reads from dsproxy
                    dsProxyActor = event->Recipient;
                }

                auto readerTabletData = event->Get<TEvBlobStorage::TEvGet>()->ReaderTabletData;
                if (readerTabletData) {
                    keyValueTabletId = readerTabletData->Id;
                    keyValueTabletGeneration = readerTabletData->Generation;
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        });
        runtime.SetRegistrationObserverFunc([&](TTestActorRuntimeBase&, const TActorId& /*parentId*/, const TActorId& actorId) {
            if (TypeName(*runtime.FindActor(actorId)) == "NKikimr::NKeyValue::TKeyValueStorageReadRequest") {
                tabletActor = actorId;
            }
        });
    };
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, setup, activeZone);
    ExecuteWrite(tc, {{"key", "value"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    ExecuteRead(tc, "key", "value", 0, 0, 0);

    // block current generation of the key value tablet
    UNIT_ASSERT(tabletActor);
    UNIT_ASSERT(dsProxyActor);
    UNIT_ASSERT(keyValueTabletId);
    UNIT_ASSERT(keyValueTabletGeneration);
    auto generation = *keyValueTabletGeneration;
    auto ev = std::make_unique<TEvBlobStorage::TEvBlock>(*keyValueTabletId, generation, TInstant::Max());
    tc.Runtime->Send(new IEventHandle(*dsProxyActor, *tabletActor, ev.release()));

    // read with the blocked generation should fail and lead to a restart of the key value tablet
    ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_BLOCKED>(tc, "key", "", 0, 0, 0);
    // read data through the newly created key value tablet
    ExecuteRead(tc, "key", "value", 0, 0, 0);
    // check that the key value tablet has indeed restarted
    UNIT_ASSERT(generation < *keyValueTabletGeneration);
}

Y_UNIT_TEST(TestWriteReadDeleteWithRestartsAndCatchCollectGarbageEventsWithSlowInitialGC) {
    TTestContext tc;
    TMaybe<TActorId> tabletActor;
    TMaybe<TActorId> collectorActor;
    ui32 collectStep = 1;
    TQueue<TAutoPtr<IEventHandle>> savedInitialEvents;

    auto setup = [&] (TTestActorRuntime &runtime) {
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            //TestLog("Event ", (event && event->GetBase() ? TypeName(*event->GetBase()) : "unknown"), ' ', event->Sender, "->", event->Recipient);
            if (tabletActor && *tabletActor == event->Recipient && event->GetTypeRewrite() == TEvBlobStorage::TEvCollectGarbageResult::EventType) {
                if (collectStep == 2) {
                    savedInitialEvents.push(event);
                    TestLog("Event drop; saved intial GCresult");
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            if (tabletActor && *tabletActor == event->Recipient && event->GetTypeRewrite() == TEvKeyValue::TEvCollect::EventType) {
                switch (collectStep++) {
                    case 1: {
                        runtime.Send(new IEventHandle(event->Recipient, event->Recipient, new TKikimrEvents::TEvPoisonPill));
                        TestLog("Event drop; Collect; Tablet was poisoned");
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        runtime.SetRegistrationObserverFunc([&](TTestActorRuntimeBase& runtime, const TActorId& parentId, const TActorId& actorId) {
            if (tabletActor && *tabletActor == parentId) {
                TestLog("CreateActor by KV ", actorId, ' ', TypeName(*runtime.FindActor(actorId)));
            }
            if (TypeName(*runtime.FindActor(actorId)) == "NKikimr::NKeyValue::TKeyValueFlat") {
                tabletActor = actorId;
            }
            if (tabletActor && *tabletActor == parentId && TypeName(*runtime.FindActor(actorId)) == "NKikimr::NKeyValue::TKeyValueCollector") {
                collectorActor = actorId;
            }
        });
    };
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, setup, activeZone);
    ExecuteWrite(tc, {{"key", "value"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    tc.Runtime->Send(new IEventHandle(*tabletActor, *tabletActor, new TKikimrEvents::TEvPoisonPill));
    ExecuteWrite(tc, {{"key1", "value1"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    ExecuteWrite(tc, {{"key2", "value2"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    ExecuteRead(tc, "key", "value", 0, 0, 0);
    ExecuteDeleteRange(tc, "key", EBorderKind::Include, "key", EBorderKind::Include, 0);
    ExecuteWrite(tc, {{"key3", "value2"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);


    TDispatchOptions options2;
    options2.FinalEvents.push_back(TEvKeyValue::TEvCollect::EventType);

    bool onlyOneCollect = false;
    try {
        TestLog("Second dispatch");
        tc.Runtime->DispatchEvents(options2);
    } catch (NActors::TSchedulingLimitReachedException) {
        onlyOneCollect = true;
        TestLog("Exception was catch");
    }

    while (savedInitialEvents.size()) {
        tc.Runtime->Send(savedInitialEvents.front().Release());
        savedInitialEvents.pop();
    }

    TestLog("Third dispatch ", collectStep);
    UNIT_ASSERT_VALUES_EQUAL(collectStep, 2);

    ExecuteWrite(tc, {{"key4", "value2"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    ExecuteWrite(tc, {{"key5", "value2"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    ExecuteWrite(tc, {{"key6", "value2"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

    UNIT_ASSERT_VALUES_EQUAL(collectStep, 3);
    UNIT_ASSERT(onlyOneCollect);
}


Y_UNIT_TEST(TestWriteReadDeleteWithRestartsThenResponseOkWithNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteWrite(tc, {{"key", "value"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRead(tc, "key", "value", 0, 0, 0);
        ExecuteDeleteRange(tc, "key", EBorderKind::Include, "key", EBorderKind::Include, 0);
        ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_NOT_FOUND>(tc, "key", "", 0, 0, 0);
    });
}


Y_UNIT_TEST(TestRewriteThenLastValue) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        TVector<NKikimrClient::TKeyValueRequest::EStorageChannel> channels =
            {NKikimrClient::TKeyValueRequest::MAIN, NKikimrClient::TKeyValueRequest::INLINE};
        for (auto &ch1 : channels) {
            for (auto &ch2 : channels) {
                CmdWrite("key", "value", ch1,
                    NKikimrClient::TKeyValueRequest::REALTIME, tc);
                CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
                    {"value"}, {}, tc);
                CmdWrite("key", "updated", ch2,
                    NKikimrClient::TKeyValueRequest::REALTIME, tc);
                CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
                    {"updated"}, {}, tc);
            }
        }
    });
}


Y_UNIT_TEST(TestRewriteThenLastValueNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        TVector<ui32> channels = {0, 1};
        for (auto &ch1 : channels) {
            for (auto &ch2 : channels) {
                ExecuteWrite(tc, {{"key", "value"}}, 0, ch1, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
                ExecuteRead(tc, "key", "value", 0, 0, 0);
                ExecuteWrite(tc, {{"key", "updated"}}, 0, ch2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
                ExecuteRead(tc, "key", "updated", 0, 0, 0);
            }
        }
    });
}


Y_UNIT_TEST(TestWriteTrimWithRestartsThenResponseOk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdWrite("key", "value", NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);

        for (i32 retriesLeft = 2; retriesLeft > 0; --retriesLeft) {
            try {
                THolder<TEvKeyValue::TEvRequest> request(new TEvKeyValue::TEvRequest);
                auto trim = request->Record.MutableCmdTrimLeakedBlobs();
                trim->SetMaxItemsToTrim(100);
                tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
                TAutoPtr<IEventHandle> handle;
                TEvKeyValue::TEvResponse *result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
                UNIT_ASSERT(result);
                UNIT_ASSERT(result->Record.HasStatus());
                UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
                retriesLeft = 0;
            } catch (NActors::TSchedulingLimitReachedException) {
                UNIT_ASSERT(retriesLeft == 2);
            }
        }

    });
}

Y_UNIT_TEST(TestIncorrectRequestThenResponseError) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        activeZone = false;

        TAutoPtr<IEventHandle> handle;
        TEvKeyValue::TEvResponse *result;
        THolder<TEvKeyValue::TEvRequest> request;
        try {
            tc.Runtime->ResetScheduledCount();
            request.Reset(new TEvKeyValue::TEvRequest);
            auto write = request->Record.AddCmdWrite();
            //write->SetKey("k");
            write->SetValue("v");
            write->SetStorageChannel(NKikimrClient::TKeyValueRequest::MAIN);
            write->SetPriority(NKikimrClient::TKeyValueRequest::REALTIME);
            tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
            result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
            UNIT_ASSERT(result);
            UNIT_ASSERT(result->Record.HasStatus());
            UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_INTERNALERROR);

            request.Reset(new TEvKeyValue::TEvRequest);
            auto write2 = request->Record.AddCmdWrite();
            write2->SetKey("k");
            //write->SetValue("v");
            write2->SetStorageChannel(NKikimrClient::TKeyValueRequest::MAIN);
            write2->SetPriority(NKikimrClient::TKeyValueRequest::REALTIME);
            tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
            result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
            UNIT_ASSERT(result);
            UNIT_ASSERT(result->Record.HasStatus());
            UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_INTERNALERROR);

            CmdRename("2", "3", tc, false);

        } catch (NActors::TSchedulingLimitReachedException) {
            UNIT_ASSERT(false);
        }

    });
}

Y_UNIT_TEST(TestInlineWriteReadDeleteWithRestartsThenResponseOk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdWrite("key", "value", NKikimrClient::TKeyValueRequest::INLINE,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {"value"}, {}, tc);
        CmdDeleteRange("key", true, "key", true, tc);
        CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {""}, {true}, tc);
    });
}


Y_UNIT_TEST(TestInlineWriteReadDeleteWithRestartsThenResponseOkNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteWrite(tc, {{"key", "value"}}, 0, 1, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRead(tc, "key", "value", 0, 0, 0);
        ExecuteDeleteRange(tc, "key", EBorderKind::Include, "key", EBorderKind::Include, 0);
        ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_NOT_FOUND>(tc, "key", "", 0, 0, 0);
    });
}


Y_UNIT_TEST(TestWrite200KDeleteThenResponseError) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        tc.Runtime->GetAppData(0).AllowHugeKeyValueDeletes = false;
        tc.Runtime->SetDispatchedEventsLimit(10'000'0000);
        activeZone = false;
        const ui32 BatchCount = 60;
        const ui32 ItemsPerBatch = 2048;
        for (ui32 i = 0; i < BatchCount; ++i) {
            TDeque<TString> keys;
            TDeque<TString> values;
            for (ui32 j = 0; j < ItemsPerBatch; ++j) {
                TString key = Sprintf("k%08" PRIu32, i * ItemsPerBatch + j);
                keys.push_back(key);
                values.push_back(TString("v"));
            }
            CmdWrite(keys, values, //NKikimrClient::TKeyValueRequest::INLINE,
                    NKikimrClient::TKeyValueRequest::MAIN,
                    NKikimrClient::TKeyValueRequest::BACKGROUND, tc); // Background is selected to increase coverage
        }
        CmdDeleteRange("a", true, "z", true, tc, NMsgBusProxy::MSTATUS_INTERNALERROR);
    });
}


Y_UNIT_TEST(TestWrite200KDeleteThenResponseErrorNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        tc.Runtime->GetAppData(0).AllowHugeKeyValueDeletes = false;
        tc.Runtime->SetDispatchedEventsLimit(10'000'0000);
        activeZone = false;
        const ui32 BatchCount = 60;
        const ui32 ItemsPerBatch = 2048;
        for (ui32 i = 0; i < BatchCount; ++i) {
            TDeque<TKeyValuePair> pairs;
            for (ui32 j = 0; j < ItemsPerBatch; ++j) {
                TString key = Sprintf("k%08" PRIu32, i * ItemsPerBatch + j);
                pairs.push_back({key, TString("v")});
            }
            ExecuteWrite(tc, pairs, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_BACKGROUND);
        }
        ExecuteDeleteRange<false>(tc, "a", EBorderKind::Include, "z", EBorderKind::Include, 0);
    });
}


/*Y_UNIT_TEST(TestWrite16MillionReadDeleteWithRestartsThenResponseOk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TInstant startTime = TInstant::Now();
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        activeZone = false;
        const ui32 BatchCount = 4;
        //const ui32 ItemsPerBatch = 2048000;
        const ui32 ItemsPerBatch = 2048;
        for (ui32 i = 0; i < BatchCount; ++i) {
            Cerr << "i=" << i << " Duration=" << (TInstant::Now() - startTime).Seconds() << Endl;
            TDeque<TString> keys;
            TDeque<TString> values;
            for (ui32 j = 0; j < ItemsPerBatch; ++j) {
                TString key = Sprintf("k%08" PRIu32, i * ItemsPerBatch + j);
                keys.push_back(key);
                values.push_back(TString("v"));
            }
            CmdWrite(keys, values, //NKikimrClient::TKeyValueRequest::INLINE,
                    NKikimrClient::TKeyValueRequest::MAIN,
                    NKikimrClient::TKeyValueRequest::REALTIME, tc);
        }
        //activeZone = true;
//        CmdRead({"k00100500"}, NKikimrClient::TKeyValueRequest::REALTIME,
//            {"v"}, {}, tc);
//        CmdDeleteRange("a", true, "z", true, tc, NMsgBusProxy::MSTATUS_INTERNALERROR);
        ui32 deleteBatchSize = 200;
        ui32 deleteBatchCount = (BatchCount * ItemsPerBatch + deleteBatchSize - 1) / deleteBatchSize;
        for (ui32 batch = 0; batch < deleteBatchCount; ++batch) {
            Cerr << "batch=" << batch << " Duration=" << (TInstant::Now() - startTime).Seconds() << Endl;
            TString k1 = Sprintf("k%08" PRIu32, batch * deleteBatchSize);
            TString k2 = Sprintf("k%08" PRIu32, (batch + 1) * deleteBatchSize);
            CmdDeleteRange(k1, true, k2, false, tc);
        }

        CmdRead({"k00100500"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {""}, {true}, tc);
    });
}
*/

Y_UNIT_TEST(TestWriteReadWithRestartsThenResponseOk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        TDeque<TString> keys;
        TDeque<TString> values;
        {
            TStringStream value;
            for (ui32 itemIdx = 0; itemIdx <= 4; ++itemIdx) {
                value << "x";
                keys.push_back(Sprintf("key%" PRIu32, itemIdx));
                values.push_back(value.Str());
            }
        }
        CmdWrite(keys, values, NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;
        for (ui32 itemIdx = 1; itemIdx < 4; ++itemIdx) {
            expectedKeys.push_back(keys[itemIdx]);
            expectedValues.push_back(values[itemIdx]);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("key1", true, "key4", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                    expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("key0", false, "key4", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                    expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("key0", false, "key3", true, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                    expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
    });
}


Y_UNIT_TEST(TestWriteReadWithRestartsThenResponseOkNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        TDeque<TKeyValuePair> pairs;
        {
            TStringBuilder value;
            for (ui32 itemIdx = 0; itemIdx <= 4; ++itemIdx) {
                value << "x";
                pairs.push_back({Sprintf("key%" PRIu32, itemIdx), TString(value)});
            }
        }

        ExecuteWrite(tc, pairs, 0, NKikimrClient::TKeyValueRequest::MAIN, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

        TDeque<TKeyValuePair> expectedPairs;
        for (ui32 itemIdx = 1; itemIdx < 4; ++itemIdx) {
            expectedPairs.push_back(pairs[itemIdx]);
        }

        ExecuteReadRange(tc, "key1", EBorderKind::Include, "key4", EBorderKind::Exclude, expectedPairs, 0, true, 0);
        ExecuteReadRange(tc, "key0", EBorderKind::Exclude, "key4", EBorderKind::Exclude, expectedPairs, 0, true, 0);
        ExecuteReadRange(tc, "key0", EBorderKind::Exclude, "key3", EBorderKind::Include, expectedPairs, 0, true, 0);
        ExecuteReadRange(tc, "key1", EBorderKind::Include, "key3", EBorderKind::Include, expectedPairs, 0, true, 0);
    });
}


Y_UNIT_TEST(TestInlineWriteReadWithRestartsThenResponseOk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        TDeque<TString> keys;
        TDeque<TString> values;
        tc.Prepare(dispatchName, setup, activeZone);
        {
            TStringStream value;
            for (ui32 itemIdx = 0; itemIdx <= 4; ++itemIdx) {
                TDeque<TString> keys1;
                TDeque<TString> values1;
                value << "x";
                keys1.push_back(Sprintf("key%" PRIu32, itemIdx));
                keys.push_back(Sprintf("key%" PRIu32, itemIdx));
                values1.push_back(value.Str());
                values.push_back(value.Str());
                CmdWrite(keys1, values1,
                    itemIdx % 2 == 0 ?
                        NKikimrClient::TKeyValueRequest::INLINE :
                        NKikimrClient::TKeyValueRequest::MAIN,
                    NKikimrClient::TKeyValueRequest::REALTIME, tc);
            }
        }

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;
        for (ui32 itemIdx = 1; itemIdx < 4; ++itemIdx) {
            expectedKeys.push_back(keys[itemIdx]);
            expectedValues.push_back(values[itemIdx]);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("key1", true, "key4", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                    expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("key0", false, "key4", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                    expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("key0", false, "key3", true, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                    expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
    });
}


Y_UNIT_TEST(TestInlineWriteReadWithRestartsThenResponseOkNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        TDeque<TKeyValuePair> expectedPairs;
        {
            TStringBuilder value;
            for (ui32 itemIdx = 0; itemIdx <= 4; ++itemIdx) {
                value << "x";
                TKeyValuePair pair{Sprintf("key%" PRIu32, itemIdx), TString(value)};
                if (itemIdx && itemIdx < 4) {
                    expectedPairs.push_back(pair);
                }
                ExecuteWrite(tc, {pair}, 0, itemIdx % 2 == 0, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
            }
        }

        ExecuteReadRange(tc, "key1", EBorderKind::Include, "key4", EBorderKind::Exclude, expectedPairs, 0, true, 0);
        ExecuteReadRange(tc, "key0", EBorderKind::Exclude, "key4", EBorderKind::Exclude, expectedPairs, 0, true, 0);
        ExecuteReadRange(tc, "key0", EBorderKind::Exclude, "key3", EBorderKind::Include, expectedPairs, 0, true, 0);
        ExecuteReadRange(tc, "key1", EBorderKind::Include, "key3", EBorderKind::Include, expectedPairs, 0, true, 0);
    });
}

Y_UNIT_TEST(TestInlineWriteReadWithRestartsWithNotCorrectUTF8NewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);

        TDeque<TKeyValuePair> expectedPairs;
        TKeyValuePair pair{TString("key1\0"), TString("value")};
        expectedPairs.push_back({TString("key1\\0"), TString()});
        ExecuteWrite(tc, {pair}, 0, 1, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        expectedPairs.clear();
        ExecuteReadRange<NKikimrKeyValue::Statuses::RSTATUS_OK>(tc, "key0", EBorderKind::Include,
                "key1", EBorderKind::Exclude, expectedPairs, 0, true, 0);
    });
}


Y_UNIT_TEST(TestEmptyWriteReadDeleteWithRestartsThenResponseOk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdWrite("key", "", NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {""}, {}, tc);

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;
        expectedKeys.push_back("key");
        expectedValues.push_back("");
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("a", true, "z", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                    expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }

        CmdDeleteRange("key", true, "key", true, tc);
        CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {""}, {true}, tc);
    });
}


Y_UNIT_TEST(TestEmptyWriteReadDeleteWithRestartsThenResponseOkNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        TDeque<TKeyValuePair> pairs;
        pairs.push_back({"key", ""});
        ExecuteWrite(tc, pairs, 0, 0, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRead(tc, "key", "", 0, 0, 0);

        ExecuteReadRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, pairs, 0, true, 0);
        ExecuteDeleteRange(tc, "key", EBorderKind::Include, "key", EBorderKind::Include, 0);
        ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_NOT_FOUND>(tc, "key", "", 0, 0, 0);
    });
}


Y_UNIT_TEST(TestInlineEmptyWriteReadDeleteWithRestartsThenResponseOk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdWrite("key", "", NKikimrClient::TKeyValueRequest::INLINE,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {""}, {}, tc);

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;
        expectedKeys.push_back("key");
        expectedValues.push_back("");
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("a", true, "z", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }

        CmdDeleteRange("key", true, "key", true, tc);
        CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {""}, {true}, tc);
    });
}


Y_UNIT_TEST(TestInlineEmptyWriteReadDeleteWithRestartsThenResponseOkNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        TDeque<TKeyValuePair> pairs;
        pairs.push_back({"key", ""});
        ExecuteWrite(tc, pairs, 0, 1, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRead(tc, "key", "", 0, 0, 0);

        ExecuteReadRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, pairs, 0, true, 0);
        ExecuteDeleteRange(tc, "key", EBorderKind::Include, "key", EBorderKind::Include, 0);
        ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_NOT_FOUND>(tc, "key", "", 0, 0, 0);
    });
}


TString PrepareData(ui32 size, ui32 flavor) {
    TString data = TString::Uninitialized(size);
    for (ui32 i = 0; i < size; ++i) {
        data[i] = '0' + (i + size + flavor) % 8;
    }
    return data;
}


Y_UNIT_TEST(TestWriteReadRangeLimitThenLimitWorks) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        const ui32 itemCount = 1000;
        TDeque<TString> keys;
        TDeque<TString> values;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            keys.push_back(Sprintf("k%07" PRIu32, itemIdx));
            values.push_back(PrepareData(10000, itemIdx));
        }
        CmdWrite(keys, values, NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;
        ui64 totalSize = 0;
        ui64 sizeLimit = 200;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            totalSize += keys[itemIdx].size() + 32;
            if (totalSize > sizeLimit) {
                break;
            }
            expectedKeys.push_back(keys[itemIdx]);
        }
        Y_ABORT_UNLESS(expectedKeys.size());

        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("k0000000", true, "k9999999", true, false, sizeLimit,
                    NKikimrClient::TKeyValueRequest::REALTIME, expectedKeys, expectedValues, NKikimrProto::OVERRUN, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("k0000000", true, "k9999999", true, false, sizeLimit,
                    NKikimrClient::TKeyValueRequest::REALTIME, expectedKeys, expectedValues, NKikimrProto::OVERRUN, tc, dp);
            AddCmdReadRange("k0000000", true, "k9999999", true, false, sizeLimit,
                    NKikimrClient::TKeyValueRequest::REALTIME, {}, {}, NKikimrProto::OVERRUN, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("k0000000", true, expectedKeys[expectedKeys.size() - 1], true, false, sizeLimit,
                    NKikimrClient::TKeyValueRequest::REALTIME, expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
            AddCmdReadRange("k0000000", true, "k9999999", true, false, sizeLimit,
                    NKikimrClient::TKeyValueRequest::REALTIME, expectedKeys, expectedValues, NKikimrProto::OVERRUN, tc, dp);
            AddCmdReadRange("k0000000", true, "k9999999", true, false, sizeLimit,
                    NKikimrClient::TKeyValueRequest::REALTIME, {}, {}, NKikimrProto::OVERRUN, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
    });
}


Y_UNIT_TEST(TestWriteReadRangeLimitThenLimitWorksNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        const ui32 itemCount = 1000;
        TDeque<TKeyValuePair> pairs;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            pairs.push_back({Sprintf("k%07" PRIu32, itemIdx), PrepareData(10000, itemIdx)});
        }
        ExecuteWrite(tc, pairs, 0, 0, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

        TDeque<TKeyValuePair> expectedPairs;
        ui64 totalSize = 0;
        ui64 sizeLimit = 200;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            totalSize += pairs[itemIdx].Key.size() + 32;
            if (totalSize > sizeLimit) {
                break;
            }
            expectedPairs.push_back({pairs[itemIdx].Key, ""});
        }
        Y_ABORT_UNLESS(expectedPairs.size());

        ExecuteReadRange(tc, "", EBorderKind::Without,
                expectedPairs[expectedPairs.size() - 1].Key, EBorderKind::Include,
                expectedPairs, 0, false, sizeLimit);
        ExecuteReadRange<NKikimrKeyValue::Statuses::RSTATUS_OVERRUN>(tc,
                "", EBorderKind::Without, "", EBorderKind::Without,
                expectedPairs, 0, false, sizeLimit);
    });
}


Y_UNIT_TEST(TestWriteReadRangeDataLimitThenLimitWorks) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        const ui32 itemCount = 10000;
        TDeque<TString> keys;
        TDeque<TString> values;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            keys.push_back(Sprintf("k%07" PRIu32, itemIdx));
            values.push_back(PrepareData(8, itemIdx));
        }
        CmdWrite(keys, values, NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;
        ui64 totalSize = 0;
        ui64 sizeLimit = 200;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            totalSize += values[itemIdx].size() + keys[itemIdx].size() + 32;
            if (totalSize > sizeLimit) {
                break;
            }
            expectedKeys.push_back(keys[itemIdx]);
            expectedValues.push_back(values[itemIdx]);
        }
        Y_ABORT_UNLESS(expectedKeys.size());

        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("k0000000", true, "k9999999", true, true, sizeLimit,
                NKikimrClient::TKeyValueRequest::REALTIME, expectedKeys, expectedValues, NKikimrProto::OVERRUN, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("k0000000", true, "k9999999", true, true, sizeLimit,
                NKikimrClient::TKeyValueRequest::REALTIME, expectedKeys, expectedValues, NKikimrProto::OVERRUN, tc, dp);
            AddCmdReadRange("k0000000", true, "k9999999", true, true, sizeLimit,
                NKikimrClient::TKeyValueRequest::REALTIME, {}, {}, NKikimrProto::OVERRUN, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
    });
}


void MakeTestWriteReadRangeDataLimitThenLimitWorksNewApi(ui32 storageChannel) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        const ui32 itemCount = 1000;
        TDeque<TKeyValuePair> pairs;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            pairs.push_back({Sprintf("k%07" PRIu32, itemIdx), PrepareData(8, itemIdx)});
        }
        ExecuteWrite(tc, pairs, 0, storageChannel, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

        TDeque<TKeyValuePair> expectedPairs;
        ui64 totalSize = 0;
        ui64 sizeLimit = 200;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            totalSize += pairs[itemIdx].Key.size() + pairs[itemIdx].Value.size() + 32;
            if (totalSize > sizeLimit) {
                break;
            }
            expectedPairs.push_back(pairs[itemIdx]);
        }

        ExecuteReadRange(tc, "", EBorderKind::Without,
                expectedPairs[expectedPairs.size() - 1].Key, EBorderKind::Include,
                expectedPairs, 0, true, sizeLimit);
        ExecuteReadRange<NKikimrKeyValue::Statuses::RSTATUS_OVERRUN>(tc,
                "", EBorderKind::Without, "", EBorderKind::Without,
                expectedPairs, 0, true, sizeLimit);
    });
}

Y_UNIT_TEST(TestWriteReadRangeDataLimitThenLimitWorksNewApi) {
    MakeTestWriteReadRangeDataLimitThenLimitWorksNewApi(0);
}


Y_UNIT_TEST(TestInlineWriteReadRangeLimitThenLimitWorks) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        const ui32 itemCount = 1000;
        TDeque<TString> keys;
        TDeque<TString> values;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            keys.push_back(Sprintf("k%07" PRIu32, itemIdx));
            values.push_back(PrepareData(8, itemIdx));
        }
        CmdWrite(keys, values, NKikimrClient::TKeyValueRequest::INLINE,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;
        ui64 totalSize = 0;
        ui64 sizeLimit = 200;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            totalSize += values[itemIdx].size() + keys[itemIdx].size() + 32;
            if (totalSize > sizeLimit) {
                break;
            }
            expectedKeys.push_back(keys[itemIdx]);
            expectedValues.push_back(values[itemIdx]);
        }
        Y_ABORT_UNLESS(expectedKeys.size());

        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("k0000000", true, "k9999999", true, true, sizeLimit,
                NKikimrClient::TKeyValueRequest::REALTIME, expectedKeys, expectedValues, NKikimrProto::OVERRUN, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("k0000000", true, "k9999999", true, true, sizeLimit,
                NKikimrClient::TKeyValueRequest::REALTIME, expectedKeys, expectedValues, NKikimrProto::OVERRUN, tc, dp);
            AddCmdReadRange("k0000000", true, "k9999999", true, true, sizeLimit,
                NKikimrClient::TKeyValueRequest::REALTIME, {}, {}, NKikimrProto::OVERRUN, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
    });
}


Y_UNIT_TEST(TestInlineWriteReadRangeLimitThenLimitWorksNewApi) {
    MakeTestWriteReadRangeDataLimitThenLimitWorksNewApi(1);
}


Y_UNIT_TEST(TestCopyRangeWorks) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        const ui32 itemCount = 100;
        TDeque<TString> keys;
        TDeque<TString> values;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            keys.push_back(Sprintf("k%07" PRIu32, itemIdx));
            values.push_back(Sprintf("v%07" PRIu32, (ui32)itemIdx));
        }
        CmdWrite(keys, values, NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);

        CmdCopyRange("", false, "~", false, "p", "", tc);
        CmdWrite("0", "0", NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            expectedKeys.push_back(Sprintf("pk%07" PRIu32, itemIdx));
            expectedValues.push_back(Sprintf("v%07" PRIu32, (ui32)itemIdx));
        }
        TDesiredPair<TEvKeyValue::TEvRequest> dp;
        AddCmdReadRange("p", false, "q", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
            expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
        RunRequest(dp, tc, __LINE__);
    });
}


void MakeTestCopyRangeWorksNewApi(ui64 storageChannel) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        const ui32 itemCount = 100;
        TDeque<TKeyValuePair> pairs;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            pairs.push_back({Sprintf("k%07" PRIu32, itemIdx), Sprintf("v%07" PRIu32, (ui32)itemIdx)});
        }
        ExecuteWrite(tc, pairs, 0, storageChannel, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

        ExecuteCopyRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, 0, "p", "");
        ExecuteWrite(tc, {{"0", "0"}}, 0, 0, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;

        TDeque<TKeyValuePair> expectedPairs;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            expectedPairs.push_back({Sprintf("pk%07" PRIu32, itemIdx), Sprintf("v%07" PRIu32, (ui32)itemIdx)});
        }
        ExecuteReadRange(tc, "p", EBorderKind::Exclude, "q", EBorderKind::Exclude,
                expectedPairs, 0, true, 0);
    });
}


Y_UNIT_TEST(TestCopyRangeWorksNewApi) {
    MakeTestCopyRangeWorksNewApi(0);
}


Y_UNIT_TEST(TestInlineCopyRangeWorks) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        const ui32 itemCount = 100;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ) {
            TDeque<TString> keys;
            TDeque<TString> values;
            ui32 endItemIdx = Min(itemCount, itemIdx + 20);
            for (; itemIdx < endItemIdx; ++itemIdx) {
                keys.push_back(Sprintf("k%07" PRIu32, itemIdx));
                values.push_back(Sprintf("v%07" PRIu32, (ui32)itemIdx));
            }
            CmdWrite(keys, values,
                    ((itemIdx / 20) % 2 == 0) ?
                        NKikimrClient::TKeyValueRequest::INLINE :
                        NKikimrClient::TKeyValueRequest::INLINE,
                    NKikimrClient::TKeyValueRequest::REALTIME, tc);
        }

        CmdCopyRange("", false, "~", false, "p", "", tc);
        CmdWrite("0", "0", NKikimrClient::TKeyValueRequest::INLINE,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);

        TDeque<TString> expectedKeys;
        TDeque<TString> expectedValues;
        for (ui32 itemIdx = 0; itemIdx < itemCount; ++itemIdx) {
            expectedKeys.push_back(Sprintf("pk%07" PRIu32, itemIdx));
            expectedValues.push_back(Sprintf("v%07" PRIu32, (ui32)itemIdx));
        }
        TDesiredPair<TEvKeyValue::TEvRequest> dp;
        AddCmdReadRange("p", false, "q", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
            expectedKeys, expectedValues, NKikimrProto::OK, tc, dp);
        RunRequest(dp, tc, __LINE__);
    });
}


Y_UNIT_TEST(TestInlineCopyRangeWorksNewApi) {
    MakeTestCopyRangeWorksNewApi(1);
}


Y_UNIT_TEST(TestConcatWorks) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdWrite({"1", "2", "3", "4"}, {"hello", ", ", "world", "!"}, NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdConcat({"1", "2", "3", "4"}, "5", false, tc);
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("1", true, "5", true, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                    {"5"}, {"hello, world!"}, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
        CmdConcat({"5", "5"}, "5", true, tc);
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("1", true, "5", true, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                {"5"}, {"hello, world!hello, world!"}, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
    });
}


Y_UNIT_TEST(TestConcatWorksNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        TDeque<TKeyValuePair> pairs = {
            {"1", "hello"},
            {"2", ", "},
            {"3", "world"},
            {"4", "!"},
        };
        ExecuteWrite(tc, pairs, 0, 0, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteConcat(tc, "5", {"1", "2", "3", "4"}, 0, false);
        ExecuteReadRange(tc, "1", EBorderKind::Include, "5", EBorderKind::Include, {{"5", "hello, world!"}}, 0, true, 0);
        ExecuteConcat(tc, "5", {"5", "5"}, 0, true);
        ExecuteReadRange(tc, "1", EBorderKind::Include, "5", EBorderKind::Include,
                {{"5", "hello, world!hello, world!"}}, 0, true, 0);
    });
}


Y_UNIT_TEST(TestRenameWorks) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdWrite({"1", "2", "3", "4"}, {"123", "456", "789", "012"}, NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdRename("2", "3", tc);
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("1", true, "3", true, true, 1000, NKikimrClient::TKeyValueRequest::REALTIME,
                {"1", "3"}, {"123", "456"}, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
   });
}


Y_UNIT_TEST(TestRenameWorksNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);

        TDeque<TKeyValuePair> pairs = {
            {"1", "123"},
            {"2", "456"},
            {"3", "789"},
            {"4", "012"},
        };
        ExecuteWrite(tc, pairs, 0, 0, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRename(tc, {{"2", "3"}}, 0);
        ExecuteReadRange(tc, "1", EBorderKind::Include, "3", EBorderKind::Include,
                {{"1", "123"}, {"3", "456"}}, 0, true, 0);
   });
}


Y_UNIT_TEST(TestRenameOntoItselfKeepsValue) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);

        ExecuteWrite(tc, {{"blob", "123"}}, 0, NKeyValue::MainStorageChannelInPublicApi,
            NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteWrite(tc, {{"inline", "456"}}, 0, NKeyValue::InlineStorageChannelInPublicApi,
            NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRename(tc, {{"blob", "blob"}, {"inline", "inline"}}, 0);
        ExecuteRead(tc, "blob", "123", 0, 0, 0);
        ExecuteRead(tc, "inline", "456", 0, 0, 0);

        CmdRename("blob", "blob", tc);
        ExecuteReadRange(tc, "", EBorderKind::Without, "", EBorderKind::Without,
                {{"blob", "123"}, {"inline", "456"}}, 0, true, 0);
   });
}


Y_UNIT_TEST(TestWriteToExtraChannelThenReadMixedChannelsReturnsOk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdWrite("key1", "value1", NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdWrite("key2", "value2", NKikimrClient::TKeyValueRequest::EXTRA,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdWrite("key3", "value3", NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdRead({"key1", "key2", "key3"}, NKikimrClient::TKeyValueRequest::REALTIME,
            {"value1", "value2", "value3"}, {}, tc);
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("key1", true, "key3", true, true, 1000, NKikimrClient::TKeyValueRequest::REALTIME,
                {"key1", "key2", "key3"}, {"value1", "value2", "value3"}, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
    });
}


Y_UNIT_TEST(TestWriteToExtraChannelThenReadMixedChannelsReturnsOkNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);

        ExecuteWrite(tc, {{"key1", "value1"}}, 0, 1, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteWrite(tc, {{"key2", "value2"}}, 0, 3, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteWrite(tc, {{"key3", "value3"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteReadRange(tc, "key1", EBorderKind::Include, "key3", EBorderKind::Include,
                {{"key1", "value1"}, {"key2", "value2"}, {"key3", "value3"}}, 0, true, 0);
    });
}


Y_UNIT_TEST(TestIncrementalKeySet) {
    // generate initial key set
    TSet<TString> keys;
    for (ui32 i = 0; i < 100; ++i) {
        keys.insert(Sprintf("%04d", i));
    }

    // fill index to match those keys
    TMap<TString, NKeyValue::TIndexRecord> index;
    for (const TString& key : keys) {
        index[key];
    }

    TReallyFastRng32 rng(1);

    NKeyValue::TKeyValueState::TIncrementalKeySet incr(index);
    for (ui32 iteration = 0; iteration < 1500; ++iteration) {
        // compare
        auto iter = keys.begin();
        auto iiter = incr.begin();
        while (iter != keys.end() && iiter != incr.end()) {
            UNIT_ASSERT_VALUES_EQUAL(*iter, *iiter);
            ++iter;
            ++iiter;
        }
        UNIT_ASSERT_EQUAL(iter, keys.end());
        UNIT_ASSERT_EQUAL(iiter, incr.end());

        // find
        for (const TString& key : keys) {
            auto iiter = incr.find(key);
            UNIT_ASSERT_UNEQUAL(iiter, incr.end());
            UNIT_ASSERT_VALUES_EQUAL(key, *iiter);
        }

        // lower_bound
        for (ui32 i = 0; i < 150; ++i) {
            TString key = Sprintf("%04d", i);
            auto iter = keys.lower_bound(key);
            auto iiter = incr.lower_bound(key);
            if (iter == keys.end()) {
                UNIT_ASSERT_EQUAL(iiter, incr.end());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(*iiter, *iter);
            }
        }

        // same for upper_bound
        for (ui32 i = 0; i < 150; ++i) {
            TString key = Sprintf("%04d", i);
            auto iter = keys.upper_bound(key);
            auto iiter = incr.upper_bound(key);
            if (iter == keys.end()) {
                UNIT_ASSERT_EQUAL(iiter, incr.end());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(*iiter, *iter);
            }
        }

        if (!keys.empty() && rng() % 2 == 1) {
            // generate delete command
            ui32 index = rng() % keys.size();
            TSet<TString>::iterator iter = keys.begin();
            std::advance(iter, index);
            TString key = *iter;
            auto iiter = incr.find(key);
            UNIT_ASSERT_UNEQUAL(iiter, incr.end());
            UNIT_ASSERT_VALUES_EQUAL(*iiter, key);
            keys.erase(iter);
            incr.erase(iiter);
        } else {
            // generate insert command
            TString key = Sprintf("%04d", rng() % 150);
            keys.insert(key);
            incr.insert(key);
        }
    }
}

Y_UNIT_TEST(TestGetStatusWorks) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdGetStatus(NKikimrClient::TKeyValueRequest::MAIN,
            ui32(NKikimrBlobStorage::StatusIsValid), tc);
        CmdGetStatus(NKikimrClient::TKeyValueRequest::INLINE,
            ui32(NKikimrBlobStorage::StatusIsValid), tc);
   });
}

Y_UNIT_TEST(TestGetStatusWorksNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteGetStatus(tc, {1, 2}, 0);
   });
}

Y_UNIT_TEST(TestWriteReadWhileWriteWorks) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdWrite("key1", "value1", NKikimrClient::TKeyValueRequest::INLINE,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdWrite("key2", "value2", NKikimrClient::TKeyValueRequest::INLINE,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdWrite("key3", "value3", NKikimrClient::TKeyValueRequest::INLINE,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        activeZone = false;
        // Send huge Write + Read
        for (ui32 n = 1; n <= 20; ++n) {
            tc.Runtime->ResetScheduledCount();
            THolder<TEvKeyValue::TEvRequest> request(new TEvKeyValue::TEvRequest);
            auto write = request->Record.AddCmdWrite();
            TStringStream str;
            str << "value4.";
            for (ui32 i = 0; i < (8ul << n); ++i) {
            str << "x";
            }
            TString value = str.Str();
            write->SetKey("key4");
            write->SetValue(value);
            write->SetStorageChannel(n == 0 ?
                    NKikimrClient::TKeyValueRequest::INLINE :
                    NKikimrClient::TKeyValueRequest::MAIN);
            write->SetPriority(NKikimrClient::TKeyValueRequest::REALTIME);
            tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        }

        ExecuteRead<>(tc, "key2", "value2", 0, 0, 0);
    });
}

Y_UNIT_TEST(TestSetExecutorFastLogPolicy) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        CmdSetExecutorFastLogPolicy(true, tc);
        CmdSetExecutorFastLogPolicy(false, tc);
        CmdSetExecutorFastLogPolicy(true, tc);
   });
}

Y_UNIT_TEST(TestWriteDeleteThenReadRemaining) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        activeZone = false;
        const ui32 BatchCount = 5;
        const ui32 ItemsPerBatch = 50;
        TDeque<TString> allKeys;
        TDeque<TString> allValues;
        for (ui32 i = 0; i < BatchCount; ++i) {
            TDeque<TString> batchKeys;
            TDeque<TString> batchValues;
            for (ui32 j = 0; j < ItemsPerBatch; ++j) {
                TString key = Sprintf("k%08" PRIu32, i * ItemsPerBatch + j);
                TString val = Sprintf("v%08" PRIu32, i * ItemsPerBatch + j);
                batchKeys.push_back(key);
                batchValues.push_back(val);
                allKeys.push_back(key);
                allValues.push_back(val);
            }
            CmdWrite(batchKeys, batchValues,
                    NKikimrClient::TKeyValueRequest::INLINE,
                    NKikimrClient::TKeyValueRequest::REALTIME, tc);
        }
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("a", true, "z", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                allKeys, allValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }

        ui32 deleteBound = 50; // just for speedup

        TReallyFastRng32 rng(1);
        TDeque<TString> aliveKeys;
        TDeque<TString> aliveValues;
        while (!allKeys.empty()) {
            TString key = allKeys.front();
            TString val = allValues.front();
            allKeys.pop_front();
            allValues.pop_front();
            if (deleteBound && rng() % 2) {
                CmdDeleteRange(key, true, key, true, tc);  // one key per delete
                CmdRead({key}, NKikimrClient::TKeyValueRequest::REALTIME, {""}, {true}, tc);
                deleteBound--;
            } else {
                aliveKeys.push_back(key);
                aliveValues.push_back(val);
            }
        }
        // Cerr << "total keys: " << BatchCount * ItemsPerBatch << ", after deletes: " << aliveKeys.size() << Endl;
        activeZone = true;
        {
            TDesiredPair<TEvKeyValue::TEvRequest> dp;
            AddCmdReadRange("a", true, "z", false, true, Max<ui64>(), NKikimrClient::TKeyValueRequest::REALTIME,
                aliveKeys, aliveValues, NKikimrProto::OK, tc, dp);
            RunRequest(dp, tc, __LINE__);
        }
    });
}


Y_UNIT_TEST(TestObtainLockNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        constexpr NKikimrKeyValue::Statuses::ReplyStatus status = NKikimrKeyValue::Statuses::RSTATUS_WRONG_LOCK_GENERATION;
        ExecuteObtainLock(tc, 1);

        ExecuteGetStatus<status>(tc, {1, 2}, 0);
        ExecuteWrite<status>(tc, {{"key", "value"}}, 0, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRead<status>(tc, "key", "value", 0, 0, 0);
        ExecuteReadRange<status>(tc, "key", EBorderKind::Include, "key", EBorderKind::Include,
                {{"key", "value"}}, 0, true, 0);

        ExecuteGetStatus(tc, {1, 2}, 1);
        ExecuteWrite(tc, {{"key", "value"}}, 1, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
   });
}


Y_UNIT_TEST(TestLargeWriteAndDelete) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteObtainLock(tc, 1);
        ui32 iteration = 0;
        TDeque<TKeyValuePair> keys;
        for (ui32 idx = 0; idx < 15'000; ++idx) {
            TString key = TStringBuilder() << iteration << ':' << idx;
            keys.push_back({key, ""});
        }
        ExecuteWrite(tc, keys, 1, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteDeleteRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, 1);
   });
}

Y_UNIT_TEST(TestWriteLongKey) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteObtainLock(tc, 1);

        TDeque<TKeyValuePair> keys;
        keys.push_back({TString{10_KB, '_'}, ""});

        ExecuteWrite<NKikimrKeyValue::Statuses::RSTATUS_INTERNAL_ERROR>(tc, keys, 1, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    });
}

Y_UNIT_TEST(TestRenameToLongKey) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteObtainLock(tc, 1);

        TDeque<TKeyValuePair> keys;
        keys.push_back({"oldKey", ""});

        ExecuteWrite(tc, keys, 1, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteRename<NKikimrKeyValue::Statuses::RSTATUS_INTERNAL_ERROR>(tc, { {"oldKey", TString{10_KB, '_'}} }, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    });
}

Y_UNIT_TEST(TestCopyRangeToLongKey) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteObtainLock(tc, 1);

        TDeque<TKeyValuePair> keys;
        keys.push_back({"oldKey", ""});

        ExecuteWrite(tc, keys, 1, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteCopyRange<false>(tc, "", EBorderKind::Without, "", EBorderKind::Without, 1, TString{10_KB, '_'}, "");
    });
}

Y_UNIT_TEST(TestConcatToLongKey) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteObtainLock(tc, 1);

        TDeque<TKeyValuePair> keys;
        keys.push_back({"oldKey1", "1"});
        keys.push_back({"oldKey2", "2"});

        ExecuteWrite(tc, keys, 1, 2, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        ExecuteConcat<false>(tc, TString{10_KB, '_'}, {"oldKey1", "oldKey2"}, 1, 1);
    });
}

Y_UNIT_TEST(TestVacuumOnEmptyTablet) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        ExecuteObtainLock(tc, 1);

        NKikimrKeyValue::VacuumResponse response = SendVacuumRequest(1, tc);
        UNIT_ASSERT_EQUAL(response.status(), decltype(response)::STATUS_SUCCESS);
        UNIT_ASSERT_EQUAL(response.generation(), 1);


        NKikimrKeyValue::VacuumResponse responseAlreadyCompleted = SendVacuumRequest(1, tc);
        UNIT_ASSERT_EQUAL(responseAlreadyCompleted.status(), decltype(responseAlreadyCompleted)::STATUS_ALREADY_COMPLETED);
        UNIT_ASSERT_EQUAL(responseAlreadyCompleted.generation(), 1);

        NKikimrKeyValue::VacuumResponse response4 = SendVacuumRequest(4, tc);
        UNIT_ASSERT_EQUAL(response4.status(), decltype(response4)::STATUS_SUCCESS);
        UNIT_ASSERT_EQUAL(response4.generation(), 4);

        NKikimrKeyValue::VacuumResponse response2 = SendVacuumRequest(2, tc);
        UNIT_ASSERT_EQUAL(response2.status(), decltype(response2)::STATUS_ALREADY_COMPLETED);
        UNIT_ASSERT_EQUAL(response2.generation(), 2);

        NKikimrKeyValue::VacuumResponse response3 = SendVacuumRequest(3, tc);
        UNIT_ASSERT_EQUAL(response3.status(), decltype(response3)::STATUS_ALREADY_COMPLETED);
        UNIT_ASSERT_EQUAL(response3.generation(), 3);
    });
}

Y_UNIT_TEST(TestVacuumOnEmptyTabletResetGeneration) {
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare("TestVacuumOnEmptyTabletInflight3", [&](TTestActorRuntime&) {
        return tc.InitialEventsFilter.Prepare();
    }, activeZone);

    SendRequestEvent(std::make_unique<TEvKeyValue::TEvVacuumRequest>(5), tc);
    NKikimrKeyValue::VacuumResponse response5 = ReceiveResponse<TEvKeyValue::TEvVacuumResponse>(tc);
    UNIT_ASSERT_EQUAL(response5.status(), decltype(response5)::STATUS_SUCCESS);
    UNIT_ASSERT_VALUES_EQUAL(response5.generation(), 5);
    UNIT_ASSERT_VALUES_EQUAL(response5.actual_generation(), 5);

    SendRequestEvent(std::make_unique<TEvKeyValue::TEvVacuumRequest>(6), tc);
    SendRequestEvent(std::make_unique<TEvKeyValue::TEvVacuumRequest>(6), tc);
    SendRequestEvent(std::make_unique<TEvKeyValue::TEvVacuumRequest>(7), tc);
    SendRequestEvent(std::make_unique<TEvKeyValue::TEvVacuumRequest>(7), tc);
    SendRequestEvent(std::make_unique<TEvKeyValue::TEvVacuumRequest>(1, true), tc);
    NKikimrKeyValue::VacuumResponse response6 = ReceiveResponse<TEvKeyValue::TEvVacuumResponse>(tc);
    UNIT_ASSERT_EQUAL(response6.status(), decltype(response6)::STATUS_ABORTED);
    UNIT_ASSERT_VALUES_EQUAL(response6.generation(), 6);
    UNIT_ASSERT_VALUES_EQUAL(response6.actual_generation(), 0);
    NKikimrKeyValue::VacuumResponse response7 = ReceiveResponse<TEvKeyValue::TEvVacuumResponse>(tc);
    UNIT_ASSERT_EQUAL(response7.status(), decltype(response7)::STATUS_ABORTED);
    UNIT_ASSERT_VALUES_EQUAL(response7.generation(), 7);
    UNIT_ASSERT_VALUES_EQUAL(response7.actual_generation(), 0);
    NKikimrKeyValue::VacuumResponse response1 = ReceiveResponse<TEvKeyValue::TEvVacuumResponse>(tc);
    UNIT_ASSERT_EQUAL(response1.status(), decltype(response1)::STATUS_SUCCESS);
    UNIT_ASSERT_VALUES_EQUAL(response1.generation(), 1);
    UNIT_ASSERT_VALUES_EQUAL(response1.actual_generation(), 1);
}

Y_UNIT_TEST(TestVacuumWithMockDisk) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone, true);
        ExecuteObtainLock(tc, 1);


        TStringBuilder marker;
        for (ui32 i = 0; i < 10; ++i) {
            marker << "727";
        }

        ui64 idx = 0;
        for (ui64 count : {1, 10, 100, 1000}) {
            TStringBuilder value;
            for (ui64 i = 0; i < count; ++i) {
                value << marker;
            }
            TString key = TStringBuilder() << "key" << marker << ':' << idx;
            TDeque<TKeyValuePair> keys;
            keys.push_back({key, value});
            ExecuteWrite(tc, keys, 1, (count < 100 ? 1 : 2), NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
            ++idx;
        }

        bool found = false;
        for (auto &model : tc.DsProxies) {
            for (auto &[id, blob] : model->AllMyBlobs()) {
                TString buffer = blob.Buffer.ConvertToString();
                TestLog(id, " blob size# ", buffer.size());
                found = found || buffer.find(marker) != TString::npos;
            }
        }
        UNIT_ASSERT(found);

        ExecuteDeleteRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, 1);
        NKikimrKeyValue::VacuumResponse response = SendVacuumRequest(1, tc);
        UNIT_ASSERT_EQUAL(response.status(), decltype(response)::STATUS_SUCCESS);
        UNIT_ASSERT_EQUAL(response.generation(), 1);

        for (auto &model : tc.DsProxies) {
            for (auto &[id, blob] : model->AllMyBlobs()) {
                if (blob.DoNotKeep) {
                    continue;
                }
                TString buffer = blob.Buffer.ConvertToString();
                TestLog(id, " check blob size# ", buffer.size());
                UNIT_ASSERT_C(buffer.find(marker) == TString::npos, "buffer size# " << buffer.size());
            }
        }
    });
}

Y_UNIT_TEST(TestWriteAndRenameWithCreationUnixTime)
{
    const ui64 creationUnixTime = (TInstant::Now() - TDuration::Seconds(1000)).Seconds();

    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    CmdWrite("key-1", "value",
             NKikimrClient::TKeyValueRequest::MAIN,
             NKikimrClient::TKeyValueRequest::REALTIME,
             creationUnixTime,
             tc);

    {
        TDesiredPair<TEvKeyValue::TEvRequest> dp;
        AddCmdReadRange("key-1", true, "key-1", true,
                        false,
                        Max<ui64>(),
                        NKikimrClient::TKeyValueRequest::REALTIME,
                        {"key-1"}, {}, {creationUnixTime},
                        NKikimrProto::OK,
                        tc, dp);
        RunRequest(dp, tc, __LINE__);
    }

    CmdRead({"key-1"},
            NKikimrClient::TKeyValueRequest::REALTIME,
            {"value"}, {false}, {creationUnixTime},
            tc);

    const ui64 renameUnixTime = creationUnixTime - 1000;

    CmdRename("key-1", "key-2", renameUnixTime, tc);

    {
        TDesiredPair<TEvKeyValue::TEvRequest> dp;
        AddCmdReadRange("key-2", true, "key-2", true,
                        false,
                        Max<ui64>(),
                        NKikimrClient::TKeyValueRequest::REALTIME,
                        {"key-2"}, {}, {renameUnixTime},
                        NKikimrProto::OK,
                        tc, dp);
        RunRequest(dp, tc, __LINE__);
    }

    CmdRead({"key-2"},
            NKikimrClient::TKeyValueRequest::REALTIME,
            {"value"}, {false}, {renameUnixTime},
            tc);
}



Y_UNIT_TEST(TestWriteAndRenameWithoutCreationUnixTimeNewApi)
{
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &runtime){
        runtime.UpdateCurrentTime(TInstant::Zero() + TDuration::Seconds(1000));
    }, activeZone);

    ExecuteWrite(tc, {{"key-1", "value"}}, 0, 1, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

    ExecuteReadRange(tc,
        {"key-1"}, EBorderKind::Include,
        "key-1", EBorderKind::Include,
        {{"key-1", "value", NotEq<ui64>{0}}},
        0, true, 65000);

    ExecuteRename(tc, {{"key-1", "key-2"}}, 0);

    ExecuteReadRange(tc,
        {"key-2"}, EBorderKind::Include,
        "key-2", EBorderKind::Include,
        {{"key-2", "value", NotEq<ui64>{0}}},
        0, true, 65000);
}


Y_UNIT_TEST(TestReadRequestInFlightLimit) {
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper readRequestInFlightLimit(5, 1, 4096);
    TControlBoard::RegisterSharedControl(readRequestInFlightLimit, icb->KeyValueVolumeControls.ReadRequestsInFlightLimit);
    readRequestInFlightLimit = 5;

    ui64 creationUnixTime = (TInstant::Now() - TDuration::Seconds(1000)).Seconds();

    CmdWrite("key-1", "value", NKikimrClient::TKeyValueRequest::MAIN, NKikimrClient::TKeyValueRequest::REALTIME, creationUnixTime, tc);
    CmdRead({"key-1"}, NKikimrClient::TKeyValueRequest::REALTIME, {"value"}, {false}, {creationUnixTime}, tc);
}

template <bool LimitEnabled>
void CheckRequestInFlightLimit() {
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &runtime) {
        if constexpr (LimitEnabled) {
            runtime.GetAppData().FeatureFlags.SetEnableKeyValueRequestInFlightLimit(true);
        }
    }, activeZone);
    UNIT_ASSERT_VALUES_EQUAL(tc.Runtime->GetAppData().FeatureFlags.GetEnableKeyValueRequestInFlightLimit(), LimitEnabled);

    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper requestsInFlightLimit(10'000, 1, 1'000'000);
    TControlBoard::RegisterSharedControl(requestsInFlightLimit,
        icb->KeyValueVolumeControls.RequestsInFlightLimit);
    requestsInFlightLimit = 1;

    ExecuteWrite(tc, {{"key", "value"}}, 0, 2,
        NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    ExecuteWrite(tc, {{"inline-key", "inline-value"}}, 0, NKeyValue::InlineStorageChannelInPublicApi,
        NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

    TGetBlocker gets(*tc.Runtime);
    gets.BlockChannel(NKeyValue::BLOB_CHANNEL);

    SendRequestEvent(MakeReadRequest(1, {"key"}), tc);
    tc.Runtime->WaitFor("blocked read fills the request in-flight limit", [&] {
        return gets.BlockedCount(NKeyValue::BLOB_CHANNEL) == 1;
    }, TDuration::Seconds(1));

    constexpr auto expectedStatus = LimitEnabled
        ? NKikimrKeyValue::Statuses::RSTATUS_BLOCKED
        : NKikimrKeyValue::Statuses::RSTATUS_OK;
    ExecuteRead<expectedStatus>(tc, "inline-key", LimitEnabled ? "" : "inline-value", 0, 0, 0);
    ExecuteReadRange<expectedStatus>(tc,
        "inline-key", EBorderKind::Include, "inline-key", EBorderKind::Include,
        {{"inline-key", "inline-value"}}, 0, true, 0);
    ExecuteWrite<expectedStatus>(tc,
        {{"another-key", "another-value"}}, 0, 2,
        NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

    TDesiredPair<TEvKeyValue::TEvExecuteTransaction> deleteRequest;
    deleteRequest.Request.set_tablet_id(tc.TabletId);
    deleteRequest.Request.set_lock_generation(0);
    auto *range = deleteRequest.Request.add_commands()->mutable_delete_range()->mutable_range();
    range->set_from_key_inclusive("another-key");
    range->set_to_key_inclusive("another-key");
    ExecuteEvent(deleteRequest, tc);
    UNIT_ASSERT_C(deleteRequest.Response.status() == expectedStatus,
        deleteRequest.Response.msg());

    SendRequestEvent(MakeReadRequest(2, {"inline-key"}), tc);
    const auto response = ReceiveKeyValueResponse(tc);
    if constexpr (LimitEnabled) {
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), NMsgBusProxy::MSTATUS_REJECTED);
        UNIT_ASSERT_VALUES_EQUAL(response.GetErrorReason(), TEvKeyValue::RequestInFlightLimitReached);
    } else {
        CheckReadResponse(response, 2, {"inline-value"});
    }

    tc.Runtime->GetAppData().FeatureFlags.SetEnableKeyValueRequestInFlightLimit(!LimitEnabled);
    constexpr auto statusAfterToggle = LimitEnabled
        ? NKikimrKeyValue::Statuses::RSTATUS_OK
        : NKikimrKeyValue::Statuses::RSTATUS_BLOCKED;
    ExecuteWrite<statusAfterToggle>(tc, {{"after-toggle", "value"}}, 0, 2,
        NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    tc.Runtime->GetAppData().FeatureFlags.SetEnableKeyValueRequestInFlightLimit(true);

    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 1, {"value"});
    ExecuteWrite(tc, {{"after-completion", "value"}}, 0, 2,
        NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
}

Y_UNIT_TEST(TestRequestInFlightLimitRejectsReadWriteAndDelete) {
    CheckRequestInFlightLimit<true>();
}

Y_UNIT_TEST(TestRequestInFlightLimitDisabledByDefault) {
    CheckRequestInFlightLimit<false>();
}

Y_UNIT_TEST(TestWriteToNonExistentChannelReturnsError) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        EnableRejectNonExistentStorageChannel(tc);
        activeZone = false;

        TAutoPtr<IEventHandle> handle;
        TEvKeyValue::TEvResponse *result;
        THolder<TEvKeyValue::TEvRequest> request;
        DoWithRetry([&] {
            tc.Runtime->ResetScheduledCount();
            request.Reset(new TEvKeyValue::TEvRequest);
            auto write = request->Record.AddCmdWrite();
            write->SetKey("key");
            write->SetValue("value");
            write->SetStorageChannel(NKikimrClient::TKeyValueRequest::EXTRA3);
            tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
            result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
            UNIT_ASSERT(result);
            UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_ERROR);
            return true;
        });
    });
}

Y_UNIT_TEST(TestWriteToNonExistentChannelReturnsErrorNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        EnableRejectNonExistentStorageChannel(tc);

        ExecuteWrite<NKikimrKeyValue::Statuses::RSTATUS_BAD_REQUEST>(tc, {{"key", "value"}}, 0, 5,
            NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    });
}

Y_UNIT_TEST(TestGetStatusNonExistentChannelReturnsError) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        EnableRejectNonExistentStorageChannel(tc);
        activeZone = false;

        TAutoPtr<IEventHandle> handle;
        TEvKeyValue::TEvResponse *result;
        THolder<TEvKeyValue::TEvRequest> request;
        DoWithRetry([&] {
            tc.Runtime->ResetScheduledCount();
            request.Reset(new TEvKeyValue::TEvRequest);
            auto getStatus = request->Record.AddCmdGetStatus();
            getStatus->SetStorageChannel(NKikimrClient::TKeyValueRequest::EXTRA3);
            tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
            result = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(handle);
            UNIT_ASSERT(result);
            UNIT_ASSERT_EQUAL(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_ERROR);
            return true;
        });
    });
}

Y_UNIT_TEST(TestGetStatusNonExistentChannelReturnsErrorNewApi) {
    TTestContext tc;
    RunTestWithReboots(tc.TabletIds, [&]() {
        return tc.InitialEventsFilter.Prepare();
    }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
        TFinalizer finalizer(tc);
        tc.Prepare(dispatchName, setup, activeZone);
        EnableRejectNonExistentStorageChannel(tc);

        ExecuteGetStatus<NKikimrKeyValue::Statuses::RSTATUS_BAD_REQUEST>(tc, {5}, 0);
    });
}


Y_UNIT_TEST(TestPerChannelReadLimitKeepsOtherChannelsAvailable)
{
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper readRequestInFlightLimit(5, 1, 4096);
    TControlBoard::RegisterSharedControl(readRequestInFlightLimit, icb->KeyValueVolumeControls.ReadRequestsInFlightLimit);
    readRequestInFlightLimit = 1;
    TControlWrapper usePerChannelReadQueues(0, 0, 1);
    TControlBoard::RegisterSharedControl(usePerChannelReadQueues, icb->KeyValueVolumeControls.UsePerChannelReadQueues);
    usePerChannelReadQueues = 1;

    constexpr ui32 mainBlobChannel = NKeyValue::BLOB_CHANNEL;
    constexpr ui32 extraBlobChannel = NKeyValue::BLOB_CHANNEL + 1;

    CmdWrite("main-hold", "value-main-hold",
        NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdWrite("main-wait", "value-main-wait",
        NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdWrite("extra-free", "value-extra-free",
        NKikimrClient::TKeyValueRequest::EXTRA,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);

    TGetBlocker gets(*tc.Runtime);
    gets.BlockChannel(mainBlobChannel);

    SendRequestEvent(MakeReadRequest(1, {"main-hold"}), tc);
    tc.Runtime->WaitFor("blocked main read", [&] {
        return gets.BlockedCount(mainBlobChannel) == 1;
    }, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);

    SendRequestEvent(MakeReadRequest(2, {"main-wait"}), tc);
    tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(50));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);

    SendRequestEvent(MakeReadRequest(3, {"extra-free"}), tc);
    CheckReadResponse(ReceiveKeyValueResponse(tc), 3, {"value-extra-free"});
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(extraBlobChannel), 1);

    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 1, {"value-main-hold"});

    tc.Runtime->WaitFor("second main read starts after first one completes", [&] {
        return gets.BlockedCount(mainBlobChannel) == 1 && gets.Seen(mainBlobChannel) == 2;
    }, TDuration::Seconds(1));
    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 2, {"value-main-wait"});
}

Y_UNIT_TEST(TestReadLimitUsesSingleQueueByDefault)
{
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper readRequestInFlightLimit(5, 1, 4096);
    TControlBoard::RegisterSharedControl(readRequestInFlightLimit, icb->KeyValueVolumeControls.ReadRequestsInFlightLimit);
    readRequestInFlightLimit = 1;

    constexpr ui32 mainBlobChannel = NKeyValue::BLOB_CHANNEL;
    constexpr ui32 extraBlobChannel = NKeyValue::BLOB_CHANNEL + 1;

    CmdWrite("main-hold", "value-main-hold",
        NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdWrite("extra-wait", "value-extra-wait",
        NKikimrClient::TKeyValueRequest::EXTRA,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);

    TGetBlocker gets(*tc.Runtime);
    gets.BlockChannel(mainBlobChannel);

    SendRequestEvent(MakeReadRequest(1, {"main-hold"}), tc);
    tc.Runtime->WaitFor("blocked main read", [&] {
        return gets.BlockedCount(mainBlobChannel) == 1;
    }, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);

    SendRequestEvent(MakeReadRequest(2, {"extra-wait"}), tc);
    tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(50));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(extraBlobChannel), 0);

    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 1, {"value-main-hold"});

    tc.Runtime->WaitFor("extra read starts after main queue is released", [&] {
        return gets.Seen(extraBlobChannel) == 1;
    }, TDuration::Seconds(1));
    CheckReadResponse(ReceiveKeyValueResponse(tc), 2, {"value-extra-wait"});
}

Y_UNIT_TEST(TestReadLimitDoesNotBlockGetStorageChannelStatus)
{
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper readRequestInFlightLimit(5, 1, 4096);
    TControlBoard::RegisterSharedControl(readRequestInFlightLimit, icb->KeyValueVolumeControls.ReadRequestsInFlightLimit);
    readRequestInFlightLimit = 1;

    constexpr ui32 mainBlobChannel = NKeyValue::BLOB_CHANNEL;

    CmdWrite("main-hold", "value-main-hold",
        NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);

    TGetBlocker gets(*tc.Runtime);
    gets.BlockChannel(mainBlobChannel);

    SendRequestEvent(MakeReadRequest(1, {"main-hold"}), tc);
    tc.Runtime->WaitFor("blocked main read", [&] {
        return gets.BlockedCount(mainBlobChannel) == 1;
    }, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);

    ExecuteGetStatus(tc, {1}, 0);
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);

    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 1, {"value-main-hold"});
}

Y_UNIT_TEST(TestPerChannelReadLimitDoesNotReserveGetStatusChannelInCompositeRequest)
{
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper readRequestInFlightLimit(5, 1, 4096);
    TControlBoard::RegisterSharedControl(readRequestInFlightLimit, icb->KeyValueVolumeControls.ReadRequestsInFlightLimit);
    readRequestInFlightLimit = 1;
    TControlWrapper usePerChannelReadQueues(0, 0, 1);
    TControlBoard::RegisterSharedControl(usePerChannelReadQueues, icb->KeyValueVolumeControls.UsePerChannelReadQueues);
    usePerChannelReadQueues = 1;

    constexpr ui32 mainBlobChannel = NKeyValue::BLOB_CHANNEL;
    constexpr ui32 extraBlobChannel = NKeyValue::BLOB_CHANNEL + 1;

    CmdWrite("main-hold", "value-main-hold",
        NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdWrite("main-wait", "value-main-wait",
        NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdWrite("extra-free", "value-extra-free",
        NKikimrClient::TKeyValueRequest::EXTRA,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);

    TGetBlocker gets(*tc.Runtime);
    gets.BlockChannel(mainBlobChannel);

    SendRequestEvent(MakeReadRequest(1, {"main-hold"}), tc);
    tc.Runtime->WaitFor("blocked main read", [&] {
        return gets.BlockedCount(mainBlobChannel) == 1;
    }, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);

    auto compositeRequest = MakeReadRequest(2, {"main-wait"});
    compositeRequest->Record.AddCmdGetStatus()->SetStorageChannel(NKikimrClient::TKeyValueRequest::EXTRA);
    SendRequestEvent(std::move(compositeRequest), tc);
    tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(50));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(extraBlobChannel), 0);

    SendRequestEvent(MakeReadRequest(3, {"extra-free"}), tc);
    CheckReadResponse(ReceiveKeyValueResponse(tc), 3, {"value-extra-free"});
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(extraBlobChannel), 1);

    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 1, {"value-main-hold"});

    tc.Runtime->WaitFor("composite read starts after main queue is released", [&] {
        return gets.BlockedCount(mainBlobChannel) == 1 && gets.Seen(mainBlobChannel) == 2;
    }, TDuration::Seconds(1));

    gets.UnblockOne();
    const NKikimrClient::TResponse compositeResponse = ReceiveKeyValueResponse(tc);
    CheckReadResponse(compositeResponse, 2, {"value-main-wait"});
    UNIT_ASSERT_VALUES_EQUAL(compositeResponse.GetStatusResultSize(), 1);
    UNIT_ASSERT(compositeResponse.GetGetStatusResult(0).HasStatus());
    UNIT_ASSERT_EQUAL(compositeResponse.GetGetStatusResult(0).GetStatus(), NKikimrProto::OK);
}

Y_UNIT_TEST(TestPerChannelReadLimitDoesNotBlockWritesAndInlineReads)
{
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper readRequestInFlightLimit(5, 1, 4096);
    TControlBoard::RegisterSharedControl(readRequestInFlightLimit, icb->KeyValueVolumeControls.ReadRequestsInFlightLimit);
    readRequestInFlightLimit = 1;
    TControlWrapper usePerChannelReadQueues(0, 0, 1);
    TControlBoard::RegisterSharedControl(usePerChannelReadQueues, icb->KeyValueVolumeControls.UsePerChannelReadQueues);
    usePerChannelReadQueues = 1;

    constexpr ui32 mainBlobChannel = NKeyValue::BLOB_CHANNEL;

    CmdWrite("main-hold", "value-main-hold",
        NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdWrite("inline-key", "value-inline",
        NKikimrClient::TKeyValueRequest::INLINE,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);

    TGetBlocker gets(*tc.Runtime);
    gets.BlockChannel(mainBlobChannel);

    SendRequestEvent(MakeReadRequest(1, {"main-hold"}), tc);
    tc.Runtime->WaitFor("blocked main read", [&] {
        return gets.BlockedCount(mainBlobChannel) == 1;
    }, TDuration::Seconds(1));

    SendRequestEvent(MakeWriteRequest(2, "main-write-while-read-blocked", "value-write",
        NKikimrClient::TKeyValueRequest::MAIN), tc);
    CheckWriteResponse(ReceiveKeyValueResponse(tc), 2);

    SendRequestEvent(MakeReadRequest(3, {"inline-key"}), tc);
    CheckReadResponse(ReceiveKeyValueResponse(tc), 3, {"value-inline"});
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);

    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 1, {"value-main-hold"});
}

Y_UNIT_TEST(TestPerChannelReadLimitMultiChannelReadWaitsForBlockedChannel)
{
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper readRequestInFlightLimit(5, 1, 4096);
    TControlBoard::RegisterSharedControl(readRequestInFlightLimit, icb->KeyValueVolumeControls.ReadRequestsInFlightLimit);
    readRequestInFlightLimit = 1;
    TControlWrapper usePerChannelReadQueues(0, 0, 1);
    TControlBoard::RegisterSharedControl(usePerChannelReadQueues, icb->KeyValueVolumeControls.UsePerChannelReadQueues);
    usePerChannelReadQueues = 1;

    constexpr ui32 mainBlobChannel = NKeyValue::BLOB_CHANNEL;
    constexpr ui32 extraBlobChannel = NKeyValue::BLOB_CHANNEL + 1;

    CmdWrite("main-hold", "value-main-hold",
        NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdWrite("main-part", "value-main-part",
        NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdWrite("extra-part", "value-extra-part",
        NKikimrClient::TKeyValueRequest::EXTRA,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);

    TGetBlocker gets(*tc.Runtime);
    gets.BlockChannel(mainBlobChannel);

    SendRequestEvent(MakeReadRequest(1, {"main-hold"}), tc);
    tc.Runtime->WaitFor("blocked main read", [&] {
        return gets.BlockedCount(mainBlobChannel) == 1;
    }, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(extraBlobChannel), 0);

    SendRequestEvent(MakeReadRequest(2, {"main-part", "extra-part"}), tc);
    tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(50));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(mainBlobChannel), 1);
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(extraBlobChannel), 0);

    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 1, {"value-main-hold"});

    tc.Runtime->WaitFor("multi-channel read starts after blocked channel is released", [&] {
        return gets.BlockedCount(mainBlobChannel) == 1 && gets.Seen(mainBlobChannel) == 2;
    }, TDuration::Seconds(1));
    UNIT_ASSERT_VALUES_EQUAL(gets.Seen(extraBlobChannel), 1);

    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 2, {"value-main-part", "value-extra-part"});
}

Y_UNIT_TEST(TestPerChannelReadLimitRandomizedNoDeadlock)
{
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    auto &icb = tc.Runtime->GetAppData().Icb;
    TControlWrapper readRequestInFlightLimit(5, 1, 4096);
    TControlBoard::RegisterSharedControl(readRequestInFlightLimit, icb->KeyValueVolumeControls.ReadRequestsInFlightLimit);
    readRequestInFlightLimit = 1;
    TControlWrapper usePerChannelReadQueues(0, 0, 1);
    TControlBoard::RegisterSharedControl(usePerChannelReadQueues, icb->KeyValueVolumeControls.UsePerChannelReadQueues);
    usePerChannelReadQueues = 1;

    struct TChannelKey {
        TString Key;
        TString Value;
        NKikimrClient::TKeyValueRequest::EStorageChannel StorageChannel;
        ui32 BlobChannel;
    };

    const TVector<TChannelKey> keys = {
        {"random-main", "value-random-main", NKikimrClient::TKeyValueRequest::MAIN, NKeyValue::BLOB_CHANNEL},
        {"random-extra", "value-random-extra", NKikimrClient::TKeyValueRequest::EXTRA, NKeyValue::BLOB_CHANNEL + 1},
        {"random-extra2", "value-random-extra2", NKikimrClient::TKeyValueRequest::EXTRA2, NKeyValue::BLOB_CHANNEL + 2},
    };

    for (const TChannelKey& key : keys) {
        CmdWrite(key.Key, key.Value, key.StorageChannel, NKikimrClient::TKeyValueRequest::REALTIME, tc);
    }

    TGetBlocker gets(*tc.Runtime);
    for (const TChannelKey& key : keys) {
        gets.BlockChannel(key.BlobChannel);
    }

    THashMap<ui64, TVector<TString>> expectedValuesByCookie;
    TReallyFastRng32 rng(17);
    constexpr ui32 requestCount = 36;
    auto makeRandomRequest = [&](ui32 i) {
        std::bitset<8> usedKeys;
        const ui32 keyCount = 1 + rng.Uniform(3);
        TVector<TString> requestKeys;
        TVector<TString> expectedValues;
        while (requestKeys.size() < keyCount) {
            const ui32 keyIdx = rng.Uniform(keys.size());
            if (!usedKeys.test(keyIdx)) {
                usedKeys.set(keyIdx);
                requestKeys.push_back(keys[keyIdx].Key);
                expectedValues.push_back(keys[keyIdx].Value);
            }
        }

        const ui64 cookie = 1000 + i;
        expectedValuesByCookie.emplace(cookie, expectedValues);
        return MakeReadRequest(cookie, requestKeys);
    };

    THashSet<ui64> seenCookies;
    auto handleResponse = [&](const NKikimrClient::TResponse& response) {
        UNIT_ASSERT(response.HasCookie());
        const ui64 cookie = response.GetCookie();
        UNIT_ASSERT_C(seenCookies.insert(cookie).second, "duplicate cookie# " << cookie);
        auto it = expectedValuesByCookie.find(cookie);
        UNIT_ASSERT_C(it != expectedValuesByCookie.end(), "unexpected cookie# " << cookie);
        CheckReadResponse(response, cookie, it->second);
    };

    auto waitDescription = [&](TStringBuf action, ui32 targetGets, ui32 targetResponses) {
        return TStringBuilder() << action
            << " received# " << seenCookies.size() << "/" << targetResponses
            << " blockedGets# " << gets.BlockedSize()
            << " totalGets# " << gets.TotalSeen() << "/" << targetGets;
    };

    constexpr ui32 batchSize = 6;
    const TDuration progressTimeout = TDuration::Seconds(5);
    for (ui32 batchBegin = 0; batchBegin < requestCount; batchBegin += batchSize) {
        const ui32 batchEnd = Min<ui32>(requestCount, batchBegin + batchSize);
        const ui32 targetResponses = seenCookies.size() + (batchEnd - batchBegin);
        const ui32 initialSeenGets = gets.TotalSeen();
        ui32 batchGets = 0;

        SendRequestEvent(makeRandomRequest(batchBegin), tc);
        batchGets += expectedValuesByCookie[1000 + batchBegin].size();

        tc.Runtime->WaitFor(waitDescription("initial randomized read batch", initialSeenGets + batchGets, targetResponses), [&] {
            return gets.BlockedSize() > 0;
        }, progressTimeout);

        for (ui32 i = batchBegin + 1; i < batchEnd; ++i) {
            SendRequestEvent(makeRandomRequest(i), tc);
            batchGets += expectedValuesByCookie[1000 + i].size();
        }
        tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(50));

        const ui32 targetGets = initialSeenGets + batchGets;
        for (ui32 iteration = 0; (gets.TotalSeen() < targetGets || gets.BlockedSize() > 0) && iteration < batchGets * 2; ++iteration) {
            if (gets.BlockedSize() == 0) {
                tc.Runtime->WaitFor(waitDescription("more randomized blob reads", targetGets, targetResponses), [&] {
                    return gets.BlockedSize() > 0;
                }, progressTimeout);
            }

            if (gets.BlockedSize() > 0) {
                gets.UnblockAll();
                tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(50));
            }
        }

        UNIT_ASSERT_VALUES_EQUAL_C(gets.TotalSeen(), targetGets,
            waitDescription("all randomized blob reads must start", targetGets, targetResponses));
        UNIT_ASSERT_VALUES_EQUAL_C(gets.BlockedSize(), 0,
            waitDescription("all randomized blob reads must be unblocked", targetGets, targetResponses));

        while (seenCookies.size() < targetResponses) {
            TAutoPtr<IEventHandle> handle;
            TEvKeyValue::TEvResponse *response = tc.Runtime->GrabEdgeEvent<TEvKeyValue::TEvResponse>(
                handle, progressTimeout);
            UNIT_ASSERT_C(response, waitDescription("randomized response timeout", targetGets, targetResponses));
            handleResponse(response->Record);
        }

        UNIT_ASSERT_VALUES_EQUAL_C(seenCookies.size(), targetResponses,
            "received# " << seenCookies.size() << " expected# " << targetResponses
                << " blockedGets# " << gets.BlockedSize() << " totalGets# " << gets.TotalSeen());
    }

    UNIT_ASSERT_VALUES_EQUAL_C(seenCookies.size(), requestCount,
        "received# " << seenCookies.size() << " expected# " << requestCount
            << " blockedGets# " << gets.BlockedSize() << " totalGets# " << gets.TotalSeen());
}

struct TKeyValueStateAccessor : NKeyValue::TKeyValueFlat {
    static NKeyValue::TKeyValueState& Get(NKeyValue::TKeyValueFlat& tablet) {
        return tablet.*(&TKeyValueStateAccessor::State);
    }
};

NKeyValue::TKeyValueState& GetTabletState(TTestContext& tc, const std::optional<TActorId>& tabletActor) {
    UNIT_ASSERT(tabletActor);
    auto *tablet = dynamic_cast<NKeyValue::TKeyValueFlat*>(tc.Runtime->FindActor(*tabletActor));
    UNIT_ASSERT(tablet);
    return TKeyValueStateAccessor::Get(*tablet);
}

std::function<void(TTestActorRuntime&)> TrackTabletActor(std::optional<TActorId>& tabletActor) {
    return [&tabletActor](TTestActorRuntime& runtime) {
        runtime.SetRegistrationObserverFunc([&tabletActor](TTestActorRuntimeBase& runtime, const TActorId& /*parentId*/,
                const TActorId& actorId) {
            if (TypeName(*runtime.FindActor(actorId)) == "NKikimr::NKeyValue::TKeyValueFlat") {
                tabletActor = actorId;
            }
        });
    };
}

void ExpectContents(TTestContext& tc, const TDeque<TKeyValuePair>& expectedPairs) {
    TDeque<TKeyValuePair> expectedKeys;
    for (const TKeyValuePair& pair : expectedPairs) {
        expectedKeys.push_back({pair.Key, ""});
    }
    // a range read returns at most TotalReadsLimit blob values, so the values are read one by one
    ExecuteReadRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, expectedKeys, 0, false, 0);
    for (const TKeyValuePair& pair : expectedPairs) {
        ExecuteRead(tc, pair.Key, pair.Value, 0, 0, 0);
    }
}

void CheckOverwriteWhileReading(EOverwriteReader kind, bool fresh = false, bool failStorage = false) {
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    std::optional<TActorId> tabletActor;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, TrackTabletActor(tabletActor), activeZone, true);
    tc.Runtime->SetScheduledLimit(10'000);
    const TString original(1024, 'a');
    const TString replacement(1024, 'b');
    CmdWrite("key", original, NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    // Advance the GC barrier while retaining key, so its later deletion needs
    // DoNotKeep rather than merely advancing a barrier over a fresh blob.
    if (!fresh) {
        CmdWrite("warmup", original, NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdDeleteRange("warmup", true, "warmup", true, tc);
        tc.Runtime->WaitFor("initial trash collected", [&] {
            return GetTabletState(tc, tabletActor).GetTrashCount() == 0;
        }, TDuration::Seconds(5));
    }

    TAutoPtr<IEventHandle> pending;
    TLogoBlobID originalId;
    bool captured = false;
    bool keptOriginal = false;
    tc.Runtime->SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
        if (event->GetTypeRewrite() == TEvBlobStorage::TEvCollectGarbage::EventType) {
            const auto* gc = event->Get<TEvBlobStorage::TEvCollectGarbage>();
            if (gc->Keep) {
                for (const auto& id : *gc->Keep) {
                    keptOriginal |= id == originalId;
                }
            }
        }
        if (!captured && kind == EOverwriteReader::Patch
                && event->GetTypeRewrite() == TEvBlobStorage::TEvPatch::EventType) {
            originalId = event->Get<TEvBlobStorage::TEvPatch>()->OriginalId;
        } else if (!captured && kind != EOverwriteReader::Patch
                && event->GetTypeRewrite() == TEvBlobStorage::TEvGet::EventType
                && event->Get<TEvBlobStorage::TEvGet>()->Queries[0].Id.Channel() >= 2) {
            originalId = event->Get<TEvBlobStorage::TEvGet>()->Queries[0].Id;
        } else {
            return TTestActorRuntime::EEventAction::PROCESS;
        }
        captured = true;
        pending = event;
        return TTestActorRuntime::EEventAction::DROP;
    });
    if (kind == EOverwriteReader::NewRead) {
        auto request = std::make_unique<TEvKeyValue::TEvRead>();
        request->Record.set_key("key");
        SendRequestEvent(std::move(request), tc);
    } else if (kind == EOverwriteReader::NewRange) {
        auto request = std::make_unique<TEvKeyValue::TEvReadRange>();
        request->Record.mutable_range();
        request->Record.set_include_data(true);
        SendRequestEvent(std::move(request), tc);
    } else {
        auto request = std::make_unique<TEvKeyValue::TEvRequest>();
        if (kind == EOverwriteReader::Read) {
            request->Record.AddCmdRead()->SetKey("key");
        } else if (kind == EOverwriteReader::Range) {
            auto* range = request->Record.AddCmdReadRange();
            range->MutableRange();
            range->SetIncludeData(true);
        } else {
            auto* patch = request->Record.AddCmdPatch();
            patch->SetOriginalKey("key");
            patch->SetPatchedKey("patched");
            patch->SetStorageChannel(NKikimrClient::TKeyValueRequest::MAIN);
            auto* diff = patch->AddDiffs();
            diff->SetOffset(0);
            diff->SetValue("c");
        }
        SendRequestEvent(std::move(request), tc);
    }
    tc.Runtime->WaitFor("storage request delayed", [&] { return captured; }, TDuration::Seconds(5));
    UNIT_ASSERT(pending);
    TIntrusivePtr<NFake::TProxyDS> source;
    for (auto& proxy : tc.DsProxies) {
        if (proxy->AllMyBlobs().contains(originalId)) {
            UNIT_ASSERT(!source);
            source = proxy;
        }
    }
    UNIT_ASSERT(source);
    CmdWrite("key", replacement, NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    if (fresh) {
        CmdWrite("garbage", original, NKikimrClient::TKeyValueRequest::MAIN,
            NKikimrClient::TKeyValueRequest::REALTIME, tc);
        CmdDeleteRange("garbage", true, "garbage", true, tc);
    }
    // Let any GC commands already queued by the overwrite reach storage.
    CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME, {replacement}, {}, tc);
    source->DeleteDoNotKeepBlobs();
    UNIT_ASSERT_C(source->AllMyBlobs().contains(originalId),
        "GC deleted the source of an unfinished read/patch: " << originalId);
    if (fresh) {
        UNIT_ASSERT_C(keptOriginal, "Advancing GC must explicitly keep the unfinished read's source");
    }
    if (failStorage) {
        auto error = pending->Get<TEvBlobStorage::TEvGet>()->MakeErrorResponse(
            NKikimrProto::ERROR, "injected read failure", source->GetGroupId());
        tc.Runtime->Send(new IEventHandle(pending->Sender, pending->Recipient, error.release(), 0, pending->Cookie));
        pending.Reset();
    } else {
        tc.Runtime->Send(pending.Release());
    }

    if (failStorage) {
        const auto result = ReceiveKeyValueResponse(tc);
        UNIT_ASSERT(result.GetStatus() != NMsgBusProxy::MSTATUS_OK);
    } else if (kind == EOverwriteReader::NewRead) {
        const auto result = ReceiveResponse<TEvKeyValue::TEvReadResponse>(tc);
        UNIT_ASSERT_VALUES_EQUAL(int(result.status()), int(NKikimrKeyValue::Statuses::RSTATUS_OK));
        UNIT_ASSERT_VALUES_EQUAL(result.value(), original);
    } else if (kind == EOverwriteReader::NewRange) {
        const auto result = ReceiveResponse<TEvKeyValue::TEvReadRangeResponse>(tc);
        UNIT_ASSERT_VALUES_EQUAL(int(result.status()), int(NKikimrKeyValue::Statuses::RSTATUS_OK));
        UNIT_ASSERT_VALUES_EQUAL(result.pair_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.pair(0).value(), original);
    } else {
        const auto result = ReceiveKeyValueResponse(tc);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NMsgBusProxy::MSTATUS_OK);
        if (kind == EOverwriteReader::Read) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetReadResult(0).GetStatus(), ui32(NKikimrProto::OK));
            UNIT_ASSERT_VALUES_EQUAL(result.GetReadResult(0).GetValue(), original);
        } else if (kind == EOverwriteReader::Range) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetReadRangeResult(0).GetPair(0).GetValue(), original);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(result.GetPatchResult(0).GetStatus(), ui32(NKikimrProto::OK));
            TString patched = original;
            patched[0] = 'c';
            CmdRead({"patched"}, NKikimrClient::TKeyValueRequest::REALTIME, {patched}, {}, tc);
        }
    }
    tc.Runtime->WaitFor("source released after read/patch", [&] {
        return GetTabletState(tc, tabletActor).GetTrashCount() == 0;
    }, TDuration::Seconds(5));
    source->DeleteDoNotKeepBlobs();
    UNIT_ASSERT(!source->AllMyBlobs().contains(originalId));
    CmdRead({"key"}, NKikimrClient::TKeyValueRequest::REALTIME, {replacement}, {}, tc);
}

Y_UNIT_TEST(SurvivesOverwriteAndGC, EOverwriteReader) {
    CheckOverwriteWhileReading(Arg<0>());
}

Y_UNIT_TEST(ReadSurvivesOverwriteAndGCAdvancingBarrier) {
    CheckOverwriteWhileReading(EOverwriteReader::Read, true);
}

Y_UNIT_TEST(ReadSurvivesOverwriteAndGCReleasesOnError) {
    CheckOverwriteWhileReading(EOverwriteReader::Read, false, true);
}

void CheckReadersSurviveOverwriteAndGC(bool queued) {
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    std::optional<TActorId> tabletActor;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, TrackTabletActor(tabletActor), activeZone, true);
    tc.Runtime->SetScheduledLimit(10'000);
    TControlWrapper limit(queued ? 1 : 2, 1, 4096);
    TControlBoard::RegisterSharedControl(limit,
        tc.Runtime->GetAppData().Icb->KeyValueVolumeControls.ReadRequestsInFlightLimit);
    limit = queued ? 1 : 2;
    const TString original(1024, 'a');
    const TString replacement(1024, 'b');
    CmdWrite("key", original, NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdWrite("warmup", original, NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    CmdDeleteRange("warmup", true, "warmup", true, tc);
    tc.Runtime->WaitFor("initial GC", [&] {
        return GetTabletState(tc, tabletActor).GetTrashCount() == 0;
    }, TDuration::Seconds(5));

    TGetBlocker gets(*tc.Runtime);
    gets.BlockChannel(2);
    SendRequestEvent(MakeReadRequest(1, {"key"}), tc);
    tc.Runtime->WaitFor("first reader blocked", [&] { return gets.BlockedSize() == 1; }, TDuration::Seconds(5));
    SendRequestEvent(MakeReadRequest(2, {"key"}), tc);
    // A completed write is a barrier after the second read's preparation.
    CmdWrite("key", replacement, NKikimrClient::TKeyValueRequest::MAIN,
        NKikimrClient::TKeyValueRequest::REALTIME, tc);
    tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(50));
    UNIT_ASSERT_VALUES_EQUAL(gets.TotalSeen(), queued ? 1u : 2u);
    for (auto& proxy : tc.DsProxies) {
        proxy->DeleteDoNotKeepBlobs();
    }
    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 1, {original});
    tc.Runtime->WaitFor("remaining reader blocked", [&] {
        return gets.TotalSeen() == 2 && gets.BlockedSize() == 1;
    }, TDuration::Seconds(5));
    tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(50));
    for (auto& proxy : tc.DsProxies) {
        proxy->DeleteDoNotKeepBlobs();
    }
    gets.UnblockOne();
    CheckReadResponse(ReceiveKeyValueResponse(tc), 2, {original});
    tc.Runtime->WaitFor("last reader releases trash", [&] {
        return GetTabletState(tc, tabletActor).GetTrashCount() == 0;
    }, TDuration::Seconds(5));
    for (auto& proxy : tc.DsProxies) {
        proxy->DeleteDoNotKeepBlobs();
    }
}

Y_UNIT_TEST(QueuedReadSurvivesOverwriteAndGC) { CheckReadersSurviveOverwriteAndGC(true); }
Y_UNIT_TEST(ConcurrentReadsSurviveOverwriteAndGC) { CheckReadersSurviveOverwriteAndGC(false); }

void RestartTablet(TTestContext& tc, std::optional<TActorId>& tabletActor) {
    const TActorId oldActor = *tabletActor;
    tc.Runtime->Send(new IEventHandle(oldActor, oldActor, new TKikimrEvents::TEvPoisonPill));
    ExecuteRead<NKikimrKeyValue::Statuses::RSTATUS_NOT_FOUND>(tc, "missing", "", 0, 0, 0);
    UNIT_ASSERT(*tabletActor != oldActor);
}

Y_UNIT_TEST(TestStateBytesMatchRecount) {
    std::optional<TActorId> tabletActor;
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, TrackTabletActor(tabletActor), activeZone);

    using TStateBytes = NKeyValue::TKeyValueState::TStateBytes;
    auto checkState = [&](const TString& stage) {
        const NKeyValue::TKeyValueState& state = GetTabletState(tc, tabletActor);
        const TStateBytes actual = state.GetStateBytes();
        const TStateBytes expected = state.RecountStateBytes();
        UNIT_ASSERT_VALUES_EQUAL_C(actual.IndexBytes, expected.IndexBytes, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(actual.InlineDataBytes, expected.InlineDataBytes, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(actual.RefCountsBytes, expected.RefCountsBytes, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(actual.TrashBytes, expected.TrashBytes, stage);
        return actual;
    };

    const auto priority = NKikimrKeyValue::Priorities::PRIORITY_REALTIME;
    UNIT_ASSERT_VALUES_EQUAL(checkState("empty").Total(), 0);

    ExecuteWrite(tc, {{"i1", "abc"}, {"i2", "hello"}}, 0, NKeyValue::InlineStorageChannelInPublicApi, priority);
    TStateBytes bytes = checkState("inline write");
    UNIT_ASSERT_VALUES_EQUAL(bytes.InlineDataBytes, 8);
    UNIT_ASSERT_VALUES_EQUAL(bytes.RefCountsBytes, 0);
    const ui64 twoRecordsIndexBytes = bytes.IndexBytes;
    UNIT_ASSERT(twoRecordsIndexBytes > 0);

    const TString m1 = TString(100, 'a');
    const TString m2 = TString(200, 'b');
    ExecuteWrite(tc, {{"m1", m1}, {"m2", m2}}, 0, NKeyValue::MainStorageChannelInPublicApi, priority);
    bytes = checkState("blob write");
    UNIT_ASSERT_VALUES_EQUAL(bytes.InlineDataBytes, 8);
    UNIT_ASSERT_VALUES_EQUAL(bytes.IndexBytes, 2 * twoRecordsIndexBytes);
    const ui64 twoBlobsRefCountsBytes = bytes.RefCountsBytes;
    UNIT_ASSERT(twoBlobsRefCountsBytes > 0);

    CmdPatch("m1", "m3", {TDiff{0, "m"}, TDiff{2, "t"}}, NKikimrClient::TKeyValueRequest::MAIN, tc);
    checkState("patch");
    const TString m3 = "mat" + TString(97, 'a');
    ExpectContents(tc, {{"i1", "abc"}, {"i2", "hello"}, {"m1", m1}, {"m2", m2}, {"m3", m3}});

    ExecuteRename(tc, {{"i1", "i3"}}, 0);
    bytes = checkState("rename");
    UNIT_ASSERT_VALUES_EQUAL(bytes.InlineDataBytes, 8);

    ExecuteRename(tc, {{"m2", "i2"}}, 0);
    bytes = checkState("rename over an existing key");
    UNIT_ASSERT_VALUES_EQUAL(bytes.InlineDataBytes, 3);
    ExpectContents(tc, {{"i2", m2}, {"i3", "abc"}, {"m1", m1}, {"m3", m3}});

    ExecuteCopyRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, 0, "c", "");
    bytes = checkState("copy range");
    UNIT_ASSERT_VALUES_EQUAL(bytes.InlineDataBytes, 6);
    ExpectContents(tc, {{"ci2", m2}, {"ci3", "abc"}, {"cm1", m1}, {"cm3", m3},
        {"i2", m2}, {"i3", "abc"}, {"m1", m1}, {"m3", m3}});

    ExecuteConcat(tc, "cat", {"i3", "m1"}, 0, true);
    bytes = checkState("concat keeping inputs");
    UNIT_ASSERT_VALUES_EQUAL(bytes.InlineDataBytes, 9);

    ExecuteConcat(tc, "cat2", {"ci3", "cm1"}, 0, false);
    bytes = checkState("concat erasing inputs");
    UNIT_ASSERT_VALUES_EQUAL(bytes.InlineDataBytes, 9);
    ExpectContents(tc, {{"cat", "abc" + m1}, {"cat2", "abc" + m1}, {"ci2", m2}, {"cm3", m3},
        {"i2", m2}, {"i3", "abc"}, {"m1", m1}, {"m3", m3}});

    ExecuteWrite(tc, {{"m1", "short"}}, 0, NKeyValue::InlineStorageChannelInPublicApi, priority);
    bytes = checkState("overwrite blob value with inline value");
    UNIT_ASSERT_VALUES_EQUAL(bytes.InlineDataBytes, 14);

    ExecuteDeleteRange(tc, "c", EBorderKind::Include, "d", EBorderKind::Exclude, 0);
    const TStateBytes beforeRestart = checkState("delete range");
    UNIT_ASSERT_VALUES_EQUAL(beforeRestart.InlineDataBytes, 8);
    const TDeque<TKeyValuePair> survivors = {{"i2", m2}, {"i3", "abc"}, {"m1", "short"}, {"m3", m3}};
    ExpectContents(tc, survivors);

    RestartTablet(tc, tabletActor);
    const TStateBytes afterRestart = checkState("restart");
    UNIT_ASSERT_VALUES_EQUAL(afterRestart.IndexBytes, beforeRestart.IndexBytes);
    UNIT_ASSERT_VALUES_EQUAL(afterRestart.InlineDataBytes, beforeRestart.InlineDataBytes);
    UNIT_ASSERT_VALUES_EQUAL(afterRestart.RefCountsBytes, beforeRestart.RefCountsBytes);
    ExpectContents(tc, survivors);

    ExecuteDeleteRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, 0);
    bytes = checkState("delete everything");
    ExpectContents(tc, {});
    UNIT_ASSERT_VALUES_EQUAL(bytes.IndexBytes, 0);
    UNIT_ASSERT_VALUES_EQUAL(bytes.InlineDataBytes, 0);
    UNIT_ASSERT_VALUES_EQUAL(bytes.RefCountsBytes, 0);

    RestartTablet(tc, tabletActor);
    bytes = checkState("restart after delete");
    UNIT_ASSERT_VALUES_EQUAL(bytes.IndexBytes, 0);
    UNIT_ASSERT_VALUES_EQUAL(bytes.RefCountsBytes, 0);
}

Y_UNIT_TEST(TestStateBytesMatchRecountOnEdgePaths) {
    std::optional<TActorId> tabletActor;
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, TrackTabletActor(tabletActor), activeZone);
    tc.Runtime->SetScheduledLimit(10000);

    using TStateBytes = NKeyValue::TKeyValueState::TStateBytes;
    auto checkState = [&](const TString& stage) {
        const NKeyValue::TKeyValueState& state = GetTabletState(tc, tabletActor);
        const TStateBytes actual = state.GetStateBytes();
        const TStateBytes expected = state.RecountStateBytes();
        UNIT_ASSERT_VALUES_EQUAL_C(actual.IndexBytes, expected.IndexBytes, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(actual.InlineDataBytes, expected.InlineDataBytes, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(actual.RefCountsBytes, expected.RefCountsBytes, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(actual.TrashBytes, expected.TrashBytes, stage);
        return actual;
    };
    ui64 maxTrashBytesSeen = 0;
    auto collectObserver = tc.Runtime->AddObserver<TEvKeyValue::TEvCollect>([&](auto&) {
        maxTrashBytesSeen = Max(maxTrashBytesSeen, checkState("collect started").TrashBytes);
    });
    auto waitForEmptyTrash = [&](const TString& stage) {
        const int maxAttempts = 100;
        for (int attempt = 0; attempt < maxAttempts && checkState(stage).TrashBytes; ++attempt) {
            tc.Runtime->ResetScheduledCount();
            tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_VALUES_EQUAL_C(checkState(stage).TrashBytes, 0, stage);
    };
    auto addWrite = [&](NKikimrKeyValue::ExecuteTransactionRequest& request, const TString& key, const TString& value,
            ui64 storageChannel) {
        auto *write = request.add_commands()->mutable_write();
        write->set_key(key);
        write->set_value(value);
        write->set_storage_channel(storageChannel);
        write->set_priority(NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    };
    auto addRename = [&](NKikimrKeyValue::ExecuteTransactionRequest& request, const TString& oldKey, const TString& newKey) {
        auto *rename = request.add_commands()->mutable_rename();
        rename->set_old_key(oldKey);
        rename->set_new_key(newKey);
    };

    const TString k2 = TString(50, 'a');
    const TString k4 = TString(70, 'b');
    {
        TDesiredPair<TEvKeyValue::TEvExecuteTransaction> dp;
        dp.Request.set_tablet_id(tc.TabletId);
        addWrite(dp.Request, "k1", "xx", NKeyValue::InlineStorageChannelInPublicApi);
        addWrite(dp.Request, "k1", k2, NKeyValue::MainStorageChannelInPublicApi);
        addRename(dp.Request, "k1", "k2");
        addWrite(dp.Request, "k3", "inline", NKeyValue::InlineStorageChannelInPublicApi);
        addWrite(dp.Request, "k4", k4, NKeyValue::MainStorageChannelInPublicApi);
        ExecuteEvent(dp, tc);
        UNIT_ASSERT_EQUAL(dp.Response.status(), NKikimrKeyValue::Statuses::RSTATUS_OK);
    }
    const TStateBytes afterMultiCommand = checkState("multi-command transaction");
    UNIT_ASSERT_VALUES_EQUAL(afterMultiCommand.InlineDataBytes, 6);
    UNIT_ASSERT(afterMultiCommand.RefCountsBytes > 0);
    ExpectContents(tc, {{"k2", k2}, {"k3", "inline"}, {"k4", k4}});

    {
        TDesiredPair<TEvKeyValue::TEvExecuteTransaction> dp;
        dp.Request.set_tablet_id(tc.TabletId);
        addWrite(dp.Request, "k9", TString(90, 'c'), NKeyValue::MainStorageChannelInPublicApi);
        addRename(dp.Request, "missing", "k10");
        ExecuteEvent(dp, tc);
        UNIT_ASSERT_EQUAL(dp.Response.status(), NKikimrKeyValue::Statuses::RSTATUS_NOT_FOUND);
    }
    const TStateBytes afterFailure = checkState("failed transaction");
    UNIT_ASSERT_VALUES_EQUAL(afterFailure.IndexBytes, afterMultiCommand.IndexBytes);
    UNIT_ASSERT_VALUES_EQUAL(afterFailure.InlineDataBytes, afterMultiCommand.InlineDataBytes);
    UNIT_ASSERT_VALUES_EQUAL(afterFailure.RefCountsBytes, afterMultiCommand.RefCountsBytes);
    ExpectContents(tc, {{"k2", k2}, {"k3", "inline"}, {"k4", k4}});

    ExecuteCopyRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, 0, "", "");
    const TStateBytes afterSelfCopy = checkState("copy range onto the same keys");
    UNIT_ASSERT_VALUES_EQUAL(afterSelfCopy.IndexBytes, afterMultiCommand.IndexBytes);
    UNIT_ASSERT_VALUES_EQUAL(afterSelfCopy.InlineDataBytes, afterMultiCommand.InlineDataBytes);
    ExpectContents(tc, {{"k2", k2}, {"k3", "inline"}, {"k4", k4}});

    ExecuteConcat(tc, "k3", {"k3", "k2", "k3"}, 0, true);
    UNIT_ASSERT_VALUES_EQUAL(checkState("concat onto its own input").InlineDataBytes, 12);
    const TString k3 = "inline" + k2 + "inline";
    ExpectContents(tc, {{"k2", k2}, {"k3", k3}, {"k4", k4}});

    {
        THolder<TEvKeyValue::TEvRequest> request(new TEvKeyValue::TEvRequest);
        request->Record.MutableCmdTrimLeakedBlobs()->SetMaxItemsToTrim(100);
        tc.Runtime->SendToPipe(tc.TabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        UNIT_ASSERT_VALUES_EQUAL(ReceiveKeyValueResponse(tc).GetStatus(), NMsgBusProxy::MSTATUS_OK);
    }
    checkState("trim leaked blobs");

    ExecuteDeleteRange(tc, "k2", EBorderKind::Include, "k2", EBorderKind::Include, 0);
    waitForEmptyTrash("trash collection");
    UNIT_ASSERT(maxTrashBytesSeen > 0);
    ExpectContents(tc, {{"k3", k3}, {"k4", k4}});

    ExecuteDeleteRange(tc, "k4", EBorderKind::Include, "k4", EBorderKind::Include, 0);
    // the reset merges the vacuum bins back into Trash while the deleted blobs are still there
    SendRequestEvent(std::make_unique<TEvKeyValue::TEvVacuumRequest>(2), tc);
    SendRequestEvent(std::make_unique<TEvKeyValue::TEvVacuumRequest>(1, true), tc);
    ReceiveResponse<TEvKeyValue::TEvVacuumResponse>(tc);
    ReceiveResponse<TEvKeyValue::TEvVacuumResponse>(tc);
    checkState("vacuum reset");
    UNIT_ASSERT_EQUAL(SendVacuumRequest(3, tc).status(), NKikimrKeyValue::VacuumResponse::STATUS_SUCCESS);
    UNIT_ASSERT_VALUES_EQUAL(checkState("vacuum").TrashBytes, 0);
    ExpectContents(tc, {{"k3", k3}});

    RestartTablet(tc, tabletActor);
    checkState("restart");
    ExpectContents(tc, {{"k3", k3}});

    // a rename onto itself is a no-op (#53760), the accounting must not move either
    ExecuteRename(tc, {{"k3", "k3"}}, 0);
    checkState("rename of a key onto itself");
    ExpectContents(tc, {{"k3", k3}});
}

Y_UNIT_TEST(TestStateBytesCounters) {
    std::optional<TActorId> tabletActor;
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, TrackTabletActor(tabletActor), activeZone);

    auto checkCounters = [&](const TString& stage) {
        NKeyValue::TKeyValueState& state = GetTabletState(tc, tabletActor);
        const NKeyValue::TKeyValueState::TStateBytes bytes = state.GetStateBytes();
        const auto& simple = state.GetTabletCounters().Simple();
        UNIT_ASSERT_VALUES_EQUAL_C(simple[NKeyValue::COUNTER_MEMORY_STATE_BYTES].Get(), bytes.Total(), stage);
        UNIT_ASSERT_VALUES_EQUAL_C(simple[NKeyValue::COUNTER_MEMORY_INDEX_BYTES].Get(), bytes.IndexBytes, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(simple[NKeyValue::COUNTER_MEMORY_INLINE_DATA_BYTES].Get(), bytes.InlineDataBytes, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(simple[NKeyValue::COUNTER_MEMORY_REF_COUNTS_BYTES].Get(), bytes.RefCountsBytes, stage);
        UNIT_ASSERT_VALUES_EQUAL_C(simple[NKeyValue::COUNTER_MEMORY_TRASH_BYTES].Get(), bytes.TrashBytes, stage);
        return bytes;
    };

    const auto priority = NKikimrKeyValue::Priorities::PRIORITY_REALTIME;
    UNIT_ASSERT_VALUES_EQUAL(checkCounters("empty").Total(), 0);

    ExecuteWrite(tc, {{"i1", "abc"}, {"i2", "hello"}}, 0, NKeyValue::InlineStorageChannelInPublicApi, priority);
    ExecuteWrite(tc, {{"m1", TString(100, 'a')}}, 0, NKeyValue::MainStorageChannelInPublicApi, priority);
    const auto beforeRestart = checkCounters("writes");
    UNIT_ASSERT_VALUES_EQUAL(beforeRestart.InlineDataBytes, 8);
    UNIT_ASSERT(beforeRestart.IndexBytes > 0);
    UNIT_ASSERT(beforeRestart.RefCountsBytes > 0);

    RestartTablet(tc, tabletActor);
    const auto afterRestart = checkCounters("restart");
    UNIT_ASSERT_VALUES_EQUAL(afterRestart.IndexBytes, beforeRestart.IndexBytes);
    UNIT_ASSERT_VALUES_EQUAL(afterRestart.InlineDataBytes, beforeRestart.InlineDataBytes);
    UNIT_ASSERT_VALUES_EQUAL(afterRestart.RefCountsBytes, beforeRestart.RefCountsBytes);

    ExecuteDeleteRange(tc, "", EBorderKind::Without, "", EBorderKind::Without, 0);
    const auto afterDelete = checkCounters("delete everything");
    UNIT_ASSERT_VALUES_EQUAL(afterDelete.IndexBytes, 0);
    UNIT_ASSERT_VALUES_EQUAL(afterDelete.InlineDataBytes, 0);
    UNIT_ASSERT_VALUES_EQUAL(afterDelete.RefCountsBytes, 0);
}

Y_UNIT_TEST(TestStateBytesCountersDuringStalledWrite) {
    std::optional<TActorId> tabletActor;
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, TrackTabletActor(tabletActor), activeZone);
    tc.Runtime->SetScheduledLimit(10000);

    auto refCountsGauge = [&]() {
        return GetTabletState(tc, tabletActor).GetTabletCounters().Simple()[NKeyValue::COUNTER_MEMORY_REF_COUNTS_BYTES].Get();
    };
    const auto priority = NKikimrKeyValue::Priorities::PRIORITY_REALTIME;
    ExecuteWrite(tc, {{"m0", TString(30, 'z')}}, 0, NKeyValue::MainStorageChannelInPublicApi, priority);
    const ui64 gaugeBefore = refCountsGauge();
    UNIT_ASSERT(gaugeBefore > 0);

    // hold the data puts, so the write allocates its blob ids and then waits for storage
    TDeque<TEvBlobStorage::TEvPut::TPtr> heldPuts;
    THashSet<IEventHandle*> releasedPuts;
    auto putObserver = tc.Runtime->AddObserver<TEvBlobStorage::TEvPut>([&](TEvBlobStorage::TEvPut::TPtr& ev) {
        if (ev->Get()->Id.Channel() >= NKeyValue::BLOB_CHANNEL && !releasedPuts.erase(ev.Get())) {
            heldPuts.emplace_back(std::move(ev));
        }
    });
    tc.Runtime->ResetScheduledCount();
    SendWrite(tc, {{"m1", TString(100, 'a')}, {"m2", TString(200, 'b')}}, 0,
        NKeyValue::MainStorageChannelInPublicApi, priority);
    tc.Runtime->DispatchEvents(TDispatchOptions(), TDuration::MilliSeconds(100));
    UNIT_ASSERT(!heldPuts.empty());

    const NKeyValue::TKeyValueState::TStateBytes stalled = GetTabletState(tc, tabletActor).GetStateBytes();
    UNIT_ASSERT(stalled.RefCountsBytes > gaugeBefore);
    UNIT_ASSERT_VALUES_EQUAL(refCountsGauge(), stalled.RefCountsBytes);

    while (!heldPuts.empty()) {
        auto ev = std::move(heldPuts.front());
        heldPuts.pop_front();
        releasedPuts.insert(ev.Get());
        tc.Runtime->Send(ev.Release(), 0, true);
    }
    UNIT_ASSERT_EQUAL(ReceiveResponse<TEvKeyValue::TEvExecuteTransactionResponse>(tc).status(),
        NKikimrKeyValue::Statuses::RSTATUS_OK);
    UNIT_ASSERT_VALUES_EQUAL(refCountsGauge(), GetTabletState(tc, tabletActor).GetStateBytes().RefCountsBytes);
    ExpectContents(tc, {{"m0", TString(30, 'z')}, {"m1", TString(100, 'a')}, {"m2", TString(200, 'b')}});
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// YELLOW STOP
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct TYellowStopContext : TTestContext {
    void Prepare() {
        // The periodic check of the storage groups is a scheduled event
        EnableTabletSchedule = true;
        bool activeZone = false;
        TTestContext::Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);
        Runtime->SetScheduledLimit(100'000);
    }

    NKikimrClient::TResponse Request(const NKikimrClient::TKeyValueRequest &record) {
        SendRequest<TEvKeyValue::TEvRequest>(record, *this);
        return ReceiveKeyValueResponse(*this);
    }

    static TString MakeValue(const TString &marker) {
        return marker + TString(1000, 'v');
    }

    bool Write(const TString &marker, NKikimrClient::TKeyValueRequest::EStorageChannel channel) {
        SendRequestEvent(MakeWriteRequest(0, marker, MakeValue(marker), channel), *this);
        const NKikimrClient::TResponse response = ReceiveKeyValueResponse(*this);
        return response.GetStatus() == NMsgBusProxy::MSTATUS_OK
            && response.WriteResultSize() == 1
            && response.GetWriteResult(0).GetStatus() == NKikimrProto::OK;
    }

    bool Patch(const TString &originalKey, const TString &marker) {
        NKikimrClient::TKeyValueRequest record;
        NKikimrClient::TKeyValueRequest::TCmdPatch *patch = record.AddCmdPatch();
        patch->SetOriginalKey(originalKey);
        patch->SetPatchedKey(marker);
        patch->SetStorageChannel(NKikimrClient::TKeyValueRequest::MAIN);
        NKikimrClient::TKeyValueRequest::TCmdPatch::TDiff *diff = patch->AddDiffs();
        diff->SetOffset(0);
        diff->SetValue(marker);

        const NKikimrClient::TResponse response = Request(record);
        return response.GetStatus() == NMsgBusProxy::MSTATUS_OK
            && response.PatchResultSize() == 1
            && response.GetPatchResult(0).GetStatus() == NKikimrProto::OK;
    }

    NKikimrKeyValue::ExecuteTransactionResult ExecuteTransaction(const TString &marker, ui64 channel) {
        SendWrite(*this, {{marker, MakeValue(marker)}}, 0, channel, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
        return ReceiveResponse<TEvKeyValue::TEvExecuteTransactionResponse>(*this);
    }

    bool Read(const TString &marker) {
        SendRequestEvent(MakeReadRequest(0, {marker}), *this);
        const NKikimrClient::TResponse response = ReceiveKeyValueResponse(*this);
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), static_cast<ui32>(NMsgBusProxy::MSTATUS_OK));
        UNIT_ASSERT_VALUES_EQUAL(response.ReadResultSize(), 1);
        const NKikimrClient::TKeyValueResponse::TReadResult &result = response.GetReadResult(0);
        if (result.GetStatus() == NKikimrProto::NODATA) {
            return false;
        }
        UNIT_ASSERT_VALUES_EQUAL(NKikimrProto::EReplyStatus_Name(result.GetStatus()), "OK");
        UNIT_ASSERT(result.GetValue().StartsWith(marker));
        return true;
    }

    void CheckYellowStop(std::function<bool(const TString &marker)> write) {
        CheckUserWritesStopOnYellowStop(*Runtime, TabletId, {
            .Write = std::move(write),
            .Read = [this](const TString &marker) { return Read(marker); },
        });
    }

    // The tablet learns about yellow stop from the answer to this write
    THolder<TYellowStopSimulator> EnterYellowStop() {
        THolder<TYellowStopSimulator> simulator = MakeHolder<TYellowStopSimulator>(*Runtime, TabletId);
        simulator->TurnOn();
        Write("last", NKikimrClient::TKeyValueRequest::MAIN);
        Runtime->SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(!Write("refused", NKikimrClient::TKeyValueRequest::MAIN));
        return simulator;
    }
};

Y_UNIT_TEST(YellowStopWriteBlob) {
    TYellowStopContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.CheckYellowStop([&](const TString &marker) {
        return tc.Write(marker, NKikimrClient::TKeyValueRequest::MAIN);
    });
}

Y_UNIT_TEST(YellowStopWriteInline) {
    TYellowStopContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.CheckYellowStop([&](const TString &marker) {
        return tc.Write(marker, NKikimrClient::TKeyValueRequest::INLINE);
    });
}

Y_UNIT_TEST(YellowStopPatch) {
    TYellowStopContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    const TString originalKey = "original";
    UNIT_ASSERT(tc.Write(originalKey, NKikimrClient::TKeyValueRequest::MAIN));
    tc.CheckYellowStop([&](const TString &marker) {
        return tc.Patch(originalKey, marker);
    });
}

Y_UNIT_TEST(YellowStopExecuteTransactionBlob) {
    TYellowStopContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.CheckYellowStop([&](const TString &marker) {
        return tc.ExecuteTransaction(marker, NKeyValue::MainStorageChannelInPublicApi).status()
            == NKikimrKeyValue::Statuses::RSTATUS_OK;
    });
}

Y_UNIT_TEST(YellowStopExecuteTransactionInline) {
    TYellowStopContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.CheckYellowStop([&](const TString &marker) {
        return tc.ExecuteTransaction(marker, NKeyValue::InlineStorageChannelInPublicApi).status()
            == NKikimrKeyValue::Statuses::RSTATUS_OK;
    });
}

Y_UNIT_TEST(YellowStopInlineWriteReportsItsOwnFlags) {
    TYellowStopContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    TYellowStopSimulator simulator(*tc.Runtime, tc.TabletId);
    simulator.TurnOn();

    SendRequestEvent(MakeWriteRequest(0, "key", "value", NKikimrClient::TKeyValueRequest::INLINE), tc);
    const NKikimrClient::TResponse response = ReceiveKeyValueResponse(tc);
    UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), static_cast<ui32>(NMsgBusProxy::MSTATUS_OK));
    UNIT_ASSERT_VALUES_EQUAL(response.WriteResultSize(), 1);
    const TStorageStatusFlags flags(response.GetWriteResult(0).GetStatusFlags());
    UNIT_ASSERT(flags.Check(NKikimrBlobStorage::StatusIsValid));
    UNIT_ASSERT(flags.Check(NKikimrBlobStorage::StatusDiskSpaceYellowStop));
}

constexpr ui64 ExtraStorageChannelInPublicApi = NKeyValue::MainStorageChannelInPublicApi + 1;

// The inline, main and extra channels use different groups
struct TSeparateGroupsContext : TTestContext {
    void Prepare() {
        MainGroup = MakeIntrusive<NFake::TProxyDS>(TGroupId::FromValue(2181038081));
        ExtraGroup = MakeIntrusive<NFake::TProxyDS>(TGroupId::FromValue(2181038082));
        // The periodic check of the storage groups is a scheduled event
        EnableTabletSchedule = true;
        bool activeZone = false;
        TTestContext::Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone, /*mockGroup*/ true);
        Runtime->SetScheduledLimit(100'000);
    }

    NFake::TProxyDS &GetGroup(ui64 channel) {
        switch (channel) {
            case NKeyValue::InlineStorageChannelInPublicApi:
                // The system channels, where inline data is stored, use the group 0
                return *DsProxies[0];
            case NKeyValue::MainStorageChannelInPublicApi:
                return *MainGroup;
            default:
                return *ExtraGroup;
        }
    }

    void SetFull(ui64 channel, bool isFull) {
        GetGroup(channel).SetStorageStatusFlags(TStorageStatusFlags(isFull
            ? NKikimrBlobStorage::StatusIsValid | NKikimrBlobStorage::StatusDiskSpaceYellowStop
            : NKikimrBlobStorage::StatusIsValid));
    }

    template <NKikimrKeyValue::Statuses::ReplyStatus ExpectedStatus = NKikimrKeyValue::Statuses::RSTATUS_OK>
    void Write(const TString &key, ui64 channel) {
        ExecuteWrite<ExpectedStatus>(*this, {{key, "value"}}, 0, channel, NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    }

    NKikimrKeyValue::GetStorageChannelStatusResult GetStatus(const TVector<ui64> &channels) {
        TDesiredPair<TEvKeyValue::TEvGetStorageChannelStatus> status;
        status.Request.set_tablet_id(TabletId);
        for (const ui64 channel : channels) {
            status.Request.add_storage_channel(channel);
        }
        ExecuteEvent(status, *this);
        return status.Response;
    }
};

template <typename TResponse>
void CheckChannelStatus(const TResponse &response, int index, ui64 channel, bool isFull) {
    UNIT_ASSERT_C(index < response.storage_channel_size(), "no status of channel " << channel);
    const NKikimrKeyValue::StorageChannel &status = response.storage_channel(index);
    UNIT_ASSERT_VALUES_EQUAL(status.storage_channel(), channel);
    UNIT_ASSERT_VALUES_EQUAL_C(NKikimrKeyValue::StorageChannel::StatusFlag_Name(status.status_flag()),
        isFull ? "STATUS_FLAG_YELLOW_STOP" : "STATUS_FLAG_GREEN", "channel " << channel);
}

void CheckYellowStopIsReportedByChannel(ui64 fullChannel) {
    TSeparateGroupsContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.SetFull(fullChannel, true);

    const TVector<ui64> channels = {NKeyValue::MainStorageChannelInPublicApi, ExtraStorageChannelInPublicApi,
        NKeyValue::InlineStorageChannelInPublicApi};

    TDesiredPair<TEvKeyValue::TEvExecuteTransaction> transaction;
    transaction.Request.set_tablet_id(tc.TabletId);
    for (const ui64 channel : channels) {
        NKikimrKeyValue::ExecuteTransactionRequest::Command::Write *write = transaction.Request.add_commands()->mutable_write();
        write->set_key(TStringBuilder() << "key" << channel);
        write->set_value("value");
        write->set_storage_channel(channel);
        write->set_priority(NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    }
    ExecuteEvent(transaction, tc);
    UNIT_ASSERT_VALUES_EQUAL_C(NKikimrKeyValue::Statuses::ReplyStatus_Name(transaction.Response.status()), "RSTATUS_OK",
        transaction.Response.msg());
    // In the order of the commands
    for (size_t i = 0; i < channels.size(); ++i) {
        CheckChannelStatus(transaction.Response, i, channels[i], channels[i] == fullChannel);
    }

    for (const ui64 channel : channels) {
        CheckChannelStatus(tc.GetStatus({channel}), 0, channel, channel == fullChannel);
        // New data is refused in any case, whichever of the groups is full
        tc.Write<NKikimrKeyValue::Statuses::RSTATUS_BLOCKED>("refused", channel);
    }
}

Y_UNIT_TEST(EmptyValueIsReportedInMainChannel) {
    TTestContext tc;
    TFinalizer finalizer(tc);
    bool activeZone = false;
    tc.Prepare(INITIAL_TEST_DISPATCH_NAME, [](TTestActorRuntime &){}, activeZone);

    TDesiredPair<TEvKeyValue::TEvExecuteTransaction> transaction;
    transaction.Request.set_tablet_id(tc.TabletId);
    NKikimrKeyValue::ExecuteTransactionRequest::Command::Write *write = transaction.Request.add_commands()->mutable_write();
    write->set_key("empty");
    write->set_storage_channel(NKeyValue::MainStorageChannelInPublicApi);
    ExecuteEvent(transaction, tc);
    CheckChannelStatus(transaction.Response, 0, NKeyValue::MainStorageChannelInPublicApi, false);
}

Y_UNIT_TEST(YellowStopOfMainGroupIsNotReportedForInline) {
    CheckYellowStopIsReportedByChannel(NKeyValue::MainStorageChannelInPublicApi);
}

Y_UNIT_TEST(YellowStopOfExtraGroupIsNotReportedForMain) {
    CheckYellowStopIsReportedByChannel(ExtraStorageChannelInPublicApi);
}

Y_UNIT_TEST(YellowStopOfSystemGroupIsReportedForInline) {
    CheckYellowStopIsReportedByChannel(NKeyValue::InlineStorageChannelInPublicApi);
}

Y_UNIT_TEST(YellowStopIsLearnedFromStatusRequest) {
    TSeparateGroupsContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.SetFull(NKeyValue::MainStorageChannelInPublicApi, true);

    const NKikimrKeyValue::GetStorageChannelStatusResult status =
        tc.GetStatus({NKeyValue::InlineStorageChannelInPublicApi, NKeyValue::MainStorageChannelInPublicApi});
    UNIT_ASSERT_VALUES_EQUAL(status.storage_channel_size(), 2);
    CheckChannelStatus(status, 0, NKeyValue::InlineStorageChannelInPublicApi, false);
    CheckChannelStatus(status, 1, NKeyValue::MainStorageChannelInPublicApi, true);

    // No data has been written to the full group, so only the status request could tell about it
    tc.Write<NKikimrKeyValue::Statuses::RSTATUS_BLOCKED>("refused", NKeyValue::MainStorageChannelInPublicApi);
}

Y_UNIT_TEST(YellowStopIsLearnedFromFailedStatusRequest) {
    TSeparateGroupsContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.SetFull(NKeyValue::MainStorageChannelInPublicApi, true);

    // The group has lost its quorum, but some of the disks have reported yellow stop
    size_t errors = 0;
    const TTestActorRuntime::TEventObserverHolder observer = tc.Runtime->AddObserver<TEvBlobStorage::TEvStatusResult>(
        [&](TEvBlobStorage::TEvStatusResult::TPtr &ev) {
            if (ev->Get()->StatusFlags.Check(NKikimrBlobStorage::StatusDiskSpaceYellowStop)) {
                ev->Get()->Status = NKikimrProto::ERROR;
                ++errors;
            }
        });
    const NKikimrKeyValue::GetStorageChannelStatusResult status = tc.GetStatus({NKeyValue::MainStorageChannelInPublicApi});
    UNIT_ASSERT_VALUES_EQUAL(NKikimrKeyValue::Statuses::ReplyStatus_Name(status.status()), "RSTATUS_INTERNAL_ERROR");
    UNIT_ASSERT_VALUES_EQUAL(errors, 1);

    tc.Write<NKikimrKeyValue::Statuses::RSTATUS_BLOCKED>("refused", NKeyValue::MainStorageChannelInPublicApi);
}

// Both writes are reported in the same entry of the response, and only one of them gets to the storage
void CheckEmptyWriteKeepsYellowStop(const TVector<TString> &values) {
    TSeparateGroupsContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.SetFull(NKeyValue::MainStorageChannelInPublicApi, true);

    TDesiredPair<TEvKeyValue::TEvExecuteTransaction> transaction;
    transaction.Request.set_tablet_id(tc.TabletId);
    for (size_t i = 0; i < values.size(); ++i) {
        NKikimrKeyValue::ExecuteTransactionRequest::Command::Write *write = transaction.Request.add_commands()->mutable_write();
        write->set_key(TStringBuilder() << "key" << i);
        write->set_value(values[i]);
        write->set_storage_channel(NKeyValue::MainStorageChannelInPublicApi);
        write->set_priority(NKikimrKeyValue::Priorities::PRIORITY_REALTIME);
    }
    ExecuteEvent(transaction, tc);
    UNIT_ASSERT_VALUES_EQUAL_C(NKikimrKeyValue::Statuses::ReplyStatus_Name(transaction.Response.status()), "RSTATUS_OK",
        transaction.Response.msg());
    UNIT_ASSERT_VALUES_EQUAL(transaction.Response.storage_channel_size(), 1);
    CheckChannelStatus(transaction.Response, 0, NKeyValue::MainStorageChannelInPublicApi, true);
}

Y_UNIT_TEST(YellowStopIsReportedWhenEmptyWriteIsLast) {
    CheckEmptyWriteKeepsYellowStop({"value", ""});
}

Y_UNIT_TEST(YellowStopIsReportedWhenEmptyWriteIsFirst) {
    CheckEmptyWriteKeepsYellowStop({"", "value"});
}

Y_UNIT_TEST(YellowStopEndsWhenOnlyAnotherGroupIsSilent) {
    TSeparateGroupsContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.SetFull(NKeyValue::MainStorageChannelInPublicApi, true);
    tc.Write("last", NKeyValue::MainStorageChannelInPublicApi);
    tc.Write<NKikimrKeyValue::Statuses::RSTATUS_BLOCKED>("refused", NKeyValue::MainStorageChannelInPublicApi);
    tc.SetFull(NKeyValue::MainStorageChannelInPublicApi, false);

    // The periodic check uses the number of the group as the cookie
    const ui64 silentGroup = tc.ExtraGroup->GetGroupId().GetRawId();
    TBlockEvents<TEvBlobStorage::TEvStatusResult> lostReplies(*tc.Runtime,
        [&](const TEvBlobStorage::TEvStatusResult::TPtr &ev) { return ev->Cookie == silentGroup; });
    size_t checks = 0;
    const TTestActorRuntime::TEventObserverHolder checkObserver = tc.Runtime->AddObserver<TEvTablet::TEvCheckBlobstorageStatusResult>(
        [&](TEvTablet::TEvCheckBlobstorageStatusResult::TPtr &) { ++checks; });
    tc.Runtime->WaitFor("the end of the status check", [&] { return checks > 0; }, TDuration::Seconds(60));
    UNIT_ASSERT(!lostReplies.empty());

    tc.Write("accepted", NKeyValue::MainStorageChannelInPublicApi);
}

// The main group is found to be full after it has answered the periodic check, but before the check ends
void CheckYellowStopReportedDuringStatusCheck(bool isAlreadyKnown) {
    TSeparateGroupsContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    const ui64 mainChannel = NKeyValue::MainStorageChannelInPublicApi;
    const ui64 firstFullChannel = isAlreadyKnown ? mainChannel : ExtraStorageChannelInPublicApi;
    tc.SetFull(firstFullChannel, true);
    tc.Write("last", firstFullChannel);
    tc.Write<NKikimrKeyValue::Statuses::RSTATUS_BLOCKED>("refused", firstFullChannel);
    tc.SetFull(firstFullChannel, false);

    // The periodic check uses the number of the group as the cookie
    const ui64 mainGroup = tc.MainGroup->GetGroupId().GetRawId();
    const ui64 slowGroup = tc.ExtraGroup->GetGroupId().GetRawId();
    bool hasMainGroupReplied = false;
    const TTestActorRuntime::TEventObserverHolder replyObserver = tc.Runtime->AddObserver<TEvBlobStorage::TEvStatusResult>(
        [&](TEvBlobStorage::TEvStatusResult::TPtr &ev) {
            hasMainGroupReplied = hasMainGroupReplied || ev->Cookie == mainGroup;
        });
    TBlockEvents<TEvBlobStorage::TEvStatusResult> slowReplies(*tc.Runtime,
        [&](const TEvBlobStorage::TEvStatusResult::TPtr &ev) { return ev->Cookie == slowGroup; });
    size_t checks = 0;
    const TTestActorRuntime::TEventObserverHolder checkObserver = tc.Runtime->AddObserver<TEvTablet::TEvCheckBlobstorageStatusResult>(
        [&](TEvTablet::TEvCheckBlobstorageStatusResult::TPtr &) { ++checks; });
    tc.Runtime->WaitFor("the reply of the main group", [&] { return hasMainGroupReplied && !slowReplies.empty(); },
        TDuration::Seconds(60));

    tc.SetFull(mainChannel, true);
    CheckChannelStatus(tc.GetStatus({mainChannel}), 0, mainChannel, true);
    UNIT_ASSERT_VALUES_EQUAL(checks, 0);

    slowReplies.Unblock().Stop();
    tc.Runtime->WaitFor("the end of the status check", [&] { return checks > 0; }, TDuration::Seconds(60));
    UNIT_ASSERT_VALUES_EQUAL(checks, 1);
    // A write to another group cannot find out that the main one is full
    tc.Write<NKikimrKeyValue::Statuses::RSTATUS_BLOCKED>("refused", NKeyValue::InlineStorageChannelInPublicApi);

    // The next check is newer than this report
    tc.SetFull(mainChannel, false);
    tc.Runtime->WaitFor("the next status check", [&] { return checks > 1; }, TDuration::Seconds(60));
    tc.Write("accepted", NKeyValue::InlineStorageChannelInPublicApi);
}

Y_UNIT_TEST(YellowStopReportedDuringStatusCheckIsKept) {
    CheckYellowStopReportedDuringStatusCheck(/*isAlreadyKnown*/ false);
}

Y_UNIT_TEST(YellowStopRepeatedDuringStatusCheckIsKept) {
    CheckYellowStopReportedDuringStatusCheck(/*isAlreadyKnown*/ true);
}

Y_UNIT_TEST(YellowStopRefusalStatus) {
    TYellowStopContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    const THolder<TYellowStopSimulator> simulator = tc.EnterYellowStop();

    SendRequestEvent(MakeWriteRequest(0, "key", "value", NKikimrClient::TKeyValueRequest::MAIN), tc);
    const NKikimrClient::TResponse response = ReceiveKeyValueResponse(tc);
    UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), static_cast<ui32>(NMsgBusProxy::MSTATUS_REJECTED));
    UNIT_ASSERT_STRING_CONTAINS(response.GetErrorReason(), "out of disk space");

    const NKikimrKeyValue::ExecuteTransactionResult result =
        tc.ExecuteTransaction("key", NKeyValue::MainStorageChannelInPublicApi);
    UNIT_ASSERT_VALUES_EQUAL(NKikimrKeyValue::Statuses::ReplyStatus_Name(result.status()), "RSTATUS_BLOCKED");
    UNIT_ASSERT_STRING_CONTAINS(result.msg(), "out of disk space");
}

Y_UNIT_TEST(YellowStopRefusesOnlyNewData) {
    TYellowStopContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    UNIT_ASSERT(tc.Write("a", NKikimrClient::TKeyValueRequest::MAIN));
    UNIT_ASSERT(tc.Write("b", NKikimrClient::TKeyValueRequest::MAIN));
    const THolder<TYellowStopSimulator> simulator = tc.EnterYellowStop();

    const auto isAccepted = [&](std::function<void(NKikimrClient::TKeyValueRequest&)> fill) {
        NKikimrClient::TKeyValueRequest record;
        fill(record);
        return tc.Request(record).GetStatus() == NMsgBusProxy::MSTATUS_OK;
    };

    UNIT_ASSERT_C(!isAccepted([](NKikimrClient::TKeyValueRequest &record) {
        NKikimrClient::TKeyValueRequest::TCmdCopyRange *copy = record.AddCmdCopyRange();
        copy->MutableRange()->SetFrom("a");
        copy->MutableRange()->SetIncludeFrom(true);
        copy->MutableRange()->SetTo("a");
        copy->MutableRange()->SetIncludeTo(true);
        copy->SetPrefixToAdd("copy-");
    }), "CopyRange is accepted");
    UNIT_ASSERT_C(!isAccepted([](NKikimrClient::TKeyValueRequest &record) {
        NKikimrClient::TKeyValueRequest::TCmdConcat *concat = record.AddCmdConcat();
        concat->AddInputKeys("a");
        concat->AddInputKeys("b");
        concat->SetOutputKey("concat");
    }), "Concat is accepted");

    // A request is refused as a whole
    UNIT_ASSERT_C(!isAccepted([&](NKikimrClient::TKeyValueRequest &record) {
        NKikimrClient::TKeyValueRequest::TKeyRange *range = record.AddCmdDeleteRange()->MutableRange();
        range->SetFrom("a");
        range->SetIncludeFrom(true);
        range->SetTo("a");
        range->SetIncludeTo(true);
        NKikimrClient::TKeyValueRequest::TCmdWrite *write = record.AddCmdWrite();
        write->SetKey("c");
        write->SetValue("c");
    }), "Write with DeleteRange is accepted");
    CmdRead({"a", "c"}, NKikimrClient::TKeyValueRequest::REALTIME, {tc.MakeValue("a"), ""}, {false, true}, tc);

    CmdRename("b", "b2", tc);
    CmdRead({"b", "b2"}, NKikimrClient::TKeyValueRequest::REALTIME, {"", tc.MakeValue("b")}, {true, false}, tc);

    CmdDeleteRange("a", true, "a", true, tc);
    CmdRead({"a", "b2"}, NKikimrClient::TKeyValueRequest::REALTIME, {"", tc.MakeValue("b")}, {true, false}, tc);
}

} // TKeyValueTest
} // NKikimr
