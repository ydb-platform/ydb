#include "keyvalue.h"
#include "keyvalue_const.h"
#include "keyvalue_events.h"

#include <ydb/core/testlib/actors/yellow_stop.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <ydb/public/lib/base/msgbus.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
namespace {

    using TStorageChannel = NKikimrClient::TKeyValueRequest::EStorageChannel;

    class TYellowStopContext {
    public:
        TYellowStopContext() {
            SetupTabletServices(Runtime, nullptr, /* mockDisk */ true);

            const TActorId bootstrapper = CreateTestBootstrapper(Runtime,
                CreateTestTabletInfo(TabletId, TTabletTypes::KeyValue, TErasureType::ErasureNone),
                &CreateKeyValueFlat);
            Runtime.EnableScheduleForActor(bootstrapper);

            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::EvBoot);
            Runtime.DispatchEvents(options);

            Edge = Runtime.AllocateEdgeActor();
        }

        TTestActorRuntime& GetRuntime() {
            return Runtime;
        }

        ui64 GetTabletId() const {
            return TabletId;
        }

        static TString MakeValue(const TString& marker) {
            return marker + TString(1000, 'v');
        }

        NKikimrClient::TResponse Request(const NKikimrClient::TKeyValueRequest& record) {
            THolder<TEvKeyValue::TEvRequest> request = MakeHolder<TEvKeyValue::TEvRequest>();
            request->Record = record;
            Runtime.SendToPipe(TabletId, Edge, request.Release(), 0, GetPipeConfigWithRetries());
            return Runtime.GrabEdgeEventRethrow<TEvKeyValue::TEvResponse>(Edge)->Get()->Record;
        }

        bool Write(const TString& marker, TStorageChannel channel) {
            NKikimrClient::TKeyValueRequest record;
            NKikimrClient::TKeyValueRequest::TCmdWrite* write = record.AddCmdWrite();
            write->SetKey(marker);
            write->SetValue(MakeValue(marker));
            write->SetStorageChannel(channel);
            write->SetPriority(NKikimrClient::TKeyValueRequest::REALTIME);

            const NKikimrClient::TResponse response = Request(record);
            return response.GetStatus() == NMsgBusProxy::MSTATUS_OK
                && response.WriteResultSize() == 1
                && response.GetWriteResult(0).GetStatus() == NKikimrProto::OK;
        }

        bool Patch(const TString& originalKey, const TString& marker) {
            NKikimrClient::TKeyValueRequest record;
            NKikimrClient::TKeyValueRequest::TCmdPatch* patch = record.AddCmdPatch();
            patch->SetOriginalKey(originalKey);
            patch->SetPatchedKey(marker);
            patch->SetStorageChannel(NKikimrClient::TKeyValueRequest::MAIN);
            NKikimrClient::TKeyValueRequest::TCmdPatch::TDiff* diff = patch->AddDiffs();
            diff->SetOffset(0);
            diff->SetValue(marker);

            const NKikimrClient::TResponse response = Request(record);
            return response.GetStatus() == NMsgBusProxy::MSTATUS_OK
                && response.PatchResultSize() == 1
                && response.GetPatchResult(0).GetStatus() == NKikimrProto::OK;
        }

        NKikimrKeyValue::ExecuteTransactionResult ExecuteTransactionRequest(const TString& marker, ui32 channel) {
            THolder<TEvKeyValue::TEvExecuteTransaction> request = MakeHolder<TEvKeyValue::TEvExecuteTransaction>();
            request->Record.set_tablet_id(TabletId);
            NKikimrKeyValue::ExecuteTransactionRequest::Command::Write* write = request->Record.add_commands()->mutable_write();
            write->set_key(marker);
            write->set_value(MakeValue(marker));
            write->set_storage_channel(channel);
            write->set_priority(NKikimrKeyValue::Priorities::PRIORITY_REALTIME);

            Runtime.SendToPipe(TabletId, Edge, request.Release(), 0, GetPipeConfigWithRetries());
            return Runtime.GrabEdgeEventRethrow<TEvKeyValue::TEvExecuteTransactionResponse>(Edge)->Get()->Record;
        }

        bool ExecuteTransaction(const TString& marker, ui32 channel) {
            return ExecuteTransactionRequest(marker, channel).status() == NKikimrKeyValue::Statuses::RSTATUS_OK;
        }

        bool Read(const TString& marker) {
            NKikimrClient::TKeyValueRequest record;
            record.AddCmdRead()->SetKey(marker);

            const NKikimrClient::TResponse response = Request(record);
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), static_cast<ui32>(NMsgBusProxy::MSTATUS_OK));
            UNIT_ASSERT_VALUES_EQUAL(response.ReadResultSize(), 1);
            const NKikimrClient::TKeyValueResponse::TReadResult& result = response.GetReadResult(0);
            if (result.GetStatus() == NKikimrProto::NODATA) {
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL(NKikimrProto::EReplyStatus_Name(result.GetStatus()), "OK");
            UNIT_ASSERT(result.GetValue().StartsWith(marker));
            return true;
        }

        void CheckYellowStop(std::function<bool(const TString& marker)> write) {
            CheckUserWritesStopOnYellowStop(Runtime, TabletId, {
                .Write = std::move(write),
                .Read = [this](const TString& marker) { return Read(marker); },
            });
        }

        // The tablet learns about yellow stop from the answer to this write
        THolder<TYellowStopSimulator> EnterYellowStop() {
            THolder<TYellowStopSimulator> simulator = MakeHolder<TYellowStopSimulator>(Runtime, TabletId);
            simulator->TurnOn();
            Write("last", NKikimrClient::TKeyValueRequest::MAIN);
            Runtime.SimulateSleep(TDuration::Seconds(1));
            UNIT_ASSERT(!Write("refused", NKikimrClient::TKeyValueRequest::MAIN));
            return simulator;
        }

    private:
        const ui64 TabletId = MakeTabletID(false, 1);
        TTestBasicRuntime Runtime;
        TActorId Edge;
    };

} // namespace

Y_UNIT_TEST_SUITE(TKeyValueYellowStopTest) {

    Y_UNIT_TEST(WriteBlob) {
        TYellowStopContext context;
        context.CheckYellowStop([&](const TString& marker) {
            return context.Write(marker, NKikimrClient::TKeyValueRequest::MAIN);
        });
    }

    Y_UNIT_TEST(WriteInline) {
        TYellowStopContext context;
        context.CheckYellowStop([&](const TString& marker) {
            return context.Write(marker, NKikimrClient::TKeyValueRequest::INLINE);
        });
    }

    Y_UNIT_TEST(Patch) {
        TYellowStopContext context;
        const TString originalKey = "original";
        UNIT_ASSERT(context.Write(originalKey, NKikimrClient::TKeyValueRequest::MAIN));
        context.CheckYellowStop([&](const TString& marker) {
            return context.Patch(originalKey, marker);
        });
    }

    Y_UNIT_TEST(ExecuteTransactionBlob) {
        TYellowStopContext context;
        context.CheckYellowStop([&](const TString& marker) {
            return context.ExecuteTransaction(marker, NKeyValue::MainStorageChannelInPublicApi);
        });
    }

    Y_UNIT_TEST(ExecuteTransactionInline) {
        TYellowStopContext context;
        context.CheckYellowStop([&](const TString& marker) {
            return context.ExecuteTransaction(marker, NKeyValue::InlineStorageChannelInPublicApi);
        });
    }

    Y_UNIT_TEST(InlineWriteReportsItsOwnFlags) {
        TYellowStopContext context;
        TYellowStopSimulator simulator(context.GetRuntime(), context.GetTabletId());
        simulator.TurnOn();

        NKikimrClient::TKeyValueRequest record;
        NKikimrClient::TKeyValueRequest::TCmdWrite* write = record.AddCmdWrite();
        write->SetKey("key");
        write->SetValue("value");
        write->SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);
        const NKikimrClient::TResponse response = context.Request(record);
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), static_cast<ui32>(NMsgBusProxy::MSTATUS_OK));
        UNIT_ASSERT_VALUES_EQUAL(response.WriteResultSize(), 1);
        const TStorageStatusFlags flags(response.GetWriteResult(0).GetStatusFlags());
        UNIT_ASSERT(flags.Check(NKikimrBlobStorage::StatusIsValid));
        UNIT_ASSERT(flags.Check(NKikimrBlobStorage::StatusDiskSpaceYellowStop));
    }

    Y_UNIT_TEST(RefusalStatus) {
        TYellowStopContext context;
        const THolder<TYellowStopSimulator> simulator = context.EnterYellowStop();

        NKikimrClient::TKeyValueRequest record;
        NKikimrClient::TKeyValueRequest::TCmdWrite* write = record.AddCmdWrite();
        write->SetKey("key");
        write->SetValue("value");
        const NKikimrClient::TResponse response = context.Request(record);
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), static_cast<ui32>(NMsgBusProxy::MSTATUS_REJECTED));
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorReason(), "out of disk space");

        const NKikimrKeyValue::ExecuteTransactionResult result =
            context.ExecuteTransactionRequest("key", NKeyValue::MainStorageChannelInPublicApi);
        UNIT_ASSERT_VALUES_EQUAL(NKikimrKeyValue::Statuses::ReplyStatus_Name(result.status()), "RSTATUS_BLOCKED");
        UNIT_ASSERT_STRING_CONTAINS(result.msg(), "out of disk space");
    }

    Y_UNIT_TEST(OnlyNewDataIsRefused) {
        TYellowStopContext context;
        UNIT_ASSERT(context.Write("a", NKikimrClient::TKeyValueRequest::MAIN));
        UNIT_ASSERT(context.Write("b", NKikimrClient::TKeyValueRequest::MAIN));
        const THolder<TYellowStopSimulator> simulator = context.EnterYellowStop();

        const auto request = [&](std::function<void(NKikimrClient::TKeyValueRequest&)> fill) {
            NKikimrClient::TKeyValueRequest record;
            fill(record);
            return context.Request(record).GetStatus() == NMsgBusProxy::MSTATUS_OK;
        };
        const auto addDelete = [](NKikimrClient::TKeyValueRequest& record, const TString& key) {
            NKikimrClient::TKeyValueRequest::TKeyRange* range = record.AddCmdDeleteRange()->MutableRange();
            range->SetFrom(key);
            range->SetIncludeFrom(true);
            range->SetTo(key);
            range->SetIncludeTo(true);
        };

        UNIT_ASSERT_C(!request([](NKikimrClient::TKeyValueRequest& record) {
            NKikimrClient::TKeyValueRequest::TCmdCopyRange* copy = record.AddCmdCopyRange();
            copy->MutableRange()->SetFrom("a");
            copy->MutableRange()->SetIncludeFrom(true);
            copy->MutableRange()->SetTo("a");
            copy->MutableRange()->SetIncludeTo(true);
            copy->SetPrefixToAdd("copy-");
        }), "CopyRange is accepted");
        UNIT_ASSERT_C(!request([](NKikimrClient::TKeyValueRequest& record) {
            NKikimrClient::TKeyValueRequest::TCmdConcat* concat = record.AddCmdConcat();
            concat->AddInputKeys("a");
            concat->AddInputKeys("b");
            concat->SetOutputKey("concat");
        }), "Concat is accepted");

        // A request is refused as a whole
        UNIT_ASSERT_C(!request([&](NKikimrClient::TKeyValueRequest& record) {
            addDelete(record, "a");
            NKikimrClient::TKeyValueRequest::TCmdWrite* write = record.AddCmdWrite();
            write->SetKey("c");
            write->SetValue("c");
        }), "Write with DeleteRange is accepted");
        UNIT_ASSERT(context.Read("a"));
        UNIT_ASSERT(!context.Read("c"));

        UNIT_ASSERT_C(request([](NKikimrClient::TKeyValueRequest& record) {
            NKikimrClient::TKeyValueRequest::TCmdRename* rename = record.AddCmdRename();
            rename->SetOldKey("b");
            rename->SetNewKey("b2");
        }), "Rename is refused");
        UNIT_ASSERT(!context.Read("b"));

        UNIT_ASSERT_C(request([&](NKikimrClient::TKeyValueRequest& record) {
            addDelete(record, "a");
        }), "DeleteRange is refused");
        UNIT_ASSERT(!context.Read("a"));
    }

} // Y_UNIT_TEST_SUITE(TKeyValueYellowStopTest)

} // namespace NKikimr
