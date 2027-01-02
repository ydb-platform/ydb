#include <ydb/core/persqueue/pqtablet/partition/sourceid.h>

#include <ydb/core/keyvalue/keyvalue_events.h>
#include <ydb/core/persqueue/common/key.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ {

Y_UNIT_TEST_SUITE(TSourceIdTests) {
    inline static TString TestSourceId(ui64 idx = 0) {
        return TStringBuilder() << "testSourceId" << idx;
    }

    inline static TStringBuf TestOwner(TStringBuf sourceId) {
        UNIT_ASSERT(sourceId.SkipPrefix("test"));
        return sourceId;
    }

    static constexpr ui32 TestPartition = 1;

    Y_UNIT_TEST(SourceIdWriterAddMessage) {
        TSourceIdWriter writer(ESourceIdFormat::Raw);

        const auto sourceId = TestSourceId(1);
        const auto sourceIdInfo = TSourceIdInfo(1, 10, TInstant::Seconds(100));

        writer.RegisterSourceId(sourceId, sourceIdInfo);
        UNIT_ASSERT_VALUES_EQUAL(writer.GetSourceIdsToWrite().size(), 1);

        {
            auto it = writer.GetSourceIdsToWrite().find(sourceId);
            UNIT_ASSERT_UNEQUAL(it, writer.GetSourceIdsToWrite().end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, sourceIdInfo);
        }

        const auto anotherSourceId = TestSourceId(2);
        const auto anotherSourceIdInfo = TSourceIdInfo(2, 20, TInstant::Seconds(200));
        UNIT_ASSERT_VALUES_UNEQUAL(sourceIdInfo, anotherSourceIdInfo);

        {
            auto it = writer.GetSourceIdsToWrite().find(anotherSourceId);
            UNIT_ASSERT_EQUAL(it, writer.GetSourceIdsToWrite().end());
        }
    }

    Y_UNIT_TEST(SourceIdWriterClean) {
        TSourceIdWriter writer(ESourceIdFormat::Raw);

        writer.RegisterSourceId(TestSourceId(), 1, 10, TInstant::Seconds(100));
        UNIT_ASSERT_VALUES_EQUAL(writer.GetSourceIdsToWrite().size(), 1);

        writer.Clear();
        UNIT_ASSERT_VALUES_EQUAL(writer.GetSourceIdsToWrite().size(), 0);
    }

    Y_UNIT_TEST(SourceIdWriterFormCommand) {
        TSourceIdWriter writer(ESourceIdFormat::Raw);
        auto actualRequest = MakeHolder<TEvKeyValue::TEvRequest>();
        auto expectedRequest = MakeHolder<TEvKeyValue::TEvRequest>();

        const auto sourceId = TestSourceId(1);
        const auto sourceIdInfo = TSourceIdInfo(1, 10, TInstant::Seconds(100));
        writer.RegisterSourceId(sourceId, sourceIdInfo);
        UNIT_ASSERT_VALUES_EQUAL(writer.GetSourceIdsToWrite().size(), 1);
        {
            TKeyPrefix key(TKeyPrefix::TypeInfo, TPartitionId(TestPartition), TKeyPrefix::MarkSourceId);
            TBuffer data;

            TSourceIdWriter::FillKeyAndData(ESourceIdFormat::Raw, sourceId, sourceIdInfo, key, data);
            auto write = expectedRequest.Get()->Record.AddCmdWrite();
            write->SetKey(key.Data(), key.Size());
            write->SetValue(data.Data(), data.Size());
            write->SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);

            writer.FillRequest(actualRequest.Get(), TPartitionId(TestPartition));
            UNIT_ASSERT_VALUES_EQUAL(actualRequest.Get()->ToString(), expectedRequest.Get()->ToString());
        }

        const auto anotherSourceId = TestSourceId(2);
        const auto anotherSourceIdInfo = TSourceIdInfo(2, 20, TInstant::Seconds(200));
        writer.RegisterSourceId(anotherSourceId, anotherSourceIdInfo);
        UNIT_ASSERT_VALUES_EQUAL(writer.GetSourceIdsToWrite().size(), 2);
        {
            TKeyPrefix key(TKeyPrefix::TypeInfo, TPartitionId(TestPartition + 1), TKeyPrefix::MarkSourceId);
            TBuffer data;

            for (const auto& [sourceId, sourceIdInfo] : writer.GetSourceIdsToWrite()) {
                TSourceIdWriter::FillKeyAndData(ESourceIdFormat::Raw, sourceId, sourceIdInfo, key, data);
                auto write = expectedRequest.Get()->Record.AddCmdWrite();
                write->SetKey(key.Data(), key.Size());
                write->SetValue(data.Data(), data.Size());
                write->SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);
            }

            writer.FillRequest(actualRequest.Get(), TPartitionId(TestPartition + 1));
            UNIT_ASSERT_VALUES_EQUAL(actualRequest.Get()->ToString(), expectedRequest.Get()->ToString());
        }
    }

    Y_UNIT_TEST(SourceIdStorageAdd) {
        TSourceIdStorage storage;

        const auto sourceId = TestSourceId(1);
        const auto sourceIdInfo = TSourceIdInfo(1, 10, TInstant::Seconds(100));
        const auto anotherSourceId = TestSourceId(2);
        const auto anotherSourceIdInfo = TSourceIdInfo(2, 20, TInstant::Seconds(200));

        storage.RegisterSourceId(sourceId, sourceIdInfo);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetInMemorySourceIds().size(), 1);
        {
            auto it = storage.GetInMemorySourceIds().find(sourceId);
            UNIT_ASSERT_UNEQUAL(it, storage.GetInMemorySourceIds().end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, sourceIdInfo);
        }
        {
            auto it = storage.GetInMemorySourceIds().find(anotherSourceId);
            UNIT_ASSERT_EQUAL(it, storage.GetInMemorySourceIds().end());
        }

        storage.RegisterSourceId(anotherSourceId, anotherSourceIdInfo);
        storage.RegisterSourceId(sourceId, anotherSourceIdInfo);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetInMemorySourceIds().size(), 2);
        {
            auto it = storage.GetInMemorySourceIds().find(sourceId);
            UNIT_ASSERT_UNEQUAL(it, storage.GetInMemorySourceIds().end());
            UNIT_ASSERT_VALUES_EQUAL(it->second, anotherSourceIdInfo);
        }
    }

    void SourceIdStorageParseAndAdd(TKeyPrefix::EMark mark, ESourceIdFormat format) {
        const auto sourceId = TestSourceId();
        const auto sourceIdInfo = TSourceIdInfo(1, 10, TInstant::Seconds(100));

        TKeyPrefix ikey(TKeyPrefix::TypeInfo, TPartitionId(TestPartition), mark);
        TBuffer idata;
        TSourceIdWriter::FillKeyAndData(format, sourceId, sourceIdInfo, ikey, idata);

        TString key;
        ikey.AsString(key);
        TString data;
        idata.AsString(data);

        TSourceIdStorage storage;
        storage.LoadSourceIdInfo(key, data, TInstant());

        auto it = storage.GetInMemorySourceIds().find(sourceId);
        UNIT_ASSERT_UNEQUAL(it, storage.GetInMemorySourceIds().end());
        UNIT_ASSERT_VALUES_EQUAL(it->second, sourceIdInfo);
    }

    Y_UNIT_TEST(SourceIdStorageParseAndAdd) {
        SourceIdStorageParseAndAdd(TKeyPrefix::MarkSourceId, ESourceIdFormat::Raw);
    }

    Y_UNIT_TEST(ProtoSourceIdStorageParseAndAdd) {
        SourceIdStorageParseAndAdd(TKeyPrefix::MarkProtoSourceId, ESourceIdFormat::Proto);
    }

    Y_UNIT_TEST(SourceIdStorageMinDS) {
        const auto now = TInstant::Now();
        TSourceIdStorage storage;

        const auto sourceId = TestSourceId(1);
        storage.RegisterSourceId(sourceId, 1, 10, TInstant::Seconds(100));
        {
            auto ds = storage.MinAvailableTimestamp(now);
            UNIT_ASSERT_VALUES_EQUAL(ds, TInstant::Seconds(100));
        }

        const auto anotherSourceId = TestSourceId(2);
        storage.RegisterSourceId(anotherSourceId, 2, 20, TInstant::Seconds(200));
        {
            auto ds = storage.MinAvailableTimestamp(now);
            UNIT_ASSERT_VALUES_EQUAL(ds, TInstant::Seconds(100));
        }

        storage.RegisterSourceId(sourceId, 3, 30, TInstant::Seconds(300));
        {
            auto ds = storage.MinAvailableTimestamp(now);
            UNIT_ASSERT_VALUES_EQUAL(ds, TInstant::Seconds(200));
        }
    }

    Y_UNIT_TEST(SourceIdStorageTestClean) {
        TSourceIdStorage storage;
        for (ui64 i = 1; i <= 10000; ++i) {
            storage.RegisterSourceId(TestSourceId(i), i, i, TInstant::Seconds(10 * i));
        }

        NKikimrPQ::TPartitionConfig config;
        config.SetSourceIdLifetimeSeconds(TDuration::Hours(1).Seconds());

        // sources are dropped before startOffset = 20
        {
            auto request = MakeHolder<TEvKeyValue::TEvRequest>();
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(2), 20, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, true);
            UNIT_ASSERT_VALUES_EQUAL(request.Get()->Record.CmdDeleteRangeSize(), 2 * 19); // first 19 sources are dropped
        }

        // expired sources are dropped
        {
            auto request = MakeHolder<TEvKeyValue::TEvRequest>();
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(2), 10000, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, true);
            UNIT_ASSERT_VALUES_EQUAL(request.Get()->Record.CmdDeleteRangeSize(), 2 * 341); // another 341 (360 - 19) sources are dropped
        }

        // move to the past
        {
            auto request = MakeHolder<TEvKeyValue::TEvRequest>();
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(1), 10000, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, false); // nothing to drop (everything is dropped)
        }

        // move to the future
        {
            auto request = MakeHolder<TEvKeyValue::TEvRequest>();
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(3), 10000, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, true);
            UNIT_ASSERT_VALUES_EQUAL(request.Get()->Record.CmdDeleteRangeSize(), 2 * 360); // more 360 sources are dropped
        }
    }

    Y_UNIT_TEST(SourceIdStorageDeleteByMaxCount) {
        TSourceIdStorage storage;
        for (ui64 i = 1; i <= 10000; ++i) {
            storage.RegisterSourceId(TestSourceId(i), i, i, TInstant::Seconds(10 * i));
        }

        NKikimrPQ::TPartitionConfig config;

        config.SetSourceIdMaxCounts(10000);
        {
            auto request = MakeHolder<TEvKeyValue::TEvRequest>();
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(1), 10000, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, false);
        }

        config.SetSourceIdMaxCounts(9900); // decrease by 100
        {
            auto request = MakeHolder<TEvKeyValue::TEvRequest>();
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(1), 10000, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, true);
            UNIT_ASSERT_VALUES_EQUAL(request.Get()->Record.CmdDeleteRangeSize(), 2 * 100); // 100 sources are dropped
        }
        {
            auto it = storage.GetInMemorySourceIds().find(TestSourceId(100)); // 100th source is dropped
            UNIT_ASSERT_EQUAL(it, storage.GetInMemorySourceIds().end());
        }
        {
            auto it = storage.GetInMemorySourceIds().find(TestSourceId(101)); // 101th source is alive
            UNIT_ASSERT_UNEQUAL(it, storage.GetInMemorySourceIds().end());
        }
    }

    Y_UNIT_TEST(SourceIdStorageComplexDelete) {
        TSourceIdStorage storage;
        for (ui64 i = 1; i <= 10000 + 1; ++i) { // add 10000 + one extra sources
            storage.RegisterSourceId(TestSourceId(i), i, i , TInstant::Seconds(10 * i));
        }

        NKikimrPQ::TPartitionConfig config;

        config.SetSourceIdLifetimeSeconds(TDuration::Hours(1).Seconds());
        config.SetSourceIdMaxCounts(10000); // limit to 10000
        {
            auto request = MakeHolder<TEvKeyValue::TEvRequest>();
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(2), 10000, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, true);
            UNIT_ASSERT_VALUES_EQUAL(request.Get()->Record.CmdDeleteRangeSize(), 2 * 360); // first 360 sources are dropped
        }

        config.SetSourceIdLifetimeSeconds((TDuration::Hours(1) - TDuration::Minutes(1)).Seconds());
        config.SetSourceIdMaxCounts(10000 - 360);
        {
            auto request = MakeHolder<TEvKeyValue::TEvRequest>();
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(2), 10000, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, true);
            UNIT_ASSERT_VALUES_EQUAL(request.Get()->Record.CmdDeleteRangeSize(), 2 * 6); // another 6 sources are dropped by retention
        }

        config.SetSourceIdMaxCounts(10000 - 370);
        {
            auto request = MakeHolder<TEvKeyValue::TEvRequest>();
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(2), 10000, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, true);
            UNIT_ASSERT_VALUES_EQUAL(request.Get()->Record.CmdDeleteRangeSize(), 2 * 5); // more 5 sources are dropped
        }
    }

    Y_UNIT_TEST(SourceIdStorageDeleteAndOwnersMark) {
        TSourceIdStorage storage;
        THashMap<TString, TOwnerInfo> owners;
        for (ui64 i = 1; i <= 2; ++i) { // add two sources
            const auto sourceId = TestSourceId(i);
            const auto owner = TestOwner(sourceId);

            storage.RegisterSourceId(sourceId, i, i, TInstant::Hours(i));
            storage.RegisterSourceIdOwner(sourceId, owner);
            owners[owner];
        }

        auto request = MakeHolder<TEvKeyValue::TEvRequest>();
        NKikimrPQ::TPartitionConfig config;
        config.SetSourceIdMaxCounts(1); // limit to one

        const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(1), 10000, TPartitionId(TestPartition), config);
        UNIT_ASSERT_EQUAL(dropped, true);
        UNIT_ASSERT_VALUES_EQUAL(request.Get()->Record.CmdDeleteRangeSize(), 2); // first source is dropped by retention

        storage.MarkOwnersForDeletedSourceId(owners);
        {
            auto it = owners.find(TestOwner(TestSourceId(1)));
            UNIT_ASSERT_UNEQUAL(it, owners.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second.SourceIdDeleted, true);
        }
        {
            auto it = owners.find(TestOwner(TestSourceId(2)));
            UNIT_ASSERT_UNEQUAL(it, owners.end());
            UNIT_ASSERT_VALUES_EQUAL(it->second.SourceIdDeleted, false);
        }
    }

    inline static TSourceIdInfo MakeExplicitSourceIdInfo(ui64 offset, const TMaybe<THeartbeat>& heartbeat = Nothing()) {
        auto info = TSourceIdInfo(0, offset, TInstant::Now());

        info.Explicit = true;
        if (heartbeat) {
            info.LastHeartbeat = heartbeat;
        }

        return info;
    }

    inline static THeartbeat MakeHeartbeat(ui64 step) {
        return THeartbeat{
            .Version = TRowVersion(step, 0),
            .Data = "",
        };
    }

    Y_UNIT_TEST(HeartbeatEmitter) {
        TSourceIdStorage storage;
        ui64 offset = 0;

        // initial info w/o heartbeats
        for (ui64 i = 1; i <= 2; ++i) {
            storage.RegisterSourceId(TestSourceId(i), MakeExplicitSourceIdInfo(++offset));
        }
        {
            THeartbeatEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeHeartbeat(1));
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeHeartbeat(2));
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(2), MakeHeartbeat(1));
            {
                const auto heartbeat = emitter.CanEmit();
                UNIT_ASSERT(heartbeat.Defined());
                UNIT_ASSERT_VALUES_EQUAL(heartbeat->Version, MakeHeartbeat(1).Version);
            }

            emitter.Process(TestSourceId(2), MakeHeartbeat(3));
            {
                const auto heartbeat = emitter.CanEmit();
                UNIT_ASSERT(heartbeat.Defined());
                UNIT_ASSERT_VALUES_EQUAL(heartbeat->Version, MakeHeartbeat(2).Version);
            }
        }

        // one heartbeat
        storage.RegisterSourceId(TestSourceId(1), MakeExplicitSourceIdInfo(+offset, MakeHeartbeat(4)));
        {
            THeartbeatEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(2), MakeHeartbeat(3));
            {
                const auto heartbeat = emitter.CanEmit();
                UNIT_ASSERT(heartbeat.Defined());
                UNIT_ASSERT_VALUES_EQUAL(heartbeat->Version, MakeHeartbeat(3).Version);
            }
        }
        {
            THeartbeatEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(2), MakeHeartbeat(5));
            {
                const auto heartbeat = emitter.CanEmit();
                UNIT_ASSERT(heartbeat.Defined());
                UNIT_ASSERT_VALUES_EQUAL(heartbeat->Version, MakeHeartbeat(4).Version);
            }
        }

        // two different heartbeats
        storage.RegisterSourceId(TestSourceId(2), MakeExplicitSourceIdInfo(++offset, MakeHeartbeat(5)));
        {
            THeartbeatEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(2), MakeHeartbeat(6));
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeHeartbeat(5));
            {
                const auto heartbeat = emitter.CanEmit();
                UNIT_ASSERT(heartbeat.Defined());
                UNIT_ASSERT_VALUES_EQUAL(heartbeat->Version, MakeHeartbeat(5).Version);
            }
        }
        {
            THeartbeatEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(2), MakeHeartbeat(6));
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeHeartbeat(7));
            {
                const auto heartbeat = emitter.CanEmit();
                UNIT_ASSERT(heartbeat.Defined());
                UNIT_ASSERT_VALUES_EQUAL(heartbeat->Version, MakeHeartbeat(6).Version);
            }
        }

        // two same heartbeats
        storage.RegisterSourceId(TestSourceId(1), MakeExplicitSourceIdInfo(++offset, MakeHeartbeat(5)));
        {
            THeartbeatEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeHeartbeat(6));
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(2), MakeHeartbeat(6));
            {
                const auto heartbeat = emitter.CanEmit();
                UNIT_ASSERT(heartbeat.Defined());
                UNIT_ASSERT_VALUES_EQUAL(heartbeat->Version, MakeHeartbeat(6).Version);
            }
        }

        // can't roll back
        {
            THeartbeatEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeHeartbeat(4));
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(2), MakeHeartbeat(4));
            UNIT_ASSERT(!emitter.CanEmit().Defined());
        }

        // gaps
        TSourceIdStorage storage2;
        storage2.RegisterSourceId(TestSourceId(1), MakeExplicitSourceIdInfo(++offset, MakeHeartbeat(1)));
        storage2.RegisterSourceId(TestSourceId(2), MakeExplicitSourceIdInfo(++offset, MakeHeartbeat(3)));
        {
            THeartbeatEmitter emitter(storage2);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeHeartbeat(2));
            emitter.Process(TestSourceId(2), MakeHeartbeat(4));
            {
                const auto heartbeat = emitter.CanEmit();
                UNIT_ASSERT(heartbeat.Defined());
                UNIT_ASSERT_VALUES_EQUAL(heartbeat->Version, MakeHeartbeat(2).Version);
            }
        }

        // full update
        TSourceIdStorage storage3;
        storage3.RegisterSourceId(TestSourceId(1), MakeExplicitSourceIdInfo(++offset, MakeHeartbeat(1)));
        storage3.RegisterSourceId(TestSourceId(2), MakeExplicitSourceIdInfo(++offset, MakeHeartbeat(2)));
        {
            THeartbeatEmitter emitter(storage3);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeHeartbeat(3));
            emitter.Process(TestSourceId(2), MakeHeartbeat(4));
            {
                const auto heartbeat = emitter.CanEmit();
                UNIT_ASSERT(heartbeat.Defined());
                UNIT_ASSERT_VALUES_EQUAL(heartbeat->Version, MakeHeartbeat(3).Version);
            }
        }
    }

    Y_UNIT_TEST(SourceIdMinSeqNo) {
        TSourceIdStorage storage;

        const auto sourceId = TestSourceId(1);
        const auto sourceIdInfo = TSourceIdInfo(2, 10, TInstant::Seconds(100));
        const auto anotherSourceId = TestSourceId(2);
        const auto anotherSourceIdInfo = TSourceIdInfo(0, 20, TInstant::Seconds(200));

        storage.RegisterSourceId(sourceId, sourceIdInfo);
        storage.RegisterSourceId(anotherSourceId, anotherSourceIdInfo);
        {
            auto it = storage.GetInMemorySourceIds().find(anotherSourceId);
            UNIT_ASSERT_VALUES_EQUAL(it->second.MinSeqNo, 0);
        }

        storage.RegisterSourceId(sourceId, sourceIdInfo.Updated(3, 11, TInstant::Seconds(100)));
        {
            auto it = storage.GetInMemorySourceIds().find(sourceId);
            UNIT_ASSERT_VALUES_EQUAL(it->second.MinSeqNo, 2);
        }
        storage.RegisterSourceId(sourceId, sourceIdInfo.Updated(1, 12, TInstant::Seconds(100)));
        {
            auto it = storage.GetInMemorySourceIds().find(sourceId);
            UNIT_ASSERT_VALUES_EQUAL(it->second.MinSeqNo, 2);
        }
        storage.RegisterSourceId(anotherSourceId, anotherSourceIdInfo.Updated(3, 12, TInstant::Seconds(100)));
        {
            auto it = storage.GetInMemorySourceIds().find(anotherSourceId);
            UNIT_ASSERT_VALUES_EQUAL(it->second.MinSeqNo, 3);
        }
    }

    Y_UNIT_TEST(ExpensiveCleanup) {
        TSourceIdStorage storage;
        ui64 offset = 0;

        // initial info w/o heartbeats
        for (ui32 i = 1; i <= 100000; ++i) {
            storage.RegisterSourceId(TestSourceId(i), MakeExplicitSourceIdInfo(++offset));
        }

        NKikimrPQ::TPartitionConfig config;
        config.SetSourceIdLifetimeSeconds(TDuration::Hours(1).Seconds());

        auto request = MakeHolder<TEvKeyValue::TEvRequest>();
        for (ui32 i = 0; i < 1000; ++i) {
            Cerr << "Iteration " << i << "\n";
            const auto dropped = storage.DropOldSourceIds(request.Get(), TInstant::Hours(2), 1'000'000, TPartitionId(TestPartition), config);
            UNIT_ASSERT_EQUAL(dropped, false);
        }

    }

    inline static TSchemaChangeInfo MakeSchemaChange(ui64 step, const TString& data = "schema") {
        return TSchemaChangeInfo{
            .Version = TRowVersion(step, 0),
            .Data = data,
        };
    }

    inline static TSourceIdInfo MakeExplicitSourceIdInfoWithSchemaChange(ui64 offset, const TSchemaChangeInfo& schemaChange) {
        auto info = TSourceIdInfo(0, offset, TInstant::Now());
        info.Explicit = true;
        info.LastSchemaChange = schemaChange;
        return info;
    }

    Y_UNIT_TEST(SchemaChangeEmitter) {
        TSourceIdStorage storage;
        ui64 offset = 0;

        for (ui64 i = 1; i <= 2; ++i) {
            storage.RegisterSourceId(TestSourceId(i), MakeExplicitSourceIdInfo(++offset));
        }
        {
            TSchemaChangeEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeSchemaChange(1, "v1"));
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(2), MakeSchemaChange(1, "v1"));
            {
                const auto schemaChange = emitter.CanEmit();
                UNIT_ASSERT(schemaChange.Defined());
                UNIT_ASSERT_VALUES_EQUAL(schemaChange->Version, MakeSchemaChange(1).Version);
                UNIT_ASSERT_VALUES_EQUAL(schemaChange->Data, "v1");
            }
        }

        storage.RegisterSourceId(TestSourceId(1), MakeExplicitSourceIdInfoWithSchemaChange(++offset, MakeSchemaChange(1, "v1")));
        {
            TSchemaChangeEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());
            UNIT_ASSERT_VALUES_EQUAL(storage.GetCommittedSchemaChangeVersion(), TRowVersion::Min());

            emitter.Process(TestSourceId(2), MakeSchemaChange(1, "v1"));
            {
                const auto schemaChange = emitter.CanEmit();
                UNIT_ASSERT(schemaChange.Defined());
                UNIT_ASSERT_VALUES_EQUAL(schemaChange->Version, MakeSchemaChange(1).Version);
            }
        }

        storage.RegisterSourceId(TestSourceId(2), MakeExplicitSourceIdInfoWithSchemaChange(++offset, MakeSchemaChange(1, "v1")));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetCommittedSchemaChangeVersion(), MakeSchemaChange(1).Version);
        {
            TSchemaChangeEmitter emitter(storage);
            UNIT_ASSERT(!emitter.CanEmit().Defined());

            emitter.Process(TestSourceId(1), MakeSchemaChange(1, "v1"));
            emitter.Process(TestSourceId(2), MakeSchemaChange(1, "v1"));
            UNIT_ASSERT(!emitter.CanEmit().Defined());
        }

        storage.RegisterSourceId(TestSourceId(1), MakeExplicitSourceIdInfoWithSchemaChange(++offset, MakeSchemaChange(3, "v3")));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetCommittedSchemaChangeVersion(), MakeSchemaChange(1).Version);
        storage.RegisterSourceId(TestSourceId(2), MakeExplicitSourceIdInfoWithSchemaChange(++offset, MakeSchemaChange(2, "v2")));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetCommittedSchemaChangeVersion(), MakeSchemaChange(2).Version);

        {
            TSchemaChangeEmitter emitter(storage);
            emitter.Process(TestSourceId(1), MakeSchemaChange(4, "v4"));
            UNIT_ASSERT(!emitter.CanEmit().Defined());
            emitter.Process(TestSourceId(2), MakeSchemaChange(4, "v4"));
            {
                const auto schemaChange = emitter.CanEmit();
                UNIT_ASSERT(schemaChange.Defined());
                UNIT_ASSERT_VALUES_EQUAL(schemaChange->Version, MakeSchemaChange(4).Version);
                UNIT_ASSERT_VALUES_EQUAL(schemaChange->Data, "v4");
            }
        }
    }

    Y_UNIT_TEST(SchemaChangeEmitterWithNewSourceInBatch) {
        TSourceIdStorage storage;
        ui64 offset = 0;

        storage.RegisterSourceId(TestSourceId(1), MakeExplicitSourceIdInfoWithSchemaChange(++offset, MakeSchemaChange(1, "v1")));
        storage.RegisterSourceId(TestSourceId(2), MakeExplicitSourceIdInfoWithSchemaChange(++offset, MakeSchemaChange(1, "v1")));
        storage.RegisterSourceId(TestSourceId(3), MakeExplicitSourceIdInfo(++offset));
        {
            TSchemaChangeEmitter emitter(storage);
            emitter.Process(TestSourceId(3), MakeSchemaChange(1, "v1"));
            const auto schemaChange = emitter.CanEmit();
            UNIT_ASSERT(schemaChange.Defined());
            UNIT_ASSERT_VALUES_EQUAL(schemaChange->Version, MakeSchemaChange(1).Version);
        }
        {
            TSchemaChangeEmitter emitter(storage);
            emitter.Process(TestSourceId(1), MakeSchemaChange(2, "v2"));
            emitter.Process(TestSourceId(3), MakeSchemaChange(2, "v2"));
            const auto schemaChange = emitter.CanEmit();
            UNIT_ASSERT(schemaChange.Defined());
            UNIT_ASSERT_VALUES_EQUAL(schemaChange->Version, MakeSchemaChange(1).Version);
        }
        {
            TSchemaChangeEmitter emitter(storage);
            emitter.Process(TestSourceId(1), MakeSchemaChange(2, "v2"));
            emitter.Process(TestSourceId(2), MakeSchemaChange(2, "v2"));
            emitter.Process(TestSourceId(3), MakeSchemaChange(2, "v2"));
            const auto schemaChange = emitter.CanEmit();
            UNIT_ASSERT(schemaChange.Defined());
            UNIT_ASSERT_VALUES_EQUAL(schemaChange->Version, MakeSchemaChange(2).Version);
            UNIT_ASSERT_VALUES_EQUAL(schemaChange->Data, "v2");
        }

        storage.RegisterSourceId(TestSourceId(2), MakeExplicitSourceIdInfoWithSchemaChange(++offset, MakeSchemaChange(2, "v2")));
        {
            TSchemaChangeEmitter emitter(storage);
            emitter.Process(TestSourceId(1), MakeSchemaChange(3, "v3"));
            emitter.Process(TestSourceId(3), MakeSchemaChange(3, "v3"));
            const auto schemaChange = emitter.CanEmit();
            UNIT_ASSERT(schemaChange.Defined());
            UNIT_ASSERT_VALUES_EQUAL(schemaChange->Version, MakeSchemaChange(2).Version);
            UNIT_ASSERT_VALUES_EQUAL(schemaChange->Data, "v2");
        }
    }

    Y_UNIT_TEST(SchemaChangeProtoRoundtrip) {
        const auto sourceId = TestSourceId();
        auto sourceIdInfo = MakeExplicitSourceIdInfoWithSchemaChange(10, MakeSchemaChange(7, "payload"));

        TKeyPrefix ikey(TKeyPrefix::TypeInfo, TPartitionId(TestPartition), TKeyPrefix::MarkProtoSourceId);
        TBuffer idata;
        TSourceIdWriter::FillKeyAndData(ESourceIdFormat::Proto, sourceId, sourceIdInfo, ikey, idata);

        TString key;
        ikey.AsString(key);
        TString data;
        idata.AsString(data);

        TSourceIdStorage storage;
        storage.LoadSourceIdInfo(key, data, TInstant());

        auto it = storage.GetInMemorySourceIds().find(sourceId);
        UNIT_ASSERT_UNEQUAL(it, storage.GetInMemorySourceIds().end());
        UNIT_ASSERT(it->second.LastSchemaChange.Defined());
        UNIT_ASSERT_VALUES_EQUAL(it->second.LastSchemaChange->Version, TRowVersion(7, 0));
        UNIT_ASSERT_VALUES_EQUAL(it->second.LastSchemaChange->Data, "payload");
    }

    Y_UNIT_TEST(SchemaChangeDeferredAckInvariants) {
        // Release eligibility mirrors AnswerCurrentWrites deferred-ACK gating.
        const auto v1 = MakeSchemaChange(1).Version;
        const auto v2 = MakeSchemaChange(2).Version;
        UNIT_ASSERT(!IsSchemaChangeVersionReleased(v2, TRowVersion::Min(), v1));
        UNIT_ASSERT(IsSchemaChangeVersionReleased(v1, TRowVersion::Min(), v1));
        UNIT_ASSERT(IsSchemaChangeVersionReleased(v1, v2, TRowVersion::Min())); // LastEmitted wins
        UNIT_ASSERT(IsSchemaChangeVersionReleased(v2, v2, v1));

        // Prefer newer persisted LastSchemaChange when ACK-registering a deferred write.
        const auto kept = SelectSchemaChangeForAck(MakeSchemaChange(1, "old"), MakeSchemaChange(3, "new"));
        UNIT_ASSERT_VALUES_EQUAL(kept.Version, MakeSchemaChange(3).Version);
        UNIT_ASSERT_VALUES_EQUAL(kept.Data, "new");
        const auto proposed = SelectSchemaChangeForAck(MakeSchemaChange(4, "newer"), MakeSchemaChange(3, "old"));
        UNIT_ASSERT_VALUES_EQUAL(proposed.Version, MakeSchemaChange(4).Version);
        UNIT_ASSERT_VALUES_EQUAL(proposed.Data, "newer");

        // SeqNo bump on ACK must not move GetCommittedSchemaChangeVersion (same SC version).
        TSourceIdStorage storage;
        storage.RegisterSourceId(TestSourceId(1), MakeExplicitSourceIdInfoWithSchemaChange(10, MakeSchemaChange(5, "v5")));
        storage.RegisterSourceId(TestSourceId(2), MakeExplicitSourceIdInfoWithSchemaChange(20, MakeSchemaChange(5, "v5")));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetCommittedSchemaChangeVersion(), MakeSchemaChange(5).Version);

        auto it = storage.GetInMemorySourceIds().find(TestSourceId(1));
        UNIT_ASSERT_UNEQUAL(it, storage.GetInMemorySourceIds().end());
        storage.RegisterSourceId(TestSourceId(1), it->second.Updated(
            /*seqNo=*/42, /*offset=*/10, TInstant::Now(), MakeSchemaChange(5, "v5")));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetCommittedSchemaChangeVersion(), MakeSchemaChange(5).Version);
        it = storage.GetInMemorySourceIds().find(TestSourceId(1));
        UNIT_ASSERT_VALUES_EQUAL(it->second.SeqNo, 42);
        UNIT_ASSERT_VALUES_EQUAL(it->second.Offset, 10);
    }

    Y_UNIT_TEST(SourceIdStorageMemoryUsage) {
        TSourceIdStorage storage;
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), 0);

        const TString shortId = TestSourceId(1);
        const TString longId = shortId + TString(1000, 'x');

        storage.RegisterSourceId(shortId, 1, 10, TInstant::Seconds(100));
        const ui64 oneShort = storage.GetMemoryUsage();
        UNIT_ASSERT_GT(oneShort, shortId.size() + sizeof(TSourceIdInfo));

        // An update of the known source id does not change the usage
        storage.RegisterSourceId(shortId, 2, 11, TInstant::Seconds(200));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), oneShort);

        storage.RegisterSourceId(longId, 1, 12, TInstant::Seconds(300));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), 2 * oneShort + 1000);

        // The oldest source id is dropped by the count limit
        auto request = MakeHolder<TEvKeyValue::TEvRequest>();
        NKikimrPQ::TPartitionConfig config;
        config.SetSourceIdLifetimeSeconds(TDuration::Hours(1).Seconds());
        config.SetSourceIdMaxCounts(1);
        UNIT_ASSERT(storage.DropOldSourceIds(request.Get(), TInstant::Seconds(300), 100, TPartitionId(TestPartition), config));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), oneShort + 1000);

        storage.DeregisterSourceId(longId);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), 0);

        // All indexes are released together with the extracted source ids
        storage.RegisterSourceId(shortId, 3, 20, TInstant::Seconds(400));
        storage.RegisterSourceIdOwner(shortId, "owner");
        UNIT_ASSERT_VALUES_EQUAL(storage.ExtractInMemorySourceIds().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(storage.MinAvailableTimestamp(TInstant::Seconds(500)), TInstant::Seconds(500));
    }

    Y_UNIT_TEST(SourceIdStorageReusesStoredString) {
        const TString stored = TestSourceId(1) + TString(100, 'x');
        auto makeCopy = [&] {
            return TString(stored.data(), stored.size()); // an equal string with its own buffer
        };

        TSourceIdStorage storage;
        storage.RegisterSourceId(stored, 1, 10, TInstant::Seconds(100));
        const ui64 usage = storage.GetMemoryUsage();

        const TString updated = makeCopy();
        UNIT_ASSERT_UNEQUAL(updated.data(), stored.data());
        storage.RegisterSourceId(updated, 2, 11, TInstant::Seconds(200));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), usage);
        UNIT_ASSERT(updated.IsDetached()); // the storage does not hold the new buffer

        const TString ownerSourceId = makeCopy();
        storage.RegisterSourceIdOwner(ownerSourceId, "owner");
        UNIT_ASSERT(ownerSourceId.IsDetached());
    }

    Y_UNIT_TEST(SourceIdStorageMemoryUsageOfOwners) {
        TSourceIdStorage storage;
        const TString sourceId = TestSourceId(1);
        storage.RegisterSourceId(sourceId, 1, 10, TInstant::Seconds(100));
        const ui64 withoutOwner = storage.GetMemoryUsage();

        storage.RegisterSourceIdOwner(sourceId, "default"); // it is not stored
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), withoutOwner);

        storage.RegisterSourceIdOwner(sourceId, TString(100, 'o'));
        const ui64 withOwner = storage.GetMemoryUsage();
        UNIT_ASSERT_GT(withOwner, withoutOwner + 100);

        storage.RegisterSourceIdOwner(sourceId, TString(100, 'o'));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), withOwner);
        storage.RegisterSourceIdOwner(sourceId, TString(30, 'p'));
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), withOwner - 70);

        storage.DeregisterSourceId(sourceId);
        UNIT_ASSERT_VALUES_EQUAL(storage.GetMemoryUsage(), 0);
    }

} // TSourceIdTests

} // namespace NKikimr::NPQ
