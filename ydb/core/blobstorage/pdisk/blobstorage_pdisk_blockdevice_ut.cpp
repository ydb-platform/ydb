#include "defs.h"

#include "blobstorage_pdisk.h"
#include "blobstorage_pdisk_blockdevice.h"
#include <ydb/library/pdisk_io/buffers.h>
#include "blobstorage_pdisk_actorsystem_creator.h"
#include "blobstorage_pdisk_mon.h"
#include "blobstorage_pdisk_ut_defs.h"
#include "blobstorage_pdisk_ut_helpers.h"

#include <ydb/core/control/lib/immediate_control_board_wrapper.h>
#include <ydb/core/util/random.h>

#include <library/cpp/deprecated/atomic/atomic.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/folder/dirut.h>
#include <util/folder/tempdir.h>
#include <util/string/printf.h>
#include <util/system/condvar.h>
#include <util/system/file.h>
#include <util/system/sanitizers.h>

namespace NKikimr {

using namespace NPDisk;

class TWriter : public NPDisk::TCompletionAction {
    NPDisk::IBlockDevice &Device;
    NPDisk::TBuffer *Buffer;
    const i32 GenerationsToSpawn;
    TAtomic *Counter;
public:
    TWriter(NPDisk::IBlockDevice &device, NPDisk::TBuffer *data, const i32 generationsToSpawn, TAtomic *counter)
        : Device(device)
        , Buffer(data)
        , GenerationsToSpawn(generationsToSpawn)
        , Counter(counter)
    {}

    void Exec(TActorSystem *actorSystem) override {
        Y_UNUSED(actorSystem);
        AtomicIncrement(*Counter);
        if (GenerationsToSpawn > 0) {
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(Buffer->Data(), Buffer->Size());
            Device.PwriteAsync(Buffer->Data(), Buffer->Size(), 0, new TWriter(Device, Buffer, GenerationsToSpawn - 1, Counter),
                    NPDisk::TReqId(NPDisk::TReqId::Test1, 0), {});
            Device.PwriteAsync(Buffer->Data(), Buffer->Size(), 0, new TWriter(Device, Buffer, GenerationsToSpawn - 1, Counter),
                    NPDisk::TReqId(NPDisk::TReqId::Test2, 0), {});
        }
        delete this;
    }

    void Release(TActorSystem *actorSystem) override {
        Y_UNUSED(actorSystem);
        delete this;
    }
};

class TFlusher : public NPDisk::TCompletionAction {
    NPDisk::IBlockDevice &Device;
    const i32 GenerationsToSpawn;
    TAtomic *Counter;
public:
    TFlusher(NPDisk::IBlockDevice &device, const i32 generationsToSpawn, TAtomic *counter)
        : Device(device)
        , GenerationsToSpawn(generationsToSpawn)
        , Counter(counter)
    {}

    void Exec(TActorSystem *actorSystem) override {
        Y_UNUSED(actorSystem);
        AtomicIncrement(*Counter);
        if (GenerationsToSpawn > 0) {
            Device.FlushAsync(new TFlusher(Device, GenerationsToSpawn - 1, Counter), NPDisk::TReqId(NPDisk::TReqId::Test0, 0));
            Device.FlushAsync(new TFlusher(Device, GenerationsToSpawn - 1, Counter), NPDisk::TReqId(NPDisk::TReqId::Test0, 0));
        }
        delete this;
    }

    void Release(TActorSystem *actorSystem) override {
        Y_UNUSED(actorSystem);
        delete this;
    }
};

class TRabbit : public NPDisk::TCompletionAction {
    NPDisk::IBlockDevice &Device;
    NPDisk::TBuffer *Buffer;
    const i32 GenerationsToSpawn;
    TAtomic *Counter;
public:
    TRabbit(NPDisk::IBlockDevice &device, NPDisk::TBuffer *data, const i32 generationsToSpawn, TAtomic *counter)
        : Device(device)
        , Buffer(data)
        , GenerationsToSpawn(generationsToSpawn)
        , Counter(counter)
    {}

    void Exec(TActorSystem *actorSystem) override {
        Y_UNUSED(actorSystem);
        AtomicIncrement(*Counter);
        if (GenerationsToSpawn > 0) {
            REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(Buffer->Data(), Buffer->Size());
            Device.PwriteAsync(Buffer->Data(), Buffer->Size(), 0, new TRabbit(Device, Buffer, GenerationsToSpawn - 1, Counter),
                    NPDisk::TReqId(NPDisk::TReqId::Test0, 0), {});
            Device.FlushAsync(new TRabbit(Device, Buffer, GenerationsToSpawn - 1, Counter), NPDisk::TReqId(NPDisk::TReqId::Test1, 0));
            Device.PreadAsync(Buffer->Data(), Buffer->Size(), 0, new TRabbit(Device, Buffer, GenerationsToSpawn - 1, Counter),
                    NPDisk::TReqId(NPDisk::TReqId::Test3, 0), {});
        }
        delete this;
    }

    void Release(TActorSystem *actorSystem) override {
        Y_UNUSED(actorSystem);
        delete this;
    }
};

class TCompletionWorkerWithCounter : public NPDisk::TCompletionAction {
public:
    TCompletionWorkerWithCounter(TAtomic& counter, TDuration workTime = TDuration::Zero())
        : Counter(counter)
        , WorkTime(workTime)
    {}

    void Exec(TActorSystem *) override {
        Sleep(WorkTime);
        AtomicIncrement(Counter);
        delete this;
    }

    void Release(TActorSystem *) override {
        AtomicIncrement(Counter);
        delete this;
    }

private:
    TAtomic& Counter;
    TDuration WorkTime;
};

void WaitForValue(TAtomic *counter, TDuration maxDuration, TAtomicBase expectedValue) {
    TInstant finishTime = TInstant::Now() + maxDuration;
    while (TInstant::Now() < finishTime) {
        for (int i = 0; i < 100; ++i) {
            Sleep(TDuration::MilliSeconds(50));
            TAtomicBase resultingCounter = AtomicGet(*counter);
            if (resultingCounter >= expectedValue) {
                return;
            }
        }
    }
    UNIT_FAIL("deadline exceeded");
}

void RunWriteTestWithSectorMap(NSectorMap::EDiskMode diskMode, ui64 diskSize, ui32 bufferSize) {
    const TIntrusivePtr<::NMonitoring::TDynamicCounters> counters = new ::NMonitoring::TDynamicCounters;
    THolder<TPDiskMon> mon(new TPDiskMon(counters, 0, nullptr));

    TActorSystemCreator creator;
    TIntrusivePtr<TSectorMap> sectorMap;
    TTempDir tempDir;
    TString path;
    if (diskMode == NSectorMap::EDiskMode::DM_COUNT) {
        path = CreateFile(tempDir().c_str(), diskSize);
    } else {
        /* path can be empty when sector map is used */
        sectorMap = new TSectorMap(diskSize, diskMode);
    }
    THolder<IBlockDevice> device(CreateRealBlockDeviceWithDefaults(path, *mon, TDeviceMode::None, sectorMap, creator.GetActorSystem()));

    TAlignedData writeData(bufferSize);
    TAlignedData readData(bufferSize);
    TSimpleTimer t;

    SafeEntropyPoolRead(writeData.Get(), writeData.Size());
    Ctest << bufferSize / t.Get().SecondsFloat() / 1e9 << " GB/s" << Endl;

    for (ui64 offset : {ui64(0), NSectorMap::SECTOR_SIZE, 7 * NSectorMap::SECTOR_SIZE, diskSize - bufferSize}) {
        device->PwriteSync(writeData.Get(), writeData.Size(), offset, NPDisk::TReqId(NPDisk::TReqId::Test1, 0), nullptr);
        NSan::Poison(readData.Get(), readData.Size());
        device->PreadSync(readData.Get(), readData.Size(), offset, NPDisk::TReqId(NPDisk::TReqId::Test1, 0), nullptr);
        UNIT_ASSERT(writeData == readData);
    }

    device.Destroy();
}

Y_UNIT_TEST_SUITE(TBlockDeviceTest) {

    // UseSubmitGetThread serializes Submit and GetEvents on the same thread.
    struct TTestIoFactory : TIoContextFactoryOSS {
        struct TContext : IAsyncIoContext {
            std::unique_ptr<IAsyncIoContext> Inner;
            const TTestIoFactory& Factory;
            ui32 Submitted = 0;

            TContext(std::unique_ptr<IAsyncIoContext> inner, const TTestIoFactory& factory)
                : Inner(std::move(inner))
                , Factory(factory)
            {}

            EIoResult Submit(IAsyncIoOperation* op, ICallback* callback) override {
                const auto result = Inner->Submit(op, callback);
                if (result == EIoResult::Ok) {
                    ++Submitted;
                }
                return result;
            }

            i64 GetEvents(ui64 min, ui64 max, TAsyncIoOperationResult* events, TDuration timeout) override {
                if (Factory.DelayFirstWrite && Submitted == 1 && TInstant::Now() < Factory.Deadline) {
                    return 0;
                }
                if (!Factory.DelayFirstWrite && Submitted && !Factory.ErrorInjected) {
                    Factory.ErrorInjected = true;
                    return -static_cast<i64>(EIoResult::IOError);
                }
                return Inner->GetEvents(min, max, events, timeout);
            }

            IAsyncIoOperation* CreateAsyncIoOperation(void* cookie, TReqId id, NWilson::TTraceId* trace) override {
                return Inner->CreateAsyncIoOperation(cookie, id, trace);
            }
            void DestroyAsyncIoOperation(IAsyncIoOperation* op) override { Inner->DestroyAsyncIoOperation(op); }
            void PreparePRead(IAsyncIoOperation* op, void* data, size_t size, size_t offset) override {
                Inner->PreparePRead(op, data, size, offset);
            }
            void PreparePWrite(IAsyncIoOperation* op, const void* data, size_t size, size_t offset) override {
                Inner->PreparePWrite(op, data, size, offset);
            }
            void PreparePTrim(IAsyncIoOperation* op, ui64 size, ui64 offset) override { Inner->PreparePTrim(op, size, offset); }
            bool DoTrim(IAsyncIoOperation* op) override { return Inner->DoTrim(op); }
            EIoResult Setup(ui64 max, bool lock) override { return Inner->Setup(max, lock); }
            EIoResult Destroy() override { return Inner->Destroy(); }
            void InitializeMonitoring(TPDiskMon& mon) override { Inner->InitializeMonitoring(mon); }
            void SetActorSystem(TActorSystem* sys) override { Inner->SetActorSystem(sys); }
            int GetLastErrno() override { return Inner->GetLastErrno(); }
            TString GetPDiskInfo() override { return Inner->GetPDiskInfo(); }
            TFileHandle* GetFileHandle() override { return Inner->GetFileHandle(); }
            void OnAsyncIoOperationCompletion(IAsyncIoOperation* op) override { Inner->OnAsyncIoOperationCompletion(op); }
        };

        bool DelayFirstWrite = false;
        const TInstant Deadline = TInstant::Now() + TDuration::Seconds(10);
        mutable bool ErrorInjected = false;

        std::unique_ptr<IAsyncIoContext> CreateAsyncIoContext(const TString& path, ui32 id,
                TDeviceMode::TFlags flags, TIntrusivePtr<TSectorMap> map) const override {
            return std::make_unique<TContext>(TIoContextFactoryOSS::CreateAsyncIoContext(path, id, flags, map), *this);
        }
    };

    Y_UNIT_TEST(GetEventsErrorDoesNotPreventShutdown) {
        TPDiskMon mon(new ::NMonitoring::TDynamicCounters, 0, nullptr);
        TTestIoFactory factory;
        TActorSystemCreator creator;
        creator.GetActorSystem()->AppData<TAppData>()->IoContextFactory = &factory;
        TIntrusivePtr<TSectorMap> map = new TSectorMap(4_MB, NSectorMap::DM_NONE);
        TAlignedData data(4096);
        memset(data.Get(), 0, data.Size());
        TAtomic completed = 0;
        THolder<IBlockDevice> device(CreateRealBlockDeviceWithDefaults("", mon, TDeviceMode::UseSubmitGetThread,
                map, creator.GetActorSystem()));
        device->PwriteAsync(data.Get(), data.Size(), 0, new TCompletionWorkerWithCounter(completed), {}, nullptr);
        WaitForValue(&completed, TDuration::Seconds(10), 1);
        device.Destroy();
        UNIT_ASSERT(factory.ErrorInjected);
        UNIT_ASSERT_VALUES_EQUAL(AtomicGet(completed), 1);
    }

    void CheckDelayedFlushes(bool useBytes, ui32 inFlight, ui32 flushCount) {
        TPDiskMon mon(new ::NMonitoring::TDynamicCounters, 0, nullptr);
        TTestIoFactory factory;
        factory.DelayFirstWrite = true;
        TActorSystemCreator creator;
        creator.GetActorSystem()->AppData<TAppData>()->IoContextFactory = &factory;
        TIntrusivePtr<TSectorMap> map = new TSectorMap(4_MB, NSectorMap::DM_NONE);
        TAlignedData data(4096);
        memset(data.Get(), 0, data.Size());
        TAtomic writes = 0;
        struct TRecordFlush : TCompletionAction {
            TVector<ui64>& Order;
            explicit TRecordFlush(TVector<ui64>& order)
                : Order(order)
            {}

            void Exec(TActorSystem*) override {
                Order.push_back(OperationIdx);
                delete this;
            }

            void Release(TActorSystem*) override {
                delete this;
            }
        };
        TVector<ui64> flushes;
        THolder<IBlockDevice> device(CreateRealBlockDevice("", mon, 0, 0, inFlight, TDeviceMode::UseSubmitGetThread,
                8, 0, map, 512_KB, nullptr, false, useBytes));
        device->Initialize(std::make_shared<TPDiskCtx>(creator.GetActorSystem()));

        // Zero-length flushes complete inline on the submit/get thread. Hold the first write's
        // completion until the second write reaches the backend, parking every intervening flush.
        auto* write = new TCompletionWorkerWithCounter(writes);
        write->FlushAction = new TRecordFlush(flushes);
        device->PwriteAsync(data.Get(), data.Size(), 0, write, {}, nullptr);
        for (ui32 i = 0; i < flushCount; ++i) {
            device->FlushAsync(new TRecordFlush(flushes), {});
        }
        device->PwriteSync(data.Get(), data.Size(), data.Size(), {}, nullptr);
        UNIT_ASSERT(TInstant::Now() < factory.Deadline);
        UNIT_ASSERT_VALUES_EQUAL(AtomicGet(writes), 1);
        device.Destroy();
        UNIT_ASSERT_VALUES_EQUAL(mon.DeviceInFlightReads->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(flushes.size(), flushCount + 1);
        for (ui32 i = 0; i <= flushCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(flushes[i], i + 1);
        }
    }

    Y_UNIT_TEST(DelayedFlushesDefaultWindow) {
        CheckDelayedFlushes(false, 128, 126);
    }

    Y_UNIT_TEST(DelayedFlushesLargeWindow) {
        CheckDelayedFlushes(false, 512, 300);
    }

    Y_UNIT_TEST(DelayedFlushesBytesFlightControl) {
        CheckDelayedFlushes(true, 128, 600);
    }

    Y_UNIT_TEST(InvalidDeviceFlags) {
        TPDiskMon mon(new ::NMonitoring::TDynamicCounters, 0, nullptr);
        TActorSystemCreator creator;
        auto create = [&](TDeviceMode::TFlags flags) {
            return THolder<IBlockDevice>(CreateRealBlockDeviceWithDefaults("", mon, flags, nullptr, creator.GetActorSystem()));
        };
        UNIT_ASSERT_EXCEPTION_CONTAINS(create(TDeviceMode::UseShmem), yexception,
                "Error in device flags: PDisk on shared memory is not supported now");
        UNIT_ASSERT_EXCEPTION_CONTAINS(create(TDeviceMode::UseSpdk | TDeviceMode::UseShmem), yexception,
                "Error in device flags: Spdk cannot be used on top of shmem device");
    }

    Y_UNIT_TEST(RejectedTrimReleasesCompletion) {
        struct TTrimCompletion : TCompletionWorkerWithCounter {
            using TCompletionWorkerWithCounter::TCompletionWorkerWithCounter;

            void Exec(TActorSystem*) override {
                UNIT_FAIL("Rejected trim reported success");
            }
        };

        TPDiskMon mon(new ::NMonitoring::TDynamicCounters, 0, nullptr);
        TActorSystemCreator creator;
        TAtomic released = 0;
        TIntrusivePtr<TSectorMap> sectorMap = new TSectorMap(4_MB, NSectorMap::DM_NONE);
        THolder<IBlockDevice> device(CreateRealBlockDevice("", mon, 0, 0, 4, TDeviceMode::None, 8, 1, sectorMap));
        device->TrimAsync(4096, 0, new TTrimCompletion(released), {});
        UNIT_ASSERT_VALUES_EQUAL(AtomicGet(released), 1);

        device->Initialize(std::make_shared<TPDiskCtx>(creator.GetActorSystem()));
        UNIT_ASSERT(device->IsGood());
        device->Stop();
        device->TrimAsync(4096, 0, new TTrimCompletion(released), {});
        UNIT_ASSERT_VALUES_EQUAL(AtomicGet(released), 2);
    }

    Y_UNIT_TEST(TestDeviceWithSubmitGetThread) {
        const TIntrusivePtr<::NMonitoring::TDynamicCounters> counters = new ::NMonitoring::TDynamicCounters;
        THolder<TPDiskMon> mon(new TPDiskMon(counters, 0, nullptr));
        const ui32 fileSize = 4 << 20;
        const ui32 dataSize = 4 << 10;
        NPDisk::TAlignedData data(dataSize);

        TTempDir tempDir;
        TString path = CreateFile(tempDir().c_str(), fileSize);

        TActorSystemCreator creator;
        THolder<NPDisk::IBlockDevice> device(NPDisk::CreateRealBlockDeviceWithDefaults(path, *mon,
                    NPDisk::TDeviceMode::LockFile | NPDisk::TDeviceMode::UseSubmitGetThread, nullptr, creator.GetActorSystem()));

        device->PreadSync(data.Get(), data.Size(), 0, {}, nullptr);
        device->PwriteSync(data.Get(), data.Size(), 0, {}, nullptr);

        device.Destroy();
    }

    Y_UNIT_TEST(TestWriteSectorMapAllTypes) {
        ui64 diskSize = 2_GB;
        // DM_COUNT stands for real file
        for (ui32 type = NPDisk::NSectorMap::DM_NONE; type <= NPDisk::NSectorMap::DM_COUNT; ++type) {
            for (ui32 bufferSize : {256_KB, 4_MB}) {
                RunWriteTestWithSectorMap((NPDisk::NSectorMap::EDiskMode)type, diskSize, bufferSize);
            }
        }
    }

    Y_UNIT_TEST(WriteReadRestart) {
        using namespace NPDisk;

        TActorSystemCreator creator;
        auto start = TMonotonic::Now();
        while ((TMonotonic::Now() - start).Seconds() < 5) {
            for (auto completionThreadsCount : {0, 1, 2, 3}) {
                const TIntrusivePtr<::NMonitoring::TDynamicCounters> counters = new ::NMonitoring::TDynamicCounters;
                THolder<TPDiskMon> mon(new TPDiskMon(counters, 0, nullptr));

                ui32 buffSize = 64_KB;
                auto randomData = PrepareData(buffSize);
                ui32 bufferPoolSize = 512;
                THolder<NPDisk::TBufferPool> bufferPool(NPDisk::CreateBufferPool(buffSize, bufferPoolSize, false, {}));
                ui64 inFlight = 128;
                ui32 maxQueuedCompletionActions = bufferPoolSize / 2;
                ui64 diskSize = 32_GB;

                TIntrusivePtr<NPDisk::TSectorMap> sectorMap = new NPDisk::TSectorMap(diskSize, NSectorMap::DM_NONE);
                THolder<NPDisk::IBlockDevice> device(CreateRealBlockDevice("", *mon, 0, 0, inFlight, TDeviceMode::None,
                        maxQueuedCompletionActions, completionThreadsCount, sectorMap));
                device->Initialize(std::make_shared<TPDiskCtx>(creator.GetActorSystem()));

                TAtomic counter = 0;
                const i64 totalRequests = 500;
                for (i64 i = 0; i < totalRequests; i++) {
                    auto *completion = new TCompletionWorkerWithCounter(counter, TDuration::MicroSeconds(100));
                    NPDisk::TBuffer::TPtr buffer(bufferPool->Pop());
                    buffer->FlushAction = completion;
                    auto* data = buffer->Data();
                    switch (RandomNumber<ui32>(3)) {
                    case 0:
                        device->PreadAsync(data, 32_KB, 0, buffer.Release(), TReqId(), nullptr);
                        break;
                    case 1:
                        memcpy(data, randomData.data(), 32_KB);
                        device->PwriteAsync(data, 32_KB, 0, buffer.Release(), TReqId(), nullptr);
                        break;
                    case 2:
                        device->FlushAsync(completion, TReqId());
                        buffer->FlushAction = nullptr;
                        break;
                    default:
                        break;
                    }
                }

                Ctest << AtomicGet(counter)  << Endl;
                device.Destroy();
                UNIT_ASSERT(AtomicGet(counter) == totalRequests);
            }
        }
    }

    /*
    Y_UNIT_TEST(TestRabbitCompletionAction) {
        const TIntrusivePtr<::NMonitoring::TDynamicCounters> counters = new ::NMonitoring::TDynamicCounters;
        THolder<TPDiskMon> mon(new TPDiskMon(counters, 0, nullptr));
        const ui32 dataSize = 4 << 10;
        const i32 generations = 8;
        TAtomic counter = 0;

        TTempDir tempDir;
        TString path = CreateFile(tempDir().c_str(), dataSize);
        {
            NPDisk::TAlignedData alignedBuffer;
            alignedBuffer.Resize(dataSize);
            memset(alignedBuffer.Get(), 0, dataSize);
            THolder<NPDisk::IBlockDevice> device(NPDisk::CreateRealBlockDevice(path, *mon));
            device->Initialize(nullptr);

            (new TRabbit(*device, alignedBuffer, generations, &counter))->Exec(nullptr);

            TAtomicBase expectedCounter = 0;
            TAtomicBase generationSize = 1;
            for (int i = 0; i <= generations; ++i) {
                expectedCounter += generationSize;
                generationSize *= 3;
            }

            WaitForValue(&counter, 60000, expectedCounter);

            TAtomicBase resultingCounter = AtomicGet(counter);

            UNIT_ASSERT_EQUAL_C(resultingCounter, expectedCounter, "restultingCounter = " << resultingCounter <<
                " while " << expectedCounter << " expected.");

            device.Destroy();
        }
        Ctest << "Done" << Endl;
    }
    */
}

} // namespace NKikimr
