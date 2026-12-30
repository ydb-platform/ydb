#include "dq_channel_test_harness.h"

#include <arrow/array/builder_primitive.h>
#include <arrow/scalar.h>

#include <algorithm>
#include <array>
#include <future>

// IMemoryQuotaManager accounting of the 3 buffer kinds: what happens when the quota runs out, and the
// quota manager which arrives after the descriptor - assigned late on the output side, reallocated on
// bind on the input side, reassigned on the local buffer.

// Both sides of the channel are aborted when a quota runs out, whichever side's it is; the quota must
// be back to 0 once the runtime is gone, with nothing freed twice
struct TQuotaAbortTest : public TSessionTest {

    void CheckAbort(const TEvTestPrivate::TFinishInfo& finished) {
        UNIT_ASSERT_C(finished.Aborted, finished.Reason);
        UNIT_ASSERT_C(finished.Reason.Contains("OVERLOADED"), finished.Reason);
        UNIT_ASSERT_C(finished.Reason.Contains("Channel memory limit exceeded"), finished.Reason);
        UNIT_ASSERT_C(!finished.Error, finished.Reason);
    }

    void CheckBothAborted() {
        CheckAbort(WaitFinished(Control0, NodeIndex0, "the producer"));
        CheckAbort(WaitFinished(Control1, NodeIndex1, "the consumer"));
    }
};

// The output quota is held from the push to the ack of the session; with the acks held the 3rd
// message of the channel does not fit
struct TOutputQuotaTest : public TQuotaAbortTest {

    void Prepare() override {
        // the abort can overtake the data on the interconnect: a leading message after it leaves an unbound descriptor
        Limits.CleanupPeriod = TDuration::MilliSeconds(50);
        Limits.UnboundWaitPeriod = TDuration::MilliSeconds(200);
        TQuotaAbortTest::Prepare();
    }

    void Run() override {
        Prepare();
        UseDebugSessions = true;
        Init();
        UNIT_ASSERT_C(WaitFor([&]() { return Debug0->Reconciliation.load() == 0; }, TDuration::Seconds(5)), "no session");

        OutputQuotaManager->Limit = 100_KB;
        ProducerSettings = TWorkerSettings{ .MessageCount = 100, .MinMessageSize = 40000, .MaxMessageSize = 40000, .ExpectAbort = true };
        ConsumerSettings = TWorkerSettings{ .MessageCount = 100, .MinMessageSize = 40000, .MaxMessageSize = 40000, .ExpectAbort = true };

        Debug0->PauseChannelAck();
        // the consumer binds first, so that the abort usually finds both sides bound
        auto producer = Runtime->Register(new TProducerActor(Service0, 1, ProducerSettings, OutputQuotaManager), NodeIndex0);
        auto consumer = Runtime->Register(new TConsumerActor(Service1, 1, ConsumerSettings, InputQuotaManager), NodeIndex1);
        Actors.insert(producer);
        Actors.insert(consumer);
        Runtime->Send(consumer, Control1, new TEvTestPrivate::TEvStart(producer), NodeIndex1, true);
        UNIT_ASSERT_C(WaitFor([&]() { return GetCounter(Service1, "InputBuffer/Count") == 1; }, TDuration::Seconds(10)), "the consumer did not bind");
        Runtime->Send(producer, Control0, new TEvTestPrivate::TEvStart(consumer), NodeIndex0, true);
        CheckBothAborted();
        // the producer keeps pushing into the void until the window is full, every push rejected
        UNIT_ASSERT_C(OutputQuotaManager->Rejected.load() >= 1, OutputQuotaManager->Rejected.load());

        Debug0->ResumeChannelAck();
        CheckSensors();
        Destroy();
        CheckQuota();
    }
};

// The input quota runs out with the consumer stalled, on a push of the receiver
struct TInputQuotaTest : public TQuotaAbortTest {

    void Prepare() override {
        // the producer stops at the rejected message: later data would bring ERROR acks, which can abort the
        // producer with UNAVAILABLE before the OVERLOADED abort arrives
        Limits.RemoteChannelColdInflightBytes = 100_KB;
        TQuotaAbortTest::Prepare();
    }

    void Run() override {
        Prepare();
        Init();

        InputQuotaManager->Limit = 100_KB;
        ProducerSettings = TWorkerSettings{ .MessageCount = 100, .MinMessageSize = 40000, .MaxMessageSize = 40000, .ExpectAbort = true };
        ConsumerSettings = TWorkerSettings{ .MessageCount = 100, .MinMessageSize = 40000, .MaxMessageSize = 40000,
            .PauseMessageIndex = 0, .PauseDelayMs = 30000, .ExpectAbort = true };

        // the consumer binds first, so that the quota runs out on a push and not on the bind (see
        // TInputBindQuotaTest for that)
        auto producer = Runtime->Register(new TProducerActor(Service0, 1, ProducerSettings, OutputQuotaManager), NodeIndex0);
        auto consumer = Runtime->Register(new TConsumerActor(Service1, 1, ConsumerSettings, InputQuotaManager), NodeIndex1);
        Actors.insert(producer);
        Actors.insert(consumer);
        Runtime->Send(consumer, Control1, new TEvTestPrivate::TEvStart(producer), NodeIndex1, true);
        UNIT_ASSERT_C(WaitFor([&]() { return GetCounter(Service1, "InputBuffer/Count") == 1; }, TDuration::Seconds(10)), "the consumer did not bind");
        Runtime->Send(producer, Control0, new TEvTestPrivate::TEvStart(consumer), NodeIndex0, true);
        CheckBothAborted();
        UNIT_ASSERT_C(InputQuotaManager->Rejected.load() >= 1, InputQuotaManager->Rejected.load());

        CheckSensors();
        Destroy();
        CheckQuota();
    }
};

// The local buffer: the push of the producer fails, both actors share the buffer
struct TLocalQuotaTest : public TQuotaAbortTest {

    void Run() override {
        Prepare();
        Init();

        // the buffer keeps the quota manager of whoever binds first, the same limit on both
        OutputQuotaManager->Limit = 100_KB;
        InputQuotaManager->Limit = 100_KB;
        ProducerSettings = TWorkerSettings{ .MessageCount = 100, .MinMessageSize = 40000, .MaxMessageSize = 40000, .ExpectAbort = true };
        ConsumerSettings = TWorkerSettings{ .MessageCount = 100, .MinMessageSize = 40000, .MaxMessageSize = 40000,
            .PauseMessageIndex = 0, .PauseDelayMs = 30000, .ExpectAbort = true };

        StartChannel(1, true);
        // both on node 0, in whichever order
        CheckAbort(WaitFinished(Control0, NodeIndex0, "one side"));
        CheckAbort(WaitFinished(Control0, NodeIndex0, "the other side"));
        UNIT_ASSERT(FindFinished(1, TEvTestPrivate::ERole::Producer) && FindFinished(1, TEvTestPrivate::ERole::Consumer));
        UNIT_ASSERT_C(OutputQuotaManager->Rejected.load() + InputQuotaManager->Rejected.load() > 0, "nothing was rejected");

        CheckSensors();
        Destroy();
        CheckQuota();
    }
};

// An early finish of the consumer before the producer binds creates the output descriptor without a
// quota manager and pushes the finish chunk unquoted; the producer assigns its manager on bind
struct TLateQuotaTest : public TSessionTest {

    bool HasUnboundOutput() {
        auto session = FindNodeState(Service0, Runtime->GetNodeId(1));
        if (!session) {
            return false;
        }
        std::lock_guard lock(session->Mutex);
        for (const auto& [info, descriptor] : session->OutputDescriptors) {
            if (!descriptor->IsBound) {
                return true;
            }
        }
        return false;
    }

    void Run() override {
        Prepare();
        Init();

        ProducerSettings = TWorkerSettings{ .MessageCount = 10, .MinMessageSize = 10, .MaxMessageSize = 100, .ExpectEarlyFinished = true };
        ConsumerSettings = TWorkerSettings{ .MessageCount = 0, .EarlyFinish = true };

        // the producer is registered but not started, so the update of the consumer creates the descriptor
        auto producer = Runtime->Register(new TProducerActor(Service0, 1, ProducerSettings, OutputQuotaManager), NodeIndex0);
        auto consumer = Runtime->Register(new TConsumerActor(Service1, 1, ConsumerSettings, InputQuotaManager), NodeIndex1);
        Actors.insert(producer);
        Actors.insert(consumer);
        Runtime->Send(consumer, Control1, new TEvTestPrivate::TEvStart(producer), NodeIndex1, true);
        UNIT_ASSERT_C(WaitFor([&]() { return HasUnboundOutput(); }, TDuration::Seconds(10)),
            "the early finish did not create an output descriptor");

        Runtime->Send(producer, Control0, new TEvTestPrivate::TEvStart(consumer), NodeIndex0, true);
        WaitChannel("late quota assignment");
        CheckSensors();
        Destroy();
        CheckQuota();
    }
};

// The unquoted finish chunk of the scenario above lands in the WaitQueue of the descriptor when the
// session window is full, and the checkpoint the producer pushes after its own finish joins it quoted:
// SendFromWaiters has to account the unquoted prefix and the quoted rest apart
struct TWaitQueueQuotaTest : public TSessionTest {

    void Prepare() override {
        // one producer fills the session window before its own
        Limits.RemoteSessionInflightBytes = 1_MB;
        Limits.RemoteChannelColdInflightBytes = 4_MB;
        ExpectReconciliation = true;
        TSessionTest::Prepare();
    }

    std::shared_ptr<TOutputDescriptor> FindUnboundOutput() {
        std::lock_guard lock(Debug0->Mutex);
        for (const auto& [info, descriptor] : Debug0->OutputDescriptors) {
            if (!descriptor->IsBound) {
                return descriptor;
            }
        }
        return nullptr;
    }

    void Run() override {
        Prepare();
        UseDebugSessions = true;
        Init();
        UNIT_ASSERT_C(WaitFor([&]() { return Debug0->Reconciliation.load() == 0 && Debug1->Reconciliation.load() == 0; }, TDuration::Seconds(5)), "no session");

        // channel 1 fills the session window with the acks held
        Debug0->PauseChannelAck();
        ProducerSettings = TWorkerSettings{ .MessageCount = 100, .MinMessageSize = 50000, .MaxMessageSize = 50000 };
        ConsumerSettings = ProducerSettings;
        StartChannel(1, true);
        UNIT_ASSERT_C(WaitFor([&]() { return GetWaitersQueueSize(Debug0) > 0; }, TDuration::Seconds(10)), "the window did not fill up");

        // channel 2: the consumer early-finishes first, its finish chunk waits unquoted
        ProducerSettings = TWorkerSettings{ .MessageCount = 0, .CheckpointAfterFinish = true, .ExpectEarlyFinished = true };
        ConsumerSettings = TWorkerSettings{ .MessageCount = 0, .EarlyFinish = true };
        auto producer = Runtime->Register(new TProducerActor(Service0, 2, ProducerSettings, OutputQuotaManager), NodeIndex0);
        auto consumer = Runtime->Register(new TConsumerActor(Service1, 2, ConsumerSettings, InputQuotaManager), NodeIndex1);
        Actors.insert(producer);
        Actors.insert(consumer);
        Runtime->Send(consumer, Control1, new TEvTestPrivate::TEvStart(producer), NodeIndex1, true);

        std::shared_ptr<TOutputDescriptor> descriptor;
        UNIT_ASSERT_C(WaitFor([&]() { return (descriptor = FindUnboundOutput()) && descriptor->WaitQueueSize.load() == 1; }, TDuration::Seconds(10)),
            "the finish chunk is not waiting");
        UNIT_ASSERT_C(!descriptor->IsQuotaAssigned(), "a quota manager before the producer bound");

        // the producer binds, assigns the quota and pushes a quoted checkpoint behind the finish
        Runtime->Send(producer, Control0, new TEvTestPrivate::TEvStart(consumer), NodeIndex0, true);
        UNIT_ASSERT_C(WaitFor([&]() { return descriptor->WaitQueueSize.load() == 2; }, TDuration::Seconds(10)),
            TStringBuilder() << "the checkpoint is not waiting, WaitQueueSize=" << descriptor->WaitQueueSize.load());
        UNIT_ASSERT_C(descriptor->IsQuotaAssigned(), "no quota manager after the producer bound");
        {
            std::lock_guard lock(descriptor->WaitQueueMutex);
            UNIT_ASSERT_VALUES_EQUAL(descriptor->UnquotedWaitBytes, 1);
            UNIT_ASSERT_VALUES_EQUAL(descriptor->WaitQueueBytes.load(), 2);
        }

        Debug0->ResumeChannelAck();
        WaitFinishes(Control0, NodeIndex0, 2, "producers");
        WaitFinishes(Control1, NodeIndex1, 2, "consumers");
        UNIT_ASSERT_VALUES_EQUAL_C(ErrorCount, 0, ErrorDetails());
        {
            std::lock_guard lock(descriptor->WaitQueueMutex);
            UNIT_ASSERT_VALUES_EQUAL(descriptor->UnquotedWaitBytes, 0);
            UNIT_ASSERT_VALUES_EQUAL(descriptor->WaitQueueBytes.load(), 0);
        }
        descriptor.reset();
        CheckSensors();
        Destroy();
        CheckQuota();
    }
};

// Data arriving before the consumer binds is queued without a quota; the bind moves the queue onto
// the manager of the consumer, or aborts if it does not fit
struct TInputBindQuotaTest : public TSessionTest {

    void Run() override {
        Prepare();
        Init();

        ProducerSettings = TWorkerSettings{ .MessageCount = 20, .MinMessageSize = 10000, .MaxMessageSize = 10000, .ExpectAbort = Fails };
        ConsumerSettings = TWorkerSettings{ .MessageCount = 20, .MinMessageSize = 10000, .MaxMessageSize = 10000, .ExpectAbort = Fails };
        if (Fails) {
            InputQuotaManager->Limit = 100_KB;
            // no pops: the update which finishes the channel could reach the producer before the abort
            ConsumerSettings.PauseMessageIndex = 0;
            ConsumerSettings.PauseDelayMs = 30000;
        }

        auto channel = StartChannel(1, false);
        std::shared_ptr<TNodeState> receiver;
        UNIT_ASSERT_C(WaitFor([&]() {
            if (!receiver) {
                receiver = FindNodeState(Service1, Runtime->GetNodeId(0));
            }
            if (!receiver) {
                return false;
            }
            auto descriptors = GetInputDescriptors(receiver);
            return !descriptors.empty() && descriptors.front()->QueueSize.load() == 21;
        }, TDuration::Seconds(10)), "the messages did not queue up at the receiver");
        const ui64 queued = 20 * 10001 + 1;
        UNIT_ASSERT_VALUES_EQUAL(GetInputDescriptors(receiver).front()->QueueBytes.load(), queued);
        UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Allocated.load(), 0);

        StartConsumer(channel);
        if (Fails) {
            for (auto [control, nodeIndex] : {std::make_pair(Control0, NodeIndex0), std::make_pair(Control1, NodeIndex1)}) {
                auto finished = WaitFinished(control, nodeIndex, "a side");
                UNIT_ASSERT_C(finished.Aborted && finished.Reason.Contains("OVERLOADED"), finished.Reason);
            }
            UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Rejected.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Allocated.load(), 0);
            CheckSensors();
        } else {
            WaitChannel("input bind");
            UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Allocated.load(), queued);
            UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Freed.load(), queued);
            CheckSensors();
        }

        receiver.reset();
        Destroy();
        CheckQuota();
    }

    bool Fails = false;
};

// The local buffer takes the quota manager of whoever binds first and the one of the other side only if
// it had none: the reader without a manager (the way KqpExecuter reads its result) sees the writer's
struct TLocalReassignTest : public TSessionTest {

    void Run() override {
        Prepare();
        Init();

        ProducerSettings = TWorkerSettings{ .MessageCount = 50, .MinMessageSize = 1000, .MaxMessageSize = 10000 };
        ConsumerSettings = ProducerSettings;

        auto producer = Runtime->Register(new TProducerActor(Service0, 1, ProducerSettings, OutputQuotaManager), NodeIndex0);
        auto consumer = Runtime->Register(new TConsumerActor(Service0, 1, ConsumerSettings, nullptr), NodeIndex0);
        Actors.insert(producer);
        Actors.insert(consumer);

        auto& registry = Service0->LocalBufferRegistry;
        auto bufferCount = [&]() {
            std::lock_guard lock(registry->Mutex);
            return registry->LocalBuffers.size();
        };

        if (ConsumerFirst) {
            Runtime->Send(consumer, Control0, new TEvTestPrivate::TEvStart(producer), NodeIndex0, true);
            UNIT_ASSERT_C(WaitFor([&]() { return bufferCount() == 1; }, TDuration::Seconds(10)), "the consumer did not bind");
            Runtime->Send(producer, Control0, new TEvTestPrivate::TEvStart(consumer), NodeIndex0, true);
        } else {
            Runtime->Send(producer, Control0, new TEvTestPrivate::TEvStart(consumer), NodeIndex0, true);
            UNIT_ASSERT_C(WaitFor([&]() { return OutputQuotaManager->Allocated.load() > 0; }, TDuration::Seconds(10)), "the producer did not push");
            Runtime->Send(consumer, Control0, new TEvTestPrivate::TEvStart(producer), NodeIndex0, true);
        }

        WaitFinishes(Control0, NodeIndex0, 2, "the channel");
        UNIT_ASSERT_VALUES_EQUAL_C(ErrorCount, 0, ErrorDetails());
        // everything went through the manager of the producer, pushes and pops alike
        UNIT_ASSERT_C(OutputQuotaManager->Allocated.load() > 0, OutputQuotaManager->Allocated.load());
        UNIT_ASSERT_VALUES_EQUAL(OutputQuotaManager->Allocated.load(), OutputQuotaManager->Freed.load());
        CheckSensors();
        Destroy();
        CheckQuota();
    }

    bool ConsumerFirst = true;
};

// A planner-local producer has no channel quota manager. Its queued data must be
// accounted when a consumer with a quota manager binds to the same local buffer.
struct TLocalProducerWithoutQuotaTest : public TSessionTest {
    bool Fails = false;

    void Run() override {
        Local = true;
        Prepare();
        Init();
        ProducerSettings = TWorkerSettings{ .MessageCount = 5, .MinMessageSize = 100, .MaxMessageSize = 100 };
        ProducerSettings.ExpectAbort = Fails;
        ConsumerSettings = ProducerSettings;
        if (Fails) {
            InputQuotaManager->Limit = 100;
            ConsumerSettings.PauseMessageIndex = 0;
            ConsumerSettings.PauseDelayMs = 30000;
        }
        auto producer = Runtime->Register(new TProducerActor(Service0, 1, ProducerSettings, nullptr), NodeIndex0);
        auto consumer = Runtime->Register(new TConsumerActor(Service0, 1, ConsumerSettings, InputQuotaManager), NodeIndex0);
        Actors.insert(producer);
        Actors.insert(consumer);
        Runtime->Send(producer, Control0, new TEvTestPrivate::TEvStart(consumer), NodeIndex0, true);
        UNIT_ASSERT_C(WaitFor([&]() {
            auto buffer = LocalBuffer();
            return buffer && buffer->InflightBytes.load() == 506;
        }, TDuration::Seconds(10)), "the unquoted producer did not queue its data");
        UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Allocated.load(), 0);
        Runtime->Send(consumer, Control0, new TEvTestPrivate::TEvStart(producer), NodeIndex0, true);
        if (Fails) {
            for (ui32 i = 0; i < 2; ++i) {
                const auto finished = WaitFinished(Control0, NodeIndex0, "a side");
                UNIT_ASSERT_C(finished.Aborted && finished.Reason.Contains("OVERLOADED"), finished.Reason);
            }
            UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Rejected.load(), 1);
        } else {
            WaitFinishes(Control0, NodeIndex0, 2, "the channel");
        }
        UNIT_ASSERT_VALUES_EQUAL_C(ErrorCount, 0, ErrorDetails());
        UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Underflows.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Allocated.load(), Fails ? 0 : 506);
        UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->Freed.load(), Fails ? 0 : 506);
        CheckSensors();
        Destroy();
        CheckQuota();
    }
};

// The channel window still counts the serialized bytes when only the block metadata
// is charged. The finish is a separate control message in both modes.
struct TArrowBlockQuotaTest : public TSessionTest {
    void CheckChannel(ui64 channelId, bool quoted, bool lateBind, bool legacyStruct = false) {
        namespace MKQL = NKikimr::NMiniKQL;
        MKQL::TScopedAlloc alloc(__LOCATION__);
        MKQL::TTypeEnvironment env(alloc);
        MKQL::TMemoryUsageHolder memInfo("ArrowBlockQuota");
        MKQL::THolderFactory factory(alloc.Ref(), memInfo);
        auto* itemType = MKQL::TDataType::Create(NYql::NUdf::TDataType<ui64>::Id, env);
        MKQL::TType* columns[] = {
            MKQL::TBlockType::Create(itemType, MKQL::TBlockType::EShape::Many, env),
            MKQL::TBlockType::Create(itemType, MKQL::TBlockType::EShape::Scalar, env),
        };
        TDqChannelSettings channel;
        if (legacyStruct) {
            MKQL::TStructMember members[] = {{"A", columns[0]}, {"_yql_block_length", columns[1]}};
            channel.RowType = MKQL::TStructType::Create(std::size(members), members, env);
        } else {
            channel.RowType = MKQL::TMultiType::Create(std::size(columns), columns, env);
        }
        channel.HolderFactory = &factory;
        channel.ChannelId = channelId;
        channel.EnableArrowQuotedAllocator = quoted;
        // A planner-local producer can queue data before a consumer supplies the quota manager.
        channel.ChannelQuotaManager = Local && lateBind ? nullptr : OutputQuotaManager;
        auto output = Service0->GetOutputChannel(channel);
        channel.ChannelQuotaManager = InputQuotaManager;
        auto input = Service1->GetInputChannel(channel);
        const auto producer = Control0;
        const auto consumer = Callback1;
        output->Bind(producer, consumer);
        if (!lateBind) {
            input->Bind(producer, consumer);
        }

        const auto before = OutputQuotaManager->Allocated.load();
        for (ui64 rows : {128, 256}) {
            arrow::UInt64Builder builder;
            UNIT_ASSERT(builder.AppendEmptyValues(rows).ok());
            std::shared_ptr<arrow::Array> array;
            UNIT_ASSERT(builder.Finish(&array).ok());
            std::array<NYql::NUdf::TUnboxedValue, 2> values;
            values[0] = factory.CreateArrowBlock(arrow::Datum(array));
            values[1] = factory.CreateArrowBlock(arrow::Datum(std::make_shared<arrow::UInt64Scalar>(rows)));
            if (legacyStruct) {
                NYql::NUdf::TUnboxedValue* items;
                NYql::NUdf::TUnboxedValue value = factory.CreateDirectArrayHolder(values.size(), items);
                std::move(values.begin(), values.end(), items);
                output->Push(std::move(value));
            } else {
                output->WidePush(values.data(), values.size());
            }
        }
        output->Finish();

        if (!Local) {
            UNIT_ASSERT_C(WaitFor([&] {
                auto receiver = FindNodeState(Service1, Runtime->GetNodeId(NodeIndex0));
                auto descriptor = receiver ? FindInputDescriptor(receiver, channelId) : nullptr;
                return descriptor && descriptor->QueueSize.load() == 3;
            }, WaitTimeout), "the two blocks and the finish did not reach the receiver");
        }
        if (lateBind) {
            UNIT_ASSERT_VALUES_EQUAL(InputQuotaManager->GetCurrentQuota(), 0);
            input->Bind(producer, consumer);
        }
        const ui64 bytes = GetCounter(Service1, Local ? "LocalBuffer/InflightBytes" : "InputBuffer/InflightBytes");
        UNIT_ASSERT(bytes > 2 * BlockMetadataSize + 1);
        const ui64 expected = quoted ? 2 * BlockMetadataSize + 1 : bytes;
        const auto& manager = Local && !lateBind ? OutputQuotaManager : InputQuotaManager;
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), expected);
        if (!Local) {
            UNIT_ASSERT_VALUES_EQUAL(OutputQuotaManager->Allocated.load() - before, expected);
        }

        auto& buffer = dynamic_cast<TFastDqInputChannel&>(*input).Buffer;
        TDataChunk data;
        UNIT_ASSERT(buffer->Pop(data));
        UNIT_ASSERT_VALUES_EQUAL(data.Rows, legacyStruct ? 1 : 128);
        const ui64 first = data.Bytes;
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), quoted ? BlockMetadataSize + 1 : bytes - first);
        UNIT_ASSERT(buffer->Pop(data));
        UNIT_ASSERT_VALUES_EQUAL(data.Rows, legacyStruct ? 1 : 256);
        UNIT_ASSERT_VALUES_EQUAL(first + data.Bytes + 1, bytes);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 1);
        UNIT_ASSERT(buffer->Pop(data));
        UNIT_ASSERT(data.Finished);
        UNIT_ASSERT_VALUES_EQUAL(manager->GetCurrentQuota(), 0);
        UNIT_ASSERT(WaitFor([&] { return input->IsFinished() && output->IsFinished(); }, WaitTimeout));
    }

    void Run() override {
        Prepare();
        Init();
        auto check = [this] {
            CheckChannel(1, false, false);
            CheckChannel(2, true, false);
            CheckChannel(3, true, true);
            CheckChannel(4, true, false, /* legacyStruct */ true);
        };
        if (Local) {
            // Local push and pop notify their peer through TActivationContext.
            auto task = std::make_shared<std::packaged_task<void()>>(check);
            auto done = task->get_future();
            RunInActor(NodeIndex0, [task] { (*task)(); });
            done.get();
        } else {
            check();
        }
        CheckSensors();
        Destroy();
        CheckQuota();
    }
};

Y_UNIT_TEST_SUITE(Channels20Quota) {

    Y_UNIT_TEST(ArrowBlockQuota1n) {
        TArrowBlockQuotaTest test;
        test.Local = true;
        test.Run();
    }

    Y_UNIT_TEST(ArrowBlockQuota2n) {
        TArrowBlockQuotaTest test;
        test.Local = false;
        test.Run();
    }

    Y_UNIT_TEST(LocalBufferRegistryLockReleasedOnBind) {
        struct TCheckingQuotaManager : TTestQuotaManager {
            explicit TCheckingQuotaManager(std::mutex& registryMutex)
                : RegistryCheck(registryMutex)
            {}

            bool AllocateQuota(ui64 bytes, bool isOptional) override {
                RegistryCheck.Check();
                return TTestQuotaManager::AllocateQuota(bytes, isOptional);
            }

            TMutexFreeCheck RegistryCheck;
        };

        auto registry = std::make_shared<TLocalBufferRegistry>(nullptr, MakeIntrusive<NMonitoring::TDynamicCounters>(),
            1_MB, 512_KB, 128_KB, false);
        auto quota = std::make_shared<TCheckingQuotaManager>(registry->Mutex);
        const TChannelFullInfo info(1, {}, {}, 0, 1, TCollectStatsLevel::None);
        auto producer = registry->GetOrCreateLocalBuffer(registry, info, nullptr);
        std::future<std::shared_ptr<TLocalBuffer>> binding;
        {
            std::lock_guard lock(producer->Mutex);
            UNIT_ASSERT(producer->ReserveInflight(100));
            binding = std::async(std::launch::async, [&] {
                return registry->GetOrCreateLocalBuffer(registry, info, quota);
            });
            // The registry holds only a weak reference. A second owner means the binder
            // found the buffer, but it still needs the mutex held here to assign quota.
            UNIT_ASSERT_C(TLoadTest::WaitFor([&] { return producer.use_count() > 1; }, TDuration::Seconds(5)),
                "the binder did not acquire the buffer reference");
            quota->RegistryCheck.Check();
        }
        auto consumer = binding.get();
        quota->RegistryCheck.Wait();
        UNIT_ASSERT(consumer == producer);
        UNIT_ASSERT_VALUES_EQUAL(quota->RegistryCheck.Violations.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(quota->RegistryCheck.Checks.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(quota->Allocated.load(), 100);
        consumer.reset();
        producer.reset();
        UNIT_ASSERT_VALUES_EQUAL(quota->Freed.load(), 100);
    }

    Y_UNIT_TEST(LocalBufferLateQuotaAllocationFails1n) {
        TLocalProducerWithoutQuotaTest test;
        test.Fails = true;
        test.Run();
    }

    Y_UNIT_TEST(LocalBufferProducerWithoutQuotaBindsFirst1n) {
        TLocalProducerWithoutQuotaTest test;
        test.Run();
    }

    Y_UNIT_TEST(OutputQuotaExceededAbortsProducer2n) {
        TOutputQuotaTest test;
        test.Local = false;
        test.Run();
    }

    Y_UNIT_TEST(InputQuotaExceededAbortsPeer2n) {
        TInputQuotaTest test;
        test.Local = false;
        test.Run();
    }

    Y_UNIT_TEST(LocalQuotaExceededAbortsConsumer1n) {
        TLocalQuotaTest test;
        test.Local = true;
        test.Run();
    }

    Y_UNIT_TEST(LateQuotaAssignmentOnEarlyFinish2n) {
        TLateQuotaTest test;
        test.Local = false;
        test.Run();
    }

    Y_UNIT_TEST(WaitQueueQuotaAfterLateAssignment2n) {
        TWaitQueueQuotaTest test;
        test.Local = false;
        test.Run();
    }

    Y_UNIT_TEST(InputQuotaReallocatedOnBind2n) {
        TInputBindQuotaTest test;
        test.Local = false;
        test.Run();
    }

    // the bind aborts before the descriptor has a quota manager of its own
    Y_UNIT_TEST(InputQuotaReallocationFails2n) {
        TInputBindQuotaTest test;
        test.Local = false;
        test.Fails = true;
        test.Run();
    }

    Y_UNIT_TEST(LocalBufferReaderWithoutQuota1n) {
        TLocalReassignTest test;
        test.Local = true;
        test.ConsumerFirst = true;
        test.Run();
    }

    Y_UNIT_TEST(LocalBufferReaderWithoutQuotaBindsLast1n) {
        TLocalReassignTest test;
        test.Local = true;
        test.ConsumerFirst = false;
        test.Run();
    }
}
