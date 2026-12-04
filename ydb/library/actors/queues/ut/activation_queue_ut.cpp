#include <ydb/library/actors/queues/activation_queue.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NActors {
namespace {

struct TPopBeforePublish {
    using TQueue = TMPMCRingQueueV4Correct<3, TPopBeforePublish>;
    static inline thread_local TQueue* Queue = nullptr;

    static void ObserveAfterReserveSlotInFastPush() {
        UNIT_ASSERT(!Queue->TryPop());
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TRingActivationQueueV4Test) {
    Y_UNIT_TEST(RingWrapsAround) {
        TMPMCRingQueueV4Correct<3> queue(1);
        for (ui32 base = 1; base < 100; base += queue.MaxSize) {
            for (ui32 offset = 0; offset < queue.MaxSize; ++offset) {
                UNIT_ASSERT(queue.TryPush(base + offset));
            }
            for (ui32 offset = 0; offset < queue.MaxSize; ++offset) {
                UNIT_ASSERT_VALUES_EQUAL(queue.TryPop().value_or(0), base + offset);
            }
        }
    }

    Y_UNIT_TEST(ConsumerOvertakesProducer) {
        TPopBeforePublish::TQueue queue(2);
        // Run a consumer after the producer reserves the slot but before it publishes.
        TPopBeforePublish::Queue = &queue;
        const bool pushed = queue.TryPush(42);
        TPopBeforePublish::Queue = nullptr;

        UNIT_ASSERT(pushed);
        UNIT_ASSERT_VALUES_EQUAL(queue.TryPop().value_or(0), 42);
    }

    Y_UNIT_TEST(OverflowKeepsActivations) {
        TRingActivationQueueV4 queue(1);
        constexpr ui32 activationCount = TMPMCRingQueueV4Correct<20>::MaxSize + 2;
        for (ui32 activation = 1; activation <= activationCount; ++activation) {
            queue.Push(activation, 1);
        }
        for (ui32 activation = 1; activation <= activationCount; ++activation) {
            UNIT_ASSERT_VALUES_EQUAL(queue.Pop(0), activation);
        }
        UNIT_ASSERT_VALUES_EQUAL(queue.Pop(0), 0);
    }
}

} // namespace NActors
