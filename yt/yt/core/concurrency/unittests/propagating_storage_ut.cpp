#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/propagating_storage.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <utility>

namespace NYT::NConcurrency {
namespace {

////////////////////////////////////////////////////////////////////////////////

struct TFirst
{
    std::string Value;
};

struct TSecond
{
    std::string Value;
};

template <int Index>
struct TGrowthValue
{
    const int Value;
};

////////////////////////////////////////////////////////////////////////////////

TEST(TPropagatingStorageTest, Simple)
{
    auto actionQueue = New<TActionQueue>();

    auto& storage = CurrentPropagatingStorage();
    storage.Exchange<TFirst>({"hello"});
    ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");

    WaitFor(
        BIND([actionQueue] {
            auto& storage = CurrentPropagatingStorage();
            ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");
            storage.Exchange<TFirst>({"inner"});
            ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "inner");
            storage.Exchange<TSecond>({"some"});

            WaitFor(
                BIND([] {
                    auto& storage = CurrentPropagatingStorage();
                    ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "inner");
                    storage.Remove<TFirst>();
                    ASSERT_FALSE(storage.Has<TFirst>());
                    ASSERT_EQ(storage.Find<TFirst>(), nullptr);
                })
                    .AsyncVia(actionQueue->GetInvoker())
                    .Run())
                .ThrowOnError();

            ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "inner");
            ASSERT_EQ(storage.GetOrCrash<TSecond>().Value, "some");
        })
            .AsyncVia(actionQueue->GetInvoker())
            .Run())
        .ThrowOnError();

    ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");
    ASSERT_FALSE(storage.Has<TSecond>());
}

TEST(TPropagatingStorageTest, Cow)
{
    auto actionQueue = New<TActionQueue>();

    auto& storage = CurrentPropagatingStorage();
    storage.Exchange<TFirst>({"hello"});
    ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");

    std::vector<TFuture<void>> futures;
    for (int i = 0; i < 10; ++i) {
        futures.push_back(
            BIND([] {
                auto& storage = CurrentPropagatingStorage();
                ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");
                TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
                ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");
            })
                .AsyncVia(actionQueue->GetInvoker())
                .Run());
    }

    futures.push_back(
        BIND([] {
            auto& storage = CurrentPropagatingStorage();
            ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");
            storage.Exchange<TFirst>({"goodbye"});
            ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "goodbye");
            TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
            ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "goodbye");
        })
            .AsyncVia(actionQueue->GetInvoker())
            .Run());

    WaitFor(AllSucceeded(std::move(futures)))
        .ThrowOnError();
}

TEST(TPropagatingStorageTest, Null)
{
    TNullPropagatingStorageGuard guard;

    auto& storage = CurrentPropagatingStorage();

    ASSERT_TRUE(storage.IsNull());
    ASSERT_TRUE(storage.IsEmpty());

    storage.Exchange<TFirst>({"goodbye"});
    ASSERT_FALSE(storage.IsNull());
    ASSERT_FALSE(storage.IsEmpty());

    storage.Remove<TFirst>();
    ASSERT_FALSE(storage.IsNull());
    ASSERT_TRUE(storage.IsEmpty());
}

TEST(TPropagatingStorageTest, PropagatingValue)
{
    auto& storage = CurrentPropagatingStorage();
    storage.Exchange<TFirst>({"hello"});
    storage.Exchange<TSecond>({"world"});

    ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");
    ASSERT_EQ(storage.GetOrCrash<TSecond>().Value, "world");

    {
        TPropagatingValueGuard<TFirst> guard({"next"});
        ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "next");
        ASSERT_EQ(storage.GetOrCrash<TSecond>().Value, "world");
    }

    ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");
    ASSERT_EQ(storage.GetOrCrash<TSecond>().Value, "world");

    storage.Remove<TSecond>();

    {
        TPropagatingValueGuard<TSecond> guard({"earth"});
        ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");
        ASSERT_EQ(storage.GetOrCrash<TSecond>().Value, "earth");
    }

    ASSERT_EQ(storage.GetOrCrash<TFirst>().Value, "hello");
    ASSERT_FALSE(storage.Has<TSecond>());
}

TEST(TPropagatingStorageTest, RemoveWithoutCopy)
{
    testing::TProbeState state;
    auto storage = TPropagatingStorage::Create();
    storage.Exchange(testing::TProbe(&state));

    auto result = storage.Remove<testing::TProbe>();
    ASSERT_TRUE(result);
    EXPECT_EQ(result->State, &state);
    EXPECT_THAT(state, testing::NoCopies());
    EXPECT_TRUE(storage.IsEmpty());
}

TEST(TPropagatingStorageTest, RemovePreservesSnapshot)
{
    testing::TProbeState state;
    auto storage = TPropagatingStorage::Create();
    storage.Exchange(testing::TProbe(&state));
    auto snapshot = storage;

    auto result = storage.Remove<testing::TProbe>();
    ASSERT_TRUE(result);
    EXPECT_EQ(result->State, &state);
    EXPECT_EQ(state.CopyConstructors, 1);
    EXPECT_EQ(state.CopyAssignments, 0);
    EXPECT_TRUE(storage.IsEmpty());
    const auto& snapshotValue = snapshot.GetOrCrash<testing::TProbe>();
    EXPECT_EQ(snapshotValue.State, &state);
}

TEST(TPropagatingStorageTest, GrowthPreservesSnapshot)
{
    auto storage = TPropagatingStorage::Create();
    auto insertValues = [&] <int... Indexes>(std::integer_sequence<int, Indexes...>) {
        (storage.Exchange(TGrowthValue<Indexes>{Indexes}), ...);
    };
    insertValues(std::make_integer_sequence<int, 20>{});
    auto snapshot = storage;

    auto oldValue = storage.Exchange(TGrowthValue<0>{-1});
    ASSERT_TRUE(oldValue);
    EXPECT_EQ(oldValue->Value, 0);
    EXPECT_EQ(storage.GetOrCrash<TGrowthValue<0>>().Value, -1);

    auto removedValue = storage.Remove<TGrowthValue<19>>();
    ASSERT_TRUE(removedValue);
    EXPECT_EQ(removedValue->Value, 19);
    EXPECT_FALSE(storage.Has<TGrowthValue<19>>());
    storage.Exchange(TGrowthValue<19>{119});
    EXPECT_EQ(storage.GetOrCrash<TGrowthValue<19>>().Value, 119);

    auto checkSnapshot = [&] <int... Indexes>(std::integer_sequence<int, Indexes...>) {
        ([&] {
            EXPECT_EQ(snapshot.GetOrCrash<TGrowthValue<Indexes>>().Value, Indexes);
        }(), ...);
    };
    checkSnapshot(std::make_integer_sequence<int, 20>{});
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NConcurrency
