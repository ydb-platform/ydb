#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_exporter.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace NYdb::NObservability;

namespace {

using EPass = TMetricExporter::EPass;

constexpr std::chrono::seconds Timeout(30);

thread_local int ScopeDepth = 0;

// What the exporter did to a source; outlives the source, which the exporter may delete.
struct TTrace {
    std::mutex Mutex;
    std::condition_variable Changed;
    int Passes = 0;
    int Detaches = 0;
    std::thread::id DetachedOn;
    int DestroyedDepth = -1;
    std::promise<std::thread::id> Destroyed;

    bool WaitPasses(int count) {
        std::unique_lock lock(Mutex);
        return Changed.wait_for(lock, Timeout, [&] { return Passes >= count; });
    }
};

class TTestSource final : public TMetricExporter::TSource {
public:
    explicit TTestSource(std::shared_ptr<TMetricExporter> exporter, std::string* order = nullptr, char name = 0)
        : TSource(std::move(exporter))
        , Order(order)
        , Name(name)
    {}

    ~TTestSource() override {
        Trace->DestroyedDepth = ScopeDepth;
        Trace->Destroyed.set_value(std::this_thread::get_id());
    }

    using TSource::Attach;
    using TSource::Retire;

    const std::shared_ptr<TTrace> Trace = std::make_shared<TTrace>();
    std::function<EPass(int pass)> OnExport;
    std::function<void()> OnDetach;

private:
    EPass Export(size_t) override {
        if (Order) {
            Order->push_back(Name);
        }
        int pass = 0;
        {
            std::lock_guard lock(Trace->Mutex);
            pass = ++Trace->Passes;
        }
        Trace->Changed.notify_all();
        return OnExport ? OnExport(pass) : EPass::Done;
    }

    void Detach() noexcept override {
        {
            std::lock_guard lock(Trace->Mutex);
            ++Trace->Detaches;
            Trace->DetachedOn = std::this_thread::get_id();
        }
        if (OnDetach) {
            OnDetach();
        }
    }

    std::string* const Order;
    const char Name;
};

std::shared_ptr<TMetricExporter> MakeExporter(std::chrono::milliseconds interval = std::chrono::milliseconds(1)) {
    return std::make_shared<TMetricExporter>(TMetricExporter::TScope{}, interval);
}

std::unique_ptr<TTestSource> MakeSource(const std::shared_ptr<TMetricExporter>& exporter,
    std::string* order = nullptr, char name = 0)
{
    auto source = std::make_unique<TTestSource>(exporter, order, name);
    EXPECT_TRUE(source->Attach());
    return source;
}

template <class T>
bool IsReady(const std::future<T>& future, std::chrono::seconds timeout = Timeout) {
    return future.wait_for(timeout) == std::future_status::ready;
}

} // namespace

TEST(MetricExporterTest, IdleSourceIsNotVisited) {
    auto exporter = MakeExporter();
    auto a = MakeSource(exporter);
    auto b = MakeSource(exporter);
    exporter->Start();
    a->RequestExport();
    EXPECT_TRUE(a->Trace->WaitPasses(1));
    for (int pass = 1; pass <= 3; ++pass) {
        b->RequestExport();
        EXPECT_TRUE(b->Trace->WaitPasses(pass));
    }
    exporter->Stop();
    EXPECT_EQ(a->Trace->Passes, 1);
}

TEST(MetricExporterTest, RecordDuringPassRunsOneMorePass) {
    auto exporter = MakeExporter();
    auto a = MakeSource(exporter);
    auto b = MakeSource(exporter);
    a->OnExport = [&a](int pass) {
        if (pass == 1) {
            a->RequestExport();
        }
        return EPass::Done;
    };
    exporter->Start();
    a->RequestExport();
    EXPECT_TRUE(a->Trace->WaitPasses(2));
    for (int pass = 1; pass <= 2; ++pass) {
        b->RequestExport();
        EXPECT_TRUE(b->Trace->WaitPasses(pass));
    }
    exporter->Stop();
    EXPECT_EQ(a->Trace->Passes, 2);
}

TEST(MetricExporterTest, MoreYieldsToOtherSources) {
    auto exporter = MakeExporter();
    std::string order;
    auto a = MakeSource(exporter, &order, 'A');
    auto b = MakeSource(exporter, &order, 'B');
    a->OnExport = [](int pass) {
        return pass < 3 ? EPass::More : EPass::Done;
    };
    a->RequestExport();
    b->RequestExport();
    exporter->Start();
    EXPECT_TRUE(a->Trace->WaitPasses(3));
    exporter->Stop();
    EXPECT_EQ(order, "ABAA");
}

TEST(MetricExporterTest, SourceScheduledDuringATurnGoesBeforeTheNextTurn) {
    auto exporter = MakeExporter();
    std::string order;
    auto a = MakeSource(exporter, &order, 'A');
    auto b = MakeSource(exporter, &order, 'B');
    // B is idle both times: first it has had no turn in the cycle, then it has had one.
    a->OnExport = [&b](int pass) {
        if (pass < 3) {
            b->RequestExport();
            return EPass::More;
        }
        return EPass::Done;
    };
    a->RequestExport();
    exporter->Start();
    EXPECT_TRUE(b->Trace->WaitPasses(2));
    exporter->Stop();
    EXPECT_EQ(order, "ABAAB");
}

TEST(MetricExporterTest, CarriedSourcesComeBeforeLaterOnes) {
    auto exporter = MakeExporter();
    std::string order;
    auto a = MakeSource(exporter, &order, 'A');
    auto b = MakeSource(exporter, &order, 'B');
    auto c = MakeSource(exporter, &order, 'C');
    a->OnExport = [&a](int pass) {
        if (pass == 1) {
            a->RequestExport();
        }
        return EPass::Done;
    };
    std::promise<void> gate;
    b->OnExport = [opened = gate.get_future().share()](int) {
        opened.wait();
        return EPass::Done;
    };
    a->RequestExport();
    b->RequestExport();
    exporter->Start();
    EXPECT_TRUE(b->Trace->WaitPasses(1));
    c->RequestExport();
    gate.set_value();
    EXPECT_TRUE(c->Trace->WaitPasses(1));
    exporter->Stop();
    EXPECT_EQ(order, "ABAC");
}

TEST(MetricExporterTest, RetiredSourceGetsFinalPassesUntilFinished) {
    auto exporter = MakeExporter();
    auto* source = MakeSource(exporter).release();
    const auto trace = source->Trace;
    auto destroyed = trace->Destroyed.get_future();
    source->OnExport = [source](int pass) {
        if (pass < 3) {
            source->RequestExport();
            return EPass::Done;
        }
        return EPass::Finished;
    };
    EXPECT_TRUE(source->Retire());
    exporter->Start();
    EXPECT_TRUE(IsReady(destroyed));
    exporter->Stop();
    EXPECT_NE(destroyed.get(), std::this_thread::get_id());
    EXPECT_EQ(trace->Passes, 3);
    EXPECT_EQ(trace->Detaches, 0);
}

TEST(MetricExporterTest, ThrowingPassKeepsTheSourceAndTheThread) {
    auto exporter = MakeExporter();
    auto a = MakeSource(exporter);
    auto b = MakeSource(exporter);
    a->OnExport = [](int pass) {
        if (pass == 1) {
            throw std::runtime_error("export failed");
        }
        return EPass::Done;
    };
    a->RequestExport();
    b->RequestExport();
    exporter->Start();
    EXPECT_TRUE(a->Trace->WaitPasses(2));
    exporter->Stop();
    EXPECT_EQ(a->Trace->Passes, 2);
    EXPECT_EQ(b->Trace->Passes, 1);
}

TEST(MetricExporterTest, CyclesAreAtLeastOneIntervalApart) {
    const std::chrono::milliseconds interval(50);
    auto exporter = MakeExporter(interval);
    auto source = MakeSource(exporter);
    std::vector<std::chrono::steady_clock::time_point> starts;
    source->OnExport = [&](int) {
        starts.push_back(std::chrono::steady_clock::now());
        source->RequestExport();
        return EPass::Done;
    };
    exporter->Start();
    source->RequestExport();
    EXPECT_TRUE(source->Trace->WaitPasses(3));
    exporter->Stop();
    ASSERT_GE(starts.size(), 3u);
    for (size_t i = 1; i < starts.size(); ++i) {
        EXPECT_GE(starts[i] - starts[i - 1], interval);
    }
}

TEST(MetricExporterTest, StopCutsTheCoolDown) {
    // Above the wait bound: a cool-down that ignores Stop() fails the wait and then ends on its own.
    auto exporter = MakeExporter(2 * Timeout);
    auto source = MakeSource(exporter);
    exporter->Start();
    source->RequestExport();
    EXPECT_TRUE(source->Trace->WaitPasses(1));
    source->RequestExport();
    auto stopped = std::async(std::launch::async, [&] { exporter->Stop(); });
    EXPECT_TRUE(IsReady(stopped));
    stopped.get();
    EXPECT_EQ(source->Trace->Passes, 1);
    EXPECT_EQ(source->Trace->Detaches, 1);
}

TEST(MetricExporterTest, StopDetachesEveryAttachedSource) {
    auto exporter = MakeExporter();
    auto a = MakeSource(exporter);
    auto b = MakeSource(exporter);
    auto* c = MakeSource(exporter).release();
    const auto cTrace = c->Trace;
    auto cDestroyed = cTrace->Destroyed.get_future();
    c->OnExport = [c](int) {
        c->RequestExport();
        return EPass::Done;
    };
    exporter->Start();
    a->RequestExport();
    EXPECT_TRUE(a->Trace->WaitPasses(1));
    EXPECT_TRUE(c->Retire());
    exporter->Stop();
    EXPECT_FALSE(a->Retire());
    EXPECT_FALSE(b->Retire());
    for (const TTrace* trace : {a->Trace.get(), b->Trace.get(), cTrace.get()}) {
        EXPECT_EQ(trace->Detaches, 1);
        EXPECT_NE(trace->DetachedOn, std::this_thread::get_id());
    }
    EXPECT_TRUE(IsReady(cDestroyed, std::chrono::seconds(0)));
}

TEST(MetricExporterTest, RetireDuringDetachLeavesDeletionToTheExporter) {
    auto exporter = MakeExporter();
    auto* source = MakeSource(exporter).release();
    auto destroyed = source->Trace->Destroyed.get_future();
    std::promise<void> detachBegan;
    std::promise<void> gate;
    source->OnDetach = [&detachBegan, opened = gate.get_future().share()] {
        detachBegan.set_value();
        opened.wait();
    };
    exporter->Start();
    auto stopped = std::async(std::launch::async, [&] { exporter->Stop(); });
    EXPECT_TRUE(IsReady(detachBegan.get_future()));
    EXPECT_TRUE(source->Retire());
    gate.set_value();
    stopped.get();
    ASSERT_TRUE(IsReady(destroyed, std::chrono::seconds(0)));
    EXPECT_NE(destroyed.get(), std::this_thread::get_id());
}

TEST(MetricExporterTest, AttachFailsAfterStop) {
    auto exporter = MakeExporter();
    exporter->Start();
    exporter->Stop();
    TTestSource source(exporter);
    EXPECT_FALSE(source.Attach());
}

TEST(MetricExporterTest, StopIsIdempotent) {
    auto exporter = MakeExporter();
    exporter->Start();
    exporter->Stop();
    exporter->Stop();
    exporter.reset();
}

TEST(MetricExporterTest, SourceKeepsAStoppedExporterAlive) {
    auto exporter = MakeExporter();
    auto source = MakeSource(exporter);
    exporter->Start();
    exporter->Stop();
    const std::weak_ptr<TMetricExporter> weak = exporter;
    exporter.reset();
    EXPECT_FALSE(weak.expired());
    source->RequestExport();
    EXPECT_FALSE(source->Retire());
    EXPECT_EQ(source->Trace->Passes, 0);
    source.reset();
    EXPECT_TRUE(weak.expired());
}

TEST(MetricExporterTest, PassesDetachAndDeletionRunInsideTheScope) {
    auto exporter = std::make_shared<TMetricExporter>(
        [](const std::function<void()>& work) {
            ++ScopeDepth;
            work();
            --ScopeDepth;
        },
        std::chrono::milliseconds(1));
    auto source = MakeSource(exporter);
    int exportDepth = 0;
    int detachDepth = 0;
    source->OnExport = [&](int) {
        exportDepth = ScopeDepth;
        return EPass::Done;
    };
    source->OnDetach = [&] {
        detachDepth = ScopeDepth;
    };
    auto* finished = MakeSource(exporter).release();
    const auto finishedTrace = finished->Trace;
    auto destroyed = finishedTrace->Destroyed.get_future();
    finished->OnExport = [](int) {
        return EPass::Finished;
    };
    EXPECT_TRUE(finished->Retire());
    exporter->Start();
    source->RequestExport();
    EXPECT_TRUE(source->Trace->WaitPasses(1));
    EXPECT_TRUE(IsReady(destroyed));
    exporter->Stop();
    EXPECT_EQ(exportDepth, 1);
    EXPECT_EQ(detachDepth, 1);
    EXPECT_EQ(finishedTrace->DestroyedDepth, 1);
}
