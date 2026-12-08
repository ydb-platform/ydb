#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/tests/integration/topic/utils/managed_executor.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <chrono>
#include <memory>
#include <thread>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {

// Stores the posted tasks until the test runs them, and signals the first one.
class TStoringExecutor final : public TManagedExecutor {
public:
    TStoringExecutor()
        : TManagedExecutor(CreateSyncExecutor())
    {}

    void Post(TFunction&& f) override {
        TManagedExecutor::Post(std::move(f));
        Posted.TrySetValue();
    }

    NThreading::TPromise<void> Posted = NThreading::NewPromise();
};

// A reader state on an exporter of its own, without a driver. The test starts and stops the exporter.
// The state's reference to the registry reports its release, and the nodes a test adds live as long
// as the fixture, so they outlive the last pass whatever the test does.
class TReaderState {
public:
    explicit TReaderState(
        std::shared_ptr<NYdb::NTests::TFakeMetricRegistry> registry = std::make_shared<NYdb::NTests::TFakeMetricRegistry>(),
        NMetrics::TLabels labels = {}, std::chrono::milliseconds interval = std::chrono::milliseconds(1))
        : Registry(std::move(registry))
        , Exporter(std::make_shared<NObservability::TMetricExporter>(NObservability::TMetricExporter::TScope{}, interval))
        , Metrics(TReaderMetrics::Create(Exporter,
            std::shared_ptr<NMetrics::IMetricRegistry>(Registry.get(), [released = RegistryReleased](NMetrics::IMetricRegistry*) mutable {
                released.SetValue(std::this_thread::get_id());
            }),
            std::move(labels)))
    {}

    ~TReaderState() {
        if (Exporter) {
            Exporter->Stop();
        }
    }

    // The thread on which the state let go of the registry; fails when that does not happen within 30 s.
    std::thread::id WaitRegistryReleased() const {
        UNIT_ASSERT(RegistryReleased.GetFuture().Wait(TDuration::Seconds(30)));
        return RegistryReleased.GetFuture().GetValue();
    }

    const std::shared_ptr<NYdb::NTests::TFakeMetricRegistry> Registry;
    const NThreading::TPromise<std::thread::id> RegistryReleased = NThreading::NewPromise<std::thread::id>();
    std::shared_ptr<NObservability::TMetricExporter> Exporter;
    std::vector<std::unique_ptr<TReaderMetrics::TNode>> Nodes;
    std::shared_ptr<TReaderMetrics> Metrics;
};

} // namespace NYdb::NTopic::NTests
