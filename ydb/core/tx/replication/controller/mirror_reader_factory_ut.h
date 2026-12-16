#pragma once

#include <ydb/core/persqueue/common/proxy/actor_persqueue_client_iface.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/system/mutex.h>

#include <optional>

namespace NKikimr::NReplication::NController {

// Mirror reader factory whose read sessions can be paused; install it into AppData().PersQueueMirrorReaderFactory.
class TMirrorReaderFactory : public NPQ::TPersQueueMirrorReaderFactory {
    class TReadSession final: public NYdb::NTopic::IReadSession {
        using TEvent = NYdb::NTopic::TReadSessionEvent::TEvent;
        using TSettings = NYdb::NTopic::TReadSessionGetEventSettings;

    public:
        TReadSession(const TMirrorReaderFactory& factory, ui32 partition, std::shared_ptr<NYdb::NTopic::IReadSession> session)
            : Factory(factory)
            , Partition(partition)
            , Session(std::move(session))
        {}

        NThreading::TFuture<void> WaitEvent() override {
            TGuard<TMutex> guard(Factory.Mutex);
            if (Factory.IsPaused(Partition)) {
                return Factory.Resumed.GetFuture();
            }
            return Session->WaitEvent();
        }

        std::optional<TEvent> GetEvent(bool block, size_t maxByteSize) override {
            TGuard<TMutex> guard(Factory.Mutex);
            if (Factory.IsPaused(Partition)) {
                return std::nullopt;
            }
            return Session->GetEvent(block, maxByteSize);
        }

        std::optional<TEvent> GetEvent(const TSettings& settings) override {
            return Session->GetEvent(settings);
        }

        std::vector<TEvent> GetEvents(bool block, std::optional<size_t> maxEventsCount, size_t maxByteSize) override {
            return Session->GetEvents(block, maxEventsCount, maxByteSize);
        }

        std::vector<TEvent> GetEvents(const TSettings& settings) override {
            return Session->GetEvents(settings);
        }

        bool Close(TDuration timeout) override {
            return Session->Close(timeout);
        }

        NYdb::NTopic::TReaderCounters::TPtr GetCounters() const override {
            return Session->GetCounters();
        }

        std::string GetSessionId() const override {
            return Session->GetSessionId();
        }

    private:
        const TMirrorReaderFactory& Factory;
        const ui32 Partition;
        std::shared_ptr<NYdb::NTopic::IReadSession> Session;
    };

public:
    std::shared_ptr<NYdb::NTopic::IReadSession> GetReadSession(
            const NKikimrPQ::TMirrorPartitionConfig& config, ui32 partition,
            std::shared_ptr<NYdb::ICredentialsProviderFactory> credentials,
            ui64 maxMemoryUsageBytes, TMaybe<TLog> logger = Nothing()) const override
    {
        return std::make_shared<TReadSession>(*this, partition, TPersQueueMirrorReaderFactory::GetReadSession(
            config, partition, std::move(credentials), maxMemoryUsageBytes, std::move(logger)));
    }

    void Pause(std::optional<ui32> partition = std::nullopt) {
        TGuard<TMutex> guard(Mutex);
        UNIT_ASSERT(!Resumed.Initialized());
        PausedPartition = partition;
        Resumed = NThreading::NewPromise<void>();
    }

    void Resume() {
        NThreading::TPromise<void> resumed;
        {
            TGuard<TMutex> guard(Mutex);
            resumed = std::exchange(Resumed, {});
        }
        if (resumed.Initialized()) {
            resumed.SetValue();
        }
    }

private:
    bool IsPaused(ui32 partition) const {
        return Resumed.Initialized() && (!PausedPartition || *PausedPartition == partition);
    }

    mutable TMutex Mutex;
    std::optional<ui32> PausedPartition;
    NThreading::TPromise<void> Resumed;
};

}
