#pragma once

#include <ydb/public/sdk/cpp/src/client/topic/impl/producer.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/write_session.h>

#include <library/cpp/testing/unittest/registar.h>

#include <mutex>

namespace NYdb::inline Dev::NTopic {

struct TProducerRetryPolicyTestHelper {
    static void ReportOverload(IProducer& writer) {
        auto& producer = static_cast<TProducer&>(writer);
        TProducer::WrappedWriteSessionPtr session;
        {
            std::lock_guard guard(producer.GlobalLock);
            session = producer.SessionsWorker->GetWriteSession(0);
        }
        UNIT_ASSERT(session);
        ReportOverload(*session->Session);
    }

    static void ReportOverload(IWriteSession& session) {
        auto impl = static_cast<TWriteSession&>(session).TryGetImpl();
        TWriteSessionImpl::THandleResult result;
        {
            std::lock_guard guard(impl->Lock);
            result = impl->OnErrorImpl({EStatus::OVERLOADED, "temporary overload"});
        }
        impl->ProcessHandleResult(result);
    }
};

} // namespace NYdb::NTopic
