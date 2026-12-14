#pragma once

#include <ydb/core/fq/libs/row_dispatcher/common/row_dispatcher_settings.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/yql/dq/actors/common/dq_schedulable.h>
#include <ydb/library/yql/providers/pq/gateway/abstract/yql_pq_gateway.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>

#include <util/generic/ptr.h>

namespace NFq::NRowDispatcher {

struct IActorFactory: public TThrRefBase {
    using TPtr = TIntrusivePtr<IActorFactory>;

    virtual NActors::TActorId RegisterTopicSession(const TString& readGroup, const TString& topicPath, const TString& endpoint,
        const TString& database, const TRowDispatcherSettings& config, const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
        NActors::TActorId rowDispatcherActorId, NActors::TActorId compileServiceActorId, ui32 partitionId, NYdb::TDriver driver,
        std::shared_ptr<NYdb::ICredentialsProviderFactory> credentialsProviderFactory, const ::NMonitoring::TDynamicCounterPtr& counters,
        const ::NMonitoring::TDynamicCounterPtr& countersRoot, const NYql::IPqStaticGateway::TPtr& pqGateway, ui64 maxBufferSize,
        bool enableStreamingQueriesCounters, NYql::NDq::IDqSchedulableWorkFactoryPtr workFactory) const = 0;
};

IActorFactory::TPtr CreateActorFactory();

}   // namespace NFq::NRowDispatcher
