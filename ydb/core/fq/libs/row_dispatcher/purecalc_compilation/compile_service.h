#pragma once

#include <ydb/core/fq/libs/row_dispatcher/common/row_dispatcher_settings.h>

#include <ydb/library/actors/core/actor.h>

#include <memory>

namespace NFq::NRowDispatcher {

struct TPurecalcProgramFactories;

// Construct before starting threads that use the YQL runtime.
class TPurecalcCompileServiceFactory {
public:
    TPurecalcCompileServiceFactory();

    NActors::IActor* Create(const TRowDispatcherSettings::TCompileServiceSettings& config, NMonitoring::TDynamicCounterPtr counters) const;

private:
    const std::shared_ptr<const TPurecalcProgramFactories> ProgramFactories;
};

}   // namespace NFq::NRowDispatcher
