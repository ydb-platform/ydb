#pragma once

#include <ydb/core/scheme_object_events/publisher/builder.h>

namespace NKikimr::NSchemeObjectEvents {

class TResourcePoolBuilder final : public IEventBuilder {
public:
    TBuildResult BuildEvent(const TSchemeTxCompletion& completion, TCoroContext& context) const override;
};

}
