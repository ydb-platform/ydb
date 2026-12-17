#pragma once

#include "builder.h"

#include <ydb/core/protos/schemeshard/operations.pb.h>

#include <memory>
#include <unordered_map>

namespace NKikimr::NSchemeObjectEvents {

class TPublishDispatcher {
public:
    void RegisterBuilder(
        NKikimrSchemeOp::EOperationType operationType,
        std::shared_ptr<const IEventBuilder> builder);

    bool HasBuilder(NKikimrSchemeOp::EOperationType operationType) const;

    TBuildResult BuildEvent(const TSchemeTxCompletion& completion, TCoroContext& context) const;

private:
    std::unordered_map<NKikimrSchemeOp::EOperationType, std::shared_ptr<const IEventBuilder>> OperationToBuilder;
};

std::shared_ptr<const TPublishDispatcher> CreateDefaultPublishDispatcher();

}
