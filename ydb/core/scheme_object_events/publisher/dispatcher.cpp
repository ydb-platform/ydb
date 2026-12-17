#include "dispatcher.h"

#include "builders/login_builder.h"
#include "builders/move_table_builder.h"
#include "builders/resource_pool_builder.h"

#include <util/string/builder.h>
#include <util/system/yassert.h>

namespace NKikimr::NSchemeObjectEvents {

void TPublishDispatcher::RegisterBuilder(
    NKikimrSchemeOp::EOperationType operationType,
    std::shared_ptr<const IEventBuilder> builder)
{
    Y_ABORT_UNLESS(builder != nullptr);
    OperationToBuilder[operationType] = std::move(builder);
}

bool TPublishDispatcher::HasBuilder(NKikimrSchemeOp::EOperationType operationType) const {
    return OperationToBuilder.contains(operationType);
}

TBuildResult TPublishDispatcher::BuildEvent(
    const TSchemeTxCompletion& completion,
    TCoroContext& context) const
{
    const auto found = OperationToBuilder.find(completion.OperationType);
    if (found == OperationToBuilder.end()) {
        return TSkip{
            .Reason = TStringBuilder()
                << "No builder registered for operation "
                << NKikimrSchemeOp::EOperationType_Name(completion.OperationType),
        };
    }
    return found->second->BuildEvent(completion, context);
}

std::shared_ptr<const TPublishDispatcher> CreateDefaultPublishDispatcher() {
    auto dispatcher = std::make_shared<TPublishDispatcher>();
    auto resourcePoolBuilder = std::make_shared<TResourcePoolBuilder>();
    dispatcher->RegisterBuilder(NKikimrSchemeOp::ESchemeOpCreateResourcePool, resourcePoolBuilder);
    dispatcher->RegisterBuilder(NKikimrSchemeOp::ESchemeOpAlterResourcePool, resourcePoolBuilder);
    dispatcher->RegisterBuilder(NKikimrSchemeOp::ESchemeOpMoveTable, std::make_shared<TMoveTableBuilder>());
    dispatcher->RegisterBuilder(NKikimrSchemeOp::ESchemeOpAlterLogin, std::make_shared<TLoginBuilder>());
    return dispatcher;
}

}
