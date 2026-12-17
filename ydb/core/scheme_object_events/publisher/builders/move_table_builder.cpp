#include "move_table_builder.h"

namespace NKikimr::NSchemeObjectEvents {

TBuildResult TMoveTableBuilder::BuildEvent(
    const TSchemeTxCompletion& completion,
    TCoroContext& context) const
{
    Y_UNUSED(context);

    if (!completion.Source.has_value() || completion.Source->Path.empty() || completion.Target.Path.empty()) {
        return TError{
            .Reason = "MoveTable completion requires non-empty Source and Target paths",
            .Retriable = false,
        };
    }

    NKikimrSchemeObjectEvents::TTableMoved payload;
    payload.SetSourcePath(completion.Source->Path);
    payload.SetTargetPath(completion.Target.Path);
    return BuildEventEnvelope(completion, std::move(payload));
}

}
