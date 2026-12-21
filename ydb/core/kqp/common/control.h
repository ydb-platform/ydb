#include <ydb/core/control/lib/immediate_control_board_wrapper.h>

namespace NKikimr::NKqp {

bool IsEnabledReadsMerge();

// For unit tests only.
void SetMaxStartKqpTasksRequestSize(ui64 size);
ui64 GetMaxStartKqpTasksRequestSize();

} // namespace NKikimr::NKqp
