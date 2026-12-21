#include <ydb/core/control/lib/immediate_control_board_wrapper.h>

namespace NKikimr::NKqp {

bool IsEnabledReadsMerge();

<<<<<<< HEAD
=======
// The calls below are for unittests only
void SetMaxTaskSize(ui64 size);
ui64 GetMaxTaskSize();
void SetMaxStartKqpTasksRequestSize(ui64 size);
ui64 GetMaxStartKqpTasksRequestSize();

>>>>>>> 9b3111a8a26 (Limit TEvStartKqpTasksRequest size (#64028))
} // namespace NKikimr::NKqp
