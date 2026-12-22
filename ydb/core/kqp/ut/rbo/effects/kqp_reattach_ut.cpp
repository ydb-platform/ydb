#include "kqp_effects_helpers.h"
#include <ydb/core/kqp/ut/common/kqp_reattach_helpers.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(KqpReattachNewRbo) {
    Y_UNIT_TEST(ReattachDeliveryProblem) {
        auto settings = TKikimrSettings(NewRboAppConfig())
            .SetEnableScriptExecutionOperations(true)
            .SetUseRealThreads(false)
            .SetEnableDataShardVolatileTransactions(false);
        TEffectsKikimrRunner kikimr(settings);
        CheckReattachDeliveryProblem(kikimr);
    }
}

} // namespace NKikimr::NKqp
