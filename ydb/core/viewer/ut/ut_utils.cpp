#include "ut_utils.h"

#include <util/datetime/base.h>
#include <util/system/datetime.h>

namespace NKikimr::NViewerTests {

void WaitForHttpReady(TKeepAliveHttpClient& client) {
    const auto deadline = TInstant::Now() + TDuration::Seconds(10);
    for (;;) {
        TStringStream responseStream;
        const auto status = client.DoGet("/viewer/capabilities", &responseStream);
        if (status == HTTP_OK) {
            return;
        }
        if (TInstant::Now() >= deadline) {
            UNIT_ASSERT_VALUES_EQUAL_C(status, HTTP_OK, "Viewer readiness check timed out");
        }
        Sleep(TDuration::MilliSeconds(20));
    }
}

} // namespace NKikimr::NViewerTests

