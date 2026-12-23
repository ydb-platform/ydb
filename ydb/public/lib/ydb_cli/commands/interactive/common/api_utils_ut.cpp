#include "api_utils.h"

#include <library/cpp/testing/mock_server/server.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>

#include <util/generic/scope.h>
#include <util/string/builder.h>

#include <atomic>
#include <csignal>

namespace NYdb::NConsoleClient::NAi {

Y_UNIT_TEST_SUITE(THttpExecutorTests) {
    Y_UNIT_TEST(InterruptDuringProgressStartupSkipsRequest) {
        TPortManager ports;
        const auto port = ports.GetPort();
        std::atomic<bool> received = false;
        NMock::TMockServer server(port, [&] {
            received = true;
            return new NMock::TPong;
        });
        THttpExecutor executor(TStringBuilder() << "http://localhost:" << port << "/ping", "", TDuration::Seconds(5));

        const auto previous = std::signal(SIGINT, SIG_IGN);
        Y_DEFER { std::signal(SIGINT, previous); };

        const auto response = executor.Post("{}", [] { std::raise(SIGINT); });
        UNIT_ASSERT(response.Interrupted);
        UNIT_ASSERT(!received.load());
        UNIT_ASSERT(std::signal(SIGINT, SIG_IGN) == SIG_IGN);

        // Cancellation must not leak into the next turn.
        UNIT_ASSERT(executor.Post("{}").IsSuccess());
        UNIT_ASSERT(received.load());
    }
}

} // namespace NYdb::NConsoleClient::NAi
