#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>

#include <util/generic/noncopyable.h>

namespace NYdb::NTests {

class TScopedDriver final : public TDriver, private TNonCopyable {
public:
    using TDriver::TDriver;

    ~TScopedDriver() {
        // A ready future does not guarantee that the callback has released its client.
        Stop(true);
    }
};

} // namespace NYdb::NTests
