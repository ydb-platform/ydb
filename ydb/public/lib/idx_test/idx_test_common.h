#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <optional>
#include <type_traits>

namespace NIdxTest {

bool IsAdditionalRetryStatus(NYdb::EStatus status);

template <typename TClient, typename TOperation>
NYdb::TStatus RetryWithSession(TClient& client, const TOperation& operation, NYdb::NRetry::TRetryOperationSettings settings = {}) {
    settings.MaxRetries(50);
    // At the SDK's default 64s ceiling, backoff alone can exceed the 600s table timeout.
    settings.SlowBackoffSettings(NYdb::NRetry::TBackoffSettings().Ceiling(3));

    std::optional<NYdb::TStatus> original;
    auto attempt = [&](TClient& target) -> NYdb::TStatus {
        original.reset();
        // Include session acquisition in the same retry policy and budget as the operation.
        typename TClient::TCreateSessionSettings create;
        auto session = target.GetSession(create.ClientTimeout(settings.GetSessionClientTimeout_)).ExtractValueSync();
        NYdb::TStatus status = session.IsSuccess() ? operation(session.GetSession()) : NYdb::TStatus(session);
        if (IsAdditionalRetryStatus(status.GetStatus())) {
            // Ask the SDK for fast backoff only for the selected errors. RetryUndefined
            // would also retry unexpected PRECONDITION_FAILED and skip CLIENT_CANCELLED.
            original = status;
            return NYdb::TStatus(NYdb::EStatus::UNAVAILABLE, {});
        }
        return status;
    };

    if constexpr (std::is_same_v<TClient, NYdb::NTable::TTableClient>) {
        auto status = client.RetryOperationSync(attempt, settings);
        return original.value_or(status);
    } else {
        auto status = client.RetryQuerySync(attempt, settings);
        return original.value_or(status);
    }
}

TMaybe<NYdb::NTable::TTableDescription> DescribeTable(const TString& tableName, NYdb::NTable::TTableClient client,
    NYdb::NTable::TDescribeTableSettings settings = {});

void EnsureSynchronousIndexesReady(const TString& tableName, const NYdb::NTable::TTableDescription& description);

}
