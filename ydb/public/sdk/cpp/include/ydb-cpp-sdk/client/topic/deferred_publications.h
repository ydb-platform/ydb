#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/deferred_publication_limits.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/request_settings.h>

#include <util/datetime/base.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace NYdb::inline Dev::NTopic {

constexpr size_t MaxExtPublicationIdLength = MaxDeferredPublishExtIdLength;

//! Settings for allocating a deferred publication.
struct TBeginPublicationSettings : public TOperationRequestSettings<TBeginPublicationSettings> {
    using TSelf = TBeginPublicationSettings;

    //! @fn TSelf& WriterIdentity(const std::optional<std::string>& value)
    //! Attaches an optional application-defined writer identity to the publication.
    FLUENT_SETTING_OPTIONAL(std::string, WriterIdentity);
};

//! Filters deferred publications returned by ListPublications().
struct TListPublicationsSettings : public TOperationRequestSettings<TListPublicationsSettings> {
    using TSelf = TListPublicationsSettings;

    //! @fn TSelf& WriterIdentity(const std::optional<std::string>& value)
    //! Filters publications to the supplied writer identity.
    FLUENT_SETTING_OPTIONAL(std::string, WriterIdentity);
};

//! Request settings for making a deferred publication visible.
struct TPublishSettings : public TOperationRequestSettings<TPublishSettings> {
    using TOperationRequestSettings<TPublishSettings>::TOperationRequestSettings;
};

//! Request settings for discarding a deferred publication.
struct TCancelPublicationSettings : public TOperationRequestSettings<TCancelPublicationSettings> {
    using TOperationRequestSettings<TCancelPublicationSettings>::TOperationRequestSettings;
};

//! Request settings for fetching deferred publication metadata.
struct TDescribePublicationSettings : public TOperationRequestSettings<TDescribePublicationSettings> {
    using TOperationRequestSettings<TDescribePublicationSettings>::TOperationRequestSettings;
};

//! Publication identifiers and writer identity returned by ListPublications().
struct TPublicationSummary {
    uint64_t IntPublicationId = 0;
    std::string ExtPublicationId;
    std::optional<std::string> WriterIdentity;
};

//! Topic and partitions targeted by a deferred publication.
struct TDestination {
    std::string TopicPath;
    std::vector<int64_t> PartitionIds;
};

//! Deferred publication metadata, including creation details and destinations.
struct TPublicationDescription {
    std::string ExtPublicationId;
    std::optional<std::string> WriterIdentity;
    TInstant CreatedAt;
    std::optional<std::string> CreatedBy;
    std::vector<TDestination> Destinations;
};

//! Outcome of allocating the publication and the resulting write handle.
struct TBeginPublicationResult : public TStatus {
    TBeginPublicationResult(TStatus&& status)
        : TStatus(std::move(status))
    {}

    TBeginPublicationResult(TStatus&& status, TDeferredPublication&& publication);

    //! Returns the publication information on success. Throws on an unsuccessful status.
    const TDeferredPublication& GetPublication() const;

    //! Returns the server-assigned publication identifier. Requires a successful result.
    uint64_t GetIntPublicationId() const;

private:
    TDeferredPublication Publication_;
};

//! Status of making a deferred publication visible.
struct TPublishResult : public TStatus {
    TPublishResult(TStatus&& status)
        : TStatus(std::move(status))
    {}
};

//! Status of cancelling a deferred publication.
struct TCancelPublicationResult : public TStatus {
    TCancelPublicationResult(TStatus&& status)
        : TStatus(std::move(status))
    {}
};

//! Status and publication summaries returned by ListPublications().
struct TListPublicationsResult : public TStatus {
    TListPublicationsResult(TStatus&& status)
        : TStatus(std::move(status))
    {}

    TListPublicationsResult(TStatus&& status, std::vector<TPublicationSummary>&& publications);

    //! Returns the matching publication summaries on success.
    const std::vector<TPublicationSummary>& GetPublications() const;

private:
    std::vector<TPublicationSummary> Publications_;
};

//! Status and metadata of a described deferred publication.
struct TDescribePublicationResult : public TStatus {
    TDescribePublicationResult(TStatus&& status)
        : TStatus(std::move(status))
    {}

    TDescribePublicationResult(TStatus&& status, TPublicationDescription&& publication);

    //! Returns the publication information on success. Throws on an unsuccessful status.
    const TPublicationDescription& GetPublication() const;

private:
    TPublicationDescription Publication_;
};

using TAsyncBeginPublicationResult = NThreading::TFuture<TBeginPublicationResult>;
using TAsyncPublishResult = NThreading::TFuture<TPublishResult>;
using TAsyncCancelPublicationResult = NThreading::TFuture<TCancelPublicationResult>;
using TAsyncListPublicationsResult = NThreading::TFuture<TListPublicationsResult>;
using TAsyncDescribePublicationResult = NThreading::TFuture<TDescribePublicationResult>;

//! Manages deferred topic writes. Attach the handle returned by BeginPublication()
//! to TWriteMessage::DeferredPublication() and call Publish() to make the writes visible.
//! Requires the server feature flag EnableTopicDeferredPublish for all publication requests and writes.
//! The feature flag defaults to false.
//! After queuing writes through IProducer, wait for a successful Flush() before calling Publish().
class TDeferredPublishClient {
    class TImpl;

public:
    TDeferredPublishClient(const TDriver& driver, const TCommonClientSettings& settings = TCommonClientSettings());

    //! Allocates a publication for a non-empty external ID and returns its write handle.
    TAsyncBeginPublicationResult BeginPublication(
        const std::string& extPublicationId,
        const TBeginPublicationSettings& settings = {});

    //! Makes a deferred publication visible. Waits for outstanding write acknowledgements tracked by this handle.
    TAsyncPublishResult Publish(
        const TDeferredPublication& publication,
        const TPublishSettings& settings = {});

    //! Discards a deferred publication. Waits for outstanding write acknowledgements tracked by this handle.
    //! Producer writes that are still queued can race with cancellation.
    //! If a write session aborts with unacknowledged writes during the wait, this returns SESSION_EXPIRED
    //! before sending the cancellation request. Use the same handle to retry cancellation.
    TAsyncCancelPublicationResult CancelPublication(
        const TDeferredPublication& publication,
        const TCancelPublicationSettings& settings = {});

    //! Lists deferred publications matching the supplied filter.
    TAsyncListPublicationsResult ListPublications(
        const TListPublicationsSettings& settings = {});

    //! Returns publication metadata and the destination partitions recorded by the server.
    TAsyncDescribePublicationResult DescribePublication(
        const TDeferredPublication& publication,
        const TDescribePublicationSettings& settings = {});

private:
    std::shared_ptr<TImpl> Impl_;
};

} // namespace NYdb::NTopic
