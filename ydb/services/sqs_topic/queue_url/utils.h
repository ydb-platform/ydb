#pragma once

#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/stream/output.h>
#include <util/system/types.h>

#include <expected>

namespace NKikimr::NSqsTopic {

    struct TRichQueueUrl {
        TString Database;
        TString TopicPath;
        TString Consumer;
        bool Fifo{};

        friend bool operator==(const TRichQueueUrl&, const TRichQueueUrl&) noexcept = default;
    };

    // Accepts a QueueUrl as we return it, and the same QueueUrl after an SDK collapsed "//" to "/".
    std::expected<TRichQueueUrl, TString> ParseQueueUrl(const TStringBuf queueUrl);
    // Accepts only the exact form written by PackQueueUrlPath.
    std::expected<TRichQueueUrl, TString> ParseQueueUrlPath(const TStringBuf path);

    // Some SDKs collapse "//" in a QueueUrl, so "/v1/5//Root/1/q/1/c" comes back as "/v1/5/Root/1/q/1/c".
    // The length still counts the lost slash, so it can be put back in front of the database and of an
    // absolute topic name. Any other path is returned unchanged.
    TString RestoreCollapsedSlashes(TStringBuf path);

    // Inverse of the Java SDK Apache transport rewrite that replaces every "//" with "/%2F".
    // A QueueUrl for an absolute topic name has a second "//" before the topic.
    TString UndoJavaSdkDoubleSlash(TStringBuf path);

    // Repeated and trailing slashes of the topic path are dropped: they do not change the topic, but
    // RestoreCollapsedSlashes can put back only a leading slash.
    TString PackQueueUrlPath(const TRichQueueUrl& queueUrl);

    // Public SQS QueueUrl prefix: scheme://host[:port] without a trailing slash.
    // If requestEndpoint is set (from the incoming HTTP request), it is used as-is.
    // Otherwise scheme://fallbackHost[:httpProxyPort], where scheme is https iff secure.
    // Port 0 omits :port so the URL is not scheme://host:0.
    TString MakeQueueUrlEndpoint(TStringBuf requestEndpoint, TStringBuf fallbackHost, ui16 httpProxyPort, bool secure = true);
    TString MakeQueueUrl(const TRichQueueUrl& queueUrl, TStringBuf requestEndpoint, TStringBuf fallbackHost, ui16 httpProxyPort, bool secure = true);

    void WriteLengthDelimitedString(IOutputStream& os, TStringBuf value);
} // namespace NKikimr::NSqsTopic
