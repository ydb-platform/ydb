#include "s3_mock.h"

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/xml/document/xml-document.h>

#include <util/generic/xrange.h>
#include <util/random/shuffle.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/join.h>
#include <util/string/printf.h>
#include <util/system/env.h>

namespace NKikimr {
namespace NWrappers {
namespace NTestHelpers {

namespace {

// Enable HTTP traffic diagnostics without rebuilding the tests.
const bool ENABLE_S3_MOCK_LOG = GetEnv("ENABLE_S3_MOCK_LOG") == "1";

}

TS3Mock::TSettings::TSettings()
    : CorruptETags(false)
    , RejectUploadParts(false)
    , PartialReadFailures(0)
{
}

TS3Mock::TSettings::TSettings(ui16 port)
    : HttpOptions(THttpServer::TOptions(port).SetThreads(1))
    , CorruptETags(false)
    , RejectUploadParts(false)
    , PartialReadFailures(0)
{
}

TS3Mock::TSettings& TS3Mock::TSettings::WithHttpOptions(const THttpServer::TOptions& opts) {
    HttpOptions = opts;
    return *this;
}

TS3Mock::TSettings& TS3Mock::TSettings::WithCorruptETags(bool value) {
    CorruptETags = value;
    return *this;
}

TS3Mock::TSettings& TS3Mock::TSettings::WithRejectUploadParts(bool value) {
    RejectUploadParts = value;
    return *this;
}

TS3Mock::TSettings& TS3Mock::TSettings::WithPartialReadFailure(TString path, ui32 count) {
    PartialReadPath = std::move(path);
    PartialReadFailures = count;
    return *this;
}

TS3Mock::TRequest::EMethod TS3Mock::TRequest::ParseMethod(const char* str) {
    if (strnicmp(str, "HEAD", 4) == 0) {
        return EMethod::Head;
    } else if (strnicmp(str, "GET", 3) == 0) {
        return EMethod::Get;
    } else if (strnicmp(str, "PUT", 3) == 0) {
        return EMethod::Put;
    } else if (strnicmp(str, "POST", 4) == 0) {
        return EMethod::Post;
    } else if (strnicmp(str, "PATCH", 5) == 0) {
        return EMethod::Patch;
    } else if (strnicmp(str, "DELETE", 6) == 0) {
        return EMethod::Delete;
    }
    return EMethod::NotImplemented;
}

bool TS3Mock::TRequest::TryParseRange(TStringBuf str, std::pair<ui32, ui32>& range) {
    if (!str.SkipPrefix("bytes=")) {
        return false;
    }

    ui32 start;
    if (!TryFromString(str.NextTok('-'), start)) {
        return false;
    }

    ui32 end;
    if (!TryFromString(str, end)) {
        return false;
    }

    range = std::make_pair(start, end);
    return true;
}

bool TS3Mock::TRequest::HttpBadRequest(const TReplyParams& params, const TString& error) {
    Cerr << "S3_MOCK::HttpBadRequest: " << error << Endl;
    params.Output << "HTTP/1.1 400 Bad request\r\n\r\n";
    params.Output << error;
    return true;
}

bool TS3Mock::TRequest::HttpNotFound(const TReplyParams& params, const TString& errorCode) {
    params.Output << "HTTP/1.1 404 Not found\r\n\r\n";
    params.Output << Sprintf(R"(
        <?xml version="1.0" encoding="UTF-8"?>
        <Error>
          <Code>%s</Code>
        </Error>
    )", errorCode.c_str());
    return true;
}

bool TS3Mock::TRequest::HttpNotImplemented(const TReplyParams& params) {
    params.Output << "HTTP/1.1 501 Not Implemented\r\n\r\n";
    return true;
}

void TS3Mock::TRequest::MaybeContinue(const TReplyParams& params) {
    if (params.Input.HasExpect100Continue()) {
        params.Output.SendContinue();
    }
}

bool TS3Mock::TRequest::HttpServeRead(const TReplyParams& params, EMethod method, const TStringBuf path) {
    const TStringBuf content = Parent->Data.at(path);
    if (ENABLE_S3_MOCK_LOG) {
        Cerr << "S3_MOCK::HttpServeRead: " << path << " / " << content.size() << Endl;
    }
    std::pair<ui32, ui32> range(0, content.size() ? content.size() - 1 : 0);
    const auto* rangeHeader = params.Input.Headers().FindHeader("Range");
    if (rangeHeader) {
        if (!TryParseRange(rangeHeader->Value(), range)) {
            return HttpBadRequest(params, "Invalid range");
        }
        if (range.first > range.second) {
            return HttpBadRequest(params, "Invalid range borders (from > to)");
        }
    }
    if (range.second >= content.size() && content.size()) {
        return HttpBadRequest(params, "Invalid range right border");
    }

    TString etag = MD5::Data(content);
    if (Parent->Settings.CorruptETags) {
        ShuffleRange(etag);
    }

    params.Output << (rangeHeader ? "HTTP/1.1 206 Partial Content\r\n" : "HTTP/1.1 200 Ok\r\n");
    THttpHeaders headers;
    headers.AddHeader("ETag", etag);

    if (method == EMethod::Get) {
        const size_t responseSize = range.second - range.first + 1;
        const bool failPartialRead = Parent->ShouldFailPartialRead(path);
        headers.AddHeader("Content-Length", responseSize);
        headers.AddHeader("Content-Type", "application/octet-stream");
        if (rangeHeader) {
            headers.AddHeader("Accept-Ranges", "bytes");
            headers.AddHeader("Content-Range", "bytes " + ::ToString(range.first) + "-" + ToString(range.second) + "/" + ::ToString(content.size()));
        }
        if (failPartialRead) {
            params.Output.EnableKeepAlive(false);
            headers.AddHeader("Connection", "close");
        }
        headers.OutTo(&params.Output);
        params.Output << "\r\n";
        params.Output << content.SubStr(range.first, failPartialRead ? responseSize / 2 : responseSize);
        if (failPartialRead) {
            params.Output.Finish();
            return true;
        }
    } else {
        headers.AddHeader("Content-Length", content.size());
        headers.OutTo(&params.Output);
        params.Output << "\r\n";
    }
    params.Output.Flush();

    return true;
}

TString BuildContentXML(const TString& path, size_t size) {
    return Sprintf(R"(
                <Contents>
                    <Key>%s</Key>
                    <Size>%zu</Size>
                </Contents>
        )", path.c_str(), size);
}

TString BuildContentListXML(const TVector<std::pair<TString, size_t>>& objects) {
    TString result;
    for (const auto& [path, size] : objects) {
        result += BuildContentXML(path, size);
    }
    return result;
}

TString BuildListObjectsXML(const TVector<std::pair<TString, size_t>>& objects, const TStringBuf bucketName) {
    return Sprintf(R"(<?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Name>%s</Name>
                <IsTruncated>false</IsTruncated>
                <MaxKeys>%zu</MaxKeys>
                <KeyCount>%zu</KeyCount>
                %s
            </ListBucketResult>
        )", TString(bucketName).c_str(), objects.size(), objects.size(), BuildContentListXML(objects).c_str());
}

bool TS3Mock::TRequest::HttpServeList(const TReplyParams& params, TStringBuf bucketName, const TString& prefix) {
    if (ENABLE_S3_MOCK_LOG) {
        Cerr << "S3_MOCK::HttpServeList: " << prefix << Endl;
    }
    params.Output << "HTTP/1.1 200 Ok\r\n";
    THttpHeaders headers;

    TVector<std::pair<TString, size_t>> objects;
    TString bucketPrefix(bucketName);
    if (!bucketPrefix.EndsWith('/')) {
        bucketPrefix += '/';
    }
    const TString keyPrefix = TStringBuilder() << bucketPrefix << prefix;
    for (const auto& [key, value] : Parent->Data) {
        if (key.StartsWith(keyPrefix)) {
            objects.emplace_back(key.substr(bucketPrefix.size()), value.size());
        }
    }

    TString xml = BuildListObjectsXML(objects, bucketName);

    headers.AddHeader("Content-Type", "application/xml");
    headers.AddHeader("Content-Length", xml.length());
    headers.OutTo(&params.Output);

    params.Output << "\r\n";
    params.Output << xml;
    params.Output.Flush();

    return true;
}

bool TS3Mock::TRequest::HttpServeWrite(const TReplyParams& params, TStringBuf path, const TCgiParameters& queryParams) {
    TString content;
    ui64 length = 0;

    if (params.Input.GetContentLength(length)) {
        content = TString::Uninitialized(length);
        params.Input.Load(content.Detach(), length);
    } else {
        content = params.Input.ReadAll();
    }
    if (ENABLE_S3_MOCK_LOG) {
        Cerr << "S3_MOCK::HttpServeWrite: " << path << " / " << queryParams.Print() << " / " << length << Endl;
    }

    TString etag = MD5::Data(content);

    if (!queryParams) {
        Parent->Data[path] = std::move(content);
    } else {
        if (!queryParams.Has("uploadId") || !queryParams.Has("partNumber")) {
            return HttpBadRequest(params, "'uploadId' & 'partNumber' must be specified");
        }

        auto it = Parent->MultipartUploads.find(std::make_pair(path, queryParams.Get("uploadId")));
        if (it == Parent->MultipartUploads.end()) {
            return HttpNotFound(params, "NoSuchUpload");
        }

        size_t partNumber = 0;
        if (!TryFromString(queryParams.Get("partNumber"), partNumber) || !partNumber) {
            return HttpBadRequest(params, "Invalid partNumber");
        }

        if (Parent->Settings.RejectUploadParts) {
            return HttpBadRequest(params, "Reject");
        }

        auto& parts = it->second;
        if (parts.size() < partNumber) {
            parts.resize(partNumber);
        }

        const auto* sourceHeader = params.Input.Headers().FindHeader("x-amz-copy-source");
        if (sourceHeader) {
            const auto* sourceRangeHeader = params.Input.Headers().FindHeader("x-amz-copy-source-range");
            if (!sourceRangeHeader) {
                return HttpBadRequest(params, "Invalid range");
            }

            std::pair<ui32, ui32> range(0, 0);
            if (!TryParseRange(sourceRangeHeader->Value(), range)) {
                return HttpBadRequest(params, "Invalid range");
            }

            const auto* source = Parent->Data.FindPtr(sourceHeader->Value());
            if (!source) {
                return HttpBadRequest(params, "Invalid source");
            }

            if (source->size() < range.first + range.second) {
                return HttpBadRequest(params, "Range is outside of source");
            }

            const auto part = source->substr(range.first, range.second);

            parts[partNumber - 1] = part;
            etag = MD5::Data(part);

            params.Output << "HTTP/1.1 200 Ok\r\n";
            THttpHeaders headers;
            headers.AddHeader("x-amz-id-2", "LriYPLdmOdAiIfgSm/F1YsViT1LW94/xUQxMsF7xiEb1a0wiIOIxl+zbwZ163pt7");
            headers.AddHeader("x-amz-request-id", "0A49CE4060975EAC");
            headers.OutTo(&params.Output);
            params.Output << Sprintf(R"(
                <CopyPartResult>
                    <ETag>%s</ETag>
                    <LastModified>2011-04-11T20:34:56.000Z</LastModified>
                </CopyPartResult>
            )", etag.c_str());

            params.Output.Flush();

            return true;
        } else {
            parts[partNumber - 1] = std::move(content);
        }
    }

    params.Output << "HTTP/1.1 200 Ok\r\n";
    THttpHeaders headers;
    headers.AddHeader("x-amz-id-2", "LriYPLdmOdAiIfgSm/F1YsViT1LW94/xUQxMsF7xiEb1a0wiIOIxl+zbwZ163pt7");
    headers.AddHeader("x-amz-request-id", "0A49CE4060975EAC");
    headers.AddHeader("ETag", etag);
    headers.OutTo(&params.Output);
    params.Output << "\r\n";
    params.Output.Flush();

    return true;
}

bool TS3Mock::TRequest::HttpServeAction(const TReplyParams& params, EMethod method, TStringBuf path, const TCgiParameters& queryParams) {
    if (ENABLE_S3_MOCK_LOG) {
        Cerr << "S3_MOCK::HttpServeAction: " << (ui32)method << " / " << path << " / " << queryParams.Print() << Endl;
    }
    if (method == EMethod::Post && queryParams.Has("delete")) {
        const NXml::TDocument request(params.Input.ReadAll(), NXml::TDocument::String);
        NXml::TDocument response("DeleteResult", NXml::TDocument::RootName);
        const auto quiet = request.Root().FirstChild("Quiet");
        const bool reportDeleted = quiet.IsNull() || quiet.Value<TString>() != "true";
        const TString bucketPath = path.EndsWith('/') ? TString(path) : TStringBuilder() << path << '/';
        for (auto object = request.Root().FirstChild("Object"); !object.IsNull(); object = object.NextSibling("Object")) {
            const auto keyNode = object.FirstChild("Key");
            if (keyNode.IsNull()) {
                return HttpBadRequest(params, "Missing object key");
            }
            const TString key = keyNode.Value<TString>();
            Parent->Data.erase(bucketPath + key);
            if (reportDeleted) {
                response.Root().AddChild("Deleted").AddChild("Key", key);
            }
        }
        const TString body = response.ToString();
        THttpHeaders headers;
        headers.AddHeader("Content-Type", "application/xml");
        headers.AddHeader("Content-Length", body.size());
        params.Output << "HTTP/1.1 200 Ok\r\n";
        headers.OutTo(&params.Output);
        params.Output << "\r\n" << body;
        params.Output.Flush();
    } else if (queryParams.Has("uploads")) {
        const int uploadId = Parent->NextUploadId++;
        Parent->MultipartUploads[std::make_pair(path, ToString(uploadId))] = {};

        params.Output << "HTTP/1.1 200 Ok\r\n\r\n";
        params.Output << Sprintf(R"(
            <?xml version="1.0" encoding="UTF-8"?>
            <InitiateMultipartUploadResult>
              <Key>%s</Key>
              <UploadId>%i</UploadId>
            </InitiateMultipartUploadResult>
        )", TString(path.After('/')).c_str(), uploadId);
    } else if (queryParams.Has("uploadId")) {
        auto it = Parent->MultipartUploads.find(std::make_pair(path, queryParams.Get("uploadId")));
        if (it == Parent->MultipartUploads.end()) {
            return HttpNotFound(params, "NoSuchUpload");
        }

        if (method == EMethod::Post) {
            NXml::TDocument request(params.Input.ReadAll(), NXml::TDocument::String);
            TVector<TString> etags;

            auto part = request.Root().FirstChild("Part");
            while (!part.IsNull()) {
                auto partNumberNode = part.FirstChild("PartNumber");
                if (partNumberNode.IsNull()) {
                    return HttpBadRequest(params, "Invalid request");
                }

                const ui32 partNumber = partNumberNode.Value<ui32>();
                if (etags.size() < partNumber) {
                    etags.resize(partNumber);
                }

                auto etagNode = part.FirstChild("ETag");
                if (etagNode.IsNull()) {
                    return HttpBadRequest(params, "Invalid request");
                }

                etags[partNumber - 1] = etagNode.Value<TString>();
                part = part.NextSibling("Part");
            }

            if (etags.size() != it->second.size()) {
                return HttpBadRequest(params,
                    "<Error><Code>InvalidPart</Code><Message>Invalid part count</Message></Error>");
            }

            for (auto i : xrange(etags.size())) {
                if (etags.at(i) != MD5::Data(it->second.at(i))) {
                    return HttpBadRequest(params,
                        "<Error><Code>InvalidPart</Code><Message>Invalid part</Message></Error>");
                }
            }

            Parent->Data[path] = JoinSeq("", it->second);
            Parent->MultipartUploads.erase(it);

            const TString etag = MD5::Data(Parent->Data[path]);

            params.Output << "HTTP/1.1 200 Ok\r\n\r\n";
            params.Output << Sprintf(R"(
                <?xml version="1.0" encoding="UTF-8"?>
                <CompleteMultipartUploadResult>
                  <Key>%s</Key>
                  <ETag>%s</ETag>
                </CompleteMultipartUploadResult>
            )", TString(path.After('/')).c_str(), etag.c_str());
        } else if (method == EMethod::Delete) {
            Parent->MultipartUploads.erase(it);
            params.Output << "HTTP/1.1 204 Ok\r\n\r\n";
        } else {
            return HttpBadRequest(params);
        }
    } else if (method == EMethod::Delete && Parent->Data.contains(path)) {
        Parent->Data.erase(path);
        params.Output << "HTTP/1.1 204 Ok\r\n\r\n";
    } else {
        return HttpBadRequest(params);
    }

    return true;
}

TS3Mock::TRequest::TRequest(TS3Mock* parent)
    : Parent(parent)
{
}

bool TS3Mock::TRequest::DoReply(const TReplyParams& params) {
    TStringBuf requestString(RequestString);
    TStringBuf methodStr = requestString.NextTok(' ');
    TStringBuf uriStr = requestString.NextTok(' ');

    if (ENABLE_S3_MOCK_LOG) {
        Cerr << "REQUEST: " << params.Input.FirstLine() << Endl;
        Cerr << "HEADERS: " << Endl;
        for (auto&& i : params.Input.Headers()) {
            Cerr << i.Name() << ": " << i.Value() << Endl;
        }
    }

    if (!methodStr.IsInited() || !uriStr.IsInited()) {
        return HttpBadRequest(params);
    }

    const EMethod method = ParseMethod(methodStr.data());
    TStringBuf pathStr = uriStr.NextTok('?');

    TCgiParameters queryParams;
    queryParams.ScanAddAll(uriStr);

    TString hooked;
    if (Parent->Settings.ErrorResponseWithHeaders) {
        hooked = Parent->Settings.ErrorResponseWithHeaders(methodStr, pathStr, params.Input.Headers());
    }
    if (!hooked && Parent->Settings.ErrorResponse) {
        hooked = Parent->Settings.ErrorResponse(methodStr, pathStr);
    }
    if (hooked) {
        MaybeContinue(params);
        if (params.Input.HasContent()) {
            params.Input.ReadAll();
        }

        params.Output.EnableKeepAlive(false);
        params.Output << hooked;
        params.Output.Flush();
        return true;
    }

    // With several server threads the stored objects are shared; the error hook above stays outside so it may block.
    const auto guard = Guard(Parent->Lock);
    switch (method) {
    case EMethod::NotImplemented:
        return HttpNotImplemented(params);

    case EMethod::Head:
    case EMethod::Get:
        if (queryParams.Has("prefix")) {
            return HttpServeList(params, pathStr == "/" ? "" : pathStr, queryParams.Get("prefix"));
        } else if (Parent->Data.contains(pathStr)) {
            return HttpServeRead(params, method, pathStr);
        } else {
            return HttpNotFound(params, "NoSuchKey");
        }
        break;

    case EMethod::Put:
        MaybeContinue(params);
        return HttpServeWrite(params, pathStr, queryParams);

    case EMethod::Post:
    case EMethod::Delete:
        MaybeContinue(params);
        return HttpServeAction(params, method, pathStr, queryParams);

    case EMethod::Patch:
        MaybeContinue(params);
        return HttpNotImplemented(params);
    }
}

bool TS3Mock::Start() {
    return HttpServer.Start();
}

const char* TS3Mock::GetError() {
    return HttpServer.GetError();
}

TS3Mock::TS3Mock(const TSettings& settings)
    : Settings(settings)
    , PartialReadFailuresLeft(settings.PartialReadFailures)
    , HttpServer(this, settings.HttpOptions)
{
}

TS3Mock::TS3Mock(THashMap<TString, TString>&& data, const TSettings& settings)
    : Settings(settings)
    , Data(std::move(data))
    , PartialReadFailuresLeft(settings.PartialReadFailures)
    , HttpServer(this, settings.HttpOptions)
{
}

TS3Mock::TS3Mock(const THashMap<TString, TString>& data, const TSettings& settings)
    : Settings(settings)
    , Data(data)
    , PartialReadFailuresLeft(settings.PartialReadFailures)
    , HttpServer(this, settings.HttpOptions)
{
}

bool TS3Mock::ShouldFailPartialRead(TStringBuf path) {
    if (path != Settings.PartialReadPath) {
        return false;
    }

    ++PartialReadRequestCount;

    ui32 failuresLeft = PartialReadFailuresLeft.load();
    while (failuresLeft) {
        if (PartialReadFailuresLeft.compare_exchange_weak(failuresLeft, failuresLeft - 1)) {
            ++PartialReadFailureCount;
            return true;
        }
    }
    return false;
}

TClientRequest* TS3Mock::CreateClient() {
    return new TRequest(this);
}

} // NTestHelpers
} // NWrappers
} // NKikimr
