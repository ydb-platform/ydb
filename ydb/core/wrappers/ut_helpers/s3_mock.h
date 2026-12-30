#pragma once

#include "backup_mock.h"

#include <library/cpp/http/server/http.h>
#include <library/cpp/cgiparam/cgiparam.h>

#include <util/stream/str.h>
#include <util/system/guard.h>
#include <util/system/mutex.h>

#include <atomic>
#include <functional>

#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr {
namespace NWrappers {
namespace NTestHelpers {

class TS3Mock: public TBackupMock, public THttpServer::ICallBack {
public:
    struct TSettings {
        THttpServer::TOptions HttpOptions;
        bool CorruptETags;
        bool RejectUploadParts;
        TString PartialReadPath;
        ui32 PartialReadFailures;
        std::function<TString(TStringBuf method, TStringBuf path)> ErrorResponse;
        // As ErrorResponse, with the request headers (for example, to tell credentials apart).
        std::function<TString(TStringBuf method, TStringBuf path, const THttpHeaders& headers)> ErrorResponseWithHeaders;

        TSettings();
        explicit TSettings(ui16 port);

        TSettings& WithHttpOptions(const THttpServer::TOptions& opts);
        TSettings& WithCorruptETags(bool value);
        TSettings& WithRejectUploadParts(bool value);
        TSettings& WithPartialReadFailure(TString path, ui32 count = 1);

    }; // TSettings

private:
    class TRequest: public TRequestReplier {
        // Built under the lock and written to the socket after it is released.
        struct TMockReply {
            const THttpInput& Input;
            TString Body;
            TString Data;
            TStringOutput Output{Data};
            bool Close = false;

            explicit TMockReply(const THttpInput& input)
                : Input(input)
            {
            }
        };

        enum class EMethod {
            NotImplemented,
            Head,
            Get,
            Put,
            Post,
            Patch,
            Delete,
        };

        static EMethod ParseMethod(const char* str);
        static bool TryParseRange(TStringBuf str, std::pair<ui32, ui32>& range);

        bool HttpBadRequest(TMockReply& params, const TString& error = {});
        bool HttpNotFound(TMockReply& params, const TString& errorCode = {});
        bool HttpNotImplemented(TMockReply& params);
        void MaybeContinue(const TReplyParams& params);
        bool HttpServeRead(TMockReply& params, EMethod method, const TStringBuf path);
        bool HttpServeList(TMockReply& params, TStringBuf bucketName, const TString& prefix);
        bool HttpServeWrite(TMockReply& params, TStringBuf path, const TCgiParameters& queryParams);
        bool HttpServeAction(TMockReply& params, EMethod method, TStringBuf path, const TCgiParameters& queryParams);
        bool Serve(TMockReply& params, EMethod method, TStringBuf path, const TCgiParameters& queryParams);

    public:
        explicit TRequest(TS3Mock* parent);

        bool DoReply(const TReplyParams& params) override;

    private:
        TS3Mock* const Parent;

    }; // TRequest

public:
    explicit TS3Mock(const TSettings& settings = {});
    explicit TS3Mock(THashMap<TString, TString>&& data, const TSettings& settings = {});
    explicit TS3Mock(const THashMap<TString, TString>& data, const TSettings& settings = {});

    TClientRequest* CreateClient() override;
    bool Start();
    const char* GetError();

    const THashMap<TString, TString>& GetData() const override { return Data; }
    THashMap<TString, TString>& GetData() override { return Data; }

    ui32 GetPartialReadRequestCount() const { return PartialReadRequestCount.load(); }
    ui32 GetPartialReadFailureCount() const { return PartialReadFailureCount.load(); }

private:
    bool ShouldFailPartialRead(TStringBuf path);

    const TSettings Settings;
    TMutex Lock;
    THashMap<TString, TString> Data;

    std::atomic<ui32> PartialReadFailuresLeft;
    std::atomic<ui32> PartialReadRequestCount = 0;
    std::atomic<ui32> PartialReadFailureCount = 0;

    int NextUploadId = 1;
    THashMap<std::pair<TString, TString>, TVector<TString>> MultipartUploads;
    THttpServer HttpServer;

}; // TS3Mock

} // NTestHelpers
} // NWrappers
} // NKikimr
