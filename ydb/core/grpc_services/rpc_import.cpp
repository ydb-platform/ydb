#include "service_import.h"
#include "grpc_request_proxy.h"
#include "rpc_import_base.h"
#include "rpc_calls.h"
#include "rpc_operation_request_base.h"
#include "fs_path_validation.h"

#include <ydb/public/api/protos/ydb_import.pb.h>

#include <ydb/core/backup/common/feature_flags.h>
#include <ydb/core/backup/regexp/regexp.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/tx/schemeshard/schemeshard_import.h>

#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/regex/pcre/regexp.h>

#include <util/folder/path.h>
#include <util/generic/ptr.h>
#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr {
namespace NGRpcService {

using namespace NActors;
using namespace NSchemeShard;
using namespace NKikimrIssues;
using namespace Ydb;

using TEvImportFromS3Request = TGrpcRequestOperationCall<Ydb::Import::ImportFromS3Request,
    Ydb::Import::ImportFromS3Response>;
using TEvImportFromFsRequest = TGrpcRequestOperationCall<Ydb::Import::ImportFromFsRequest,
    Ydb::Import::ImportFromFsResponse>;

template <typename TEvRequest>
struct TImportTraits;

template <>
struct TImportTraits<TEvImportFromS3Request> {
    using TSettings = Ydb::Import::ImportFromS3Settings;
    using TItem = TSettings::Item;
    static constexpr TStringBuf SourcePathName = "source prefix";

    static const TString& GetCommonSourcePath(const TSettings& settings) {
        return settings.source_prefix();
    }

    static const TString& GetSourcePath(const TItem& item) {
        return item.source_prefix();
    }

    static bool IsEmptyItem(const TItem& item) {
        return item.source_prefix().empty() && item.source_path().empty() && item.destination_path().empty();
    }
};

template <>
struct TImportTraits<TEvImportFromFsRequest> {
    using TSettings = Ydb::Import::ImportFromFsSettings;
    using TItem = TSettings::Item;
    static constexpr TStringBuf SourcePathName = "source path";

    static const TString& GetCommonSourcePath(const TSettings& settings) {
        return settings.base_path();
    }

    static const TString& GetSourcePath(const TItem& item) {
        return item.source_path();
    }

    static bool IsEmptyItem(const TItem& item) {
        return item.source_path().empty() && item.destination_path().empty() && item.source_path_db().empty();
    }
};

template <typename TDerived, typename TEvRequest>
class TImportRPC: public TRpcOperationRequestActor<TDerived, TEvRequest, true>, public TImportConv {
    static constexpr bool IsS3Import = std::is_same_v<TEvRequest, TEvImportFromS3Request>;
    static constexpr bool IsFsImport = std::is_same_v<TEvRequest, TEvImportFromFsRequest>;
    using TTraits = TImportTraits<TEvRequest>;

    TStringBuf GetLogPrefix() const override {
        return "[CreateImport]";
    }

    IEventBase* MakeRequest() override {
        const auto& request = *(this->GetProtoRequest());

        auto ev = MakeHolder<TEvImport::TEvCreateImportRequest>();
        ev->Record.SetTxId(this->TxId);
        ev->Record.SetDatabaseName(this->GetDatabaseName());
        if (this->UserToken) {
            ev->Record.SetUserSID(this->UserToken->GetUserSID());
            ev->Record.SetSanitizedToken(this->UserToken->GetSanitizedToken());
        }
        ev->Record.SetPeerName(this->Request->GetPeerName());
        ev->Record.SetCanRestoreRateLimiterMetering(IsAdministrator(AppData(), this->UserToken.Get()));

        auto& createImport = *ev->Record.MutableRequest();
        createImport.MutableOperationParams()->CopyFrom(request.operation_params());
        if constexpr (IsS3Import) {
            auto* s3Settings = createImport.MutableImportFromS3Settings();
            s3Settings->CopyFrom(request.settings());
            s3Settings->set_destination_path(
                this->Request->NormalizePath(s3Settings->destination_path(), {}));
            for (auto& item : *s3Settings->mutable_items()) {
                item.set_destination_path(
                    this->Request->NormalizePath(item.destination_path(), request.settings().destination_path()));
            }
        }
        if constexpr (IsFsImport) {
            auto* fsSettings = createImport.MutableImportFromFsSettings();
            fsSettings->CopyFrom(request.settings());
            fsSettings->set_base_path(StripTrailingSlashes(fsSettings->base_path()));
            fsSettings->set_destination_path(
                this->Request->NormalizePath(fsSettings->destination_path(), {}));
            for (auto& item : *fsSettings->mutable_items()) {
                item.set_destination_path(
                    this->Request->NormalizePath(item.destination_path(), request.settings().destination_path()));
            }
        }

        return ev.Release();
    }

    void Handle(TEvImport::TEvCreateImportResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record.GetResponse();

        YDB_LOG_DEBUG("Handle TEvImport::TEvCreateImportResponse",
            {"logPrefix", GetLogPrefix()},
            {"selfId", this->SelfId()},
            {"txId", this->TxId},
            {"record", record.ShortDebugString()});

        this->Reply(TImportConv::ToOperation(record.GetEntry()));
    }

public:
    using TRpcOperationRequestActor<TDerived, TEvRequest, true>::TRpcOperationRequestActor;

    void Bootstrap() {
        // Later schema work runs without the client token; reject before accepting it.
        if (AppData()->FeatureFlags.GetEnableClientSchemaRestrictions()
            && !IsClientSchemaModificationAllowed(AppData(), this->UserToken.Get()))
        {
            return this->Reply(StatusIds::PRECONDITION_FAILED, TIssuesIds::DEFAULT_ERROR,
                ClientSchemaModificationsDisabled);
        }

        const auto& request = *(this->GetProtoRequest());
        if (request.operation_params().has_forget_after() && request.operation_params().operation_mode() != Ydb::Operations::OperationParams::SYNC) {
            return this->Reply(StatusIds::UNSUPPORTED, TIssuesIds::DEFAULT_ERROR, "forget_after is not supported for this type of operation");
        }

        const auto& settings = request.settings();
        const bool exportFilteringEnabled = NBackup::IsExportFilteringEnabled(*AppData());
        const bool encryptedExportEnabled = NBackup::IsEncryptedExportEnabled(*AppData());
        try {
            // Validate regexps
            NBackup::CombineRegexps(settings.exclude_regexps());
        } catch (const std::exception& ex) {
            return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, TStringBuilder() << "Invalid regexp: " << ex.what());
        }

        const bool commonSourcePathSpecified = !TTraits::GetCommonSourcePath(settings).empty();
        if constexpr (IsS3Import) {
            if (!exportFilteringEnabled) {
                if (commonSourcePathSpecified) {
                    return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Source prefix is not supported in current configuration");
                }
            }
        }
        if (!exportFilteringEnabled) {
            if (!settings.destination_path().empty()) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Destination path is not supported in current configuration");
            }
        }
        if (settings.has_encryption_settings()) {
            if (!encryptedExportEnabled) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Export encryption is not supported in current configuration");
            }
            if (settings.encryption_settings().symmetric_key().key().empty()) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "No encryption key specified");
            }
            if (!commonSourcePathSpecified) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "No source prefix specified");
            }
        }

        if (settings.items().empty() && !commonSourcePathSpecified) {
            return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "No source prefix specified. Don't know where to import from");
        } else if (settings.items().empty() && !exportFilteringEnabled) {
            return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "No items to import. Don't know where to import from");
        }
        for (const auto& item : settings.items()) {
            if (TTraits::GetSourcePath(item).empty() && !commonSourcePathSpecified) {
                constexpr TStringBuf msgCommonSourcePrefix = IsS3Import ? " or common source prefix" : "";
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, TStringBuilder() << "No " << TTraits::SourcePathName << msgCommonSourcePrefix << " specified for item \"" << item.destination_path() << "\"");
            }
            if constexpr (IsS3Import) {
                if (!item.source_path().empty()) {
                    if (!exportFilteringEnabled) {
                        return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Item source path is not supported in current configuration");
                    }
                    if (!commonSourcePathSpecified) {
                        return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Common source prefix must be specified for filtering by source path");
                    }
                }
            }
            if constexpr (IsFsImport) {
                if (!item.source_path_db().empty()) {
                    if (!exportFilteringEnabled) {
                        return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Item source path is not supported in current configuration");
                    }
                }
            }
            if (TTraits::IsEmptyItem(item)) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Empty import item was specified");
            }
        }

        if constexpr (IsFsImport) {
            if (!TFsPath(settings.base_path()).IsAbsolute()) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR,
                    "base_path must be an absolute path");
            }

            TString error;
            if (!ValidateFsPath(settings.base_path(), "base_path", error)) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, error);
            }

            for (const auto& item : settings.items()) {
                if (!item.source_path().empty()) {
                    const auto pathDesc = TStringBuilder() << "source_path for item to \"" << item.destination_path() << "\"";
                    if (!ValidateFsPath(item.source_path(), pathDesc, error)) {
                        return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, error);
                    }
                }
            }
        }

        this->AllocateTxId();
        this->Become(&TDerived::StateWait);
    }

    STATEFN(StateWait) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvImport::TEvCreateImportResponse, Handle);
        default:
            return this->StateBase(ev);
        }
    }

}; // TImportRPC

class TImportFromS3RPC: public TImportRPC<TImportFromS3RPC, TEvImportFromS3Request> {
public:
    using TImportRPC::TImportRPC;
};

class TImportFromFsRPC: public TImportRPC<TImportFromFsRPC, TEvImportFromFsRequest> {
public:
    using TImportRPC::TImportRPC;
};

void DoImportFromS3Request(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TImportFromS3RPC(p.release()));
}

void DoImportFromFsRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TImportFromFsRPC(p.release()));
}
} // namespace NGRpcService
} // namespace NKikimr
