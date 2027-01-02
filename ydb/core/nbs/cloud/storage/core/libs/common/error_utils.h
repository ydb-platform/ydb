#pragma once

#include <ydb/core/nbs/cloud/storage/core/protos/error.pb.h>

#include <ydb/core/protos/blobstorage_ddisk.pb.h>
#include <ydb/core/protos/blobstorage_ddisk_errors.h>

namespace NYdb::NBS {

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf DestroyErrorMessage =
    "TICStorageTransportActor is destroyed";
constexpr TStringBuf CantAcquireDataErrorMessage = "can't acquire data";
constexpr TStringBuf UndeliveryErrorMessage = "Undelivered";
constexpr TStringBuf CoordinatorFailedErrorMessage =
    NKikimr::NDDisk::IndirectWriteCoordinatorFailed;
constexpr TStringBuf SessionBrokenErrorMessage = "Session broken";
constexpr TStringBuf TabletGenerationBlockedErrorMessage =
    "Tablet generation blocked";
constexpr TStringBuf DeviceBrokenErrorMessage = "Device is broken";

////////////////////////////////////////////////////////////////////////////////

enum class ETranslateFlags
{
    None,
    TreatOutdatedAsSuccess,
};

NProto::TError TranslateError(
    NKikimrBlobStorage::NDDisk::TReplyStatus_E errorResponse,
    const TString& errorReason,
    ETranslateFlags flags = ETranslateFlags::None);

template <typename T>
NProto::TError TranslateError(
    const T& response,
    ETranslateFlags flags = ETranslateFlags::None)
{
    return TranslateError(
        response.GetStatus(),
        response.GetErrorReason(),
        flags);
}

////////////////////////////////////////////////////////////////////////////////

bool HasSuccess(NKikimrBlobStorage::NDDisk::TReplyStatus_E errorResponse);

template <typename T>
bool HasSuccess(const T& response)
{
    return HasSuccess(response.GetStatus());
}

////////////////////////////////////////////////////////////////////////////////

bool HasSuccessOrOutdated(
    NKikimrBlobStorage::NDDisk::TReplyStatus_E errorResponse);

template <typename T>
bool HasSuccessOrOutdated(const T& response)
{
    return HasSuccessOrOutdated(response.GetStatus());
}

////////////////////////////////////////////////////////////////////////////////

template <typename T>
void SetCantAcquireStatus(T& record)
{
    record.SetStatus(NKikimrBlobStorage::NDDisk::TReplyStatus::UNKNOWN);
    record.SetErrorReason(TString(CantAcquireDataErrorMessage));
}

////////////////////////////////////////////////////////////////////////////////

template <typename T>
void SetErrorStatus(
    NKikimrBlobStorage::NDDisk::TReplyStatus_E status,
    TStringBuf reason,
    T& record)
{
    record.SetStatus(status);
    record.SetErrorReason(TString(reason));
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS
