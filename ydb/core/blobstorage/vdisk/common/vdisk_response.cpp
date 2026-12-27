#include "vdisk_response.h"
#include "vdisk_events.h"
#include <ydb/core/base/interconnect_channels.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_util_space_color.h>
#include <util/system/datetime.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_VDISK_CHUNKS

namespace NKikimr {

template <class TRecord>
void ReportResponse(const TRecord& record, const TCommonHandleClass& handleClass, const TIntrusivePtr<TVDiskContext>& vCtx);
void LogOOSStatus(ui32 flags, const TLogoBlobID& blobId, const TString& vDiskLogPrefix, std::atomic<ui32>& curFlags);
void UpdateMonResponseStatus(NKikimrProto::EReplyStatus status, const TCommonHandleClass& handleClass, const std::shared_ptr<NMonGroup::TResponseStatusGroup>& monGroup);

void SendVDiskResponse(const TActorContext &ctx, const TActorId &recipient, IEventBase *ev, ui64 cookie, const TIntrusivePtr<TVDiskContext>& vCtx, const TCommonHandleClass& handleClass) {
    ui32 channel = TInterconnectChannels::IC_BLOBSTORAGE;
    if (TEvVResultBase *base = dynamic_cast<TEvVResultBase *>(ev)) {
        channel = base->GetChannelToSend();
    }
    SendVDiskResponse(ctx, recipient, ev, cookie, channel, vCtx, handleClass);
}

void SendVDiskResponse(const TActorContext &ctx, const TActorId &recipient, IEventBase *ev, ui64 cookie, ui32 channel, const TIntrusivePtr<TVDiskContext>& vCtx, const TCommonHandleClass& handleClass) {
    if (vCtx) {
        switch (ev->Type()) {
#define HANDLE_EVENT(T)                                           \
            case T::EventType: {                                  \
                T *event = static_cast<T *>(ev);                  \
                ReportResponse(event->Record, handleClass, vCtx); \
                break;                                            \
            }

                HANDLE_EVENT(TEvBlobStorage::TEvVPutResult)
                HANDLE_EVENT(TEvBlobStorage::TEvVMultiPutResult)
                HANDLE_EVENT(TEvBlobStorage::TEvVGetResult)
                HANDLE_EVENT(TEvBlobStorage::TEvVGetBlockResult)
                HANDLE_EVENT(TEvBlobStorage::TEvVCollectGarbageResult)
#undef HANDLE_EVENT
        }

        // The epoch must be read here, after the effect of the request has become visible in Hull.
        switch (ev->Type()) {
#define HANDLE_EVENT(T) \
            case TEvBlobStorage::T::EventType: \
                static_cast<TEvBlobStorage::T *>(ev)->Record.SetRecoveryEpoch(vCtx->GetRecoveryEpoch()); \
                break;

            HANDLE_EVENT(TEvVPutResult)
            HANDLE_EVENT(TEvVMultiPutResult)
            HANDLE_EVENT(TEvVGetResult)
            HANDLE_EVENT(TEvVBlockResult)
            HANDLE_EVENT(TEvVCollectGarbageResult)
            HANDLE_EVENT(TEvVStatusResult)
#undef HANDLE_EVENT
        }
    }

    switch (ev->Type()) {
#define HANDLE_EVENT(T) \
        case TEvBlobStorage::T::EventType: { \
            TEvBlobStorage::T *event = static_cast<TEvBlobStorage::T *>(ev); \
            const double usPerCycle = 1000000.0 / NHPTimer::GetCyclesPerSecond(); \
            event->Record.MutableTimestamps()->SetSentByVDiskUs(GetCycleCountFast() * usPerCycle); \
            break; \
        }

        HANDLE_EVENT(TEvVPutResult)
        HANDLE_EVENT(TEvVMultiPutResult)
        HANDLE_EVENT(TEvVGetResult)
        HANDLE_EVENT(TEvVPatchFoundParts)
        HANDLE_EVENT(TEvVPatchXorDiffResult)
        HANDLE_EVENT(TEvVPatchResult)
        HANDLE_EVENT(TEvVMovedPatchResult)

#undef HANDLE_EVENT

        case TEvBlobStorage::EvVAssimilateResult: // override channel for assimilation result
            channel = TInterconnectChannels::IC_BLOBSTORAGE_ASYNC_DATA;
            break;
    }

    auto event = IEventHandle::CreateUnique(recipient, ctx.SelfID, ev, IEventHandle::MakeFlags(channel, 0), cookie);
    if (TEvVResultBase *base = dynamic_cast<TEvVResultBase *>(ev)) {
        base->FinalizeAndSend(ctx, std::move(event));
    } else {
        TActivationContext::Send(event.release());
    }
}

template <typename... Types>
struct TypesList {};

template <typename T, typename TapesList>
struct IsInTypesList;

template <typename T, typename... Types>
struct IsInTypesList<T, TypesList<Types...>> {
    static constexpr bool value = (std::is_same_v<T, Types> || ...);
};

struct TReportingOSStatus {
    using EnableFor = TypesList<
        NKikimrBlobStorage::TEvVPutResult,
        NKikimrBlobStorage::TEvVMultiPutResult>;

    template <typename TRecord>
    static void Report(const TRecord& record, const TCommonHandleClass&, const TIntrusivePtr<TVDiskContext>& vCtx) {
        LogOOSStatus(record.GetStatusFlags(), LogoBlobIDFromLogoBlobID(record.GetBlobID()), vCtx->VDiskLogPrefix, vCtx->CurrentOOSStatusFlag);
        UpdateMonOOSStatus(record.GetStatusFlags(), vCtx->OOSMonGroup);
    }

    template<>
    void Report(const NKikimrBlobStorage::TEvVMultiPutResult& record, const TCommonHandleClass&, const TIntrusivePtr<TVDiskContext>& vCtx) {
        if (record.ItemsSize() > 0) {
            const auto& item = record.GetItems(0);
            LogOOSStatus(record.GetStatusFlags(), LogoBlobIDFromLogoBlobID(item.GetBlobID()), vCtx->VDiskLogPrefix, vCtx->CurrentOOSStatusFlag);
            UpdateMonOOSStatus(record.GetStatusFlags(), vCtx->OOSMonGroup);
        }
    }
};

struct TReportingResponseStatus {
    using EnableFor = TypesList<
        NKikimrBlobStorage::TEvVPutResult,
        NKikimrBlobStorage::TEvVMultiPutResult,
        NKikimrBlobStorage::TEvVGetResult,
        NKikimrBlobStorage::TEvVGetBlockResult,
        NKikimrBlobStorage::TEvVCollectGarbageResult>;

    template <typename TRecord>
    static void Report(const TRecord& record, const TCommonHandleClass& handleClass, const TIntrusivePtr<TVDiskContext>& vCtx) {
        UpdateMonResponseStatus(record.GetStatus(), handleClass, vCtx->ResponseStatusMonGroup);
    }

    template<>
    void Report(const NKikimrBlobStorage::TEvVMultiPutResult& record, const TCommonHandleClass& handleClass, const TIntrusivePtr<TVDiskContext>& vCtx) {
        for (const auto& item : record.GetItems()) {
            UpdateMonResponseStatus(item.GetStatus(), handleClass, vCtx->ResponseStatusMonGroup);
        }
    }
};

#define DEFUNE_REPORT(NAME)                                                                                           \
    template <typename TRecord>                                                                                       \
    constexpr bool Is##NAME##Enabled = IsInTypesList<TRecord, TReporting##NAME::EnableFor>::value;                    \
    template <typename TRecord>                                                                                       \
    typename std::enable_if<IsInTypesList<TRecord, TReporting##NAME::EnableFor>::value>::type Report##NAME(           \
            const TRecord& record, const TCommonHandleClass& handleClass, const TIntrusivePtr<TVDiskContext>& vCtx) { \
        TReporting##NAME::Report(record, handleClass, vCtx);                                                          \
    }                                                                                                                 \
                                                                                                                      \
    template <typename TRecord>                                                                                       \
    typename std::enable_if<!IsInTypesList<TRecord, TReporting##NAME::EnableFor>::value>::type Report##NAME(          \
            const TRecord&, const TCommonHandleClass&, const TIntrusivePtr<TVDiskContext>&) {}

    DEFUNE_REPORT(OSStatus)
    DEFUNE_REPORT(ResponseStatus)
#undef DEFUNE_REPORT

template <class TRecord>
void ReportResponse(const TRecord& record, const TCommonHandleClass& handleClass, const TIntrusivePtr<TVDiskContext>& vCtx) {
    ReportOSStatus(record, handleClass, vCtx);
    ReportResponseStatus(record, handleClass, vCtx);
}

void LogOOSStatus(ui32 flags, const TLogoBlobID& blobId, const TString& vDiskLogPrefix, std::atomic<ui32>& curFlags) {
    if (!TlsActivationContext) {
        return;
    }
    if (!(flags & NKikimrBlobStorage::StatusIsValid)) {
        return;
    }

    ui32 prevFlags = curFlags.exchange(flags, std::memory_order_relaxed);
    if (prevFlags == flags) {
        return;
    }

    YDB_LOG_NOTICE("Disk space status changed to on blob",
        {"VDiskLogPrefix", vDiskLogPrefix},
        {"spaceColor", TPDiskSpaceColor_Name(StatusFlagToSpaceColor(flags))},
        {"blobId", blobId},
        {"oldFlags", prevFlags},
        {"newFlags", flags});
}

void UpdateMonOOSStatus(ui32 flags, const std::shared_ptr<NMonGroup::TOutOfSpaceGroup>& monGroup) {
    if (!monGroup) {
        return;
    }
    using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
    const std::optional<TColor::E> color = StatusFlagToValidSpaceColor(flags);
    if (!color) {
        return;
    }

    switch (*color) {
        case TColor::BLACK:
        case TColor::RED:
            monGroup->ResponsesWithDiskSpaceRed().Inc();
            break;
        case TColor::ORANGE:
            monGroup->ResponsesWithDiskSpaceOrange().Inc();
            break;
        case TColor::PRE_ORANGE:
            monGroup->ResponsesWithDiskSpacePreOrange().Inc();
            break;
        case TColor::LIGHT_ORANGE:
            monGroup->ResponsesWithDiskSpaceLightOrange().Inc();
            break;
        case TColor::YELLOW:
            monGroup->ResponsesWithDiskSpaceYellowStop().Inc();
            break;
        case TColor::LIGHT_YELLOW:
            monGroup->ResponsesWithDiskSpaceLightYellowMove().Inc();
            break;
        case TColor::CYAN:
        case TColor::GREEN:
        case NKikimrBlobStorage::TPDiskSpaceColor_E_TPDiskSpaceColor_E_INT_MIN_SENTINEL_DO_NOT_USE_:
        case NKikimrBlobStorage::TPDiskSpaceColor_E_TPDiskSpaceColor_E_INT_MAX_SENTINEL_DO_NOT_USE_:
            break;
    }
}

void UpdateMonResponseStatus(NKikimrProto::EReplyStatus status, const TCommonHandleClass& handleClass, const std::shared_ptr<NMonGroup::TResponseStatusGroup>& monGroup) {
    if (!monGroup) {
        return;
    }

    if (std::holds_alternative<NKikimrBlobStorage::EPutHandleClass>(handleClass.HandleClass)) {
        monGroup->Count(status, std::get<NKikimrBlobStorage::EPutHandleClass>(handleClass.HandleClass));
    } else if (std::holds_alternative<NKikimrBlobStorage::EGetHandleClass>(handleClass.HandleClass)) {
        monGroup->Count(status, std::get<NKikimrBlobStorage::EGetHandleClass>(handleClass.HandleClass));
    } else {
        monGroup->Count(status);
    }
}

} //NKikimr
