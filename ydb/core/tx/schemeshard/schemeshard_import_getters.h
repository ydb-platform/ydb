#pragma once

#include "defs.h"
#include "schemeshard_import.h"
#include "schemeshard_info_types.h"

#include <util/generic/intrlist.h>

#include <functional>
#include <memory>
#include <utility>

namespace NKikimr {
namespace NSchemeShard {

// The SchemeShard, scheme getters and their validation actors share a mailbox.
class TImportSchemeGetterContext {
public:
    static constexpr ui32 MaxConcurrentValidations = 8;

    struct TValidationSlot : TIntrusiveListItem<TValidationSlot> {
        TActorId Waiter;
        bool Granted = false;
    };

    explicit TImportSchemeGetterContext(std::function<bool(TPathId)> checkDatabase)
        : CheckDatabase(std::move(checkDatabase))
    {}

    bool AcquireValidation(TValidationSlot& slot, const TActorId& waiter) {
        if (slot.Granted) {
            return true;
        }
        if (ActiveValidations < MaxConcurrentValidations) {
            ++ActiveValidations;
            slot.Granted = true;
            return true;
        }
        if (slot.Empty()) {
            slot.Waiter = waiter;
            WaitingValidations.PushBack(&slot);
        }
        return false;
    }

    TActorId ReleaseValidation(TValidationSlot& slot) {
        slot.Unlink();
        if (!std::exchange(slot.Granted, false)) {
            return {};
        }
        if (WaitingValidations.Empty()) {
            --ActiveValidations;
            return {};
        }
        auto* next = WaitingValidations.PopFront();
        next->Granted = true;
        return next->Waiter;
    }

    const std::function<bool(TPathId)> CheckDatabase;

private:
    ui32 ActiveValidations = 0;
    TIntrusiveList<TValidationSlot> WaitingValidations;
};

IActor* CreateSchemeGetter(const TActorId& replyTo, TImportInfo::TPtr importInfo, ui32 itemIdx,
    TMaybe<NBackup::TEncryptionIV> iv, TString database, std::weak_ptr<TImportSchemeGetterContext> getterContext);

IActor* CreateSchemaMappingGetter(const TActorId& replyTo, TImportInfo::TPtr importInfo);

IActor* CreateListObjectsInS3ExportGetter(TEvImport::TEvListObjectsInS3ExportRequest::TPtr&& ev);

} // NSchemeShard
} // NKikimr
