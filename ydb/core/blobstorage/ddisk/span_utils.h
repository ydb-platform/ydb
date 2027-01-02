#pragma once

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/wilson/wilson_span.h>

namespace NKikimr::NDDisk::NPrivate {

    struct TMessageWait {
        i64 DeliveryUs = 0;
        i64 ActivationUs = 0;

        static TMessageWait Current() {
            return {
                static_cast<i64>(TActivationContext::GetCurrentEventDeliveryTimeUs()),
                static_cast<i64>(TActivationContext::GetCurrentActivationTimeUs()),
            };
        }
    };

    inline void AddMessageWaitAttributes(NWilson::TSpan& span, const TMessageWait* saved = nullptr) {
        if (!span) {
            return;
        }

        const auto wait = saved ? *saved : TMessageWait::Current();
        span
            .Attribute("message_wait_us", wait.DeliveryUs)
            .Attribute("mailbox_queue_wait_us", wait.ActivationUs);
    }

} // NKikimr::NDDisk::NPrivate
