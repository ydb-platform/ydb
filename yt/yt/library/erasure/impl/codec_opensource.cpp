#include "codec.h"

#include "codec_detail.h"
#include "xor_codec.h"

#include <library/cpp/erasure/lrc_isa.h>
#include <library/cpp/erasure/reed_solomon_isa.h>

namespace NYT::NErasure {

using namespace ::NErasure;

////////////////////////////////////////////////////////////////////////////////

ICodec* FindCodec(ECodec codecId)
{
    // NB: Changing the set of supported codecs or their properties requires master reign promotion.
    switch (codecId) {
        case ECodec::Xor_2_1:
        case ECodec::EvenOdd_4_2:
            return NDetail::FindXorCodec(codecId);

        // These codecs use ISA-l as a backend.
        case ECodec::IsaReedSolomon_3_3: {
            static NDetail::TCodec<
                TReedSolomonIsa<3, 3, 8, NDetail::TCodecTraits>,
                ECodec::IsaReedSolomon_3_3,
                /*bytewise*/ true> result;
            return &result;
        }
        case ECodec::IsaReedSolomon_4_6: {
            static NDetail::TCodec<
                TReedSolomonIsa<4, 6, 8, NDetail::TCodecTraits>,
                ECodec::IsaReedSolomon_4_6,
                /*bytewise*/ true> result;
            return &result;
        }
        case ECodec::IsaReedSolomon_5_5: {
            static NDetail::TCodec<
                TReedSolomonIsa<5, 5, 8, NDetail::TCodecTraits>,
                ECodec::IsaReedSolomon_5_5,
                /*bytewise*/ true> result;
            return &result;
        }
        case ECodec::IsaReedSolomon_6_3: {
            static NDetail::TCodec<
                TReedSolomonIsa<6, 3, 8, NDetail::TCodecTraits>,
                ECodec::IsaReedSolomon_6_3,
                /*bytewise*/ true> result;
            return &result;
        }
        case ECodec::IsaLrc_12_2_2: {
            static NDetail::TCodec<
                TLrcIsa<12, 4, 8, NDetail::TCodecTraits>,
                ECodec::IsaLrc_12_2_2,
                /*bytewise*/ true> result;
            return &result;
        }

        default:
            return nullptr;
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NErasure
