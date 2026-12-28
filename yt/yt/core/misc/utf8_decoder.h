#pragma once

#include "public.h"

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

class TUtf8Transcoder
{
public:
    //! \param enableEncoding Enable reversible encoding of non-ASCII bytes in Encode and decoding in Decode.
    //! \param replaceInvalidUtf8 Replace malformed UTF-8 bytes with U+FFFD in Encode when enableEncoding is false.
    explicit TUtf8Transcoder(bool enableEncoding = true, bool replaceInvalidUtf8 = false);

    TStringBuf Encode(TStringBuf str);
    TStringBuf Decode(TStringBuf str);

private:
    bool EnableEncoding_;
    const bool ReplaceInvalidUtf8_;
    std::vector<char> Buffer_;

    TStringBuf EnsureValidUtf8(TStringBuf str);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
