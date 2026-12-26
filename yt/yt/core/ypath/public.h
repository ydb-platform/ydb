#pragma once

#include <yt/yt/core/misc/public.h>

namespace NYT::NYPath {

////////////////////////////////////////////////////////////////////////////////

enum class ETokenType;

namespace NDetail {

template <bool StoreLiteralValues>
class TBasicTokenizer;

} // namespace NDetail

using TTokenizer = NDetail::TBasicTokenizer<true>;
using TTokenizerWithoutLiteralValues = NDetail::TBasicTokenizer<false>;

template <class... TValidator>
class TConstrainedRichYPath;
using TRichYPath = TConstrainedRichYPath<>;

class TTrie;
class TTrieView;
class TTrieTraversalFrame;

using TYPath = TString;
using TYPathBuf = TStringBuf;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYPath
