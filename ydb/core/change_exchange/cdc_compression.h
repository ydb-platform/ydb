#pragma once

namespace NKikimr::NChangeExchange {

// Fast zstd strategy stored when a CDC stream does not set a level.
// 0 means unset and is resolved to this value when the record is compressed.
inline constexpr int DefaultCdcZstdCompressionLevel = -1;

} // namespace NKikimr::NChangeExchange
