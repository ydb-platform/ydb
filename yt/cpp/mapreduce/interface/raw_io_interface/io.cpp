#include "io.h"

#include <util/system/yassert.h>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

TMaybe<size_t> IReaderImplBase::GetReadByteCount() const
{
    return Nothing();
}

i64 IReaderImplBase::GetTabletIndex() const
{
    Y_ABORT("Unimplemented");
}

bool IReaderImplBase::IsEndOfStream() const
{
    Y_ABORT("Unimplemented");
}

bool IReaderImplBase::IsRawReaderExhausted() const
{
    Y_ABORT("Unimplemented");
}

void IReaderImplBase::Abort()
{
    Y_ABORT("Unimplemented");
}

bool IReaderImplBase::IsAborted() const
{
    return false;
}

////////////////////////////////////////////////////////////////////////////////

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
