#include "stream.h"
#include <ydb/library/conclusion/verify/verify.h>
namespace NKikimr::NArrow {

arrow::Status NSerialization::TFixedStringOutputStream::Write(const void* data, int64_t nbytes) {
    if (Y_LIKELY(nbytes > 0)) {
        YDB_ABORT_UNLESS_OR_THROW(Out && Out->size() - Position >= ui64(nbytes));
        char* dst = &(*Out)[Position];
        ::memcpy(dst, data, nbytes);
        Position += nbytes;
    }

    return arrow::Status::OK();
}

arrow::Status NSerialization::TFixedStringOutputStream::Close() {
    Out = nullptr;
    return arrow::Status::OK();
}

}
