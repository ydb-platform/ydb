from devtools.yamaker.fileutil import re_sub_dir
from devtools.yamaker.pathutil import is_preprocessable
from devtools.yamaker.project import CMakeNinjaNixProject


def post_install(self):
    # Ya scans these toolchain headers even when their feature checks are false.
    re_sub_dir(
        self.dstdir,
        r"(?m)^([ \t]*#include <(?:inplace_vector|stdfil\.h|stdfloat)>)$",
        r"\1 // Y_IGNORE",
        test=is_preprocessable,
    )


simdjson = CMakeNinjaNixProject(
    owners=["g:cpp-contrib"],
    nixattr="simdjson",
    post_install=post_install,
    arcdir="contrib/libs/simdjson",
    disable_includes=[
        "CppCoreCheck\\Warnings.h",
        "simdjson/generic/ondemand/json_string_builder.h",
        "simdjson/nonstd/string_view.hpp",
        # PPC64 arch support
        "simdjson/ppc64/",
        "ppc64.cpp",
        "sys/byteorder.h",
        # LASX arch support
        "lasx.cpp",
        "lasxintrin.h",
        "lsx.cpp",
        "lsxintrin.h",
        # RISC-V arch support
        "riscv_bitmanip.h",
        "riscv_vector.h",
        "rvv-vls.cpp",
        "meta",
        "experimental/meta",
    ],
    addincl_global={".": {"./include"}},
    copy_sources=[
        "src/arm64.cpp",
        "include/**/*.h",
    ],
)
