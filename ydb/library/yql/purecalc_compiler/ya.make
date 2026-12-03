YQL_LIBRARY()

NO_LINT()

# Use the compiler library with the runtime/codegen and PostgreSQL variants
# already selected by the containing server or test binary.
INCLUDE(${ARCADIA_ROOT}/yql/essentials/public/purecalc/common/ya.make.inc)

END()
