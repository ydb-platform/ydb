PY23_LIBRARY()

LICENSE(Service-Py23-Proxy)

VERSION(Service-proxy-version)

IF (PYTHON2)
    PEERDIR(contrib/python/grpcio/py2)
ELSE()
    PEERDIR(contrib/python/grpcio/py3)
    IF (SANITIZER_TYPE == "thread")
        SUPPRESSIONS(tsan.supp)
    ENDIF()
ENDIF()

NO_LINT()

END()

RECURSE(
    py2
    py3
)

RECURSE_FOR_TESTS(tests)
