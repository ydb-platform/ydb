from textwrap import dedent

from devtools.yamaker.project import NixProject


def post_install(self):
    self.yamakes["."].before(
        "END",
        dedent("""
            # http-parser was explicitly deprecated: https://github.com/nodejs/http-parser
            # Use contrib/restricted/llhttp instead.
            PEERDIR_FROM_POLICY(
                ALLOW
                mds/
                taxi/
                yt/
                yweb/robot/fetcher/
            )
            """),
    )


http_parser = NixProject(
    arcdir="contrib/deprecated/http-parser",
    nixattr="http-parser",
    # By default maximium header size allowed is 80Kb. To remove the effective limit
    # on the size of the header, we define the macro to a very large number (0x7fffffff).
    cflags=["-DHTTP_MAX_HEADER_SIZE=0x7fffffff"],
    post_install=post_install,
)
