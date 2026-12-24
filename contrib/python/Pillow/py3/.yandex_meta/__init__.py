from devtools.yamaker.modules import Linkable, Switch, py_srcs
from devtools.yamaker.project import NixProject
from devtools.yamaker import python

PYTHON_VERSION = "313"


def post_install(self):
    dist_files = python.extract_dist_info(self)

    with self.yamakes["."] as pillow:
        # Arcadia installs the FreeType headers directly under include.
        pillow.ADDINCL.remove("contrib/libs/freetype/include/freetype2")

        pillow.to_py_library(
            PEERDIR=["contrib/python/olefile"],
            PY_SRCS=py_srcs(self.dstdir),
            RESOURCE_FILES=python.prepare_resource_files(self, *dist_files),
        )
        # TODO: generate PY_REGISTER automagically?
        pillow.PY_REGISTER += [
            "PIL._imagingcms",
            "PIL._imagingft",
            "PIL._imagingmath",
            "PIL._imagingmorph",
            "PIL._webp",
        ]

        # Allow grabbing screen image where GUI is available
        pillow.PY_SRCS.remove("PIL/ImageGrab.py")
        pillow.after(
            "PY_SRCS",
            Switch(
                {
                    "OS_DARWIN OR OS_WINDOWS": Linkable(PY_SRCS=["TOP_LEVEL", "PIL/ImageGrab.py"]),
                },
            ),
        )

        # Allow using libimagequant in non-opensource builds
        pillow.CFLAGS.remove("-DHAVE_LIBIMAGEQUANT")
        pillow.PEERDIR.remove("contrib/libs/libimagequant")
        pillow.ADDINCL.remove("contrib/libs/libimagequant")

        pillow.after(
            "CFLAGS",
            Switch(
                {
                    "NOT OPENSOURCE": Linkable(
                        CFLAGS=["-DHAVE_LIBIMAGEQUANT"],
                        PEERDIR=["contrib/libs/libimagequant"],
                        ADDINCL=["contrib/libs/libimagequant"],
                    ),
                }
            ),
        )


pillow = NixProject(
    owners=["g:python-contrib"],
    arcdir="contrib/python/Pillow/py3",
    nixattr=python.make_nixattr("pillow", python_version=PYTHON_VERSION),
    install_subdir="src",
    build_install_subdir="build",
    copy_top_sources=["CHANGES.rst", "LICENSE", "README.md", "RELEASING.md"],
    copy_sources=[
        "PIL/*.py",
        "libImaging/ImDib.h",
    ],
    copy_sources_except=[
        "PIL/ImageTk.py",
        "PIL/ImageQt.py",
        "PIL/_tkinter_finder.py",
    ],
    disable_includes=[
        "config.h",
        "raqm.h",
        "thirdparty/raqm/raqm.h",
        "fribidi.h",
        "thirdparty/fribidi-shim/fribidi.h",
        "hb.h",
        "xcb/xcb.h",
    ],
    # Skip wheel staging copies. The native compiler and linker produce the extension targets.
    ignore_commands=["python3.13"],
    ignore_targets=[
        f"_imagingtk.cpython-{PYTHON_VERSION}-x86_64-linux-gnu",
    ],
    put={
        f"_imaging.cpython-{PYTHON_VERSION}-x86_64-linux-gnu": ".",
    },
    put_with={
        f"_imaging.cpython-{PYTHON_VERSION}-x86_64-linux-gnu": [
            f"_imagingcms.cpython-{PYTHON_VERSION}-x86_64-linux-gnu",
            f"_imagingft.cpython-{PYTHON_VERSION}-x86_64-linux-gnu",
            f"_imagingmath.cpython-{PYTHON_VERSION}-x86_64-linux-gnu",
            f"_imagingmorph.cpython-{PYTHON_VERSION}-x86_64-linux-gnu",
            f"_webp.cpython-{PYTHON_VERSION}-x86_64-linux-gnu",
            "pil_imaging_mode",
        ],
    },
    post_install=post_install,
)
