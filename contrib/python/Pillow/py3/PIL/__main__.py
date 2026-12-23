from __future__ import annotations

import sys

from .features import pilinfo


def main() -> None:
    pilinfo(supported_formats="--report" not in sys.argv)


if __name__ == "__main__":
    main()
