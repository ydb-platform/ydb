"""Translate a named build profile to an argument vector for ya make."""

from __future__ import annotations

import argparse
import logging
import runpy
import shlex
import sys
from pathlib import Path
from typing import Sequence, TypedDict

PROFILE_PATH = Path("ydb/ci/build_profiles/build_profiles.py")


class BuildProfile(TypedDict):
    args: tuple[str, ...]
    github_ci_name: str


# Keep these as literals so Arcadia can read profiles from PRs without importing them.
_PROFILES: dict[str, BuildProfile] = {
    'release': {
        "github_ci_name": 'release',
        "args": (
            '--build=release',
            '--thinlto',
            '-DDEBUGINFO_LINES_ONLY=yes',
            '-DHARDENING=yes',
            '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
        ),
    },
    'ci-tests': {
        "github_ci_name": 'relwithdebinfo',
        "args": (
            '--build=relwithdebinfo',
            '-DDEBUGINFO_LINES_ONLY=yes',
            '-DHARDENING=yes',
            '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
        ),
    },
    'ci-tests-asan': {
        "github_ci_name": 'release-asan',
        "args": (
            '--build=release',
            '--sanitize=address',
            '-DDEBUGINFO_LINES_ONLY=yes',
            '-DHARDENING=yes',
            '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
        ),
    },
    'ci-tests-tsan': {
        "github_ci_name": 'release-tsan',
        "args": (
            '--build=release',
            '--sanitize=thread',
            '-DDEBUGINFO_LINES_ONLY=yes',
            '-DHARDENING=yes',
            '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
        ),
    },
    'ci-tests-msan': {
        "github_ci_name": 'release-msan',
        "args": (
            '--build=release',
            '--sanitize=memory',
            '-DDEBUGINFO_LINES_ONLY=yes',
            '-DHARDENING=yes',
            '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
        ),
    },
    'dev-cache-warm-relwithdebinfo': {
        "github_ci_name": 'relwithdebinfo',
        "args": ('--build=relwithdebinfo',),
    },
    'dev-cache-warm-debug': {
        "github_ci_name": 'debug',
        "args": ('--build=debug',),
    },
}


def list_profiles() -> tuple[str, ...]:
    return tuple(_PROFILES)


def get_profile(name: str) -> BuildProfile | None:
    """Return the complete profile, or None if this revision has no such profile."""
    return _PROFILES.get(name)


class ResolvedBuild(TypedDict):
    args: list[str]
    sanitize: str
    reproduction_args: str


def resolve_build(
    name: str,
    *,
    source_path: str | Path | None = None,
    extra_args: Sequence[str] = (),
) -> ResolvedBuild:
    profile: BuildProfile | Sequence[str] | None = None
    if source_path is not None and Path(source_path).is_file():
        source = runpy.run_path(str(source_path))
        profile = source["get_profile"](name)
    if profile is None:
        profile = get_profile(name)
    if profile is None:
        raise ValueError(f"Unknown build profile: {name}")
    # Older revisions return the argument tuple directly.
    profile_args = profile["args"] if isinstance(profile, dict) else profile
    if (
        not isinstance(profile_args, (tuple, list))
        or not profile_args
        or any(not isinstance(arg, str) or not arg or any(c in arg for c in "\n\r\0") for arg in profile_args)
    ):
        raise ValueError(f"Invalid argument list for profile {name!r}")
    args = [*profile_args, *extra_args]
    sanitizer = ""
    for i, arg in enumerate(args):
        if arg.startswith("--sanitize="):
            sanitizer = arg.partition("=")[2]
        elif arg == "--sanitize" and i + 1 < len(args):
            sanitizer = args[i + 1]
    return {
        "args": args,
        "sanitize": sanitizer,
        "reproduction_args": portable_reproduction_args(extra_args, profile_args),
    }


def profile_for_preset(preset: str) -> str:
    return {
        "relwithdebinfo": "ci-tests",
        "release-asan": "ci-tests-asan",
        "release-tsan": "ci-tests-tsan",
        "release-msan": "ci-tests-msan",
        "debug": "dev-cache-warm-debug",
        "profile": "release",
    }.get(preset, preset)


def portable_reproduction_args(args: Sequence[str], profile_args: Sequence[str] = ()) -> str:
    # Reports are public: never copy arbitrary test environments or credentials.
    # Preserve only compiler options understood by the shared profiles.
    value_options = {"--build", "--sanitize"}
    definitions = {"HARDENING", "CFLAGS", "DEBUGINFO_LINES_ONLY"}
    # Profile definitions are already public; retain their effective overrides too.
    profile_iter = iter(profile_args)
    for arg in profile_iter:
        if arg == "-D":
            definition = next(profile_iter, "")
        elif arg.startswith("-D"):
            definition = arg[2:]
        else:
            continue
        if definition:
            definitions.add(definition.split("=", 1)[0])
    result = []
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "-D":
            if index + 1 < len(args):
                definition = args[index + 1]
                if definition.split("=", 1)[0] in definitions:
                    result.append("-D" + definition)
            index += 2
            continue
        if arg in value_options:
            if index + 1 < len(args):
                result.extend(args[index : index + 2])
            index += 2
            continue
        if arg in {"--thinlto", "--no-thinlto"} or any(arg.startswith(opt + "=") for opt in value_options):
            result.append(arg)
        elif arg.startswith("-D") and arg[2:].split("=", 1)[0] in definitions:
            result.append(arg)
        index += 1
    return shlex.join([*profile_args, *result])


def reproduction_args(name: str) -> str:
    # A missing/invalid profile must not hide the test results themselves.
    try:
        return resolve_build(profile_for_preset(name), source_path=PROFILE_PATH)["reproduction_args"]
    except (OSError, ValueError, TypeError, KeyError, SyntaxError) as error:
        logging.warning("Cannot generate a reproduction command for profile %r: %s", name, error)
        return ""


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile")
    parser.add_argument("--output-dir", required=True)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--source", type=Path, default=PROFILE_PATH)
    source.add_argument("--ci-only", action="store_true")
    argv = list(sys.argv[1:] if argv is None else argv)
    extra_args: list[str] = []
    if "--" in argv:
        separator = argv.index("--")
        argv, extra_args = argv[:separator], argv[separator + 1 :]
    options = parser.parse_args(argv)
    try:
        profile = resolve_build(
            options.profile, source_path=None if options.ci_only else options.source, extra_args=extra_args
        )
        if any(any(c in arg for c in "\n\r\0") for arg in profile["args"]):
            raise ValueError("Build arguments must fit on one line each")
    except (ValueError, OSError, SyntaxError, KeyError, TypeError) as error:
        parser.error(str(error))
    output_dir = Path(options.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "args").write_text("\n".join(profile["args"]) + "\n")
    (output_dir / "reproduction-args").write_text(profile["reproduction_args"] + "\n")
    (output_dir / "sanitize").write_text(profile["sanitize"] + "\n")


if __name__ == "__main__":
    main()
