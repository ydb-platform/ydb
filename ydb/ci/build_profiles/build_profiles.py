"""Translate a named build profile to an argument vector for ya make."""

import argparse
import logging
import runpy
import shlex
import sys
from pathlib import Path

PROFILE_PATH = Path("ydb/ci/build_profiles/build_profiles.py")

# Each tuple item is one argument to ya make.
_PROFILES = {
    'release': (
        '--build=release',
        '--thinlto',
        '-DDEBUGINFO_LINES_ONLY=yes',
        '-DHARDENING=yes',
        '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
    ),
    'ci-tests': (
        '--build=relwithdebinfo',
        '-DDEBUGINFO_LINES_ONLY=yes',
        '-DHARDENING=yes',
        '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
    ),
    'ci-tests-asan': (
        '--build=release',
        '--sanitize=address',
        '-DDEBUGINFO_LINES_ONLY=yes',
        '-DHARDENING=yes',
        '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
    ),
    'ci-tests-tsan': (
        '--build=release',
        '--sanitize=thread',
        '-DDEBUGINFO_LINES_ONLY=yes',
        '-DHARDENING=yes',
        '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
    ),
    'ci-tests-msan': (
        '--build=release',
        '--sanitize=memory',
        '-DDEBUGINFO_LINES_ONLY=yes',
        '-DHARDENING=yes',
        '-DCFLAGS=-fno-omit-frame-pointer -fdebug-info-for-profiling -Wno-unknown-argument',
    ),
    'dev-cache-warm-relwithdebinfo': ('--build=relwithdebinfo',),
    'dev-cache-warm-debug': ('--build=debug',),
}


def list_profiles():
    return tuple(_PROFILES)


def get_profile(name):
    """Return profile arguments, or None if this revision has no such profile."""
    return _PROFILES.get(name)


def resolve_build(name, *, source_path=None, extra_args=()):
    profile_args = None
    if source_path is not None and Path(source_path).is_file():
        source = runpy.run_path(str(source_path))
        profile_args = source["get_profile"](name)
    if profile_args is None:
        profile_args = get_profile(name)
    if profile_args is None:
        raise ValueError(f"Unknown build profile: {name}")
    if not isinstance(profile_args, (tuple, list)) or not profile_args or any(
        not isinstance(arg, str) or not arg or any(c in arg for c in "\n\r\0") for arg in profile_args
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


def profile_for_preset(preset):
    return {
        "relwithdebinfo": "ci-tests",
        "release-asan": "ci-tests-asan",
        "release-tsan": "ci-tests-tsan",
        "release-msan": "ci-tests-msan",
        "debug": "dev-cache-warm-debug",
        "profile": "release",
    }.get(preset, preset)


def portable_reproduction_args(args, profile_args=()):
    # Reports are public: never copy arbitrary test environments or credentials.
    # Preserve only compiler options understood by the shared profiles.
    value_options = {"--build", "--sanitize"}
    definitions = {"HARDENING", "CFLAGS", "DEBUGINFO_LINES_ONLY"}
    # Profile definitions are already public; retain their effective overrides too.
    definitions.update(arg[2:].split("=", 1)[0] for arg in profile_args if arg.startswith("-D"))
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
                result.extend(args[index:index + 2])
            index += 2
            continue
        if arg in {"--thinlto", "--no-thinlto"} or any(arg.startswith(opt + "=") for opt in value_options):
            result.append(arg)
        elif arg.startswith("-D") and arg[2:].split("=", 1)[0] in definitions:
            result.append(arg)
        index += 1
    return shlex.join([*profile_args, *result])


def reproduction_args(name):
    # A missing/invalid profile must not hide the test results themselves.
    try:
        return resolve_build(profile_for_preset(name), source_path=PROFILE_PATH)["reproduction_args"]
    except (OSError, ValueError, TypeError, KeyError, SyntaxError) as error:
        logging.warning("Cannot generate a reproduction command for profile %r: %s", name, error)
        return ""


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile")
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--preset", action="store_true", help="Resolve a CI preset name")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--source", type=Path, default=PROFILE_PATH)
    source.add_argument("--ci-only", action="store_true")
    argv = list(sys.argv[1:] if argv is None else argv)
    extra_args = []
    if "--" in argv:
        separator = argv.index("--")
        argv, extra_args = argv[:separator], argv[separator + 1:]
    options = parser.parse_args(argv)
    try:
        name = profile_for_preset(options.profile) if options.preset else options.profile
        profile = resolve_build(name, source_path=None if options.ci_only else options.source, extra_args=extra_args)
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
