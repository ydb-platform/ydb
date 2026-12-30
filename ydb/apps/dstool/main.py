#!/usr/bin/env python3

from ydb.apps.dstool.lib.arg_parser import ArgumentParser
from ydb.apps.dstool.lib.auth import AuthenticationError
import ydb.apps.dstool.lib.common as common
import ydb.apps.dstool.lib.commands as commands

from __res import find

import sys


def get_version():
    try:
        return find('version.txt').decode('utf-8').strip()
    except FileNotFoundError:
        return "unknown"
    except UnicodeDecodeError:
        return "unknown"


def main(args=None):
    parser = ArgumentParser(description='YDB Distributed Storage Administration Tool', version=get_version())

    # common options
    common.add_host_access_options(parser)
    parser.add_argument('--dry-run', '-n', action='store_true', help='Run command without side effects')

    subparsers = parser.add_subparsers(help='Subcommands', dest='global_command', required=True)
    command_map = commands.make_command_map_by_structure(subparsers)
    args = parser.parse_args(args)
    try:
        common.apply_args(args)
        commands.run_command(command_map, args)
    except AuthenticationError as e:
        output = commands.TerminationOutput()
        output.add_line(f'Authentication error: {e}')
        output.print(args)
        sys.exit(1)
    except common.InvalidParameterError as e:
        e.print()
        sys.exit(1)


if __name__ == '__main__':
    main()
