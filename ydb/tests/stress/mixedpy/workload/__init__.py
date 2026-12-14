from concurrent.futures import ThreadPoolExecutor
import logging
import subprocess
import tempfile
import os
import stat
import time
from library.python import resource


from ydb.tests.stress.common.common import WorkloadBase

logger = logging.getLogger("YdbMixedWorkload")


class YdbMixedWorkload(WorkloadBase):
    def __init__(self, endpoint, database, duration, store_type, tables_prefix):
        super().__init__(None, tables_prefix, 'mixed', None)
        self.store_type = store_type
        self.endpoint = endpoint
        self.database = database
        self.duration = duration
        self.tempdir = None
        self._unpack_resource('ydb_cli')

    def __del__(self):
        self.tempdir.cleanup()

    def _unpack_resource(self, name):
        self.tempdir = tempfile.TemporaryDirectory(dir=os.getcwd())
        self.working_dir = os.path.join(self.tempdir.name, "mixed_ydb_cli")
        os.makedirs(self.working_dir, exist_ok=True)
        res = resource.find(name)
        path_to_unpack = os.path.join(self.working_dir, name)
        with open(path_to_unpack, "wb") as f:
            f.write(res)

        st = os.stat(path_to_unpack)
        os.chmod(path_to_unpack, st.st_mode | stat.S_IEXEC)
        self.cli_path = path_to_unpack

    def cmd_run(self, cmd):
        logger.debug(f"Running cmd {cmd}")
        subprocess.run(cmd, check=True, text=True)

    def get_command_prefix(self, subcmds: list[str]) -> list[str]:
        return [
            self.cli_path,
            '--verbose',
            '--endpoint', self.endpoint,
            '--database={}'.format(self.database),
            'workload', 'mixed'
        ] + subcmds + [
            '--path', f'{self.table_prefix}_{self.store_type}'
        ]

    @classmethod
    def get_cols_count_command_params(cls) -> list[str]:
        return [
            '--int-cols', '5',
            '--str-cols', '5',
        ]

    def get_bulk_upsert_cmd(self, seconds):
        return self.get_command_prefix(subcmds=['run', 'bulk-upsert'] + self.get_cols_count_command_params()) + [
            '-s', str(seconds),
            '-t', '40',
            '--rows', '1000',
            '--window', '20',
            '--len', '1000',
        ]

    def get_select_cmd(self, seconds):
        return self.get_command_prefix(subcmds=['run', 'select']) + [
            '-s', str(seconds),
            '-t', '5',
            '--rows', '100',
        ]

    def get_update_cmd(self, seconds):
        return self.get_command_prefix(subcmds=['run', 'upsert'] + self.get_cols_count_command_params()) + [
            '-s', str(seconds),
            '-t', '5',
            '--rows', '100',
            '--len', '1000',
        ]

    def prepare(self):
        self.cmd_run(
            self.get_command_prefix(subcmds=['init']) + self.get_cols_count_command_params() + [
                '--store', self.store_type,
            ]
        )

    def clean(self):
        self.cmd_run(self.get_command_prefix(subcmds=['clean']))

    def __loop(self):
        bulk = self.get_bulk_upsert_cmd
        select = self.get_select_cmd
        phases = ([bulk], [bulk, select], [bulk, select, self.get_update_cmd])
        deadline = time.monotonic() + self.duration
        with ThreadPoolExecutor() as executor:
            for index, commands in enumerate(phases):
                seconds = max(1, int((deadline - time.monotonic()) / (len(phases) - index)))
                futures = [executor.submit(self.cmd_run, command(seconds)) for command in commands]
                for future in futures:
                    future.result()

    def get_workload_thread_funcs(self):
        r = [self.__loop]
        return r
