from concurrent.futures import ThreadPoolExecutor
import logging
import subprocess
import tempfile
import os
import stat
import time
from library.python import resource


from ydb.tests.stress.common.common import WorkloadBase

logger = logging.getLogger("YdbLogWorkload")


class YdbLogWorkload(WorkloadBase):
    def __init__(self, endpoint, database, duration, store_type, tables_prefix):
        super().__init__(None, tables_prefix, 'log', None)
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
        self.working_dir = os.path.join(self.tempdir.name, "log_ydb_cli")
        os.makedirs(self.working_dir, exist_ok=True)
        res = resource.find(name)
        path_to_unpack = os.path.join(self.working_dir, name)
        with open(path_to_unpack, "wb") as f:
            f.write(res)

        st = os.stat(path_to_unpack)
        os.chmod(path_to_unpack, st.st_mode | stat.S_IEXEC)
        self.cli_path = path_to_unpack

    def get_command_prefix(self, subcmds: list[str]) -> list[str]:
        return [
            self.cli_path,
            '--verbose',
            '--endpoint', self.endpoint,
            '--database={}'.format(self.database),
            'workload', 'log'
        ] + subcmds + [
            '--path', f'{self.table_prefix}_{self.store_type}'
        ]

    def cmd_run(self, cmd):
        logger.debug(f"Running cmd {cmd}")
        subprocess.run(cmd, check=True, text=True)

    @classmethod
    def get_insert_command_params(cls) -> list[str]:
        return [
            '--int-cols', '2',
            '--str-cols', '5',
            '--key-cols', '4',
            '--len', '200',
        ]

    def prepare(self):
        self.cmd_run(
            self.get_command_prefix(subcmds=['init']) + self.get_insert_command_params() + [
                '--store', self.store_type,
                '--min-partitions', '100',
                '--partition-size', '10',
                '--auto-partition', '0',
            ],
        )
        self.cmd_run(
            self.get_command_prefix(subcmds=['import', '--bulk-size', '1000', '-t', '1', 'generator'])
            + self.get_insert_command_params()
            + ['--rows', '100000']
        )

    def clean(self):
        self.cmd_run(self.get_command_prefix(subcmds=['clean']))

    def __loop(self):
        writers = ('bulk-upsert', 'upsert', 'insert')
        deadline = time.monotonic() + self.duration
        with ThreadPoolExecutor() as executor:
            reader = executor.submit(
                self.cmd_run,
                self.get_command_prefix(subcmds=['run', 'select']) + [
                    '--client-timeout', '10000',
                    '--threads', '10',
                    '--seconds', str(self.duration),
                ]
            )

            for index, writer in enumerate(writers):
                seconds = max(1, int((deadline - time.monotonic()) / (len(writers) - index)))
                self.cmd_run(
                    self.get_command_prefix(['run', writer]) + self.get_insert_command_params()
                    + ['--seconds', str(seconds), '--threads', '10']
                )
            reader.result()

    def get_workload_thread_funcs(self):
        r = [self.__loop]
        return r
