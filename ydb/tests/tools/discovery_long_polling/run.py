import argparse
import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import time

from clients import COMMANDS, ROOT, environment
from evidence import PLAN, confirmed, decode, phase


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class Run:
    def __init__(self, path, database):
        self.database = database
        self.journal = (path / "events.jsonl").open("x", buffering=1)
        self.events = []
        self.procs = {}
        self.readers = []
        self.failed = asyncio.Event()
        self.stopping = False

    def log(self, kind, **event):
        entry = dict(ns=time.monotonic_ns(), utc=utc(), kind=kind, **event)
        self.events.append(entry)
        print(json.dumps(entry, ensure_ascii=False), file=self.journal)
        return entry

    async def watch(self, sdk, proc):
        try:
            async for line in proc.stdout:
                if not line.startswith(b"LP "):
                    continue
                data = decode(line.decode(), self.database)
                e = self.log(**data, sdk=sdk, pid=proc.pid)
                info = e.get("error") or e.get("hash") or "без хеша"
                count = f" (узлов {len(e['endpoints'])})" if "endpoints" in e else ""
                print(f"{e['utc'][11:23]} {sdk:7} #{e['rpc']} {e['kind']} {info}{count}", flush=True)
            code = await proc.wait()
            self.log("exit", sdk=sdk, pid=proc.pid, code=code, stopping=self.stopping)
            if not self.stopping or code:
                print(f"{sdk} завершился с кодом {code}", flush=True)
                self.failed.set()
        except Exception as exc:
            self.log("reader_error", sdk=sdk, pid=proc.pid, error=type(exc).__name__)
            self.failed.set()
            raise

    async def start(self, env):
        for sdk, command in COMMANDS.items():
            proc = await asyncio.create_subprocess_exec(
                *command, cwd=ROOT, env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                start_new_session=True, limit=16 * 1024 * 1024)
            self.procs[sdk] = proc
            self.log("start", sdk=sdk, pid=proc.pid)
            self.readers.append(asyncio.create_task(self.watch(sdk, proc)))

    async def close(self):
        self.stopping = True
        self.log("stop")
        for proc in self.procs.values():
            proc.stdin.close()
        if self.readers:
            await asyncio.wait(self.readers, timeout=12)
        for proc in self.procs.values():
            if proc.returncode is None:
                proc.kill()
                self.failed.set()
        await asyncio.gather(*self.readers, return_exceptions=True)
        self.journal.close()

    async def prompt(self, step):
        print(f"\nСледующий шаг — {PLAN[step][2]}. Enter ставит метку перед действием на стенде. "
              "Чтобы завершить, введите q.", flush=True)
        loop = asyncio.get_running_loop()
        line = loop.create_future()
        loop.add_reader(sys.stdin, lambda: not line.done() and line.set_result(sys.stdin.readline()))
        try:
            while not line.done():
                self.check()
                await asyncio.wait([line], timeout=0.25)
            if line.result() != "\n":
                raise RuntimeError("прогон остановлен оператором")
        finally:
            loop.remove_reader(sys.stdin)

    def check(self):
        if self.failed.is_set():
            raise RuntimeError("один из клиентов завершился или не удалось прочитать его вывод")

    async def scenario(self, fixture):
        for step, (action, _, title) in enumerate(PLAN):
            if step:
                if fixture:
                    await asyncio.sleep(1)
                else:
                    await self.prompt(step)
            self.check()
            if step:
                self.log("mark", action=action, step=step, title=title)
                if fixture:
                    fixture.change(action)
            print(f"\n[{step}] {title}", flush=True)
            seen = set()
            start = time.monotonic()
            while True:
                self.check()
                rows = phase(self.events, COMMANDS, step)
                waiting = []
                for row in rows:
                    if not confirmed(row):
                        waiting.append(row["sdk"] + " — " + row["result"])
                    elif row["sdk"] not in seen:
                        seen.add(row["sdk"])
                        print(f"  {row['sdk']}  ответ {row['recv_s']} с, "
                              f"следующий запрос {row['request_s'] if row['request_s'] is not None else '—'}", flush=True)
                if not waiting:
                    break
                if time.monotonic() - start > 20:
                    print("Ожидание. " + ", ".join(waiting), flush=True)
                    start = time.monotonic()
                await asyncio.sleep(0.1)
            print("Шаг завершён для всех SDK.", flush=True)
        await asyncio.sleep(1)


async def main(args):
    os.umask(0o077)
    fixture = None
    if args.mode == "local":
        from fixture import Fixture
        fixture = Fixture()
        await fixture.server.start()
        address, database, ca, token = fixture.address, "/local", fixture.ca, "local-test"
    else:
        address, database, ca = args.address, args.database, args.ca.resolve()
        if not address or not database or not database.startswith("/"):
            sys.exit("Укажите --address HOST:PORT и --database /path.")
        if "://" in address or "/" in address or "@" in address or ":" not in address:
            sys.exit("Ожидается --address HOST:PORT. Для подключения используется TLS.")
        token = os.environ.get("YDB_TOKEN", "").strip()
        if not token and not args.anonymous:
            sys.exit("Укажите YDB_TOKEN или явно выберите --anonymous.")
        if args.anonymous:
            token = ""
        if not ca.is_file():
            sys.exit("Укажите PEM-файл корневых сертификатов через --ca.")
    path = ROOT / "runs" / (args.mode + "-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ"))
    path.mkdir(parents=True)
    print(f"Артефакты в {path}", flush=True)
    run = Run(path, database)
    run.log("run", mode=args.mode, address=address, database=database,
            versions=json.loads((ROOT / "bin/versions.json").read_text()))
    try:
        # Set the baseline before any child can send its initial request.
        run.log("mark", action="start", step=0, title=PLAN[0][2])
        await run.start(environment(address, database, ca, token))
        await run.scenario(fixture)
        run.log("complete")
    except (RuntimeError, asyncio.CancelledError, OSError) as exc:
        print(f"Прогон прерван. {exc}", flush=True)
        run.log("interrupted", error=type(exc).__name__)
    finally:
        await run.close()
        if fixture:
            await fixture.close()
    from report import generate
    return generate(path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Сравнить штатный discovery YDB SDK")
    parser.add_argument("mode", choices=["local", "live"])
    parser.add_argument("--address", default=os.getenv("YDB_ADDRESS"))
    parser.add_argument("--database", default=os.getenv("YDB_DATABASE"))
    parser.add_argument("--ca", type=Path, default=Path("/etc/ssl/certs/ca-certificates.crt"))
    parser.add_argument("--anonymous", action="store_true")
    sys.exit(0 if asyncio.run(main(parser.parse_args())) else 1)
