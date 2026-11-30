"""Run disposable Modal Sandboxes through Raft's executable plugin protocol."""

import argparse
import asyncio
import json
import os
import re
import signal
import stat
import sys
import tempfile
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path, PurePosixPath

COMMANDS = [
    "new",
    "run",
    "capacity",
    "list",
    "info",
    "doctor",
    "note",
    "stop",
    "destroy",
    "exec",
    "upload",
    "download",
]
WORKSPACE = "/workspace"
MAX_TTL = 24 * 60 * 60
CHUNK_SIZE = 256 * 1024
MIN_CPU_CORES = Decimal("0.125")
MIN_MEMORY_GIB = Decimal("0.125")


def usd(amount):
    return f"${amount:.6f}" if amount is not None else "unavailable"


def sandbox_rates(rates):
    return {
        "cpuCoreHourUsd": rates["cpu_hour_cost_sandbox"],
        "memoryGibHourUsd": rates["mem_gib_hour_cost_sandbox"],
    }


def compute_estimate(args, rates):
    cpu = args["cpu"] if args["cpu"] is not None else MIN_CPU_CORES
    memory = gib(args["memory"]) if args["memory"] is not None else MIN_MEMORY_GIB
    hourly = cpu * rates["cpuCoreHourUsd"] + memory * rates["memoryGibHourUsd"]
    return hourly * Decimal(args["timeout"]) / 3600


def note_tags(args):
    return {
        tag: args[field].strip() for tag, field in NOTE_TAGS.items() if args.get(field) is not None
    }


class Location:
    def __init__(self, modal, client, name, environment):
        self.modal = modal
        self.client = client
        self.name = name
        self.environment = environment
        self.app_name = f"raft-{name}"
        self.tags = {"raft-location": name, "raft-environment": environment}

    async def app(self, create=False):
        return await self.modal.App.lookup.aio(
            self.app_name,
            create_if_missing=create,
            environment_name=self.environment,
            client=self.client,
        )

    def workspace(self):
        return self.modal.Workspace.from_context(client=self.client)

    async def app_spend(self, billing, start, end):
        try:
            app = await self.app()
        except self.modal.exception.NotFoundError:
            return None
        today = end.replace(hour=0)
        # Modal caps hourly reports at seven days. Use daily rows for full days.
        reports = [
            billing.report.aio(start=begin, end=stop, resolution=resolution)
            for begin, stop, resolution in [(start, today, "d"), (today, end, "h")]
            if begin < stop
        ]
        report_rows = await asyncio.gather(*reports)
        return sum(
            (row.cost for rows in report_rows for row in rows if row.object_id == app.app_id),
            Decimal(0),
        )

    async def capacity(self, json_output):
        workspace = self.workspace()
        await workspace.hydrate.aio()
        billing = workspace.billing
        end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
        start = end.replace(day=1, hour=0)
        summary, rates, app_spend = await asyncio.gather(
            billing.summary.aio(cycle=start),
            billing.rates.aio(),
            self.app_spend(billing, start, end),
        )
        rates = sandbox_rates(rates)
        credits = summary.adjustments.get("credits")
        credits_applied = -credits if credits else credits
        if json_output:
            print(
                json.dumps(
                    {
                        "provider": "modal",
                        "location": self.name,
                        "available": None,
                        "billing": {
                            "currency": "USD",
                            "cycleStart": summary.start.isoformat(),
                            "cycleEnd": summary.end.isoformat(),
                            "workspaceMeteredUsd": summary.metered_cost,
                            "workspaceCreditsAppliedUsd": credits_applied,
                            "workspaceBilledUsd": summary.billed_cost,
                            "raftAppMeteredUsd": app_spend,
                            "raftAppReportWindowEnd": end.isoformat(),
                            "rates": rates,
                        },
                    },
                    default=str,
                )
            )
            return
        print(f"{self.name}: Modal workspace billing for {start:%Y-%m} (UTC)")
        print(f"  Metered spend       {usd(summary.metered_cost)}")
        print(f"  Credits applied     {usd(credits_applied)}")
        print(f"  Billed amount       {usd(summary.billed_cost)}")
        print(f"  Raft app metered    {usd(app_spend)} through {end:%Y-%m-%d %H:%M} UTC")
        print(f"  Sandbox CPU         {usd(rates['cpuCoreHourUsd'])} per core-hour")
        print(f"  Sandbox memory      {usd(rates['memoryGibHourUsd'])} per GiB-hour")

    async def report_estimate(self, args):
        try:
            raw = await asyncio.wait_for(self.workspace().billing.rates.aio(), timeout=2)
            estimate = compute_estimate(args, sandbox_rates(raw))
        except (TimeoutError, self.modal.exception.Error, KeyError):
            print("raft run: Modal compute estimate unavailable", file=sys.stderr, flush=True)
            return
        print(
            f"raft run: Modal compute estimate {usd(estimate)} for {args['timeout']}s "
            "at requested or minimum resources, before credits",
            file=sys.stderr,
            flush=True,
        )

    def handle(self, sandbox):
        return f"{self.name}:{sandbox.object_id}"

    async def create(self, args):
        if not args["disposable"]:
            raise ValueError("Modal sandboxes require --disposable")
        if args["template"] or args["disk"] not in (None, "shared"):
            raise ValueError("Modal does not support snapshot sources or own-disk sizing")
        if args["ttl"] > MAX_TTL:
            raise ValueError(f"Modal sandbox lifetime cannot exceed {MAX_TTL} seconds")
        limits = {}
        if args["cpu"] is not None:
            limits["cpu"] = (args["cpu"], args["cpu"])
        if args["memory"] is not None:
            mib = gib(args["memory"]) * 1024
            limits["memory"] = (mib, mib)
        app = await self.app(create=True)
        image = self.modal.Image.debian_slim(python_version="3.12").run_commands(
            "mkdir -p /workspace"
        )
        # Modal can accept creation before the controller receives the sandbox ID.
        # A unique name gives the operator a way to locate an unacknowledged sandbox.
        name = f"raft-{uuid.uuid4().hex}"
        try:
            return await self.modal.Sandbox.create.aio(
                app=app,
                image=image,
                name=name,
                tags={**self.tags, **note_tags(args)},
                timeout=args["ttl"],
                **limits,
            )
        except (Exception, asyncio.CancelledError):
            print(
                f"Modal creation failed or was interrupted. Check {self.app_name}/{name} before retrying.",
                file=sys.stderr,
            )
            raise

    async def lookup(self, handle):
        prefix, _, sandbox_id = handle.partition(":")
        if prefix != self.name or not re.fullmatch(r"sb-[A-Za-z0-9]+", sandbox_id):
            raise ValueError(f"Use a {self.name}:sb-… handle returned by Raft")
        sandbox = await self.modal.Sandbox.from_id.aio(sandbox_id, client=self.client)
        tags = await sandbox.get_tags.aio()
        if not self.tags.items() <= tags.items():
            raise ValueError(f"{handle} does not belong to this Raft location")
        return sandbox, tags

    def record(self, sandbox, tags, state):
        note = {field: tags[tag] for tag, field in NOTE_TAGS.items() if tag in tags}
        return {
            "box": self.handle(sandbox),
            "state": state,
            "stopAt": "",
            "deleteAt": "",
            "disk": None,
            "note": note or None,
        }

    async def list(self):
        try:
            app = await self.app()
        except self.modal.exception.NotFoundError:
            return
        async for sandbox in self.modal.Sandbox.list.aio(
            app_id=app.app_id, tags=self.tags, client=self.client
        ):
            tags = await sandbox.get_tags.aio()
            if self.tags.items() <= tags.items():
                print(json.dumps(self.record(sandbox, tags, "Running")), flush=True)


async def copy_output(source, destination, *, flush=True):
    async for chunk in source:
        destination.write(chunk)
        if flush:
            destination.flush()


async def wait_for_input(descriptor):
    loop = asyncio.get_running_loop()
    ready = loop.create_future()
    try:
        loop.add_reader(descriptor, lambda: ready.set_result(None) if not ready.done() else None)
        await ready
    finally:
        loop.remove_reader(descriptor)


async def copy_input(source, destination):
    if source is not None:
        descriptor = source.fileno()
        mode = os.fstat(descriptor).st_mode
        pipe = stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode)
        while True:
            if pipe:
                await wait_for_input(descriptor)
            chunk = os.read(descriptor, CHUNK_SIZE)
            if not chunk:
                break
            destination.write(chunk)
            await destination.drain.aio()
    destination.write_eof()
    await destination.drain.aio()


async def execute(sandbox, command, *, cwd=WORKSPACE, source=None, output=None):
    process = await sandbox.exec.aio(*command, workdir=cwd, text=False)
    stdout = asyncio.create_task(
        copy_output(process.stdout, output or sys.stdout.buffer, flush=output is None)
    )
    stderr = asyncio.create_task(copy_output(process.stderr, sys.stderr.buffer))
    stdin = asyncio.create_task(copy_input(source, process.stdin))
    done = asyncio.create_task(process.wait.aio())
    completed = asyncio.gather(done, stdout, stderr)
    try:
        # Surface stream errors even if the guest and controller stdin are still open.
        await asyncio.wait((stdin, completed), return_when=asyncio.FIRST_COMPLETED)
        if stdin.done() and not done.done():
            stdin.result()
        status, *_ = await completed
        return exit_status(status)
    finally:
        tasks = (stdout, stderr, stdin, done, completed)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def transfer_tree(sandbox, action, source, destination, *, include=None):
    worker = Path(raft_files.__file__).read_text(encoding="utf-8")
    with tempfile.TemporaryFile() as archive:
        if action == "upload":
            raft_files.pack_directory(source, archive, include=include)
            size = archive.tell()
            archive.seek(0)
            status = await execute(
                sandbox,
                ["python", "-c", worker, "unpack", guest_path(destination), "--size", str(size)],
                source=archive,
            )
        else:
            status = await execute(
                sandbox, ["python", "-c", worker, "pack", guest_path(source)], output=archive
            )
            if status == 0:
                size = archive.tell()
                archive.seek(0)
                raft_files.unpack_directory(archive, destination, size)
    if status:
        raise RuntimeError(f"Recursive {action} failed with guest exit status {status}")


async def transfer_file(sandbox, action, source, destination):
    filesystem = sandbox.filesystem
    if action == "upload":
        if not Path(source).is_file():
            raise ValueError("Upload source must be a regular file")
        destination = guest_path(destination)
        # Modal creates missing parents by default. Raft upload requires them to exist.
        await filesystem.stat.aio(str(PurePosixPath(destination).parent))
        await filesystem.copy_from_local.aio(source, destination)
    else:
        source = guest_path(source)
        destination = Path(destination).absolute()
        with tempfile.TemporaryDirectory(dir=destination.parent, prefix=".raft-modal-") as stage:
            staged = Path(stage) / "download"
            await filesystem.copy_to_local.aio(source, staged)
            os.replace(staged, destination)


async def run(location, args):
    source = args["push"] or args["push_all"]
    cwd = guest_path(args["cwd"] or (f"{WORKSPACE}/project" if source else WORKSPACE))
    include = git_files(Path(source).resolve(strict=True)) if args["push"] else None
    command = args["command"]
    if command[0] == "--":
        command = command[1:]
    await location.report_estimate(args)
    sandbox = await location.create(args)
    handle = location.handle(sandbox)
    print(f"raft run: allocated {handle}", file=sys.stderr, flush=True)
    status = 1
    try:
        if source:
            await transfer_tree(sandbox, "upload", source, cwd, include=include)
        stdin = sys.stdin.buffer if not sys.stdin.isatty() else None
        status = await execute(sandbox, command, cwd=cwd, source=stdin)
        for remote, local in args["pull"]:
            try:
                await transfer_tree(sandbox, "download", remote, local)
            except Exception as error:
                print(f"raft run: could not collect {remote}: {error}", file=sys.stderr)
                status = status or 1
    finally:
        try:
            # Raft allows six seconds after cancellation for the plugin to clean up.
            await asyncio.wait_for(sandbox.terminate.aio(wait=True), timeout=4)
        except Exception as error:
            print(f"raft run: could not confirm termination of {handle}: {error}", file=sys.stderr)
            status = status or 1
    return status


async def dispatch(location, action, args):
    if action == "new":
        sandbox = await location.create(args)
        print(location.handle(sandbox), flush=True)
    elif action == "run":
        return await run(location, args)
    elif action == "capacity":
        await location.capacity(args["json"] or args["json_output"])
    elif action == "list":
        await location.list()
    elif action == "doctor":
        await location.client.hello.aio()
        print(f"{location.name}: Modal authentication OK")
    else:
        if action == "exec" and args["detach"]:
            raise ValueError("Modal plugin does not support detached exec")
        sandbox, tags = await location.lookup(args["target"] if action == "note" else args["box"])
        if action == "info":
            state = "Running" if await sandbox.poll.aio() is None else "Stopped"
            print(
                json.dumps(
                    {
                        **location.record(sandbox, tags, state),
                        "id": sandbox.object_id,
                        "provider": "modal",
                    }
                )
            )
        elif action == "note":
            await sandbox.set_tags.aio(
                {
                    **{key: value for key, value in tags.items() if key not in NOTE_TAGS},
                    **note_tags(args),
                }
            )
        elif action in ("stop", "destroy"):
            await sandbox.terminate.aio(wait=True)
        elif action == "exec":
            return await execute(sandbox, args["command"])
        elif args["recursive"]:
            await transfer_tree(sandbox, action, args["source"], args["destination"])
        else:
            await transfer_file(sandbox, action, args["source"], args["destination"])
    return 0


async def invoke(modal, action, request, environment):
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    interrupted = None

    def cancel(number):
        nonlocal interrupted
        if interrupted is None:
            interrupted = number
            task.cancel()

    for number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(number, cancel, number)
    try:
        deadline = MAX_TTL if action in ("run", "exec", "upload", "download") else 120
        async with asyncio.timeout(deadline):
            client = await modal.Client.from_env.aio()
            location = Location(modal, client, request["location"], environment)
            return await dispatch(location, action, request["args"])
    except asyncio.CancelledError:
        if interrupted is None:
            raise
        return 128 + interrupted
    except (TimeoutError, modal.exception.TimeoutError):
        print("raft modal: operation timed out", file=sys.stderr)
        return 124


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--profile", required=True, help="Existing Modal CLI profile")
    cli.add_argument("--environment", default="main")
    cli.add_argument("action", choices=["describe", *COMMANDS])
    options = cli.parse_args()
    request = json.loads(os.environ["RAFT_PLUGIN_REQUEST"])
    if request["protocol"] != 1 or request["options"]:
        raise ValueError(
            "Modal requires Raft plugin protocol 1 and uses command flags for configuration"
        )
    if options.action == "describe":
        print(json.dumps({"protocol": 1, "commands": COMMANDS}))
        return 0
    # Modal reads the profile at import. Reject credential overrides to keep this
    # location tied to the configured account even when the caller uses other tokens.
    if any(
        os.environ.get(key)
        for key in (
            "MODAL_TOKEN_ID",
            "MODAL_TOKEN_SECRET",
            "MODAL_OAUTH_REFRESH_TOKEN",
            "MODAL_OAUTH_CLIENT_ID",
            "MODAL_OAUTH_CLIENT_SECRET",
            "MODAL_OAUTH_JWT_KEY",
        )
    ):
        raise ValueError(
            "Unset Modal credential environment variables to use the registered profile"
        )
    os.environ["MODAL_PROFILE"] = options.profile
    os.environ["MODAL_ENVIRONMENT"] = options.environment
    import modal

    if options.profile not in modal.config.config_profiles():
        raise ValueError(f"Unknown Modal profile {options.profile!r}")
    return asyncio.run(invoke(modal, options.action, request, options.environment))


if __name__ == "__main__":
    # Reuse the transfer safety rules and Git selection from the pinned Raft package.
    from raft import BOX_NOTE_FIELDS, exit_status, gib, raft_files
    from raft_run import git_files, guest_path

    NOTE_TAGS = {f"raft-{field}": field for field in BOX_NOTE_FIELDS}
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"raft modal: {error}", file=sys.stderr)
        raise SystemExit(1) from None
