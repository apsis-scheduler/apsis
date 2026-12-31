"""
Main user CLI.
"""

import argparse
import asyncio
import logging
from ora import now, Time
import random
import rich.console
import rich.markup
import rich.prompt
import sys
import ujson
import yaml

import apsis.cmdline
import apsis.downstream
import apsis.jobs
import apsis.lib.argparse
import apsis.lib.itr
from apsis.lib.json import nkey
import apsis.lib.logging
from apsis.states import State
import apsis.service.client

log = logging.getLogger(__name__)

# -------------------------------------------------------------------------------


def main():
    apsis.lib.logging.rich_configure()

    # -------------------------------------------------------------

    def add_dump_format_option(parser):
        parser.add_argument(
            "--format",
            metavar="FMT",
            default=None,
            choices={"json", "yaml"},
            help="write as FMT [json, yaml]",
        )

    def dump_format(obj, format):
        if format == "json":
            ujson.dump(obj, sys.stdout, indent=2)
        elif format == "yaml":
            yaml.dump(obj, sys.stdout)

    def confirm(question: str, console: rich.console.Console) -> None:
        """Asks `question` and exits unless the answer is yes."""
        try:
            yes = rich.prompt.Confirm.ask(question, console=console, default=False)
        except (KeyboardInterrupt, EOFError):
            yes = False
        if not yes:
            raise SystemExit(1)

    # -------------------------------------------------------------
    # top-level argument parser

    parser = apsis.lib.argparse.CommandArgumentParser(prog="apsis")
    parser.add_argument(
        "--host",
        metavar="HOST",
        help="connect to HOST, a URL, host or host:port, overriding APSIS_URL and APSIS_HOST "
        f"[def: APSIS_URL, else APSIS_HOST, now {apsis.service.client.get_url()}]",
    )
    parser.add_argument(
        "--port",
        metavar="PORT",
        help="connect to PORT on a HOST that isn't a URL, overriding the port in APSIS_HOST",
    )

    # --- command: adhoc ----------------------------------------------

    def cmd_adhoc(client, args):
        time = apsis.cmdline.parse_at_time(args.time)
        if args.shell:
            command = " ".join(args.command)
            run = client.schedule_shell_program(time, command)
        else:
            run = client.schedule_program(time, args.command)
        apsis.cmdline.print_run(run, con)

    cmd = parser.add_command("adhoc", cmd_adhoc, description="Schedules an ad hoc run.")
    cmd.add_argument("time", metavar="TIME", help="time to run [time, daytime, 'now']")
    cmd.add_argument("command", metavar="CMD...", nargs="+", help="command to run")
    cmd.add_argument(
        "--shell",
        action="store_true",
        default=False,
        help="treat CMD as shell code (concatenated)",
    )

    # --- command batch -----------------------------------------------

    def cmd_batch(client: apsis.service.client.Client, args: argparse.Namespace) -> None:
        if args.yes and not args.cancel:
            parser.error("--yes needs --cancel")
        if args.cancel and not (args.yes or sys.stdin.isatty()):
            parser.error("--cancel needs --yes when not on a terminal")
        batch = client.get_rerun_batch(args.batch_id)
        if args.format is not None and not args.cancel:
            dump_format(batch, args.format)
            return
        # keep stdout for the formatted output alone
        tree_con = con if args.format is None else apsis.cmdline.get_console(stderr=True)
        apsis.cmdline.print_batch_tree(batch, tree_con)
        if not args.cancel:
            return
        if not args.yes:
            count = sum(batch["counts"].get(s, 0) for s in ("scheduled", "waiting"))
            question = f"skip {count} scheduled and waiting runs of rerun batch {batch['id']}?"
            confirm(question, tree_con)
        run_ids = client.cancel_rerun_batch(args.batch_id)
        if args.format is not None:
            dump_format({"run_ids": run_ids}, args.format)
            return
        noun = "run" if len(run_ids) == 1 else "runs"
        skipped = f"skipped {len(run_ids)} {noun}" if run_ids else "no runs to skip"
        con.print(skipped, soft_wrap=True)

    cmd = parser.add_command("batch", cmd_batch, description="Shows or cancels a rerun batch.")
    cmd.add_argument("batch_id", metavar="BATCH-ID")
    cmd.add_argument(
        "--cancel", action="store_true", help="skip the batch's scheduled and waiting runs"
    )
    cmd.add_argument("--yes", action="store_true", help="don't ask before cancelling")
    add_dump_format_option(cmd)

    # --- command batches ---------------------------------------------

    def parse_bound_arg(string: str) -> str:
        # one time is the start of an open span
        start, _ = parse_times_arg(f"{string}..")
        return str(start)

    def cmd_batches(client: apsis.service.client.Client, args: argparse.Namespace) -> None:
        reply = client.get_rerun_batches(
            args.before,
            limit=args.limit,
            job=args.job,
            state=args.state,
            arg=args.arg,
            user=args.user,
            run_id=args.run,
            since=args.since,
            until=args.until,
        )
        if args.format is None:
            # what to give again to view older batches
            options = [
                *(("--job", j) for j in args.job),
                *(("--state", s) for s in args.state),
                *(("--arg", a) for a in args.arg),
                ("--user", args.user),
                ("--run", args.run),
                ("--since", args.since),
                ("--until", args.until),
                ("--limit", args.limit),
            ]
            apsis.cmdline.print_rerun_batches(reply, con, options=options)
        else:
            dump_format(reply, args.format)

    cmd = parser.add_command(
        "batches", cmd_batches, description="Lists rerun batches, newest first."
    )
    cmd.add_argument(
        "--before",
        metavar="BATCH-ID",
        # no batch has a number this high
        default="b999999999999999999",
        help="list batches older than BATCH-ID",
    )
    cmd.add_argument("--limit", metavar="N", type=int, help="list at most N batches")
    cmd.add_argument(
        "--job",
        metavar="TEXT",
        action="append",
        default=[],
        help="list batches with a run of a job whose ID contains TEXT, repeatable",
    )
    cmd.add_argument(
        "--state",
        metavar="STATE",
        action="append",
        default=[],
        choices=[r.name for r in State],
        help="list batches with a run in STATE, the same run as --job, repeatable",
    )
    cmd.add_argument("--user", metavar="NAME", help="list batches started by NAME")
    cmd.add_argument(
        "--arg",
        metavar="NAME=VALUE",
        action="append",
        default=[],
        help="list batches started from a run with arg NAME equal to VALUE, repeatable",
    )
    cmd.add_argument(
        "--run", metavar="RUN-ID", help="list batches that have RUN-ID or were started from it"
    )
    cmd.add_argument(
        "--since",
        metavar="TIME",
        type=parse_bound_arg,
        help="list batches started at or after TIME, in a form runs --times takes",
    )
    cmd.add_argument(
        "--until",
        metavar="TIME",
        type=parse_bound_arg,
        help="list batches started before TIME, in a form runs --times takes",
    )
    add_dump_format_option(cmd)

    # --- command: skip -----------------------------------------------

    def cmd_skip(client, args):
        for run_id in args.run_id:
            client.skip(run_id)

    cmd = parser.add_command("skip", cmd_skip, description="Skips a scheduled or waiting run.")
    cmd.add_argument("run_id", metavar="RUN-ID ...", nargs="+")

    # --- command: job ------------------------------------------------

    def cmd_job(client, args):
        job_id = args.job  # FIXME
        job = client.get_job(job_id)
        if args.format is None:
            apsis.cmdline.print_job(job, con)
        else:
            dump_format(job, args.format)

    cmd = parser.add_command("job", cmd_job, description="Displays a job.")
    cmd.add_argument("job", metavar="JOB-ID", help="display job with JOB-ID")
    add_dump_format_option(cmd)

    # --- command: jobs -----------------------------------------------

    def cmd_jobs(client, args):
        jobs = client.get_jobs(label=args.label)
        if args.format is None:
            apsis.cmdline.print_jobs(jobs, con)
            con.print()
        else:
            dump_format(jobs, args.format)

    cmd = parser.add_command("jobs", cmd_jobs, description="Lists all jobs.")
    cmd.add_argument("--label", metavar="LABEL", default=None, help="List jobs with LABEL.")
    add_dump_format_option(cmd)

    # --- command: mark -----------------------------------------------

    def cmd_mark(client, args):
        for run_id in args.run_id:
            client.mark(run_id, args.state)

    cmd = parser.add_command(
        "mark", cmd_mark, description="Marks a run to a different finished STATE."
    )
    cmd.add_argument(
        "state",
        metavar="STATE",
        type=apsis.cmdline.match_state,
        choices={"success", "failure", "error"},
    )
    cmd.add_argument("run_id", metavar="RUN-ID ...", nargs="+")

    # --- command: output ---------------------------------------------

    def cmd_output(client, args):
        if args.follow or args.follow_new:

            async def follow():
                async with client.get_output_data_updates(
                    args.run_id,
                    "output",
                    start=0 if args.follow else None,
                ) as updates:
                    async for data in updates:
                        sys.stdout.buffer.write(data)
                        sys.stdout.buffer.flush()

            asyncio.run(follow())

        else:
            output = client.get_output(args.run_id, "output")
            sys.stdout.buffer.write(output)

    cmd = parser.add_command("output", cmd_output, description="Dumps the output of a run.")
    cmd.add_argument("run_id", metavar="RUN-ID")
    grp = cmd.add_mutually_exclusive_group()
    grp.add_argument(
        "--follow",
        "-f",
        default=False,
        action="store_true",
        help="dump current output and follow further output",
    )
    grp.add_argument(
        "--follow-new",
        "-F",
        default=False,
        action="store_true",
        help="don't dump current output but follow further output",
    )

    # --- command: rerun ----------------------------------------------

    def cmd_rerun(client, args):
        changes = nkey("env", args.env) | nkey("command", args.command) or None
        if args.command is not None and len(args.run_id) > 1:
            parser.error("--command takes one RUN-ID")
        if args.downstream is not None:
            if len(args.run_id) > 1:
                parser.error("--downstream takes one RUN-ID")
            if args.dry_run and (args.yes or args.downstream_only):
                parser.error("--dry-run can't be used with --yes or --downstream-only")
            for flag in ("env", "command"):
                if getattr(args, flag) is not None and (args.dry_run or args.downstream_only):
                    parser.error(f"--{flag} can't be used with --dry-run or --downstream-only")
            if not (args.dry_run or args.yes or sys.stdin.isatty()):
                parser.error("--downstream needs --yes when not on a terminal")
            (run_id,) = args.run_id
            tree = client.get_run_downstream(run_id)
            if args.exclude:
                jobs = set(args.exclude)
                if unknown := jobs - {n["job_id"] for n in tree["instances"]}:
                    names = ", ".join(sorted(j or '""' for j in unknown))
                    parser.error(f"--exclude names no dependent of {run_id}: {names}")
                tree = apsis.downstream.exclude_jobs(tree, jobs)
            if args.dry_run:
                if args.format is None:
                    apsis.cmdline.print_downstream(tree, args.downstream, con)
                else:
                    dump_format(tree, args.format)
                return

            # keep stdout for the formatted output alone
            tree_con = con if args.format is None else apsis.cmdline.get_console(stderr=True)
            apsis.cmdline.print_downstream(tree, args.downstream, tree_con)
            if not args.yes:
                on_env = "" if args.env is None else f" on env {rich.markup.escape(args.env)}"
                edited = "" if args.command is None else " with its command edited"
                root = "" if args.downstream_only else f"the run{on_env}{edited} and "
                count = tree["counts"][args.downstream]
                noun = "dependent" if count == 1 else "dependents"
                confirm(f"rerun {root}{count} {noun}?", tree_con)
            # nothing downstream that the printed tree left out gets rerun
            include = [
                {"job_id": n["job_id"], "args": n["args"]}
                for n in tree["instances"]
                if n["choices"][args.downstream]["included"]
            ]
            batch = client.rerun_batch(
                run_id,
                args.downstream,
                include=include,
                rerun_root=not args.downstream_only,
                changes=changes,
            )["rerun_batch"]
            if args.format is None:
                apsis.cmdline.print_rerun_batch(batch, con)
            else:
                dump_format(batch, args.format)
            return
        for flag in ("dry_run", "downstream_only", "exclude", "yes"):
            if getattr(args, flag):
                parser.error(f"--{flag.replace('_', '-')} needs --downstream")

        runs = [client.rerun(r, changes=changes) for r in args.run_id]
        for run in runs:
            if args.format is None:
                apsis.cmdline.print_run(run, con)
            else:
                dump_format(run, args.format)

    class LinesFormatter(apsis.lib.argparse.HelpFormatter):
        """The usual help formatter, but keeping the line breaks of a help text."""

        def __init__(self, prog: str) -> None:
            # wide enough for help to start beside the downstream option
            super().__init__(prog, max_help_position=26)

        def _split_lines(self, text: str, width: int) -> list[str]:
            return text.splitlines() if "\n" in text else super()._split_lines(text, width)

    cmd = parser.add_command(
        "rerun",
        cmd_rerun,
        description="Reruns a run. With --downstream, also reruns its dependents as one rerun batch.",
    )
    cmd.formatter_class = LinesFormatter
    cmd.add_argument("run_id", metavar="RUN-ID ...", nargs="+")
    cmd.add_argument(
        "--downstream",
        metavar="CHOICE",
        choices=apsis.downstream.CHOICES,
        help="also rerun dependents, CHOICE is one of\n"
        "  not-succeeded: those that failed, errored or were skipped\n"
        "  everything: those, and the ones that succeeded",
    )
    cmd.add_argument(
        "--exclude",
        metavar="JOBS",
        action="extend",
        # job ids may have spaces so only commas separate them
        # a value with no job is kept as an empty one, which is then refused
        type=lambda s: [j.strip() for j in s.split(",") if j.strip()] or [""],
        help="with --downstream, leave out these jobs and everything below them, "
        "separated by commas",
    )
    cmd.add_argument(
        "--dry-run",
        action="store_true",
        help="with --downstream, show the tree of dependents without rerunning anything",
    )
    cmd.add_argument(
        "--downstream-only",
        action="store_true",
        help="with --downstream, rerun the dependents but not RUN-ID itself",
    )
    cmd.add_argument(
        "--yes", action="store_true", help="with --downstream, don't ask before rerunning"
    )
    cmd.add_argument("--env", metavar="NAME", help="rerun RUN-ID on env NAME")
    cmd.add_argument("--command", metavar="STRING", help="rerun RUN-ID with STRING as its command")
    add_dump_format_option(cmd)

    # --- command: run ------------------------------------------------

    def cmd_run(client, args):
        for run_id in args.run_id:
            run = client.get_run(run_id)
            if args.format is None:
                if args.verbosity > 0:
                    run_log = client.get_run_log(run_id)
                    similar_runs = client.get_runs(job_id=run["job_id"], args=run["args"])
                else:
                    run_log = similar_runs = None
                apsis.cmdline.print_run(
                    run,
                    con,
                    verbosity=args.verbosity,
                    run_log=run_log,
                    similar_runs=similar_runs,
                )
            else:
                dump_format(run, args.format)

    cmd = parser.add_command("run", cmd_run, description="Displays a run.")
    cmd.add_argument("run_id", metavar="RUN-ID", nargs="+")
    cmd.add_argument("-v", "--verbose", action="count", dest="verbosity", default=0)
    add_dump_format_option(cmd)

    # --- command: runs -----------------------------------------------

    def cmd_runs(client, arg):
        if args.job is None:
            print("error: filter --job is required", file=sys.stderr)
            raise SystemExit(1)
        if args.limit is not None and args.limit < 1:
            print("error: --limit must be at least 1", file=sys.stderr)
            raise SystemExit(1)

        schedule_since, schedule_until = args.times
        runs = client.get_runs(
            job_id=args.job,
            state=args.state,
            limit=args.limit,
            schedule_since=schedule_since,
            schedule_until=schedule_until,
        )

        if args.summary:
            for run in runs.values():
                apsis.cmdline.print_run(run, con)
        elif args.format is None:
            apsis.cmdline.print_runs(
                runs, con, arg_style="separate" if args.job is not None else "combined"
            )
        else:
            dump_format(runs, args.format)

    cmd = parser.add_command("runs", cmd_runs, description="Queries and displays runs.")
    cmd.add_argument(
        "--job",
        "-j",
        metavar="JOB-ID",
        default=None,
        help="show only runs of job JOB-ID",
    )
    cmd.add_argument(
        "--state",
        "-s",
        metavar="STATE",
        default=None,
        choices=[r.name for r in State],
        help="show only runs in STATE",
    )

    def parse_times_arg(string: str) -> tuple[Time | None, Time | None]:
        try:
            return apsis.cmdline.parse_time_span(string)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(str(exc))

    cmd.add_argument(
        "--times",
        "-t",
        metavar="TIMESPAN",
        type=parse_times_arg,
        default=(None, None),
        help=(
            "show only runs whose schedule time is in TIMESPAN, given as START..END "
            "with START inclusive and END exclusive. either end may be left off, and each "
            "is a time with a zone, 'now', +DURATION from now, or a daytime meaning today. "
            "examples: 2026-10-01T00:00:00Z..2026-10-02T00:00:00Z, "
            "2026-10-01T00:00:00Z.., ..2026-10-02T00:00:00Z, now..+2h, 09:00:00..17:00:00"
        ),
    )
    cmd.add_argument(
        "--limit",
        "-l",
        metavar="N",
        type=int,
        default=None,
        help="show only the newest N runs (default: all)",
    )

    grp = cmd.add_mutually_exclusive_group()
    grp.add_argument("--summary", action="store_true", default=False, help="summarize each run")
    add_dump_format_option(grp)

    # --- command: schedule -------------------------------------------

    def cmd_schedule(client, args):
        runs = client.schedule(
            args.job_id,
            dict(args.args),
            args.time,
            count=args.count,
            stop_time=args.stop_time,
        )
        for run in runs:
            apsis.cmdline.print_run(run, con)

    def parse_arg(arg):
        name, value = arg.split("=", 1)
        return name, value

    cmd = parser.add_command("schedule", cmd_schedule, description="Schedules a new run.")
    cmd.add_argument(
        "--count", metavar="NUM", type=int, default=1, help="schedule NUM runs [def: 1]"
    )
    cmd.add_argument(
        "--stop-time",
        metavar="TIME",
        default=None,
        help="schedule program stop at TIME [time or duration]",
    )
    cmd.add_argument(
        "time",
        metavar="TIME",
        type=apsis.cmdline.parse_at_time,
        help="time to run [time, daytime, 'now']",
    )
    cmd.add_argument("job_id", metavar="JOB-ID", help="run an instance of JOB-ID")
    cmd.add_argument(
        "args",
        metavar="NAME=VAL",
        type=parse_arg,
        nargs="*",
        help="run JOB-ID with NAME=VAL",
    )

    # --- command: signal ---------------------------------------------

    def cmd_signal(client, args):
        for run_id in args.run_id:
            client.signal(run_id, args.signum.upper())

    cmd = parser.add_command("signal", cmd_signal, description="Sends a signal to a running run.")
    cmd.add_argument("signum", metavar="SIGNAL", default="SIGTERM", help="signal name or number")
    cmd.add_argument("run_id", metavar="RUN-ID ...", nargs="+")

    # --- command: start ----------------------------------------------

    def cmd_start(client, args):
        for run_id in args.run_id:
            client.start(run_id)

    cmd = parser.add_command(
        "start", cmd_start, description="Forces a scheduled or waiting run to start."
    )
    cmd.add_argument("run_id", metavar="RUN-ID ...", nargs="+")

    # --- command: stop ---------------------------------------------------------

    def cmd_stop(client, args):
        for run_id in args.run_id:
            client.stop_run(run_id)

    cmd = parser.add_command(
        "stop", cmd_stop, description="Requests orderly stop of a running run."
    )
    cmd.add_argument("run_id", metavar="RUN-ID ...", nargs="+")

    # --- command: watch ----------------------------------------------

    def cmd_watch(client, args):
        async def loop():
            async with client.get_run_updates(args.run_id, init=True) as msgs:
                async for msg in msgs:
                    finished = None
                    for type, val in msg.items():
                        match args.output:
                            case "silent":
                                pass

                            case "json":
                                print(ujson.dumps({type: val}))

                            case _:
                                if type == "run_log_append":
                                    time = Time(val["timestamp"])
                                    print(f"{time:@display}: {val['message']}")
                                else:
                                    # FIXME: Show run or output metadata?
                                    pass

                        if (
                            args.finish
                            and type == "run"
                            and (state := State[val["state"]]).finished
                        ):
                            finished = state

                    sys.stdout.flush()
                    if finished is not None:
                        raise SystemExit(0 if finished == State.success else 1)

        asyncio.run(loop())

    cmd = parser.add_command("watch", cmd_watch, description="Watches a run for run log updates.")
    cmd.add_argument("run_id", metavar="RUN-ID")
    cmd.add_argument(
        "--finish",
        action="store_true",
        default=True,
        help="exit when the run finishes [def]",
    )
    cmd.add_argument(
        "--no-finish",
        action="store_false",
        dest="finish",
        help="don't exit when the run finishes",
    )
    grp = cmd.add_mutually_exclusive_group()
    grp.add_argument(
        "--silent",
        "-s",
        action="store_const",
        const="silent",
        dest="output",
        help="produce no output",
    )
    grp.add_argument(
        "--json",
        action="store_const",
        const="json",
        dest="output",
        help="dump run update messages in JSON",
    )

    # --- test commands -----------------------------------------------

    def cmd_test0(client, args):
        time = now()
        past = args.past
        rng = args.fut - past

        for i in range(args.num):
            run = client.schedule("reruntest", {"id": i}, time + past + rng * random.random())
            log.info(f"scheduled: {run['run_id']}")

    cmd = parser.add_command("test0", cmd_test0, description="[TEST] Schedule reruntest.")
    cmd.add_argument("num", metavar="NUM", type=int, nargs="?", default=1)
    cmd.add_argument("fut", metavar="SECS", type=float, nargs="?", default=60)
    cmd.add_argument("past", metavar="SECS", type=float, nargs="?", default=0)

    # -------------------------------------------------------------

    args = parser.parse_args()
    try:
        url = apsis.service.client.get_url(args.host, args.port)
    except ValueError as exc:
        parser.error(str(exc))
    client = apsis.service.client.Client(url=url)
    con = apsis.cmdline.get_console()

    try:
        args.cmd(client, args)
    except apsis.service.client.APIError as err:
        apsis.cmdline.print_api_error(err, con)
        raise SystemExit(1)
    except (KeyboardInterrupt, BrokenPipeError):
        pass


# -------------------------------------------------------------------------------

if __name__ == "__main__":
    main()
