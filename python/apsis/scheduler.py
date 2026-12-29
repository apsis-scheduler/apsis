import asyncio
import itertools
import logging
from ora import Time, now

from .runs import Instance
from apsis.lib.parse import parse_duration
from apsis.lib.py import get_cfg

log = logging.getLogger(__name__)

# -------------------------------------------------------------------------------


def get_insts_to_schedule(job, start, stop):
    """
    Builds runs to schedule for `job` between `start` and `stop`.

    :return:
      Iterable of (sched_time, stop_time, inst).
    """
    for schedule in job.schedules:
        if schedule.enabled:
            times = itertools.takewhile(lambda t: t[0] < stop, schedule(start))
            for sched_time, args in times:
                args = {**args, "schedule_time": sched_time}
                args = {a: str(v) for a, v in args.items() if a in job.params}
                stop_time = (
                    None if schedule.stop_schedule is None else schedule.stop_schedule(sched_time)
                )
                # FIXME: Store additional args for later expansion.
                yield sched_time, stop_time, Instance(job.job_id, args)


def get_horizon(cfg: dict) -> float:
    """Returns `schedule.horizon` in seconds."""
    return parse_duration(get_cfg(cfg, "schedule.horizon", 86400))


class Scheduler:
    """
    Agent that creates and schedules new runs according to job schedules, up
    to a future time (the "scheduler time").

    Does not own any runs.
    """

    def __init__(self, cfg, jobs, schedule, stop):
        """
        :param jobs:
          Jobs object.
        :param schedule:
          Function of `time, run` that schedules a run.
        """
        horizon = get_horizon(cfg)
        assert horizon > 0

        cfg = cfg.get("schedule", {})

        max_age = cfg.get("max_age")
        if max_age is not None:
            max_age = parse_duration(max_age)
            assert max_age > 0

        since = cfg.get("since")
        if since is not None:
            since = now() if since == "now" else Time(since)
            stop = max(stop, since)

        log.info(f"scheduler starts from {stop}")

        self.__jobs = jobs
        self.__stop = stop
        self.__schedule = schedule
        self.__horizon = horizon
        self.__max_age = max_age

    def set_jobs(self, jobs):
        """
        Replaces the jobs object.
        """
        self.__jobs = jobs

    def get_scheduler_time(self):
        """
        Returns the time up to which runs have been scheduled.
        """
        return self.__stop

    async def schedule(self, stop):
        """
        Advances scheduler time to `stop` by scheduling runs.
        """
        if stop <= self.__stop:
            # Nothing to do.
            return

        log.debug(f"scheduling runs until {stop}")
        n = 0
        for job in self.__jobs.get_jobs():
            items = get_insts_to_schedule(job, self.__stop, stop)
            for sched_time, stop_time, inst in items:
                await self.__schedule(sched_time, inst, stop_time=stop_time)
                # using modulo instead of batching a generator because reducing allocations actually matters here for
                # because of GC pressure
                n += 1
                if n % 5 == 0:
                    # Performance optimization for cases where apsis is recovering after extended downtime and needs to
                    # launch thousands of runs at once. Scheduling all the runs to run immediately without yielding can
                    # make it a long wait until the scheduler will respond to network requests. The number 5 was chosen
                    # after measuring startup times.
                    await asyncio.sleep(0)

        self.__stop = stop

    async def loop(self):
        """
        Infinite loop that periodically schedules runs.
        """
        try:
            while True:
                # Make sure we're not too old.
                time = now()
                log.debug(f"scheduler loop: {time}")

                if self.__max_age is not None and self.__max_age < time - self.__stop:
                    raise RuntimeError(f"last scheduled more than {self.__max_age} s ago")

                await self.schedule(time + self.__horizon)
                await asyncio.sleep(60)

        except asyncio.CancelledError:
            pass

        except Exception:
            log.critical("scheduler loop failed", exc_info=True)
            raise SystemExit(1)
