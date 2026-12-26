Jobs
====

Jobs are configured by files in the jobs directory.  The jobs directory may
contain subdirectories, to organize jobs.  Each job file uses the `.yaml` file
suffix, and specifies one job, with a unique job ID, in YAML format.

The Apsis config file specifies the location of the jobs directory; see
[[config]].

A job config contains these top-level keys:

- `params` (optional)
- `program`, which specifies what to run 
- `schedule`, which specifies when to schedule runs
- `metadata` (optional), additional information not interpreted by Apsis
- `conditions` (optional) that must be met for a run
- `actions` (optional) to take when a run changes state
- `retry` (optional), to rerun a run that fails
- `rerun` (optional), how runs of the job may be rerun in bulk

For durations in seconds, you may also use durations like `30s`, `10 min` (600
seconds), `1.5h` (5400 seconds), and `1 day` (86400 seconds).


Job ID
------

The job's ID is given by the path under the jobs directory, with the `.yaml`
suffix removed.  For example, if the jobs directory is `/path/to/jobs`, the job
file `/path/to/jobs/data/pipeline/start.yaml` has the job ID
`data/pipeline/start`.


Params
------

The `params` key in the job config takes a list of parameter names.  For
example,

.. code:: yaml

    params:
      - date
      - message

or equivalently,

.. code:: yaml

    params: ["date", "message"]

If `params` is omitted, the job has no parameters.

Parameters aren't required; a job without parameters can be run repeatedly, just
like a cron job.

A parameter name must be a letter or underscore followed by letters, digits, and
underscores, since it is used as a template variable when :ref:`binding
<binding>` a run, as part of an `APSIS_ARG_`-prefixed environment variable for
the run's program, and as `NAME=VALUE` on the `apsis schedule` command line.

A few names that fit that rule are still not allowed, because a `{{ ... }}`
expansion wouldn't give the argument's value:

- the jinja2 literals `true`, `false`, `none`, `True`, `False`, `None`, and the
  operator `not`
- `self` and `loop`, which jinja2 binds itself
- the names Apsis provides to expansion, listed under :ref:`binding`, which a
  parameter would shadow

Only these exact spellings; `TRUE` and `Self`, for instance, are fine.


Program
-------

The `program` key program describes how a run executes.  Apsis provides several
types of programs, and you may extend Apsis with additional program types as
well.

See :ref:`programs` for more information.


Schedule
--------

The `schedule` key specifies when new runs are created and for when they are
scheduled.

A job may have a single schedule, given as a dict, or multiple schedules, as a
list of dicts.

.. code:: yaml

    # Single schedule
    schedule:
        type: interval
        interval: 3600

    # Two schedules
    schedule:
      - type: interval
        interval: 3600
      - type: daily
        tz: UTC
        daytime: 12:00:00

See :ref:`schedules` for more information.


Metadata
--------

A job can store arbitrary metadata, such as descriptive text, tags, and operator
instructions.  The `metadata` key accepts arbitrary subkeys.  None affect how
runs of the job are executed.

Apsis does understand certain metadata keys.  The `description` key contains
descriptive Markdown text shown in the UI.

.. code:: yaml

    metadata:
        description: |
            Daily cleanup job.

            Removes temporary files that have been created within the last 24
            hours.

The `labels` key is an array of string labels, also shown in the UI.

.. code:: yaml

    metadata:
        labels:
            - test
            - blue-team

Any other metadata keys are preserved but ignored by Apsis.


Conditions
----------

The `condition` key describes zero or more conditions that must be satisfied
before Apsis starts the run's program.  Apsis provides several types of
conditions, and you may extend Apsis with additional condition types as well.

See :ref:`conditions` for more information.


Actions
-------

FIXME: Write this.


Retry
-----

The `retry` key makes Apsis rerun a run of the job when it fails.  `count` is
how many times to retry after the original run, from 1 to 5, and `delay` is how
long after a failure the retry is scheduled, in seconds or as a duration up to
5 minutes.  Without `delay` the retry is scheduled right away.

.. code:: yaml

    retry:
      count: 2
      delay: 1 min

Each retry is a new run of the same instance with the same args, and it goes
through the job's conditions again.  Apsis uses the retry setting the job has
when a run fails, so a change to it applies to the next retry.  A job without
`retry` is never retried, and a manual rerun counts as a new original run.

A run that errors after its program started, for example because Apsis lost
its agent, is retried the same way as a failed run.  Apsis does not retry a run
that

- errors before its program starts, for example because of bad args
- is stopped, killed or marked as failure by hand, from the UI or the CLI
- is stopped by its stop time, or would have its retry start after it

A retry run has a `retry` key in its metadata from the start, and an original
run gets one only once it fails or errors after its program started, so a run
that succeeds on the first attempt has no `retry` key.  The key holds the
`attempt`, which is 0 for the original run, the `count`, the `original` run ID
on a retry, and `pending`, which is set when the run fails and is true when
another retry is scheduled, with that retry's run ID in `next`.


Rerun
-----

The `rerun` key says how runs of the job may be rerun in bulk.

.. code:: yaml

    rerun: never

It takes one of these values.

- `always`: a run may be rerun even if it succeeded
- `not-succeeded`: a run may be rerun only if it didn't succeed, unless the
  choice below is `everything`
- `never`: a run may not be rerun in bulk

A job without `rerun` takes the `rerun.job_default` value from the
:ref:`config <config>`, which is `not-succeeded` unless set.  The job page and
the job API show the value that applies.  The setting doesn't limit rerunning a
single run, or the run you name in a rerun with downstream runs.

`apsis rerun RUN-ID \--downstream CHOICE` reruns a run together with the runs
downstream of it, as one rerun batch.  Rerun batches need a database that
``scripts/migrate-db.py`` has migrated.  The command answers as soon as the batch
has its ID, and Apsis creates the rest of its runs after that.  If Apsis stops
before it has made them all, the runs made are complete and the rest aren't made.
Where a run in the batch depends on an instance that is also in the batch, a
`pinned_dependency` condition takes the place of the dependency.  It waits for that one new run to reach one of the
states of the dependency, so an older success doesn't count, and `exist` doesn't
apply.  The wait follows automatic retries of that run, and if the run or its
last retry finishes in some other state, the waiting run is skipped.  A run
waits on its pinned dependencies first and then on its other conditions in the
order listed.  A pinned wait has no time limit, and `waiting.max_time` is counted
from when the last one passes.  A retry of a run in a batch stays in the batch.
Instances in a dependency cycle are left out of a batch and can be rerun one at a
time.  `apsis batches` lists batches, and `apsis batch BATCH-ID` shows one, and
with `\--cancel` skips its runs that are still scheduled or waiting, once the
batch has been created.

`CHOICE` says which instances downstream of RUN-ID are rerun.

- `not-succeeded`: those that didn't succeed
- `everything`: those that didn't succeed and those that did

An instance succeeded if its newest run did, so an older success doesn't count,
and a run that is still `new` or that the scheduler has only scheduled doesn't
count if the instance has other runs.  No choice reruns an instance of a `never`
job or one with a run in flight.  An instance is also left out if a parent it
needs isn't being rerun.  A succeeded instance needs every parent of it
downstream of RUN-ID, and other instances need those that finished without
success.  An instance that gets a run in flight or a new run while the batch is
being created, or that another batch being created set out to rerun, is left
alone, as are the instances below it that need it by the same rule.  Apsis
refuses the whole rerun while RUN-ID or any other run of its instance is
unfinished, not counting other runs that the scheduler has only scheduled.


.. _binding:

Binding
-------

Apsis creates specific runs for a job, according to the job's schedule.  When
Apsis creates a run, it **binds** the run's arguments in the program,
conditions, and actions.  Each string-valued config field is expanded as a
`jinja2 template <https://jinja.palletsprojects.com/en/2.11.x/templates/>`_.
The run's args are available as substitution variables.

For example, consider this job config:

.. code:: yaml

    params:
    - color
    - fruit

    program:
        type: procstar-shell
        command: "echo The color of {{ fruit }} is {{ color }}."

When Apsis creates a run with `color: red` and `fruit: apple`, it expands the
program to,

.. code:: yaml

    program:
        type: procstar-shell
        command: "echo The color of apple is red."

The contents of a `{{ ... }}` expansion is evaluated as a `jinja2 expression
<https://jinja.palletsprojects.com/en/3.1.x/templates/#expressions>`_.  The
following additional Ora types and functions are available:

- `Date <https://ora.readthedocs.io/en/latest/dates.html#dates>`_
- `Daytime`
- `Time <https://ora.readthedocs.io/en/latest/times.html#times>`_
- `TimeZone <https://ora.readthedocs.io/en/latest/time-zones.html#time-zone-objects>`_
- `get_calendar <https://ora.readthedocs.io/en/latest/calendars.html#finding-calendars>`_
- `from_local <https://ora.readthedocs.io/en/latest/localization.html#local-to-time>`_
- `to_local <https://ora.readthedocs.io/en/latest/localization.html#time-to-local>`_

Python's `format` builtin is available too, as are the run's own `run_id` and
`job_id`.

These functions and types allow you to perform time computations on program and
condition dates and times.  For example, this job has a dependency on another
job *load data*.  Each run of this job is labeled with a date, and depends on a
*load data* run with the previous date, according to the *workdays* calendar.

.. code:: yaml

    params: [region, date]

    ...

    condition:
        type: dependency
        job_id: load data
        args:
            date: {{ get_calendar('workdays').before(date) }}

Keep in mind that Apsis run arguments are always strings, so Apsis converts the
result using `str`.


Checking jobs
=============

Invoke `apsisctl check-jobs JOBDIR` to load and check the jobs in a job
directory.  This runs the same checks that Apsis uses when starting.

With `--check-dependencies-scheduled`, this also attemps to check that the
dependencies of each scheduled job are also scheduled.  This check is heuristic,
as it checks dependencies only of runs scheduled in the next 24 hours, and
considers only dependency runs scheduled in the last 24 hours and the next 24
hours.


Changes to jobs
===============

When Apsis creates a run from a job, it binds the run's args to the job's
program, conditions, and actions.

However, whenever a job is changed, or when the Apsis server restarts, Apsis
removes scheduled runs and recreates them from jobs' schedules.  (Any runs
manually scheduled for the job through the UI are exempt from this; only runs
that Apsis created from a job's schedule are recreated.)  This means that
changes to a job's schedules immediately affect future scheduled runs.  When
Apsis recreates a run, it uses the current definition of its job, and picks up
any changes to programs, conditions, and actions.

When Apsis reloads jobs or restarts, it also updates the other scheduled and
waiting runs of each changed job, like runs scheduled by hand and reruns.  It
binds the run's args to the job's current program, conditions, and actions, and
a waiting run checks its updated conditions again from the first one.  If Apsis
can't bind the run's args to the job's current definition, for example because
the job's params changed and no longer match the run's args, the run doesn't
transition to error.  It stays scheduled or waiting with the program,
conditions, and actions it already had, and Apsis adds a message to its run log
that says why.

As a result, these rules generally describe a run's relationship to its job:

1. Scheduled runs in the future reflect a job's current schedules.  Runs
   scheduled in the past are of course not affected by subsequent changes to the
   job's schedules.

2. A run that hasn't started yet reflects its job's current program,
   conditions, and actions, unless the change didn't fit the run.

3. If you rerun a run, the rerun always reflects its job's current program,
   conditions, and actions.  A :ref:`rerun with changes <config>` also reflects
   them, apart from what it changes.

