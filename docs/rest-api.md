### Create a run

To create a run of an existing job:
```
POST /api/v1/runs
request = {
  "job_id": "JOB-ID",
  "args": {
    "PARAM": "VALUE",
    ...
  },
  "times": {
    "schedule": "TIME"
  }
}
```

If the schedule time is omitted, the run is run immediately.  Args may be
omitted if empty.

To create an ad hoc job and a run of it:
```
POST /api/v1/runs
request = {
  "job": {
    ...
  },
  "args": {
    "PARAM": "VALUE",
    ...
  },
  "times": {
    "schedule": "TIME"
  }
}
```

The format of the job is the same as job files in the job repo.  As above, the
run is run immediately if the schedule time is omitted.  Args is usually not
required and may be omitted.



### Rerun a run

To rerun a run:
```
POST /api/v1/runs/RUN-ID/rerun
response = {
  "when": "TIME",
  "runs": {"NEW-RUN-ID": RUN},
  "show_run_id": "NEW-RUN-ID"
}
```

To rerun it with the instances downstream of it, as one rerun batch:
```
POST /api/v1/runs/RUN-ID/rerun
request = {
  "downstream": "not-succeeded",
  "include": [{"job_id": "JOB-ID", "args": {"PARAM": "VALUE", ...}}, ...],
  "rerun_root": true
}
response = {
  "when": "TIME",
  "runs": {"NEW-RUN-ID": RUN},
  "show_run_id": "NEW-RUN-ID",
  "rerun_batch": {"id": "bN", "planned": COUNT, "creating": true}
}
```

- Rerun batches need a database that `scripts/migrate-db.py` has migrated.
  Without that, a request with `downstream` is a 400, and so are listing,
  reading, and cancelling batches.
- `downstream` is `not-succeeded` or `everything`.  The downstream tree below
  says which instances each one includes.  Without `downstream`, only the run
  itself is rerun.
- `include` is optional and lists the only downstream instances that may be
  rerun.  Each is still rerun only if the choice includes it when the request
  arrives.  Without `include`, everything the choice includes is rerun.
- `rerun_root` is optional and true by default.  If false, RUN-ID itself isn't
  rerun, only the downstream instances.
- The request answers as soon as the batch has its ID, which is when its first
  run exists, and the other runs are created after it.  Read the batch below to
  follow them.
- The first run is in `runs` and `show_run_id`, and its number is the number in
  `id`.
- `planned` is the number of runs the batch set out to create, and `creating` is
  false if it had already created them.
- With `downstream`, it is a 400 if RUN-ID or any other run of its instance is
  unfinished, however old the run or whenever it is scheduled, whether
  `rerun_root` is true or false.  A run the scheduler has only scheduled doesn't
  count unless it is RUN-ID, and a run left in the `new` state never counts.
  The error is `JOB(ARGS) is already being rerun in rerun batch bN` if the
  newest such run is in a rerun batch, else `JOB(ARGS) has a run in flight,
  rN`.  This is checked when the request arrives and again before the batch
  creates its first run, and a refused request creates no runs.  Without
  `downstream` this isn't checked.
- It is also a 400, with `JOB(ARGS) is already being rerun`, while another
  request with `downstream` for the instance of RUN-ID is still building its
  batch, or while a batch being created set out to rerun that instance.  The
  error ends with `in rerun batch bN` once that batch has an ID.  The request
  doesn't wait for that one.
- A batch leaves alone the dependents that another batch being created set out
  to rerun, with what needs them, and lists them in `changed`.
- It is a 400 too if it would create no runs.
- A refusal is always in the reply to this request, since it is decided before
  the first run exists.
- Once Apsis starts creating the runs, it goes on if the client disconnects.

Each run of a batch, including automatic retries of its runs, has `{"id": "bN"}`
in its `rerun_batch` metadata, with `pinned`, the run IDs it is pinned to wait
on, if there are any.  The first run's also has `user`, `time`, the `run_id`
asked about with its `job_id` and `args`, the `choice`, `planned`, and once
creation has run to its end, `changed`.  A run summary of a run in a batch has
that metadata, except `changed`, in `rerun_batch`.

`apsis rerun RUN-ID --downstream CHOICE` prints the tree, asks to confirm, and
reruns the instances it shows as included.  `--yes` skips the question,
`--downstream-only` leaves RUN-ID out, and `--exclude JOBS`, job IDs separated by
commas, leaves out those jobs and everything below them in the tree.

### Rerun a run with changes

See "Rerun with changes" in the config docs for who may do this and what the new
run runs.  To rerun a run on a different env:
```
POST /api/v1/runs/RUN-ID/rerun
request = {"changes": {"env": "NAME"}}
```

- The new run's `rerun_changes` metadata is `{"user": "USER", "env": {"from":
  "OLD-NAME", "to": "NAME", "from_path": "OLD-FIRST-WORD", "path":
  "NEW-FIRST-WORD"}}`.
- `changes` may be sent with `downstream`, in which case it applies to RUN-ID
  and never to the downstream runs.  `rerun_root` must not be false.
- A user who may not rerun with changes is a 403.
- Any other refusal is a 400 with the reason.

`apsis rerun RUN-ID --env NAME` does the same, and works with `--downstream`,
but not with `--dry-run` or `--downstream-only`.

To rerun a run with its command edited:
```
POST /api/v1/runs/RUN-ID/rerun
request = {"changes": {"command": "STRING"}}
```

- `rerun_changes` metadata then has `"command": {"from": ["OLD-WORD", ...],
  "to": ["NEW-WORD", ...]}`.
- `env` may be sent with `command`, in which case it applies to the first word of
  the edited command.
- `STRING` can be at most 100,000 characters.

`apsis rerun RUN-ID --command STRING` does the same for one RUN-ID, with the same
limits on flags as `--env`.

To find what you may change on a rerun of a run:
```
GET /api/v1/runs/RUN-ID/rerun_changes
response = {"env": {"current": "OLD-NAME", "pattern": "PATTERN"},
            "command": {"current": "STRING"}}
```

Both `current` values come from the job's current command and not from RUN-ID's.
Each key is there only if you may make that change.  A run ID in the command is
RUN-ID's.

### List rerun batches

To list rerun batches, however old they are:
```
GET /api/v1/rerun_batches?before=BATCH-ID&limit=N
response = {
  "batches": [
    {
      "id": "bN",
      "user": "USER",
      "time": "TIME",
      "run_id": "RUN-ID",
      "job_id": "JOB-ID",
      "args": {"PARAM": "VALUE", ...},
      "choice": "not-succeeded",
      "planned": COUNT,
      "creating": false,
      "counts": {"STATE": COUNT, ...}
    },
    ...
  ],
  "more": true
}
```

- `batches` are newest first.  With `before`, they are the ones with a number
  below that of BATCH-ID, which need not name a batch.
- `order` is optional, `desc` if not given.  With `asc`, `batches` are the oldest
  that match, oldest first, `more` is true if there are newer ones, and `before`
  isn't allowed.  With `since`, this reads the batches that follow a time.
- `run_id`, `job_id`, and `args` are of the run the batch was started from, and
  `counts` counts the batch's runs by state.
- `planned` and `creating` are as in a read of the batch below.
- `limit` is optional, 50 if not given and at most 200.  `more` is true if there
  are still older batches.

These optional params filter the list, and a batch is listed when it matches all
of those given.  `before` and `more` page through the filtered list.

| Param | Matches a batch when |
|---|---|
| `job=TEXT` | one of its runs is of a job whose ID contains TEXT |
| `state=STATE` | one of its runs is in STATE |
| `user=USER` | USER started it |
| `run_id=RUN-ID` | RUN-ID is one of its runs, or it was started from RUN-ID |
| `arg=NAME=VALUE` | the run it was started from has the arg NAME with VALUE |
| `since=TIME`, `until=TIME` | it was started at or after `since` and before `until` |

`job` and `state` may be given more than once.  One run of the batch has to have
a job ID that contains every `job`, matching case, and be in one of the states,
so `job=load&state=failure` finds the batches where such a job failed.  `arg`
may be given more than once too, and the run has to have every one.

A malformed BATCH-ID, a `limit` that isn't a positive integer, an unknown STATE,
a TIME that isn't a time with a zone, an `arg` without `=`, another `order`, or
`before` with `order=asc` is a 400.

`apsis batches` prints the newest of these, and takes `--before BATCH-ID`,
`--limit N`, `--format json|yaml`, and for the filters `--job TEXT`,
`--state STATE`, `--arg NAME=VALUE`, `--user NAME`, `--run RUN-ID`,
`--since TIME`, and `--until TIME`.  A TIME there is one time in any form
`apsis runs --times` takes, so `09:00:00` means today.

### Read a rerun batch

To read a rerun batch:
```
GET /api/v1/rerun_batches/BATCH-ID?since=TIME
response = {
  "id": "bN",
  "user": "USER",
  "time": "TIME",
  "run_id": "RUN-ID",
  "job_id": "JOB-ID",
  "args": {"PARAM": "VALUE", ...},
  "choice": "not-succeeded",
  "planned": COUNT,
  "creating": false,
  "changed": [{"job_id": "JOB-ID", "args": {...}}, ...],
  "runs": [
    {
      "job_id": "JOB-ID",
      "args": {"PARAM": "VALUE", ...},
      "run_id": "RUN-ID",
      "state": "waiting",
      "times": {"schedule": "TIME", ...},
      "labels": ["LABEL", ...],
      "dependencies": [["JOB-ID", {"PARAM": "VALUE", ...}], ...],
      "rerun_batch": {"id": "bN", "pinned": ["RUN-ID", ...]},
      "pinned": ["RUN-ID", ...]
    },
    ...
  ],
  "counts": {"STATE": COUNT, ...},
  "as_of": "TIME"
}
```

- `run_id`, `job_id`, and `args` are of the run the batch was started from.
- `planned` is the number of runs the batch set out to create, and `creating` is
  true while Apsis is still creating them.
- The key `changed` is present only once creation has run to its end.  It lists
  instances that were left alone, which are those in `include` that weren't rerun
  and those that, when their turn came, had an unfinished run, a newest run other
  than the one in the tree, or a stored run that can't be read.  A run the
  scheduler has only scheduled doesn't count here.  An instance below one left
  alone at its turn is listed too if it then needs a parent that isn't being
  rerun, as `needs-parent` below.
- A batch whose creation didn't run to its end, because Apsis stopped or creating
  a run failed, has `"interrupted": true` and no `changed`.  The runs it made are
  complete and the rest aren't made.
- `runs` are the batch's runs in the order they joined it, including automatic
  retries, so there can be more than `planned`.  Each is a run summary, as in the
  runs list, with `pinned`, the runs it is pinned to wait on.
- `since` is optional and is the `as_of` of an earlier reply, URL encoded.  With
  it, `runs` holds only the runs that changed state since then, which may include
  some already seen.  Everything else is as without it, and `counts` counts all
  the batch's runs.
- A BATCH-ID that doesn't name a rerun batch is a 404, and a `since` that isn't a
  time is a 400.

### Cancel a rerun batch

To skip the runs of a rerun batch that are still scheduled or waiting:
```
POST /api/v1/rerun_batches/BATCH-ID/cancel
response = {"run_ids": ["RUN-ID", ...]}
```

- The newest runs are skipped first, and `run_ids` lists the runs this request
  skipped, in that order.  A retry takes the place of its first attempt in that
  order.
- Runs that are starting, running, or stopping are left alone.  Runs that join
  the batch while the request is running, like automatic retries, are skipped
  too, after the rest.
- A batch that is still being created is a 400, and none of its runs are
  skipped.
- A BATCH-ID that doesn't name a rerun batch is a 404.

`apsis batch BATCH-ID` prints the batch as a tree, saying if it is being created
or was cut off.  With `--cancel` it then asks to confirm and skips the runs, and
`--yes` skips the question.  `--format json|yaml` writes the batch as data, or
with `--cancel` the cancel's reply.

### Downstream tree of a run

To list the job instances, a job and its args, downstream of a run through
dependency conditions:
```
GET /api/v1/runs/RUN-ID/downstream
response = {
  "root": {...INSTANCE, "rerun_batch": "bN"},
  "instances": [
    {
      ...INSTANCE,
      "choices": {
        "not-succeeded": CHOICE,
        "everything": CHOICE
      }
    },
    ...
  ],
  "counts": {"not-succeeded": 1, "everything": 1}
}
```

Each INSTANCE is:
```
{
  "job_id": "JOB-ID",
  "args": {"PARAM": "VALUE", ...},
  "run_ids": ["RUN-ID", ...],
  "run_id": "RUN-ID",
  "state": "STATE",
  "state_reason": "REASON",
  "rerun": "not-succeeded",
  "parents": [{"job_id": "JOB-ID", "args": {...}}, ...],
  "waits_on": [{"job_id": "JOB-ID", "args": {...}}, ...]
}
```

- `instances` is in breadth first order and doesn't include the run's own
  instance, which is `root`.  An instance appears once, and `parents` lists
  every instance in the tree that it depends on, starting with the one it was
  found under.
- `rerun_batch` of `root` is the rerun batch of its run `run_id` if that run is
  unfinished and in one, else null.
- See `rerun.downstream` in the config docs for which runs are looked at.
- A dependent may not be listed if its job's params or conditions were changed
  after its runs were created.
- `run_ids` are the instance's runs, oldest first.
- `waits_on` lists the instances outside the tree that the run `run_id` depends
  on and that have no run in a state the dependency accepts and none that is
  scheduled, waiting, starting, running or stopping, including those with no
  runs at all.
- `run_id` is the run that decides the instance, which is the newest run that
  is scheduled, waiting, starting, running or stopping, else the newest run,
  passing over runs left in the `new` state and runs the scheduler has only
  scheduled unless there are no others.
- `state` is the state of that run, and `state_reason` is the reason for its
  last transition, or null.
- A run the scheduler has only scheduled doesn't count toward `state`,
  `state_reason` or `in-flight` when the instance has other runs, so it doesn't
  make the instance in flight.  A run scheduled by a person or a pending retry
  does.
- `rerun` is the job's `rerun` value.  It is null for `root` if its job no
  longer exists.

Each CHOICE says whether a rerun with that choice includes the instance:
```
{"included": false, "reason": "needs-parent", "parent": {"job_id": "JOB-ID", "args": {...}}}
```

`reason` and `parent` are null if `included` is true.  Otherwise `reason` is:

- `in-flight`: the run `run_id` isn't finished
- `never`: the job's `rerun` value is `never`
- `succeeded`: the instance succeeded, and the choice is `not-succeeded`
- `cycle`: the instance is in a dependency cycle, which may go through `root`,
  or under one in the tree
- `needs-parent`: `parent` isn't being rerun

`counts` is the number of `instances` each choice includes.

`apsis rerun RUN-ID --downstream CHOICE --dry-run` prints the tree.
