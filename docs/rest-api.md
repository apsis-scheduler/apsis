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
  "rerun_batch": {
    "id": "bN",
    "run_ids": ["NEW-RUN-ID", ...],
    "changed": [{"job_id": "JOB-ID", "args": {...}}, ...]
  }
}
```

- `downstream` is `not-succeeded`, `always`, or `everything`.  The downstream
  tree below says which instances each one includes.  Without `downstream`, only
  the run itself is rerun.
- `include` is optional and lists the only downstream instances that may be
  rerun.  Each is still rerun only if the choice includes it when the request
  arrives.  Without `include`, everything the choice includes is rerun.
- `rerun_root` is optional and true by default.  If false, RUN-ID itself isn't
  rerun, only the downstream instances.
- A request body, if there is one, that isn't a JSON object is a 400, and so is
  one with an unknown `downstream` choice, or with `downstream` and a bad
  `include` or `rerun_root`.
- `run_ids` are the batch's runs in the order they were created.  The first one
  is in `runs` and `show_run_id`, and its number is the number in `id`.
- `changed` lists instances that were left alone, each once.  These are the
  instances in `include` that weren't rerun, including any that aren't in the
  downstream tree, and, with or without `include`, instances that, when their
  turn came, had an unfinished run or a newest run other than the one in the
  tree.  A run the scheduler has only scheduled doesn't count here.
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
  request with `downstream` for the instance of RUN-ID is still building or
  creating its batch.  The request doesn't wait for that one.
- The request fails if it would create no runs.
- Once Apsis starts creating the runs, it goes on creating them if the client
  disconnects.  Shutting Apsis down stops it part way.

Each run of a batch has `{"id": "bN"}` in its `rerun_batch` metadata.  The
first run's also has `user`, `time`, the `run_id` asked about, the `choice`, and
`run_ids`, which automatic retries of the batch's runs join.  A batch run is
skipped if the run it waits on, after its retries, doesn't end in a state it
accepts.

A run summary of a run in a batch has `rerun_batch`, which is that metadata
without `run_ids` and `pinned`.  When the batch is created, the log of the
`run_id` asked about says it started the batch.

`apsis rerun RUN-ID --downstream CHOICE` prints the tree, asks to confirm, and
reruns it, sending as `include` the instances the printed tree includes.
`--yes` skips the question, and `--downstream-only` leaves RUN-ID out.

### Rerun a run with changes

A user in `rerun.changes.users` can rerun a run on a different env:
```
POST /api/v1/runs/RUN-ID/rerun
request = {"changes": {"env": "NAME"}}
```

- The new run runs its job's current command with the first word replaced by
  `rerun.changes.env.path` for `NAME`.  Its `rerun_changes` metadata is
  `{"user": "USER", "env": {"from": "OLD-NAME", "to": "NAME", "from_path":
  "OLD-FIRST-WORD", "path": "NEW-FIRST-WORD"}}`, and its log names the user and
  both envs.
- `OLD-NAME` and `from_path` come from the first word of the command the job now
  has for the instance of RUN-ID, or of `command` if sent.  RUN-ID's own command
  and changes don't count.  Without `command`, the new run ends in error if the
  job's command no longer starts with `from_path` when it is created, and then
  has no `rerun_changes` metadata.
- `changes` may be sent with `downstream`, in which case it applies to RUN-ID
  and never to the downstream runs.  `rerun_root` must not be false.
- A user who may not rerun with changes is a 403.
- It is a 400 if the env change isn't configured, `NAME` doesn't match
  `rerun.changes.env.pattern` or isn't a single part of a path, the job is gone
  or doesn't bind, its command has no command list, or the first word of the
  command doesn't match `rerun.changes.env.path`.  So is any other key in
  `changes`, and without `downstream`, any key in the request besides `changes`
  and `rerun_root`.

`apsis rerun RUN-ID --env NAME` does the same, and works with `--downstream`,
but not with `--dry-run` or `--downstream-only`.

With `rerun.changes.command` true, a listed user can also rerun a run with its
command edited, which lets them run any command as the job's user:
```
POST /api/v1/runs/RUN-ID/rerun
request = {"changes": {"command": "STRING"}}
```

- `STRING` is the whole command, split into words the way a shell splits them.
  No shell runs it and templates aren't expanded.  The words replace the job's
  whole command list, and nothing else about the run changes.
- `rerun_changes` metadata then has `"command": {"from": ["OLD-WORD", ...],
  "to": ["NEW-WORD", ...]}`, without `env` if no env was sent.  `from` is the
  command the job had for the instance of RUN-ID when it was edited.  The new run
  runs `to` even if the job's command has changed since.
- `env` may be sent with `command`, in which case it applies to the first word of
  the edited command, which has to match `rerun.changes.env.path`.
- Each rerun starts from the job's command, so a rerun of an edited run keeps the
  edit only if `command` is sent again.
- The log shows the edited command, cut short after 100 characters, and with
  `env` it shows only the new env name.
- It is a 400 if the command edit is off, `STRING` isn't a string, is longer than
  100,000 characters, can't be split, has no program to run, or has a NUL byte,
  or the job is gone, doesn't bind, or has no command list.

`apsis rerun RUN-ID --command STRING` does the same for one RUN-ID, with the same
limits on flags as `--env`.

To find what you may change on a rerun of a run:
```
GET /api/v1/runs/RUN-ID/rerun_changes
response = {"env": {"current": "OLD-NAME", "pattern": "PATTERN"},
            "command": {"current": "STRING"}}
```

Both `current` values come from the command the job now has for the instance of
RUN-ID, which is what a rerun with no changes runs, and not from RUN-ID's own
command.  `current` of `command` is quoted so that splitting it gives the same
words back.  The command shown for editing is the job's command as bound for
RUN-ID, so a run ID in it is RUN-ID's.  Each key is there only if you may make
that change.  The response is `{}` if you may change nothing, or the job is gone
or doesn't bind.

### Read a rerun batch

To read a rerun batch:
```
GET /api/v1/rerun_batches/BATCH-ID
response = {
  "id": "bN",
  "user": "USER",
  "time": "TIME",
  "run_id": "RUN-ID",
  "choice": "not-succeeded",
  "runs": [
    {
      "job_id": "JOB-ID",
      "args": {"PARAM": "VALUE", ...},
      "run_id": "RUN-ID",
      "state": "waiting",
      "times": {"schedule": "TIME", ...},
      "labels": ["LABEL", ...],
      "dependencies": [["JOB-ID", {"PARAM": "VALUE", ...}], ...],
      "rerun_batch": {"id": "bN"},
      "pinned": ["RUN-ID", ...]
    },
    ...
  ],
  "counts": {"STATE": COUNT, ...}
}
```

- `user`, `time`, `run_id`, and `choice` are those of the request that created
  the batch.  `user` is null if unknown.
- `runs` are the batch's runs in the order they joined it, including automatic
  retries.  Each is a run summary, as in the runs list, with `pinned`, the runs
  it is pinned to wait on.  `dependencies` is left out of a run that has none.
  A run with no stored summary is left out.
- `pinned` is also empty for a run that joined its batch before Apsis recorded
  what runs are pinned to.
- `counts` is the number of `runs` in each state.
- A BATCH-ID that doesn't name a rerun batch is a 404.

### Cancel a rerun batch

To skip the runs of a rerun batch that are still scheduled or waiting:
```
POST /api/v1/rerun_batches/BATCH-ID/cancel
response = {"run_ids": ["RUN-ID", ...]}
```

- The newest runs are skipped first, and an automatic retry counts as old as the
  run it retries.  `run_ids` lists every run this request skipped, in that
  order.  It is empty if nothing was left to skip.
- Runs that are starting, running, or stopping are left alone.  If one of them
  fails after the request, its automatic retry isn't cancelled.
- A run the scheduler is starting at that moment is left alone and isn't in
  `run_ids`, so a second request may be needed.
- Runs that join the batch while the request is running, like retries, are
  skipped too.  A request sent while the batch is still being created may miss
  runs created after the request finishes, and a run created while it runs may
  skip by itself and then isn't in `run_ids`.
- Each skipped run's log names the user and the batch.
- A BATCH-ID that doesn't name a rerun batch is a 404.

`apsis batch BATCH-ID` prints the batch as a tree.  With `--cancel` it then asks
to confirm and skips the runs, and `--yes` skips the question.

### Downstream tree of a run

To list the job instances, a job and its args, downstream of a run through
dependency conditions:
```
GET /api/v1/runs/RUN-ID/downstream
response = {
  "root": INSTANCE,
  "instances": [
    {
      ...INSTANCE,
      "choices": {
        "not-succeeded": CHOICE,
        "always": CHOICE,
        "everything": CHOICE
      }
    },
    ...
  ],
  "truncated": false,
  "counts": {"not-succeeded": 1, "always": 1, "everything": 1}
}
```

Each INSTANCE is:
```
{
  "job_id": "JOB-ID",
  "args": {"PARAM": "VALUE", ...},
  "run_ids": ["RUN-ID", ...],
  "state": "STATE",
  "state_reason": "REASON",
  "rerun": "not-succeeded",
  "depth": 1,
  "parents": [{"job_id": "JOB-ID", "args": {...}}, ...]
}
```

- `instances` is in breadth first order and doesn't include the run's own
  instance, which is `root`.  An instance appears once, and `parents` lists
  every instance in the tree that it depends on, starting with the one it was
  found under.  `root` lists as parents the instances in the tree that it depends
  on itself.  They, and the instances between `root` and them, are left out with
  the reason `cycle` unless an earlier reason applies.
- When a dependency passes at least one of the upstream job's args straight
  through, the dependent job's runs are found by those args, whenever they were
  scheduled, and `root`'s runs are found by its own args.
- Otherwise a dependent is found only if a run of it that depends on the
  upstream instance is scheduled around RUN-ID.  This is so for a dependent job
  when the upstream job no longer exists, when one of its dependencies on the
  upstream job, or with a templated job ID, passes no arg straight through or
  has a constant arg that can't be parsed, or when too many runs have the args.
  It is so for every job if the database lacks the indexes to find runs by args.
  Once a request has looked up a dependent job fifty times by only some of its
  params, it is also so for any further such lookup of that job.
- An instance lists its runs scheduled from the start of the window around
  RUN-ID onward, or all of them if it has none that late.  Around RUN-ID means a
  schedule time from `rerun.downstream.window_before`, three days by default,
  before that of RUN-ID to `rerun.downstream.window_after`, seven days by
  default, after it.
- Only runs scheduled around RUN-ID are listed for `root`, or for a dependent
  found around RUN-ID, when its own args can't be looked up, such as when too
  many runs have them, and for every instance if the database lacks the indexes
  to find runs by args.
- A dependent may not be listed if its job's params or conditions were changed
  after its runs were created.
- `run_ids` are the instance's runs, oldest first.
- `state` is `success` if any of the runs succeeded, else the state of the
  newest run.  `state_reason` is the reason for the newest run's last
  transition if that run is in `state`, else null.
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

- `in-flight`: the newest run isn't finished
- `excluded`: the request's `include` doesn't name the instance
- `never`: the job's `rerun` value is `never`
- `succeeded`: the instance succeeded, and the choice is `not-succeeded`, or is
  `always` and the job's `rerun` value isn't `always`
- `cycle`: the instance is in a dependency cycle, or under one in the tree
- `needs-parent`: `parent` isn't being rerun

The run itself is rerun unless the request leaves it out.  `counts` is the number of `instances` each
choice includes, and `truncated` is true if the tree stopped at
`rerun.downstream.max_runs` instances.

`apsis rerun RUN-ID --downstream CHOICE --dry-run` prints the tree.
