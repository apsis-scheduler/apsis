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
        "always": CHOICE
      }
    },
    ...
  ],
  "truncated": false,
  "counts": {"not-succeeded": 1, "always": 1}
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
  found under.  `root` has no parents.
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
- Only runs scheduled around RUN-ID are listed for `root` when it has no args or
  too many runs have them, for a dependent found around RUN-ID when its own args
  can't be looked up, such as when too many runs have them, and for every
  instance if the database lacks the indexes to find runs by args.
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
- `excluded`: the caller left the instance out
- `never`: the job's `rerun` value is `never`
- `succeeded`: the instance succeeded, and the choice is `not-succeeded` or the
  job's `rerun` value isn't `always`
- `needs-parent`: `parent` isn't being rerun

The run itself is always rerun.  `counts` is the number of `instances` each
choice includes, and `truncated` is true if the tree stopped at
`rerun.downstream.max_runs` instances.

`apsis rerun RUN-ID --downstream CHOICE --dry-run` prints the tree.
