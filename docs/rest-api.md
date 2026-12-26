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
        "always": CHOICE,
        "everything": CHOICE
      }
    },
    ...
  ],
  "counts": {"not-succeeded": 1, "always": 1, "everything": 1}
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
- See `rerun.downstream` in the config docs for which runs are looked at.
- A dependent may not be listed if its job's params or conditions were changed
  after its runs were created.
- `run_ids` are the instance's runs, oldest first.
- `waits_on` lists the instances outside the tree that the run `run_id` depends
  on and that have runs, all finished or left in the `new` state and none in a
  state the dependency accepts.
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
- `succeeded`: the instance succeeded, and the choice is `not-succeeded`, or is
  `always` and the job's `rerun` value isn't `always`
- `cycle`: the instance is in a dependency cycle, which may go through `root`,
  or under one in the tree
- `needs-parent`: `parent` isn't being rerun

`counts` is the number of `instances` each choice includes.
