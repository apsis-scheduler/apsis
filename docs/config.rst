.. _config:

Configuring Apsis
=================

Configure the Apsis server by writing a YAML configuration file and specifying
it with the `\--config` command line option.  You can override individual
configurations using the `\--override NAME=VALUE` command line option; use dotted
names like `runs.lookback=86400` to specify hierarchical configuration names.

A sample file illustrating all config variables and their default values is
below.  Relative paths are interpreted relative to the path containing the
config file.

.. code:: yaml

    jobs: ./jobs                # path
    database:
      path: ./apsis.db          # path
      timeout: 10s              # duration

    runs:
      lookback: null            # seconds or a duration like 21d

    adhoc:
      enabled: false

    proxy_auth:
      enabled: false

    rerun:
      job_default: not-succeeded
      downstream:
        window_before: 3 days   # duration
        window_after: 7 days    # duration
        max_runs: 500
      changes:
        users: []               # who may rerun with changes
        # env:
        #   path: /opt/envs/{env}/bin/run
        #   pattern: '[0-9]{8}'
        command: false          # whether they may edit the command

    schedule:
      since: null               # now, or YYYY-MM-DDTHH:MM:SSZ
      max_age: null             # seconds
      horizon: 86400            # seconds

    waiting:
      max_time: null            # duration

    program_types:
      # ...

    schedule_types:
      # ...

    action_types:
      # ...

    host_groups:
      # ...

    python:
      gc:
        enabled: true
        threshold: [100000, 100, 100]

    procstar:
      # ...


A duration is in in seconds, or you may give durations like `30s`, `10 min`
(600 seconds), `1.5h` (5400 seconds), and `1 day` (86400 seconds).


Files
-----

`jobdir` specifies the path to the directory containing job files.

`database.path` specifies the path to the database file containing run state.

`database.timeout` specifies the lock timeout when accessing the database.


Runs
----

`runs.lookback` specifies the maximum run age, in seconds or as a duration like
`21d`.  Runs older than this are not held in memory and are not visible in user
interfaces.  They are retained in the database file, however.  If old runs are
archived, archive only runs older than the lookback, since job pages read runs
from the runs table that archiving prunes.


Ad hoc jobs
-----------

``adhoc.enabled`` controls whether Apsis accepts new ad hoc job definitions.  It
defaults to ``false`` and must be a YAML boolean.  Set it to ``true`` to use
``apsis adhoc`` or submit job definitions through the API, for example in a
local development environment.

When disabled, API requests containing a job definition return HTTP 403 before
the job is loaded or saved.  Previously saved ad hoc jobs can still be scheduled
or rerun, and queued and running jobs continue normally.  Registered jobs are
unaffected.


.. _proxy-auth:

Proxy auth
----------

``proxy_auth.enabled`` controls whether Apsis trusts the user an authenticating
proxy puts in front of it.  It defaults to ``false`` and must be a YAML boolean.

When enabled, every request must carry exactly one valid ``X-Remote-User``
header from the proxy, like ``aaronf@EXAMPLE.COM``, or it gets HTTP 401, and
Apsis records the user on run actions like ``skipped by aaronf``.  Apsis also
refuses cross origin requests and the debug endpoint with HTTP 403, so the
proxy has to pass on the browser's ``Host`` header.

Enable it only when the proxy is the only thing that can reach Apsis, for
example on a unix socket with `\--unix` that only the proxy's group can open,
since anyone else who can connect can claim to be any user.  A localhost port
isn't enough, since any user on the host can connect to it.


Rerun
-----

``rerun.job_default`` is the ``rerun`` value of a job that doesn't set one, and
must be ``always``, ``not-succeeded``, or ``never``.  It defaults to
``not-succeeded``.  See :doc:`jobs` for what each value means.

The downstream tree of a run lists the job instances, a job and its args, that
depend on it.  When every dependency of a dependent job that could match the
upstream instance, including any with a templated job ID, passes at least one of
the upstream job's args straight through, which means leaving that param out of
the condition's ``args``, Apsis finds that job's runs by those args, whenever
they were scheduled.  Setting a ``date`` param to ``{{ date }}`` in ``args``
doesn't count.  Otherwise, such as when one of those dependencies passes no arg
that way, when too many runs have those args, or when the database hasn't been
migrated, it only looks at that job's runs in a time window.
Either way, it lists an instance's runs from the start of the window onward if it
has any that late, and any older one still in flight.
The window is the
schedule times from ``rerun.downstream.window_before`` before to
``rerun.downstream.window_after`` after that of the run asked about.  Both are
durations, which default to three days and seven days.

``rerun.downstream.max_runs`` is the most instances the tree lists below the run,
and defaults to 500.  A larger tree is cut short and says so.


Rerun with changes
~~~~~~~~~~~~~~~~~~

A user listed in ``rerun.changes.users`` can rerun a run on a different env, such
as another released build of the code it runs.  This is off by default.

.. code:: yaml

    rerun:
      changes:
        users: [alice]
        env:
          path: /opt/envs/{env}/bin/run
          pattern: '[0-9]{8}'

``rerun.changes.env.path`` is the first word of the commands whose env can be
changed, with ``{env}`` exactly once where the env name goes.  It has to match
that whole word, and the env name has to be a printable single part of the path.
``rerun.changes.env.pattern`` is a regular expression that a new env name must
match in full.  Give both or neither.
Apsis doesn't check that the new command exists before running it.

``rerun.changes.users`` is a list of user names as ``apsis`` logs them, lowercase
and without a realm.  Changes need :ref:`proxy auth <proxy-auth>`, since without
it Apsis doesn't know who is asking.

.. warning::

    An allowed user can run any job whose command matches the path on any env
    name that matches the pattern, including an old or unreviewed one, with the
    job's user and permissions.  Allow only people who may do that for every such
    job, and keep the pattern as tight as the env names allow.

The new run runs its job's current command, not that of the run being rerun, with
the first word replaced by the path to the new env.  It keeps the change through
a jobs reload and a restart, and so do its automatic retries.  A plain rerun of
it goes back to the job's command.

If the job's command no longer starts with the word that was replaced, an env
change isn't applied.  A new run, such as a retry, then ends in error, and a
waiting or scheduled run keeps the command it had.

With ``rerun.changes.command: true``, the listed users can also rerun a run with
its command edited.  It is off unless the value is ``true``.

.. code:: yaml

    rerun:
      changes:
        users: [alice]
        command: true

.. warning::

    This lets the listed users run any command as the job's user, on the job's
    agent.  Neither the job nor ``rerun.changes.env`` limits what the command
    may be.  List only people who may do that for every job that has a command
    list, shell command jobs included.  A changed run that succeeds counts as a
    success of its job instance, so runs that depend on it go ahead and its
    actions fire.

The command is edited as one string and split into words the way a shell splits
them, and Apsis adds no shell to run them, so ``$HOME``, ``;``, ``|``, and ``>``
are plain text unless the command runs a shell itself.  A shell command job's
command does, since it is ``/usr/bin/bash -c`` and the script, so bash still
reads them in the script.  Templates such as ``{{ date }}`` aren't expanded in an
edited command.

The edited command replaces the job's whole command list, and nothing else about
the run.  The change is kept and dropped as an env change is, except that it
holds even if the job's command changes.  An env change sent with it applies to
the first word of the edited command.


Schedule
--------

`schedule.since` specifies since when to schedule runs *on startup*.  This can
cause Apsis to skip over runs that would have been scheduled in the past, were
Apsis running at the time.

- `null`: schedule runs since the last time Apsis was run with the database
  file.  If the database file is used for the first time, schedule runs starting now.

- `now`: schedule runs starting now.

- A time with time zone, e.g. `2023-04-27T16:00:00Z`.

`schedule.max_age` sets a limit on how long Apsis can schedule a run after its
nominal schedule time.  Apsis fails if it ever tries to schedule a run older
than this.  This prevents very old runs from running spuriously.

`schedule.horizon` specifies how far forward in time, in seconds, to schedule new
runs.


Waiting
-------

`waiting.max_time` limits the time, in seconds, a single run can be in the
waiting state.  After this time, Apsis transitions the run to the error state.


Types
-----

A program may specify a program, schedule, or action type by full Python name.  This allows
you to use a custom program type to extend Apsis, as long as the class is importable by
Apsis.  You may also configure shorter aliases for types:

.. code:: yaml

    program_types:
      foo_shell: foo.apsis.extension.programs.Shell
      foo_cmd: foo.apsis.extension.programs.Command

Likewise for schedules and actions:

.. code:: yaml

    schedule_types:
      foo_schedule: foo.apsis.extension.schedule.MySchedule

    action_types:
      foo_action: foo.apsis.extension.action.MyCustomAction


Host groups
-----------

A host groups enables a job to run a program on one of a group of hosts, rather
than on a fixed host.  You can specify a host group name in place of a host
name.  Host groups are configured globally.

The group type, `round-robin` or `random`, controls how hosts are chosen from
the group.

A single host name is effectively a host alias.

.. code:: yaml

    host_groups:
      my_group:
        type: round-robin
        hosts:
        - host1.example.com
        - host2.example.com
        - host3.example.com

      my_alias: host4.example.com


Python
------

Apsis allocates large numbers of Python objects, but does not heavily use Python
data structures.  Python's garbage collection (GC) will occasionally run for a
substantial time, which blocks Apsis and can lead to timeouts.  To enable
(default) or disable GC, or adjust its thresholds:

.. code:: yaml

    python:
      gc:
        enabled: false
        threshold: [100000, 100, 100]

The thresholds apply only if GC is enabled.  See documentation for
`gc.set_threshold()
<https://docs.python.org/3/library/gc.html#gc.set_threshold>`_ for an
explanation of these values.


Procstar
--------

The `procstar` section configures how Procstar-based programs are run.


Procstar agent server
~~~~~~~~~~~~~~~~~~~~~

Apsis can run a server that accepts connections from Procstar agents.  When
Apsis starts a run with a Procstar program, it chooses a connected Procstar
agent and dispatches the program to there for execution.

.. code:: yaml

    procstar:
      agent:
        enable: true

This enables the Procstar agent server on the default port and all network
interfaces.


.. code:: yaml

    procstar:
      agent:
        server:
          port: 50000
          host: "*"
          access_token: "topsecretaccesstoken"
          tls:
            cert_path: "/opt/cert/host.crt"
            key_path: "/opt/cert/host.key"
          reconnect_timeout: "1 hour"

This configures the server.

- `port` is the port to which to connect.  If not configured, Apsis uses the
  value of the `PROCSTAR_AGENT_PORT` environment variable, or 59789 if unset.

- `host` is the local hostname or IP number corresponding to the interface on
  which to serve.  If the hostname is `*`, runs on all interfaces.  If not
  configured, Apsis uses the value of the `PROCSTAR_AGENT_HOSTNAME` environment
  variable, or `*`.

- `access_token` is a secret string that agents must provide to connect to the
  server.  If not configured, Apsis uses the value of the `PROCSTAR_AGENT_TOKEN`
  environment variable.  The default is the empty string.

- `tls.cert_path` and `tls.key_path` are paths to TLS cert and corresponding key
  files.  If not configured, Apsis uses the `PROCSTAR_AGENT_CERT` and
  `PROCSTAR_AGENT_KEY` environment variables.  By default, uses a cert from the
  system cert bundle.


.. code:: yaml

    procstar:
      agent:
        connection:
          start_timeout: "1 min"
          reconnect_timeout: "1 hour"

This configures how Apsis handles Procstar groups.  When a Procstar instance
connects, it provides a group ID to which it belongs.  Each Procstar program
likewise carries a group ID in which it should run.  The default group ID for
both is named "default".  There is no registry of allowed group IDs: Apsis
accepts any group ID from a procstar instance, and if a program specifies a
group ID that Apsis hasn't seen, it optimistically assumes a Procstar instance
with this group ID will later connect.

If a Procstar run starts but no Procstar instance is connected in the specified
group, the run remains in the _starting_ state.  The `start_timeout`
configuration determines how long a Procstar run remains _starting_, before
Apsis transitions it to _error_.  The default is 0.

The `reconnect_timeout` duration determines how long Apsis waits for a Procstar
agent to reconnect.  This applies when Apsis restarts and attempts to reconnect
_running_ runs, or if a Procstar agent unexpectedly disconnects (due to a
network error or similar).  If the timeout expires, Apsis transitions any runs
on this agent to _error_ and forgets the agent.


.. code:: yaml

    procstar:
      agent:
        sudo:
          argv: ["/usr/bin/sudo", "--preserve-env", "--home"]

This configures how Procstar invokes `sudo` in agents, to run programs as
another user.  Apsis always adds `--user USERNAME` and `--non-interactive` to
the argv list.


.. code:: yaml

    procstar:
      agent:
        resource_defaults:
          mem_max_gb: 8.0

This sets the default memory limit in gigabytes for Procstar programs when no
explicit memory limit is specified in the program's ``resources`` parameter.
The limit is enforced using systemd slice properties. If not specified, no
default memory limit is applied.  See :doc:`programs` for the metadata Apsis
records about the limit.


.. code:: yaml

    procstar:
      agent:
        run:
          update_interval: "1 min"
          output_interval: "15 sec"

This configures how often Apsis requests process (including metadata) and output
updates for a run from the agent running it.  If null or omitted, Apsis does not
retrieve process metadata and output while the run is running, only once it
terminates.


Procstar ECS
~~~~~~~~~~~~

The ``procstar.agent.ecs`` section configures how Apsis runs programs on AWS ECS
(Elastic Container Service). See :ref:`programs` for details on ECS program
types.

.. code:: yaml

    procstar:
      agent:
        ecs:
          cluster_name: my-ecs-cluster
          default_task_definition: procstar-agent-prod
          container_name: procstar-agent
          region: us-east-1
          aws_account_id: "123456789012"
          ebs_volume_role: my-ebs-volume-role
          log_group: /ecs/procstar-agent
          log_stream_prefix: procstar
          default_mem_gb: 2
          default_vcpu: 1
          default_disk_gb: 20
          max_mem_gb: 16
          max_vcpu: 4
          retain_ebs: false

Configuration options (all required):

- ``cluster_name``: The name of the ECS cluster where tasks will be launched.

- ``default_task_definition``: The default ECS task definition to use when
  a job does not specify one. Jobs can override this with the ``task_definition``
  parameter.

- ``container_name``: The name of the container running the Procstar agent
  within the ECS task definition. This must match the container name defined
  in your task definition.

- ``region``: AWS region for ECS operations.

- ``aws_account_id``: AWS account ID. Apsis uses this to construct IAM role
  ARNs for EBS volume management and task roles.

- ``ebs_volume_role``: IAM role name for EBS volume management.

- ``log_group``: CloudWatch Logs group name where ECS task logs are written.
  Used for constructing log stream URLs in run metadata.

- ``log_stream_prefix``: Prefix for CloudWatch log stream names. The full log
  stream name is ``{log_stream_prefix}/{task_id}``.

- ``default_mem_gb``: Default memory allocation in GB for ECS tasks when not
  specified in the program.

- ``default_vcpu``: Default vCPU allocation for ECS tasks when not specified
  in the program (e.g., ``1.0`` for 1 vCPU).

- ``default_disk_gb``: Default ephemeral EBS storage size in GB for ECS
  tasks when not specified in the program.

Optional configuration:

- ``max_mem_gb``: Maximum memory in GB that the cluster can provide. If set,
  Apsis validates resource requests before launching ECS tasks and fails
  immediately if the requested memory exceeds this limit.

- ``max_vcpu``: Maximum vCPU that the cluster can provide. If set, Apsis
  validates resource requests before launching ECS tasks and fails immediately
  if the requested vCPU exceeds this limit.

- ``retain_ebs``: If ``true``, EBS volumes are retained after task termination
  instead of being deleted. Default is ``false``.

- ``availability_zones``: The availability zones in which the cluster has
  container instances, e.g. ``[us-east-1a, us-east-1b, us-east-1c]``. If set,
  Apsis fails a run immediately if its program requests an
  ``availability_zones`` entry outside this list. If not set, requested zones
  are only checked to be well-formed zone names.

AWS Prerequisites
^^^^^^^^^^^^^^^^^

To use Procstar ECS programs, you need:

1. **ECS Cluster**: An ECS cluster with EC2 capacity providers or Fargate.

2. **Task Definition**: An ECS task definition with:

   - A container running the Procstar agent image (the container name must match
     the ``container_name`` setting in the Apsis configuration)
   - The agent started with ``--wait`` and ``--wait-timeout`` flags
   - Network access to reach the Apsis Procstar server

3. **IAM Roles**:

   - Task execution role with permissions to pull container images
   - (Optional) Task role for AWS API access from within containers
   - (Optional) EBS volume role for attaching storage

4. **Network Configuration**:

   - The ECS tasks must be able to establish WebSocket connections to the Apsis
     server on the configured Procstar agent port

See :ref:`programs` for detailed task definition requirements and the
``--wait``/``--wait-timeout`` flag configuration.
