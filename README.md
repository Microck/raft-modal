# Modal plugin for Raft

The plugin runs on a Linux controller, alongside Raft 0.9.0 or later. Each
location uses one existing Modal CLI profile. Storing distinct profiles under
distinct Raft locations keeps handles usable after a change to the CLI's active
profile. Modal handles billing and spend limits for the selected workspace.

## Register a location

Keep this plugin checkout at a stable path. From its root, run:

```bash
uv venv --python 3.12
uv pip install --python .venv/bin/python -r requirements.txt
.venv/bin/modal profile list
raft plugin add modal -- "$PWD/.venv/bin/python" "$PWD/adapter.py" --profile YOUR_PROFILE
raft plugin info modal
raft doctor --location modal
```

The virtual environment pins the Raft Python package for the transfer helpers
used by the adapter. Run the registration commands with your normal Raft CLI.

Pass `--environment NAME` after `--profile YOUR_PROFILE` to select a Modal
environment. By default the plugin uses `main`. The first creation looks up or
creates an app named `raft-LOCATION` in that environment. Keep the profile tied
to the same workspace while you still need its handles. Modal reads credentials
from the named profile in its configuration file.

## Use a sandbox

```bash
box=$(raft new --location modal --disposable --ttl 300 --purpose 'Test a patch')
raft list --location modal
raft info "$box"
raft upload --recursive "$box" ./src /workspace/src
raft exec "$box" -- ls -la /workspace/src
raft download --recursive "$box" /workspace/src ./src-copy
raft destroy "$box"
```

Run a short job and collect its output before the sandbox is destroyed:

```bash
raft run --location modal --timeout 120 --push . \
  --pull /workspace/results ./results -- \
  sh -c 'mkdir -p /workspace/results && pwd > /workspace/results/cwd.txt'
```

`--push` copies tracked and unignored files. `--push-all` includes hidden and
ignored files. Inspect them for secrets before using `--push-all`. The plugin
attempts to collect `--pull` directories even after the command exits nonzero.

## Supported behavior

### Billing

- `raft capacity --location modal` shows the current workspace cycle's metered
  spend, credits applied, billed amount, and sandbox CPU and memory rates.
  Add `--json` for amounts as decimal strings in USD.
- The Raft app's metered spend covers completed UTC hours in the current month.
  Modal groups the report by app. This figure can lag and can include other
  sandboxes created under the same app.
- Before allocation, `raft run` attempts to print a compute estimate to stderr.
  It uses the requested CPU and memory for the full command timeout, or Modal's
  minimum reservation for omitted resources. This estimate excludes credits,
  egress, storage, and the cleanup margin. Actual usage can exceed the minimum
  reservation. If rate lookup fails, the job still runs.

### Sandbox operations

- `new` requires `--disposable`. Modal enforces `--ttl` in seconds, up to 86,400.
  For `run`, Raft's deadline includes setup and the command. The Modal sandbox
  lease also includes Raft's 120-second cleanup margin.
- `--cpu` and `--memory` set Modal requests and matching hard limits. Memory
  converts from GiB to MiB. The base image is Debian with Python 3.12 and
  `/workspace`. Own-disk sizing and snapshot sources are unavailable.
- `list` reports live sandboxes for the location. `info` includes the native
  sandbox ID and reports whether it has stopped. `note` updates the Raft note.
  `stop` and `destroy` both terminate a disposable sandbox and wait for Modal
  to confirm. Termination and expiry discard the filesystem.
- `exec` and `run` preserve literal arguments, stdout, stderr, and exit status.
  `run` forwards non-terminal stdin. `exec` closes stdin, as Raft does for Incus.
- File transfers accept absolute guest paths. Recursive transfers use Raft's
  archive rules and require a new destination. A failed download leaves the
  local destination intact.
- Persistent boxes, resume, extend, snapshots, `sync`, interactive shells,
  tunnels, and detached jobs are unavailable.

The adapter never switches profiles in response to account or quota errors. If
cleanup cannot confirm termination, use the handle from stderr to inspect the
sandbox or check the app in the Modal dashboard. Modal's lease still bounds its
lifetime. See [Raft's plugin contract](https://github.com/Microck/raft/blob/main/docs/guides/plugins.mdx),
[Modal Sandboxes](https://modal.com/docs/guide/sandboxes.md), and
[Modal budgets](https://modal.com/docs/guide/budgets.md).
