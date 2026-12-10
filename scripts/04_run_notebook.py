"""Put a notebook from databricks/ into the workspace and run it on serverless compute.

Run from the repo root:
    python scripts/04_run_notebook.py 01_bronze

What it does:
1. Imports databricks/<name>.py into your workspace folder
   /Users/<you>/online-retail-analytics/<name> (overwrites the old copy).
   The repo file is the master copy; the workspace copy is what runs.
2. Runs it once as a one-time job on serverless compute and waits for it to finish.
3. Prints the run link (open it to see every cell with its output) and the summary the
   notebook hands back at the end.

If a check inside the notebook fails, the run fails and this script exits with an error.
Uses the "online-retail" profile in ~/.databrickscfg (see scripts/00_check_databricks.py).
"""

import base64
import sys
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import OperationFailed
from databricks.sdk.service.jobs import NotebookTask, SubmitTask
from databricks.sdk.service.workspace import ImportFormat, Language

if len(sys.argv) != 2:
    sys.exit("Usage: python scripts/04_run_notebook.py <notebook name, e.g. 01_bronze>")
name = sys.argv[1]
local = Path("databricks") / f"{name}.py"
if not local.exists():
    sys.exit(f"Not found: {local}")

w = WorkspaceClient(profile="online-retail")

# 1. Import the notebook into the workspace (SOURCE format: the .py file with cell markers)
folder = f"/Users/{w.current_user.me().user_name}/online-retail-analytics"
remote = f"{folder}/{name}"
w.workspace.mkdirs(folder)
w.workspace.import_(
    path=remote,
    content=base64.b64encode(local.read_bytes()).decode(),
    format=ImportFormat.SOURCE,
    language=Language.PYTHON,
    overwrite=True,
)
print(f"Imported {local} -> {remote}")

# 2. Run it once; no cluster is given, so the workspace's serverless compute runs it
print("Running (this usually takes 1 to 3 minutes)...")
waiter = w.jobs.submit(
    run_name=f"online-retail {name}",
    tasks=[SubmitTask(task_key=name.replace("-", "_"), notebook_task=NotebookTask(notebook_path=remote))],
)
print(f"Run page: {w.jobs.get_run(waiter.run_id).run_page_url}")
try:
    run = waiter.result()
except OperationFailed:
    # The run failed: show the notebook's own error message, not only "failed"
    run = w.jobs.get_run(waiter.run_id)
    output = w.jobs.get_run_output(run.tasks[0].run_id)
    sys.exit(f"Notebook failed: {output.error}")

# 3. Report the result and the notebook's own summary
state = run.state
print(f"Result: {state.result_state.value if state.result_state else state.life_cycle_state.value}")
output = w.jobs.get_run_output(run.tasks[0].run_id)
if output.notebook_output and output.notebook_output.result:
    print(f"Notebook summary: {output.notebook_output.result}")
if output.error:
    sys.exit(f"Notebook failed: {output.error}")
