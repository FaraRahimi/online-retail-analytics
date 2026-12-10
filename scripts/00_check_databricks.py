"""Check the connection to the Databricks workspace.

Run from the repo root:  python scripts/00_check_databricks.py

Needs a profile called "online-retail" in ~/.databrickscfg (outside this repo):

    [online-retail]
    host      = https://<your-workspace>.cloud.databricks.com
    auth_type = external-browser

The first run opens a browser window to log in. The login is then cached in
~/.config/databricks-sdk-py/, also outside this repo, so no password or token is ever
stored in the project.
"""

from databricks.sdk import WorkspaceClient

# Connect with the profile; the first time, this opens the browser to log in
w = WorkspaceClient(profile="online-retail")

# Who am I logged in as?
me = w.current_user.me()
print(f"Logged in as: {me.user_name}")

# Which catalogs can I see? (Free Edition has one called "workspace")
print("Catalogs:", [c.name for c in w.catalogs.list()])

# Which SQL warehouses exist? (the checks in later steps run SQL on one of them)
for wh in w.warehouses.list():
    print(f"SQL warehouse: {wh.name}, id {wh.id}, state {wh.state.value}")
