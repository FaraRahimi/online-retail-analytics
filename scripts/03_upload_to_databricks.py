"""Land the Parquet extract in Databricks: schema, volume, upload.

Run from the repo root, after scripts/02_extract_from_mysql.py:
    python scripts/03_upload_to_databricks.py

What it does:
1. Creates the schema workspace.online_retail (the folder for this project's tables),
   if it does not exist yet.
2. Creates the managed volume workspace.online_retail.landing (the folder for files
   that are not tables yet), if it does not exist yet.
3. Uploads the newest extract from data/export/ into the volume, and checks that the
   size in Databricks equals the size on disk, byte for byte.

Safe to run again: existing schema and volume are kept, the file is overwritten.
Uses the "online-retail" profile in ~/.databrickscfg (see scripts/00_check_databricks.py).
"""

from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import VolumeType

CATALOG = "workspace"
SCHEMA = "online_retail"
VOLUME = "landing"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

w = WorkspaceClient(profile="online-retail")

# Check first, create only if missing. (Databricks answers "already exists" with a general
# BadRequest error, and catching that would also hide real problems.)
existing_schemas = {sc.name for sc in w.schemas.list(catalog_name=CATALOG)}
existing_volumes = (
    {v.name for v in w.volumes.list(catalog_name=CATALOG, schema_name=SCHEMA)}
    if SCHEMA in existing_schemas else set()
)

# 1. The schema, with a comment so anyone browsing the catalog knows what it is
if SCHEMA in existing_schemas:
    print(f"Schema {CATALOG}.{SCHEMA} already exists, kept")
else:
    w.schemas.create(
        name=SCHEMA,
        catalog_name=CATALOG,
        comment="Project A: online retail analytics (UCI Online Retail II), MySQL source to "
                "bronze, silver and gold Delta tables",
    )
    print(f"Created schema {CATALOG}.{SCHEMA}")

# 2. The volume; "managed" means Databricks decides where the files are stored
if VOLUME in existing_volumes:
    print(f"Volume {CATALOG}.{SCHEMA}.{VOLUME} already exists, kept")
else:
    w.volumes.create(
        catalog_name=CATALOG,
        schema_name=SCHEMA,
        name=VOLUME,
        volume_type=VolumeType.MANAGED,
        comment="Landing zone: raw extracts from the MySQL source, as received",
    )
    print(f"Created volume {CATALOG}.{SCHEMA}.{VOLUME}")

# 3. Upload the newest extract (file names carry the extract date, so the last is newest)
extracts = sorted(Path("data/export").glob("raw_order_lines_*.parquet"))
assert extracts, "no extract in data/export/: run scripts/02_extract_from_mysql.py first"
local_file = extracts[-1]
remote_file = f"{VOLUME_PATH}/{local_file.name}"

with local_file.open("rb") as f:
    w.files.upload(remote_file, f, overwrite=True)

# Check: the file in Databricks has exactly as many bytes as the file on disk
remote_size = w.files.get_metadata(remote_file).content_length
local_size = local_file.stat().st_size
assert remote_size == local_size, f"size differs: local {local_size}, Databricks {remote_size}"
print(f"Uploaded {local_file.name}: {remote_size:,} bytes, same as on disk")

# Show what the landing volume holds now
print(f"Files in {VOLUME_PATH}:")
for entry in w.files.list_directory_contents(VOLUME_PATH):
    print(f"  {entry.name}  {entry.file_size:,} bytes")
