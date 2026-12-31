"""Facts about the Iceberg tables as JSON: files, sizes, snapshots, columns."""
import json

from lake import open_catalog

out = {}
for name in ("accounts", "transfers"):
    table = open_catalog().load_table(f"changelog.{name}")
    files = table.inspect.data_files()
    out[name] = {
        "metadata": table.metadata_location,
        "data_files": files.num_rows,
        "bytes": sum(files["file_size_in_bytes"].to_pylist()),
        "rows": sum(files["record_count"].to_pylist()),
        "snapshots": len(table.metadata.snapshots),
        "newest_snapshot": table.current_snapshot().summary.operation.value,
        "newest_snapshot_has_position": "cdc.position" in table.current_snapshot().summary.additional_properties,
        "columns": {f.name: str(f.field_type) for f in table.schema().fields},
        "file_paths": files["file_path"].to_pylist(),
    }
print("INFO " + json.dumps(out))
