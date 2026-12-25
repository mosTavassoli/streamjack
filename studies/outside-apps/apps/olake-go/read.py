"""Read rows in the current Iceberg snapshot; never scan orphaned Parquet files."""
import json
import re
import sys

from pyiceberg.table import StaticTable


location, = sys.argv[1:]
if not re.fullmatch(r"s3a?://warehouse/[A-Za-z0-9_./-]+\.metadata\.json", location):
    raise ValueError("unexpected Iceberg metadata location")

table = StaticTable.from_metadata(location, {
    "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    "s3.endpoint": "http://minio:9000",
    "s3.region": "us-east-1",
    "s3.access-key-id": "streamjack",
    "s3.secret-access-key": "synthetic-local-only",
    "s3.force-virtual-addressing": "false",
    "s3.connect-timeout": "5",
    "s3.request-timeout": "5",
})
for data in table.scan(selected_fields=("data",)).to_arrow()["data"].to_pylist():
    print(json.dumps(json.loads(data), separators=(",", ":")))
