# OLake setup before the first sync

These attempts did not start OLake with a configuration, and did not use any of its three configuration attempts.

| What ran | What happened |
|---|---|
| Build a DuckDB 2.0.1 reader with `INSTALL` during the image build | The build could not install `httpfs` from the DuckDB extension repository. |
| Build the reader by fetching the signed extensions at build time | The extension request from inside Docker got HTTP 403. We switched the checker to PyIceberg with PyArrow. |
| Start the local warehouse and create the bucket | The MinIO client failed with `Unable to save new mc config. mkdir /root/.mc: permission denied.` We set its config directory to `/tmp/mc`, keeping its privileges unchanged. |
