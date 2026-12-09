# conduit-connector-gcs

A [Conduit](https://github.com/ConduitIO/conduit) destination connector for Google Cloud Storage. It is a member of the
object-storage family (S3, GCS, Azure Blob) and shares its formats, partitioners, object naming and write loop through
[`conduit-objectstore`](https://github.com/ConduitIO/conduit-objectstore).

**Status: beta, emulator-tested.** CI runs against fake-gcs-server only. No real GCS account has run the suite yet
(design decision D3 in ConduitIO/conduit `docs/design-documents/20261203-gcs-azure-parquet-object-storage.md`).

The connector reference (parameters, delivery semantics, the checks at start, the typed Parquet layout and the known
limit) is in [`connector.yaml`](connector.yaml).

## Quick start

```yaml
version: 2.2
pipelines:
  - id: to-gcs
    status: running
    connectors:
      - id: src
        type: source
        plugin: builtin:generator
        settings:
          format.type: structured
          format.options.id: int
          format.options.name: string
      - id: dst
        type: destination
        plugin: standalone:gcs
        settings:
          bucket: my-bucket
          prefix: conduit/out
          format: json
          credentialsJSON: ${GCS_SERVICE_ACCOUNT_KEY}
          store.createPin: true          # first run only; the log prints the value for store.expectedPin
```

Create the bucket yourself, with versioning or soft delete enabled. The connector never creates it and refuses a bucket
it cannot show to be protected.

## Development

```sh
make test lint
```

The emulator tests need fake-gcs-server with the memory backend (see the Makefile).
