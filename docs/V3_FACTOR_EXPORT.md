# Export registered V3 factor records

From persist/, use hub-factor-export with an existing private registry
directory containing factors.db. Stop any owner of that directory first.
The command obtains its existing owner lock, uses SQLite mode=ro and validates
registry application ID/version before selecting a record. No registry
creation, migration, factor registration, provider calls or quota use.
The owner lock file itself is created/updated by owner.Acquire; SQLite may
use its normal read-side file/locking machinery.

Required: -data, -symbol, -scope, -factor-source, -permit-export.
Optional -basis pins an exact version; otherwise selects newest registered
record for that dataset and explicit factor source as of now. -period
defaults to 1m (1d also supported by Hub). The selected record is not proof
of factor authority or coverage of any market bars.

Example (with real owner-supplied directory, scope and source):

    umask 077
    go run ./cmd/hub-factor-export -data "$FACTOR_REGISTRY_DIR" \
      -symbol AAPL.US -scope "$DATA_SCOPE" -factor-source "$FACTOR_SOURCE" \
      -permit-export > factor-record.json

Stdout is exactly one adjustment.Record JSON, no newline. Stderr prints
factor_sha256=<hex> for the exact exported bytes after a successful write.
Save the digest independently through a trusted channel and use it as the
consumer pin. Digest is not an authenticity signature. A failed command
may leave an empty or partial redirected file; check exit status. The
command cannot create a valid record from missing corporate-action data.
No live HTTP factor endpoint is added in this stage.
