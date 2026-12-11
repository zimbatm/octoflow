# The units of one host, by hand: `hivemind` in the devshell, with .env.
# The data directory is .data/octoflow; the receiver is on :8190, the
# reader on :8191.

# Local S3 store; create-bucket.sh makes the bucket once it is up
s3-store: mkdir -p .data/s3 && RUSTFS_ACCESS_KEY=$AWS_ACCESS_KEY_ID RUSTFS_SECRET_KEY=$AWS_SECRET_ACCESS_KEY exec rustfs server --address 127.0.0.1:9000 .data/s3

ingest: mkdir -p .data/octoflow && exec cargo run --manifest-path rs/Cargo.toml -- ingest
serve: mkdir -p .data/octoflow && exec cargo run --manifest-path rs/Cargo.toml -- serve
archive: until ./scripts/create-bucket.sh; do sleep 1; done; exec cargo run --manifest-path rs/Cargo.toml -- archive
