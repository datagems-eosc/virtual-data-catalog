## [Unreleased]

- Generate and upsert Ontop BasicLenses for onboarded datasets, and generate mappings against those lenses.
- Resolve `s3://` dataset content URLs to the mounted `/s3` filesystem when creating DuckDB views. Set `S3_MOUNT_PATH` to use a different mount root.
- Read PostgreSQL table FileObjects using their containing database connection, with credentials supplied through process environment variables.
