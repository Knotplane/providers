# Knotplane Providers

This repository contains Docker-backed resource adapters for Knotplane. The
control plane owns authorization, desired state and metadata. The Agent passes
an authenticated Docker transport into these adapters. The package never opens
a Docker socket, stores control-plane credentials, or performs provider calls
without that host adapter.

The initial provider set manages PostgreSQL, MySQL, MariaDB and Valkey.
PostgreSQL has encrypted logical backup/restore and physical PITR helpers.
Imports and S3-compatible object storage remain control-plane features until
their external-provider contracts are independently packaged.
