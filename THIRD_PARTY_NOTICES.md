# Third-party notices

Knotplane Providers is maintained by the Knotplane contributors and published
at <https://github.com/Knotplane/providers>. Third-party components remain the
property of their respective copyright holders.

Knotplane Providers source is Apache-2.0. It uses Node.js type definitions
24.x and TypeScript 5.x for development. The exact npm versions, sources, and
license identifiers are in `package-lock.json`.

The provider adapters can create containers from PostgreSQL, MySQL, MariaDB,
and Valkey images. These images are fetched separately from their upstream
registries and are not bundled in this repository. Operators must comply with
the terms of the images they choose.
