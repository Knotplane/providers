import { createCipheriv, createDecipheriv, createHash, randomBytes, timingSafeEqual } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { DockerApiError, decodeDockerStdoutStream, dockerRequest, type DockerTransport } from "./docker.ts";
import { assertStreamSucceeded } from "./docker.ts";

export type ManagedResourceType = "postgresql" | "mysql" | "mariadb" | "valkey";
export type ManagedResourceRequest = {
  instanceId: string;
  projectId: string;
  environmentId: string;
  resourceId: string;
  revisionId: string;
  name: string;
  type: ManagedResourceType;
  desired: "running" | "stopped";
  credentials: {
    adminPassword: string;
    applicationUser: string;
    applicationPassword: string;
    database: string;
  };
  /** Immutable at first start. Existing PostgreSQL resources are never altered. */
  pitrEnabled?: boolean;
  /** Explicit PostgreSQL-only connection pool, immutable after provisioning. */
  poolEnabled?: boolean;
};

export type ManagedResourceResult = { containerId: string | null; state: "running" | "stopped" };
export type PostgresBackupRequest = {
  resource: ManagedResourceRequest;
  containerId: string;
  backupId: string;
  sourceResourceId: string;
  checksum?: string;
};
export type PostgresBackupResult = { bytes: number; checksum: string };

const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const namePattern = /^[a-z][a-z0-9-]{0,62}$/;
const credentialPattern = /^[A-Za-z0-9_-]{16,128}$/;
const databasePattern = /^db_[a-z0-9]{12}$/;
const applicationUserPattern = /^app_[a-z0-9]{12}$/;
const labelPrefix = "io.knotplane.";
const managedLabel = `${labelPrefix}managed`;
const postgresBackupMagic = "KNOTPLANE_PG_BACKUP_V1";
const defaultBackupLimit = 64 * 1024 * 1024;
const pgbouncerImage = "edoburu/pgbouncer:v1.24.1-p1";

function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
}

function segment(value: string): string { return encodeURIComponent(value).replace(/%2F/g, "%2F"); }
function query(value: unknown): string { return encodeURIComponent(JSON.stringify(value)); }
function resourceContainerName(id: string): string { return `knotplane-resource-${id}`; }
function resourceDatabaseContainerName(id: string, pooled: boolean): string { return pooled ? `knotplane-resource-db-${id}` : resourceContainerName(id); }
function resourceVolumeName(id: string): string { return `knotplane-resource-${id}`; }
function environmentNetworkName(id: string): string { return `knotplane-env-${id}`; }
/** Docker DNS labels are limited to 63 chars. Keep the backing DB separate
 * from the public resource alias so pooled application traffic cannot bypass
 * PgBouncer through the database container's name. */
function resourceDatabaseAlias(id: string): string { return `kpdb-${id.replaceAll("-", "")}`; }
function resourcePublicAlias(id: string): string { return `knotplane-resource-${id}`; }

export function validateResourceReconcileRequest(value: unknown): ManagedResourceRequest {
  const input = record(value);
  if (!input) throw new Error("Request body must be a JSON object");
  for (const key of ["instanceId", "projectId", "environmentId", "resourceId", "revisionId"] as const) {
    if (typeof input[key] !== "string" || !uuidPattern.test(input[key])) throw new Error(`${key} must be a UUID`);
  }
  if (typeof input.name !== "string" || !namePattern.test(input.name)) throw new Error("name is invalid");
  if (input.type !== "postgresql" && input.type !== "mysql" && input.type !== "mariadb" && input.type !== "valkey") throw new Error("type is unsupported");
  if (input.desired !== "running" && input.desired !== "stopped") throw new Error("desired must be running or stopped");
  const credentials = record(input.credentials);
  if (!credentials || typeof credentials.adminPassword !== "string" || !credentialPattern.test(credentials.adminPassword)
    || typeof credentials.applicationPassword !== "string" || !credentialPattern.test(credentials.applicationPassword)
    || typeof credentials.applicationUser !== "string" || !applicationUserPattern.test(credentials.applicationUser)
    || typeof credentials.database !== "string" || !databasePattern.test(credentials.database)) throw new Error("credentials are invalid");
  if (input.pitrEnabled !== undefined && input.pitrEnabled !== true && input.pitrEnabled !== false) throw new Error("pitrEnabled is invalid");
  if (input.poolEnabled !== undefined && input.poolEnabled !== true && input.poolEnabled !== false) throw new Error("poolEnabled is invalid");
  if (input.poolEnabled === true && input.type !== "postgresql") throw new Error("PgBouncer is available only for PostgreSQL resources");
  return input as unknown as ManagedResourceRequest;
}

export function validatePostgresBackupRequest(value: unknown, operation: "backup" | "restore"): PostgresBackupRequest {
  const input = record(value);
  if (!input) throw new Error("Request body must be a JSON object");
  const resource = validateResourceReconcileRequest(input.resource);
  if (resource.type !== "postgresql" || resource.desired !== "running") throw new Error("A running PostgreSQL resource is required");
  if (typeof input.containerId !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/.test(input.containerId)) throw new Error("containerId is invalid");
  if (typeof input.backupId !== "string" || !uuidPattern.test(input.backupId)) throw new Error("backupId must be a UUID");
  if (typeof input.sourceResourceId !== "string" || !uuidPattern.test(input.sourceResourceId)) throw new Error("sourceResourceId must be a UUID");
  if (input.checksum !== undefined && (typeof input.checksum !== "string" || !/^[a-f0-9]{64}$/.test(input.checksum))) throw new Error("checksum is invalid");
  if (operation === "backup" && input.sourceResourceId !== resource.resourceId) throw new Error("The backup source resource does not match its container");
  if (operation === "restore" && input.sourceResourceId === resource.resourceId) throw new Error("A backup cannot restore over its source resource");
  if (operation === "restore" && !input.checksum) throw new Error("A restore checksum is required");
  return { resource, containerId: input.containerId, backupId: input.backupId, sourceResourceId: input.sourceResourceId, ...(typeof input.checksum === "string" ? { checksum: input.checksum } : {}) };
}

type DockerContainer = { Id: string; Labels?: Record<string, string> };
type Inspection = { Id: string; Config?: { Image?: string; Labels?: Record<string, string> }; State?: { Running?: boolean; Health?: { Status?: string } } };

export class ResourceReconciler {
  private readonly docker: DockerTransport;
  private readonly pending = new Map<string, Promise<ManagedResourceResult>>();
  private readonly backupDirectory: string;
  private readonly backupKeyPath: string;
  private readonly backupLimit: number;
  constructor(docker: DockerTransport, options: { backupDirectory?: string; dataDirectory?: string; backupLimit?: number } = {}) {
    this.docker = docker;
    this.backupDirectory = options.backupDirectory ?? process.env.KNOTPLANE_BACKUP_DIRECTORY ?? ".backups";
    this.backupKeyPath = path.join(options.dataDirectory ?? process.env.DATA_DIR ?? ".data", "postgres-backup.key");
    this.backupLimit = options.backupLimit ?? parseBackupLimit(process.env.KNOTPLANE_BACKUP_MAX_BYTES);
  }

  async backupPostgres(input: PostgresBackupRequest): Promise<PostgresBackupResult> {
    const request = validatePostgresBackupRequest(input, "backup");
    const id = await this.requireRunningPostgres(request.resource, request.containerId);
    const dump = await this.exec(id, ["pg_dump", "--format=custom", "--no-owner", "--no-acl", "--dbname", request.resource.credentials.database], request.resource.credentials);
    if (dump.length === 0 || dump.length > this.backupLimit) throw new Error("PostgreSQL backup exceeds the configured size limit");
    const context = backupContext(request.resource, request.backupId, request.sourceResourceId);
    const encrypted = await this.encrypt(dump, context);
    if (encrypted.length > this.backupLimit + 4096) throw new Error("PostgreSQL backup exceeds the configured size limit");
    await fs.mkdir(this.backupDirectory, { recursive: true, mode: 0o700 });
    await fs.chmod(this.backupDirectory, 0o700);
    const destination = backupPath(this.backupDirectory, request.backupId);
    const temporary = `${destination}.${randomBytes(8).toString("hex")}.tmp`;
    try {
      const handle = await fs.open(temporary, "wx", 0o600);
      try { await handle.writeFile(encrypted); await handle.sync(); } finally { await handle.close(); }
      await fs.link(temporary, destination);
      await fs.rm(temporary, { force: true });
    } catch (error) {
      await fs.rm(temporary, { force: true }).catch(() => undefined);
      if ((error as NodeJS.ErrnoException).code === "EEXIST") throw new Error("A PostgreSQL backup with this ID already exists");
      throw error;
    }
    return { bytes: encrypted.length, checksum: checksum(encrypted) };
  }

  async restorePostgres(input: PostgresBackupRequest): Promise<PostgresBackupResult> {
    const request = validatePostgresBackupRequest(input, "restore");
    const id = await this.requireRunningPostgres(request.resource, request.containerId);
    const encrypted = await this.readRestoreArchive(request.backupId, request.checksum!);
    const actual = checksum(encrypted);
    if (!timingSafeEqual(Buffer.from(actual, "hex"), Buffer.from(request.checksum!, "hex"))) throw new Error("PostgreSQL backup checksum does not match");
    const dump = await this.decrypt(encrypted, backupContext(request.resource, request.backupId, request.sourceResourceId));
    if (dump.length === 0 || dump.length > this.backupLimit) throw new Error("PostgreSQL backup is invalid");
    await this.assertEmptyApplicationDatabase(id, request.resource.credentials);
    const restoreName = `knotplane-restore-${request.backupId}-${randomBytes(8).toString("hex")}.dump`;
    const restorePath = `/tmp/${restoreName}`;
    try {
      await this.putArchive(id, restoreName, dump);
      await this.exec(id, ["pg_restore", "--no-owner", "--no-acl", "--single-transaction", "--exit-on-error", "--dbname", request.resource.credentials.database, restorePath], request.resource.credentials);
    } finally {
      await this.exec(id, ["rm", "-f", restorePath], request.resource.credentials).catch(() => undefined);
    }
    return { bytes: encrypted.length, checksum: actual };
  }

  reconcile(request: ManagedResourceRequest): Promise<ManagedResourceResult> {
    const existing = this.pending.get(request.resourceId);
    if (existing) return existing;
    const work = this.reconcileOne(request);
    this.pending.set(request.resourceId, work);
    void work.then(
      () => this.pending.delete(request.resourceId),
      () => this.pending.delete(request.resourceId),
    );
    return work;
  }

  private async reconcileOne(request: ManagedResourceRequest): Promise<ManagedResourceResult> {
    const existing = await this.findContainers(request);
    const pool = request.poolEnabled ? await this.findPoolContainers(request) : [];
    if (existing.length > 1) throw new Error("Multiple Knotplane containers exist for this resource");
    if (pool.length > 1) throw new Error("Multiple Knotplane PgBouncer containers exist for this resource");
    if (request.desired === "stopped") {
      if (pool[0]) {
        const poolInspection = await this.inspect(pool[0].Id, request, "pool");
        if (poolInspection.State?.Running) await this.stop(poolInspection.Id);
      }
      if (!existing[0]) return { containerId: null, state: "stopped" };
      const inspection = await this.inspect(existing[0].Id, request);
      if (inspection.State?.Running) await this.stop(inspection.Id);
      return { containerId: inspection.Id, state: "stopped" };
    }
    await this.ensureEnvironmentNetwork(request);
    await this.ensureVolume(request);
    let container = existing[0];
    if (!container) container = await this.createOrFind(request);
    const inspection = await this.inspect(container.Id, request);
    if (!inspection.State?.Running) await this.start(inspection.Id);
    await this.waitForHealthy(inspection.Id, request.type);
    if (request.type === "postgresql") await this.ensurePostgresApplicationRole(inspection.Id, request);
    if (request.poolEnabled) await this.ensurePool(request, pool[0]);
    return { containerId: inspection.Id, state: "running" };
  }

  private labels(request: ManagedResourceRequest, role: "database" | "pool" = "database"): Record<string, string> {
    return {
      [managedLabel]: "true", [`${labelPrefix}kind`]: "resource", [`${labelPrefix}resource-type`]: request.type,
      [`${labelPrefix}instance-id`]: request.instanceId, [`${labelPrefix}project-id`]: request.projectId,
      [`${labelPrefix}environment-id`]: request.environmentId, [`${labelPrefix}resource-id`]: request.resourceId,
      [`${labelPrefix}revision-id`]: request.revisionId,
      [`${labelPrefix}resource-role`]: role,
    };
  }

  private owned(labels: Record<string, string> | undefined, request: ManagedResourceRequest, role: "database" | "pool" = "database"): boolean {
    const expected = this.labels(request, role);
    return labels?.[managedLabel] === "true" && labels[`${labelPrefix}kind`] === "resource"
      && labels[`${labelPrefix}instance-id`] === expected[`${labelPrefix}instance-id`]
      && labels[`${labelPrefix}project-id`] === expected[`${labelPrefix}project-id`]
      && labels[`${labelPrefix}environment-id`] === expected[`${labelPrefix}environment-id`]
      && labels[`${labelPrefix}resource-id`] === expected[`${labelPrefix}resource-id`]
      && labels[`${labelPrefix}resource-type`] === expected[`${labelPrefix}resource-type`]
      && (role === "database"
        ? (labels[`${labelPrefix}resource-role`] === undefined || labels[`${labelPrefix}resource-role`] === "database")
        : labels[`${labelPrefix}resource-role`] === "pool");
  }

  private async findContainers(request: ManagedResourceRequest): Promise<DockerContainer[]> {
    const result = await dockerRequest(this.docker, "GET", `/containers/json?all=true&filters=${query({ label: [`${managedLabel}=true`, `${labelPrefix}resource-id=${request.resourceId}`, `${labelPrefix}instance-id=${request.instanceId}`] })}`);
    if (!Array.isArray(result)) throw new Error("Docker returned an invalid container list");
    return result.filter((item) => this.owned((item as DockerContainer).Labels, request)) as DockerContainer[];
  }

  private async findPoolContainers(request: ManagedResourceRequest): Promise<DockerContainer[]> {
    const result = await dockerRequest(this.docker, "GET", `/containers/json?all=true&filters=${query({ label: [`${managedLabel}=true`, `${labelPrefix}resource-id=${request.resourceId}`, `${labelPrefix}instance-id=${request.instanceId}`, `${labelPrefix}resource-role=pool`] })}`);
    if (!Array.isArray(result)) throw new Error("Docker returned an invalid container list");
    return result.filter((item) => this.owned((item as DockerContainer).Labels, request, "pool")) as DockerContainer[];
  }

  private async inspect(id: string, request: ManagedResourceRequest, role: "database" | "pool" = "database"): Promise<Inspection> {
    const result = await dockerRequest(this.docker, "GET", `/containers/${segment(id)}/json`) as Inspection;
    if (!this.owned(result.Config?.Labels, request, role)) throw new Error("Refusing to operate on a container whose Knotplane ownership labels do not match");
    return result;
  }

  private async ensureEnvironmentNetwork(request: ManagedResourceRequest): Promise<void> {
    const name = environmentNetworkName(request.environmentId);
    try {
      const network = await dockerRequest(this.docker, "GET", `/networks/${segment(name)}`) as { Labels?: Record<string, string> };
      if (network.Labels?.[managedLabel] !== "true" || network.Labels[`${labelPrefix}instance-id`] !== request.instanceId || network.Labels[`${labelPrefix}environment-id`] !== request.environmentId) throw new Error("A Docker network with this Knotplane environment name has conflicting ownership labels");
      return;
    } catch (error) {
      if (!(error instanceof DockerApiError) || error.status !== 404) throw error;
    }
    try {
      await dockerRequest(this.docker, "POST", "/networks/create", { Name: name, Driver: "bridge", Internal: false, Attachable: false, Labels: { [managedLabel]: "true", [`${labelPrefix}instance-id`]: request.instanceId, [`${labelPrefix}project-id`]: request.projectId, [`${labelPrefix}environment-id`]: request.environmentId } });
    } catch (error) {
      if (!(error instanceof DockerApiError) || error.status !== 409) throw error;
      const network = await dockerRequest(this.docker, "GET", `/networks/${segment(name)}`) as { Labels?: Record<string, string> };
      if (network.Labels?.[managedLabel] !== "true" || network.Labels[`${labelPrefix}instance-id`] !== request.instanceId || network.Labels[`${labelPrefix}environment-id`] !== request.environmentId) throw new Error("A Docker network with this Knotplane environment name has conflicting ownership labels");
    }
  }

  private async ensureVolume(request: ManagedResourceRequest): Promise<void> {
    const name = resourceVolumeName(request.resourceId);
    try {
      const volume = await dockerRequest(this.docker, "GET", `/volumes/${segment(name)}`) as { Labels?: Record<string, string> };
      if (!this.owned(volume.Labels, request)) throw new Error("A Docker volume with this Knotplane resource name has conflicting ownership labels");
      return;
    } catch (error) {
      if (!(error instanceof DockerApiError) || error.status !== 404) throw error;
    }
    try { await dockerRequest(this.docker, "POST", "/volumes/create", { Name: name, Labels: this.labels(request) }); }
    catch (error) {
      if (!(error instanceof DockerApiError) || error.status !== 409) throw error;
      const volume = await dockerRequest(this.docker, "GET", `/volumes/${segment(name)}`) as { Labels?: Record<string, string> };
      if (!this.owned(volume.Labels, request)) throw new Error("A Docker volume with this Knotplane resource name has conflicting ownership labels");
    }
  }

  private async createOrFind(request: ManagedResourceRequest): Promise<DockerContainer> {
    const name = resourceDatabaseContainerName(request.resourceId, request.poolEnabled === true);
    const network = environmentNetworkName(request.environmentId);
    const image = request.type === "postgresql" ? "postgres:16-alpine" : request.type === "mysql" ? "mysql:8.4" : request.type === "mariadb" ? "mariadb:11.4" : "valkey/valkey:8-alpine";
    const volumeTarget = request.type === "postgresql" ? "/var/lib/postgresql/data" : request.type === "mysql" || request.type === "mariadb" ? "/var/lib/mysql" : "/data";
    await this.ensureImage(image);
    // PGDATA is already initialized by the official entrypoint with the right
    // ownership. New resources opt into an immutable, resource-local WAL
    // archive without changing a running database's configuration.
    const archiveDirectory = "/var/lib/postgresql/data/knotplane-wal";
    const body = request.type === "postgresql" ? {
      Image: image, Labels: this.labels(request), Env: ["POSTGRES_USER=knotplane_admin", `POSTGRES_PASSWORD=${request.credentials.adminPassword}`, "POSTGRES_DB=postgres"],
      ...(request.pitrEnabled ? { Cmd: ["postgres", "-c", "wal_level=replica", "-c", "archive_mode=on", "-c", "archive_timeout=60", "-c", `archive_command=mkdir -p ${archiveDirectory} && test ! -f ${archiveDirectory}/%f && cp %p ${archiveDirectory}/%f`] } : {}),
      Healthcheck: { Test: ["CMD-SHELL", "pg_isready -U knotplane_admin -d postgres"], Interval: 5_000_000_000, Timeout: 3_000_000_000, Retries: 12 },
      HostConfig: { NetworkMode: network, Mounts: [{ Type: "volume", Source: resourceVolumeName(request.resourceId), Target: volumeTarget }] },
      NetworkingConfig: { EndpointsConfig: { [network]: { Aliases: [request.poolEnabled ? resourceDatabaseAlias(request.resourceId) : resourcePublicAlias(request.resourceId)] } } },
    } : request.type === "mysql" || request.type === "mariadb" ? {
      Image: image, Labels: this.labels(request),
      Env: [
        `MYSQL_ROOT_PASSWORD=${request.credentials.adminPassword}`,
        `MYSQL_DATABASE=${request.credentials.database}`,
        `MYSQL_USER=${request.credentials.applicationUser}`,
        `MYSQL_PASSWORD=${request.credentials.applicationPassword}`,
      ],
      Healthcheck: { Test: ["CMD-SHELL", "mysqladmin ping -h localhost -uroot -p\"$MYSQL_ROOT_PASSWORD\" --silent"], Interval: 5_000_000_000, Timeout: 3_000_000_000, Retries: 12 },
      HostConfig: { NetworkMode: network, Mounts: [{ Type: "volume", Source: resourceVolumeName(request.resourceId), Target: volumeTarget }] },
      NetworkingConfig: { EndpointsConfig: { [network]: { Aliases: [`knotplane-resource-${request.resourceId}`] } } },
    } : {
      Image: image, Labels: this.labels(request), Env: [`KNOTPLANE_VALKEY_PASSWORD=${request.credentials.applicationPassword}`],
      Cmd: ["sh", "-ec", "exec valkey-server --appendonly yes --requirepass \"$KNOTPLANE_VALKEY_PASSWORD\""],
      Healthcheck: { Test: ["CMD-SHELL", "valkey-cli -a \"$KNOTPLANE_VALKEY_PASSWORD\" ping | grep -qx PONG"], Interval: 5_000_000_000, Timeout: 3_000_000_000, Retries: 12 },
      HostConfig: { NetworkMode: network, Mounts: [{ Type: "volume", Source: resourceVolumeName(request.resourceId), Target: volumeTarget }] },
      NetworkingConfig: { EndpointsConfig: { [network]: { Aliases: [`knotplane-resource-${request.resourceId}`] } } },
    };
    try {
      const result = await dockerRequest(this.docker, "POST", `/containers/create?name=${encodeURIComponent(name)}`, body) as { Id?: unknown };
      if (typeof result.Id !== "string") throw new Error("Docker did not return a container ID");
      return { Id: result.Id, Labels: this.labels(request) };
    } catch (error) {
      if (!(error instanceof DockerApiError) || error.status !== 409) throw error;
      const found = await this.findContainers(request);
      if (found.length !== 1) throw new Error("Container name conflict is not owned by this resource");
      return found[0];
    }
  }

  private async ensureImage(image: string): Promise<void> {
    try {
      await dockerRequest(this.docker, "GET", `/images/${segment(image)}/json`);
      return;
    } catch (error) {
      if (!(error instanceof DockerApiError) || error.status !== 404) throw error;
    }
    const output = await dockerRequest(this.docker, "POST", `/images/create?fromImage=${encodeURIComponent(image)}`);
    assertStreamSucceeded(output);
  }

  private async ensurePool(request: ManagedResourceRequest, existing?: DockerContainer): Promise<void> {
    if (request.type !== "postgresql" || request.poolEnabled !== true)
      throw new Error("PgBouncer requires an opted-in PostgreSQL resource");
    let container = existing;
    if (!container) {
      await this.ensureImage(pgbouncerImage);
      const network = environmentNetworkName(request.environmentId);
      const databaseHost = resourceDatabaseAlias(request.resourceId);
      const databaseUrl = `postgresql://${encodeURIComponent(request.credentials.applicationUser)}:${encodeURIComponent(request.credentials.applicationPassword)}@${databaseHost}:5432/${request.credentials.database}`;
      try {
        const created = await dockerRequest(this.docker, "POST", `/containers/create?name=${encodeURIComponent(`${resourceContainerName(request.resourceId)}-pool`)}`, {
          Image: pgbouncerImage,
          Labels: this.labels(request, "pool"),
          // The image renders configuration itself.  These values stay in the
          // agent-to-Docker call and are never returned by the control API.
          Env: [
            `DATABASE_URL=${databaseUrl}`,
            // postgres:16 initializes passwords with SCRAM. The image defaults
            // to md5, which generates an unusable server credential even when
            // its healthcheck can reach the local PgBouncer listener.
            "AUTH_TYPE=scram-sha-256",
            "POOL_MODE=transaction",
            "DEFAULT_POOL_SIZE=20",
            "MAX_CLIENT_CONN=100",
          ],
          Healthcheck: { Test: ["CMD-SHELL", `pg_isready -h 127.0.0.1 -p 5432 -U ${request.credentials.applicationUser} -d ${request.credentials.database}`], Interval: 5_000_000_000, Timeout: 3_000_000_000, Retries: 12 },
          HostConfig: { NetworkMode: network },
          NetworkingConfig: { EndpointsConfig: { [network]: { Aliases: [resourcePublicAlias(request.resourceId)] } } },
        }) as { Id?: unknown };
        if (typeof created.Id !== "string") throw new Error("Docker did not return a PgBouncer container ID");
        container = { Id: created.Id, Labels: this.labels(request, "pool") };
      } catch (error) {
        if (!(error instanceof DockerApiError) || error.status !== 409) throw error;
        const found = await this.findPoolContainers(request);
        if (found.length !== 1) throw new Error("PgBouncer container name conflict is not owned by this resource");
        container = found[0];
      }
    }
    const inspection = await this.inspect(container.Id, request, "pool");
    if (!inspection.State?.Running) await this.start(inspection.Id);
    await this.waitForHealthy(inspection.Id, "postgresql");
  }

  private async start(id: string): Promise<void> {
    try { await dockerRequest(this.docker, "POST", `/containers/${segment(id)}/start`); }
    catch (error) { if (!(error instanceof DockerApiError) || error.status !== 304) throw error; }
  }

  private async stop(id: string): Promise<void> {
    try { await dockerRequest(this.docker, "POST", `/containers/${segment(id)}/stop?t=10`); }
    catch (error) { if (!(error instanceof DockerApiError) || error.status !== 304) throw error; }
  }

  private async waitForHealthy(id: string, type: ManagedResourceType): Promise<void> {
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const inspection = await dockerRequest(this.docker, "GET", `/containers/${segment(id)}/json`) as Inspection;
      if (!inspection.State?.Running) throw new Error(`${type} container stopped during startup`);
      const health = inspection.State.Health?.Status;
      if (health === "healthy" || health === undefined) return;
      if (health === "unhealthy") throw new Error(`${type} health check failed`);
      await new Promise<void>((resolve) => setTimeout(resolve, 500));
    }
    throw new Error(`${type} did not become healthy in time`);
  }

  private async ensurePostgresApplicationRole(id: string, request: ManagedResourceRequest): Promise<void> {
    const user = request.credentials.applicationUser;
    const password = request.credentials.applicationPassword;
    const database = request.credentials.database;
    const roleCommand = `DO \\$\\$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '${user}') THEN CREATE ROLE ${user} LOGIN PASSWORD '${password}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT; END IF; END \\$\\$;`;
    const databaseCommand = `if psql -tAc "SELECT 1 FROM pg_database WHERE datname = '${database}'" | grep -qx 1; then exit 0; fi; psql -v ON_ERROR_STOP=1 -c "CREATE DATABASE ${database} OWNER ${user}"`;
    const created = await this.docker.request("POST", `/containers/${segment(id)}/exec`, { AttachStdout: true, AttachStderr: true, Env: ["PGPASSWORD=" + request.credentials.adminPassword, "PGUSER=knotplane_admin", "PGDATABASE=postgres"], Cmd: ["sh", "-ec", `psql -v ON_ERROR_STOP=1 -U knotplane_admin -d postgres -c "${roleCommand}"; ${databaseCommand}`] });
    if (created.status >= 300) throw new Error("PostgreSQL application role initialization failed");
    const execId = record(created.body)?.Id;
    if (typeof execId !== "string") throw new Error("PostgreSQL application role initialization did not return an exec ID");
    const started = await this.docker.request("POST", `/exec/${segment(execId)}/start`, { Detach: false, Tty: false });
    if (started.status >= 300) throw new Error("PostgreSQL application role initialization failed");
    const result = await dockerRequest(this.docker, "GET", `/exec/${segment(execId)}/json`) as { ExitCode?: number };
    if (result.ExitCode !== 0) throw new Error("PostgreSQL application role initialization failed");
  }

  private async requireRunningPostgres(request: ManagedResourceRequest, containerId: string): Promise<string> {
    const inspection = await this.inspect(containerId, request);
    if (inspection.Id !== containerId || !inspection.State?.Running) throw new Error("The PostgreSQL container is not running");
    if (inspection.Config?.Image !== "postgres:16-alpine") throw new Error("The managed container is not a supported PostgreSQL resource");
    return inspection.Id;
  }

  private async exec(
    containerId: string,
    command: string[],
    credentials: ManagedResourceRequest["credentials"],
  ): Promise<Buffer> {
    const created = await this.docker.request("POST", `/containers/${segment(containerId)}/exec`, {
      AttachStdout: true,
      AttachStderr: true,
      Tty: false,
      User: "0",
      Env: [
        `PGUSER=${credentials.applicationUser}`,
        `PGPASSWORD=${credentials.applicationPassword}`,
        `PGDATABASE=${credentials.database}`,
      ],
      Cmd: command,
    });
    if (created.status >= 300) throw new Error("PostgreSQL backup command could not be started");
    const execId = record(created.body)?.Id;
    if (typeof execId !== "string") throw new Error("PostgreSQL backup command did not return an exec ID");
    if (!this.docker.requestBuffer) throw new Error("Docker transport does not support PostgreSQL backup streams");
    const started = await this.docker.requestBuffer(
      "POST",
      `/exec/${segment(execId)}/start`,
      { Detach: false, Tty: false },
      undefined,
      multiplexedWireLimit(this.backupLimit),
    );
    if (started.status >= 300) throw new Error("PostgreSQL backup command failed");
    const stdout = decodeDockerStdoutStream(started.body, true);
    if (stdout.length > this.backupLimit) throw new Error("PostgreSQL backup exceeds the configured size limit");
    const result = await dockerRequest(this.docker, "GET", `/exec/${segment(execId)}/json`) as { ExitCode?: unknown };
    if (result.ExitCode !== 0) throw new Error("PostgreSQL backup command failed");
    return stdout;
  }

  private async assertEmptyApplicationDatabase(
    containerId: string,
    credentials: ManagedResourceRequest["credentials"],
  ): Promise<void> {
    const output = await this.exec(containerId, [
      "psql", "-v", "ON_ERROR_STOP=1", "-At", "-c",
      "SELECT count(*) FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema')",
    ], credentials);
    if (output.toString("utf8").trim() !== "0") throw new Error("The restore target database is not empty");
  }

  private async putArchive(containerId: string, name: string, dump: Buffer): Promise<void> {
    if (!this.docker.requestBuffer) throw new Error("Docker transport does not support PostgreSQL restore archives");
    const result = await this.docker.requestBuffer(
      "PUT",
      `/containers/${segment(containerId)}/archive?path=%2Ftmp`,
      tarFile(name, dump),
      "application/x-tar",
      4096,
    );
    if (result.status < 200 || result.status >= 300) throw new Error("PostgreSQL restore archive could not be staged");
  }

  private async encryptionKey(create = false): Promise<Buffer> {
    await fs.mkdir(path.dirname(this.backupKeyPath), { recursive: true, mode: 0o700 });
    if (!create) return this.readExistingBackupKey();
    try { return await this.readExistingBackupKey(); }
    catch (error) { if (!(error instanceof Error) || error.message !== "PostgreSQL backup key is unavailable") throw error; }
    try {
      try {
        const backupFiles = await fs.readdir(this.backupDirectory);
        if (backupFiles.some((filename) => filename.endsWith(".kpgb"))) throw new Error("PostgreSQL backup key is missing while encrypted backups exist");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      }
      const key = randomBytes(32);
      const handle = await fs.open(this.backupKeyPath, "wx", 0o600);
      try { await handle.writeFile(key); await handle.sync(); } finally { await handle.close(); }
      return key;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      return this.readExistingBackupKey();
    }
  }

  private async readExistingBackupKey(): Promise<Buffer> {
    try {
      const details = await fs.stat(this.backupKeyPath);
      if (!details.isFile() || (details.mode & 0o077) !== 0) throw new Error("PostgreSQL backup key permissions are unsafe");
      const key = await fs.readFile(this.backupKeyPath);
      if (key.length !== 32) throw new Error("PostgreSQL backup key is invalid");
      return key;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") throw new Error("PostgreSQL backup key is unavailable");
      throw error;
    }
  }

  private async encrypt(value: Buffer, context: Buffer): Promise<Buffer> {
    const iv = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", await this.encryptionKey(true), iv);
    cipher.setAAD(context);
    const ciphertext = Buffer.concat([cipher.update(value), cipher.final()]);
    const header = Buffer.from(JSON.stringify({ magic: postgresBackupMagic, iv: iv.toString("base64"), tag: cipher.getAuthTag().toString("base64") }) + "\n", "utf8");
    return Buffer.concat([header, ciphertext]);
  }

  /**
   * A configured off-host mount is a recovery source only. It is copied back
   * atomically after checksum verification, never linked or exposed directly.
   */
  private async readRestoreArchive(backupId: string, expected: string): Promise<Buffer> {
    const local = backupPath(this.backupDirectory, backupId);
    try { return await readBounded(local, this.backupLimit + 4096); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
    const configured = process.env.KNOTPLANE_RECOVERY_OFFSITE_DIRECTORY;
    if (!configured || !path.isAbsolute(configured)) throw new Error("PostgreSQL backup is unavailable");
    const remote = await readBounded(backupPath(path.resolve(configured), backupId), this.backupLimit + 4096);
    if (checksum(remote) !== expected) throw new Error("PostgreSQL backup checksum does not match");
    await fs.mkdir(this.backupDirectory, { recursive: true, mode: 0o700 });
    await fs.chmod(this.backupDirectory, 0o700);
    const temporary = `${local}.${randomBytes(8).toString("hex")}.tmp`;
    try {
      const handle = await fs.open(temporary, "wx", 0o600);
      try { await handle.writeFile(remote); await handle.sync(); } finally { await handle.close(); }
      await fs.link(temporary, local);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
    } finally { await fs.rm(temporary, { force: true }).catch(() => undefined); }
    return remote;
  }

  private async decrypt(value: Buffer, context: Buffer): Promise<Buffer> {
    const newline = value.indexOf(0x0a);
    if (newline < 1 || newline > 512) throw new Error("PostgreSQL backup is invalid");
    let header: { magic?: unknown; iv?: unknown; tag?: unknown };
    try { header = JSON.parse(value.subarray(0, newline).toString("utf8")) as typeof header; }
    catch { throw new Error("PostgreSQL backup is invalid"); }
    if (header.magic !== postgresBackupMagic || typeof header.iv !== "string" || typeof header.tag !== "string") throw new Error("PostgreSQL backup is invalid");
    const key = await this.encryptionKey(false);
    try {
      const decipher = createDecipheriv("aes-256-gcm", key, Buffer.from(header.iv, "base64"));
      decipher.setAAD(context);
      decipher.setAuthTag(Buffer.from(header.tag, "base64"));
      return Buffer.concat([decipher.update(value.subarray(newline + 1)), decipher.final()]);
    } catch { throw new Error("PostgreSQL backup authentication failed"); }
  }
}

function parseBackupLimit(value: string | undefined): number {
  if (value === undefined || value === "") return defaultBackupLimit;
  const limit = Number(value);
  if (!Number.isSafeInteger(limit) || limit < 1024 * 1024 || limit > 512 * 1024 * 1024) throw new Error("KNOTPLANE_BACKUP_MAX_BYTES must be between 1 MiB and 512 MiB");
  return limit;
}

/** Docker's non-TTY framing adds eight bytes per practical 512-byte chunk. */
function multiplexedWireLimit(stdoutLimit: number): number {
  return stdoutLimit + Math.ceil(stdoutLimit / 512) * 8 + 64 * 1024;
}

function backupPath(directory: string, backupId: string): string { return path.join(directory, `${backupId}.kpgb`); }

function backupContext(resource: ManagedResourceRequest, backupId: string, sourceResourceId: string): Buffer {
  return Buffer.from(JSON.stringify({ version: 1, instanceId: resource.instanceId, projectId: resource.projectId, sourceResourceId, backupId }), "utf8");
}

function checksum(value: Buffer): string { return createHash("sha256").update(value).digest("hex"); }

async function readBounded(filename: string, maximum: number): Promise<Buffer> {
  const details = await fs.lstat(filename);
  if (!details.isFile() || (details.mode & 0o077) !== 0 || details.size < 1 || details.size > maximum) throw new Error("PostgreSQL backup is unavailable");
  return fs.readFile(filename);
}

function tarFile(name: string, body: Buffer): Buffer {
  if (!/^knotplane-restore-[0-9a-f-]{36}-[a-f0-9]{16}\.dump$/.test(name)) throw new Error("PostgreSQL restore archive name is invalid");
  const header = Buffer.alloc(512);
  header.write(name, 0, "ascii");
  header.write("0000600\0", 100, "ascii");
  header.write("0000000\0", 108, "ascii");
  header.write("0000000\0", 116, "ascii");
  header.write(body.length.toString(8).padStart(11, "0") + "\0", 124, "ascii");
  header.write("00000000000\0", 136, "ascii");
  header.fill(0x20, 148, 156);
  header.write("0", 156, "ascii");
  header.write("ustar\0", 257, "ascii");
  header.write("00", 263, "ascii");
  const sum = header.reduce((total, byte) => total + byte, 0);
  header.write(sum.toString(8).padStart(6, "0") + "\0 ", 148, "ascii");
  const padding = Buffer.alloc((512 - (body.length % 512)) % 512);
  return Buffer.concat([header, body, padding, Buffer.alloc(1024)]);
}
