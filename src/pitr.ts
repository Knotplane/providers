import { randomUUID } from "node:crypto";
import {
  decodeDockerStdoutStream,
  decodeDockerLogStream,
  DockerApiError,
  dockerRequest,
  type DockerTransport,
} from "./docker.ts";

type Input = Record<string, unknown>;
type Credentials = {
  adminPassword: string;
  applicationUser: string;
  applicationPassword: string;
  database: string;
};
type Resource = {
  instanceId: string;
  projectId: string;
  environmentId: string;
  resourceId: string;
  revisionId: string;
  name: string;
  type: "postgresql";
  desired: "running";
  pitrEnabled: boolean;
  credentials: Credentials;
  containerId: string;
};

const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const image = "postgres:16-alpine";
const labelPrefix = "io.knotplane.";
const maximumDumpBytes = 256 * 1024 * 1024;
const operationTimeoutMs = 8 * 60_000;
const archiveCatchUpTimeoutMs = 70_000;

function record(value: unknown): Input {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("PITR input is invalid");
  }
  return value as Input;
}

function requiredUuid(value: unknown, field: string): string {
  if (typeof value !== "string" || !uuid.test(value)) {
    throw new Error(`${field} must be a UUID`);
  }
  return value;
}

function text(value: unknown, field: string, maximum = 160): string {
  if (typeof value !== "string" || value.length === 0 || value.length > maximum) {
    throw new Error(`${field} is invalid`);
  }
  return value;
}

function pathSegment(value: string): string {
  return encodeURIComponent(value).replace(/%2F/g, "%2F");
}

function volumeName(resourceId: string): string {
  return `knotplane-resource-${resourceId}`;
}

function pitrVolumeName(resourceId: string): string {
  return `knotplane-pitr-${resourceId}`;
}

function resource(input: unknown, field: string, requirePitr = true): Resource {
  const value = record(input);
  const identifiers = ["instanceId", "projectId", "environmentId", "resourceId", "revisionId"] as const;
  for (const key of identifiers) requiredUuid(value[key], `${field}.${key}`);
  if (value.type !== "postgresql" || value.desired !== "running" || (requirePitr && value.pitrEnabled !== true)) {
    throw new Error(`${field} must be an active PostgreSQL resource${requirePitr ? " with PITR enabled" : ""}`);
  }
  const credentials = record(value.credentials);
  const database = text(credentials.database, `${field}.credentials.database`, 64);
  const applicationUser = text(credentials.applicationUser, `${field}.credentials.applicationUser`, 64);
  const applicationPassword = text(credentials.applicationPassword, `${field}.credentials.applicationPassword`, 160);
  const adminPassword = text(credentials.adminPassword, `${field}.credentials.adminPassword`, 160);
  const containerId = text(value.containerId, `${field}.containerId`, 128);
  if (!/^[A-Za-z0-9_.-]+$/.test(containerId)) throw new Error(`${field}.containerId is invalid`);
  return {
    instanceId: value.instanceId as string,
    projectId: value.projectId as string,
    environmentId: value.environmentId as string,
    resourceId: value.resourceId as string,
    revisionId: value.revisionId as string,
    name: text(value.name, `${field}.name`, 64),
    type: "postgresql",
    desired: "running",
    pitrEnabled: value.pitrEnabled === true,
    credentials: { adminPassword, applicationUser, applicationPassword, database },
    containerId,
  };
}

function timestamp(value: unknown): string {
  if (typeof value !== "string" || value.length > 64) throw new Error("targetTime is invalid");
  const parsed = new Date(value);
  if (!Number.isFinite(parsed.getTime()) || parsed.toISOString() !== value) {
    throw new Error("targetTime must be an ISO-8601 UTC instant");
  }
  return value;
}

function postgresRecoveryTimestamp(value: string): string {
  return value.replace("T", " ").replace("Z", "+00");
}

function labels(source: Resource, kind: string, operationId: string): Record<string, string> {
  return {
    [`${labelPrefix}managed`]: "true",
    [`${labelPrefix}kind`]: "pitr",
    [`${labelPrefix}instance-id`]: source.instanceId,
    [`${labelPrefix}project-id`]: source.projectId,
    [`${labelPrefix}source-resource-id`]: source.resourceId,
    [`${labelPrefix}pitr-kind`]: kind,
    [`${labelPrefix}pitr-operation-id`]: operationId,
  };
}

async function ensureImage(docker: DockerTransport): Promise<void> {
  try {
    await dockerRequest(docker, "GET", `/images/${pathSegment(image)}/json`);
  } catch (error) {
    if (!(error instanceof DockerApiError) || error.status !== 404) throw error;
    await dockerRequest(docker, "POST", `/images/create?fromImage=${encodeURIComponent(image)}`);
  }
}

async function inspectOwnedSource(docker: DockerTransport, source: Resource): Promise<void> {
  const inspected = await dockerRequest(docker, "GET", `/containers/${pathSegment(source.containerId)}/json`) as {
    Id?: string;
    State?: { Running?: boolean };
    Config?: { Image?: string; Labels?: Record<string, string> };
  };
  if (inspected.Id !== source.containerId || !inspected.State?.Running || inspected.Config?.Image !== image) {
    throw new Error("PITR source container is unavailable");
  }
  const owned = inspected.Config.Labels;
  if (owned?.[`${labelPrefix}managed`] !== "true" ||
      owned[`${labelPrefix}instance-id`] !== source.instanceId ||
      owned[`${labelPrefix}resource-id`] !== source.resourceId ||
      owned[`${labelPrefix}resource-type`] !== "postgresql") {
    throw new Error("PITR source container ownership does not match");
  }
}

async function ensurePitrVolume(docker: DockerTransport, source: Resource): Promise<void> {
  const name = pitrVolumeName(source.resourceId);
  const expected = labels(source, "volume", source.resourceId);
  try {
    const volume = await dockerRequest(docker, "GET", `/volumes/${pathSegment(name)}`) as { Labels?: Record<string, string> };
    if (volume.Labels?.[`${labelPrefix}managed`] !== "true" ||
        volume.Labels[`${labelPrefix}instance-id`] !== source.instanceId ||
        volume.Labels[`${labelPrefix}source-resource-id`] !== source.resourceId ||
        volume.Labels[`${labelPrefix}kind`] !== "pitr") {
      throw new Error("PITR volume ownership does not match");
    }
    return;
  } catch (error) {
    if (error instanceof Error && /ownership/.test(error.message)) throw error;
    if (!(error instanceof DockerApiError) || error.status !== 404) throw error;
  }
  try {
    await dockerRequest(docker, "POST", "/volumes/create", { Name: name, Labels: expected });
  } catch (error) {
    if (!(error instanceof DockerApiError) || error.status !== 409) throw error;
    const volume = await dockerRequest(docker, "GET", `/volumes/${pathSegment(name)}`) as { Labels?: Record<string, string> };
    if (volume.Labels?.[`${labelPrefix}managed`] !== "true" || volume.Labels[`${labelPrefix}source-resource-id`] !== source.resourceId) {
      throw new Error("PITR volume ownership does not match");
    }
  }
}

async function helperDiagnostic(docker: DockerTransport, id: string): Promise<string> {
  if (!docker.requestBuffer) return "no Docker logs available";
  try {
    const response = await docker.requestBuffer(
      "GET",
      `/containers/${pathSegment(id)}/logs?stdout=true&stderr=true&tail=20`,
      undefined,
      undefined,
      8 * 1024,
    );
    if (response.status < 200 || response.status >= 300) return "Docker logs unavailable";
    const text = decodeDockerLogStream(response.body).replace(/[\r\n\t]+/g, " ").replace(/[^\x20-\x7e]/g, "?").slice(0, 480).trim();
    return text || "no helper output";
  } catch {
    return "Docker logs unavailable";
  }
}

async function waitForExit(docker: DockerTransport, id: string, timeoutMs = operationTimeoutMs): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const inspection = await dockerRequest(docker, "GET", `/containers/${pathSegment(id)}/json`) as { State?: { Running?: boolean; ExitCode?: number } };
    if (!inspection.State?.Running) {
      if (inspection.State?.ExitCode !== 0) throw new Error(`PITR helper failed (${await helperDiagnostic(docker, id)})`);
      return;
    }
    await new Promise<void>((resolve) => setTimeout(resolve, 250));
  }
  await docker.request("POST", `/containers/${pathSegment(id)}/kill`).catch(() => undefined);
  throw new Error("PITR helper timed out");
}

/** Docker creates named-volume roots as root. PostgreSQL 16 Alpine is 70:70. */
async function initializePitrVolume(docker: DockerTransport, source: Resource): Promise<void> {
  const operationId = randomUUID();
  await startOneShot(docker, `knotplane-pitr-init-${operationId}`, {
    Image: image,
    Labels: labels(source, "volume-init", operationId),
    User: "0:0",
    Cmd: ["sh", "-ec", "chown 70:70 /pitr"],
    HostConfig: {
      NetworkMode: "none",
      CapAdd: ["CHOWN"],
      CapDrop: ["ALL"],
      SecurityOpt: ["no-new-privileges:true"],
      RestartPolicy: { Name: "no" },
      PidsLimit: 16,
      Memory: 64 * 1024 * 1024,
      NanoCpus: 250_000_000,
      Mounts: [{ Type: "volume", Source: pitrVolumeName(source.resourceId), Target: "/pitr" }],
    },
  });
}

async function startOneShot(docker: DockerTransport, name: string, body: Record<string, unknown>): Promise<void> {
  const result = await dockerRequest(docker, "POST", `/containers/create?name=${encodeURIComponent(name)}`, body) as { Id?: unknown };
  if (typeof result.Id !== "string") throw new Error("Docker did not return a PITR helper");
  try {
    await dockerRequest(docker, "POST", `/containers/${pathSegment(result.Id)}/start`);
    await waitForExit(docker, result.Id);
  } finally {
    await docker.request("DELETE", `/containers/${pathSegment(result.Id)}?force=true&v=true`).catch(() => undefined);
  }
}

async function execBuffer(docker: DockerTransport, containerId: string, command: string[], env: string[], maximumBytes: number): Promise<Buffer> {
  const created = await dockerRequest(docker, "POST", `/containers/${pathSegment(containerId)}/exec`, {
    AttachStdout: true, AttachStderr: true, Tty: false, User: "0", Env: env, Cmd: command,
  }) as { Id?: unknown };
  if (typeof created.Id !== "string" || !docker.requestBuffer) throw new Error("PITR Docker exec is unavailable");
  const started = await docker.requestBuffer("POST", `/exec/${pathSegment(created.Id)}/start`, { Detach: false, Tty: false }, undefined, maximumBytes + 64 * 1024);
  if (started.status < 200 || started.status >= 300) throw new Error("PITR Docker exec failed");
  const output = decodeDockerStdoutStream(started.body, true);
  if (output.length > maximumBytes) throw new Error("PITR dump exceeds the configured size limit");
  const inspection = await dockerRequest(docker, "GET", `/exec/${pathSegment(created.Id)}/json`) as { ExitCode?: unknown };
  if (inspection.ExitCode !== 0) throw new Error("PITR PostgreSQL command failed");
  return output;
}

async function postgresText(docker: DockerTransport, source: Resource, query: string): Promise<string> {
  const output = await execBuffer(
    docker,
    source.containerId,
    ["psql", "-U", "knotplane_admin", "-d", "postgres", "-At", "-c", query],
    [`PGPASSWORD=${source.credentials.adminPassword}`],
    64 * 1024,
  );
  return output.toString("utf8").trim();
}

/** Rotate the segment containing preceding writes and wait until archive_command saved it. */
async function forceArchiveCatchUp(docker: DockerTransport, source: Resource): Promise<void> {
  const wal = await postgresText(docker, source, "SELECT pg_walfile_name(pg_current_wal_lsn())");
  if (!/^[0-9A-F]{24}$/.test(wal)) throw new Error("PITR WAL archive status is invalid");
  await postgresText(docker, source, "SELECT pg_switch_wal()");
  const deadline = Date.now() + archiveCatchUpTimeoutMs;
  while (Date.now() < deadline) {
    const archived = await postgresText(docker, source, "SELECT COALESCE(last_archived_wal, '') FROM pg_stat_archiver");
    if (archived === wal) return;
    await new Promise<void>((resolve) => setTimeout(resolve, 250));
  }
  throw new Error("PITR WAL archive did not catch up");
}

function tar(name: string, body: Buffer): Buffer {
  if (!/^pitr-[0-9a-f-]{36}\.dump$/.test(name)) throw new Error("PITR archive name is invalid");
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

async function stageTargetArchive(docker: DockerTransport, target: Resource, name: string, dump: Buffer): Promise<void> {
  if (!docker.requestBuffer) throw new Error("PITR archive staging is unavailable");
  const response = await docker.requestBuffer("PUT", `/containers/${pathSegment(target.containerId)}/archive?path=%2Ftmp`, tar(name, dump), "application/x-tar", dump.length + 4096);
  if (response.status < 200 || response.status >= 300) throw new Error("PITR archive staging failed");
}

async function assertTargetEmpty(docker: DockerTransport, target: Resource): Promise<void> {
  const result = await execBuffer(
    docker, target.containerId,
    ["psql", "-v", "ON_ERROR_STOP=1", "-At", "-c", "SELECT count(*) FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema')"],
    [`PGUSER=${target.credentials.applicationUser}`, `PGPASSWORD=${target.credentials.applicationPassword}`, `PGDATABASE=${target.credentials.database}`],
    64 * 1024,
  );
  if (result.toString("utf8").trim() !== "0") throw new Error("PITR target database is not empty");
}

function helperBase(source: Resource, kind: string, operationId: string): Record<string, unknown> {
  return {
    Image: image, Labels: labels(source, kind, operationId), User: "70:70", Env: [`PGPASSWORD=${source.credentials.adminPassword}`],
    HostConfig: {
      NetworkMode: `container:${source.containerId}`, ReadonlyRootfs: false, CapDrop: ["ALL"], SecurityOpt: ["no-new-privileges:true"],
      RestartPolicy: { Name: "no" }, PidsLimit: 64, Memory: 512 * 1024 * 1024, NanoCpus: 1_000_000_000,
      Mounts: [
        { Type: "volume", Source: pitrVolumeName(source.resourceId), Target: "/pitr" },
        { Type: "volume", Source: volumeName(source.resourceId), Target: "/source", ReadOnly: true },
      ],
    },
  };
}

async function createBaseline(docker: DockerTransport, input: Input): Promise<unknown> {
  const source = resource(input.source, "source");
  const baselineId = requiredUuid(input.baselineId, "baselineId");
  await ensureImage(docker);
  await inspectOwnedSource(docker, source);
  await ensurePitrVolume(docker, source);
  await initializePitrVolume(docker, source);
  await forceArchiveCatchUp(docker, source);
  const destination = `/pitr/baselines/${baselineId}`;
  const script = [
    "set -eu", "umask 077", "i=0; while [ \"$i\" -lt 40 ]; do test -n \"$(find /source/knotplane-wal -maxdepth 1 -type f -print -quit)\" && break; i=$((i + 1)); sleep 0.25; done; test -n \"$(find /source/knotplane-wal -maxdepth 1 -type f -print -quit)\"", `test ! -e '${destination}'`, `mkdir -p '${destination}'`,
    `pg_basebackup -h 127.0.0.1 -p 5432 -U knotplane_admin -D '${destination}' -Fp -Xs --checkpoint=fast --no-sync`,
    `printf '%s\\n' '${new Date().toISOString()}' > '${destination}/knotplane-created-at'`,
  ].join("; ");
  try {
    const helper = helperBase(source, "baseline", baselineId);
    await startOneShot(docker, `knotplane-pitr-base-${baselineId}`, {
      ...helper,
      Cmd: ["sh", "-ec", script],
    });
  } catch (error) {
    throw new Error(`PITR baseline creation failed: ${error instanceof Error ? error.message : "unknown error"}`);
  }
  return { baselineId, createdAt: Date.now(), status: "succeeded" };
}

async function waitForPromotion(docker: DockerTransport, containerId: string, source: Resource): Promise<void> {
  const deadline = Date.now() + operationTimeoutMs;
  while (Date.now() < deadline) {
    const inspection = await dockerRequest(docker, "GET", `/containers/${pathSegment(containerId)}/json`) as { State?: { Running?: boolean } };
    if (!inspection.State?.Running) throw new Error(`PITR replay helper exited (${await helperDiagnostic(docker, containerId)})`);
    try {
      const output = await execBuffer(docker, containerId, ["psql", "-h", "/var/run/postgresql", "-U", "knotplane_admin", "-d", "postgres", "-At", "-c", "SELECT pg_is_in_recovery()"], [`PGPASSWORD=${source.credentials.adminPassword}`], 64 * 1024);
      if (output.toString("utf8").trim() === "f") return;
    } catch {
      // PostgreSQL has not finished replay or has not opened its local socket.
    }
    await new Promise<void>((resolve) => setTimeout(resolve, 250));
  }
  throw new Error("PITR replay did not reach the requested recovery target");
}

async function restore(docker: DockerTransport, input: Input): Promise<unknown> {
  const source = resource(input.source, "source");
  const target = resource(input.target, "target", false);
  const baselineId = requiredUuid(input.baselineId, "baselineId");
  const restoreId = requiredUuid(input.restoreId, "restoreId");
  const targetTime = timestamp(input.targetTime);
  if (source.instanceId !== target.instanceId || source.projectId !== target.projectId || source.resourceId === target.resourceId || source.environmentId === target.environmentId) {
    throw new Error("PITR restore must use a fresh resource in a separate environment");
  }
  await ensureImage(docker);
  await inspectOwnedSource(docker, source);
  await inspectOwnedSource(docker, target);
  await ensurePitrVolume(docker, source);
  // The requested point can be newer than the baseline. Force the segment
  // containing those commits through archive_command before isolated replay.
  await forceArchiveCatchUp(docker, source);
  const recoveryDirectory = `/pitr/recovery/${restoreId}`;
  const baseDirectory = `/pitr/baselines/${baselineId}`;
  const recoveryTarget = postgresRecoveryTimestamp(targetTime);
  const script = [
    "set -eu", `test -f '${baseDirectory}/PG_VERSION'`, "test -d /source/knotplane-wal", `rm -rf '${recoveryDirectory}'`, `mkdir -p '${recoveryDirectory}'`,
    `cp -a '${baseDirectory}/.' '${recoveryDirectory}/'`, `chmod 700 '${recoveryDirectory}'`,
    `printf '%s\\n' \"restore_command = 'cp /source/knotplane-wal/%f %p'\" \"recovery_target_time = '${recoveryTarget}'\" \"recovery_target_action = 'promote'\" >> '${recoveryDirectory}/postgresql.auto.conf'`,
    `touch '${recoveryDirectory}/recovery.signal'`, `exec postgres -D '${recoveryDirectory}' -c listen_addresses='' -c unix_socket_directories=/var/run/postgresql -c archive_mode=off -c archive_command=''`,
  ].join("; ");
  const base = helperBase(source, "restore", restoreId);
  const result = await dockerRequest(docker, "POST", `/containers/create?name=${encodeURIComponent(`knotplane-pitr-recover-${restoreId}`)}`, {
    ...base,
    // Bypass postgres' image entrypoint: it would initialise default PGDATA
    // before PostgreSQL can open the recovered cluster passed with -D.
    Entrypoint: ["sh", "-ec"],
    HostConfig: { ...(base.HostConfig as Record<string, unknown>), NetworkMode: "none" },
    Cmd: [script],
  }) as { Id?: unknown };
  if (typeof result.Id !== "string") throw new Error("Docker did not return a PITR recovery helper");
  try {
    await dockerRequest(docker, "POST", `/containers/${pathSegment(result.Id)}/start`);
    await waitForPromotion(docker, result.Id, source);
    const dump = await execBuffer(docker, result.Id, ["pg_dump", "-h", "/var/run/postgresql", "--format=custom", "--no-owner", "--no-acl", "--dbname", source.credentials.database], [`PGUSER=${source.credentials.applicationUser}`, `PGPASSWORD=${source.credentials.applicationPassword}`, `PGDATABASE=${source.credentials.database}`], maximumDumpBytes);
    if (dump.length === 0) throw new Error("PITR recovered database is empty");
    await assertTargetEmpty(docker, target);
    const name = `pitr-${restoreId}.dump`;
    await stageTargetArchive(docker, target, name, dump);
    await execBuffer(docker, target.containerId, ["pg_restore", "--no-owner", "--no-acl", "--single-transaction", "--exit-on-error", "--dbname", target.credentials.database, `/tmp/${name}`], [`PGUSER=${target.credentials.applicationUser}`, `PGPASSWORD=${target.credentials.applicationPassword}`, `PGDATABASE=${target.credentials.database}`], 64 * 1024);
    await execBuffer(docker, target.containerId, ["rm", "-f", `/tmp/${name}`], [`PGUSER=${target.credentials.applicationUser}`, `PGPASSWORD=${target.credentials.applicationPassword}`, `PGDATABASE=${target.credentials.database}`], 64 * 1024).catch(() => undefined);
    return { restoreId, baselineId, targetTime, status: "succeeded", bytes: dump.length };
  } finally {
    await docker.request("POST", `/containers/${pathSegment(result.Id)}/kill`).catch(() => undefined);
    await docker.request("DELETE", `/containers/${pathSegment(result.Id)}?force=true&v=true`).catch(() => undefined);
  }
}

/** Restores from a physical PG16 base backup and resource-local WAL archive. */
export async function executePitr(docker: DockerTransport, action: string, input: Record<string, unknown>): Promise<unknown> {
  const body = record(input);
  if (action === "pitr-create-baseline") return createBaseline(docker, body);
  if (action === "pitr-restore") return restore(docker, body);
  throw new Error("PITR agent action is unsupported");
}
