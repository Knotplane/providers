import assert from "node:assert/strict";
import test from "node:test";
import manifest from "../manifest.json" with { type: "json" };
import { validateResourceReconcileRequest } from "../src/resources.ts";
import { configureDockerHost, dockerRequest, type DockerTransport } from "../src/docker.ts";

test("manifest advertises the supported provider operations", () => {
  assert.deepEqual(manifest.capabilities, ["resource.provision", "resource.inspect", "resource.start", "resource.stop", "postgres.backup", "postgres.restore", "postgres.pitr"]);
  assert.equal(manifest.resources.find((resource) => resource.resource === "postgresql")?.operations.includes("pitr-restore"), true);
});

test("provider implementation validates a Docker resource request before host access", () => {
  const valid = validateResourceReconcileRequest({
    instanceId: "123e4567-e89b-42d3-a456-426614174000",
    projectId: "123e4567-e89b-42d3-a456-426614174001",
    environmentId: "123e4567-e89b-42d3-a456-426614174002",
    resourceId: "123e4567-e89b-42d3-a456-426614174003",
    revisionId: "123e4567-e89b-42d3-a456-426614174004",
    name: "postgres", type: "postgresql", desired: "running",
    credentials: { adminPassword: "a".repeat(16), applicationUser: "app_123456789abc", applicationPassword: "b".repeat(16), database: "db_123456789abc" },
  });
  assert.equal(valid.type, "postgresql");
});

test("host injection preserves the Docker error class and object", async () => {
  class HostDockerError extends Error {
    readonly status: number;
    constructor(message: string, status: number) { super(message); this.status = status; }
  }
  const expected = new HostDockerError("missing", 404);
  configureDockerHost({
    DockerApiError: HostDockerError,
    dockerRequest: async () => { throw expected; },
    decodeDockerStdoutStream: (value) => value,
    decodeDockerLogStream: (value) => value.toString("utf8"),
    assertStreamSucceeded: () => undefined,
  });
  const transport: DockerTransport = { request: async () => ({ status: 200, body: {} }) };
  await assert.rejects(() => dockerRequest(transport, "GET", "/missing"), (error: unknown) => error === expected && error instanceof HostDockerError && error.status === 404);
});
