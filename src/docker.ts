/** The Agent owns Docker I/O and installs these shared helpers at startup. */
export type DockerResponse = { status: number; body: unknown };

export interface DockerTransport {
  request(method: string, path: string, body?: unknown): Promise<DockerResponse>;
  requestBuffer?(method: string, path: string, body?: unknown, contentType?: string, maximumBytes?: number): Promise<{ status: number; body: Buffer }>;
}

export class DockerApiError extends Error {
  readonly status: number;
  constructor(message: string, status: number) { super(message); this.name = "DockerApiError"; this.status = status; }
}

type Host = {
  dockerRequest(docker: DockerTransport, method: string, path: string, body?: unknown): Promise<unknown>;
  decodeDockerStdoutStream(buffer: Buffer, strict?: boolean): Buffer;
  decodeDockerLogStream(buffer: Buffer): string;
  assertStreamSucceeded(value: unknown): void;
};
let host: Host | undefined;

/** Called by the Agent integration. Consumers may supply a test host. */
export function configureDockerHost(next: Host): void { host = next; }
function active(): Host { if (!host) throw new Error("Provider Docker host is unavailable"); return host; }
export async function dockerRequest(docker: DockerTransport, method: string, path: string, body?: unknown): Promise<unknown> {
  try { return await active().dockerRequest(docker, method, path, body); }
  catch (error) {
    if (error && typeof error === "object" && "status" in error && typeof (error as { status: unknown }).status === "number")
      throw new DockerApiError(error instanceof Error ? error.message : "Docker API request failed", (error as { status: number }).status);
    throw error;
  }
}
export function decodeDockerStdoutStream(buffer: Buffer, strict = false): Buffer { return active().decodeDockerStdoutStream(buffer, strict); }
export function decodeDockerLogStream(buffer: Buffer): string { return active().decodeDockerLogStream(buffer); }
export function assertStreamSucceeded(value: unknown): void { active().assertStreamSucceeded(value); }
