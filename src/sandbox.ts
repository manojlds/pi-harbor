import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { promisify } from "node:util";
import type { ExecutionEnv } from "@earendil-works/pi-durable/env";
import { Connection, packagedDaemon, RemoteExecutionEnv } from "@earendil-works/pi-env";

const run = promisify(execFile);

/** A session's working folder and the machine its tools run on, reached from whichever server holds the session. */
export interface Sandbox {
	/** The environment, made on first use: until a tool needs it, nothing is started. */
	env(): Promise<ExecutionEnv>;
	/** Close this server's connection. The sandbox and its files stay for the next server. */
	close(): Promise<void>;
	/**
	 * Close the connection and stop the sandbox's machine, keeping its files: the next `env()`, from any server, starts
	 * it again. For a session that went idle, called while this server still holds it.
	 */
	rest(): Promise<void>;
}

export interface Sandboxes {
	/** This server's handle on a session's sandbox. Opening it starts nothing. */
	open(sessionId: string): Sandbox;
	/** Remove a session's sandbox and its files, for good. */
	destroy(sessionId: string): Promise<void>;
}

export interface DockerSandboxOptions {
	/** The image a session's container is made from. It needs a shell. Default `debian:stable-slim`. */
	readonly image?: string;
	/** The folder tools work in. Default `/workspace`. */
	readonly cwd?: string;
	/** Starts each container's name, before a hash of the session id. Default `ph-`. */
	readonly prefix?: string;
	/** The `docker` program. Default `docker`, which talks to the daemon `DOCKER_HOST` names. */
	readonly docker?: string;
	/** More arguments for `docker run`, such as limits or a network. */
	readonly runArgs?: readonly string[];
}

const DAEMON = "/usr/local/bin/pi-env";

/**
 * One Docker container per session, made at the session's first tool call and kept across turns, servers and
 * server deaths: the working folder lives in it, not on a server. `rest()` stops it while its session is idle and
 * `destroy()` removes it; nothing else does. Tools reach it through pi-env's daemon, started
 * with `docker exec`, so every server needs the same Docker daemon within reach. A command that was running when
 * its server died is gone, as on any crash; the files it wrote are there.
 */
export function dockerSandboxes(options: DockerSandboxOptions = {}): Sandboxes {
	const docker = options.docker ?? "docker";
	const image = options.image ?? "debian:stable-slim";
	const cwd = options.cwd ?? "/workspace";
	const nameOf = (sessionId: string) =>
		`${options.prefix ?? "ph-"}${createHash("sha256").update(sessionId).digest("hex").slice(0, 24)}`;

	/** Make sure the session's container exists, runs, and holds the daemon. Safe from several servers at once. */
	async function ensure(sessionId: string): Promise<string> {
		const name = nameOf(sessionId);
		const state = await run(docker, ["inspect", "-f", "{{.State.Running}}", name]).then(
			(result) => result.stdout.trim(),
			() => "absent",
		);
		if (state === "absent") {
			const made = await run(docker, [
				"run", "-d", "--name", name, "--label", `ph.session=${sessionId}`, "-w", cwd,
				...(options.runArgs ?? []), image, "sleep", "infinity",
			]).then(
				() => true,
				// Another server made it first.
				(error) => (String((error as { stderr?: string }).stderr).includes("is already in use") ? false : Promise.reject(error)),
			);
			if (!made) await run(docker, ["start", name]);
		} else if (state !== "true") {
			await run(docker, ["start", name]);
		}
		const has = await run(docker, ["exec", name, "test", "-x", DAEMON]).then(
			() => true,
			() => false,
		);
		if (!has) {
			const arch = (await run(docker, ["exec", name, "uname", "-m"])).stdout.trim();
			const daemon = packagedDaemon({ platform: "linux", arch: arch === "aarch64" || arch === "arm64" ? "arm64" : "x64" });
			await run(docker, ["cp", daemon, `${name}:${DAEMON}`]);
		}
		return name;
	}

	return {
		open(sessionId) {
			let ready: Promise<{ env: ExecutionEnv; connection: Connection }> | undefined;
			const close = async () => {
				const opened = ready;
				ready = undefined;
				await opened?.then(({ connection }) => connection.close()).catch(() => {});
			};
			return {
				env: async () => {
					ready ??= ensure(sessionId).then((name) => {
						const connection = new Connection({ command: [docker, "exec", "-i", name, DAEMON] });
						return { connection, env: new RemoteExecutionEnv({ connection, id: `ph:${sessionId}`, cwd }) };
					});
					// A failed start is that call's error, and the next call tries again.
					ready.catch(() => {
						ready = undefined;
					});
					return (await ready).env;
				},
				close,
				rest: async () => {
					await close();
					// Not there, or stopped already: nothing to stop.
					await run(docker, ["stop", "-t", "2", nameOf(sessionId)]).catch(() => {});
				},
			};
		},
		async destroy(sessionId) {
			await run(docker, ["rm", "-f", nameOf(sessionId)]).catch(() => {});
		},
	};
}
