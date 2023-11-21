import { fork, type ChildProcess } from "node:child_process";
import { fileURLToPath } from "node:url";

const WORKER_MAIN = fileURLToPath(new URL("./worker-main.ts", import.meta.url));
const SUPPORTS_SIGSTOP = process.platform !== "win32";

export interface WorkerExit {
  readonly code: number | null;
  readonly signal: string | null;
  /** False when the process died without the harness killing or stopping it. */
  readonly expected: boolean;
}

/** One forked worker process that can be killed, paused and started again. */
export class WorkerProcess {
  readonly name: string;
  readonly exits: WorkerExit[] = [];
  readonly #env: Record<string, string>;
  readonly #logs: string[] = [];
  #child: ChildProcess | undefined;
  #exited: Promise<void> = Promise.resolve();
  #expectExit = false;

  constructor(name: string, env: Record<string, string>) {
    this.name = name;
    this.#env = env;
  }

  get alive(): boolean {
    return this.#child !== undefined;
  }

  /** The last lines the worker logged, for the report. */
  get logs(): readonly string[] {
    return this.#logs;
  }

  start(): void {
    if (this.#child) return;
    const child = fork(WORKER_MAIN, [], {
      env: { ...process.env, ...this.#env, WORKER_NAME: this.name },
      execArgv: [],
      stdio: ["ignore", "ignore", "pipe", "ipc"],
    });
    this.#expectExit = false;
    child.stderr?.setEncoding("utf8");
    child.stderr?.on("data", (chunk: string) => {
      for (const line of chunk.split("\n")) if (line.trim()) this.#log(line);
    });
    child.on("error", (error) => this.#log(`process error: ${error.message}`));
    this.#exited = new Promise((resolve) => {
      child.once("exit", (code, signal) => {
        this.exits.push({ code, signal, expected: this.#expectExit });
        if (this.#child === child) this.#child = undefined;
        resolve();
      });
    });
    this.#child = child;
  }

  /** kill -9. */
  async kill(): Promise<void> {
    const child = this.#child;
    if (!child) return;
    this.#expectExit = true;
    child.kill("SIGKILL");
    await this.#exited;
  }

  /** Stops the process for `ms`, then lets it carry on. */
  async pause(ms: number): Promise<boolean> {
    const child = this.#child;
    if (!child) return false;
    if (SUPPORTS_SIGSTOP) {
      child.kill("SIGSTOP");
      await sleep(ms);
      if (this.#child === child) child.kill("SIGCONT");
    } else {
      child.send({ type: "freeze", ms });
      await sleep(ms);
    }
    return true;
  }

  /** Asks the worker to shut down cleanly; kills it if it takes too long. */
  async stop(timeoutMs = 10_000): Promise<void> {
    const child = this.#child;
    if (!child) return;
    this.#expectExit = true;
    if (child.connected) child.send({ type: "stop" });
    const timedOut = await Promise.race([this.#exited.then(() => false), sleep(timeoutMs).then(() => true)]);
    if (timedOut) await this.kill();
  }

  #log(line: string): void {
    this.#logs.push(line);
    if (this.#logs.length > 40) this.#logs.shift();
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
