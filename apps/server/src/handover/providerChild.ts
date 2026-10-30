// @effect-diagnostics nodeBuiltinImport:off - Provider stdio is handed between servers as native stream handles.
import * as NodeEvents from "node:events";
import type * as NodeChildProcess from "node:child_process";
import type * as NodeNet from "node:net";
import * as NodeStream from "node:stream";

export interface ProviderChildExit {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
}

/** The native streams of a provider process once its server let go of them. */
export interface DetachedProviderStreams {
  readonly stdin: NodeNet.Socket;
  readonly stdout: NodeNet.Socket;
  readonly stderr: NodeNet.Socket | undefined;
  /** The pipe whose EOF tells the process's wrapper that its server is gone. */
  readonly watch: NodeNet.Socket | undefined;
  /** Output read from the process but not yet delivered: an incomplete last line. */
  readonly pending: Buffer;
}

type Source =
  | { readonly kind: "spawned"; readonly child: NodeChildProcess.ChildProcess }
  | {
      readonly kind: "adopted";
      readonly streams: Omit<DetachedProviderStreams, "pending">;
    };

/**
 * A provider process as its adapter sees it. Output reaches the adapter one complete line at a
 * time, which is how every provider protocol is read anyway, so a server can stop at a line
 * boundary and hand the process to its successor.
 */
export class ProviderChild extends NodeEvents.EventEmitter {
  readonly pid: number | undefined;
  readonly stdin: NodeStream.Writable;
  readonly stdout = new NodeStream.PassThrough();
  readonly stderr: NodeStream.Readable | null;
  exitCode: number | null = null;
  signalCode: NodeJS.Signals | null = null;
  killed = false;
  private tail: Buffer = Buffer.alloc(0);
  private detached = false;
  // An adopted process stays its predecessor's until the takeover is confirmed: unread and unkillable.
  private provisional: boolean;
  private readonly source: Source;
  private readonly forward = (chunk: Buffer) => this.deliver(chunk);
  private readonly finish = () => {
    if (this.detached) return;
    if (this.tail.length > 0) this.stdout.write(this.tail);
    this.tail = Buffer.alloc(0);
    this.stdout.end();
  };

  private constructor(source: Source, pid: number | undefined, pending: Buffer) {
    super();
    this.source = source;
    this.pid = pid;
    this.provisional = source.kind === "adopted";
    this.pending = pending;
    const streams = source.kind === "spawned" ? source.child : source.streams;
    const stdin = streams.stdin;
    const stdout = streams.stdout;
    if (stdin === null || stdout === null) throw new Error("A provider process needs piped stdio.");
    this.stderr = streams.stderr ?? null;
    this.stdin = new NodeStream.Writable({
      write: (chunk, encoding, callback) => {
        if (this.detached) return callback();
        (stdin as NodeStream.Writable).write(chunk, encoding, callback);
      },
      final: (callback) => {
        if (!this.detached) stdin.end();
        callback();
      },
    });
    stdin.on("error", (error) => {
      if (!this.detached) this.stdin.destroy(error);
    });
    if (!this.provisional) this.activate();
    if (source.kind === "spawned") {
      const { child } = source;
      child.on("spawn", () => this.emit("spawn"));
      child.on("error", (error) => {
        if (!this.detached) this.emit("error", error);
      });
      child.on("exit", (code, signal) => {
        if (!this.detached) this.exited({ code, signal });
      });
    }
  }

  private pending: Buffer;
  private reading = false;

  /** Starts delivering output; an adopted process waits for this until its takeover is confirmed. */
  activate(): void {
    this.provisional = false;
    if (this.reading || this.detached) return;
    this.reading = true;
    const stdout =
      this.source.kind === "spawned" ? this.source.child.stdout : this.source.streams.stdout;
    stdout?.on("data", this.forward);
    stdout?.on("end", this.finish);
    // A stream paused by a predecessor's detach stays paused until resumed explicitly.
    stdout?.resume();
    // A detach stopped libuv underneath the stream, which never asks for those reads again itself.
    const handle = (
      stdout as unknown as { _handle?: { reading?: boolean; readStart?: () => number } }
    )?._handle;
    if (handle?.reading === false) {
      handle.reading = true;
      handle.readStart?.();
    }
    const pending = this.pending;
    this.pending = Buffer.alloc(0);
    if (pending.length > 0) this.deliver(pending);
  }

  /** True once this server let go of the process for a successor. */
  get handedOver(): boolean {
    return this.detached;
  }

  /** The OS child behind this process, while this server is its parent. */
  get spawned(): NodeChildProcess.ChildProcess | undefined {
    return this.source.kind === "spawned" ? this.source.child : undefined;
  }

  static fromSpawned(child: NodeChildProcess.ChildProcess): ProviderChild {
    return new ProviderChild({ kind: "spawned", child }, child.pid, Buffer.alloc(0));
  }

  /** The successor's view of a process its predecessor spawned; exits arrive through `exited`. */
  static adopt(pid: number, streams: DetachedProviderStreams): ProviderChild {
    const { pending, ...rest } = streams;
    const child = new ProviderChild({ kind: "adopted", streams: rest }, pid, pending);
    queueMicrotask(() => child.emit("spawn"));
    return child;
  }

  get watch(): NodeNet.Socket | undefined {
    if (this.source.kind === "adopted") return this.source.streams.watch;
    const watch = this.source.child.stdio[3];
    return watch instanceof NodeStream.Duplex ? (watch as NodeNet.Socket) : undefined;
  }

  kill(signal: NodeJS.Signals | number = "SIGTERM"): boolean {
    if (this.detached || this.provisional) return false;
    if (this.exitCode !== null || this.signalCode !== null) return false;
    if (this.source.kind === "spawned") {
      const sent = this.source.child.kill(signal);
      this.killed ||= sent;
      return sent;
    }
    if (this.pid === undefined) return false;
    try {
      process.kill(this.pid, signal);
      this.killed = true;
      return true;
    } catch {
      return false;
    }
  }

  /** Records an exit observed by the process's OS parent. */
  exited(exit: ProviderChildExit): void {
    if (this.exitCode !== null || this.signalCode !== null) return;
    this.exitCode = exit.code;
    this.signalCode = exit.signal;
    this.emit("exit", exit.code, exit.signal);
    this.emit("close", exit.code, exit.signal);
  }

  /**
   * Stops delivering output after the last complete line and lets go of the native streams.
   * Writes the adapter already made are flushed first; later ones are dropped.
   */
  async detach(): Promise<DetachedProviderStreams> {
    const streams = this.source.kind === "spawned" ? this.source.child : this.source.streams;
    const stdin = streams.stdin as NodeNet.Socket;
    const stdout = streams.stdout as NodeNet.Socket;
    stdout.off("data", this.forward);
    stdout.off("end", this.finish);
    stdout.pause();
    const buffered: Array<Buffer> = [this.pending, this.tail];
    this.pending = Buffer.alloc(0);
    for (let chunk = stdout.read() as Buffer | null; chunk !== null; chunk = stdout.read()) {
      buffered.push(chunk);
    }
    // Same tick as the drain: pausing alone lets libuv keep filling a buffer the successor never sees.
    const handle = (
      stdout as unknown as { _handle?: { reading?: boolean; readStop?: () => number } }
    )._handle;
    handle?.readStop?.();
    // Node only restarts reads it believes stopped, which a rollback onto this socket needs.
    if (handle !== undefined) handle.reading = false;
    this.detached = true;
    if (stdin.writableLength > 0) await new Promise((resolve) => stdin.once("drain", resolve));
    const pending = Buffer.concat(buffered);
    this.tail = Buffer.alloc(0);
    return {
      stdin,
      stdout,
      stderr: (streams.stderr ?? undefined) as NodeNet.Socket | undefined,
      watch: this.watch,
      pending,
    };
  }

  private deliver(chunk: Buffer): void {
    const end = chunk.lastIndexOf(0x0a);
    if (end < 0) {
      this.tail = Buffer.concat([this.tail, chunk]);
      return;
    }
    const complete =
      this.tail.length > 0
        ? Buffer.concat([this.tail, chunk.subarray(0, end + 1)])
        : chunk.subarray(0, end + 1);
    this.tail = Buffer.from(chunk.subarray(end + 1));
    if (this.stdout.write(complete)) return;
    const source =
      this.source.kind === "spawned" ? this.source.child.stdout : this.source.streams.stdout;
    source?.pause();
    this.stdout.once("drain", () => {
      if (!this.detached) source?.resume();
    });
  }
}
