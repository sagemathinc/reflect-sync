// Progress of a long Jupyter setup (installing uv, Python, PyTorch, ...),
// for a caller that shows what is happening while it runs.
//
// The remote helper reports a step by writing one stderr line that starts
// with PROGRESS_PREFIX followed by JSON {"step", "message"}; the local side
// forwards those (and its own steps) to a reporter. With --progress-file, the
// reporter appends one JSON line per step to that file, which a caller can
// poll while the command runs.

import { appendFileSync, lstatSync } from "node:fs";

export const PROGRESS_PREFIX = "REFLECT-PROGRESS ";

// A progress line is short; anything longer without a newline is ordinary
// output, passed on as it arrives instead of being held.
const MAX_PENDING = 64 * 1024;

export interface JupyterProgressEvent {
  step: string;
  message: string;
  at: number;
}

export type JupyterProgress = (step: string, message: string) => void;

/** A reporter that appends JSON lines to `path`; undefined without a path. */
export function fileProgress(path?: string): JupyterProgress | undefined {
  if (!path) return undefined;
  // Only a regular file (or a new one): appending to a FIFO without a reader
  // would block the setup.
  try {
    if (!lstatSync(path).isFile()) return undefined;
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") return undefined;
  }
  return (step, message) => {
    const event: JupyterProgressEvent = { step, message, at: Date.now() };
    try {
      appendFileSync(path, JSON.stringify(event) + "\n", { mode: 0o600 });
    } catch {
      // progress is best effort; the setup itself must not fail on it
    }
  };
}

/** Split remote stderr into lines: progress lines go to `onProgress`, the
 * rest to `onOther` (the error tail). Returns the chunk handler and a flush
 * for the last partial line. */
export function progressLineSplitter(
  onProgress: JupyterProgress | undefined,
  onOther: (text: string) => void,
): { push: (chunk: string) => void; flush: () => void } {
  // without a reporter there is nothing to find: pass output straight on
  if (!onProgress) return { push: onOther, flush: () => undefined };
  let pending = "";
  const line = (text: string) => {
    if (onProgress && text.startsWith(PROGRESS_PREFIX)) {
      try {
        const event = JSON.parse(text.slice(PROGRESS_PREFIX.length));
        if (typeof event?.step === "string") {
          onProgress(event.step, `${event.message ?? ""}`);
          return;
        }
      } catch {
        // not ours after all: keep it with the other output
      }
    }
    onOther(text + "\n");
  };
  return {
    push(chunk) {
      pending += chunk;
      let index;
      while ((index = pending.indexOf("\n")) >= 0) {
        line(pending.slice(0, index));
        pending = pending.slice(index + 1);
      }
      if (pending.length > MAX_PENDING) {
        onOther(pending);
        pending = "";
      }
    },
    flush() {
      if (pending) line(pending);
      pending = "";
    },
  };
}
