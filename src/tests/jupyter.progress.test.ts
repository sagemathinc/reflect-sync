import { execFileSync, spawnSync } from "node:child_process";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { JUPYTER_SUPERVISOR } from "../jupyter-supervisor.js";
import {
  PROGRESS_PREFIX,
  fileProgress,
  progressLineSplitter,
} from "../jupyter-progress.js";

describe("Jupyter setup progress", () => {
  let root: string;
  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), "reflect-progress-"));
  });
  afterEach(async () => {
    await rm(root, { recursive: true, force: true });
  });

  it("separates progress lines from other remote output, across chunks", () => {
    const steps: string[] = [];
    let other = "";
    const stderr = progressLineSplitter(
      (step, message) => steps.push(`${step}: ${message}`),
      (text) => (other += text),
    );
    const line = `${PROGRESS_PREFIX}${JSON.stringify({ step: "torch", message: "Installing PyTorch" })}\n`;
    // a progress line split across chunks, between ordinary output
    stderr.push("Resolved 30 packages\n" + line.slice(0, 20));
    stderr.push(line.slice(20) + "Installed 30 packages");
    stderr.flush();
    expect(steps).toEqual(["torch: Installing PyTorch"]);
    expect(other).toBe("Resolved 30 packages\nInstalled 30 packages\n");
  });

  it("(control) without a reporter, progress lines stay in the output", () => {
    let other = "";
    const stderr = progressLineSplitter(undefined, (text) => (other += text));
    stderr.push(`${PROGRESS_PREFIX}{"step":"x","message":"y"}\n`);
    expect(other).toContain(PROGRESS_PREFIX);
  });

  it("holds no output without a reporter, and little with one", () => {
    const big = "x".repeat(8 * 1024 * 1024); // one unterminated 8 MiB line
    const seen: number[] = [];
    const plain = progressLineSplitter(undefined, (text) =>
      seen.push(text.length),
    );
    plain.push(big);
    expect(seen).toEqual([big.length]); // passed on at once, not held
    seen.length = 0;
    const steps: string[] = [];
    const reporting = progressLineSplitter(
      (step) => steps.push(step),
      (text) => seen.push(text.length),
    );
    reporting.push(big.slice(0, 100 * 1024));
    // an over-long line without a newline is passed on, not held
    expect(seen.reduce((a, b) => a + b, 0)).toBe(100 * 1024);
    reporting.push(
      `\n${PROGRESS_PREFIX}${JSON.stringify({ step: "uv", message: "m" })}\n`,
    );
    expect(steps).toEqual(["uv"]);
  });

  it.runIf(process.platform === "linux")(
    "never writes progress to a FIFO (it would block without a reader)",
    () => {
      const fifo = join(root, "fifo");
      execFileSync("mkfifo", [fifo]);
      expect(fileProgress(fifo)).toBeUndefined();
    },
  );

  it("appends one JSON line per step to a progress file", async () => {
    const path = join(root, "progress.jsonl");
    const report = fileProgress(path)!;
    report("connect", "Connecting to gpu");
    report("register", "Registering the kernel reflect-gpu");
    const events = (await readFile(path, "utf8"))
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line));
    expect(events.map((e) => e.step)).toEqual(["connect", "register"]);
    expect(typeof events[0].at).toBe("number");
    expect(fileProgress(undefined)).toBeUndefined();
  });

  // the real remote helper, with a uv that fails: the step it reached is
  // reported before the failure
  it.runIf(process.platform === "linux")(
    "the remote helper reports its steps on stderr",
    async () => {
      const helper = join(root, "supervisor.py");
      await writeFile(helper, JUPYTER_SUPERVISOR);
      const uv = join(root, "uv");
      await writeFile(uv, "#!/bin/sh\nexit 3\n");
      await chmod(uv, 0o755);
      const result = spawnSync("python3", [helper], {
        env: { ...process.env, HOME: root },
        input: JSON.stringify({
          operation: "prepare",
          environment: "gpu",
          uv,
          recipe: "pytorch-cu128",
        }),
        timeout: 10000,
        encoding: "utf8",
      });
      const steps: string[] = [];
      const stderr = progressLineSplitter(
        (step) => steps.push(step),
        () => undefined,
      );
      stderr.push(result.stderr);
      stderr.flush();
      expect(steps).toEqual(["venv"]);
      expect(result.stdout).toContain("error");
    },
  );
});
