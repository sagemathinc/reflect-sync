import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { JUPYTER_SUPERVISOR } from "../jupyter-supervisor.js";

// The real remote helper preparing an environment, with a uv, an nvidia-smi
// and an environment python that only record how they were called, and
// stub packages standing in for what the machine's Python has installed.
describe.runIf(process.platform === "linux")(
  "managed Jupyter environments",
  () => {
    let root: string;
    let helper: string;
    let log: string;
    let stubs: string;
    beforeEach(async () => {
      root = await mkdtemp(join(tmpdir(), "reflect-environments-"));
      helper = join(root, "supervisor.py");
      log = join(root, "calls.log");
      stubs = join(root, "site");
      await writeFile(helper, JUPYTER_SUPERVISOR);
      await mkdir(join(root, "bin"));
      // uv venv makes an environment whose python records its calls
      await writeFile(
        join(root, "bin/uv"),
        `#!/bin/sh
echo "uv $*" >>"$CALLS"
if [ "$1" = venv ]; then
  for dir; do :; done
  mkdir -p "$dir/bin"
  touch "$dir/pyvenv.cfg"
  printf '#!/bin/sh\\necho "python VIRTUAL_ENV=$VIRTUAL_ENV PATH=$PATH"  >>"$CALLS"\\n' >"$dir/bin/python"
  chmod +x "$dir/bin/python"
fi
`,
        { mode: 0o700 },
      );
      await writeFile(join(root, "bin/nvidia-smi"), "#!/bin/sh\n", {
        mode: 0o700,
      });
    });
    afterEach(async () => {
      await rm(root, { recursive: true, force: true });
    });

    async function base(packages: Record<string, string>) {
      for (const [name, source] of Object.entries(packages)) {
        await mkdir(join(stubs, name), { recursive: true });
        await writeFile(join(stubs, name, "__init__.py"), source);
      }
    }
    let stderr = "";
    function rpc(request: object) {
      const result = spawnSync("python3", [helper], {
        env: {
          ...process.env,
          HOME: root,
          CALLS: log,
          PATH: `${join(root, "bin")}:${process.env.PATH}`,
          PYTHONPATH: stubs,
        },
        input: JSON.stringify(request),
        timeout: 20000,
        encoding: "utf8",
      });
      stderr = result.stderr;
      return JSON.parse(result.stdout);
    }
    const progress = () =>
      stderr
        .split("\n")
        .filter((line) => line.startsWith("REFLECT-PROGRESS "))
        .map((line) => JSON.parse(line.slice("REFLECT-PROGRESS ".length)));
    async function calls(prefix: string) {
      return (await readFile(log, "utf8"))
        .split("\n")
        .filter((line) => line.startsWith(prefix));
    }
    const uv = () => join(root, "bin/uv");

    it("reuses the machine's Jupyter and PyTorch when they are the pinned versions", async () => {
      await base({
        ipykernel: '__version__ = "6.30.1"\n',
        ipywidgets: '__version__ = "8.1.7"\n',
        torch:
          '__version__ = "2.8.0+cu128"\nclass version:\n    cuda = "12.8"\n',
      });
      const result = rpc({
        operation: "prepare",
        environment: "gpu",
        uv: uv(),
        recipe: "pytorch-cu128",
      });
      expect(result.environment).toBe("gpu");
      const uvCalls = await calls("uv ");
      // one call: an environment that sees the machine's packages, with pip
      expect(uvCalls).toHaveLength(1);
      expect(uvCalls[0]).toMatch(/^uv venv --seed .* --system-site-packages /);
      const ready = JSON.parse(
        await readFile(join(result.python, "../../reflect-ready.json"), "utf8"),
      );
      expect(ready).toMatchObject({
        recipe: "pytorch-cu128",
        systemSitePackages: true,
        reused: { jupyter: true, torch: true },
      });
      expect(typeof ready.setupSeconds).toBe("number");
      expect(stderr).toMatch(
        /environment gpu ready in [\d.]+ s \(reused: jupyter=True, torch=True\)/,
      );
    });

    it("(control) installs everything on a machine without them, in an isolated environment", async () => {
      await base({ ipykernel: '__version__ = "6.29.0"\n' });
      rpc({
        operation: "prepare",
        environment: "gpu",
        uv: uv(),
        recipe: "pytorch-cu128",
      });
      const uvCalls = await calls("uv ");
      expect(uvCalls[0]).toMatch(/^uv venv --seed /);
      expect(uvCalls[0]).not.toContain("--system-site-packages");
      expect(uvCalls.slice(1).join("\n")).toMatch(
        /ipykernel==6.30.1 ipywidgets==8.1.7[^]*numpy==2.2.6[^]*torch==2.8.0/,
      );
      // the slow path says why it was taken
      const messages = progress().map((p) => p.message);
      expect(messages).toContain(
        "Installing the Jupyter kernel (this machine's Python has ipykernel 6.29.0, not 6.30.1, so it can't be reused)",
      );
      expect(
        messages.find((m) => m.startsWith("Installing PyTorch")),
      ).toContain("ipykernel 6.29.0, not 6.30.1");
    });

    it("(control) reuses the machine's Jupyter but installs PyTorch when its build differs", async () => {
      await base({
        ipykernel: '__version__ = "6.30.1"\n',
        ipywidgets: '__version__ = "8.1.7"\n',
        torch:
          '__version__ = "2.8.0+cu126"\nclass version:\n    cuda = "12.6"\n',
      });
      rpc({
        operation: "prepare",
        environment: "gpu",
        uv: uv(),
        recipe: "pytorch-cu128",
      });
      const uvCalls = await calls("uv ");
      expect(uvCalls[0]).toContain("--system-site-packages");
      expect(uvCalls.join("\n")).not.toContain("ipykernel==");
      expect(uvCalls.join("\n")).toContain("torch==2.8.0");
      expect(progress().find((p) => p.step === "torch")?.message).toContain(
        "this machine's Python has CUDA 12.6, not 12.8",
      );
    });

    it("runs a managed environment's kernel with the environment activated", async () => {
      const { python } = rpc({
        operation: "prepare",
        environment: "py",
        uv: uv(),
      });
      const environment = join(python, "../..");
      rpc({
        operation: "start",
        session: "s",
        python,
        leaseSeconds: 15,
        connection: {
          transport: "tcp",
          ip: "127.0.0.1",
          key: "synthetic-secret",
          signature_scheme: "hmac-sha256",
        },
      });
      let kernel: string[] = [];
      for (let i = 0; i < 50 && kernel.length === 0; i++) {
        await new Promise((resolve) => setTimeout(resolve, 100));
        // the validation run (no environment) came first
        kernel = (await calls("python ")).filter((line) =>
          line.includes(`VIRTUAL_ENV=${environment}`),
        );
      }
      expect(kernel).toHaveLength(1);
      expect(kernel[0]).toContain(`PATH=${join(environment, "bin")}:`);
      rpc({ operation: "stop", session: "s" });
    });
  },
);
