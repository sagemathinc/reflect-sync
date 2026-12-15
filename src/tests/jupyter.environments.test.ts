import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { JUPYTER_SUPERVISOR } from "../jupyter-supervisor.js";

// The real remote helper preparing an environment, with a fake uv, nvidia-smi
// and environment python that record how they were called. Stub packages on
// PYTHONPATH stand in for what the machine's Python has installed. Like a
// real venv, an environment's python sees them only if it was made with
// --system-site-packages, and sees what uv pip installed into it.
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
      await writeFile(
        join(root, "bin/uv"),
        String.raw`#!/bin/sh
echo "uv $*" >>"$CALLS"
if [ "$1" = venv ]; then
  for dir; do :; done
  mkdir -p "$dir/bin" "$dir/site"
  touch "$dir/pyvenv.cfg"
  case " $* " in *" --system-site-packages "*) touch "$dir/system";; esac
  case " $* " in *" --seed "*) mkdir -p "$dir/site/pip";; esac
  cat >"$dir/bin/python" <<'PY'
#!/bin/sh
here=$(cd "$(dirname "$0")/.." && pwd)
echo "python VIRTUAL_ENV=$VIRTUAL_ENV PATH=$PATH $1 $2" | head -c 300 >>"$CALLS"; echo >>"$CALLS"
if [ "$1" = -m ] && [ "$2" = pip ]; then test -d "$here/site/pip"; exit; fi
if [ "$1" = -c ] && printf %s "$2" | grep -q importlib; then
  machine=""; [ -e "$here/system" ] && machine=":$PYTHONPATH"
  PYTHONPATH="$here/site$machine" exec python3 "$@"
fi
exit 0
PY
  chmod +x "$dir/bin/python"
fi
if [ "$1" = pip ]; then
  site="$(dirname "$4")/../site"
  shift 4
  for spec; do
    case "$spec" in
      pip) mkdir -p "$site/pip";;
      *==*)
        n=$(printf %s "$spec" | cut -d= -f1); v=$(printf %s "$spec" | cut -d= -f3)
        case " $SKIP " in *" $n "*) continue;; esac
        mkdir -p "$site/$n"
        if [ "$n" = torch ]; then
          printf '__version__ = "%s+cu128"\nclass version:\n    cuda = "12.8"\n' "$v" >"$site/$n/__init__.py"
        else
          printf '__version__ = "%s"\n' "$v" >"$site/$n/__init__.py"
        fi
        if [ "$n" = ipykernel ]; then mkdir -p "$site/jupyter_client"; touch "$site/jupyter_client/__init__.py"; fi;;
    esac
  done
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
    function rpc(request: object, extra: Record<string, string> = {}) {
      const result = spawnSync("python3", [helper], {
        env: {
          ...process.env,
          ...extra,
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
        jupyter_client: '__version__ = "8.6.3"\n',
        numpy: '__version__ = "2.2.6"\n',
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
        jupyter_client: '__version__ = "8.6.3"\n',
        numpy: '__version__ = "2.2.6"\n',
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

    const machine = (numpy?: string) => ({
      ipykernel: '__version__ = "6.30.1"\n',
      ipywidgets: '__version__ = "8.1.7"\n',
      jupyter_client: '__version__ = "8.6.3"\n',
      torch: '__version__ = "2.8.0+cu128"\nclass version:\n    cuda = "12.8"\n',
      ...(numpy ? { numpy: `__version__ = "${numpy}"\n` } : {}),
    });

    it("installs just the pinned NumPy over the machine's PyTorch when its NumPy differs", async () => {
      await base(machine("2.1.2"));
      rpc({
        operation: "prepare",
        environment: "gpu",
        uv: uv(),
        recipe: "pytorch-cu128",
      });
      const uvCalls = (await calls("uv ")).join("\n");
      expect(uvCalls).toContain("numpy==2.2.6");
      expect(uvCalls).not.toContain("torch==");
      expect(progress().map((p) => p.message)).toContain(
        "Installing NumPy 2.2.6 (this machine has 2.1.2)",
      );
    });

    it("(control) installs nothing when the machine's NumPy is the pinned one, and only NumPy when it has none", async () => {
      await base(machine("2.2.6"));
      rpc({
        operation: "prepare",
        environment: "gpu",
        uv: uv(),
        recipe: "pytorch-cu128",
      });
      expect(await calls("uv pip")).toEqual([]);
      await rm(join(stubs, "numpy"), { recursive: true });
      rpc({
        operation: "prepare",
        environment: "gpu2",
        uv: uv(),
        recipe: "pytorch-cu128",
      });
      expect((await calls("uv pip")).join("\n")).toMatch(/numpy==2.2.6$/);
    });

    it("refuses to publish an environment that ended up without a pinned version", async () => {
      await base(machine("2.1.2"));
      const result = rpc(
        {
          operation: "prepare",
          environment: "gpu",
          uv: uv(),
          recipe: "pytorch-cu128",
        },
        { SKIP: "numpy" },
      );
      expect(result.error).toContain("numpy is 2.1.2, not 2.2.6");
      expect(rpc({ operation: "kernels" })).toEqual([]);
    });

    it("adds pip to an existing environment that has none (made before environments got pip)", async () => {
      const { python } = rpc({
        operation: "prepare",
        environment: "py",
        uv: uv(),
      });
      await rm(join(python, "../../site/pip"), { recursive: true });
      rpc({ operation: "prepare", environment: "py", uv: uv() });
      expect(await calls("uv pip install")).toEqual([
        expect.stringMatching(/ipykernel==/),
        expect.stringMatching(/--python \S+ pip$/),
      ]);
      expect(progress().map((p) => p.step)).toContain("pip");
      // (control) once it has pip, nothing more is installed
      rpc({ operation: "prepare", environment: "py", uv: uv() });
      expect(await calls("uv pip install")).toHaveLength(2);
    });

    it("never imports PyTorch for the plain Python recipe (it takes seconds)", async () => {
      const marker = join(root, "torch-imported");
      await base({
        ...machine("2.2.6"),
        torch: `open(${JSON.stringify(marker)}, "a").close()\n__version__ = "2.8.0+cu128"\nclass version:\n    cuda = "12.8"\n`,
      });
      rpc({ operation: "prepare", environment: "py", uv: uv() });
      await expect(readFile(marker)).rejects.toMatchObject({ code: "ENOENT" });
      // (control) the GPU recipe does
      rpc({
        operation: "prepare",
        environment: "gpu",
        uv: uv(),
        recipe: "pytorch-cu128",
      });
      await expect(readFile(marker)).resolves.toBeDefined();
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
