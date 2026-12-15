import { execFileSync, spawnSync } from "node:child_process";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { arch, tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { JUPYTER_SUPERVISOR } from "../jupyter-supervisor.js";
import { downloadJupyterUv } from "../jupyter-bootstrap.js";

// The real helper with real uv and Python, on a machine whose python3 is
// itself a virtual environment with the pinned Jupyter packages. A new
// environment made with --system-site-packages sees the base interpreter's
// packages, not that environment's, so they can't be reused there. Only
// `uv pip install` is replaced (it would need the network): it writes stub
// packages into the environment, so the test runs offline.
const UV_ON_PATH =
  spawnSync("sh", ["-c", "command -v uv"], {
    encoding: "utf8",
  }).stdout?.trim() || undefined;
const UV_ARCH = { x64: "x86_64", arm64: "aarch64" }[arch()];
// in CI, Reflect's own pinned (checksum-verified) uv is downloaded
const CAN_RUN = !!UV_ON_PATH || (!!process.env.CI && !!UV_ARCH);

async function realUv(dir: string): Promise<string | undefined> {
  if (UV_ON_PATH) return UV_ON_PATH;
  if (!CAN_RUN || !UV_ARCH) return undefined;
  const machine = UV_ARCH;
  const path = join(dir, "uv-real");
  await writeFile(path, await downloadJupyterUv(machine));
  await chmod(path, 0o755);
  return path;
}

const STUB = (version: string) => `__version__ = "${version}"\n`;
// enough of jupyter_client for the helper's kernel handshake check
const JUPYTER_CLIENT = `__version__ = "8.6.3"
class KernelManager:
    class kernel_spec:
        argv = []
    def start_kernel(self): pass
    def client(self): return self
    def start_channels(self): pass
    def wait_for_ready(self, timeout=None): pass
    def shutdown_kernel(self, now=False): pass
    def stop_channels(self): pass
`;

describe.runIf(process.platform === "linux")(
  "managed Jupyter environments with real uv",
  () => {
    let root: string;
    let uv: string | undefined;
    beforeAll(async () => {
      root = await mkdtemp(join(tmpdir(), "reflect-uv-"));
      uv = await realUv(root);
    }, 180_000);
    afterAll(async () => {
      await rm(root, { recursive: true, force: true });
    });

    function sitePackages(python: string): string {
      return execFileSync(
        python,
        ["-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"],
        { encoding: "utf8" },
      ).trim();
    }
    async function stubs(site: string, packages: Record<string, string>) {
      for (const [name, source] of Object.entries(packages)) {
        await mkdir(join(site, name), { recursive: true });
        await writeFile(join(site, name, "__init__.py"), source);
      }
    }

    it.runIf(CAN_RUN)(
      "does not reuse the packages of a virtual environment the helper runs in",
      async () => {
        if (!uv) throw Error("no uv");
        // the machine's python3: a venv with exactly the pinned packages
        const parent = join(root, "parent");
        execFileSync(uv, ["venv", "--quiet", "--python", "python3", parent]);
        const parentPython = join(parent, "bin/python");
        await stubs(sitePackages(parentPython), {
          ipykernel: STUB("6.30.1"),
          ipywidgets: STUB("8.1.7"),
          jupyter_client: JUPYTER_CLIENT,
        });
        // real uv, except that pip install writes stubs (offline)
        const wrapper = join(root, "uv");
        await writeFile(
          wrapper,
          `#!/bin/sh
echo "uv $*" >>"$CALLS"
if [ "$1" = pip ]; then
  site=$("$4" -c "import sysconfig; print(sysconfig.get_paths()['purelib'])")
  shift 4
  for spec; do
    n=$(printf %s "$spec" | cut -d= -f1); v=$(printf %s "$spec" | cut -d= -f3)
    mkdir -p "$site/$n"; printf '__version__ = "%s"\\n' "$v" >"$site/$n/__init__.py"
  done
  cp "$JUPYTER_CLIENT_STUB" "$site/jupyter_client/__init__.py" 2>/dev/null || { mkdir -p "$site/jupyter_client"; cp "$JUPYTER_CLIENT_STUB" "$site/jupyter_client/__init__.py"; }
  exit 0
fi
# --seed fetches pip from the index; offline, an environment without it
args=""; for a; do [ "$a" = --seed ] || args="$args $a"; done
exec "${uv}" $args
`,
          { mode: 0o700 },
        );
        const jupyterClient = join(root, "jupyter_client.py");
        await writeFile(jupyterClient, JUPYTER_CLIENT);
        const helper = join(root, "supervisor.py");
        await writeFile(helper, JUPYTER_SUPERVISOR);
        const home = join(root, "home");
        await mkdir(home);
        const calls = join(root, "calls.log");
        const result = spawnSync(parentPython, [helper], {
          env: {
            ...process.env,
            HOME: home,
            CALLS: calls,
            JUPYTER_CLIENT_STUB: jupyterClient,
            UV_OFFLINE: "1",
            UV_NO_CACHE: "1",
          },
          input: JSON.stringify({
            operation: "prepare",
            environment: "py",
            uv: wrapper,
          }),
          timeout: 120_000,
          encoding: "utf8",
        });
        const prepared = JSON.parse(result.stdout);
        if (prepared.error) throw Error(`${prepared.error}\n${result.stderr}`);
        // it tried reuse, found the packages invisible, and installed them
        const log = execFileSync("cat", [calls], { encoding: "utf8" });
        expect(log).toMatch(/uv venv .*--system-site-packages/);
        expect(log).toMatch(/uv pip install .*ipykernel==6\.30\.1/);
        expect(result.stderr).toContain(
          "this machine's packages aren't visible from a new environment",
        );
        // the published environment's real python has them
        const version = execFileSync(
          prepared.python,
          [
            "-c",
            "import ipykernel, jupyter_client; print(ipykernel.__version__)",
          ],
          { encoding: "utf8", env: { ...process.env, PYTHONPATH: "" } },
        ).trim();
        expect(version).toBe("6.30.1");
      },
      180_000,
    );
  },
);
