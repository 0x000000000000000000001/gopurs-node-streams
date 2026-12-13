import { execFileSync, spawnSync } from "node:child_process";
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const SIMD_COMPANIONS = ["simd_asm.go", "simd_generic.go", "simd_arm64.s", "simd_amd64.s"];

function copyRuntimeDir(srcDir, destDir) {
  let count = 0;
  for (const name of readdirSync(srcDir)) {
    if (name.endsWith("_test.go")) continue;
    if (name.endsWith(".go") || name.endsWith(".s")) {
      copyFileSync(join(srcDir, name), join(destDir, name));
      count++;
    }
  }
  return count > 0;
}

function copyRuntimeFile(runtimeGo, destDir) {
  copyFileSync(runtimeGo, join(destDir, "runtime.go"));
  const srcDir = dirname(runtimeGo);
  for (const name of SIMD_COMPANIONS) {
    const companion = join(srcDir, name);
    if (existsSync(companion)) {
      copyFileSync(companion, join(destDir, name));
    }
  }
}

function dirHasUnprunedRuntime(dir) {
  if (!existsSync(dir)) return false;
  let combined = "";
  for (const name of readdirSync(dir)) {
    if (!name.endsWith(".go") || name.endsWith("_test.go")) continue;
    combined += readFileSync(join(dir, name), "utf8");
  }
  return (
    combined.includes("func UncurriedApp8(") &&
    combined.includes("func RecordGet(") &&
    combined.includes("func RecordDict1(")
  );
}

function resolveGopursBin() {
  if (process.env.GOPURS_BIN) {
    return process.env.GOPURS_BIN;
  }
  const siblingBin = fileURLToPath(new URL("../../gopurs/bin/gopurs", import.meta.url));
  if (existsSync(siblingBin)) {
    return siblingBin;
  }
  return "gopurs";
}

function populateRuntime(destDir) {
  const envRuntime = process.env.GOPURS_RUNTIME_GO;
  if (envRuntime && existsSync(envRuntime)) {
    if (statSync(envRuntime).isDirectory()) {
      if (copyRuntimeDir(envRuntime, destDir)) return;
    } else {
      copyRuntimeFile(envRuntime, destDir);
      return;
    }
  }

  const runtimeRoots = [];
  if (process.env.GOPURS_ROOT) {
    runtimeRoots.push(join(process.env.GOPURS_ROOT, "runtime"));
  }
  runtimeRoots.push(fileURLToPath(new URL("../../gopurs/runtime", import.meta.url)));

  for (const runtimeDir of runtimeRoots) {
    const runtimeFile = join(runtimeDir, "runtime.go");
    if (existsSync(runtimeFile)) {
      copyRuntimeFile(runtimeFile, destDir);
      return;
    }
    if (existsSync(runtimeDir) && copyRuntimeDir(runtimeDir, destDir)) {
      return;
    }
  }

  const localRuntimeDir = fileURLToPath(new URL("../output/gopurs_runtime", import.meta.url));
  if (dirHasUnprunedRuntime(localRuntimeDir) && copyRuntimeDir(localRuntimeDir, destDir)) {
    return;
  }

  // Standalone fallback (for CI or checkouts without ../gopurs): ask gopurs to
  // emit the unpruned runtime package for a minimal Main module.
  const gopursBin = resolveGopursBin();
  const genDir = mkdtempSync(join(tmpdir(), "gopurs-streams-runtime-"));
  try {
    mkdirSync(join(genDir, "src"), { recursive: true });
    writeFileSync(join(genDir, "src/Main.purs"), "module Main where\nmain :: Int\nmain = 0\n");
    const gen = spawnSync(gopursBin, ["--sources", "src/Main.purs", "--main", "Main"], {
      cwd: genDir,
      env: { ...process.env, GOPURS_NO_PRUNE: "1" },
      encoding: "utf8",
      timeout: 60_000,
    });
    if (gen.error) throw gen.error;
    if (gen.status !== 0) {
      throw new Error(`Failed to emit gopurs_runtime via ${gopursBin}:\n${gen.stdout}${gen.stderr}`);
    }
    const generatedDir = join(genDir, "output/gopurs_runtime");
    if (!copyRuntimeDir(generatedDir, destDir)) {
      throw new Error(`No runtime files emitted in ${generatedDir}`);
    }
  } finally {
    rmSync(genDir, { recursive: true, force: true });
  }
}

const stripPackage = (src) => src.replace(/^\s*package\s+\w+\s*\r?\n/, "");
const libraryRoot = process.env.GOPURS_LIBRARY_ROOT ?? fileURLToPath(new URL("../../", import.meta.url));

const workspace = mkdtempSync(join(tmpdir(), "gopurs-stream-pipe-"));
try {
  const runtimeDir = join(workspace, "gopurs_runtime");
  mkdirSync(runtimeDir);
  populateRuntime(runtimeDir);

  const emitterSrc = readFileSync(join(libraryRoot, "gopurs-node-event-emitter/src/Node/EventEmitter.go"), "utf8");
  const streamSrc = readFileSync(fileURLToPath(new URL("../src/Node/Stream.go", import.meta.url)), "utf8");
  const testSrc = readFileSync(fileURLToPath(new URL("./pipe-native_test.go", import.meta.url)), "utf8");

  writeFileSync(join(workspace, "emitter.go"), "package stream\n\n" + stripPackage(emitterSrc));
  writeFileSync(join(workspace, "stream.go"), "package stream\n\n" + stripPackage(streamSrc));
  writeFileSync(
    join(workspace, "aliases.go"),
    "package stream\n\nvar Node_EventEmitter_NewImpl = NewImpl\n",
  );
  writeFileSync(join(workspace, "pipe_test.go"), "package stream\n\n" + stripPackage(testSrc));
  writeFileSync(join(workspace, "go.mod"), "module gopurs/output\n\ngo 1.22\n");

  const race = process.env.GOPURS_NATIVE_TEST_RACE === "1" ? ["-race"] : [];
  execFileSync("go", ["test", ...race, "-count=1", "-timeout=15s", "-v", "."], {
    cwd: workspace,
    stdio: "inherit",
    timeout: 120_000,
    env: {
      ...process.env,
      GOWORK: "off",
      GOTOOLCHAIN: "local",
      GOPROXY: "off",
      GOSUMDB: "off",
    },
  });
} finally {
  rmSync(workspace, { recursive: true, force: true });
}
