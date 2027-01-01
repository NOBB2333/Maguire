// Maguire JS Sandbox runner (ADR-0018)
// Protocol: 4-byte big-endian length prefix + UTF-8 JSON over stdin/stdout anonymous pipes.
// Stdout is strictly reserved for framed protocol messages; console.log/info/warn are redirected to stderr.
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { pathToFileURL } from "node:url";

const DEFAULT_MAX_FRAME_BYTES = 256 * 1024;
const maxFrameBytes = Number.parseInt(process.env.MAGUIRE_JS_MAX_FRAME_BYTES ?? "", 10) || DEFAULT_MAX_FRAME_BYTES;

// Prevent user scripts from corrupting the framed stdout pipe with stray console output.
const writeStderr = (args) => {
  try {
    const line = args.map((a) => (typeof a === "string" ? a : JSON.stringify(a))).join(" ");
    process.stderr.write(`${line.slice(0, 512)}\n`);
  } catch {
    // Ignore logging serialization failures.
  }
};
console.log = (...args) => writeStderr(args);
console.info = (...args) => writeStderr(args);
console.warn = (...args) => writeStderr(args);
console.debug = (...args) => writeStderr(args);

function writeFrame(obj) {
  const payload = Buffer.from(JSON.stringify(obj), "utf8");
  if (payload.length === 0 || payload.length > maxFrameBytes) {
    const errPayload = Buffer.from(
      JSON.stringify({
        version: 1,
        requestId: typeof obj.requestId === "string" ? obj.requestId : "",
        ok: false,
        errorKind: "invalid_output",
        error: `Response frame length ${payload.length} exceeds limit ${maxFrameBytes}.`,
      }),
      "utf8"
    );
    const errHeader = Buffer.allocUnsafe(4);
    errHeader.writeInt32BE(errPayload.length, 0);
    process.stdout.write(errHeader);
    process.stdout.write(errPayload);
    return;
  }

  const header = Buffer.allocUnsafe(4);
  header.writeInt32BE(payload.length, 0);
  process.stdout.write(header);
  process.stdout.write(payload);
}

function readNextFrame() {
  return new Promise((resolve, reject) => {
    let buffer = Buffer.alloc(0);

    const onData = (chunk) => {
      buffer = buffer.length === 0 ? chunk : Buffer.concat([buffer, chunk]);
      if (buffer.length < 4) {
        return;
      }

      const len = buffer.readInt32BE(0);
      if (len <= 0 || len > maxFrameBytes) {
        cleanup();
        reject(new Error(`Invalid request frame length: ${len} (limit: ${maxFrameBytes}).`));
        return;
      }

      if (buffer.length < 4 + len) {
        return;
      }

      const jsonBytes = buffer.subarray(4, 4 + len);
      cleanup();
      try {
        resolve(JSON.parse(jsonBytes.toString("utf8")));
      } catch (err) {
        reject(new Error(`Corrupt request JSON: ${err instanceof Error ? err.message : String(err)}`));
      }
    };

    const onEnd = () => {
      cleanup();
      resolve(null);
    };

    const onError = (err) => {
      cleanup();
      reject(err);
    };

    const cleanup = () => {
      process.stdin.off("data", onData);
      process.stdin.off("end", onEnd);
      process.stdin.off("error", onError);
    };

    process.stdin.on("data", onData);
    process.stdin.on("end", onEnd);
    process.stdin.on("error", onError);
    process.stdin.resume();
  });
}

function isInsideRoot(rootDir, candidatePath) {
  try {
    const normalizedRoot = fs.realpathSync(rootDir);
    const normalizedCandidate = fs.realpathSync(candidatePath);
    return (
      normalizedCandidate === normalizedRoot ||
      normalizedCandidate.startsWith(normalizedRoot + path.sep)
    );
  } catch {
    return false;
  }
}

async function loadExportedFunction(entryPath, rootDir, exportName, format) {
  if (!isInsideRoot(rootDir, entryPath)) {
    const err = new Error(`Bundle entry path escapes bundle root.`);
    err.code = "MAGUIRE_BUNDLE_ERROR";
    throw err;
  }

  let mod;
  if (format === "esm") {
    mod = await import(pathToFileURL(entryPath).href);
  } else {
    const req = createRequire(import.meta.url);
    mod = req(entryPath);
  }

  const candidate = exportName === "default" ? (mod?.default ?? mod) : mod?.[exportName];
  if (typeof candidate !== "function") {
    const err = new Error(`Exported symbol '${exportName}' is not a function in '${path.basename(entryPath)}'.`);
    err.code = "MAGUIRE_BUNDLE_ERROR";
    throw err;
  }

  return candidate;
}

function classifyError(err) {
  const code = err && typeof err === "object" && "code" in err ? String(err.code) : "";
  const message = err instanceof Error ? err.message : String(err);
  if (code === "ERR_ACCESS_DENIED") {
    return { errorKind: "permission_denied", message };
  }
  if (code === "MAGUIRE_BUNDLE_ERROR") {
    return { errorKind: "bundle_error", message };
  }
  return { errorKind: "invalid_output", message };
}

async function main() {
  const req = await readNextFrame();
  if (!req) {
    return;
  }

  const requestId = typeof req.requestId === "string" ? req.requestId : "";
  if (req.version !== 1 || req.type !== "evaluate") {
    writeFrame({
      version: 1,
      requestId,
      ok: false,
      errorKind: "invalid_output",
      error: `Unsupported frame version/type: ${req.version}/${req.type}`,
    });
    return;
  }

  try {
    const fn = await loadExportedFunction(req.entryPath, req.rootDir, req.exportName, req.format);
    const result = await fn(req.input);
    if (result === undefined) {
      writeFrame({
        version: 1,
        requestId,
        ok: false,
        errorKind: "invalid_output",
        error: "Exported JS function returned undefined; expected JSON value.",
      });
      return;
    }

    writeFrame({
      version: 1,
      requestId,
      ok: true,
      result,
    });
  } catch (err) {
    const { errorKind, message } = classifyError(err);
    writeFrame({
      version: 1,
      requestId,
      ok: false,
      errorKind,
      error: message.slice(0, 1024),
    });
  }
}

main().catch((err) => {
  const { errorKind, message } = classifyError(err);
  writeFrame({
    version: 1,
    requestId: "",
    ok: false,
    errorKind,
    error: message.slice(0, 1024),
  });
  process.exitCode = 1;
});
