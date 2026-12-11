// Time one dsh web_fetch call: the default http provider plus the tool's markdown.
// Stdin lines are `warmup URL` or `time URL`. Timed lines print one JSON object.

import { pathToFileURL } from "node:url";
import readline from "node:readline";

const httpPkg = process.env.DSH_FETCH_HTTP;
const toolPkg = process.env.DSH_TOOL_WEB;
if (!httpPkg || !toolPkg) {
  console.error("DSH_FETCH_HTTP and DSH_TOOL_WEB are required");
  process.exit(1);
}

const http = await import(pathToFileURL(`${httpPkg}/lib/index.js`).href);
const tool = await import(pathToFileURL(`${toolPkg}/lib/index.js`).href);

const provider = new http.HttpFetchProvider({
  maxResponseBytes: 5_000_000,
  maxBodyChars: 100_000,
  timeoutMs: 30_000,
  maxRedirects: 5,
  userAgent: http.DEFAULT_USER_AGENT,
});

function codePoints(text) {
  return [...text].length;
}

const lines = readline.createInterface({ input: process.stdin });
for await (const line of lines) {
  const trimmed = line.trim();
  if (trimmed.length === 0) continue;
  const space = trimmed.indexOf(" ");
  const op = space === -1 ? trimmed : trimmed.slice(0, space);
  const url = space === -1 ? "" : trimmed.slice(space + 1);
  if (op !== "warmup" && op !== "time") {
    process.stdout.write(`${JSON.stringify({ ok: false, ms: 0, chars: 0, error: "bad op" })}\n`);
    continue;
  }
  const started = performance.now();
  try {
    const result = await provider.fetch({ url });
    const text = tool.formatFetchOutput(result, tool.DEFAULT_FETCH_MAX_OUTPUT_CHARS);
    const ms = performance.now() - started;
    const ok = result.statusCode >= 200 && result.statusCode < 300 && text.trim().length > 0;
    if (op === "time") {
      process.stdout.write(
        `${JSON.stringify({
          ok,
          ms,
          chars: codePoints(text),
          status: result.statusCode,
          error: ok ? "" : `status ${result.statusCode}`,
        })}\n`,
      );
    }
  } catch (error) {
    const ms = performance.now() - started;
    const message = error && error.message ? String(error.message) : String(error);
    if (op === "time") {
      process.stdout.write(`${JSON.stringify({ ok: false, ms, chars: 0, error: message })}\n`);
    }
  }
}
