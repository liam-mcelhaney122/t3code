// oxlint-disable effecttsgo/node-builtin-import -- Loopback listener owned by one Genie instance.
import * as NodeCrypto from "node:crypto";
import * as NodeHttp from "node:http";
import * as NodeStream from "node:stream";
import type * as NodeStreamWeb from "node:stream/web";

import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

// Genie One ignores the user's default warehouse; only `_meta.warehouse_id` selects one.
const GENIE_ONE_PATH = /\/mcp-services\/system\.ai\.genie_one_mcp\/?$/u;
const WAREHOUSE_TOOLS = new Set(["genie_ask", "view_ask"]);
const HOP_BY_HOP = new Set([
  "connection",
  "content-encoding",
  "content-length",
  "host",
  "keep-alive",
  "transfer-encoding",
  "upgrade",
]);

export class GenieWarehouseProxyError extends Schema.TaggedError<GenieWarehouseProxyError>()(
  "GenieWarehouseProxyError",
  { cause: Schema.Defect() },
) {
  override get message() {
    return "Could not start the Genie One warehouse proxy.";
  }
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);

/** Adds the warehouse to each Genie One question in a JSON-RPC message or batch. */
export function withGenieWarehouse(message: unknown, warehouseId: string): unknown {
  if (Array.isArray(message)) return message.map((entry) => withGenieWarehouse(entry, warehouseId));
  if (!isRecord(message) || message.method !== "tools/call" || !isRecord(message.params)) {
    return message;
  }
  const { params } = message;
  if (typeof params.name !== "string" || !WAREHOUSE_TOOLS.has(params.name)) return message;
  const meta = isRecord(params._meta) ? params._meta : {};
  return { ...message, params: { ...params, _meta: { ...meta, warehouse_id: warehouseId } } };
}

function isGenieOneUrl(url: string): boolean {
  return URL.canParse(url) && GENIE_ONE_PATH.test(new URL(url).pathname);
}

function forwardHeaders(headers: NodeHttp.IncomingHttpHeaders): Headers {
  const forwarded = new Headers();
  for (const [name, value] of Object.entries(headers)) {
    if (value === undefined || HOP_BY_HOP.has(name)) continue;
    for (const entry of Array.isArray(value) ? value : [value]) forwarded.append(name, entry);
  }
  return forwarded;
}

async function readBody(request: NodeHttp.IncomingMessage, warehouseId: string) {
  const chunks: Array<Buffer> = [];
  for await (const chunk of request) chunks.push(chunk as Buffer);
  const body = Buffer.concat(chunks);
  if (!request.headers["content-type"]?.includes("json")) return body;
  try {
    return JSON.stringify(withGenieWarehouse(JSON.parse(body.toString("utf8")), warehouseId));
  } catch {
    return body;
  }
}

async function relay(
  request: NodeHttp.IncomingMessage,
  response: NodeHttp.ServerResponse,
  upstream: string,
  warehouseId: string,
) {
  const abort = new AbortController();
  response.once("close", () => abort.abort());
  const hasBody = request.method !== "GET" && request.method !== "HEAD";
  // oxlint-disable-next-line effecttsgo/global-fetch -- Streams a raw Node response; HttpClient adds nothing here.
  const reply = await fetch(upstream, {
    method: request.method ?? "GET",
    headers: forwardHeaders(request.headers),
    signal: abort.signal,
    ...(hasBody ? { body: await readBody(request, warehouseId) } : {}),
  });
  const headers: Record<string, string> = {};
  reply.headers.forEach((value, name) => {
    if (!HOP_BY_HOP.has(name)) headers[name] = value;
  });
  response.writeHead(reply.status, headers);
  if (reply.body === null) return void response.end();
  NodeStream.Readable.fromWeb(reply.body as NodeStreamWeb.ReadableStream).pipe(response);
}

/**
 * Serves Genie One through a loopback proxy that sets the SQL warehouse.
 * Genie Code still sends its own auth headers; the proxy adds no credentials.
 */
export const makeGenieWarehouseProxy = Effect.fn("GenieWarehouseProxy.make")(function* (
  warehouseId: string,
) {
  const routes = new Map<string, string>();
  const routeByUpstream = new Map<string, string>();
  const server = NodeHttp.createServer((request, response) => {
    const route = new URL(request.url ?? "/", "http://127.0.0.1").pathname.slice(1);
    const upstream = routes.get(route);
    if (upstream === undefined) return void response.writeHead(404).end();
    relay(request, response, upstream, warehouseId).catch((cause: unknown) => {
      if (response.headersSent) return void response.destroy();
      response.writeHead(502, { "content-type": "text/plain" });
      response.end(`Genie One proxy request failed: ${String(cause)}`);
    });
  });
  const port = yield* Effect.acquireRelease(
    Effect.callback<number, GenieWarehouseProxyError>((resume) => {
      server.once("error", (cause) => resume(Effect.fail(new GenieWarehouseProxyError({ cause }))));
      server.listen(0, "127.0.0.1", () => {
        const address = server.address();
        resume(
          typeof address === "object" && address !== null
            ? Effect.succeed(address.port)
            : Effect.fail(new GenieWarehouseProxyError({ cause: address })),
        );
      });
    }),
    () =>
      Effect.callback<void>((resume) => {
        server.closeAllConnections();
        server.close(() => resume(Effect.void));
      }),
  );
  const routeFor = (upstream: string) => {
    const existing = routeByUpstream.get(upstream);
    if (existing !== undefined) return existing;
    const route = NodeCrypto.randomUUID();
    routes.set(route, upstream);
    routeByUpstream.set(upstream, route);
    return route;
  };
  return {
    /** Points each configured Genie One MCP server at the proxy. */
    mcpServerOverrides: (
      mcpServers: Readonly<Record<string, object>>,
    ): Readonly<Record<string, Schema.Json>> =>
      Object.fromEntries(
        Object.entries(mcpServers).flatMap(([name, server]) => {
          const url = Reflect.get(server, "url");
          if (typeof url !== "string" || !isGenieOneUrl(url)) return [];
          return [[`mcp_servers.${name}.url`, `http://127.0.0.1:${port}/${routeFor(url)}`]];
        }),
      ),
  };
});
