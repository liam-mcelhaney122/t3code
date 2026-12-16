// oxlint-disable effecttsgo/node-builtin-import -- The test stands in for the Genie One endpoint.
import * as NodeHttp from "node:http";

import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { makeGenieWarehouseProxy, withGenieWarehouse } from "./GenieWarehouseProxy.ts";

const GENIE_PATH = "/ai-gateway/mcp-services/system.ai.genie_one_mcp";

it("sets the warehouse only on Genie One questions", () => {
  const ask = (name: string, meta?: object) => ({
    jsonrpc: "2.0",
    id: 1,
    method: "tools/call",
    params: { name, arguments: { query: "Count rows" }, ...(meta ? { _meta: meta } : {}) },
  });
  expect(withGenieWarehouse(ask("genie_ask"), "wh-1")).toMatchObject({
    params: { _meta: { warehouse_id: "wh-1" } },
  });
  expect(withGenieWarehouse([ask("view_ask", { progressToken: 7 })], "wh-1")).toMatchObject([
    { params: { _meta: { progressToken: 7, warehouse_id: "wh-1" } } },
  ]);
  expect(withGenieWarehouse(ask("genie_poll_response"), "wh-1")).toEqual(
    ask("genie_poll_response"),
  );
  expect(withGenieWarehouse({ method: "tools/list" }, "wh-1")).toEqual({ method: "tools/list" });
});

it.effect("relays Genie One requests with the caller's headers and the warehouse", () =>
  Effect.gen(function* () {
    const seen: Array<{ headers: NodeHttp.IncomingHttpHeaders; body: string }> = [];
    const upstream = NodeHttp.createServer((request, response) => {
      let body = "";
      request.on("data", (chunk) => (body += chunk));
      request.on("end", () => {
        seen.push({ headers: request.headers, body });
        response.writeHead(200, { "content-type": "application/json", "mcp-session-id": "s-1" });
        response.end('{"jsonrpc":"2.0","id":1,"result":{}}');
      });
    });
    yield* Effect.acquireRelease(
      Effect.callback<void>((resume) => {
        upstream.listen(0, "127.0.0.1", () => resume(Effect.void));
      }),
      () =>
        Effect.callback<void>((resume) => {
          upstream.close(() => resume(Effect.void));
        }),
    );
    const address = upstream.address();
    const port = typeof address === "object" && address !== null ? address.port : 0;
    const proxy = yield* makeGenieWarehouseProxy("wh-1");
    const overrides = proxy.mcpServerOverrides({
      genie: { url: `http://127.0.0.1:${port}${GENIE_PATH}` },
      other: { url: `http://127.0.0.1:${port}/mcp` },
      local: { command: "genie-tools" },
    });
    expect(Object.keys(overrides)).toEqual(["mcp_servers.genie.url"]);

    const reply = yield* Effect.promise(() =>
      // oxlint-disable-next-line effecttsgo/global-fetch-in-effect -- Acts as Genie Code, a plain HTTP client.
      fetch(String(overrides["mcp_servers.genie.url"]), {
        method: "POST",
        headers: { "content-type": "application/json", authorization: "Bearer caller" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: { name: "genie_ask", arguments: {} },
        }),
      }).then(async (response) => ({
        status: response.status,
        session: response.headers.get("mcp-session-id"),
        body: await response.json(),
      })),
    );
    expect(reply).toEqual({
      status: 200,
      session: "s-1",
      body: { jsonrpc: "2.0", id: 1, result: {} },
    });
    expect(seen[0]?.headers.authorization).toBe("Bearer caller");
    expect(JSON.parse(seen[0]?.body ?? "{}").params._meta).toEqual({ warehouse_id: "wh-1" });
  }).pipe(Effect.scoped),
);
