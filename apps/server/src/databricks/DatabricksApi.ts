import { DatabricksRunError } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Predicate from "effect/Predicate";
import { HttpClient, HttpClientRequest } from "effect/http";

import * as DatabricksAuth from "./DatabricksAuth.ts";

const MAX_ERROR_MESSAGE = 2_000;
const REQUEST_TIMEOUT = "60 seconds";
const DEFAULT_RETRY_AFTER_SECONDS = 30;

export interface DatabricksRequest {
  readonly method: "GET" | "POST";
  /** Starts with `/api/`. */
  readonly path: string;
  readonly query?: Readonly<Record<string, string | number | boolean | undefined>>;
  readonly body?: unknown;
}

/** A failed call with the HTTP status, so a caller can tell a conflict from other errors. */
export interface DatabricksApiFailure {
  readonly status: number;
  readonly errorCode: string | undefined;
  readonly error: DatabricksRunError;
}

const clip = (text: string, max: number) => (text.length <= max ? text : text.slice(0, max));

const parseBody = (text: string): unknown => {
  if (text === "") return {};
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
};

const retryAfterSeconds = (header: string | undefined, now: number): number => {
  if (header === undefined) return DEFAULT_RETRY_AFTER_SECONDS;
  const seconds = Number.parseInt(header, 10);
  if (Number.isFinite(seconds) && seconds >= 0) return seconds;
  const date = Date.parse(header);
  return Number.isFinite(date)
    ? Math.max(0, Math.ceil((date - now) / 1000))
    : DEFAULT_RETRY_AFTER_SECONDS;
};

export class DatabricksApi extends Context.Service<
  DatabricksApi,
  {
    /** Sends one REST call to the profile's workspace host and returns the decoded JSON body. */
    readonly call: (
      profile: string,
      request: DatabricksRequest,
    ) => Effect.Effect<unknown, DatabricksApiFailure>;
  }
>()("t3/databricks/DatabricksApi") {}

const make = Effect.gen(function* () {
  const auth = yield* DatabricksAuth.DatabricksAuth;
  const client = yield* HttpClient.HttpClient;

  const fail = (status: number, error: DatabricksRunError, errorCode?: string) =>
    Effect.fail<DatabricksApiFailure>({ status, errorCode, error });

  const call = Effect.fn("DatabricksApi.call")(function* (
    profile: string,
    request: DatabricksRequest,
  ) {
    yield* Effect.annotateCurrentSpan({ "databricks.path": request.path.replace(/\d+/g, "N") });
    const credentials = yield* Effect.all([auth.hostOf(profile), auth.token(profile)]).pipe(
      Effect.mapError((error) => ({ status: 0, errorCode: undefined, error })),
    );
    const [host, token] = credentials;
    const url = `${host}${request.path}`;
    const urlParams = Object.fromEntries(
      Object.entries(request.query ?? {}).flatMap(([key, value]) =>
        value === undefined ? [] : [[key, String(value)]],
      ),
    );
    const base =
      request.method === "GET"
        ? HttpClientRequest.get(url, { urlParams })
        : HttpClientRequest.post(url, { urlParams }).pipe(
            HttpClientRequest.bodyJsonUnsafe(request.body ?? {}),
          );
    const response = yield* client.execute(HttpClientRequest.bearerToken(base, token)).pipe(
      Effect.timeout(REQUEST_TIMEOUT),
      Effect.mapError(() => ({
        status: 0,
        errorCode: undefined,
        error: new DatabricksRunError({
          code: "databricks_error",
          message: `Could not reach the Databricks host ${host}.`,
        }),
      })),
    );
    const text = yield* response.text.pipe(Effect.orElseSucceed(() => ""));
    const body = parseBody(text);
    if (response.status >= 200 && response.status < 300) return body ?? {};
    const errorCode =
      Predicate.isObject(body) && typeof body.error_code === "string" ? body.error_code : undefined;
    const detail =
      Predicate.isObject(body) && typeof body.message === "string" ? body.message : undefined;
    if (response.status === 429) {
      const seconds = retryAfterSeconds(
        response.headers["retry-after"],
        yield* Clock.currentTimeMillis,
      );
      return yield* fail(
        429,
        new DatabricksRunError({
          code: "rate_limited",
          message: `Databricks is limiting requests. Try again in ${seconds} seconds.`,
          retryAfterSeconds: seconds,
        }),
        errorCode,
      );
    }
    if (response.status === 401) {
      yield* auth.invalidate(profile);
      return yield* fail(
        401,
        new DatabricksRunError({
          code: "auth_required",
          message: `Databricks did not accept the sign-in for profile ${profile}. Ask the user to run \`databricks auth login --profile ${profile}\` on the host.`,
        }),
        errorCode,
      );
    }
    const message = clip(
      `${errorCode ?? `HTTP ${response.status}`}: ${detail ?? "Databricks returned an error."}`,
      MAX_ERROR_MESSAGE,
    );
    return yield* fail(
      response.status,
      new DatabricksRunError({
        code:
          response.status === 404 || errorCode === "RESOURCE_DOES_NOT_EXIST"
            ? "not_found"
            : "databricks_error",
        message,
      }),
      errorCode,
    );
  });

  return DatabricksApi.of({ call });
});

export const layer = Layer.effect(DatabricksApi, make);
