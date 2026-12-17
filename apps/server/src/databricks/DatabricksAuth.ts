import { DatabricksRunError } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Predicate from "effect/Predicate";
import * as Semaphore from "effect/Semaphore";

import * as ProcessRunner from "../processRunner.ts";
import * as ServerSettings from "../serverSettings.ts";

const DATABRICKS_BINARY = "databricks";
// Tokens are used until this long before they expire.
const TOKEN_EXPIRY_MARGIN_MS = 60_000;
// A token with no expiry is read again after this long.
const TOKEN_DEFAULT_LIFETIME_MS = 10 * 60_000;
const PROFILES_CACHE_MS = 5 * 60_000;
const CLI_TIMEOUT = "30 seconds";

export interface DatabricksProfile {
  readonly profile: string;
  readonly host: string;
}

interface ProfileEntry {
  readonly name: string;
  readonly host: string;
  readonly isDefault: boolean;
}

/** Only the named profile applies: ambient variables would point the CLI at another workspace. */
export const databricksCliEnv = (): NodeJS.ProcessEnv => {
  const env: NodeJS.ProcessEnv = {};
  for (const key of Object.keys(process.env)) {
    if (key.startsWith("DATABRICKS_")) env[key] = undefined;
  }
  return env;
};

const normalizeHost = (host: string): string | undefined => {
  const trimmed = host.trim().replace(/\/+$/, "");
  const withScheme = /^https?:\/\//i.test(trimmed) ? trimmed : `https://${trimmed}`;
  try {
    const url = new URL(withScheme);
    return url.protocol === "https:" ? url.origin : undefined;
  } catch {
    return undefined;
  }
};

const parseJson = (text: string): unknown => {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
};

const parseProfiles = (stdout: string): ReadonlyArray<ProfileEntry> => {
  const parsed = parseJson(stdout);
  const profiles = Predicate.isObject(parsed) ? parsed.profiles : undefined;
  if (!Array.isArray(profiles)) return [];
  return profiles.flatMap((entry): ProfileEntry[] => {
    if (!Predicate.isObject(entry)) return [];
    const name = typeof entry.name === "string" ? entry.name : undefined;
    const host = typeof entry.host === "string" ? normalizeHost(entry.host) : undefined;
    return name === undefined || host === undefined
      ? []
      : [{ name, host, isDefault: entry.default === true }];
  });
};

const loginHint = (profile: string) =>
  `Databricks sign-in expired or is missing for profile ${profile}. Ask the user to run \`databricks auth login --profile ${profile}\` on the host.`;

export class DatabricksAuth extends Context.Service<
  DatabricksAuth,
  {
    /** The profile from settings, or the CLI's default profile, with its workspace host. */
    readonly resolveProfile: Effect.Effect<DatabricksProfile, DatabricksRunError>;
    readonly hostOf: (profile: string) => Effect.Effect<string, DatabricksRunError>;
    /** Kept in memory only. Never log, persist or return it to a client. */
    readonly token: (profile: string) => Effect.Effect<string, DatabricksRunError>;
    readonly invalidate: (profile: string) => Effect.Effect<void>;
  }
>()("t3/databricks/DatabricksAuth") {}

const make = Effect.gen(function* () {
  const runner = yield* ProcessRunner.ProcessRunner;
  const settings = yield* ServerSettings.ServerSettingsService;
  const tokens = new Map<string, { readonly value: string; readonly expiresAt: number }>();
  let profiles: { readonly entries: ReadonlyArray<ProfileEntry>; readonly readAt: number } | null =
    null;
  const tokenLock = Semaphore.makeUnsafe(1);

  const runCli = (args: ReadonlyArray<string>) =>
    runner.run({
      command: DATABRICKS_BINARY,
      args,
      env: databricksCliEnv(),
      timeout: CLI_TIMEOUT,
      timeoutBehavior: "timedOutResult",
      maxOutputBytes: 1024 * 1024,
      outputMode: "truncate",
    });

  const listProfiles = Effect.fn("DatabricksAuth.listProfiles")(function* () {
    const now = yield* Clock.currentTimeMillis;
    if (profiles !== null && now - profiles.readAt < PROFILES_CACHE_MS) return profiles.entries;
    const output = yield* runCli(["auth", "profiles", "--skip-validate", "-o", "json"]).pipe(
      Effect.tapError((cause) => Effect.logWarning("databricks auth profiles failed", cause)),
      Effect.mapError(
        () =>
          new DatabricksRunError({
            code: "profile_missing",
            message:
              "Could not run the Databricks CLI on the host. Install it and sign in with `databricks auth login`.",
          }),
      ),
    );
    const entries = output.code === 0 ? parseProfiles(output.stdout) : [];
    profiles = { entries, readAt: now };
    return entries;
  });

  const resolveProfile = Effect.gen(function* () {
    const configured = (yield* settings.getSettings.pipe(
      Effect.orElseSucceed(() => undefined),
    ))?.databricks.profile.trim();
    const entries = yield* listProfiles();
    const entry =
      configured === undefined || configured === ""
        ? entries.find((candidate) => candidate.isDefault)
        : entries.find((candidate) => candidate.name === configured);
    if (entry === undefined) {
      return yield* new DatabricksRunError({
        code: "profile_missing",
        message:
          configured === undefined || configured === ""
            ? "No default Databricks profile is set on the host. Set a Databricks profile in Settings."
            : `The Databricks profile ${configured} is not in ~/.databrickscfg on the host. Set a Databricks profile in Settings.`,
      });
    }
    return { profile: entry.name, host: entry.host } satisfies DatabricksProfile;
  }).pipe(Effect.withSpan("DatabricksAuth.resolveProfile"));

  const hostOf = Effect.fn("DatabricksAuth.hostOf")(function* (profile: string) {
    const entry = (yield* listProfiles()).find((candidate) => candidate.name === profile);
    if (entry === undefined) {
      return yield* new DatabricksRunError({
        code: "profile_missing",
        message: `The Databricks profile ${profile} is not in ~/.databrickscfg on the host.`,
      });
    }
    return entry.host;
  });

  const readToken = Effect.fn("DatabricksAuth.readToken")(function* (profile: string) {
    const output = yield* runCli(["auth", "token", "--profile", profile, "-o", "json"]).pipe(
      Effect.tapError((cause) => Effect.logWarning("databricks auth token failed", cause)),
      Effect.mapError(
        () => new DatabricksRunError({ code: "auth_required", message: loginHint(profile) }),
      ),
    );
    const parsed = output.code === 0 && !output.timedOut ? parseJson(output.stdout) : undefined;
    const value =
      Predicate.isObject(parsed) && typeof parsed.access_token === "string"
        ? parsed.access_token
        : "";
    if (value === "") {
      return yield* new DatabricksRunError({ code: "auth_required", message: loginHint(profile) });
    }
    const now = yield* Clock.currentTimeMillis;
    const expiry =
      Predicate.isObject(parsed) && typeof parsed.expiry === "string"
        ? Date.parse(parsed.expiry)
        : Number.NaN;
    const expiresAt = Number.isFinite(expiry) ? expiry : now + TOKEN_DEFAULT_LIFETIME_MS;
    tokens.set(profile, { value, expiresAt });
    return value;
  });

  const token = (profile: string) =>
    tokenLock.withPermits(1)(
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        const cached = tokens.get(profile);
        if (cached !== undefined && cached.expiresAt - TOKEN_EXPIRY_MARGIN_MS > now) {
          return cached.value;
        }
        return yield* readToken(profile);
      }),
    );

  const invalidate = (profile: string) => Effect.sync(() => void tokens.delete(profile));

  return DatabricksAuth.of({ resolveProfile, hostOf, token, invalidate });
});

export const layer = Layer.effect(DatabricksAuth, make);
