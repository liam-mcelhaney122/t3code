import {
  ProviderDriverKind,
  TextGenerationError,
  GenieSettings,
  type ServerProviderModel,
  GENIE_DISPLAY_NAME,
  CodexSettings,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  defaultProviderContinuationIdentity,
  type ProviderDriver,
  type ProviderInstance,
} from "@t3tools/provider-core/server/driver";
import { ProviderDriverError } from "@t3tools/provider-core/server/errors";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import { withInstanceIdentity } from "@t3tools/provider-core/server/instanceIdentity";
import { makeManualOnlyProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenanceResolver";
import { makeManagedServerProvider } from "@t3tools/provider-core/server/managedProvider";
import {
  haveProviderSnapshotSettingsChanged,
  makeProviderSnapshotSettingsSource,
  type ProviderSnapshotSettings,
} from "@t3tools/provider-core/server/snapshotSettings";
import type { ProviderTextGeneration } from "@t3tools/provider-core/server/textGeneration";
import {
  CodexProviderCapabilities,
  codexViewedIdlePolicy,
  type CodexAdapterDriverEnv,
} from "../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import { makeLazyProviderAdapter } from "@t3tools/provider-core/server/lazyAdapter";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import {
  parseCodexSkillsListResponse,
  requestAllCodexModels,
  withCodexAppServerClient,
} from "../CodexProvider.ts";
import { makeGenieWarehouseProxy } from "../GenieWarehouseProxy.ts";
import {
  buildServerProvider,
  COMPACT_SLASH_COMMAND,
  providerProbeEnvironment,
  type ProviderProbeResult,
  type ServerProviderDraft,
} from "@t3tools/provider-core/server/snapshotProbe";

const DRIVER_KIND = ProviderDriverKind.make("genie");
const appServerDefaults = Schema.decodeSync(CodexSettings)({});
const decodeGenieSettings = Schema.decodeSync(GenieSettings);
const dialect = { driver: DRIVER_KIND, args: ["app-server"] } as const;

export function genieModel(model: ServerProviderModel): ServerProviderModel {
  const name = model.name.replace(
    /^GPT-(.+)$/i,
    (_, version: string) => `Genie-${version.toLowerCase()}`,
  );
  return { ...model, name };
}

export function genieVersion(userAgent: string): string | null {
  return userAgent.match(/\/(\d+\.\d+\.\d+(?:-[a-zA-Z0-9.-]+)?)(?=\s|$)/u)?.[1] ?? null;
}

const MAINTENANCE = makeManualOnlyProviderMaintenanceCapabilities({
  provider: DRIVER_KIND,
  packageName: null,
});

const unsupportedTextGeneration: ProviderTextGeneration = (() => {
  const unsupported = (operation: string) =>
    Effect.fail(
      new TextGenerationError({
        operation,
        detail: "Genie does not provide application text generation.",
      }),
    );
  return {
    generateCommitMessage: () => unsupported("generateCommitMessage"),
    generatePrContent: () => unsupported("generatePrContent"),
    generateBranchName: () => unsupported("generateBranchName"),
    generateThreadTitle: () => unsupported("generateThreadTitle"),
    generateReviewGuide: () => unsupported("generateReviewGuide"),
    generateTranscriptionPostProcessing: () => unsupported("generateTranscriptionPostProcessing"),
  };
})();

export type GenieDriverEnv =
  | CodexAdapterDriverEnv
  | ChildProcessSpawner.ChildProcessSpawner
  | ProviderHost.ProviderHost;

export const GenieDriver: ProviderDriver<GenieSettings, GenieDriverEnv> = {
  driverKind: DRIVER_KIND,
  metadata: {
    displayName: GENIE_DISPLAY_NAME,
    supportsMultipleInstances: true,
  },
  configSchema: GenieSettings,
  defaultConfig: (): GenieSettings => decodeGenieSettings({}),
  create: Effect.fn("GenieDriver.create")(function* ({
    instanceId,
    displayName,
    accentColor,
    environment,
    enabled,
    config,
  }) {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const processEnv = yield* mergeProviderInstanceEnvironment(
      environment,
      yield* HostProcess.Environment,
    );
    const continuationIdentity = defaultProviderContinuationIdentity({
      driverKind: DRIVER_KIND,
      instanceId,
    });
    const stampIdentity = withInstanceIdentity({
      instanceId,
      driverKind: DRIVER_KIND,
      displayName,
      accentColor,
      continuationGroupKey: continuationIdentity.continuationKey,
    });
    const binaryPath = expandHomePath(config.binaryPath, yield* HostProcess.HomeDirectory);
    const cwd = yield* HostProcess.WorkingDirectory;
    const makeSnapshot = (
      probe: ProviderProbeResult,
      models: ServerProviderDraft["models"] = [],
      skills: ServerProviderDraft["skills"] = [],
    ) =>
      DateTime.now.pipe(
        Effect.map((now) =>
          stampIdentity(
            buildServerProvider({
              presentation: {
                displayName: GENIE_DISPLAY_NAME,
                showInteractionModeToggle: true,
                reportsContextWindow: true,
              },
              enabled,
              checkedAt: DateTime.formatIso(now),
              probe,
              models,
              skills,
              slashCommands: [COMPACT_SLASH_COMMAND],
            }),
          ),
        ),
      );
    const pending = makeSnapshot({
      installed: false,
      version: null,
      status: "warning",
      auth: { status: "unknown" },
      message: enabled ? "Checking Genie Code…" : "Genie Code is disabled.",
    });
    const discover = Effect.gen(function* () {
      const { client, initialize } = yield* withCodexAppServerClient({
        binaryPath,
        cwd,
        appServerArgs: dialect.args,
        environment: providerProbeEnvironment(processEnv),
      });
      const models = (yield* requestAllCodexModels(client)).map(genieModel);
      const skills = yield* client.request("skills/list", { cwds: [cwd] }).pipe(
        Effect.map((result) => parseCodexSkillsListResponse(result, cwd)),
        Effect.timeout("3 seconds"),
        Effect.orElseSucceed(() => []),
      );
      return yield* makeSnapshot(
        {
          installed: true,
          version: genieVersion(initialize.userAgent),
          status: models.length ? "ready" : "warning",
          auth: { status: "unknown" },
          ...(models.length
            ? {}
            : { message: "Run genie in a terminal to select your Databricks workspace." }),
        },
        models,
        skills,
      );
    }).pipe(
      Effect.timeout("20 seconds"),
      Effect.scoped,
      Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
      Effect.catch(() =>
        makeSnapshot({
          installed: false,
          version: null,
          status: "error",
          auth: { status: "unknown" },
          message:
            "Could not start Genie Code. Check the binary path and run genie in a terminal to complete sign-in.",
        }),
      ),
    );
    const warehouseProxy = config.warehouseId
      ? yield* makeGenieWarehouseProxy(config.warehouseId).pipe(
          Effect.mapError(
            (cause) =>
              new ProviderDriverError({
                driver: DRIVER_KIND,
                instanceId,
                detail: "Failed to start the Genie One warehouse proxy.",
                cause,
              }),
          ),
        )
      : undefined;
    const snapshotSettings = yield* makeProviderSnapshotSettingsSource(config);
    const snapshot = yield* makeManagedServerProvider<ProviderSnapshotSettings<GenieSettings>>({
      resolveMaintenance: () => Effect.succeed(MAINTENANCE),
      ...snapshotSettings,
      haveSettingsChanged: haveProviderSnapshotSettingsChanged,
      initialSnapshot: () => pending,
      checkProvider: enabled ? discover : pending,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new ProviderDriverError({
            driver: DRIVER_KIND,
            instanceId,
            detail: "Failed to build Genie Code snapshot.",
            cause,
          }),
      ),
    );
    const orchestrationAdapter = yield* makeLazyProviderAdapter({
      instanceId,
      driver: DRIVER_KIND,
      requiresInstallationWhileRunning: true,
      viewedIdlePolicy: codexViewedIdlePolicy,
      getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
      planSelectionTransition: () => Effect.succeed(turnScopedSelectionTransition()),
      loadModule: () => import("../../orchestration-v2/Adapters/CodexAdapter.ts"),
      create: ({ createCodexAdapter }) =>
        createCodexAdapter(
          {
            instanceId,
            displayName,
            accentColor,
            environment,
            enabled,
            config: { ...appServerDefaults, binaryPath, enabled },
          },
          {
            dialect,
            models: snapshot.getSnapshot.pipe(Effect.map((current) => current.models)),
            ...(warehouseProxy ? { mcpServerOverrides: warehouseProxy.mcpServerOverrides } : {}),
          },
        ),
    });
    return {
      instanceId,
      driverKind: DRIVER_KIND,
      continuationIdentity,
      displayName,
      accentColor,
      enabled,
      snapshot,
      orchestrationAdapter,
      textGeneration: unsupportedTextGeneration,
    } satisfies ProviderInstance;
  }),
};
