import type { DatabricksExtraTarget } from "@t3tools/contracts";
import * as Predicate from "effect/Predicate";
import { parse as parseYaml } from "yaml";

export type DatabricksTargetKind = "job" | "pipeline";

export interface BundleResource {
  readonly kind: DatabricksTargetKind;
  readonly key: string;
  readonly name: string;
}

export interface DeployedResource {
  readonly kind: DatabricksTargetKind;
  readonly id: string;
  readonly name: string;
}

export interface DatabricksTarget {
  readonly kind: DatabricksTargetKind;
  readonly id: string;
  readonly name: string;
  readonly source: "bundle" | "workspace";
  readonly bundleKey?: string;
  readonly url?: string;
}

const RESOURCE_GROUPS = [
  ["jobs", "job"],
  ["pipelines", "pipeline"],
] as const;

/** Job and pipeline keys of `databricks.yml` and `resources/**\/*.yml`. A file that does not parse is skipped. */
export const parseBundleResources = (
  files: ReadonlyArray<{ readonly text: string }>,
): ReadonlyArray<BundleResource> => {
  const resources = new Map<string, BundleResource>();
  for (const file of files) {
    let document: unknown;
    try {
      document = parseYaml(file.text);
    } catch {
      continue;
    }
    const groups = Predicate.isObject(document) ? document.resources : undefined;
    if (!Predicate.isObject(groups)) continue;
    for (const [group, kind] of RESOURCE_GROUPS) {
      const entries = groups[group];
      if (!Predicate.isObject(entries)) continue;
      for (const [key, definition] of Object.entries(entries)) {
        const name =
          Predicate.isObject(definition) && typeof definition.name === "string"
            ? definition.name.trim()
            : "";
        resources.set(`${kind}:${key}`, { kind, key, name: name === "" ? key : name });
      }
    }
  }
  return [...resources.values()];
};

const escapeRegExp = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/**
 * Bundle names can hold `${var.x}` references, and development mode adds a `[dev user]` prefix.
 * Each reference matches any text, so a deployed name matches its bundle name after both.
 */
const bundleNameMatcher = (bundleName: string): ((deployedName: string) => boolean) => {
  const pattern = bundleName
    .split(/(\$\{[^}]*\})/)
    .map((part) => (part.startsWith("${") ? ".+?" : escapeRegExp(part)))
    .join("");
  const expression = new RegExp(`^(?:\\[[^\\]]+\\] )?${pattern}$`);
  return (deployedName) => expression.test(deployedName);
};

const targetUrl = (host: string, kind: DatabricksTargetKind, id: string) =>
  `${host}/${kind === "job" ? "jobs" : "pipelines"}/${encodeURIComponent(id)}`;

/** The allow-list: bundle resources deployed to this workspace, then the extra targets from settings. */
export const resolveTargets = (input: {
  readonly host: string;
  readonly bundle: ReadonlyArray<BundleResource>;
  readonly deployed: ReadonlyArray<DeployedResource>;
  readonly extra: ReadonlyArray<DatabricksExtraTarget>;
}): ReadonlyArray<DatabricksTarget> => {
  const targets = new Map<string, DatabricksTarget>();
  for (const resource of input.bundle) {
    const matches = bundleNameMatcher(resource.name);
    for (const deployed of input.deployed) {
      if (deployed.kind !== resource.kind || !matches(deployed.name)) continue;
      targets.set(`${deployed.kind}:${deployed.id}`, {
        kind: deployed.kind,
        id: deployed.id,
        name: deployed.name,
        source: "bundle",
        bundleKey: resource.key,
        url: targetUrl(input.host, deployed.kind, deployed.id),
      });
    }
  }
  for (const extra of input.extra) {
    const key = `${extra.kind}:${extra.id}`;
    if (targets.has(key)) continue;
    const deployed = input.deployed.find(
      (candidate) => candidate.kind === extra.kind && candidate.id === extra.id,
    );
    targets.set(key, {
      kind: extra.kind,
      id: extra.id,
      name: deployed?.name ?? extra.id,
      source: "workspace",
      url: targetUrl(input.host, extra.kind, extra.id),
    });
  }
  return [...targets.values()];
};
