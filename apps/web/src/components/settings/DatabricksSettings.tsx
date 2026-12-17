import type { DatabricksExtraTarget } from "@t3tools/contracts/settings";
import { msg, T, useGT, useMessages } from "gt-react";
import { PlusIcon, Trash2Icon } from "lucide-react";
import { useRef, useState } from "react";

import { randomUUID } from "~/lib/utils";
import { Button } from "../ui/button";
import { Input } from "../ui/input";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { SettingResetButton, SettingsRow, SettingsSection } from "./settingsLayout";
import { useSettingsScope } from "./SettingsScopeContext";
import { useSearchableSetting } from "./settingsSearch";
import {
  useScopedSettings,
  useScopedSettingsMixed,
  useUpdateScopedSettings,
} from "./useScopedSettings";

type TargetKind = DatabricksExtraTarget["kind"];

const TARGET_KINDS = ["job", "pipeline"] as const satisfies readonly TargetKind[];
const KIND_LABELS = {
  job: msg({ context: "Databricks job" })`Job`,
  pipeline: msg({ context: "Databricks pipeline" })`Pipeline`,
} satisfies Record<TargetKind, unknown>;
// Limits from `DatabricksSettings` in the contract.
const MAX_TARGETS = 100;
const MAX_LENGTH = 128;

interface TargetRow {
  readonly key: string;
  readonly kind: TargetKind;
  readonly id: string;
}

const rowsOf = (targets: readonly DatabricksExtraTarget[]): TargetRow[] =>
  targets.map((target) => ({ key: randomUUID(), kind: target.kind, id: target.id }));

/** Rows with an ID, trimmed, without duplicates. Rows still empty stay in the draft only. */
function targetsOf(rows: readonly TargetRow[]): DatabricksExtraTarget[] {
  const seen = new Set<string>();
  return rows.flatMap((row) => {
    const id = row.id.trim();
    const identity = `${row.kind}:${id}`;
    if (id === "" || seen.has(identity)) return [];
    seen.add(identity);
    return [{ kind: row.kind, id }];
  });
}

export function DatabricksSettingsSection() {
  return (
    // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
    <SettingsSection id="databricks" title="Databricks">
      <DatabricksProfileRow />
      <DatabricksExtraTargetsRow />
    </SettingsSection>
  );
}

function DatabricksProfileRow() {
  const gt = useGT();
  const searchableSetting = useSearchableSetting();
  const profile = useScopedSettings((settings) => settings.databricks.profile);
  const updateSettings = useUpdateScopedSettings();
  const mixed = useScopedSettingsMixed(["databricks"]);
  const { targets } = useSettingsScope();
  const scopeKey = targets.map((target) => target.environmentId).join(",");
  const edited = useRef(false);

  return (
    <SettingsRow
      serverScoped
      settingKeys={["databricks"]}
      settingField="profile"
      {...searchableSetting("databricks-profile")}
      description={
        <T>
          Name of a profile in <code>~/.databrickscfg</code> on the host. Sign in on the host with{" "}
          <code>databricks auth login --profile &lt;name&gt;</code>.
        </T>
      }
      resetAction={
        mixed || profile !== "" ? (
          <SettingResetButton
            ariaLabel={gt`Reset CLI profile to default`}
            onClick={() => updateSettings({ databricks: { profile: "" } })}
          />
        ) : null
      }
      control={
        <Input
          key={`${scopeKey}:${mixed}:${profile}`}
          size="sm"
          aria-label={gt`CLI profile`}
          autoCapitalize="none"
          spellCheck={false}
          maxLength={MAX_LENGTH}
          placeholder={
            mixed ? gt({ context: "values differ across targets" })`Mixed` : gt`Default profile`
          }
          defaultValue={mixed ? "" : profile}
          onChange={() => {
            edited.current = true;
          }}
          onBlur={(event) => {
            const value = event.target.value.trim();
            if (edited.current && (mixed || value !== profile)) {
              updateSettings({ databricks: { profile: value } });
            }
            edited.current = false;
          }}
        />
      }
    />
  );
}

function DatabricksExtraTargetsRow() {
  const gt = useGT();
  const m = useMessages();
  const searchableSetting = useSearchableSetting();
  const saved = useScopedSettings((settings) => settings.databricks.extraTargets);
  const updateSettings = useUpdateScopedSettings();
  const savedKey = JSON.stringify(saved);
  const [draft, setDraft] = useState(() => ({ savedKey, rows: rowsOf(saved) }));
  if (draft.savedKey !== savedKey) {
    // Keep the draft, with its empty rows, when the new value is this draft's own save.
    setDraft(
      JSON.stringify(targetsOf(draft.rows)) === savedKey
        ? { savedKey, rows: draft.rows }
        : { savedKey, rows: rowsOf(saved) },
    );
  }
  const { rows } = draft;

  const setRows = (next: TargetRow[]) => setDraft({ savedKey: draft.savedKey, rows: next });
  const save = (next: TargetRow[]) => {
    setRows(next);
    const targets = targetsOf(next);
    if (JSON.stringify(targets) !== savedKey) {
      updateSettings({ databricks: { extraTargets: targets } });
    }
  };
  const updateRow = (key: string, change: Partial<Omit<TargetRow, "key">>) =>
    rows.map((row) => (row.key === key ? { ...row, ...change } : row));

  return (
    <SettingsRow
      serverScoped
      settingKeys={["databricks"]}
      settingField="extraTargets"
      {...searchableSetting("databricks-extra-targets")}
      description={gt`Agents can start the jobs and pipelines of the project bundle. Add other IDs here.`}
      control={
        <Button
          size="xs"
          variant="outline"
          disabled={rows.length >= MAX_TARGETS}
          onClick={() => setRows([...rows, { key: randomUUID(), kind: "job", id: "" }])}
        >
          <PlusIcon aria-hidden />
          <T>Add</T>
        </Button>
      }
    >
      {rows.length > 0 ? (
        <div className="grid max-w-2xl gap-2 pb-3.5">
          {rows.map((row) => (
            <div key={row.key} className="flex items-center gap-2">
              <Select
                value={row.kind}
                onValueChange={(value) => {
                  if (TARGET_KINDS.includes(value as TargetKind)) {
                    save(updateRow(row.key, { kind: value as TargetKind }));
                  }
                }}
              >
                <SelectTrigger size="sm" className="w-32 shrink-0" aria-label={gt`Type`}>
                  <SelectValue>{(value: TargetKind) => m(KIND_LABELS[value])}</SelectValue>
                </SelectTrigger>
                <SelectPopup alignItemWithTrigger={false}>
                  {TARGET_KINDS.map((kind) => (
                    <SelectItem key={kind} value={kind}>
                      {m(KIND_LABELS[kind])}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
              <Input
                size="sm"
                className="min-w-0 flex-1"
                aria-label={gt`ID`}
                autoCapitalize="none"
                spellCheck={false}
                maxLength={MAX_LENGTH}
                placeholder={gt`ID`}
                value={row.id}
                onChange={(event) => setRows(updateRow(row.key, { id: event.target.value }))}
                onBlur={() => save(rows)}
              />
              <Button
                size="icon-xs"
                variant="ghost"
                aria-label={gt`Remove`}
                onClick={() => save(rows.filter((candidate) => candidate.key !== row.key))}
              >
                <Trash2Icon aria-hidden />
              </Button>
            </div>
          ))}
        </div>
      ) : null}
    </SettingsRow>
  );
}
