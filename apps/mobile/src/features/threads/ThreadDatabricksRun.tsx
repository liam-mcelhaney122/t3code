import type { EnvironmentId } from "@t3tools/contracts";
import { turnItemNeedsDetailFetch } from "@t3tools/client-runtime/work-log/item-detail";
import {
  databricksToolOutput,
  databricksToolOutputText,
} from "@t3tools/client-runtime/work-log/databricks-tool-output";
import type { ThreadFeedEntry } from "@t3tools/client-runtime/work-log/thread-feed";
import { useGT, useMessages } from "gt-react-native";
import { Text as NativeText, View } from "react-native";

import { DatabricksLogo } from "../../components/DatabricksLogo";
import { AppText as Text } from "../../components/ui/AppText";
import { useTurnItemDetail } from "../../state/queries";

/** The last result of a Databricks run, kept in view after its turn folds. */
export function ThreadDatabricksRun(props: {
  readonly environmentId: EnvironmentId;
  readonly entry: Extract<ThreadFeedEntry, { type: "databricks-run" }>;
}) {
  const gt = useGT();
  const m = useMessages();
  const row = props.entry.projectedItem;
  const fetchesDetail = turnItemNeedsDetailFetch(row.item);
  const fetchedDetail = useTurnItemDetail(
    fetchesDetail ? { environmentId: props.environmentId, row } : null,
  );
  const item = fetchesDetail ? fetchedDetail.data?.item : row.item;
  const output = item ? databricksToolOutput(item) : undefined;
  const text = output
    ? databricksToolOutputText(output, m)
    : fetchedDetail.error
      ? gt`Couldn't load output: ${{ error: fetchedDetail.error }}`
      : fetchedDetail.data
        ? gt`Output is no longer available.`
        : gt`Loading output…`;
  return (
    <View className="my-2 min-w-0 gap-2 rounded-2xl border border-border bg-card px-3 py-3">
      <View className="min-w-0 flex-row items-center gap-2">
        <DatabricksLogo size={16} />
        <Text className="min-w-0 flex-1 font-t3-bold text-sm text-foreground" numberOfLines={1}>
          {
            // oxlint-disable-next-line t3code/no-untranslated-copy -- product name
            props.entry.name || "Databricks"
          }
        </Text>
      </View>
      {text ? (
        // Plain RN Text inherits the mono font; AppText would reset it to sans.
        <NativeText selectable className="font-mono text-2xs leading-normal text-foreground-muted">
          {text}
        </NativeText>
      ) : null}
    </View>
  );
}
