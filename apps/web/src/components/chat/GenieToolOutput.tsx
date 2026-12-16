import type { ScopedThreadRef } from "@t3tools/contracts";
import type {
  GenieQueryColumn,
  GenieQueryItem,
  GenieResponseStatus,
  GenieToolOutput,
} from "@t3tools/client-runtime/work-log/genie-tool-output";
import { CircleAlertIcon } from "lucide-react";
import { T, Var, useGT } from "gt-react";
import type { ReactNode } from "react";
import { useFormattingLocale } from "~/i18n/I18nProvider";

import { cn } from "../../lib/utils";
import ChatMarkdown from "../ChatMarkdown";
import { Alert, AlertDescription } from "../ui/alert";
import { Badge } from "../ui/badge";
import { resolveExternalWebLinkHref } from "./externalLinkContextMenu";
import { fileToolResultFrameClassName } from "./FileToolResult";
import { MarkdownTable } from "./MarkdownTable";
import { WebSearchResultLink } from "./WebSearchResultLink";

const MAX_RENDERED_ROWS = 100;

const monoClassName =
  "font-mono text-(length:--font-size-code,var(--text-2xs)) leading-relaxed whitespace-pre-wrap break-words select-text";

const sectionLabelClassName =
  "text-3xs font-medium tracking-wide text-muted-foreground/80 uppercase";

const NUMERIC_TYPE =
  /^(?:tinyint|smallint|int|integer|bigint|long|short|byte|float|double|real|decimal|numeric)\b/i;

interface GenieContext {
  readonly threadRef: ScopedThreadRef;
  readonly cwd: string | undefined;
}

function statusDotClassName(status: GenieResponseStatus) {
  switch (status) {
    case "completed":
      return "bg-success";
    case "failed":
      return "bg-destructive";
    case "incomplete":
    case "pending_approval":
    case "cancellation_requested":
      return "bg-warning";
    case "in_progress":
      return "bg-info";
    case "unknown":
      return "bg-muted-foreground/50";
  }
}

function GenieStatus({ status }: { readonly status: GenieResponseStatus }) {
  const gt = useGT();
  const label = {
    in_progress: gt({ context: "Genie response status" })`In progress`,
    completed: gt({ context: "Genie response status" })`Completed`,
    incomplete: gt({ context: "Genie response status" })`Incomplete`,
    failed: gt({ context: "Genie response status" })`Failed`,
    pending_approval: gt({ context: "Genie response status" })`Pending approval`,
    cancellation_requested: gt({ context: "Genie response status" })`Cancellation requested`,
    unknown: gt({ context: "Genie response status" })`Unknown`,
  }[status];
  return (
    <span className="inline-flex shrink-0 items-center gap-1.5 font-medium text-muted-foreground">
      <span aria-hidden className={cn("size-1.5 rounded-full", statusDotClassName(status))} />
      {label}
    </span>
  );
}

function GenieHeader(props: {
  readonly children?: ReactNode;
  readonly deepLink: string | undefined;
  readonly threadRef: ScopedThreadRef;
}) {
  const safeHref = resolveExternalWebLinkHref(props.deepLink);
  if (!props.children && !safeHref) return null;
  return (
    <div className="flex min-w-0 items-center gap-2">
      <div className="flex min-w-0 flex-1 items-center gap-2">{props.children}</div>
      {safeHref ? (
        <WebSearchResultLink
          href={safeHref}
          threadRef={props.threadRef}
          className="shrink-0 font-normal text-muted-foreground hover:text-foreground"
        >
          <T>Open in Genie</T>
        </WebSearchResultLink>
      ) : null}
    </div>
  );
}

function GenieSection(props: { readonly label?: ReactNode; readonly children: ReactNode }) {
  return (
    <section className="space-y-1">
      {props.label ? <h4 className={sectionLabelClassName}>{props.label}</h4> : null}
      {props.children}
    </section>
  );
}

function GenieMarkdown({
  text,
  context,
}: {
  readonly text: string;
  readonly context: GenieContext;
}) {
  return (
    <ChatMarkdown
      text={text}
      cwd={context.cwd}
      threadRef={context.threadRef}
      className="genie-markdown text-xs leading-relaxed"
    />
  );
}

// A fence longer than any backtick run in the SQL keeps the block closed.
function sqlFence(sql: string) {
  const longestRun = Math.max(0, ...Array.from(sql.matchAll(/`+/g), (match) => match[0].length));
  const fence = "`".repeat(Math.max(3, longestRun + 1));
  return `${fence}sql\n${sql.trimEnd()}\n${fence}`;
}

function GenieQueries({
  items,
  context,
}: {
  readonly items: ReadonlyArray<GenieQueryItem>;
  readonly context: GenieContext;
}) {
  const queries = items.filter((query) => query.sql?.trim());
  if (queries.length === 0) return null;
  return (
    <GenieSection label={<T>SQL</T>}>
      {queries.map((query) => (
        <GenieMarkdown key={query.itemId} text={sqlFence(query.sql ?? "")} context={context} />
      ))}
    </GenieSection>
  );
}

function GenieSteps({ items }: { readonly items: ReadonlyArray<string> }) {
  if (items.length === 0) return null;
  return (
    <ol className="space-y-0.5 border-s border-border/70 ps-3 text-muted-foreground">
      {items.map((text, index) => (
        // oxlint-disable-next-line react/no-array-index-key -- steps can repeat
        <li key={`${index}:${text}`} className="wrap-anywhere">
          {text}
        </li>
      ))}
    </ol>
  );
}

function GenieErrors({ items }: { readonly items: ReadonlyArray<string> }) {
  if (items.length === 0) return null;
  return (
    <Alert variant="error" size="compact">
      <CircleAlertIcon />
      <AlertDescription>
        {items.map((text, index) => (
          // oxlint-disable-next-line react/no-array-index-key -- messages can repeat
          <p key={`${index}:${text}`} className="wrap-anywhere">
            {text}
          </p>
        ))}
      </AlertDescription>
    </Alert>
  );
}

function isNumericColumn(column: GenieQueryColumn | undefined) {
  return column?.typeText !== undefined && NUMERIC_TYPE.test(column.typeText);
}

type QueryResult = Extract<GenieToolOutput, { kind: "query-result" }>;

function GenieQueryResult({
  output,
  threadRef,
}: {
  readonly output: QueryResult;
  readonly threadRef: ScopedThreadRef;
}) {
  const formatCount = new Intl.NumberFormat(useFormattingLocale()).format;
  const rows = output.rows.slice(0, MAX_RENDERED_ROWS);
  const total = output.totalRowCount ?? output.rows.length;
  const partial = output.truncated || rows.length < total;
  return (
    <>
      <GenieHeader deepLink={output.deepLink} threadRef={threadRef}>
        <Badge size="sm" variant={output.ready ? "outline" : "warning"}>
          {output.statementState}
        </Badge>
        {partial ? (
          <span className="min-w-0 truncate text-muted-foreground">
            <T>
              Showing <Var>{formatCount(rows.length)}</Var> of <Var>{formatCount(total)}</Var> rows
            </T>
            {output.truncated ? (
              <>
                {" "}
                <T>(result truncated)</T>
              </>
            ) : null}
          </span>
        ) : output.columns.length > 0 ? (
          <span className="text-muted-foreground">
            <T>
              <Var>{formatCount(rows.length)}</Var> rows
            </T>
          </span>
        ) : null}
      </GenieHeader>
      {output.error ? <GenieErrors items={[output.error]} /> : null}
      {output.columns.length > 0 ? (
        <div className={cn("overflow-x-auto", fileToolResultFrameClassName)}>
          <MarkdownTable className="w-full border-collapse text-xs tabular-nums">
            <thead>
              <tr className="border-b border-border/70">
                {output.columns.map((column, index) => (
                  <th
                    // oxlint-disable-next-line react/no-array-index-key -- column names can repeat
                    key={`${index}:${column.name}`}
                    className={cn(
                      "px-2.5 py-1.5 align-bottom font-medium whitespace-nowrap text-foreground",
                      isNumericColumn(column) ? "text-end" : "text-start",
                    )}
                  >
                    {column.name}
                    {column.typeText ? (
                      <span className="ms-1.5 font-mono text-3xs font-normal text-muted-foreground/70 uppercase">
                        {column.typeText}
                      </span>
                    ) : null}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody className="bg-background/60">
              {rows.map((row, rowIndex) => (
                // oxlint-disable-next-line react/no-array-index-key -- rows have no identity besides position
                <tr key={rowIndex} className="border-b border-border/40 last:border-b-0">
                  {output.columns.map((column, columnIndex) => {
                    const value = row[columnIndex];
                    return (
                      <td
                        // oxlint-disable-next-line react/no-array-index-key -- cells have no identity besides position
                        key={`${columnIndex}:${column.name}`}
                        className={cn(
                          "max-w-96 px-2.5 py-1 align-top break-words text-foreground/90",
                          isNumericColumn(column) ? "text-end" : "text-start",
                        )}
                      >
                        {value === null || value === undefined ? (
                          <span className="text-muted-foreground/60 italic">NULL</span>
                        ) : (
                          value
                        )}
                      </td>
                    );
                  })}
                </tr>
              ))}
            </tbody>
          </MarkdownTable>
        </div>
      ) : null}
    </>
  );
}

function GenieEntryList(props: {
  readonly entries: ReadonlyArray<{
    readonly key: string;
    readonly title: string;
    readonly body?: string | undefined;
    readonly mono?: boolean;
    readonly badge?: string | undefined;
  }>;
}) {
  return (
    <ul className={cn("divide-y divide-border/60", fileToolResultFrameClassName)}>
      {props.entries.map((entry) => (
        <li key={entry.key} className="min-w-0 space-y-0.5 px-2.5 py-1.5">
          <div className="flex min-w-0 items-center gap-2">
            <p className="min-w-0 truncate font-medium text-foreground">{entry.title}</p>
            {entry.badge ? (
              <Badge size="sm" variant="outline">
                {entry.badge}
              </Badge>
            ) : null}
          </div>
          {entry.body ? (
            <p
              className={cn(
                "wrap-anywhere text-muted-foreground",
                entry.mono ? monoClassName : undefined,
              )}
            >
              {entry.body}
            </p>
          ) : null}
        </li>
      ))}
    </ul>
  );
}

function GenieEmpty({ children }: { readonly children: ReactNode }) {
  return <p className="text-muted-foreground italic">{children}</p>;
}

export function GenieToolOutputView(props: {
  readonly output: GenieToolOutput;
  readonly threadRef: ScopedThreadRef;
  readonly cwd: string | undefined;
}) {
  const { output } = props;
  const context = { threadRef: props.threadRef, cwd: props.cwd };
  const deepLink =
    "deepLink" in output && output.kind !== "query-result" ? output.deepLink : undefined;
  const status = output.kind === "ask" || output.kind === "response" ? output.status : undefined;
  return (
    <div className="space-y-2 font-sans text-xs text-foreground" data-genie-output={output.kind}>
      <GenieHeader deepLink={deepLink} threadRef={props.threadRef}>
        {status ? <GenieStatus status={status} /> : null}
      </GenieHeader>

      {output.kind === "ask" && output.question ? (
        <p className="wrap-anywhere text-foreground/90">{output.question}</p>
      ) : null}

      {output.kind === "response" ? (
        <>
          <GenieSteps items={output.progressSteps} />
          {output.finalAnswer ? (
            <div className={cn("px-3 py-2", fileToolResultFrameClassName)}>
              <GenieMarkdown text={output.finalAnswer} context={context} />
            </div>
          ) : null}
          <GenieQueries items={output.queryItems} context={context} />
        </>
      ) : null}

      {output.kind === "query-result" ? (
        <GenieQueryResult output={output} threadRef={props.threadRef} />
      ) : null}

      {output.kind === "cancel" ? (
        <GenieEmpty>
          <T>Cancellation requested.</T>
        </GenieEmpty>
      ) : null}

      {output.kind === "ontology-search" ? (
        <>
          {output.pages.length > 0 ? (
            <GenieSection label={<T>Pages</T>}>
              <GenieEntryList
                entries={output.pages.map((page) => ({
                  key: page.name,
                  title: page.displayName ?? page.name,
                  body: page.description,
                  badge: page.state === "DRAFT" ? page.state.toLowerCase() : undefined,
                }))}
              />
            </GenieSection>
          ) : null}
          {output.snippets.length > 0 ? (
            <GenieSection label={<T>Snippets</T>}>
              <GenieEntryList
                entries={output.snippets.map((snippet) => ({
                  key: snippet.id,
                  title: snippet.headline ?? snippet.id,
                  body: snippet.text,
                  mono: snippet.type === "metric_definition" || snippet.type === "join_hint",
                }))}
              />
            </GenieSection>
          ) : null}
          {output.pages.length === 0 && output.snippets.length === 0 ? (
            <GenieEmpty>
              <T>No results.</T>
            </GenieEmpty>
          ) : null}
          <GenieErrors items={output.errors} />
        </>
      ) : null}

      {output.kind === "ontology-domains" ? (
        output.domains.length > 0 ? (
          <GenieEntryList
            entries={output.domains.map((domain) => ({
              key: domain.name,
              title: domain.displayName,
              body: domain.description,
            }))}
          />
        ) : (
          <GenieEmpty>
            <T>No domains.</T>
          </GenieEmpty>
        )
      ) : null}

      {output.kind === "ontology-asset" ? (
        <>
          <p className="flex min-w-0 items-center gap-2">
            <Badge size="sm" variant="outline">
              {output.assetType.toLowerCase()}
            </Badge>
            <span className={cn("min-w-0 truncate text-muted-foreground", monoClassName)}>
              {output.assetId}
            </span>
          </p>
          {output.content ? (
            <div className={cn("px-3 py-2", fileToolResultFrameClassName)}>
              <GenieMarkdown text={output.content} context={context} />
            </div>
          ) : null}
        </>
      ) : null}

      {output.kind === "ontology-page-created" ? (
        <>
          {output.page ? (
            <p className="text-foreground/90">
              <T>
                Created page <Var>{output.page.displayName ?? output.page.name}</Var>
              </T>
            </p>
          ) : null}
          <GenieErrors items={output.linkErrors} />
        </>
      ) : null}

      {output.kind === "ontology-feedback" ? (
        output.accepted ? (
          <GenieEmpty>
            <T>Feedback submitted.</T>
          </GenieEmpty>
        ) : (
          <Alert variant="error" size="compact">
            <CircleAlertIcon />
            <AlertDescription>
              <T>Feedback was not accepted.</T>
            </AlertDescription>
          </Alert>
        )
      ) : null}

      {output.kind === "error" ? <GenieErrors items={[output.message]} /> : null}
    </div>
  );
}
