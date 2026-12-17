import type { ScopedThreadRef } from "@t3tools/contracts";
import { CircleAlertIcon } from "lucide-react";
import type { ReactNode } from "react";

import { cn } from "../../lib/utils";
import { Alert, AlertDescription } from "../ui/alert";
import { resolveExternalWebLinkHref } from "./externalLinkContextMenu";
import { WebSearchResultLink } from "./WebSearchResultLink";

export const toolOutputMonoClassName =
  "font-mono text-(length:--font-size-code,var(--text-2xs)) leading-relaxed whitespace-pre-wrap break-words select-text";

const toolOutputSectionLabelClassName =
  "text-3xs font-medium tracking-wide text-muted-foreground/80 uppercase";

export type ToolOutputTone = "success" | "error" | "warning" | "info" | "muted";

const DOT_CLASS_NAME: Record<ToolOutputTone, string> = {
  success: "bg-success",
  error: "bg-destructive",
  warning: "bg-warning",
  info: "bg-info",
  muted: "bg-muted-foreground/50",
};

export function ToolOutputDot({
  tone,
  className,
}: {
  readonly tone: ToolOutputTone;
  readonly className?: string;
}) {
  return (
    <span
      aria-hidden
      className={cn("size-1.5 shrink-0 rounded-full", DOT_CLASS_NAME[tone], className)}
    />
  );
}

export function ToolOutputStatus(props: { readonly tone: ToolOutputTone; readonly label: string }) {
  return (
    <span className="inline-flex shrink-0 items-center gap-1.5 font-medium text-muted-foreground">
      <ToolOutputDot tone={props.tone} />
      {props.label}
    </span>
  );
}

export function ToolOutputHeader(props: {
  readonly children?: ReactNode;
  /** Sits before the link, outside the shrinking part. */
  readonly trailing?: ReactNode;
  readonly href: string | undefined;
  readonly linkLabel: ReactNode;
  readonly threadRef: ScopedThreadRef;
}) {
  const safeHref = resolveExternalWebLinkHref(props.href);
  if (!props.children && !props.trailing && !safeHref) return null;
  return (
    <div className="flex min-w-0 items-center gap-2">
      <div className="flex min-w-0 flex-1 items-center gap-2">{props.children}</div>
      {props.trailing}
      {safeHref ? (
        <WebSearchResultLink
          href={safeHref}
          threadRef={props.threadRef}
          className="shrink-0 font-normal text-muted-foreground hover:text-foreground"
        >
          {props.linkLabel}
        </WebSearchResultLink>
      ) : null}
    </div>
  );
}

export function ToolOutputSection(props: {
  readonly label?: ReactNode;
  readonly action?: ReactNode;
  readonly children: ReactNode;
}) {
  return (
    <section className="space-y-1">
      {props.label && props.action ? (
        <div className="flex min-w-0 items-center gap-2">
          <h4 className={cn("min-w-0 flex-1", toolOutputSectionLabelClassName)}>{props.label}</h4>
          {props.action}
        </div>
      ) : props.label ? (
        <h4 className={toolOutputSectionLabelClassName}>{props.label}</h4>
      ) : null}
      {props.children}
    </section>
  );
}

export function ToolOutputErrors({ items }: { readonly items: ReadonlyArray<string> }) {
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

export function ToolOutputEmpty({ children }: { readonly children: ReactNode }) {
  return <p className="text-muted-foreground italic">{children}</p>;
}
