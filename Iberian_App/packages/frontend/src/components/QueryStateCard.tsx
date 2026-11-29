import { AlertCircle, RefreshCw } from 'lucide-react';
import type { ReactNode } from 'react';

interface QueryStateCardProps {
  isLoading: boolean;
  hasData: boolean;
  error: Error | undefined;
  onRetry?: () => void;
  skeletonHeightClass?: string;
  children: ReactNode;
}

export function QueryStateCard({
  isLoading,
  hasData,
  error,
  onRetry,
  skeletonHeightClass = 'h-72',
  children,
}: QueryStateCardProps) {
  if (error) {
    return (
      <div
        role="alert"
        className="flex flex-col items-start justify-between gap-300 rounded-xl border border-destructive/30 bg-card p-400 text-card-foreground"
      >
        <div className="flex items-start gap-300">
          <AlertCircle className="mt-0.5 shrink-0 text-destructive icon-size-300" />
          <div className="space-y-100">
            <p className="text-300 font-semibold text-foreground">
              Unable to load query data
            </p>
            <p className="text-200 text-muted-foreground">{error.message}</p>
          </div>
        </div>
        {onRetry && (
          <button
            type="button"
            onClick={onRetry}
            className="inline-flex items-center gap-200 rounded-lg border border-border bg-secondary px-300 py-100 text-200 font-medium text-secondary-foreground transition-colors hover:bg-hover focus-visible:outline-2 focus-visible:outline-ring"
          >
            <RefreshCw className="icon-size-100" />
            Retry
          </button>
        )}
      </div>
    );
  }

  if (isLoading && !hasData) {
    return (
      <div
        aria-busy="true"
        className={`${skeletonHeightClass} w-full animate-pulse rounded-xl border border-border bg-card/70 p-400`}
      >
        <div className="h-4 w-1/3 rounded-md bg-muted" />
        <div className="mt-400 h-3/4 w-full rounded-lg bg-muted/60" />
      </div>
    );
  }

  if (!hasData) {
    return (
      <div className="flex h-48 items-center justify-center rounded-xl border border-border bg-card p-400 text-center text-300 text-muted-foreground">
        No rows returned for this table.
      </div>
    );
  }

  return <>{children}</>;
}
