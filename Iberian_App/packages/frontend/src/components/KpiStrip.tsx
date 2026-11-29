import type { DataTable } from '@microsoft/fabric-visuals-core';

export interface KpiItem {
  label: string;
  field: string;
  format: 'number' | 'currency' | 'percent' | 'decimal';
  suffix?: string;
}

interface KpiStripProps {
  data: DataTable | undefined;
  isLoading: boolean;
  error: Error | undefined;
  items: readonly KpiItem[];
}

function formatValue(raw: unknown, format: KpiItem['format'], suffix?: string): string {
  if (raw === null || raw === undefined || typeof raw !== 'number' || Number.isNaN(raw)) {
    return '—';
  }
  let formatted: string;
  switch (format) {
    case 'currency':
      formatted = new Intl.NumberFormat('es-ES', {
        style: 'currency',
        currency: 'EUR',
        maximumFractionDigits: raw >= 1000 ? 0 : 2,
      }).format(raw);
      break;
    case 'percent':
      formatted = `${raw.toFixed(1)}%`;
      break;
    case 'decimal':
      formatted = new Intl.NumberFormat('es-ES', {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
      }).format(raw);
      break;
    case 'number':
    default:
      formatted = new Intl.NumberFormat('es-ES', {
        maximumFractionDigits: 0,
      }).format(raw);
      break;
  }
  return suffix ? `${formatted} ${suffix}` : formatted;
}

export function KpiStrip({ data, isLoading, error, items }: KpiStripProps) {
  if (error) {
    return null;
  }

  const row = data?.rows[0];

  return (
    <div className="grid grid-cols-2 gap-300 sm:grid-cols-3 lg:grid-cols-5">
      {items.map((item) => {
        const colIdx = data?.columns.findIndex((c) => c.name === item.field) ?? -1;
        const value = row && colIdx >= 0 ? row[colIdx] : undefined;

        return (
          <div
            key={item.field}
            className="flex flex-col justify-between gap-100 rounded-xl border border-border bg-card p-400 shadow-xs"
          >
            <span className="text-200 font-medium text-muted-foreground">
              {item.label}
            </span>
            {isLoading && !row ? (
              <div className="h-7 w-24 animate-pulse rounded-md bg-muted" />
            ) : (
              <span className="font-numeric text-600 font-semibold tracking-tight text-card-foreground tabular-nums">
                {formatValue(value, item.format, item.suffix)}
              </span>
            )}
          </div>
        );
      })}
    </div>
  );
}
