import { DataGrid } from '@microsoft/fabric-datagrid';
import { VegaVisual, useCssTheme } from '@microsoft/fabric-visuals';
import { KpiStrip, type KpiItem } from '@/components/KpiStrip';
import { QueryStateCard } from '@/components/QueryStateCard';
import { useSemanticModelQuery } from '@/hooks/use-semantic-model-query';
import { toDataTable } from '@/lib/to-data-table';
import { customerQueries } from '@/queries/customer-360';

const CUSTOMER_KPI_ITEMS: readonly KpiItem[] = [
  { label: 'Total Customers', field: 'TotalCustomers', format: 'number' },
  { label: 'Total Monetary LTV', field: 'TotalLTV', format: 'currency' },
  { label: 'Average Ticket', field: 'AvgTicket', format: 'currency' },
  { label: 'On-Time Experience', field: 'AvgOnTimePct', format: 'percent' },
  { label: 'Avg Recency', field: 'AvgRecencyDays', format: 'decimal', suffix: 'd' },
];

export function Customer360Page() {
  const theme = useCssTheme();

  const kpisQuery = useSemanticModelQuery(customerQueries.kpis);
  const rfmQuery = useSemanticModelQuery(customerQueries.byRfmTier);
  const segmentQuery = useSemanticModelQuery(customerQueries.bySegment);
  const tableQuery = useSemanticModelQuery(customerQueries.table);

  const kpisTable =
    kpisQuery.data?.status === 'success'
      ? toDataTable(kpisQuery.data.table, customerQueries.kpis.columnMetadata)
      : undefined;

  const rfmTable =
    rfmQuery.data?.status === 'success'
      ? toDataTable(rfmQuery.data.table, customerQueries.byRfmTier.columnMetadata)
      : undefined;

  const segmentTable =
    segmentQuery.data?.status === 'success'
      ? toDataTable(segmentQuery.data.table, customerQueries.bySegment.columnMetadata)
      : undefined;

  const gridTable =
    tableQuery.data?.status === 'success'
      ? toDataTable(tableQuery.data.table, customerQueries.table.columnMetadata)
      : undefined;

  return (
    <section aria-label="Customer 360 RFM" className="space-y-500">
      <div className="flex flex-wrap items-baseline justify-between gap-200">
        <div>
          <h2 className="font-heading text-500 font-semibold text-foreground">
            Customer 360 &amp; RFM
          </h2>
          <p className="text-200 text-muted-foreground">
            Source table:{' '}
            <code className="rounded bg-muted px-100 py-0.5 font-monospace text-100 text-foreground">
              gold_dm_customer_360_rfm
            </code>
          </p>
        </div>
      </div>

      <KpiStrip
        data={kpisTable}
        isLoading={kpisQuery.isLoading}
        error={kpisQuery.error}
        items={CUSTOMER_KPI_ITEMS}
      />

      <div className="grid grid-cols-1 gap-400 lg:grid-cols-2">
        <QueryStateCard
          isLoading={rfmQuery.isLoading}
          hasData={Boolean(rfmTable && rfmTable.rows.length > 0)}
          error={rfmQuery.error}
          onRetry={() => void rfmQuery.refetch()}
        >
          {rfmTable && (
            <div className="h-80">
              <VegaVisual
                spec={customerQueries.byRfmTier.vegaLiteSpec}
                data={rfmTable}
                theme={theme}
                header={{
                  title: 'Lifetime Value by RFM Tier',
                  subtitle: 'Total monetary_ltv grouped by rfm_tier',
                }}
              />
            </div>
          )}
        </QueryStateCard>

        <QueryStateCard
          isLoading={segmentQuery.isLoading}
          hasData={Boolean(segmentTable && segmentTable.rows.length > 0)}
          error={segmentQuery.error}
          onRetry={() => void segmentQuery.refetch()}
        >
          {segmentTable && (
            <div className="h-80">
              <VegaVisual
                spec={customerQueries.bySegment.vegaLiteSpec}
                data={segmentTable}
                theme={theme}
                header={{
                  title: 'Customers by Segment',
                  subtitle: 'Customer count grouped by segment',
                }}
              />
            </div>
          )}
        </QueryStateCard>
      </div>

      <QueryStateCard
        isLoading={tableQuery.isLoading}
        hasData={Boolean(gridTable && gridTable.rows.length > 0)}
        error={tableQuery.error}
        onRetry={() => void tableQuery.refetch()}
        skeletonHeightClass="h-[460px]"
      >
        {gridTable && (
          <div className="h-[460px]">
            <DataGrid
              data={gridTable}
              theme={theme}
              header={{
                title: 'gold_dm_customer_360_rfm',
                subtitle: `Showing top ${gridTable.rows.length.toLocaleString('es-ES')} customers ordered by Monetary LTV`,
              }}
            />
          </div>
        )}
      </QueryStateCard>
    </section>
  );
}
