import { DataGrid } from '@microsoft/fabric-datagrid';
import { VegaVisual, useCssTheme } from '@microsoft/fabric-visuals';
import { KpiStrip, type KpiItem } from '@/components/KpiStrip';
import { QueryStateCard } from '@/components/QueryStateCard';
import { useSemanticModelQuery } from '@/hooks/use-semantic-model-query';
import { toDataTable } from '@/lib/to-data-table';
import { salesQueries } from '@/queries/sales-performance';

const SALES_KPI_ITEMS: readonly KpiItem[] = [
  { label: 'Gross Revenue', field: 'TotalGrossRevenue', format: 'currency' },
  { label: 'Billed Amount', field: 'TotalBilledAmount', format: 'currency' },
  { label: 'Total Orders', field: 'TotalOrders', format: 'number' },
  { label: 'Units Sold', field: 'TotalUnitsSold', format: 'number' },
  { label: 'Avg Order Ticket', field: 'AvgOrderTicket', format: 'currency' },
];

export function SalesPerformancePage() {
  const theme = useCssTheme();

  const kpisQuery = useSemanticModelQuery(salesQueries.kpis);
  const monthQuery = useSemanticModelQuery(salesQueries.byMonth);
  const categoryQuery = useSemanticModelQuery(salesQueries.byCategory);
  const tableQuery = useSemanticModelQuery(salesQueries.table);

  const kpisTable =
    kpisQuery.data?.status === 'success'
      ? toDataTable(kpisQuery.data.table, salesQueries.kpis.columnMetadata)
      : undefined;

  const monthTable =
    monthQuery.data?.status === 'success'
      ? toDataTable(monthQuery.data.table, salesQueries.byMonth.columnMetadata)
      : undefined;

  const categoryTable =
    categoryQuery.data?.status === 'success'
      ? toDataTable(categoryQuery.data.table, salesQueries.byCategory.columnMetadata)
      : undefined;

  const gridTable =
    tableQuery.data?.status === 'success'
      ? toDataTable(tableQuery.data.table, salesQueries.table.columnMetadata)
      : undefined;

  return (
    <section aria-label="Sales Performance" className="space-y-500">
      <div className="flex flex-wrap items-baseline justify-between gap-200">
        <div>
          <h2 className="font-heading text-500 font-semibold text-foreground">
            Sales Performance
          </h2>
          <p className="text-200 text-muted-foreground">
            Source table:{' '}
            <code className="rounded bg-muted px-100 py-0.5 font-monospace text-100 text-foreground">
              gold_dm_sales_performance
            </code>
          </p>
        </div>
      </div>

      <KpiStrip
        data={kpisTable}
        isLoading={kpisQuery.isLoading}
        error={kpisQuery.error}
        items={SALES_KPI_ITEMS}
      />

      <div className="grid grid-cols-1 gap-400 lg:grid-cols-2">
        <QueryStateCard
          isLoading={monthQuery.isLoading}
          hasData={Boolean(monthTable && monthTable.rows.length > 0)}
          error={monthQuery.error}
          onRetry={() => void monthQuery.refetch()}
        >
          {monthTable && (
            <div className="h-80">
              <VegaVisual
                spec={salesQueries.byMonth.vegaLiteSpec}
                data={monthTable}
                theme={theme}
                header={{
                  title: 'Monthly Gross Revenue Trend',
                  subtitle: 'total_gross_revenue by year_month',
                }}
              />
            </div>
          )}
        </QueryStateCard>

        <QueryStateCard
          isLoading={categoryQuery.isLoading}
          hasData={Boolean(categoryTable && categoryTable.rows.length > 0)}
          error={categoryQuery.error}
          onRetry={() => void categoryQuery.refetch()}
        >
          {categoryTable && (
            <div className="h-80">
              <VegaVisual
                spec={salesQueries.byCategory.vegaLiteSpec}
                data={categoryTable}
                theme={theme}
                header={{
                  title: 'Gross Revenue by Product Category',
                  subtitle: 'total_gross_revenue grouped by product_category',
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
                title: 'gold_dm_sales_performance',
                subtitle: `Showing top ${gridTable.rows.length.toLocaleString('es-ES')} records ordered by month and revenue`,
              }}
            />
          </div>
        )}
      </QueryStateCard>
    </section>
  );
}
