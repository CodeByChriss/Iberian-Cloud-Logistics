import { DataGrid } from '@microsoft/fabric-datagrid';
import { VegaVisual, useCssTheme } from '@microsoft/fabric-visuals';
import { KpiStrip, type KpiItem } from '@/components/KpiStrip';
import { QueryStateCard } from '@/components/QueryStateCard';
import { useSemanticModelQuery } from '@/hooks/use-semantic-model-query';
import { toDataTable } from '@/lib/to-data-table';
import { logisticsQueries } from '@/queries/logistics-sla';

const LOGISTICS_KPI_ITEMS: readonly KpiItem[] = [
  { label: 'Total Shipments', field: 'TotalShipments', format: 'number' },
  { label: 'SLA Measured', field: 'MeasuredShipments', format: 'number' },
  { label: 'SLA On-Time %', field: 'AvgOnTimePct', format: 'percent' },
  { label: 'Avg Delay', field: 'AvgDelayDays', format: 'decimal', suffix: 'd' },
  { label: 'Avg Shipping Cost', field: 'AvgShippingCost', format: 'currency' },
];

export function LogisticsSlaPage() {
  const theme = useCssTheme();

  const kpisQuery = useSemanticModelQuery(logisticsQueries.kpis);
  const carrierQuery = useSemanticModelQuery(logisticsQueries.byCarrier);
  const statusQuery = useSemanticModelQuery(logisticsQueries.byStatus);
  const tableQuery = useSemanticModelQuery(logisticsQueries.table);

  const kpisTable =
    kpisQuery.data?.status === 'success'
      ? toDataTable(kpisQuery.data.table, logisticsQueries.kpis.columnMetadata)
      : undefined;

  const carrierTable =
    carrierQuery.data?.status === 'success'
      ? toDataTable(carrierQuery.data.table, logisticsQueries.byCarrier.columnMetadata)
      : undefined;

  const statusTable =
    statusQuery.data?.status === 'success'
      ? toDataTable(statusQuery.data.table, logisticsQueries.byStatus.columnMetadata)
      : undefined;

  const gridTable =
    tableQuery.data?.status === 'success'
      ? toDataTable(tableQuery.data.table, logisticsQueries.table.columnMetadata)
      : undefined;

  return (
    <section aria-label="Logistics SLA" className="space-y-500">
      <div className="flex flex-wrap items-baseline justify-between gap-200">
        <div>
          <h2 className="font-heading text-500 font-semibold text-foreground">
            Logistics SLA &amp; Carriers
          </h2>
          <p className="text-200 text-muted-foreground">
            Source table:{' '}
            <code className="rounded bg-muted px-100 py-0.5 font-monospace text-100 text-foreground">
              gold_dm_logistics_sla
            </code>
          </p>
        </div>
      </div>

      <KpiStrip
        data={kpisTable}
        isLoading={kpisQuery.isLoading}
        error={kpisQuery.error}
        items={LOGISTICS_KPI_ITEMS}
      />

      <div className="grid grid-cols-1 gap-400 lg:grid-cols-2">
        <QueryStateCard
          isLoading={carrierQuery.isLoading}
          hasData={Boolean(carrierTable && carrierTable.rows.length > 0)}
          error={carrierQuery.error}
          onRetry={() => void carrierQuery.refetch()}
        >
          {carrierTable && (
            <div className="h-80">
              <VegaVisual
                spec={logisticsQueries.byCarrier.vegaLiteSpec}
                data={carrierTable}
                theme={theme}
                header={{
                  title: 'SLA On-Time % by Carrier',
                  subtitle: 'Weighted sla_on_time_pct across measured shipments',
                }}
              />
            </div>
          )}
        </QueryStateCard>

        <QueryStateCard
          isLoading={statusQuery.isLoading}
          hasData={Boolean(statusTable && statusTable.rows.length > 0)}
          error={statusQuery.error}
          onRetry={() => void statusQuery.refetch()}
        >
          {statusTable && (
            <div className="h-80">
              <VegaVisual
                spec={logisticsQueries.byStatus.vegaLiteSpec}
                data={statusTable}
                theme={theme}
                header={{
                  title: 'Shipments by Delivery Status',
                  subtitle: 'Total shipments grouped by delivery_status',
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
                title: 'gold_dm_logistics_sla',
                subtitle: `${gridTable.rows.length.toLocaleString('es-ES')} carrier × city × status records`,
              }}
            />
          </div>
        )}
      </QueryStateCard>
    </section>
  );
}
