import type { VisualizationSpec } from '@microsoft/fabric-visuals';
import type { ColumnMetadataMap } from '@/lib/to-data-table';
import logisticsByCarrierRaw from './logistics-by-carrier.spec.json';
import logisticsByStatusRaw from './logistics-by-status.spec.json';
import logisticsKpisQuery from './logistics-kpis.dax?raw';
import logisticsByCarrierQuery from './logistics-by-carrier.dax?raw';
import logisticsByStatusQuery from './logistics-by-status.dax?raw';
import logisticsTableQuery from './logistics-table.dax?raw';

export const CONNECTION_NAME = 'iberian_gold';

export const logisticsKpisColumnMetadata: ColumnMetadataMap = {
  '[TotalShipments]': { name: 'TotalShipments', displayName: 'Total Shipments', format: '#,##0' },
  '[MeasuredShipments]': { name: 'MeasuredShipments', displayName: 'SLA Measured', format: '#,##0' },
  '[AvgOnTimePct]': { name: 'AvgOnTimePct', displayName: 'SLA On-Time %', format: '0.0"%"' },
  '[AvgDelayDays]': { name: 'AvgDelayDays', displayName: 'Avg Delay (Days)', format: '0.00' },
  '[AvgShippingCost]': { name: 'AvgShippingCost', displayName: 'Avg Shipping Cost', format: '€#,##0.00' },
};

export const logisticsByCarrierColumnMetadata: ColumnMetadataMap = {
  'gold_dm_logistics_sla[carrier]': { name: 'Carrier', displayName: 'Carrier' },
  '[TotalShipments]': { name: 'TotalShipments', displayName: 'Total Shipments', format: '#,##0' },
  '[AvgOnTimePct]': { name: 'AvgOnTimePct', displayName: 'SLA On-Time %', format: '0.0"%"' },
  '[AvgDelayDays]': { name: 'AvgDelayDays', displayName: 'Avg Delay (Days)', format: '0.00' },
  '[AvgShippingCost]': { name: 'AvgShippingCost', displayName: 'Avg Cost (€)', format: '€#,##0.00' },
};

export const logisticsByStatusColumnMetadata: ColumnMetadataMap = {
  'gold_dm_logistics_sla[delivery_status]': { name: 'DeliveryStatus', displayName: 'Delivery Status' },
  '[TotalShipments]': { name: 'TotalShipments', displayName: 'Total Shipments', format: '#,##0' },
  '[MeasuredShipments]': { name: 'MeasuredShipments', displayName: 'SLA Measured', format: '#,##0' },
  '[AvgDelayDays]': { name: 'AvgDelayDays', displayName: 'Avg Delay (Days)', format: '0.00' },
};

export const logisticsTableColumnMetadata: ColumnMetadataMap = {
  '[Carrier]': { name: 'Carrier', displayName: 'Carrier' },
  '[City]': { name: 'City', displayName: 'City' },
  '[DeliveryStatus]': { name: 'DeliveryStatus', displayName: 'Delivery Status' },
  '[TotalShipments]': { name: 'TotalShipments', displayName: 'Total Shipments', format: '#,##0' },
  '[MeasuredShipments]': { name: 'MeasuredShipments', displayName: 'SLA Measured', format: '#,##0' },
  '[OnTimePct]': { name: 'OnTimePct', displayName: 'SLA On-Time %', format: '0.0"%"' },
  '[AvgPromisedDays]': { name: 'AvgPromisedDays', displayName: 'Promised Days', format: '0.00' },
  '[AvgActualDays]': { name: 'AvgActualDays', displayName: 'Actual Days', format: '0.00' },
  '[AvgDelayDays]': { name: 'AvgDelayDays', displayName: 'Delay Days', format: '0.00' },
  '[AvgShippingCost]': { name: 'AvgShippingCost', displayName: 'Avg Shipping Cost', format: '€#,##0.00' },
};

export const logisticsByCarrierSpec = logisticsByCarrierRaw as unknown as VisualizationSpec;

export const logisticsByStatusSpec = logisticsByStatusRaw as unknown as VisualizationSpec;

export const logisticsQueries = {
  kpis: {
    connection: CONNECTION_NAME,
    query: logisticsKpisQuery,
    columnMetadata: logisticsKpisColumnMetadata,
  },
  byCarrier: {
    connection: CONNECTION_NAME,
    query: logisticsByCarrierQuery,
    columnMetadata: logisticsByCarrierColumnMetadata,
    vegaLiteSpec: logisticsByCarrierSpec,
  },
  byStatus: {
    connection: CONNECTION_NAME,
    query: logisticsByStatusQuery,
    columnMetadata: logisticsByStatusColumnMetadata,
    vegaLiteSpec: logisticsByStatusSpec,
  },
  table: {
    connection: CONNECTION_NAME,
    query: logisticsTableQuery,
    columnMetadata: logisticsTableColumnMetadata,
  },
};
