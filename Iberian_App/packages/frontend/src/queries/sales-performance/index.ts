import type { VisualizationSpec } from '@microsoft/fabric-visuals';
import type { ColumnMetadataMap } from '@/lib/to-data-table';
import salesByMonthRaw from './sales-by-month.spec.json';
import salesByCategoryRaw from './sales-by-category.spec.json';
import salesKpisQuery from './sales-kpis.dax?raw';
import salesByMonthQuery from './sales-by-month.dax?raw';
import salesByCategoryQuery from './sales-by-category.dax?raw';
import salesTableQuery from './sales-table.dax?raw';

export const CONNECTION_NAME = 'iberian_gold';

export const salesKpisColumnMetadata: ColumnMetadataMap = {
  '[TotalGrossRevenue]': { name: 'TotalGrossRevenue', displayName: 'Gross Revenue', format: '€#,##0.00' },
  '[TotalBilledAmount]': { name: 'TotalBilledAmount', displayName: 'Billed Amount', format: '€#,##0.00' },
  '[TotalOrders]': { name: 'TotalOrders', displayName: 'Total Orders', format: '#,##0' },
  '[TotalUnitsSold]': { name: 'TotalUnitsSold', displayName: 'Units Sold', format: '#,##0' },
  '[AvgOrderTicket]': { name: 'AvgOrderTicket', displayName: 'Avg Order Ticket', format: '€#,##0.00' },
};

export const salesByMonthColumnMetadata: ColumnMetadataMap = {
  'gold_dm_sales_performance[year_month]': { name: 'YearMonth', displayName: 'Month' },
  '[GrossRevenue]': { name: 'GrossRevenue', displayName: 'Gross Revenue (€)', format: '€#,##0' },
  '[BilledAmount]': { name: 'BilledAmount', displayName: 'Billed Amount (€)', format: '€#,##0' },
  '[TotalOrders]': { name: 'TotalOrders', displayName: 'Orders', format: '#,##0' },
};

export const salesByCategoryColumnMetadata: ColumnMetadataMap = {
  'gold_dm_sales_performance[product_category]': { name: 'ProductCategory', displayName: 'Category' },
  '[GrossRevenue]': { name: 'GrossRevenue', displayName: 'Gross Revenue (€)', format: '€#,##0' },
  '[BilledAmount]': { name: 'BilledAmount', displayName: 'Billed Amount (€)', format: '€#,##0' },
  '[UnitsSold]': { name: 'UnitsSold', displayName: 'Units Sold', format: '#,##0' },
};

export const salesTableColumnMetadata: ColumnMetadataMap = {
  '[YearMonth]': { name: 'YearMonth', displayName: 'Year-Month' },
  '[City]': { name: 'City', displayName: 'City' },
  '[Segment]': { name: 'Segment', displayName: 'Segment' },
  '[ProductCategory]': { name: 'ProductCategory', displayName: 'Product Category' },
  '[TotalOrders]': { name: 'TotalOrders', displayName: 'Orders', format: '#,##0' },
  '[TotalUnitsSold]': { name: 'TotalUnitsSold', displayName: 'Units Sold', format: '#,##0' },
  '[TotalGrossRevenue]': { name: 'TotalGrossRevenue', displayName: 'Gross Revenue', format: '€#,##0.00' },
  '[TotalBilledAmount]': { name: 'TotalBilledAmount', displayName: 'Billed Amount', format: '€#,##0.00' },
  '[AvgOrderTicket]': { name: 'AvgOrderTicket', displayName: 'Avg Ticket', format: '€#,##0.00' },
};

export const salesByMonthSpec = salesByMonthRaw as unknown as VisualizationSpec;

export const salesByCategorySpec = salesByCategoryRaw as unknown as VisualizationSpec;

export const salesQueries = {
  kpis: {
    connection: CONNECTION_NAME,
    query: salesKpisQuery,
    columnMetadata: salesKpisColumnMetadata,
  },
  byMonth: {
    connection: CONNECTION_NAME,
    query: salesByMonthQuery,
    columnMetadata: salesByMonthColumnMetadata,
    vegaLiteSpec: salesByMonthSpec,
  },
  byCategory: {
    connection: CONNECTION_NAME,
    query: salesByCategoryQuery,
    columnMetadata: salesByCategoryColumnMetadata,
    vegaLiteSpec: salesByCategorySpec,
  },
  table: {
    connection: CONNECTION_NAME,
    query: salesTableQuery,
    columnMetadata: salesTableColumnMetadata,
  },
};
