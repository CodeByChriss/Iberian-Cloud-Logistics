import type { VisualizationSpec } from '@microsoft/fabric-visuals';
import type { ColumnMetadataMap } from '@/lib/to-data-table';
import customerByRfmTierRaw from './customer-by-rfm-tier.spec.json';
import customerBySegmentRaw from './customer-by-segment.spec.json';
import customerKpisQuery from './customer-kpis.dax?raw';
import customerByRfmTierQuery from './customer-by-rfm-tier.dax?raw';
import customerBySegmentQuery from './customer-by-segment.dax?raw';
import customerTableQuery from './customer-table.dax?raw';

export const CONNECTION_NAME = 'iberian_gold';

export const customerKpisColumnMetadata: ColumnMetadataMap = {
  '[TotalCustomers]': { name: 'TotalCustomers', displayName: 'Total Customers', format: '#,##0' },
  '[TotalLTV]': { name: 'TotalLTV', displayName: 'Total LTV', format: '€#,##0.00' },
  '[AvgTicket]': { name: 'AvgTicket', displayName: 'Avg Ticket', format: '€#,##0.00' },
  '[AvgOnTimePct]': { name: 'AvgOnTimePct', displayName: 'On-Time Experience %', format: '0.0"%"' },
  '[AvgRecencyDays]': { name: 'AvgRecencyDays', displayName: 'Avg Recency (Days)', format: '0.0' },
};

export const customerByRfmTierColumnMetadata: ColumnMetadataMap = {
  'gold_dm_customer_360_rfm[rfm_tier]': { name: 'RfmTier', displayName: 'RFM Tier' },
  '[Customers]': { name: 'Customers', displayName: 'Customers', format: '#,##0' },
  '[TotalLTV]': { name: 'TotalLTV', displayName: 'Total LTV (€)', format: '€#,##0' },
  '[AvgTicket]': { name: 'AvgTicket', displayName: 'Avg Ticket (€)', format: '€#,##0.00' },
};

export const customerBySegmentColumnMetadata: ColumnMetadataMap = {
  'gold_dm_customer_360_rfm[segment]': { name: 'Segment', displayName: 'Segment' },
  '[Customers]': { name: 'Customers', displayName: 'Customers', format: '#,##0' },
  '[TotalLTV]': { name: 'TotalLTV', displayName: 'Total LTV (€)', format: '€#,##0' },
  '[AvgOnTimePct]': { name: 'AvgOnTimePct', displayName: 'On-Time Exp %', format: '0.0"%"' },
};

export const customerTableColumnMetadata: ColumnMetadataMap = {
  '[CustomerID]': { name: 'CustomerID', displayName: 'Customer ID' },
  '[FullName]': { name: 'FullName', displayName: 'Full Name' },
  '[City]': { name: 'City', displayName: 'City' },
  '[Segment]': { name: 'Segment', displayName: 'Segment' },
  '[RFMTier]': { name: 'RFMTier', displayName: 'RFM Tier' },
  '[Age]': { name: 'Age', displayName: 'Age', format: '#,##0' },
  '[FrequencyOrders]': { name: 'FrequencyOrders', displayName: 'Orders', format: '#,##0' },
  '[MonetaryLTV]': { name: 'MonetaryLTV', displayName: 'Monetary LTV', format: '€#,##0.00' },
  '[AvgTicket]': { name: 'AvgTicket', displayName: 'Avg Ticket', format: '€#,##0.00' },
  '[RecencyDays]': { name: 'RecencyDays', displayName: 'Recency (Days)', format: '#,##0' },
  '[OnTimeExperiencePct]': { name: 'OnTimeExperiencePct', displayName: 'On-Time Exp %', format: '0.0"%"' },
  '[LastOrderDate]': { name: 'LastOrderDate', displayName: 'Last Order Date', format: 'yyyy-MM-dd' },
};

export const customerByRfmTierSpec = customerByRfmTierRaw as unknown as VisualizationSpec;

export const customerBySegmentSpec = customerBySegmentRaw as unknown as VisualizationSpec;

export const customerQueries = {
  kpis: {
    connection: CONNECTION_NAME,
    query: customerKpisQuery,
    columnMetadata: customerKpisColumnMetadata,
  },
  byRfmTier: {
    connection: CONNECTION_NAME,
    query: customerByRfmTierQuery,
    columnMetadata: customerByRfmTierColumnMetadata,
    vegaLiteSpec: customerByRfmTierSpec,
  },
  bySegment: {
    connection: CONNECTION_NAME,
    query: customerBySegmentQuery,
    columnMetadata: customerBySegmentColumnMetadata,
    vegaLiteSpec: customerBySegmentSpec,
  },
  table: {
    connection: CONNECTION_NAME,
    query: customerTableQuery,
    columnMetadata: customerTableColumnMetadata,
  },
};
