import { BarChart3, Moon, Sun, Truck, Users } from 'lucide-react';
import { useState, type ComponentType } from 'react';
import { useTheme } from '@/hooks/theme.context';
import { cn } from '@/lib/utils';
import { Customer360Page } from '@/pages/Customer360Page';
import { LogisticsSlaPage } from '@/pages/LogisticsSlaPage';
import { SalesPerformancePage } from '@/pages/SalesPerformancePage';

type PageId = 'customer-360' | 'logistics-sla' | 'sales-performance';

interface PageDef {
  id: PageId;
  label: string;
  tableName: string;
  icon: ComponentType<{ className?: string }>;
}

const PAGES: readonly PageDef[] = [
  {
    id: 'customer-360',
    label: 'Customer 360 RFM',
    tableName: 'gold_dm_customer_360_rfm',
    icon: Users,
  },
  {
    id: 'logistics-sla',
    label: 'Logistics SLA',
    tableName: 'gold_dm_logistics_sla',
    icon: Truck,
  },
  {
    id: 'sales-performance',
    label: 'Sales Performance',
    tableName: 'gold_dm_sales_performance',
    icon: BarChart3,
  },
];

function App() {
  const [activePage, setActivePage] = useState<PageId>('customer-360');
  const { isDark, toggleTheme } = useTheme();

  return (
    <div className="min-h-screen bg-background text-foreground">
      <header className="sticky top-0 z-20 border-b border-border bg-card/95 backdrop-blur-sm">
        <div className="mx-auto flex max-w-[1440px] flex-wrap items-center justify-between gap-300 px-400 py-300 sm:px-600">
          <div className="flex items-center gap-300">
            <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-primary text-primary-foreground shadow-xs">
              <Truck className="icon-size-300" />
            </div>
            <div>
              <h1 className="font-heading text-400 font-bold tracking-tight text-foreground">
                Iberian Cloud Logistics
              </h1>
              <p className="text-100 font-medium text-muted-foreground">
                iberian-logistics · Iberian_Gold
              </p>
            </div>
          </div>

          <nav aria-label="Gold tables" className="flex flex-wrap items-center gap-200">
            {PAGES.map((page) => {
              const Icon = page.icon;
              const isActive = activePage === page.id;
              return (
                <button
                  key={page.id}
                  type="button"
                  onClick={() => setActivePage(page.id)}
                  aria-current={isActive ? 'page' : undefined}
                  className={cn(
                    'inline-flex items-center gap-200 rounded-lg px-300 py-200 text-[length:var(--text-300)] font-medium transition-colors focus-visible:outline-2 focus-visible:outline-ring',
                    isActive
                      ? 'bg-primary text-primary-foreground shadow-xs'
                      : 'bg-secondary text-secondary-foreground hover:bg-hover'
                  )}
                >
                  <Icon className="icon-size-200 shrink-0" />
                  <span>{page.label}</span>
                </button>
              );
            })}
          </nav>

          <button
            type="button"
            onClick={toggleTheme}
            aria-label={isDark ? 'Switch to light mode' : 'Switch to dark mode'}
            className="inline-flex h-9 w-9 items-center justify-center rounded-lg border border-border bg-secondary text-secondary-foreground transition-colors hover:bg-hover focus-visible:outline-2 focus-visible:outline-ring"
          >
            {isDark ? <Sun className="icon-size-200" /> : <Moon className="icon-size-200" />}
          </button>
        </div>
      </header>

      <main className="mx-auto max-w-[1440px] px-400 py-600 sm:px-600">
        {activePage === 'customer-360' && <Customer360Page />}
        {activePage === 'logistics-sla' && <LogisticsSlaPage />}
        {activePage === 'sales-performance' && <SalesPerformancePage />}
      </main>
    </div>
  );
}

export default App;
