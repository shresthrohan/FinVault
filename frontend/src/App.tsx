import { useState } from 'react';
import { Activity, Database, LayoutDashboard, ShieldCheck } from 'lucide-react';
import { DataExplorerPage } from './pages/DataExplorer/DataExplorerPage';
import { DataQualityPage } from './pages/DataQuality/DataQualityPage';
import { OverviewPage } from './pages/Overview/OverviewPage';
import { PipelinesPage } from './pages/Pipelines/PipelinesPage';

type NavSection = 'overview' | 'pipelines' | 'data-quality' | 'data-explorer';

const NAV_ITEMS: Array<{ id: NavSection; label: string; icon: typeof LayoutDashboard }> = [
  { id: 'overview', label: 'Overview', icon: LayoutDashboard },
  { id: 'pipelines', label: 'Pipelines', icon: Activity },
  { id: 'data-quality', label: 'Data Quality', icon: ShieldCheck },
  { id: 'data-explorer', label: 'Data Explorer', icon: Database },
];

export function App() {
  const [section, setSection] = useState<NavSection>('overview');

  return (
    <div className="min-h-screen bg-slate-50 text-slate-900">
      <header className="border-b border-slate-200 bg-white">
        <div className="mx-auto flex max-w-7xl flex-col gap-3 px-4 py-3 sm:flex-row sm:items-center sm:justify-between sm:px-6">
          <div className="flex items-center gap-3">
            <div className="flex h-8 w-8 items-center justify-center rounded-md bg-blue-600 text-sm font-bold text-white">
              FV
            </div>
            <div>
              <span className="text-base font-semibold tracking-tight text-slate-900">FinVault</span>
              <span className="ml-2 text-xs text-slate-500">Financial Data Warehouse</span>
            </div>
          </div>

          <nav className="flex flex-wrap gap-1" aria-label="Primary Navigation">
            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              const active = section === item.id;
              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => setSection(item.id)}
                  className={`inline-flex items-center gap-1.5 rounded-md px-3 py-1.5 text-sm font-medium transition-colors ${
                    active
                      ? 'bg-blue-50 text-blue-700'
                      : 'text-slate-600 hover:bg-slate-100 hover:text-slate-900'
                  }`}
                >
                  <Icon className="h-4 w-4" />
                  {item.label}
                </button>
              );
            })}
          </nav>
        </div>
      </header>

      <main className="mx-auto max-w-7xl px-4 py-6 sm:px-6">
        {section === 'overview' && <OverviewPage />}
        {section === 'pipelines' && <PipelinesPage />}
        {section === 'data-quality' && <DataQualityPage />}
        {section === 'data-explorer' && <DataExplorerPage />}
      </main>
    </div>
  );
}

export default App;
