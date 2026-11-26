import { Card } from '../../components/ui/primitives';
import type { CategoryBreakdownPoint, DailyTrendPoint } from '../../types/api';
import { formatInteger, formatNumber } from '../../utils/format';

export function DailyTrendChart({
  data,
  volumeLabel,
}: {
  data: DailyTrendPoint[];
  volumeLabel: string;
}) {
  if (data.length === 0) {
    return (
      <Card className="p-5">
        <h3 className="text-sm font-semibold text-slate-900">Daily Transaction Trend</h3>
        <p className="mt-6 text-center text-sm text-slate-500">No daily transaction points in selected range.</p>
      </Card>
    );
  }

  const width = 560;
  const height = 180;
  const padX = 12;
  const padY = 16;
  const values = data.map((d) => Number(d.completed_volume) || 0);
  const maxVal = Math.max(...values, 1);

  const points = values.map((v, idx) => {
    const x =
      data.length === 1
        ? width / 2
        : padX + (idx / (data.length - 1)) * (width - padX * 2);
    const y = height - padY - (v / maxVal) * (height - padY * 2);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });

  return (
    <Card className="p-5">
      <div className="flex items-baseline justify-between gap-2">
        <h3 className="text-sm font-semibold text-slate-900">Daily Transaction Trend</h3>
        <span className="text-xs text-slate-500">{volumeLabel}</span>
      </div>
      <div className="mt-4">
        <svg viewBox={`0 0 ${width} ${height}`} className="h-44 w-full overflow-visible" aria-label="Daily transaction trend chart">
          <line x1={padX} y1={height - padY} x2={width - padX} y2={height - padY} stroke="#e2e8f0" strokeWidth="1" />
          <line x1={padX} y1={padY} x2={width - padX} y2={padY} stroke="#f1f5f9" strokeWidth="1" strokeDasharray="3 3" />
          <polyline
            fill="none"
            stroke="#2563eb"
            strokeWidth="2.2"
            strokeLinejoin="round"
            strokeLinecap="round"
            points={points.join(' ')}
          />
        </svg>
        <div className="mt-2 flex items-center justify-between text-xs text-slate-500">
          <span>{data[0].date}</span>
          <span>Peak: {formatNumber(maxVal)}</span>
          <span>{data[data.length - 1].date}</span>
        </div>
      </div>
    </Card>
  );
}

export function CategoryDistributionChart({
  data,
  unitLabel,
}: {
  data: CategoryBreakdownPoint[];
  unitLabel: string;
}) {
  if (data.length === 0) {
    return (
      <Card className="p-5">
        <h3 className="text-sm font-semibold text-slate-900">Transaction Category Distribution</h3>
        <p className="mt-6 text-center text-sm text-slate-500">No category data available.</p>
      </Card>
    );
  }

  const maxVol = Math.max(...data.map((d) => Number(d.completed_volume) || 0), 1);

  return (
    <Card className="p-5">
      <div className="flex items-baseline justify-between gap-2">
        <h3 className="text-sm font-semibold text-slate-900">Transaction Category Distribution</h3>
        <span className="text-xs text-slate-500">{unitLabel}</span>
      </div>
      <div className="mt-4 space-y-2.5">
        {data.map((item) => {
          const vol = Number(item.completed_volume) || 0;
          const pct = Math.max(2, Math.round((vol / maxVol) * 100));
          return (
            <div key={item.transaction_category} className="space-y-1">
              <div className="flex items-center justify-between text-xs">
                <span className="font-medium text-slate-700">{item.transaction_category}</span>
                <span className="text-slate-500">
                  {formatNumber(vol)} ({formatInteger(item.transaction_count)} txns)
                </span>
              </div>
              <div className="h-2 w-full rounded bg-slate-100">
                <div className="h-2 rounded bg-blue-600" style={{ width: `${pct}%` }} />
              </div>
            </div>
          );
        })}
      </div>
    </Card>
  );
}
