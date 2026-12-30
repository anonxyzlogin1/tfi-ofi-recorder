# tfi-ofi-recorder

Records Binance.US BTCUSDT trade-flow imbalance (TFI) and top-5 order-flow imbalance (OFI)
once a minute, running on GitHub Actions, and backtests the signal with costs.

## How it runs
- `record` workflow: one ~5h40m recording shift. Ten minutes before it ends it starts the next
  shift, so recording is continuous. Each shift commits `data/btc_tfi_ofi_<start>.csv`,
  `data/gaps_<start>.csv` and `data/log_<start>.txt` when it finishes.
- `watchdog` workflow: hourly; if no shift is running, it starts one.
- **To start:** Actions tab → `record` → Run workflow (once). The watchdog also starts it within the hour.
- **To stop:** Actions tab → disable `watchdog`, then disable `record` (and cancel the running shift).

## Backtest
`python merge_csv.py` joins the shift files into `data/merged.csv`, resolving the overlapping minutes.
The cost-inclusive backtest (`bt_flow.py`, deptho + manifoldbt) runs separately on that file.
Don't backtest until the merged file has data rows (more than the header).
Kill criteria: net profit after fees <= 0 → stop; walk-forward OOS Sharpe <= 0 → stop;
fewer than 300 trades → don't judge yet.
