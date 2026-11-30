# Delta Signal Desk

A localhost market scanner built with FastAPI and React. It reads public Delta Exchange OHLC candles and calculates session VWAP, EMA 200, a user-selected EMA, and Supertrend locally. Optional live futures execution can be armed after a verified account connection, while the scanner is running, and after explicit risk acknowledgement and confirmation.

## Run locally

1. Python 3.10+ recommended. In a terminal at this folder, create a virtual environment, install `backend/requirements.txt`, then start the API:

   ```powershell
   py -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r backend/requirements.txt
   python -m uvicorn main:app --app-dir backend --host 127.0.0.1 --port 8000
   ```

2. In a second terminal:

   ```powershell
   cd frontend
   npm install
   npm run dev
   ```

3. Open the local address printed by Vite (normally `http://127.0.0.1:5173`). Choose a market environment, adjust the selected EMA and Supertrend settings, and start the scan. The scanner uses the selected environment for public candle requests. The default watchlist is a starting point; add or remove symbols to suit the selected Delta market.

## Credentials and connection state

Credentials are optional for scanning and are held only by the in-memory Tradehull client in the backend. They are never written to disk or sent to another service. Stop or disconnect the API session to clear them. Connecting verifies authenticated access to the account's positions. The market scanner itself uses public market data and does not require API credentials. Never paste credentials into a remotely hosted frontend.

## Signals

Signals are evaluated using the latest **completed candle**; the currently forming candle is excluded.

- **BUY:** candle close is above session VWAP, EMA 200, and the user-selected EMA, and Supertrend direction is **Bullish**.
- **SELL:** candle close is below session VWAP, EMA 200, and the user-selected EMA, and Supertrend direction is **Bearish**.
- **NEUTRAL:** any required condition is not met.

The selected EMA period and Supertrend ATR period/multiplier are configurable in the scanner. Session VWAP is calculated from volume-weighted typical prices for the UTC day. EMA values are calculated from candle closes, and Supertrend uses Wilder ATR. A signal may persist on consecutive completed candles while all its conditions remain true. Signal labels are informational and do not guarantee performance. Crypto derivatives carry substantial risk.

## Positions and automatic reversal

When connected, the Open Positions panel refreshes account positions and supports confirmed reduce-only market closes for one market or all open positions. The scanner shows recent order acceptance, rejection, skip, and close outcomes with the returned reason where available.

When Auto Execution is armed and an opposite signal appears for a symbol with an open position, the backend submits a reduce-only market order to close that position first. It then polls Delta's real-time position endpoint and submits the reverse-side entry only after Delta confirms the position size is zero. If the position is not confirmed flat within 15 seconds, automatic execution is disarmed and the reverse entry is not sent. A same-side signal while a position is open is skipped; duplicate entries are blocked while a previous entry or uncertain order is being verified.

## Execution safety

Automatic futures execution is off by default. It requires a verified trading connection, a running scanner, risk acknowledgement, and a separate arm confirmation. While armed, each new completed-candle Buy/Sell signal can place a market bracket order per symbol and candle, using the configured INR margin budget, contract quantity calculated from product specifications, leverage, and percentage stop/target. Before entry, the backend checks the available settlement wallet balance against an estimated margin, fees, and safety buffer. Orders include a stop-loss trigger and take-profit bracket; the backend verifies the returned order details before treating the bracket as verified.

Automated order submission in the current backend is restricted to Delta Exchange India Production. Market reference prices can differ from the eventual fill, and stop-market execution can slip in fast markets. Stopping the scanner or using close-all disarms execution. The close-all action calls Delta's positions-only close endpoint and leaves open orders in place. Successful orders are logged and trigger an audible browser chime. Live trading can lose money rapidly; verify behavior on testnet or with a safe non-live test setup where supported, and use minimum size while learning.

## References

- [Delta Exchange API documentation](https://docs.delta.exchange/)
- [Delta Exchange Python REST client](https://github.com/delta-exchange/python-rest-client/blob/master/README.md)
- [Tradehull Delta Exchange package on PyPI](https://pypi.org/project/Tradehull-Delta-Exchange/)
