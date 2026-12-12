# Sandstorm Dashboard

A responsive, dark command-center interface for Sandstorm's read-only Ethereum observer.

## Preview

Open `index.html` in a browser or serve this folder with any static web server.

## Data integrity

The current charts and summary cards are intentionally labelled as demo/illustrative. The interface does not invent live chain metrics. The `window.SandstormDashboard` bridge exposes `addObservedTransaction(hash)` and `setObserverStatus(connected)` for a future authenticated telemetry connection.

No wallet connection, signing, or transaction submission is implemented in this UI.
