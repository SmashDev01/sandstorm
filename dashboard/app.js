let lastOpportunityEvaluationAt = 0;
let cachedOpportunityEvaluations = [];

function parseRawAmount(value) {
  try {
    const amount = BigInt(value);
    return amount > 0n && amount <= ((1n << 128n) - 1n) ? amount.toString() : null;
  } catch {
    return null;
  }
}

function formatTokenUnits(raw, decimals) {
  try {
    const value = BigInt(raw);
    const negative = value < 0n;
    const absolute = negative ? -value : value;
    const scale = 10n ** BigInt(Math.max(0, Math.min(36, Number(decimals) || 0)));
    const whole = absolute / scale;
    const fraction = (absolute % scale).toString().padStart(Number(decimals) || 0, "0").slice(0, 6).replace(/0+$/, "");
    return (negative ? "-" : "") + whole.toLocaleString() + (fraction ? "." + fraction : "");
  } catch {
    return raw;
  }
}

async function evaluateOpportunityCandidates(candidates, pools, v3Pools) {
  if (Date.now() - lastOpportunityEvaluationAt < 15000) return cachedOpportunityEvaluations;
  lastOpportunityEvaluationAt = Date.now();
  const samePair = (pool, tokenIn, tokenOut) => {
    const a = String(pool.token0 || pool.token_in || "").toLowerCase();
    const b = String(pool.token1 || pool.token_out || "").toLowerCase();
    const x = String(tokenIn).toLowerCase();
    const y = String(tokenOut).toLowerCase();
    return (a === x && b === y) || (a === y && b === x);
  };
  const hasMarketRoute = (tokenIn, tokenOut) => {
    const v2Matches = pools.filter(pool => samePair(pool, tokenIn, tokenOut));
    const v3Matches = v3Pools.filter(pool => samePair(pool, tokenIn, tokenOut)
      && BigInt(pool.liquidity || "0") > 0n);
    return (v2Matches.length > 0 && v3Matches.length > 0)
      || new Set(v3Matches.map(pool => String(pool.pool_address || "").toLowerCase())).size >= 2;
  };

  // Market-driven baseline simulations do not wait for a pending swap.
  // 0.1 WETH is a fixed read-only test size, not an execution instruction.
  const weth = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2";
  const marketTests = [
    { token_in: weth, token_out: "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", amount_in: "100000000000000000", source: "market baseline · WETH/USDC" },
    { token_in: weth, token_out: "0xdac17f958d2ee523a2206206994597c13d831ec7", amount_in: "100000000000000000", source: "market baseline · WETH/USDT" }
  ].filter(test => hasMarketRoute(test.token_in, test.token_out));

  const pendingTests = candidates.filter(candidate => {
    const decoded = candidate && candidate.decoded_swap;
    return decoded && decoded.amount_semantics === "exact_input"
      && Array.isArray(decoded.token_path) && decoded.token_path.length === 2
      && parseRawAmount(decoded.amount_specified)
      && hasMarketRoute(decoded.token_path[0], decoded.token_path[1]);
  }).slice(0, 6).map(candidate => ({
    token_in: candidate.decoded_swap.token_path[0],
    token_out: candidate.decoded_swap.token_path[1],
    amount_in: parseRawAmount(candidate.decoded_swap.amount_specified),
    source: "pending transaction",
    hash: candidate.hash
  }));

  const tests = [...marketTests, ...pendingTests];
  const results = await Promise.all(tests.map(async test => {
    try {
      const response = await fetch("/api/arbitrage/simulate", {
        method: "POST",
        headers: { "content-type": "application/json" },
        cache: "no-store",
        body: JSON.stringify({
          token_in: test.token_in,
          token_out: test.token_out,
          amount_in: test.amount_in,
          v2_fee_bps: 30
        })
      });
      const responseText = await response.text();
      let payload;
      try { payload = JSON.parse(responseText); } catch { payload = responseText; }
      if (!response.ok) {
        const message = payload && typeof payload === "object"
          ? (payload.error || payload.message || responseText)
          : String(payload || "No fresh cross-venue route");
        return { hash: test.hash, token_in: test.token_in, source: test.source, error: message };
      }
      if (!payload || typeof payload !== "object") {
        return { hash: test.hash, token_in: test.token_in, source: test.source, error: "Evaluator returned an unreadable response" };
      }
      return { hash: test.hash, token_in: test.token_in, source: test.source, ...payload };
    } catch (error) {
      return { hash: test.hash, token_in: test.token_in, source: test.source, error: "Evaluator request failed" };
    }
  }));
  cachedOpportunityEvaluations = results;
  return results;
}

const clock = document.getElementById("clock");
const txFeed = document.getElementById("tx-feed");
const feedCount = document.getElementById("feed-count");
const pauseButton = document.getElementById("pause-feed");
let paused = false;
let eventCount = 0;

function updateClock() {
  clock.textContent = new Intl.DateTimeFormat(undefined, {
    hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false
  }).format(new Date());
}
updateClock();
setInterval(updateClock, 1000);

pauseButton.addEventListener("click", () => {
  paused = !paused;
  pauseButton.textContent = paused ? "▶ RESUME FEED" : "Ⅱ PAUSE FEED";
  pauseButton.setAttribute("aria-pressed", String(paused));
});

document.querySelectorAll(".range").forEach(button => {
  button.addEventListener("click", () => {
    document.querySelectorAll(".range").forEach(item => item.classList.remove("active"));
    button.classList.add("active");
    // Chart is illustrative until a real telemetry endpoint is connected.
    document.querySelector(".chart-legend .muted").textContent =
      `Illustrative ${button.dataset.range} view · not live data`;
  });
});

function addObservedTransaction(hash, observedAt = new Date()) {
  if (paused || typeof hash !== "string" || !/^0x[a-fA-F0-9]{64}$/.test(hash)) return;
  const empty = txFeed.querySelector(".empty-row");
  if (empty) empty.remove();
  const row = document.createElement("tr");
  const hashCell = document.createElement("td");
  hashCell.className = "hash-cell";
  hashCell.textContent = hash.slice(0, 12) + "…" + hash.slice(-8);
  const typeCell = document.createElement("td");
  typeCell.textContent = "Pending · unclassified";
  const timeCell = document.createElement("td");
  timeCell.textContent = observedAt.toLocaleTimeString();
  const statusCell = document.createElement("td");
  statusCell.textContent = "Observed";
  const actionCell = document.createElement("td");
  actionCell.textContent = "—";
  row.append(hashCell, typeCell, timeCell, statusCell, actionCell);
  txFeed.prepend(row);
  while (txFeed.children.length > 8) txFeed.lastElementChild.remove();
  eventCount++;
  feedCount.textContent = eventCount + " EVENTS";
}

window.SandstormDashboard = Object.freeze({
  addObservedTransaction,
  setObserverStatus(connected) {
    const label = document.querySelector(".network-pill");
    label.innerHTML = connected
      ? '<span class="pulse"></span> RPC CONNECTED'
      : '<span class="pulse amber"></span> RPC DISCONNECTED';
  }
});


const compareForm = document.getElementById("compare-form");
if (compareForm) {
  const compareButton = document.getElementById("compare-submit");
  const compareMessage = document.getElementById("compare-message");
  const compareResults = document.getElementById("compare-results");

  const pairPicker = document.getElementById("compare-pair");
  const tokenInInput = document.getElementById("compare-token-in");
  const tokenOutInput = document.getElementById("compare-token-out");

  async function loadDiscoveredPairs() {
    if (!pairPicker) return;
    try {
      const [v2Response, v3Response] = await Promise.all([
        fetch("/api/pools", { cache: "no-store" }),
        fetch("/api/pools/v3", { cache: "no-store" })
      ]);
      if (!v2Response.ok || !v3Response.ok) throw new Error("Pool discovery API unavailable");
      const [v2Pools, v3Pools] = await Promise.all([v2Response.json(), v3Response.json()]);
      const now = Math.floor(Date.now() / 1000);
      const pairs = new Map();
      const remember = (tokenA, tokenB, pool, venue) => {
        if (!tokenA || !tokenB || tokenA.toLowerCase() === tokenB.toLowerCase()) return;
        const key = [tokenA.toLowerCase(), tokenB.toLowerCase()].sort().join(":");
        const entry = pairs.get(key) || { tokenIn: tokenA, tokenOut: tokenB, v2: false, v3: false, newest: 0 };
        entry[venue] = true;
        entry.newest = Math.max(entry.newest, Number(pool.observed_at_unix_secs) || 0);
        pairs.set(key, entry);
      };
      v2Pools.filter(pool => Number.isFinite(pool.observed_at_unix_secs)
        && now - pool.observed_at_unix_secs <= 120)
        .forEach(pool => remember(pool.token_in, pool.token_out, pool, "v2"));
      v3Pools.filter(pool => Number.isFinite(pool.observed_at_unix_secs)
        && now - pool.observed_at_unix_secs <= 120
        && BigInt(pool.liquidity || "0") > 0n)
        .forEach(pool => remember(pool.token0, pool.token1, pool, "v3"));
      pairPicker.replaceChildren();
      const placeholder = document.createElement("option");
      placeholder.value = "";
      placeholder.textContent = pairs.size ? "Choose a recently observed pair…" : "No fresh V2 or V3 pairs discovered";
      pairPicker.append(placeholder);
      [...pairs.values()].sort((a,b) => b.newest - a.newest).forEach(pair => {
        const option = document.createElement("option");
        option.value = JSON.stringify([pair.tokenIn, pair.tokenOut]);
        const venues = pair.v2 && pair.v3 ? "V2 + V3" : pair.v3 ? "V3 only" : "V2 only";
        option.textContent = pair.tokenIn.slice(0, 8) + "…" + pair.tokenIn.slice(-5) + " / "
          + pair.tokenOut.slice(0, 8) + "…" + pair.tokenOut.slice(-5) + " · " + venues;
        pairPicker.append(option);
      });
      compareMessage.textContent = pairs.size
        ? "Fresh V2 and V3 pairs loaded. V3-only pairs are now selectable too."
        : "No fresh pool observations yet. The observer must discover a swap for a pair first.";
    } catch (error) {
      pairPicker.replaceChildren();
      const option = document.createElement("option");
      option.value = "";
      option.textContent = "Could not load discovered pairs";
      pairPicker.append(option);
      compareMessage.textContent = error.message || "Could not load discovered pools.";
    }
  }
  if (pairPicker) {
    pairPicker.addEventListener("change", () => {
      if (!pairPicker.value) return;
      try {
        const [tokenIn, tokenOut] = JSON.parse(pairPicker.value);
        tokenInInput.value = tokenIn;
        tokenOutInput.value = tokenOut;
      } catch {
        compareMessage.textContent = "Selected pool pair data was invalid.";
      }
    });
    loadDiscoveredPairs();
  }

  function addResultRow(container, label, value, detail = "") {
    const row = document.createElement("div");
    row.className = "compare-result-row";
    const name = document.createElement("span");
    name.textContent = label;
    const amount = document.createElement("strong");
    amount.textContent = value;
    row.append(name, amount);
    if (detail) {
      const note = document.createElement("small");
      note.textContent = detail;
      row.append(note);
    }
    container.append(row);
  }

  const simulateButton = document.getElementById("simulate-cycle");
  if (simulateButton) {
    simulateButton.addEventListener("click", async () => {
      if (!compareForm.reportValidity()) return;
      const tokenIn = tokenInInput.value.trim();
      const tokenOut = tokenOutInput.value.trim();
      const amountIn = document.getElementById("compare-amount").value.trim();
      const feeBps = Number(document.getElementById("compare-fee").value);
      if (tokenIn.toLowerCase() === tokenOut.toLowerCase()) {
        compareMessage.textContent = "Token addresses must be different.";
        return;
      }
      if (!Number.isInteger(feeBps) || feeBps < 0 || feeBps >= 10000) {
        compareMessage.textContent = "V2 fee must be an integer from 0 to 9999 basis points.";
        return;
      }
      simulateButton.disabled = true;
      compareButton.disabled = true;
      simulateButton.textContent = "SIMULATING TWO-LEG ROUTES…";
      compareMessage.textContent = "Checking available V2 ↔ V3 and independent V3 ↔ V3 pool routes. No transaction will be sent.";
      compareResults.hidden = true;
      compareResults.replaceChildren();
      try {
        const response = await fetch("/api/arbitrage/simulate", {
          method: "POST",
          headers: { "content-type": "application/json" },
          cache: "no-store",
          body: JSON.stringify({ token_in: tokenIn, token_out: tokenOut, amount_in: amountIn, v2_fee_bps: feeBps })
        });
        const payload = await response.json().catch(() => ({}));
        if (!response.ok) throw new Error(payload.error || payload.message || "Simulation failed (HTTP " + response.status + ").");
        const cycles = Array.isArray(payload.cycles) ? payload.cycles : [];
        cycles.forEach(cycle => {
          const card = document.createElement("article");
          card.className = "venue-card";
          const heading = document.createElement("h3");
          heading.textContent = cycle.route.replaceAll("_", " ").toUpperCase() + " · FEE " + cycle.v3_fee_tier;
          card.append(heading);
          addResultRow(card, "V3 pool", cycle.v3_pool_address);
          addResultRow(card, "First leg output", cycle.first_leg_amount_out ?? "UNAVAILABLE");
          addResultRow(card, "Returned input token", cycle.amount_returned ?? "UNAVAILABLE");
          addResultRow(card, "Gross PnL before gas", cycle.gross_profit ?? "UNAVAILABLE",
            cycle.profitable_before_gas === true ? "Positive before gas only." :
            cycle.profitable_before_gas === false ? "Negative before gas." : (cycle.error || ""));
          addResultRow(card, "Estimated total gas units", cycle.estimated_gas_units ?? "UNAVAILABLE");
          addResultRow(card, "Estimated gas cost (ETH wei)", cycle.gas_cost_eth_wei ?? "UNAVAILABLE");
          addResultRow(card, "Gas cost in input token", cycle.gas_cost_start_token ?? "UNAVAILABLE",
            cycle.gas_conversion_error || "");
          addResultRow(card, "Estimated net PnL after gas", cycle.net_profit_start_token ?? "NOT CALCULATED",
            cycle.profitable_after_gas === true ? "Positive estimate after gas." :
            cycle.profitable_after_gas === false ? "Not profitable after estimated gas." : "Gas conversion or quote unavailable.");
          compareResults.append(card);
        });
        const best = document.createElement("div");
        best.className = "compare-best";
        const bestCycle = Number.isInteger(payload.best_gross_return_index) ? cycles[payload.best_gross_return_index] : null;
        best.textContent = bestCycle
          ? "Highest gross return: " + bestCycle.route + " · " + bestCycle.gross_profit + " raw input-token units before gas. This is not net profit or an execution recommendation."
          : "No complete round-trip quote was available.";
        compareResults.append(best);
        compareResults.hidden = false;
        compareMessage.textContent = "Simulation complete. V3 legs use QuoterV2 spot quotes; V2 legs use reserve math with an assumed 30 bps fee. Gas is heuristic (QuoterV2 gas estimate + fixed route overhead + 20% margin), not eth_estimateGas. Actual execution cost may differ.";
      } catch (error) {
        compareMessage.textContent = error.message || "Unable to complete round-trip simulation.";
      } finally {
        simulateButton.disabled = false;
        compareButton.disabled = false;
        simulateButton.textContent = "SIMULATE AVAILABLE V2/V3 + V3/V3 ROUTES ⟳";
      }
    });
  }

  compareForm.addEventListener("submit", async event => {
    event.preventDefault();
    if (!compareForm.reportValidity()) return;
    const tokenIn = document.getElementById("compare-token-in").value.trim();
    const tokenOut = document.getElementById("compare-token-out").value.trim();
    const amountIn = document.getElementById("compare-amount").value.trim();
    const feeBps = Number(document.getElementById("compare-fee").value);
    if (tokenIn.toLowerCase() === tokenOut.toLowerCase()) {
      compareMessage.textContent = "Token addresses must be different.";
      return;
    }
    if (!Number.isInteger(feeBps) || feeBps < 0 || feeBps >= 10000) {
      compareMessage.textContent = "V2 fee must be an integer from 0 to 9999 basis points.";
      return;
    }
    compareButton.disabled = true;
    compareButton.textContent = "QUERYING DISCOVERED POOLS…";
    compareMessage.textContent = "Requesting fresh discovered V2/V3 pools and read-only QuoterV2 quotes.";
    compareResults.hidden = true;
    compareResults.replaceChildren();
    try {
      const response = await fetch("/api/compare", {
        method: "POST",
        headers: { "content-type": "application/json" },
        cache: "no-store",
        body: JSON.stringify({ token_in: tokenIn, token_out: tokenOut, amount_in: amountIn, v2_fee_bps: feeBps })
      });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(payload.error || payload.message || "Comparison request failed (HTTP " + response.status + ").");
      const v2 = document.createElement("article");
      v2.className = "venue-card";
      const v2Title = document.createElement("h3");
      v2Title.textContent = "UNISWAP V2 · RESERVE ESTIMATE";
      v2.append(v2Title);
      addResultRow(v2, "Estimated amount out", payload.v2.amount_out);
      addResultRow(v2, "Pool", payload.v2.pool_address);
      addResultRow(v2, "Reserve age", payload.v2.reserve_age_secs + "s");
      addResultRow(v2, "Fee assumption", payload.v2.fee_bps_assumption + " bps");
      compareResults.append(v2);

      const v3 = document.createElement("article");
      v3.className = "venue-card";
      const v3Title = document.createElement("h3");
      v3Title.textContent = "UNISWAP V3 · QUOTERV2";
      v3.append(v3Title);
      const quotes = Array.isArray(payload.v3_quotes) ? payload.v3_quotes : [];
      if (!quotes.length) addResultRow(v3, "Available routes", "None", "No fresh V3 pool for this pair was discovered.");
      quotes.forEach((quote, index) => {
        const label = "Fee " + quote.fee_tier + " · " + quote.pool_address;
        addResultRow(v3, label, quote.amount_out ?? "QUOTE FAILED", quote.error || (quote.gas_estimate ? "Estimated gas: " + quote.gas_estimate : ""));
      });
      compareResults.append(v3);

      const successful = [
        { name: "V2 estimate", amount: BigInt(payload.v2.amount_out) },
        ...quotes.filter(q => q.amount_out && !q.error).map(q => ({ name: "V3 fee " + q.fee_tier, amount: BigInt(q.amount_out) }))
      ];
      successful.sort((a, b) => a.amount === b.amount ? 0 : (a.amount > b.amount ? -1 : 1));
      const best = document.createElement("div");
      best.className = "compare-best";
      best.textContent = payload.best_gross_output_venue && payload.best_gross_output_amount
        ? "Highest gross output: " + payload.best_gross_output_venue + " · " + payload.best_gross_output_amount + " raw units. This is not a net-profit or execution recommendation."
        : (successful.length ? "Highest gross output: " + successful[0].name + " · " + successful[0].amount.toString() + " raw units. This is not a net-profit or execution recommendation." : "No successful quote available.");
      compareResults.append(best);
      compareResults.hidden = false;
      compareMessage.textContent = "Comparison completed. Outputs are raw units of the same output token; no gas-normalized ranking is calculated.";
    } catch (error) {
      compareMessage.textContent = error.message || "Unable to complete comparison.";
    } finally {
      compareButton.disabled = false;
      compareButton.textContent = "RUN READ-ONLY COMPARISON ↗";
    }
  });
}

const backtestButton = document.getElementById("run-backtest");
if (backtestButton) {
  backtestButton.addEventListener("click", async () => {
    const message = document.getElementById("backtest-message");
    const results = document.getElementById("backtest-results");
    let dataset;
    try {
      dataset = JSON.parse(document.getElementById("backtest-json").value);
    } catch (_) {
      message.textContent = "Dataset is not valid JSON.";
      results.hidden = true;
      return;
    }
    backtestButton.disabled = true;
    backtestButton.textContent = "RUNNING BACKTEST…";
    message.textContent = "Evaluating samples and applying the gas safety margin…";
    results.hidden = true;
    try {
      const response = await fetch("/api/backtest", {
        method: "POST",
        headers: { "content-type": "application/json" },
        cache: "no-store",
        body: JSON.stringify(dataset)
      });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(payload.error || payload.message || "Backtest failed (HTTP " + response.status + ").");
      const lines = [
        "SAMPLES: " + payload.sample_count,
        "WIN RATE: " + (Number(payload.win_rate_bps) / 100).toFixed(2) + "%",
        "PROFITABLE AFTER COSTS: " + payload.profitable_samples,
        "LOSING / NON-PROFITABLE: " + payload.losing_samples,
        "TOTAL GROSS PNL: " + payload.total_gross_pnl,
        "TOTAL GAS COST: " + payload.total_gas_cost,
        "TOTAL PADDED GAS COST: " + payload.total_padded_gas_cost,
        "TOTAL NET PNL: " + payload.total_net_pnl,
        "BEST SAMPLE INDEX: " + (payload.best_sample_index === null ? "none" : payload.best_sample_index),
        "",
        "METHODOLOGY: " + payload.methodology,
        "LIMITATIONS: " + payload.limitations
      ];
      results.textContent = lines.join("\n");
      results.hidden = false;
      message.textContent = "Backtest complete. Net PnL is expressed in raw input-token units.";
    } catch (error) {
      message.textContent = error.message || "Unable to run backtest.";
    } finally {
      backtestButton.disabled = false;
      backtestButton.textContent = "RUN GAS-ADJUSTED BACKTEST ↗";
    }
  });
}


const historyV2Form = document.getElementById("history-v2-form");
if (historyV2Form) {
  historyV2Form.addEventListener("submit", async event => {
    event.preventDefault();
    if (!historyV2Form.reportValidity()) return;
    const tokenIn = document.getElementById("history-token-in").value.trim();
    const tokenOut = document.getElementById("history-token-out").value.trim();
    const amountIn = document.getElementById("history-amount-in").value.trim();
    const feeBps = Number(document.getElementById("history-fee-bps").value);
    const gasCost = document.getElementById("history-gas-cost").value.trim();
    const safetyBps = Number(document.getElementById("history-safety-bps").value);
    const poolAddress = document.getElementById("history-pool-address").value.trim();
    const message = document.getElementById("history-v2-message");
    const results = document.getElementById("history-v2-results");
    if (tokenIn.toLowerCase() === tokenOut.toLowerCase()) {
      message.textContent = "Token addresses must be different.";
      return;
    }
    const button = document.getElementById("run-history-v2");
    button.disabled = true;
    button.textContent = "REPLAYING RECORDED STATES…";
    results.hidden = true;
    message.textContent = "Reading the latest recorded V2 reserve snapshots and calculating theoretical quotes…";
    try {
      const body = {
        token_in: tokenIn,
        token_out: tokenOut,
        amount_in: amountIn,
        fee_bps: feeBps,
        gas_cost_input_token: gasCost,
        safety_margin_bps: safetyBps
      };
      if (poolAddress) body.pool_address = poolAddress;
      const response = await fetch("/api/history/backtest-v2", {
        method: "POST",
        headers: { "content-type": "application/json" },
        cache: "no-store",
        body: JSON.stringify(body)
      });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(payload.error || payload.message || "Historical replay failed (HTTP " + response.status + ").");
      results.textContent = JSON.stringify(payload, null, 2);
      results.hidden = false;
      message.textContent = "Replay complete across " + payload.matched_snapshots + " matching recorded snapshots. Net PnL uses your gas-cost assumption.";
    } catch (error) {
      message.textContent = error.message || "Unable to replay history.";
    } finally {
      button.disabled = false;
      button.textContent = "REPLAY RECORDED V2 SNAPSHOTS ↗";
    }
  });
}

const roundTripForm = document.getElementById("v2-roundtrip-form");
if (roundTripForm) {
  const runButton = document.getElementById("run-v2-roundtrip");
  const message = document.getElementById("v2-roundtrip-message");
  const results = document.getElementById("v2-roundtrip-results");
  const rawFields = [
    ["amount_in", "rt-amount-in"],
    ["first_reserve_in", "rt-r1-in"],
    ["first_reserve_out", "rt-r1-out"],
    ["second_reserve_in", "rt-r2-in"],
    ["second_reserve_out", "rt-r2-out"],
    ["gas_cost_start_token", "rt-gas"]
  ];
  roundTripForm.addEventListener("submit", async event => {
    event.preventDefault();
    if (!roundTripForm.reportValidity()) return;
    const body = {};
    for (const [key, id] of rawFields) {
      const value = document.getElementById(id).value.trim();
      if (!/^[0-9]+$/.test(value) || BigInt(value) <= 0n && key !== "gas_cost_start_token") {
        message.textContent = key + " must be a positive integer in raw units.";
        return;
      }
      body[key] = value;
    }
    body.first_fee_bps = Number(document.getElementById("rt-fee-1").value);
    body.second_fee_bps = Number(document.getElementById("rt-fee-2").value);
    body.safety_margin_bps = Number(document.getElementById("rt-safety").value);
    body.first_snapshot_age_secs = Number(document.getElementById("rt-age-1").value);
    body.second_snapshot_age_secs = Number(document.getElementById("rt-age-2").value);
    body.max_snapshot_age_secs = Number(document.getElementById("rt-max-age").value);
    if (![body.first_fee_bps, body.second_fee_bps].every(n => Number.isInteger(n) && n >= 0 && n < 10000) ||
        !Number.isInteger(body.safety_margin_bps) || body.safety_margin_bps < 0 || body.safety_margin_bps > 10000 ||
        ![body.first_snapshot_age_secs, body.second_snapshot_age_secs, body.max_snapshot_age_secs].every(n => Number.isInteger(n) && n >= 0) ||
        body.max_snapshot_age_secs === 0) {
      message.textContent = "Fee, safety margin or snapshot-age inputs are outside the permitted range.";
      return;
    }
    runButton.disabled = true;
    runButton.textContent = "CALCULATING…";
    message.textContent = "Running the read-only two-pool estimate…";
    results.hidden = true;
    results.replaceChildren();
    try {
      const response = await fetch("/api/arbitrage/simulate-v2", {
        method: "POST",
        headers: { "content-type": "application/json" },
        cache: "no-store",
        body: JSON.stringify(body)
      });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(payload.error || payload.message || "Simulation failed (HTTP " + response.status + ").");
      const rows = [
        ["Intermediate amount", payload.intermediate_amount],
        ["Returned amount", payload.amount_returned],
        ["Gross PnL", payload.gross_pnl],
        ["Gas cost", payload.gas_cost_start_token],
        ["Gas with safety margin", payload.padded_gas_cost],
        ["Estimated net PnL", payload.net_pnl],
        ["Profitable after costs", payload.profitable_after_costs ? "YES · MODEL ESTIMATE" : "NO · MODEL ESTIMATE"],
        ["Execution mode", "SIMULATION ONLY"]
      ];
      for (const [label, value] of rows) {
        const row = document.createElement("div");
        row.className = "compare-result-row";
        const name = document.createElement("span");
        name.textContent = label;
        const amount = document.createElement("strong");
        amount.textContent = String(value ?? "—");
        row.append(name, amount);
        results.append(row);
      }
      const note = document.createElement("p");
      note.className = "compare-disclaimer";
      note.textContent = payload.limitations || "Caller-supplied assumptions; not an executable quote.";
      results.append(note);
      results.hidden = false;
      message.textContent = "Estimate complete. A positive result is not proof of a realizable or executable arbitrage.";
    } catch (error) {
      message.textContent = error.message || "Unable to calculate round trip.";
    } finally {
      runButton.disabled = false;
      runButton.textContent = "CALCULATE COST-ADJUSTED ROUND TRIP ↗";
    }
  });
}

const exportHistoryButton = document.getElementById("export-history");
if (exportHistoryButton) {
  exportHistoryButton.addEventListener("click", async () => {
    const count = document.getElementById("history-count");
    exportHistoryButton.disabled = true;
    count.textContent = "FETCHING ARCHIVE…";
    try {
      const response = await fetch("/api/history", { cache: "no-store" });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(payload.error || payload.message || "History export failed (HTTP " + response.status + ").");
      const blob = new Blob([JSON.stringify(payload, null, 2)], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const link = document.createElement("a");
      link.href = url;
      link.download = "sandstorm-history-" + new Date().toISOString().replace(/[:.]/g, "-") + ".json";
      document.body.append(link);
      link.click();
      link.remove();
      URL.revokeObjectURL(url);
      count.textContent = payload.count + " EVENTS EXPORTED";
    } catch (error) {
      count.textContent = error.message || "EXPORT FAILED";
    } finally {
      exportHistoryButton.disabled = false;
    }
  });
}

let telemetryRefreshInFlight = false;

const importHistoryButton = document.getElementById("import-history");
const historyImportFile = document.getElementById("history-import-file");
if (importHistoryButton && historyImportFile) {
  importHistoryButton.addEventListener("click", () => historyImportFile.click());
  historyImportFile.addEventListener("change", async () => {
    const file = historyImportFile.files && historyImportFile.files[0];
    if (!file) return;
    const count = document.getElementById("history-count");
    importHistoryButton.disabled = true;
    count.textContent = "VALIDATING BACKUP…";
    try {
      if (file.size > 1_800_000) throw new Error("Backup is too large for one restore request (maximum 1.8 MB).");
      const archive = JSON.parse(await file.text());
      if (!archive || !Array.isArray(archive.events) || archive.events.length === 0) {
        throw new Error("This file does not contain a Sandstorm events array.");
      }
      const response = await fetch("/api/history/import", {
        method: "POST",
        headers: { "content-type": "application/json" },
        cache: "no-store",
        body: JSON.stringify({ events: archive.events })
      });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(payload.error || payload.message || "Restore failed (HTTP " + response.status + ").");
      count.textContent = payload.imported + " EVENTS RESTORED";
    } catch (error) {
      count.textContent = error.message || "RESTORE FAILED";
    } finally {
      importHistoryButton.disabled = false;
      historyImportFile.value = "";
    }
  });
}

async function refreshTelemetry() {
  if (telemetryRefreshInFlight) return;
  telemetryRefreshInFlight = true;
  try {
    const [statusResponse, transactionsResponse, poolsResponse, v3PoolsResponse, opportunitiesResponse] = await Promise.all([
      fetch("/api/status", { cache: "no-store" }),
      fetch("/api/transactions", { cache: "no-store" }),
      fetch("/api/pools", { cache: "no-store" }),
      fetch("/api/pools/v3", { cache: "no-store" }),
      fetch("/api/opportunities", { cache: "no-store" })
    ]);
    if (!statusResponse.ok || !transactionsResponse.ok || !poolsResponse.ok || !v3PoolsResponse.ok || !opportunitiesResponse.ok) throw new Error("API unavailable");
    const status = await statusResponse.json();
    const transactions = await transactionsResponse.json();
    const pools = await poolsResponse.json();
    const v3Pools = await v3PoolsResponse.json();
    const opportunities = await opportunitiesResponse.json();
    document.getElementById("tx-count").textContent = Number(status.total_notifications).toLocaleString();
    const decodeDiagnostics = document.getElementById("v2-swap-decode-diagnostics");
    if (decodeDiagnostics) {
      const decodes = Array.isArray(status.v2_swap_decodes) ? status.v2_swap_decodes : [];
      if (decodes.length) {
        decodeDiagnostics.replaceChildren();
        const table = document.createElement("table");
        table.innerHTML = "<thead><tr><th>DECODED V2 METHOD</th><th>SELECTOR</th><th>DECODE COUNT</th><th>LAST TOKEN PATH</th></tr></thead>";
        const body = document.createElement("tbody");
        for (const metric of decodes) {
          const row = document.createElement("tr");
          const values = [
            metric.method,
            metric.selector,
            Number(metric.decoded_count).toLocaleString(),
            Array.isArray(metric.last_token_path) ? metric.last_token_path.map(address => String(address).slice(0, 8) + "…" + String(address).slice(-6)).join(" → ") : "—"
          ];
          for (const value of values) {
            const cell = document.createElement("td");
            cell.textContent = String(value);
            row.append(cell);
          }
          body.append(row);
        }
        table.append(body);
        decodeDiagnostics.append(table);
      } else {
        decodeDiagnostics.textContent = "No supported V2 router calldata decoded yet. This is separate from factory pair lookup results.";
      }
    }
    const venueDiagnostics = document.getElementById("v2-venue-diagnostics");
    if (venueDiagnostics) {
      const metrics = Array.isArray(status.v2_venue_metrics) ? status.v2_venue_metrics : [];
      if (metrics.length) {
        venueDiagnostics.replaceChildren();
        const table = document.createElement("table");
        table.innerHTML = "<thead><tr><th>V2 VENUE</th><th>LOOKUPS</th><th>NO PAIR</th><th>VERIFIED PAIRS</th><th>RPC ERRORS</th><th>INVALID RESPONSES</th><th>LAST VERIFIED PAIR</th></tr></thead>";
        const body = document.createElement("tbody");
        for (const metric of metrics) {
          const row = document.createElement("tr");
          const values = [
            metric.venue,
            Number(metric.lookup_attempts).toLocaleString(),
            Number(metric.pair_not_found).toLocaleString(),
            Number(metric.pairs_verified).toLocaleString(),
            Number(metric.rpc_errors).toLocaleString(),
            Number(metric.invalid_responses).toLocaleString(),
            metric.last_pair_address ? metric.last_pair_address.slice(0, 10) + "…" + metric.last_pair_address.slice(-6) : "—"
          ];
          for (const value of values) {
            const cell = document.createElement("td");
            cell.textContent = String(value);
            row.append(cell);
          }
          body.append(row);
        }
        table.append(body);
        venueDiagnostics.append(table);
      } else {
        venueDiagnostics.textContent = "No V2 factory lookups recorded yet. Metrics populate when a supported V2 swap path is decoded.";
      }
    }
    const candidateCard = document.querySelector("#candidate-count");
    const candidateDetail = document.querySelector("#candidate-detail");
    const edgeValue = document.querySelector("#net-edge-value");
    const edgeDetail = document.querySelector("#net-edge-detail");
    if (candidateCard) candidateCard.textContent = Number(opportunities.length).toLocaleString();
    const decodedCount = opportunities.filter(item => item && item.decoded_swap && Array.isArray(item.decoded_swap.token_path)).length;
    const evaluations = await evaluateOpportunityCandidates(opportunities, pools, v3Pools);
    const netCandidates = evaluations.flatMap(result => (result.cycles || [])
      .filter(cycle => cycle.net_profit_start_token !== null && cycle.net_profit_start_token !== undefined)
      .map(cycle => ({ result, cycle })));
    const bestNet = netCandidates.sort((a, b) => {
      // Compare percentage return, not raw token units across different assets.
      const scale = 10n ** 18n;
      const left = BigInt(a.cycle.net_profit_start_token) * scale / BigInt(a.result.amount_in);
      const right = BigInt(b.cycle.net_profit_start_token) * scale / BigInt(b.result.amount_in);
      return left > right ? -1 : left < right ? 1 : 0;
    })[0];
    if (bestNet && edgeValue) {
      const token = bestNet.result.token_in.toLowerCase();
      const metadata = [...pools, ...v3Pools].find(pool =>
        [pool.token0, pool.token1, pool.token_in, pool.token_out].some(address => address && address.toLowerCase() === token)
      );
      let decimals = 18;
      if (metadata) {
        decimals = metadata.token0 && metadata.token0.toLowerCase() === token
          ? Number(metadata.token0_decimals ?? 18)
          : metadata.token1 && metadata.token1.toLowerCase() === token
            ? Number(metadata.token1_decimals ?? 18)
            : Number(metadata.token_in_decimals ?? 18);
      }
      const tokenLabel = token === "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
        ? "ETH"
        : token === "0xdac17f958d2ee523a2206206994597c13d831ec7"
          ? "USDT"
          : token === "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
            ? "USDC" : token.slice(0, 6) + "…";
      edgeValue.innerHTML = formatTokenUnits(bestNet.cycle.net_profit_start_token, decimals) + " <small>" + tokenLabel + "</small>";
      if (edgeDetail) edgeDetail.textContent = (bestNet.cycle.profitable_after_gas ? "POSITIVE" : "NEGATIVE") + " · heuristic gas · estimate only";
    } else {
      if (edgeValue) edgeValue.innerHTML = "— <small>START TOKEN</small>";
      const firstFailure = evaluations.find(result => result.error)
        || evaluations.find(result => (result.cycles || []).some(cycle => cycle.gas_conversion_error || cycle.error));
      const failureMessage = firstFailure
        ? (firstFailure.error || (firstFailure.cycles || []).map(cycle => cycle.gas_conversion_error || cycle.error).filter(Boolean)[0])
        : "";
      if (edgeDetail) edgeDetail.textContent = evaluations.length
        ? "NOT CALCULATED · " + (failureMessage || "No complete fresh quote + gas conversion")
        : "NOT CALCULATED · No pending candidate currently matches a discovered cross-venue market";
    }
    if (candidateDetail) candidateDetail.textContent = decodedCount + " decoded · evaluator checked";
    const opportunityFeed = document.getElementById("opportunity-feed");
    if (opportunityFeed) {
      opportunityFeed.replaceChildren();
      if (!opportunities.length) {
        opportunityFeed.innerHTML = '<div class="empty-state"><div class="empty-symbol">⌘</div><strong>No swap candidates screened yet</strong><span>Decoded supported router transactions will appear here.</span></div>';
      } else {
        opportunities.slice(0, 12).forEach((candidate, index) => {
          const item = document.createElement("article");
          item.className = "venue-card opportunity-card";
          const heading = document.createElement("h3");
          heading.textContent = String(index + 1).padStart(2, "0") + " · " + (candidate.protocol_hint || "unknown protocol").toUpperCase() + " · " + (candidate.classification || "screened");
          const hashLabel = document.createElement("small");
          hashLabel.className = "candidate-field-label";
          hashLabel.textContent = "TRANSACTION HASH";
          const hash = document.createElement("p");
          hash.className = "hash-cell";
          hash.textContent = candidate.hash || "Transaction hash unavailable";
          const routeLabel = document.createElement("small");
          routeLabel.className = "candidate-field-label";
          routeLabel.textContent = "DECODED TOKEN ROUTE";
          const route = document.createElement("p");
          route.className = "candidate-route";
          const decoded = candidate.decoded_swap;
          route.textContent = decoded && Array.isArray(decoded.token_path)
            ? decoded.token_path.map(address => String(address).slice(0, 8) + "…" + String(address).slice(-5)).join(" → ")
            : "Selector matched; calldata could not be fully decoded.";
          const status = document.createElement("small");
          status.className = "candidate-screening-status";
          const evaluation = evaluations.find(result => result.hash === candidate.hash);
          if (evaluation && Array.isArray(evaluation.cycles)) {
            const best = evaluation.cycles.filter(cycle => cycle.net_profit_start_token !== null && cycle.net_profit_start_token !== undefined)
              .sort((a, b) => {
                const left = BigInt(a.net_profit_start_token), right = BigInt(b.net_profit_start_token);
                return left > right ? -1 : left < right ? 1 : 0;
              })[0];
            if (best) {
              status.textContent = "EVALUATED · " + (best.profitable_after_gas ? "POSITIVE NET ESTIMATE" : "NEGATIVE AFTER GAS");
              const details = document.createElement("small");
              details.className = "candidate-screening-status";
              details.textContent = "Net: " + best.net_profit_start_token + " raw starting-token units · gas: " + (best.gas_cost_start_token || "unavailable") + " · simulation only";
              item.append(heading, hashLabel, hash, routeLabel, route, status, details);
            } else {
              status.textContent = "SCREENED · " + (evaluation.error || "NO COMPLETE GAS-ADJUSTED ROUTE");
              item.append(heading, hashLabel, hash, routeLabel, route, status);
            }
          } else {
            status.textContent = "SCREENED ONLY · NOT PROFIT SCORED · NO FRONT-RUNNING";
            item.append(heading, hashLabel, hash, routeLabel, route, status);
          }
          opportunityFeed.append(item);
        });
      }
    }
    document.getElementById("unique-count").textContent = Number(status.unique_transactions).toLocaleString();
    document.querySelector(".network-pill").innerHTML = status.connected
      ? '<span class="pulse"></span> RPC CONNECTED'
      : '<span class="pulse amber"></span> RPC DISCONNECTED';
    document.querySelector(".health-badge").textContent = status.connected ? "● ONLINE" : "● OFFLINE";
    document.querySelector(".health-list div:nth-child(1) b").textContent = status.connected ? "Connected" : "Disconnected";
    document.querySelector(".health-list div:nth-child(2) b").textContent = status.connected ? "Streaming" : "Waiting";
    document.querySelector(".notice p").textContent = status.connected
      ? "Connected to the configured Ethereum WebSocket. Transaction counts and feed below are live observer telemetry."
      : "Live chain data is not connected. The dashboard is waiting for an Ethereum WebSocket endpoint.";
    document.querySelector(".demo-tag").textContent = status.connected ? "LIVE TELEMETRY" : "AWAITING DATA";
    const poolBody = document.getElementById("pool-feed");
    if (poolBody) {
      document.getElementById("pool-count").textContent = pools.length + " POOLS";
      if (pools.length) {
        poolBody.replaceChildren();
        for (const pool of pools) {
          const row = document.createElement("tr");
          const venueCell = document.createElement("td");
          venueCell.textContent = pool.venue || "Unknown V2 venue";
          const pairCell = document.createElement("td");
          pairCell.className = "hash-cell";
          pairCell.textContent = pool.pair_address.slice(0, 10) + "…" + pool.pair_address.slice(-6);
          const pathCell = document.createElement("td");
          pathCell.textContent = pool.token_in.slice(0, 8) + "… → " + pool.token_out.slice(0, 8) + "…";
          const reserve0Cell = document.createElement("td");
          reserve0Cell.textContent = pool.reserve0;
          const reserve1Cell = document.createElement("td");
          reserve1Cell.textContent = pool.reserve1;
          const timeCell = document.createElement("td");
          timeCell.textContent = String(pool.reserve_timestamp);
          row.append(venueCell, pairCell, pathCell, reserve0Cell, reserve1Cell, timeCell);
          poolBody.append(row);
        }
      } else {
        poolBody.innerHTML = '<tr class="empty-row"><td colspan="6"><div class="empty-state"><div class="empty-symbol">◉</div><strong>No pools discovered yet</strong><span>Verified pool reads appear here after a supported V2 swap is decoded.</span></div></td></tr>';
      }
    }
    const v3PoolBody = document.getElementById("v3-pool-feed");
    if (v3PoolBody) {
      document.getElementById("v3-pool-count").textContent = v3Pools.length + " POOLS";
      if (v3Pools.length) {
        v3PoolBody.replaceChildren();
        for (const pool of v3Pools) {
          const row = document.createElement("tr");
          const addressCell = document.createElement("td");
          addressCell.className = "hash-cell";
          addressCell.textContent = pool.pool_address.slice(0, 10) + "…" + pool.pool_address.slice(-6);
          const pathCell = document.createElement("td");
          pathCell.textContent = pool.token_in.slice(0, 8) + "… → " + pool.token_out.slice(0, 8) + "…";
          const feeCell = document.createElement("td");
          feeCell.textContent = (Number(pool.fee_tier) / 10000).toFixed(2) + "%";
          const tickCell = document.createElement("td");
          tickCell.textContent = String(pool.tick);
          const liquidityCell = document.createElement("td");
          liquidityCell.textContent = pool.liquidity;
          const observedCell = document.createElement("td");
          observedCell.textContent = new Date(Number(pool.observed_at_unix_secs) * 1000).toLocaleTimeString();
          row.append(addressCell, pathCell, feeCell, tickCell, liquidityCell, observedCell);
          v3PoolBody.append(row);
        }
      } else {
        v3PoolBody.innerHTML = '<tr class="empty-row"><td colspan="6"><div class="empty-state"><div class="empty-symbol">◈</div><strong>No V3 pools discovered yet</strong><span>Verified V3 pool state appears after a supported V3 swap is decoded.</span></div></td></tr>';
      }
    }
    if (!paused) {
      const tbody = document.getElementById("tx-feed");
      const wasEmpty = tbody.querySelector(".empty-row");
      if (transactions.length) {
        tbody.replaceChildren();
        for (const tx of transactions) {
          const row = document.createElement("tr");
          const hashCell = document.createElement("td");
          hashCell.textContent = tx.hash.slice(0, 12) + "…" + tx.hash.slice(-8);
          const typeCell = document.createElement("td");
          typeCell.textContent = "Pending · unclassified";
          const timeCell = document.createElement("td");
          timeCell.textContent = new Date(Number(tx.observed_at_unix_ms)).toLocaleTimeString();
          const statusCell = document.createElement("td");
          statusCell.textContent = "Observed";
          const actionCell = document.createElement("td");
          actionCell.textContent = "—";
          row.append(hashCell, typeCell, timeCell, statusCell, actionCell);
          tbody.append(row);
        }
      } else if (!wasEmpty) {
        tbody.innerHTML = '<tr class="empty-row"><td colspan="5"><div class="empty-state"><div class="empty-symbol">⌁</div><strong>No transactions observed</strong><span>Connect an Ethereum WebSocket endpoint to populate this feed.</span></div></td></tr>';
      }
      document.getElementById("feed-count").textContent = transactions.length + " EVENTS";
    }
  } catch (_) {
    const network = document.querySelector(".network-pill");
    const health = document.querySelector("#network .health-badge");
    const notice = document.querySelector(".notice p");
    const tag = document.querySelector(".demo-tag");
    if (network) network.innerHTML = '<span class="pulse amber"></span> API UNAVAILABLE';
    if (health) health.textContent = "● TELEMETRY STALE";
    if (notice) notice.textContent = "The dashboard could not refresh one or more telemetry endpoints. Displayed values may be stale; retrying automatically.";
    if (tag) tag.textContent = "STALE TELEMETRY";
  } finally {
    telemetryRefreshInFlight = false;
  }
}
refreshTelemetry();
setInterval(refreshTelemetry, 3000);
