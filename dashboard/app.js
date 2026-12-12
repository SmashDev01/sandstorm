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