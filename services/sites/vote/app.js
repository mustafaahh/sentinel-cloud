(function () {
  "use strict";

  var POLL_ID = new URLSearchParams(window.location.search).get("poll") || "demo";
  var MAX_RETRY_MS = 120000;
  var INITIAL_BACKOFF_MS = 250;
  var MAX_BACKOFF_MS = 5000;

  var questionEl = document.getElementById("poll-question");
  var optionsEl = document.getElementById("options-grid");
  var statusEl = document.getElementById("vote-status");
  var chartEl = document.getElementById("results-chart");
  var totalEl = document.getElementById("total-votes");
  var metaEl = document.getElementById("results-meta");

  var activeOptions = [];
  var isSubmitting = false;

  var themeToggle = document.getElementById("theme-toggle");
  function applyTheme(next) {
    document.documentElement.dataset.theme = next;
    if (themeToggle) {
      themeToggle.textContent = next === "light" ? "◑" : "◐";
    }
    try {
      window.localStorage.setItem("sentinel_theme", next);
    } catch (_) {}
  }
  try {
    var storedTheme = window.localStorage.getItem("sentinel_theme");
    if (storedTheme === "light" || storedTheme === "dark") {
      applyTheme(storedTheme);
    }
  } catch (_) {}
  if (themeToggle) {
    themeToggle.addEventListener("click", function () {
      var cur = document.documentElement.dataset.theme === "light" ? "light" : "dark";
      applyTheme(cur === "light" ? "dark" : "light");
    });
  }

  function resolveGatewayBase() {
    var loc = window.location;
    if (loc.hostname.endsWith(".localhost") && loc.hostname !== "localhost") {
      return loc.protocol + "//localhost" + (loc.port ? ":" + loc.port : "");
    }
    if (
      loc.pathname.indexOf("/apps/") === 0 ||
      loc.port === "8080" ||
      loc.hostname === "localhost" ||
      loc.hostname === "127.0.0.1"
    ) {
      return "";
    }
    return "http://localhost:8080";
  }

  var API_BASE = resolveGatewayBase();

  function generateId() {
    if (window.crypto && typeof window.crypto.randomUUID === "function") {
      return window.crypto.randomUUID();
    }
    return "v-" + Date.now().toString(36) + "-" + Math.random().toString(36).slice(2, 10);
  }

  function getVoterId() {
    var key = "sentinel_voter_id";
    try {
      var existing = window.localStorage.getItem(key);
      if (existing) return existing;
      var created = "phone-" + generateId().slice(0, 8);
      window.localStorage.setItem(key, created);
      return created;
    } catch (_) {
      return "phone-" + generateId().slice(0, 8);
    }
  }

  var VOTER_ID = getVoterId();

  function setStatus(text, kind) {
    statusEl.textContent = text;
    statusEl.className = "vote-status" + (kind ? " " + kind : "");
  }

  function sleep(ms) {
    return new Promise(function (resolve) {
      window.setTimeout(resolve, ms);
    });
  }

  async function postWithBackoff(path, payload, deadline, onRetry) {
    var backoffMs = INITIAL_BACKOFF_MS;
    var attempt = 0;
    while (true) {
      attempt += 1;
      var fatalErr = null;
      try {
        var resp = await fetch(API_BASE + path, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        if (resp.ok) {
          return await resp.json();
        }
        if (resp.status >= 400 && resp.status < 500 && resp.status !== 408 && resp.status !== 429) {
          var errData = {};
          try {
            errData = await resp.json();
          } catch (_) {}
          fatalErr = new Error(errData.detail || ("HTTP " + resp.status));
        }
      } catch (_) {
        // Network error -> retry until deadline
      }
      if (fatalErr) {
        throw fatalErr;
      }

      var remaining = deadline - Date.now();
      if (remaining <= 0) {
        throw new Error("Timed out after 2 minutes while waiting for storage quorum");
      }
      var jitter = Math.floor(Math.random() * 120);
      var waitMs = Math.min(remaining, backoffMs + jitter);
      if (onRetry) {
        onRetry(attempt, waitMs);
      }
      await sleep(waitMs);
      backoffMs = Math.min(MAX_BACKOFF_MS, backoffMs * 2);
    }
  }

  function renderOptions(options) {
    if (options.join("\n") === activeOptions.join("\n")) {
      return;
    }
    activeOptions = options.slice();
    optionsEl.innerHTML = "";
    options.forEach(function (opt) {
      var btn = document.createElement("button");
      btn.type = "button";
      btn.className = "option-btn";
      btn.textContent = opt;
      btn.dataset.option = opt;
      btn.addEventListener("click", function () {
        castVote(opt, btn);
      });
      optionsEl.appendChild(btn);
    });
  }

  function setButtonsDisabled(disabled) {
    var buttons = optionsEl.querySelectorAll("button.option-btn");
    buttons.forEach(function (btn) {
      btn.disabled = disabled;
    });
  }

  async function castVote(option, clickedBtn) {
    if (isSubmitting) return;
    isSubmitting = true;
    setButtonsDisabled(true);

    var buttons = optionsEl.querySelectorAll("button.option-btn");
    buttons.forEach(function (b) {
      b.classList.remove("selected");
    });
    clickedBtn.classList.add("selected");

    var voteId = "web-" + generateId();
    var deadline = Date.now() + MAX_RETRY_MS;
    var intentRecorded = false;
    setStatus("saving...", "saving");

    try {
      await postWithBackoff(
        "/api/vote/intent",
        { poll: POLL_ID, vote_id: voteId },
        deadline,
        function (attempt) {
          setStatus("saving... (recording intent, retry #" + attempt + ")", "saving");
        }
      );
      intentRecorded = true;

      await postWithBackoff(
        "/vote",
        { poll: POLL_ID, option: option, voter: VOTER_ID, vote_id: voteId },
        deadline,
        function (attempt) {
          setStatus("saving... (retrying #" + attempt + ")", "saving");
        }
      );

      setStatus("saved (" + option + ")", "saved");
      refreshResults();
    } catch (err) {
      if (intentRecorded) {
        try {
          fetch(API_BASE + "/api/vote/finished", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ poll: POLL_ID, vote_id: voteId }),
          }).catch(function () {});
        } catch (_) {}
      }
      setStatus("failed: " + (err && err.message ? err.message : "unknown error"), "error");
    } finally {
      isSubmitting = false;
      setButtonsDisabled(false);
    }
  }

  function renderResults(data) {
    questionEl.textContent = data.question || ("Poll: " + POLL_ID);
    var opts = Array.isArray(data.options) ? data.options : Object.keys(data.counts || {});
    renderOptions(opts);

    var counts = data.counts || {};
    var total = Number(data.total || 0);
    totalEl.textContent = total + (total === 1 ? " vote" : " votes");

    chartEl.innerHTML = "";
    opts.forEach(function (opt) {
      var count = Number(counts[opt] || 0);
      var pct = total > 0 ? Math.round((count / total) * 100) : 0;

      var row = document.createElement("div");
      row.className = "bar-row";

      var labels = document.createElement("div");
      labels.className = "bar-labels";

      var nameSpan = document.createElement("span");
      nameSpan.textContent = opt;
      var valSpan = document.createElement("span");
      valSpan.textContent = count + " (" + pct + "%)";

      labels.appendChild(nameSpan);
      labels.appendChild(valSpan);

      var track = document.createElement("div");
      track.className = "bar-track";
      var fill = document.createElement("div");
      fill.className = "bar-fill";
      fill.style.width = pct + "%";
      track.appendChild(fill);

      row.appendChild(labels);
      row.appendChild(track);
      chartEl.appendChild(row);
    });

    var servedBy = data.served_by ? " · via " + data.served_by : "";
    metaEl.textContent = "Updated " + new Date().toLocaleTimeString() + servedBy;
  }

  async function refreshResults() {
    try {
      var resp = await fetch(API_BASE + "/poll/" + encodeURIComponent(POLL_ID) + "/results");
      if (!resp.ok) {
        metaEl.textContent = "Waiting for storage quorum (HTTP " + resp.status + ")...";
        return;
      }
      var data = await resp.json();
      renderResults(data);
    } catch (_) {
      metaEl.textContent = "Reconnecting to poll results...";
    }
  }

  refreshResults();
  window.setInterval(refreshResults, 1000);
})();
