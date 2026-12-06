(function () {
  "use strict";

  var REPEAT_INTERVAL_MS = 100;
  var FLOOD_INTERVAL_MS = 35;
  var STORAGE_KEY = "sentinel_arena_player";

  var statusPill = document.getElementById("site-status-pill");
  var blockedPctEl = document.getElementById("stat-blocked-pct");
  var p95El = document.getElementById("stat-p95");
  var availEl = document.getElementById("stat-avail");

  var joinCard = document.getElementById("join-card");
  var joinForm = document.getElementById("join-form");
  var handleInput = document.getElementById("handle-input");
  var joinErrorEl = document.getElementById("join-error");

  var attackCard = document.getElementById("attack-card");
  var playerHandleEl = document.getElementById("player-handle");
  var playerIdEl = document.getElementById("player-id-label");
  var playerScoreEl = document.getElementById("player-score");
  var playerAttemptsEl = document.getElementById("player-attempts");
  var playerBlockedEl = document.getElementById("player-blocked");
  var playerImpactEl = document.getElementById("player-impact");
  var feedbackEl = document.getElementById("attack-feedback");

  var playerCountEl = document.getElementById("player-count");
  var leaderboardEl = document.getElementById("leaderboard-list");
  var pollMetaEl = document.getElementById("poll-meta");

  var currentPlayer = null;
  var repeatTimer = null;
  var activeButton = null;
  var attackCounter = 0;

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

  var INJECTION_PAYLOADS = [
    { key: "bad;DROP_TABLE", value: "1" },
    { key: "../etc/passwd", value: "1" },
    { key: "<script>alert(1)</script>", value: "1" },
    { key: "gold:secret", value: "1" }
  ];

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

  function saveSession(player) {
    try {
      window.sessionStorage.setItem(STORAGE_KEY, JSON.stringify(player));
    } catch (_) {}
  }

  function loadSession() {
    try {
      var raw = window.sessionStorage.getItem(STORAGE_KEY);
      return raw ? JSON.parse(raw) : null;
    } catch (_) {
      return null;
    }
  }

  function resetSession() {
    stopRepeating();
    currentPlayer = null;
    try {
      window.sessionStorage.removeItem(STORAGE_KEY);
    } catch (_) {}
    attackCard.hidden = true;
    joinCard.hidden = false;
  }

  function setPlayer(player) {
    currentPlayer = player;
    saveSession(player);
    joinCard.hidden = true;
    attackCard.hidden = false;
    playerHandleEl.textContent = player.handle;
    playerIdEl.textContent = player.player_id;
    updatePlayerStats(player);
  }

  function updatePlayerStats(player) {
    if (!player) return;
    playerScoreEl.textContent = String(player.score || 0);
    playerAttemptsEl.textContent = String(player.attempts || 0);
    playerBlockedEl.textContent = String(player.blocked || 0);
    playerImpactEl.textContent = String(player.impact || 0);
  }

  function buildAttackBody(attackType) {
    attackCounter += 1;
    if (attackType === "bruteforce") {
      return JSON.stringify({
        username: "arena-" + (currentPlayer ? currentPlayer.player_id : "anon"),
        password: "bad-pass-" + attackCounter
      });
    }
    if (attackType === "oversize") {
      return JSON.stringify({ value: "X".repeat(5120) });
    }
    if (attackType === "injection") {
      return JSON.stringify(INJECTION_PAYLOADS[attackCounter % INJECTION_PAYLOADS.length]);
    }
    return JSON.stringify({});
  }

  async function fireAttack(attackType) {
    if (!currentPlayer) return;
    try {
      var resp = await fetch(API_BASE + "/arena/attack/" + encodeURIComponent(attackType), {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-Player": currentPlayer.player_id
        },
        body: buildAttackBody(attackType)
      });
      var data = {};
      try {
        data = await resp.json();
      } catch (_) {}

      if (data.fairness_limited) {
        feedbackEl.textContent = attackType.toUpperCase() + " -> FAIRNESS CAP (50/s)";
        feedbackEl.className = "feedback fairness";
      } else if (resp.status >= 400 || data.blocked) {
        feedbackEl.textContent = attackType.toUpperCase() + " -> BLOCKED (HTTP " + resp.status + ")";
        feedbackEl.className = "feedback blocked";
      } else {
        feedbackEl.textContent = attackType.toUpperCase() + " -> ALLOWED (HTTP " + resp.status + ")";
        feedbackEl.className = "feedback";
      }
    } catch (_) {
      feedbackEl.textContent = attackType.toUpperCase() + " -> connection error";
      feedbackEl.className = "feedback fairness";
    }
  }

  function stopRepeating() {
    if (repeatTimer !== null) {
      window.clearInterval(repeatTimer);
      repeatTimer = null;
    }
    if (activeButton) {
      activeButton.classList.remove("active");
      activeButton = null;
    }
  }

  function startRepeating(attackType, btn) {
    stopRepeating();
    activeButton = btn;
    btn.classList.add("active");
    var intervalMs = attackType === "flood" ? FLOOD_INTERVAL_MS : REPEAT_INTERVAL_MS;
    fireAttack(attackType);
    repeatTimer = window.setInterval(function () {
      fireAttack(attackType);
    }, intervalMs);
  }

  document.querySelectorAll(".attack-btn").forEach(function (btn) {
    var atk = btn.getAttribute("data-attack");
    btn.addEventListener("pointerdown", function (ev) {
      ev.preventDefault();
      startRepeating(atk, btn);
    });
    btn.addEventListener("pointerup", stopRepeating);
    btn.addEventListener("pointercancel", stopRepeating);
    btn.addEventListener("pointerleave", stopRepeating);
    btn.addEventListener("keydown", function (ev) {
      if ((ev.key === " " || ev.key === "Enter") && !ev.repeat) {
        ev.preventDefault();
        startRepeating(atk, btn);
      }
    });
    btn.addEventListener("keyup", function (ev) {
      if (ev.key === " " || ev.key === "Enter") {
        stopRepeating();
      }
    });
  });

  window.addEventListener("pointerup", stopRepeating);
  window.addEventListener("blur", stopRepeating);

  joinForm.addEventListener("submit", async function (ev) {
    ev.preventDefault();
    joinErrorEl.hidden = true;
    var handle = (handleInput.value || "").trim();
    if (!handle) return;

    try {
      var resp = await fetch(API_BASE + "/api/arena/join", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ handle: handle })
      });
      var data = await resp.json();
      if (!resp.ok) {
        joinErrorEl.textContent = data.detail || "Could not join arena";
        joinErrorEl.hidden = false;
        return;
      }
      setPlayer(data);
      refreshArena();
    } catch (_) {
      joinErrorEl.textContent = "Unable to reach arena controller";
      joinErrorEl.hidden = false;
    }
  });

  function renderStatus(statusData) {
    var isPressure = statusData.site_status === "under pressure";
    statusPill.textContent = statusData.site_status || "holding";
    statusPill.className = "status-pill " + (isPressure ? "pressure" : "holding");
    blockedPctEl.textContent = Number(statusData.blocked_pct || 0).toFixed(1) + "%";
    p95El.textContent = Number(statusData.real_user_p95_ms || 0).toFixed(1) + " ms";
    availEl.textContent = Number(statusData.availability_pct || 100).toFixed(1) + "%";
  }

  function renderLeaderboard(lbData) {
    var players = Array.isArray(lbData.leaderboard) ? lbData.leaderboard : [];
    var total = Number(lbData.total_players || players.length);
    playerCountEl.textContent = total + (total === 1 ? " player" : " players");

    if (!players.length) {
      leaderboardEl.innerHTML = '<p class="empty-msg">No players yet. Join above to kick off the arena.</p>';
      return;
    }

    leaderboardEl.innerHTML = "";
    players.forEach(function (p) {
      var isMe = currentPlayer && p.player_id === currentPlayer.player_id;
      if (isMe) {
        updatePlayerStats(p);
      }

      var row = document.createElement("div");
      row.className = "lb-row" + (isMe ? " me" : "");

      var left = document.createElement("div");
      left.className = "lb-left";

      var rank = document.createElement("span");
      rank.className = "lb-rank";
      rank.textContent = "#" + p.rank;

      var info = document.createElement("div");
      var handle = document.createElement("div");
      handle.className = "lb-handle";
      handle.textContent = p.handle + (isMe ? " (you)" : "");

      var meta = document.createElement("div");
      meta.className = "lb-meta";
      meta.textContent = p.blocked + "/" + p.attempts + " blocked · impact " + p.impact;

      info.appendChild(handle);
      info.appendChild(meta);
      left.appendChild(rank);
      left.appendChild(info);

      var score = document.createElement("span");
      score.className = "lb-score";
      score.textContent = p.score + " pts";

      row.appendChild(left);
      row.appendChild(score);
      leaderboardEl.appendChild(row);
    });
  }

  async function refreshArena() {
    try {
      var statusUrl = API_BASE + "/api/arena/status";
      if (currentPlayer && currentPlayer.player_id) {
        statusUrl += "?player_id=" + encodeURIComponent(currentPlayer.player_id);
      }
      var results = await Promise.all([
        fetch(statusUrl),
        fetch(API_BASE + "/api/arena/leaderboard")
      ]);
      if (results[0].ok) {
        var statusData = await results[0].json();
        renderStatus(statusData);
        if (currentPlayer && Object.prototype.hasOwnProperty.call(statusData, "player")) {
          if (statusData.player) {
            updatePlayerStats(statusData.player);
          } else {
            resetSession();
          }
        }
      }
      if (results[1].ok) {
        renderLeaderboard(await results[1].json());
      }
      pollMetaEl.textContent = "Updated " + new Date().toLocaleTimeString();
    } catch (_) {
      pollMetaEl.textContent = "Reconnecting to arena...";
    }
  }

  var saved = loadSession();
  if (saved && saved.player_id) {
    setPlayer(saved);
  }
  refreshArena();
  window.setInterval(refreshArena, 1000);
})();
