"use strict";

(function () {
  var stage = document.getElementById("stage");
  var statusEl = document.getElementById("demoStatus");
  var buttons = document.querySelectorAll(".controls button[data-view]");

  function setView(view) {
    if (!stage) return;
    var normalized = view === "alpha" || view === "bravo" ? view : "split";
    stage.classList.remove("only-alpha", "only-bravo");
    if (normalized === "alpha") stage.classList.add("only-alpha");
    if (normalized === "bravo") stage.classList.add("only-bravo");
    buttons.forEach(function (btn) {
      var active = btn.getAttribute("data-view") === normalized;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-pressed", active ? "true" : "false");
    });
  }

  buttons.forEach(function (btn) {
    btn.addEventListener("click", function () {
      setView(btn.getAttribute("data-view") || "split");
    });
  });

  var params = new URLSearchParams(window.location.search);
  var initialView = params.get("view");
  if (initialView === "alpha" || initialView === "bravo" || initialView === "split") {
    setView(initialView);
  }

  if (statusEl && typeof fetch === "function") {
    fetch("/health", { credentials: "same-origin" })
      .then(function (resp) {
        if (!resp.ok) throw new Error("HTTP " + resp.status);
        return resp.json();
      })
      .then(function (data) {
        var count = Array.isArray(data.stations) ? data.stations.length : 0;
        if (data && data.ok && count > 0) {
          statusEl.textContent = data.stations.join(" <-> ") + " live";
          statusEl.classList.add("ok");
        } else {
          statusEl.textContent = "degraded";
        }
      })
      .catch(function () {
        statusEl.textContent = "offline";
      });
  }
})();
