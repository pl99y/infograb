import { setError, setLoading } from "../../core/dom.js?v=46";
import { STORAGE_KEYS } from "../../core/constants.js?v=46";
import { renderTabFreshness } from "../../core/tab-freshness.js";
import { renderAviationAlerts } from "./render-alerts.js?v=65";
import { renderAviationDisruptions } from "./render-disruptions.js?v=46";

export function createAviationModule(ctx) {
  const alertsContainer = document.getElementById("aviation-alerts-container");
  const disruptionsContainer = document.getElementById("aviation-disruptions-container");
  const updatedAt = document.getElementById("aviationUpdatedAt");
  const tabs = document.getElementById("aviationTabs");
  const alertsPanel = document.getElementById("aviationAlertsPanel");
  const disruptionsPanel = document.getElementById("aviationDisruptionsPanel");

  function applyTab() {
    tabs?.querySelectorAll(".aviation-tab-btn").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.tab === ctx.state.aviationTab);
    });

    alertsPanel?.classList.toggle("active", ctx.state.aviationTab === "alerts");
    disruptionsPanel?.classList.toggle("active", ctx.state.aviationTab === "disruptions");
    updateHeader();
    ctx.store.set(STORAGE_KEYS.aviationTab, ctx.state.aviationTab);
  }

  function updateHeader() {
    renderTabFreshness(updatedAt, tabs?.querySelectorAll(".aviation-tab-btn"), "tab", ctx.state.aviationTab, {
      alerts: "aviation_alerts.json", disruptions: "aviation_disruptions.json",
    }, ctx.state.aviationTab === "alerts" ? ctx.state.aviationAlerts?.[0]?.fetched_at
      : ctx.state.aviationDisruptions?.[0]?.fetched_at);
  }

  async function refresh() {
    setLoading(alertsContainer, "正在加载异常航班...");
    setLoading(disruptionsContainer, "正在加载机场扰动...");

    try {
      const [alerts, disruptions] = await Promise.all([
        ctx.api.get("/api/aviation/alerts?limit=30"),
        ctx.api.get("/api/aviation/disruptions?region=worldwide&direction=departures&limit=20"),
      ]);

      ctx.state.aviationAlerts = Array.isArray(alerts) ? alerts : [];
      ctx.state.aviationDisruptions = Array.isArray(disruptions) ? disruptions : [];

      renderAviationAlerts(alertsContainer, ctx.state.aviationAlerts);
      renderAviationDisruptions(disruptionsContainer, ctx.state.aviationDisruptions);

      updateHeader();
    } catch (error) {
      console.error("Failed to load aviation data:", error);
      updateHeader();
      setError(alertsContainer, "异常航班加载失败。");
      setError(disruptionsContainer, "机场扰动加载失败。");
    }
  }

  return {
    refresh,
    updateHeader,
    init() {
      tabs?.addEventListener("click", (event) => {
        const button = event.target.closest(".aviation-tab-btn");
        if (!button) return;
        const nextTab = button.dataset.tab;
        if (!nextTab) return;
        ctx.state.aviationTab = nextTab;
        applyTab();
      });

      applyTab();
    },
  };
}
