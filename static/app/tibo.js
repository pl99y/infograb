export function createTiboModule() {
  const link = document.getElementById("tibo");
  const label = link.querySelector("span");
  let snapshot;

  function updateHeader() {
    if (!snapshot) return;
    const now = Date.now();
    const reset = new Date(snapshot.last_reset_at);
    const updated = new Date(snapshot.updated_at);
    const minutes = Math.max(0, Math.floor((now - reset) / 60000));
    const hours = Math.floor(minutes / 60);
    const recent = hours < 24;
    const stale = now - updated > 3600000;
    const age = recent ? (hours ? hours + "h " : "") + minutes % 60 + "m"
      : Math.floor(hours / 24) + "d " + hours % 24 + "h";
    label.textContent = (recent ? "↻ RESET " : "↻ Tibo ") + age;
    link.classList.toggle("recent", recent);
    const lines = ["Tibo · 上次确认重置 " + reset.toLocaleString("zh-CN")];
    if (stale) lines.push("数据未及时更新，暂停显示预测");
    else for (const h of [24, 48]) {
      const p = snapshot["rounded_" + h + "h"];
      if (Number.isFinite(p)) lines.push("未来 " + h + " 小时重置预测 " + p + "%");
    }
    lines.push("来源更新 " + updated.toLocaleString("zh-CN"), "Data: codex-reset.com");
    link.title = lines.join("\n");
    link.setAttribute("aria-label", link.title);
    link.hidden = false;
  }

  async function refresh() {
    const response = await fetch("./data/tibo_reset.json", {cache: "no-cache"});
    if (!response.ok) return;
    const next = await response.json();
    if (!(Date.parse(next?.last_reset_at) <= Date.parse(next?.updated_at))) return;
    snapshot = next;
    updateHeader();
  }
  return {refresh, updateHeader};
}
