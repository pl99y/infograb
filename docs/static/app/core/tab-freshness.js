import { getFreshness, renderFreshness } from "./export-meta.js?v=63";

export function renderTabFreshness(header, buttons, key, active, files, fallback) {
  renderFreshness(header, [files[active]], fallback);
  for (const button of buttons || []) {
    const info = getFreshness([files[button.dataset[key]]]);
    button.title = info.title || "";
    let dot = button.querySelector(".fetch-failure");
    if (info.failed && !dot) {
      dot = document.createElement("span");
      dot.className = "fetch-failure";
      dot.textContent = "●";
      dot.style.cssText = "color:#f05252;font-size:9px;margin-left:4px";
      dot.setAttribute("role", "img");
      dot.setAttribute("aria-label", "采集失败");
      button.append(dot);
    } else if (!info.failed) {
      dot?.remove();
    }
  }
}
