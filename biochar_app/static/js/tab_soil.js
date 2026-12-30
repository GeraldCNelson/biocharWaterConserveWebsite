// static/js/tab_soil.js
//
// Simple renderer for Soil Chemistry + Soil Biological Health tabs.
// Uses shared helpers in tables.js so Soil/NIR/Biomass all behave consistently.

import { makeSetSectionTitle, renderLabContents } from "./tab_ui.js?v=lab-contents-1";
import { normalizePayload, renderOneSetFromPayload } from "./tables.js?v=lab-date-columns-1";
import { fetchJson } from "./api_requests.js";
import { showLoadingOverlay, hideLoadingOverlay } from "./ui_loading.js";

/**
 * @param {{
 *   containerId: string,
 *   endpoint: string,
 *   fallbackLabel: string,
 *   subtitleText?: string
 * }} param0
 * @returns {Promise<void>}
 */
async function renderSoilTab({
  containerId,
  endpoint,
  fallbackLabel,
  subtitleText = "",
}) {
  const container = document.getElementById(containerId);
  if (!container) {
    console.warn(`Soil container #${containerId} not found.`);
    return;
  }

  // Prevent double-render if the user clicks tabs repeatedly
  if (container.dataset.rendered || container.dataset.rendering) return;
  container.dataset.rendering = "true";

  // Show overlay and clear content
  container.innerHTML = "";
  showLoadingOverlay(container, "Loading");

  try {
    const rawPayload = await fetchJson(endpoint);
    const payload = normalizePayload(rawPayload);

    if (!payload || !Array.isArray(payload.sets) || payload.sets.length === 0) {
      const pre = document.createElement("pre");
      pre.className = "alert alert-warning";
      pre.textContent =
        "Endpoint returned JSON but not in a recognized shape.\n\n" +
        JSON.stringify(rawPayload, null, 2);
      container.appendChild(pre);
      return;
    }

    for (const setPayload of payload.sets) {
      const label = setPayload.label || fallbackLabel;
      const note =  setPayload.note || subtitleText || "";

      const setWrapper = document.createElement("div");
      setWrapper.className = "mb-4";
      container.appendChild(setWrapper);

      const titleEl = makeSetSectionTitle(label, note, "soil");
      setWrapper.appendChild(titleEl);

      const bodyEl = document.createElement("div");
      bodyEl.className = "soil-set-body";
      setWrapper.appendChild(bodyEl);

      renderOneSetFromPayload(bodyEl, setPayload);
    }

    renderLabContents(container);
    container.dataset.rendered = "true";
  } catch (err) {
    console.error(`Failed to render ${containerId}:`, err);

    const div = document.createElement("div");
    div.className = "alert alert-danger";
    div.textContent = "Failed to load tables. Check server logs.";
    container.appendChild(div);
  } finally {
    hideLoadingOverlay(container);
    delete container.dataset.rendering;
  }
}

// Public entry points used by main.js
export async function renderSoilChemTable() {
  return renderSoilTab({
    containerId: "soilchem-content",
    endpoint: "/api/lab_table/soilchem", // ✅ switched to unified endpoint
    fallbackLabel: "Soil Chemistry",
  });
}

export async function renderSoilBioTable() {
  return renderSoilTab({
    containerId: "soilbio-content",
    endpoint: "/api/lab_table/soilbio", // ✅ switched to unified endpoint
    fallbackLabel: "Soil Biological Health",
  });
}