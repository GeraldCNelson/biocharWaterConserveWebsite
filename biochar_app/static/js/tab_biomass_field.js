// static/js/tab_biomass_field.js
//
// Biomass Samples and Fertilizer Recommendations tab renderer.

import { fetchJson } from "./api_requests.js";
import { normalizePayload, renderOneSetFromPayload } from "./tables.js?v=lab-date-columns-1";
import { makeSetSectionTitle, renderLabContents } from "./tab_ui.js?v=lab-contents-1";

export async function renderBiomassFieldTables() {
  const container = document.getElementById("biomass-field-content");
  if (!container) {
    console.warn("Biomass Field container #biomass-field-content not found.");
    return;
  }

  // Prevent double-render if the user clicks tabs repeatedly
  if (container.dataset.rendered || container.dataset.rendering) return;
  container.dataset.rendering = "true";

  container.innerHTML = "";

  const loading = document.createElement("div");
  loading.className = "text-muted";
  loading.textContent = "Loading…";
  container.appendChild(loading);

  try {
    // ✅ switched to unified endpoint
    const rawPayload = await fetchJson("/api/lab_table/biomass_field");
    loading.remove();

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
      const label = setPayload.label || "Biomass Samples and Fertilizer Recommendations";
      const description = setPayload.note ||
        "Rows: field locations (e.g., S1T/S1M/S1B). Columns: sampling dates. Values are dry biomass (g).";

      const section = makeSetSectionTitle(
        label,
        description,
        "nir"
      );
      container.appendChild(section);

      renderOneSetFromPayload(section, setPayload);
    }

    renderLabContents(container);
    container.dataset.rendered = "true";
  } catch (err) {
    console.error("Failed to render Biomass Field tables:", err);
    loading.remove();

    const div = document.createElement("div");
    div.className = "alert alert-danger";
    div.textContent = "Failed to load Biomass Field tables. Check server logs.";
    container.appendChild(div);
  } finally {
    delete container.dataset.rendering;
  }
}
