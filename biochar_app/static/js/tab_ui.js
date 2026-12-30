// biochar_app/static/js/tab_ui.js

import { addHeadingAnchors } from "./deep_links.js?v=lab-contents-1";

/**
 * Shared section title builder for “table tabs” (NIR / Soil / Biomass).
 *
 * variant:
 *  - "nir"  -> uses nir-* CSS classes
 *  - "soil" -> uses soil-* CSS classes
 *  - any other string -> generic classes
 */
/**
 * @param {string} titleText
 * @param {string} [subtitleText]
 * @param {string} [variant]
 */
export function makeSetSectionTitle(titleText, subtitleText = "", variant = "nir") {
  const section = document.createElement("div");

  const v = (variant || "").toLowerCase().trim();
  if (v === "soil") {
    section.className = "soil-set-section mb-4";
  } else if (v === "nir") {
    section.className = "nir-set-section";
  } else {
    section.className = "set-section mb-4";
  }

  const h4 = document.createElement("h4");
  if (v === "soil") h4.className = "soil-set-title mb-2";
  else if (v === "nir") h4.className = "nir-set-title";
  else h4.className = "set-title mb-2";
  h4.textContent = titleText;
  section.appendChild(h4);

  if (subtitleText) {
    const p = document.createElement("p");
    if (v === "soil") p.className = "text-muted soil-set-subtitle";
    else if (v === "nir") p.className = "text-muted nir-set-subtitle";
    else p.className = "text-muted set-subtitle";
    p.textContent = subtitleText;
    section.appendChild(p);
  }

  return section;
}

let headerObserver;

/**
 * Link to the sections and tables the lab renderer actually produced.
 * @param {HTMLElement} container
 */
export function renderLabContents(container) {
  const nav = container.closest(".lab-results-layout")?.querySelector(".lab-contents");
  if (!(nav instanceof HTMLElement)) return;

  addHeadingAnchors(container);
  const list = document.createElement("ul");
  let items = null;
  for (const heading of container.querySelectorAll("h4[id], h6[id]")) {
    const entry = document.createElement("li");
    const link = document.createElement("a");
    link.href = `#${heading.id}`;
    link.textContent = heading.textContent;
    heading.setAttribute("tabindex", "-1");
    entry.appendChild(link);

    if (heading.tagName === "H4") {
      list.appendChild(entry);
      items = document.createElement("ul");
      entry.appendChild(items);
    } else {
      (items ?? list).appendChild(entry);
    }
  }

  if (!list.childElementCount) return;
  nav.appendChild(list);
  nav.hidden = false;

  const header = document.getElementById("sticky-header");
  if (header && !headerObserver) {
    const updateHeaderHeight = () => {
      document.documentElement.style.setProperty(
        "--lab-header-height", `${header.getBoundingClientRect().height}px`
      );
    };
    updateHeaderHeight();
    headerObserver = new ResizeObserver(updateHeaderHeight);
    headerObserver.observe(header);
  }
}
