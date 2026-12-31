# Documentation Catalog

This generated index lists Markdown documentation throughout `biochar_app`.
Paths are relative to the repository root. Regenerate it with:

```bash
python biochar_app/scripts/dev-tools/build_documentation_catalog.py
```

Documents indexed: **76**

Status meanings: **current** is maintained guidance; **reference** is useful
background; **generated** is produced by code; **historical** is archived context.

## Archive and historical notes

### Field Log for fetch_table1_live Experiments

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/fetch_table1_live_field_log.md`
- **Status:** historical
- **Summary:** - Pre-hello injection from disk - We can load ASCII-hex _raw.hex files, split BD-framed messages, and pick the 0xAF hello frame(s). - The tool sends that 0xAF pre-hello and consistently gets a reply (0xEF NAK) from...

### PakBus Data Pipeline — Master Notes

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_master.md`
- **Status:** historical
- **Summary:** Status (2025-10-20): Live pull of Table 1 via multi-hop PakBus is working robustly using BD-framed “HELLO” + replay of captured TX frames, with float-decoding knobs tuned per leaf/slice. This doc collects TL;DR,...

### PakBus Data Pipeline — Master Notes

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_notes_master.md`
- **Status:** historical
- **Summary:** Status (2025-10-20): Live pull of Table 1 via multi-hop PakBus is working robustly using BD-framed “HELLO” + replay of captured TX frames, with float-decoding knobs tuned per leaf/slice. This doc collects TL;DR,...

### PakBus Error and Fix Log

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_notes_v9.md`
- **Status:** historical
- **Summary:** - Logging errors: “ValueError: incomplete format key” Switched the root logger to {}-style formatting (logging.basicConfig(..., style='{' )) to avoid stray % characters in packet-dump log messages breaking the formatter.

### PakBus Fetch Attempts – Corrected Notes (v4)

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_notes_v4.md`
- **Status:** historical
- **Summary:** - S1M’s PakBus address is 3, not 0x79 (121). - Earlier experiments using --leaf 121 were invalid and guaranteed to fail. - All retry plans must use the correct PakBus addresses (2–13) from PC400 or config.py.

### PakBus Hex Summary

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_hex_summary_v1.md`
- **Status:** historical
- **Summary:** This file collects all key hex values and inner payloads identified so far.

### PakBus Live Pull Notes (v5 – refreshed 2025-10-07T20:11:07.070651Z)

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_notes_v5.md`
- **Status:** historical
- **Summary:** These notes consolidate what’s working now for live “pull” of Table 1 values from Campbell Scientific nodes on the multi‑hop PakBus path. They reflect the latest scripts, signatures, and tuning we validated in Oct...

### Pakbus Master Notes

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_master_notes.md`
- **Status:** historical
- **Summary:** - 2025-09-30 – Initial merge of pakbus_hex_summary_v1.md and pakbus_notes_v5.md

### PakBus Notes v6

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_notes_v6.md`
- **Status:** historical
- **Summary:** Issue: bus.get_collectdata_cmd() returns a tuple (cmd_bytes, txn_id). Calling bus.write(cmd) directly caused:

### PakBus Notes v6

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_notes_v7.md`
- **Status:** historical
- **Summary:** Issue: bus.get_collectdata_cmd() returns a tuple (cmd_bytes, txn_id). Calling bus.write(cmd) directly caused:

### PakBus Notes v8

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_notes_v8.md`
- **Status:** historical
- **Summary:** 1. install_url_override - Changed from install_url_override(router=router, src=src_addr, leaf=dest_addr) to a simple call install_url_override() since the override picks up configuration from environment.

### pakbus_notes_v2

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/pakbus_notes_v2.md`
- **Status:** historical
- **Summary:** This is an updated version of the previous notes file. It incorporates the latest run results and clarifications.

### Summary of Biochar Data Download Project

- **Path:** `biochar_app/markdown/chat_summaries/archive_md/biochar_data_pipeline_summary.md`
- **Status:** historical
- **Summary:** The Biochar Water Conservation website is a data‑visualization platform for the Biochar Water Conservation study. It uses Python (FastAPI) to expose API endpoints and Jinja2 templates to display plots and dashboards...

## Component guides and README files

### Bulk Download Notes

- **Path:** `biochar_app/markdown/readmes/bulk_download_notes.md`
- **Status:** current
- **Summary:** Bulk Download Notes

### Plot Download All Notes

- **Path:** `biochar_app/markdown/readmes/plot_download_all_notes.md`
- **Status:** current
- **Summary:** Plot Download Notes - All

### Plot Download Ratio Notes

- **Path:** `biochar_app/markdown/readmes/plot_download_ratio_notes.md`
- **Status:** current
- **Summary:** Plot Download Notes - Ratio

### Plot Download Raw Notes

- **Path:** `biochar_app/markdown/readmes/plot_download_raw_notes.md`
- **Status:** current
- **Summary:** Plot Download Notes - Raw

### Summary Download Notes

- **Path:** `biochar_app/markdown/readmes/summary_download_notes.md`
- **Status:** current
- **Summary:** Summary Statistics Notes

## Generated analyses and reports

### Irrigation Meter Photos

- **Path:** `biochar_app/data-processed/management/irrigation/photos/README.md`
- **Status:** generated
- **Summary:** This directory contains the canonical photo archive and supporting files used to extract, review, and maintain irrigation meter readings.

## Generated website content

### Acknowledgements

- **Path:** `biochar_app/markdown/outputs_md/acknowledgements.md`
- **Status:** generated
- **Summary:** The Fruita Biochar Research Project had its roots in an experiment performed at the local farm of principal investigator Michael Lobato with input from Citizens for Clean Air, Grand Junction (CCA) member, Gerald C....

### Documentation Catalog

- **Path:** `biochar_app/docs/documentation_catalog.md`
- **Status:** generated
- **Summary:** This generated index lists Markdown documentation throughout biochar_app. Paths are relative to the repository root. Regenerate it with:

### Experimentdesign

- **Path:** `biochar_app/markdown/outputs_md/experimentDesign.md`
- **Status:** generated
- **Summary:** As discussed in the Introduction tab, the process of making biochar leaves massive amounts of space available in the biochar pores where water, nutrients, and soil biota can be stored. In a desert environment like...

### Help Main

- **Path:** `biochar_app/markdown/outputs_md/help_main.md`
- **Status:** generated
- **Summary:** Use this page to explore the continuously collected data. For the most part, the data are displayed for a year or a subset of a year and a single variable at a time, at various resolutions, from 15 minutes to the...

### Help Summary

- **Path:** `biochar_app/markdown/outputs_md/help_summary.md`
- **Status:** generated
- **Summary:** Explains how to switch units, filter and refresh Summary Statistics, and download the displayed results.

### Intro

- **Path:** `biochar_app/markdown/outputs_md/intro.md`
- **Status:** generated
- **Summary:** The Fruita Biochar Project is completing its fourth year in 2026. Please explore the website. If you encounter a problem or have a suggestion for improvement, please email nelson.gerald.c@gmail.com.

### Techdetails

- **Path:** `biochar_app/markdown/outputs_md/techDetails.md`
- **Status:** generated
- **Summary:** Data on soil volumetric water content (VWC), bulk electrical conductivity (EC), and temperature (°C) are collected from 12 Campbell Scientific CR206X data loggers, arranged 3 each in each of the 4 strips. Each data...

### What Is Biochar

- **Path:** `biochar_app/markdown/outputs_md/what_is_biochar.md`
- **Status:** generated
- **Summary:** Biochar is the solid material produced when biomass is heated in an oxygen-limited environment (International Biochar Initiative). The internal surface area of its pore structure can reach approximately 2,000 square...

## Geospatial workflows

### Fruita Biochar Field Layout

- **Path:** `biochar_app/geospatial/field_layout/README.md`
- **Status:** current
- **Summary:** This directory contains the permanent geospatial reference layers for the CSU Fruita Biochar Irrigation Experiment.

### Fruita LiDAR Data

- **Path:** `biochar_app/geospatial/lidar/README.md`
- **Status:** current
- **Summary:** Mesa County, Colorado QL2 LiDAR

### Readme

- **Path:** `biochar_app/geospatial/lidar/pipelines/README.md`
- **Status:** current
- **Summary:** fruita_ground_dem_2016_2ft.json

## Operations and workflows

### Automatic irrigation refresh

- **Path:** `biochar_app/docs/operations/automatic_irrigation_refresh.md`
- **Status:** current
- **Summary:** The daily --operational-update now refreshes irrigation as well as logger and weather products. No Microsoft account or OneDrive desktop application is needed.

### Deploying Updates to the Biochar Website

- **Path:** `biochar_app/docs/operations/deploy_to_main.md`
- **Status:** current
- **Summary:** This document describes the standard workflow for moving approved code and data from development on a local computer into production.

### Irrigation Analysis Pipeline

- **Path:** `biochar_app/docs/operations/irrigation_analysis_pipeline.md`
- **Status:** current
- **Summary:** This is the canonical operations guide for rebuilding and interpreting the Biochar project's irrigation-response analysis. It documents which program owns each stage, how timestamps are interpreted, and which outputs...

### Laboratory data update pipeline

- **Path:** `biochar_app/docs/operations/lab_data_pipeline.md`
- **Status:** current
- **Summary:** This document describes how laboratory and field-biomass data move from their respective source files into the Lab-Based Results tab. The project master workbook is one source, not a container for all laboratory data.

### Logger Power and Missing-Data Troubleshooting

- **Path:** `biochar_app/docs/operations/logger_power_troubleshooting.md`
- **Status:** current
- **Summary:** Use this procedure when a field logger stops recording, becomes unreachable, records low BattV_Min, or appears to operate only during daylight. It separates faults in the solar panel, charge controller, battery,...

### PakBus router reachability and recovery

- **Path:** `biochar_app/docs/operations/pakbus_network_recovery.md`
- **Status:** current
- **Summary:** This runbook covers failures of the ASUS network path used by the automated PakBus download. It is separate from logger battery and solar-power diagnosis.

### Source-data backup to Lightsail object storage

- **Path:** `biochar_app/docs/operations/source_data_backup.md`
- **Status:** current
- **Summary:** This process preserves source evidence that cannot be recreated from project code alone. It copies approved files from the acquisition server to the private, versioned biochar-research-backup-gcn2026 Lightsail bucket....

### Website links for reports and other documents

- **Path:** `biochar_app/docs/operations/website_deep_links.md`
- **Status:** current
- **Summary:** The website supports stable links to a major tab and, where useful, to a specific heading within that tab. These links are intended for the project report, presentations, email, and other documents outside the website.

### 🛠️ Irrigation Overlay Update Notes

- **Path:** `biochar_app/docs/operations/irrigation_overlay_update_notes.md`
- **Status:** current
- **Summary:** This document summarizes the integration of irrigation overlay functionality into the Plotly plot generation process.

## Other project documentation

### Thresholds and Range Checks: ETL vs Diagnostics

- **Path:** `biochar_app/diagnostics/THRESHOLDS_NOTE.md`
- **Status:** reference
- **Summary:** This project uses two different kinds of “thresholding,” with different goals:

## Project development

### Architecture, Documentation, and Website Harmonization Proposal

- **Path:** `biochar_app/docs/project/architecture_harmonization_proposal.md`
- **Status:** current
- **Summary:** The architecture document, repository, and website should use the same core vocabulary, but they should not be forced into identical structures.

### Binary Table1 decoder review

- **Path:** `biochar_app/docs/project/etf_decoder_review.md`
- **Status:** current
- **Summary:** The former biochar_app/etf.py decoded one 44-byte Campbell Table1 record and was exported as biochar_app.decode_row. Nothing in the repository called the function, no test covered it, and the project has no active...

### Biochar Application Architecture and Development Status

- **Path:** `biochar_app/docs/application_architecture_status.md`
- **Status:** current
- **Summary:** This document explains the Biochar Water Conservation application's research purpose, data lifecycle, software responsibilities, scientific-analysis workflows, publication system, and development priorities.

### Current Application Structure

- **Path:** `biochar_app/docs/project/app_structure.md`
- **Status:** current
- **Summary:** The Biochar Water Conservation website is a FastAPI application with Jinja2 templates and a JavaScript browser interface.

### Data and research-output manifest

- **Path:** `biochar_app/docs/project/data_and_research_output_manifest.md`
- **Status:** current
- **Summary:** This inventory distinguishes source evidence, application data, deployment products, and research records so later cleanup decisions can be made safely.

### File retirement audit

- **Path:** `biochar_app/docs/project/file_retirement_audit.md`
- **Status:** current
- **Summary:** This audit identifies files that may no longer contribute to the current application, data pipelines, research workflows, or operational recovery. It is deliberately narrower than a directory refactor. Its purpose is...

### Function Catalog

- **Path:** `biochar_app/docs/project/function_catalog.md`
- **Status:** current
- **Summary:** This file is generated from Python AST metadata and JavaScript source patterns. Regenerate both the Markdown and JSON catalogs with:

### Historical PakBus code review

- **Path:** `biochar_app/docs/project/pakbus_historical_review.md`
- **Status:** current
- **Summary:** The supported PakBus system has a clear boundary:

### Management-data builder review

- **Path:** `biochar_app/docs/project/management_builder_review.md`
- **Status:** current
- **Summary:** tools/extract_management_data.py was an early combined irrigation and fertilizer workbook extractor. It is no longer a runnable or supported command. The maintained ETL directly invokes the dedicated, tested builders:

### Private usage dashboard design

- **Path:** `biochar_app/docs/project/usage_tracking_design.md`
- **Status:** current
- **Summary:** Add anonymous usage reporting to the existing FastAPI website while keeping the dashboard separate and private. Reporting days use America/Denver. The public website remains available without login.

### Smoke Tests

- **Path:** `biochar_app/docs/project/testing.md`
- **Status:** current
- **Summary:** Verify that major website functions still work after code changes.

### TOA5 reader consolidation review

- **Path:** `biochar_app/docs/project/toa5_reader_review.md`
- **Status:** current
- **Summary:** scripts/logger_toa5.py describes itself as the canonical reader for Campbell Scientific TOA5 .dat files, but no current application or diagnostic module imports it. The active ETL contains separate implementations of...

### Water-balance document review, 2026-10-18

- **Path:** `biochar_app/docs/project/water_balance_document_review_2026-10-18.md`
- **Status:** current
- **Summary:** This review explains how the project's overlapping water-balance documents were compared and how their useful content was incorporated into one maintained Markdown source.

### Website, pipeline, research, and development inventory

- **Path:** `biochar_app/docs/project/refactor_inventory.md`
- **Status:** current
- **Summary:** No directory migration has begun. Reviewed obsolete files were retired in the preceding cleanup commits, so this inventory now describes the smaller active tree rather than the historical experiments preserved in Git...

### 🛠 Developer Notes

- **Path:** `biochar_app/docs/project/developer_notes.md`
- **Status:** current
- **Summary:** This file collects hard-won solutions and best practices for maintaining and extending the Biochar Water Conservation App frontend and backend.

## Research and scientific methods

### CS650 bulk-EC temperature-normalization assessment

- **Path:** `biochar_app/docs/research/ec25_temperature_sensitivity_assessment.md`
- **Status:** current
- **Summary:** Do not replace, relabel, or rewrite the measured CS650 electrical-conductivity series. If EC25 is offered, offer it only as a separate, optional research series named “Bulk EC normalized to 25 °C (generic manufacturer...

### Flow rate, wetting-front advance, and the unresolved water balance

- **Path:** `biochar_app/docs/research/irrigation_flow_water_balance/irrigation_flow_water_balance_report.md`
- **Status:** current
- **Summary:** This analysis uses the corrected 2023–2026 logger timestamps and treats Top→Bottom travel as the primary horizontal-advance outcome. Middle timing is retained as a separate spatial-coverage diagnostic; strict...

### Historical preliminary analysis: biochar, microbes, and nutrients, 2023–2025

- **Path:** `biochar_app/docs/research/soil_health/biochar_microbe_nutrient_summary_2023-2025.md`
- **Status:** current
- **Summary:** This analysis was moved from the ignored biochar_app/results/ directory so that its observations and supporting tables would not be lost. It is useful as a starting point for renewed soil-health, nutrient-needs, and...

### Irrigation flow and water-balance research outputs

- **Path:** `biochar_app/docs/research/irrigation_flow_water_balance/README.md`
- **Status:** current
- **Summary:** The complete analysis report is irrigation_flow_water_balance_report.md.

### July 4 irrigation-cessation screening analysis

- **Path:** `biochar_app/docs/research/water_balance/irrigation_cessation_july4_2026-10-21.md`
- **Status:** current
- **Summary:** - BC50/CON50 (S1/S2): On July 4, 2026, the biochar strip contained +0.507 inch relative to its control in the represented profile. If that difference were fully plant-available, it equals +2.2 days of pasture use at...

### Persistent deep-over-shallow VWC at S3 and S4: diagnostic audit

- **Path:** `biochar_app/docs/research/s3_s4_multiyear_water_audit/s3_s4_multiyear_water_audit.md`
- **Status:** current
- **Summary:** This audit addresses a persistent and unexplained pattern in the soil-moisture record: volumetric water content (VWC) at 18 inches is almost always higher than the corresponding 6- and 12-inch measurements at S3—most...

### Shallow-layer water retention in biochar and control strips

- **Path:** `biochar_app/docs/research/water_balance/shallow_layer_water_retention_2026-10-21.md`
- **Status:** current
- **Summary:** - BC50/CON50 (S1/S2): Across matched irrigation events, the biochar strip averaged +0.253 inch (+4.2 VWC percentage points) relative to its control. The 2026 matched-event mean was +0.384 inch (+6.4 VWC percentage...

### Six-inch EC behavior between irrigation events

- **Path:** `biochar_app/docs/research/ec_irrigation_interval_analysis.md`
- **Status:** current
- **Summary:** This analysis separates the moisture, temperature, and paired-strip components of the six-inch EC signal. It uses 67 complete inter-irrigation intervals and 6,495 strip-position daily records from 2023-05-24 through...

### Six-inch soil electrical-conductivity patterns and shallow laboratory chemistry

- **Path:** `biochar_app/docs/research/ec_moisture_temperature_adjusted_analysis.md`
- **Status:** current
- **Summary:** Electrical conductivity (EC) measures how readily the soil–water system conducts electricity. Conductivity increases as the concentration and mobility of dissolved ions increase. A ratio above 1 therefore means higher...

### Soil-health results inventory, 2026-10-17

- **Path:** `biochar_app/docs/research/soil_health/soil_health_results_inventory_2026-10-17.md`
- **Status:** current
- **Summary:** This dated inventory records the preservation and initial classification of a small set of historical soil-health analysis files. The files had been stored under the ignored biochar_app/results/ directory, which meant...

### Soil-water storage and irrigation water-balance equations

- **Path:** `biochar_app/docs/research/water_balance/water_balance_equations.md`
- **Status:** current
- **Summary:** This document is the maintained technical reference for the soil-water storage and irrigation water-balance quantities used by the project. It is intended to replace a small family of LaTeX, generated HTML, and Word...

## Research and working notes

### Biochar Website Deployment Checklist (Test → Production)

- **Path:** `biochar_app/markdown/chat_summaries/biochar_deployment_checklist.md`
- **Status:** reference
- **Summary:** Production = biochar-webserver Test = biochar-test-fetch Code = GitHub (main ← etl-refactor) Data = rsync (parquet + downloads)

### Soil Organic Carbon and Organic Matter Dynamics by Strip, 2023–2025

- **Path:** `biochar_app/markdown/chat_summaries/deep-research_carbon-report.md`
- **Status:** reference
- **Summary:** The attached dataset reports soil organic matter by loss-on-ignition (LOI) as a percent (organic_matter_loi_pct) at six sampling events from 2023-03-31 (baseline) through 2025-11-03 for all four strips. Because the...

## Technical reference

### PakBus packet-forensics history

- **Path:** `biochar_app/docs/reference_notes/pakbus_packet_forensics_history.md`
- **Status:** reference
- **Summary:** Before the current PakBus downloader was completed, PC400 Serial Port Monitor (.spm) sessions and Wireshark captures were inspected to understand the traffic between the Campbell Scientific base station and the field...

## Website and technical reference

### Accessing the IPv6 CR800 Network from Any Internet Connection

- **Path:** `biochar_app/markdown/Accessing_IPv6_only_CR800_from_IPv4_only_networks_v3.md`
- **Status:** reference
- **Summary:** This document describes how to use Campbell Scientific PC400 to reach the Fruita CR800/PakBus network from home, hotels, IPv4-only networks, and a Windows VM running under Parallels.

### Carbohydrates & Energy Partitioning (NIR Clean Data — Set 2)

- **Path:** `biochar_app/markdown/nir_set2_carbohydrates_energy_partitioning.md`
- **Status:** reference
- **Summary:** Set 2 focuses on non-structural carbohydrates that influence: - rapid energy availability, - rumen fermentation dynamics, - and plant stress/seasonal physiology.

### Cr650 Sensor Summary

- **Path:** `biochar_app/markdown/CR650_sensor_summary.md`
- **Status:** reference
- **Summary:** The CS650 Water Content Reflectometer measures volumetric water content (VWC) by probing the soil’s dielectric constant via high-frequency electromagnetic waves. Its key specifications and operating principles are:

### Digestibility Metrics (NIR Clean Data — Set 4)

- **Path:** `biochar_app/markdown/nir_set4_digestibility_metrics.md`
- **Status:** reference
- **Summary:** Set 4 focuses on variables that more directly describe digestibility and fiber utilization, often important for: - predicting intake and animal performance, - understanding forage quality changes with maturity, - and...

### GitHub Management for Precompute Script and Project

- **Path:** `biochar_app/markdown/githubManagement.md`
- **Status:** reference
- **Summary:** Create a .gitignore file in the root of your project with the following content:

### Minerals & Ash (NIR Clean Data — Set 3)

- **Path:** `biochar_app/markdown/nir_set3_minerals_ash.md`
- **Status:** reference
- **Summary:** Set 3 tracks mineral content and ash. This is useful for: - linking soil chemistry and amendments to plant mineral uptake, - diagnosing nutrient imbalances, - and understanding forage mineral supply (especially for...

### Pasture Quality Metrics (NIR Clean Data — Set 1)

- **Path:** `biochar_app/markdown/nir_set1_pasture_quality_metrics.md`
- **Status:** reference
- **Summary:** Set 1 is a compact, interpretable snapshot of forage quality. It emphasizes variables that are: - widely used in forage science, - comparable across dates and years, - and directly useful for comparing treatment...
