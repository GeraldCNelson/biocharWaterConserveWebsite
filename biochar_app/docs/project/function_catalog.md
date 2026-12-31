# Function Catalog

This file is generated from Python AST metadata and JavaScript source patterns.
Regenerate both the Markdown and JSON catalogs with:

```bash
python biochar_app/scripts/dev-tools/build_function_catalog.py
```

- Python functions and methods: **2126**
- JavaScript functions: **269**
- Files with Python parse errors: **0**

The JavaScript inventory covers source files and inline scripts in application
templates. It omits generated HTML reports and minified or vendored scripts.
Detection is heuristic, so some JS function and method syntaxes may be missed.

## Python

### `biochar_app/analytics/admin_routes.py`

- **`_private_headers() -> dict[str, str]`** — line 43; function; internal. No docstring.
- **`_validated_range(start: date, end: date) -> None`** — line 50; function; internal. No docstring.
- **`_require_admin_action_header(request: Request) -> None`** — line 57; function; internal. Reject cross-site attempts to change the internal-browser marker.
- **`usage_dashboard(request: Request, _admin: Annotated[str, Depends(require_usage_admin)]) -> HTMLResponse`** — line 68; async function; public/exported. Render the separate private dashboard shell.
- **`usage_summary(request: Request, _admin: Annotated[str, Depends(require_usage_admin)], end_date: date \| None=None, days: int=Query(default=30, ge=1, le=367)) -> JSONResponse`** — line 83; async function; public/exported. Return dashboard totals and breakdowns for one Mountain Time range.
- **`export_usage_csv(_admin: Annotated[str, Depends(require_usage_admin)], start_date: date, end_date: date) -> Response`** — line 130; async function; public/exported. Export daily public totals using Mountain Time reporting dates.
- **`internal_browser_status(request: Request, _admin: Annotated[str, Depends(require_usage_admin)]) -> JSONResponse`** — line 169; async function; public/exported. Report whether the current browser is excluded as an internal browser.
- **`mark_internal_browser(request: Request, _admin: Annotated[str, Depends(require_usage_admin)]) -> JSONResponse`** — line 184; async function; public/exported. Set a signed, identity-free internal-browser marker.
- **`unmark_internal_browser(request: Request, _admin: Annotated[str, Depends(require_usage_admin)]) -> JSONResponse`** — line 216; async function; public/exported. Remove the internal-browser marker from the current browser.

### `biochar_app/analytics/auth.py`

- **`usage_admin_auth_error_response(request: Request, exc: UsageAdminAuthError) -> HTMLResponse \| JSONResponse`** — line 23; async function; public/exported. Show browser users a retry action while preserving JSON API errors.
- **`dashboard_credentials_configured() -> bool`** — line 70; function; public/exported. Return whether both private-dashboard credentials are configured.
- **`require_usage_admin(credentials: Annotated[HTTPBasicCredentials \| None, Depends(basic_security)]=None) -> str`** — line 78; function; public/exported. Authenticate one dashboard request, failing closed when unconfigured.

### `biochar_app/analytics/collector.py`

- **`usage_db_path() -> Path`** — line 52; function; public/exported. Return the runtime database path, allowing a test/deployment override.
- **`tracking_enabled() -> bool`** — line 58; function; public/exported. Collection is dormant until a deployment-specific secret is configured.
- **`make_internal_cookie_value(secret: str) -> str`** — line 63; function; public/exported. Create the signed marker later set by the private dashboard.
- **`is_internal_browser(request: Request) -> bool`** — line 75; function; public/exported. Validate the internal-browser marker without retaining an identity.
- **`request_usage_context(request: Request) -> RequestUsageContext \| None`** — line 85; function; public/exported. Build or reuse the anonymous context for one tracked request.
- **`mark_usage_event(request: Request, event: PendingUsageEvent) -> None`** — line 114; function; public/exported. Attach event metadata for recording after the response is prepared.
- **`pending_usage_event(request: Request) -> PendingUsageEvent \| None`** — line 119; function; public/exported. No docstring.
- **`record_request_event(request: Request, event: PendingUsageEvent, *, status_code: int) -> RequestUsageContext \| None`** — line 124; function; public/exported. Persist one response outcome without allowing analytics to break the site.
- **`cookie_is_secure(request: Request) -> bool`** — line 159; function; public/exported. Return whether analytics cookies should carry the Secure attribute.
- **`refresh_session_cookie(response: Response, request: Request, context: RequestUsageContext \| None) -> None`** — line 168; function; public/exported. Refresh the short-lived anonymous session after a tracked response.

### `biochar_app/analytics/database.py`

- **`_connect(db_path: Path) -> sqlite3.Connection`** — line 43; function; internal. No docstring.
- **`initialize_usage_db(db_path: Path=USAGE_DB_PATH) -> None`** — line 52; function; public/exported. Create the usage-event schema and reporting indexes when absent.
- **`_validate_event(event: UsageEvent) -> None`** — line 100; function; internal. No docstring.
- **`record_usage_event(event: UsageEvent, db_path: Path=USAGE_DB_PATH) -> int`** — line 113; function; public/exported. Insert one event and return its database identifier.
- **`read_usage_events(db_path: Path=USAGE_DB_PATH) -> list[dict[str, object]]`** — line 169; function; public/exported. Return stored events for diagnostics and focused tests.

### `biochar_app/analytics/dimensions.py`

- **`parse_bulk_download_key(key: str) -> BulkDownloadDimensions`** — line 24; function; public/exported. Parse one manifest key without inspecting the generated archive.

### `biochar_app/analytics/exclusions.py`

- **`is_known_bot(user_agent: str \| None) -> bool`** — line 14; function; public/exported. Return whether a user agent is clearly automated.
- **`classify_exclusion(*, user_agent: str \| None, is_internal_browser: bool) -> str \| None`** — line 19; function; public/exported. Return the exclusion reason used by public reporting, if any.

### `biochar_app/analytics/identifiers.py`

- **`new_session_id() -> str`** — line 10; function; public/exported. Return a cryptographically random browser-session token.
- **`hash_session_id(session_id: str, *, secret: str) -> str`** — line 15; function; public/exported. Return a one-way, deployment-specific session identifier.

### `biochar_app/analytics/middleware.py`

- **`_automatic_event(request: Request) -> PendingUsageEvent \| None`** — line 27; function; internal. No docstring.
- **`UsageTrackingMiddleware.dispatch(self, request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response`** — line 58; async method; public/exported. No docstring.

### `biochar_app/analytics/reporting.py`

- **`_date_value(value: date \| str) -> date`** — line 13; function; internal. No docstring.
- **`_connection(db_path: Path) -> sqlite3.Connection`** — line 17; function; internal. No docstring.
- **`_zero_daily_row(day: date) -> dict[str, int \| str]`** — line 24; function; internal. No docstring.
- **`daily_totals(start_date: date \| str, end_date: date \| str, *, db_path: Path=USAGE_DB_PATH) -> list[dict[str, int \| str]]`** — line 37; function; public/exported. Return one row per Mountain Time date, including zero-activity dates.
- **`cumulative_totals(*, db_path: Path=USAGE_DB_PATH) -> dict[str, int]`** — line 103; function; public/exported. Return public cumulative counts since collection began.
- **`download_breakdown(start_date: date \| str, end_date: date \| str, *, db_path: Path=USAGE_DB_PATH) -> list[dict[str, object]]`** — line 146; function; public/exported. Return successful public downloads by paper or dataset dimensions.
- **`feature_breakdown(start_date: date \| str, end_date: date \| str, *, db_path: Path=USAGE_DB_PATH) -> list[dict[str, object]]`** — line 191; function; public/exported. Return successful public feature interactions by stable event name.
- **`exclusion_breakdown(start_date: date \| str, end_date: date \| str, *, db_path: Path=USAGE_DB_PATH) -> list[dict[str, object]]`** — line 220; function; public/exported. Return excluded event counts by transparent exclusion reason.
- **`tracking_period(*, db_path: Path=USAGE_DB_PATH) -> dict[str, str \| None]`** — line 247; function; public/exported. Return the first and latest Mountain Time dates stored.

### `biochar_app/analytics/routes.py`

- **`FeatureEventRequest.event_name_must_be_allowlisted(cls, value: str) -> str`** — line 59; method; public/exported. No docstring.
- **`collect_feature_event(request: Request, payload: FeatureEventRequest) -> Response`** — line 67; async function; public/exported. Accept one small, allowlisted browser feature event.
- **`download_draft_paper(request: Request, file_format: str) -> FileResponse`** — line 83; async function; public/exported. Serve and count an explicit draft-paper download.

### `biochar_app/config/biochar_lab_reports.py`

- **`biochar_lab_report_path(report_key: str) -> Path`** — line 28; function; public/exported. Return the configured source PDF path for a public report key.

### `biochar_app/config/core.py`

- **`format_gseason_date(mm_dd: str) -> str`** — line 144; function; public/exported. No docstring.
- **`build_gseason_period_label(period: dict) -> str`** — line 149; function; public/exported. No docstring.
- **`build_gseason_period_labels(periods: dict) -> list[str]`** — line 156; function; public/exported. No docstring.
- **`cylinder_volume_m3(length_cm: float=SWC_CYLINDER_LENGTH_CM, radius_cm: float=SWC_CYLINDER_RADIUS_CM) -> float`** — line 295; function; public/exported. Compute the legacy reference-cylinder volume in cubic metres.

### `biochar_app/config/deployment_manifest.py`

- **`build_deployment_requirements() -> tuple[DeploymentRequirement, ...]`** — line 43; function; public/exported. Return deployment requirements assembled from feature configuration.

### `biochar_app/config/field_management_metadata.py`

- **`build_zone_lengths_ft(strip: str) -> dict[str, float]`** — line 126; function; public/exported. No docstring.

### `biochar_app/config/geospatial/lidar.py`

- **`get_lidar_product(product_key: str \| None=None) -> dict`** — line 63; function; public/exported. No docstring.

### `biochar_app/config/irrigation_config.py`

- **`get_irrigation_analysis_options(variant: str \| None=None) -> IrrigationAnalysisOptions`** — line 126; function; public/exported. Return validated options for the requested irrigation-analysis variant.

### `biochar_app/config/lab_reference_data.py`

- **`combine_reference_bundles(*bundles: VariableReferenceBundle) -> VariableReferenceBundle`** — line 11; function; public/exported. No docstring.

### `biochar_app/config/lab_reference_models.py`

- **`InterpretationBand.matches(self, value: float) -> bool`** — line 25; method; public/exported. No docstring.

### `biochar_app/config/lab_variable_metadata.py`

- **`get_lab_variable_metadata(key: str) -> dict[str, Any]`** — line 1448; function; public/exported. No docstring.
- **`get_display_label(key: str) -> str`** — line 1452; function; public/exported. No docstring.
- **`get_units(key: str) -> str \| None`** — line 1456; function; public/exported. No docstring.

### `biochar_app/config/pakbus.py`

- **`parse_ids(s: str) -> List[int]`** — line 50; function; public/exported. Supports '2-13' or '2,3,5-7'. Defaults to an empty list on bad input.

### `biochar_app/config/paths.py`

- **`irrigation_analysis_paths(variant: str \| None=None) -> dict[str, Path]`** — line 130; function; public/exported. Return output paths for one irrigation-analysis variant.
- **`ensure_analysis_output_directories(paths: dict[str, Path]) -> None`** — line 150; function; public/exported. Create an irrigation-analysis output directory tree if it does not exist.

### `biochar_app/config/thresholds.py`

- **`_coerce_numeric(series: pd.Series) -> pd.Series`** — line 106; function; internal. No docstring.
- **`_compile_family_rules() -> List[ColumnFamilyRule]`** — line 110; function; internal. No docstring.
- **`_compile_explicit_rules() -> Dict[str, BoundRule]`** — line 128; function; internal. No docstring.
- **`_collect_examples(df: pd.DataFrame, is_violation: pd.Series, example_col: str, limit: int) -> List[Dict[str, Any]]`** — line 141; function; internal. No docstring.
- **`apply_value_bounds(df: pd.DataFrame, *, year: int, bad_value_threshold: Optional[float]=DEFAULT_BAD_VALUE_THRESHOLD, bad_value_cols: Optional[Sequence[str]]=None, family_rules: Optional[Sequence[ColumnFamilyRule]]=None, explicit_rules: Optional[Dict[str, BoundRule]]=None, collect_examples: int=0) -> Tuple[pd.DataFrame, List[Dict[str, Any]]]`** — line 164; function; public/exported. Apply sentinel masking + bounds enforcement.
- **`apply_value_bounds._apply_bound_rule_to_column(col_to_check: str, rule_to_apply: BoundRule, rule_tag: str) -> None`** — line 228; nested function; internal. No docstring.

### `biochar_app/config/units.py`

- **`validate_unit_system(value: str \| None) -> UnitSystemKey`** — line 30; function; public/exported. Strict validation: unknown values raise ValueError. Use at boundaries (API request parsing, UI bootstrap).
- **`human_label(col_name: str, unit_system: UnitSystemKey) -> str`** — line 172; function; public/exported. Given a column like 'precip_mm', 'precip_in', 'temp_air_degF', or 'soil_temp_6in_degF', return a human-friendly label.
- **`conversion_for_column(colname: str) -> Optional[Callable[[float], float]]`** — line 190; function; public/exported. Returns a conversion lambda (us_to_metric) based on known suffixes, otherwise None.

### `biochar_app/diagnostics/battery_replacements.py`

- **`_ensure_dir(p: Path) -> None`** — line 94; function; internal. No docstring.
- **`_normalize_logger_key(x: str) -> str`** — line 98; function; internal. Accept "S3_M", "S3M", "S3-M", "S3 M" -> "S3_M"
- **`_read_raw_logger_parquet(year: int) -> pd.DataFrame`** — line 109; function; internal. No docstring.
- **`_list_batt_cols(df: pd.DataFrame) -> List[str]`** — line 125; function; internal. No docstring.
- **`_logger_from_batt_col(col: str) -> str`** — line 129; function; internal. No docstring.
- **`_safe_numeric(s: pd.Series) -> pd.Series`** — line 136; function; internal. No docstring.
- **`_window_df(df: pd.DataFrame, start: Optional[str], end: Optional[str]) -> pd.DataFrame`** — line 140; function; internal. No docstring.
- **`extract_predawn_series(df: pd.DataFrame, batt_col: str, *, target_hour: int=5, window_minutes: int=20) -> pd.DataFrame`** — line 158; function; public/exported. Return a small DataFrame with one row per day (where present): date, time, value
- **`detect_upward_steps(predawn: pd.DataFrame, *, min_step_v: float=0.6, require_stable_days: int=5, stable_floor_v: float=12.0) -> pd.DataFrame`** — line 202; function; public/exported. Detect candidate replacement events as large upward steps in the pre-dawn series.
- **`detect_upward_steps.stable_streak_from(i: int) -> int`** — line 235; nested function; public/exported. No docstring.
- **`summarize_predawn_streaks(predawn: pd.DataFrame, *, floor_v: float=12.0, min_days: int=5) -> List[Tuple[pd.Timestamp, pd.Timestamp, int]]`** — line 270; function; public/exported. Find streaks of days where predawn value >= floor_v for at least min_days. Returns list of (start_time, end_time, n_days).
- **`load_manual_inventory_csv(path: Path) -> pd.DataFrame`** — line 321; function; public/exported. Expected CSV columns:
- **`validate_intervals(man: pd.DataFrame) -> None`** — line 433; function; public/exported. No docstring.
- **`get_active_battery(man: pd.DataFrame, logger: str, ts: pd.Timestamp) -> pd.Series \| None`** — line 448; function; public/exported. No docstring.
- **`print_logger_summary(logger_key: str, predawn: pd.DataFrame, steps: pd.DataFrame, *, floor_v: float, streak_days: int) -> None`** — line 464; function; public/exported. No docstring.
- **`candidates_to_rows(logger_key: str, steps: pd.DataFrame, *, min_step_v: float, floor_v: float, streak_days: int) -> List[Dict[str, object]]`** — line 497; function; public/exported. No docstring.
- **`merge_manual_with_candidates(candidates: pd.DataFrame, manual_df: pd.DataFrame, *, max_days_apart: int=10) -> pd.DataFrame`** — line 526; function; public/exported. Merge manual replacements onto nearest candidate in time (per logger) if within max_days_apart. Also keep manual entries even if no candidate matched.
- **`main() -> int`** — line 645; function; public/exported. No docstring.

### `biochar_app/diagnostics/check_dat_ranges.py`

- **`RangeRule.violates(self, s: pd.Series) -> pd.Series`** — line 48; method; public/exported. No docstring.
- **`extract_logger_tag(path: Path) -> str`** — line 83; function; public/exported. Extract logger tag from filename. Example: S3M_Table1.dat -> S3M
- **`_clean_col_name(s: str) -> str`** — line 94; function; internal. No docstring.
- **`_read_toa5(datfile: Path) -> pd.DataFrame`** — line 102; function; internal. No docstring.
- **`_parse_timestamp(series: pd.Series) -> pd.Series`** — line 125; function; internal. No docstring.
- **`iter_project_datfiles(root: Path, glob_pattern: str) -> Iterable[Path]`** — line 140; function; public/exported. If root is biochar_app/data-raw, scan ONLY datfiles_2023..datfiles_2026 and do a NON-recursive glob inside each folder. This avoids scanning archived duplicates (old/, datsForPC/, etc.) unless you explicitly point root at those directories.
- **`mask_sentinels(df: pd.DataFrame, columns: List[str], threshold: float) -> None`** — line 166; function; public/exported. No docstring.
- **`find_rule(col: str) -> Optional[RangeRule]`** — line 177; function; public/exported. No docstring.
- **`scan_file(datfile: Path, bad_value_threshold: float) -> List[Dict[str, str]]`** — line 190; function; public/exported. No docstring.
- **`build_summary(df_viol: pd.DataFrame) -> pd.DataFrame`** — line 252; function; public/exported. Group by logger_tag/column/rule and count. Also report first/last timestamp where available.
- **`main() -> None`** — line 294; function; public/exported. No docstring.

### `biochar_app/diagnostics/check_dst_transitions_parquet.py`

- **`load_year_parquet(year: int) -> pd.DataFrame`** — line 48; function; public/exported. No docstring.
- **`inspect_window(df: pd.DataFrame, *, year: int, label: str, center_date: str, hours_before: int=12, hours_after: int=12, write_csv: bool=True) -> None`** — line 59; function; public/exported. No docstring.
- **`main(years: Iterable[int]=(2023, 2024, 2025)) -> None`** — line 100; function; public/exported. No docstring.

### `biochar_app/diagnostics/clock_mode_analysis.py`

- **`_read_raw_logger_parquet(year: int) -> pd.DataFrame`** — line 38; function; internal. No docstring.
- **`_find_denver_dst_window(year: int, tz: str='America/Denver') -> DstWindow`** — line 66; function; internal. Find the two DST transitions for a given year in America/Denver by scanning hourly. Returns (dst_start, dst_end) for that year as both tz-aware and naive wall-times.
- **`_is_mst_window_naive(ts: pd.Series, dstw: DstWindow) -> pd.Series`** — line 98; function; internal. Within a single year's data, treat MST (standard-time) window as: timestamps < dst_start OR >= dst_end (All naive wall-time.)
- **`_is_mdt_window_naive(ts: pd.Series, dstw: DstWindow) -> pd.Series`** — line 107; function; internal. No docstring.
- **`_logger_keys() -> List[str]`** — line 113; function; internal. No docstring.
- **`_normalize_logger_key(logger_key: str) -> str`** — line 117; function; internal. No docstring.
- **`_suffix_for_logger(logger_key: str) -> str`** — line 123; function; internal. No docstring.
- **`_batt_col_for_logger(df: pd.DataFrame, logger_key: str) -> Optional[str]`** — line 131; function; internal. No docstring.
- **`_logger_timestamp_set(df: pd.DataFrame, value_cols: List[str]) -> pd.Index`** — line 142; function; internal. Return timestamps where ANY of value_cols is non-null.
- **`_find_jump_events(ts: pd.Series, *, step_min: float=15.0) -> List[JumpEvent]`** — line 163; function; internal. Detect likely Set Clock events from timestamp diffs.
- **`_compute_overlap(a: pd.Index, b: pd.Index) -> float`** — line 220; function; internal. No docstring.
- **`_seasonal_shift_index(idx: pd.Index, ts_mask: pd.Series, shift: pd.Timedelta) -> pd.Index`** — line 227; function; internal. Shift only the subset of timestamps where ts_mask is True. idx is an Index of timestamps from the logger. ts_mask is a boolean Series aligned to idx values (same length).
- **`overlap_seasonal_test(df: pd.DataFrame, *, year: int, logger_key: str, ref_key: str, dstw: DstWindow) -> OverlapResult`** — line 247; function; public/exported. No docstring.
- **`classify_logger(df: pd.DataFrame, *, year: int, logger_key: str, ref_key: str, dstw: DstWindow, overlap_gain_threshold: float=0.1) -> ClockMode`** — line 300; function; public/exported. Heuristics: - If many jump events -> irregular_manual - If one forward jump after DST start (spring) and no backward -> seasonal_manual - If no jumps: * if overlap improves with MST -1h shift -> always_mdt * elif overlap improves with MDT +1h shift -> always_mst * else unknown
- **`_pick_default_reference_logger(df: pd.DataFrame) -> str`** — line 386; function; internal. Pick a logger with the most non-null BattV_Min points as a stable reference for overlap tests.
- **`_resolve_reference_logger(df: pd.DataFrame, requested: Optional[str]) -> str`** — line 403; function; internal. If requested is provided and appears in the dataset, use it. Otherwise fall back to auto-pick.
- **`run_year(year: int, *, overlap_gain_threshold: float=0.1, requested_ref_logger: Optional[str]=None) -> Tuple[pd.DataFrame, pd.DataFrame, str]`** — line 418; function; public/exported. No docstring.
- **`main() -> int`** — line 469; function; public/exported. No docstring.

### `biochar_app/diagnostics/extract_pre2024_battv_from_2024.py`

- **`_clean_col_name(col: object) -> str`** — line 38; function; internal. No docstring.
- **`_read_first_four_lines_raw(path: Path) -> List[str]`** — line 45; function; internal. No docstring.
- **`_read_toa5_data_frame(path: Path) -> Tuple[pd.DataFrame, List[str]]`** — line 59; function; internal. ETL-consistent TOA5: line 1: TOA5 metadata line 2: colnames line 3: units line 4: agg/processing data starts line 5 Returns (df, cleaned_colnames)
- **`_coerce_timestamp(ts: pd.Series) -> pd.Series`** — line 95; function; internal. No docstring.
- **`infer_logger_tag(path: Path) -> str`** — line 104; function; public/exported. No docstring.
- **`build_out_name(tag: str, suffix: str) -> str`** — line 109; function; public/exported. No docstring.
- **`write_toa5_subset(*, src_path: Path, dst_path: Path, header_lines: List[str], df_subset: pd.DataFrame) -> None`** — line 114; function; public/exported. No docstring.
- **`main() -> None`** — line 138; function; public/exported. No docstring.

### `biochar_app/diagnostics/inspect_config_exports.py`

- **`ModuleSymbols.all_symbols(self) -> list[str]`** — line 86; method; public/exported. No docstring.
- **`ModuleSymbols.candidate_symbols(self) -> list[str]`** — line 89; method; public/exported. No docstring.
- **`is_public_constant_name(name: str) -> bool`** — line 113; function; public/exported. No docstring.
- **`extract_module_symbols(py_file: Path) -> ModuleSymbols`** — line 117; function; public/exported. No docstring.
- **`iter_config_modules(config_dir: Path) -> Iterable[Path]`** — line 153; function; public/exported. No docstring.
- **`iter_project_python_files(root: Path) -> Iterable[Path]`** — line 164; function; public/exported. No docstring.
- **`is_config_file(path: Path) -> bool`** — line 174; function; public/exported. No docstring.
- **`import_hit_matches_symbol(line: str, symbol: str) -> bool`** — line 182; function; public/exported. No docstring.
- **`collect_import_hits_for_symbol(symbol: str) -> list[UsageHit]`** — line 199; function; public/exported. No docstring.
- **`collect_text_hits_for_symbol(symbol: str) -> list[UsageHit]`** — line 218; function; public/exported. No docstring.
- **`build_import_hit_index(modules: list[ModuleSymbols]) -> dict[str, list[UsageHit]]`** — line 237; function; public/exported. No docstring.
- **`print_grouped_inventory(modules: list[ModuleSymbols]) -> None`** — line 249; function; public/exported. No docstring.
- **`build_init_block(modules: list[ModuleSymbols], import_hit_index: dict[str, list[UsageHit]]) -> str`** — line 277; function; public/exported. No docstring.
- **`print_suggested_init(modules: list[ModuleSymbols], import_hit_index: dict[str, list[UsageHit]]) -> None`** — line 320; function; public/exported. No docstring.
- **`print_usage_report(modules: list[ModuleSymbols]) -> None`** — line 328; function; public/exported. No docstring.
- **`main() -> None`** — line 364; function; public/exported. No docstring.

### `biochar_app/diagnostics/logger_health.py`

- **`_load_parquet(path: Path) -> pd.DataFrame \| None`** — line 20; function; internal. No docstring.
- **`_battery_columns(df: pd.DataFrame) -> list[str]`** — line 34; function; internal. No docstring.
- **`_continuity(ts: pd.Series, max_gap: pd.Timedelta)`** — line 38; function; internal. No docstring.
- **`evaluate_logger_health(start_date: pd.Timestamp=DEFAULT_START_DATE, voltage_threshold: float=DEFAULT_VOLTAGE_THRESHOLD, max_gap: pd.Timedelta=DEFAULT_MAX_GAP) -> pd.DataFrame`** — line 48; function; public/exported. No docstring.
- **`print_health_summary(df: pd.DataFrame)`** — line 110; function; public/exported. No docstring.
- **`run_health_check(write_csv: bool=True)`** — line 130; function; public/exported. No docstring.

### `biochar_app/diagnostics/plausible_range_audit.py`

- **`audit_frame(frame: pd.DataFrame, *, year: int, vwc_max_percent: float=DEFAULT_VWC_MAX_PERCENT, soil_temperature_min_f: float=DEFAULT_SOIL_TEMPERATURE_MIN_F) -> list[dict[str, Any]]`** — line 31; function; public/exported. Return one threshold-audit record for every VWC and temperature sensor.
- **`run_audit(years: Iterable[int], *, vwc_max_percent: float=DEFAULT_VWC_MAX_PERCENT, soil_temperature_min_f: float=DEFAULT_SOIL_TEMPERATURE_MIN_F, loader: Callable[[int, str], pd.DataFrame]=load_logger_data) -> tuple[pd.DataFrame, dict[str, Any]]`** — line 88; function; public/exported. Audit each requested year and return detailed and summarized results.
- **`write_audit(details: pd.DataFrame, summary: dict[str, Any], output_dir: Path) -> tuple[Path, Path]`** — line 134; function; public/exported. Write detailed CSV and summary JSON files.
- **`main(argv: list[str] \| None=None) -> int`** — line 148; function; public/exported. No docstring.

### `biochar_app/diagnostics/plot_voltage_window.py`

- **`_list_dat_files(path: Path) -> list[Path]`** — line 46; function; internal. No docstring.
- **`_clean_col_name(col: object) -> str`** — line 54; function; internal. No docstring.
- **`_normalize_columns(df: pd.DataFrame) -> pd.DataFrame`** — line 61; function; internal. No docstring.
- **`_find_toa5_header_offset(path: Path, *, max_scan_lines: int=50) -> int`** — line 67; function; internal. Return the 0-based line index where the TOA5 metadata row occurs. Handles: - quoted "TOA5" - UTF-8 BOM - blank lines before TOA5 Raises ValueError if not found quickly.
- **`_read_toa5_dat(path: Path) -> pd.DataFrame`** — line 90; function; internal. Robust TOA5 reader: - locate the TOA5 row (even if quoted / after blank lines) - read the next row as column names - skip 4 header rows total (TOA5 + colnames + units + aggs) - read data with those names
- **`_read_generic_csvish(path: Path) -> pd.DataFrame`** — line 138; function; internal. No docstring.
- **`_read_one_dat(path: Path) -> pd.DataFrame`** — line 145; function; internal. No docstring.
- **`_detect_timestamp_col(columns: Sequence[str]) -> str`** — line 153; function; internal. No docstring.
- **`_resolve_col_name(df: pd.DataFrame, wanted: str) -> Optional[str]`** — line 164; function; internal. No docstring.
- **`_detect_voltage_col(columns: Sequence[str]) -> Optional[str]`** — line 179; function; internal. No docstring.
- **`_detect_voltage_col.score(name: str) -> int`** — line 190; nested function; public/exported. No docstring.
- **`_coerce_timestamp(series: pd.Series) -> pd.Series`** — line 201; function; internal. No docstring.
- **`load_dat_files(path: Path, voltage_col: Optional[str]=None) -> LoadedData`** — line 216; function; public/exported. No docstring.
- **`plot_voltage_window(loaded: LoadedData, event_ts: pd.Timestamp, months: int=2, out_png: Optional[Path]=None) -> None`** — line 268; function; public/exported. No docstring.
- **`main() -> None`** — line 322; function; public/exported. No docstring.

### `biochar_app/diagnostics/remove_duplicate_block.py`

- **`hash_line(line)`** — line 13; function; public/exported. No docstring.
- **`find_duplicate_block(lines)`** — line 17; function; public/exported. Efficiently finds the largest contiguous duplicate block using hashing. Hashes each line, then uses a rolling hash approach to find matching blocks. Returns (start, end, block_len) of the SECOND occurrence.
- **`remove_duplicate_block(input_path, output_path=None)`** — line 59; function; public/exported. No docstring.

### `biochar_app/diagnostics/scan_battv_events.py`

- **`_clean_col_name(col: object) -> str`** — line 73; function; internal. No docstring.
- **`read_toa5_dat(path: Path) -> pd.DataFrame`** — line 80; function; public/exported. No docstring.
- **`detect_voltage_col(cols: Iterable[str]) -> Optional[str]`** — line 107; function; public/exported. No docstring.
- **`coerce_timestamp(s: pd.Series) -> pd.Series`** — line 117; function; public/exported. No docstring.
- **`find_gap_events(ts: pd.Series, *, gap_minutes: int=60) -> list[tuple[pd.Timestamp, pd.Timestamp, float]]`** — line 146; function; public/exported. Return list of (prev_ts, next_ts, gap_minutes) where gap exceeds threshold.
- **`find_brownout_runs(df: pd.DataFrame, ts_col: str, vcol: str, threshold: float) -> list[tuple[pd.Timestamp, pd.Timestamp, float]]`** — line 162; function; public/exported. Contiguous runs where voltage < threshold; returns (start,end,minV).
- **`find_high_voltage_runs(df: pd.DataFrame, ts_col: str, vcol: str, threshold: float) -> list[tuple[pd.Timestamp, pd.Timestamp, float]]`** — line 183; function; public/exported. Contiguous runs where voltage >= threshold; returns (start,end,maxV).
- **`detect_replacement_steps(df: pd.DataFrame, ts_col: str, vcol: str, *, step_v: float=0.6) -> list[tuple[pd.Timestamp, float]]`** — line 204; function; public/exported. Heuristic: compute daily min series, then look for upward steps >= step_v. Returns list of (day, deltaV) where step occurs.
- **`plot_event_window(df: pd.DataFrame, ts_col: str, vcol: str, *, logger_tag: str, kind: str, event_ts: pd.Timestamp, months: int, out_path: Path, brownout_threshold: float \| None=None, hv_warn: float \| None=None, hv_critical: float \| None=None) -> None`** — line 227; function; public/exported. Save a per-event plot: - light raw BattV - daily minimum trend - vertical event line - optional brownout threshold line - optional high-voltage warn/critical lines
- **`infer_logger_tag(path: Path) -> str`** — line 292; function; public/exported. No docstring.
- **`infer_year_from_parent(path: Path) -> int`** — line 297; function; public/exported. No docstring.
- **`iter_dat_files(data_root: Path) -> list[tuple[Path, str]]`** — line 308; function; public/exported. Only scan "authoritative" locations: biochar_app/data-raw/datfiles_2023..datfiles_2026 and only Table1 .dat files.
- **`main() -> None`** — line 343; function; public/exported. No docstring.

### `biochar_app/diagnostics/scan_dat_clock_events.py`

- **`iter_table1_files(years: List[int]) -> Iterable[Tuple[int, Path]]`** — line 99; function; public/exported. Yield (year, datfile) for *non-recursive* datfiles_{year} directories. Only files containing "Table1" and ending in ".dat".
- **`logger_tag_from_filename(datfile: Path) -> str`** — line 117; function; public/exported. Expect names like 'S3M_Table1.dat' -> 'S3M' If it doesn't match, return stem up to first underscore.
- **`_read_toa5_timestamp_column(datfile: Path) -> pd.Series`** — line 128; function; internal. Read TIMESTAMP column in ORIGINAL FILE ORDER (no sorting).
- **`filter_to_year_window(ts: pd.Series, year: int) -> pd.Series`** — line 176; function; public/exported. Keep timestamps within [Jan 1 year, Jan 1 year+1), preserving file order.
- **`_has_consecutive(seq: List[str], target: str) -> bool`** — line 192; function; internal. No docstring.
- **`_fmt(ts: Optional[pd.Timestamp]) -> str`** — line 198; function; internal. No docstring.
- **`detect_events(ts: pd.Series, *, logger_tag: str, year: int, file_rel: str, fwd_min_minutes: float, fwd_max_minutes: float, bwd_min_minutes: float, bwd_max_minutes: float, out_of_order_max_abs_minutes: float, downtime_hours: float) -> Tuple[List[EventRow], SummaryRow, List[EventRow]]`** — line 206; function; public/exported. Returns: events: all detected events summary: per file/year summary ooo: out-of-order subset (small backward steps)
- **`main() -> None`** — line 382; function; public/exported. No docstring.

### `biochar_app/diagnostics/scan_dat_state_tracker.py`

- **`_logger_tags() -> List[str]`** — line 30; function; internal. No docstring.
- **`_dat_path(year: int, logger_tag: str) -> Path`** — line 34; function; internal. No docstring.
- **`_mode_from_offset_minutes(offset_min: int) -> str`** — line 38; function; internal. No docstring.
- **`_find_colname_ci(cols: List[str], name: str) -> Optional[str]`** — line 49; function; internal. No docstring.
- **`filter_to_year_window_ts(ts: pd.Series, year: int) -> pd.Series`** — line 57; function; public/exported. No docstring.
- **`_filter_to_year_window_df(df: pd.DataFrame, year: int, ts_col: str) -> pd.DataFrame`** — line 67; function; internal. No docstring.
- **`_read_toa5_timestamps(datfile: Path) -> pd.Series`** — line 77; function; internal. No docstring.
- **`_read_toa5_time_record(datfile: Path) -> Tuple[pd.DataFrame, str, str]`** — line 94; function; internal. No docstring.
- **`detect_events_for_year(logger_tag: str, year: int, ts_year: pd.Series, *, fwd_min_minutes: float, fwd_max_minutes: float, bwd_min_minutes: float, bwd_max_minutes: float, downtime_minutes: float, start_offset_min: int) -> Tuple[List[DetectedEvent], Dict[str, int]]`** — line 127; function; public/exported. No docstring.
- **`classify_logger_year(*, year: int, forward_setclock: int, backward_setclock: int, has_ff: bool, has_bb: bool) -> Tuple[str, bool, str]`** — line 187; function; public/exported. No docstring.
- **`compute_has_ff_bb(events: List[DetectedEvent]) -> Tuple[bool, bool]`** — line 203; function; public/exported. No docstring.
- **`scan(years: List[int], *, fwd_min_minutes: float, fwd_max_minutes: float, bwd_min_minutes: float, bwd_max_minutes: float, downtime_minutes: float) -> Tuple[pd.DataFrame, pd.DataFrame]`** — line 222; function; public/exported. No docstring.
- **`main() -> int`** — line 402; function; public/exported. No docstring.

### `biochar_app/diagnostics/timestamp_health.py`

- **`_infer_timestamp_column(df: pd.DataFrame) -> Optional[str]`** — line 51; function; internal. Returns the name of a timestamp column if present; else if DatetimeIndex exists, returns "__index__" to indicate index should be used.
- **`_load_with_timestamp(path: Path) -> Optional[pd.DataFrame]`** — line 65; function; internal. No docstring.
- **`_battery_cols(df: pd.DataFrame) -> list[str]`** — line 83; function; internal. No docstring.
- **`_logger_from_batt_col(col: str) -> str`** — line 87; function; internal. Extract logger id like S4_B from a column like BattV_Min_S4_B. Falls back to the full column name if no match.
- **`_continuity_from_timestamps(ts: pd.Series, compute_grid: bool) -> ContinuityStats`** — line 110; function; internal. ts: timestamps (may contain duplicates). Must be datetime-like. compute_grid: if True, compute expected count on a perfect 15-min grid between start and end (inclusive), and compare to actual.
- **`main() -> int`** — line 193; function; public/exported. No docstring.
- **`main._to_timedelta(x)`** — line 302; nested function; internal. No docstring.

### `biochar_app/diagnostics/weekly_health.py`

- **`_ensure_dir(p: Path) -> None`** — line 45; function; internal. No docstring.
- **`_read_raw_logger_parquet(year: int) -> pd.DataFrame`** — line 49; function; internal. Expected path (per your etl.py): PARQUET_DIR/<year>/<year>_raw_logger.parquet
- **`_safe_numeric(s: pd.Series) -> pd.Series`** — line 72; function; internal. No docstring.
- **`_pct(x: float) -> str`** — line 76; function; internal. No docstring.
- **`_fmt_float(x: float) -> str`** — line 80; function; internal. No docstring.
- **`_md_table(headers: List[str], rows: List[List[str]]) -> str`** — line 86; function; internal. No docstring.
- **`_infer_step_minutes(ts: pd.Series) -> Optional[float]`** — line 97; function; internal. Infer the median positive timestep (minutes) from a timestamp series.
- **`check_time_health(df: pd.DataFrame, gap_multiplier: float=3.0) -> TimeHealth`** — line 129; function; public/exported. No docstring.
- **`compute_missingness(df: pd.DataFrame, top_n: int=20) -> List[MissingnessRow]`** — line 177; function; public/exported. No docstring.
- **`battery_health(df: pd.DataFrame, vmin_ok: float=11.0, vmax_ok: float=13.0, top_n: int=50) -> Tuple[List[BatterySummary], pd.DataFrame]`** — line 206; function; public/exported. Returns: - per-column battery summaries - a "violations" dataframe with timestamp/column/value for out-of-range rows (capped to top_n per column)
- **`write_report(report_path: Path, year_blocks: List[Tuple[int, TimeHealth, List[MissingnessRow], List[BatterySummary]]], batt_vmin_ok: float, batt_vmax_ok: float) -> None`** — line 280; function; public/exported. No docstring.
- **`main() -> int`** — line 347; function; public/exported. No docstring.

### `biochar_app/geospatial/analyze_fruita_dem_profiles.py`

- **`load_layers() -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]`** — line 59; function; public/exported. No docstring.
- **`get_row_y(control_points: gpd.GeoDataFrame, feature_ids: list[str]) -> float`** — line 75; function; public/exported. No docstring.
- **`build_horizontal_transect(boundary_geom, y: float) -> LineString`** — line 85; function; public/exported. No docstring.
- **`sample_line(line: LineString, raster_path: Path, sample_spacing_m: float) -> list[dict]`** — line 110; function; public/exported. No docstring.
- **`main() -> None`** — line 143; function; public/exported. No docstring.

### `biochar_app/geospatial/build_fruita_field_layout.py`

- **`load_control_points(path: Path) -> gpd.GeoDataFrame`** — line 94; function; public/exported. No docstring.
- **`get_named_points(gdf: gpd.GeoDataFrame) -> dict[str, object]`** — line 112; function; public/exported. No docstring.
- **`build_field_boundary(points: dict[str, object]) -> Polygon`** — line 129; function; public/exported. No docstring.
- **`build_field_edges(points: dict[str, object]) -> list[dict[str, object]]`** — line 141; function; public/exported. No docstring.
- **`interpolate_point(a: Point, b: Point, fraction: float) -> Point`** — line 165; function; public/exported. Return point a + fraction * (b - a).
- **`build_strip_polygons(points: dict[str, Point]) -> list[dict[str, object]]`** — line 173; function; public/exported. Build S1-S4 polygons by dividing the north and south field edges into four equal-width strips.
- **`build_strip_centerlines(points: dict[str, Point]) -> list[dict[str, object]]`** — line 215; function; public/exported. Build strip centerlines from midpoint of each strip on the north edge to midpoint of each strip on the south edge.
- **`build_logger_influence_zones(control_points: gpd.GeoDataFrame, field_boundary: Polygon) -> gpd.GeoDataFrame`** — line 246; function; public/exported. Build one nearest-logger (Voronoi) zone per field logger.
- **`render_field_layout(control_points: gpd.GeoDataFrame, field_boundary: gpd.GeoDataFrame, strip_polygons: gpd.GeoDataFrame, strip_centerlines: gpd.GeoDataFrame, *, png_path: Path=OUTPUT_LAYOUT_PNG, webp_path: Path=OUTPUT_LAYOUT_WEBP) -> None`** — line 302; function; public/exported. Render the public field-layout diagram from projected control points.
- **`render_field_layout.extend_to_margin(origin: Point, adjacent: Point) -> Point`** — line 333; nested function; public/exported. Continue a logger segment from origin to the field boundary.
- **`write_layers(control_points: gpd.GeoDataFrame) -> None`** — line 563; function; public/exported. No docstring.
- **`main() -> None`** — line 659; function; public/exported. No docstring.

### `biochar_app/geospatial/lidar/analyze_field_topography.py`

- **`build_logger_rows() -> dict[str, list[str]]`** — line 40; function; public/exported. Return datalogger IDs grouped by logger row. Returns ------- { "top":    ["S1T", "S2T", "S3T", "S4T"], "middle": ["S1M", "S2M", "S3M", "S4M"], "bottom": ["S1B", "S2B", "S3B", "S4B"], }
- **`load_layers() -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]`** — line 61; function; public/exported. No docstring.
- **`get_row_y(control_points: gpd.GeoDataFrame, feature_ids: list[str]) -> float`** — line 67; function; public/exported. No docstring.
- **`build_horizontal_transect(boundary_geom, y: float) -> LineString`** — line 75; function; public/exported. No docstring.
- **`sample_line(line: LineString, raster_path: Path, spacing_m: float) -> list[dict]`** — line 88; function; public/exported. No docstring.
- **`build_profiles() -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame, pd.DataFrame]`** — line 114; function; public/exported. No docstring.
- **`write_outputs(profiles_gdf: gpd.GeoDataFrame, transects_gdf: gpd.GeoDataFrame, summary_df: pd.DataFrame) -> None`** — line 176; function; public/exported. No docstring.
- **`get_logger_distance_positions(transects_gdf: gpd.GeoDataFrame) -> dict[str, float]`** — line 194; function; public/exported. No docstring.
- **`add_logger_position_lines(ax, transects_gdf: gpd.GeoDataFrame) -> None`** — line 223; function; public/exported. No docstring.
- **`make_relative_profile_plot(profiles_gdf: gpd.GeoDataFrame, transects_gdf: gpd.GeoDataFrame) -> None`** — line 249; function; public/exported. No docstring.
- **`make_absolute_profile_plot(profiles_gdf: gpd.GeoDataFrame, transects_gdf: gpd.GeoDataFrame) -> None`** — line 301; function; public/exported. No docstring.
- **`write_report(summary_df: pd.DataFrame) -> None`** — line 339; function; public/exported. No docstring.
- **`main() -> None`** — line 403; function; public/exported. No docstring.

### `biochar_app/markdown/tools/convert_word_to_html.py`

- **`_safe_directory_name(stem: str) -> str`** — line 116; function; internal. No docstring.
- **`_ensure_head(soup: BeautifulSoup) -> Tag`** — line 121; function; internal. No docstring.
- **`_inject_css(soup: BeautifulSoup) -> None`** — line 130; function; internal. No docstring.
- **`inject_tab_links(soup: BeautifulSoup) -> None`** — line 136; function; public/exported. Replace known application-tab labels in paragraph and list text.
- **`_clean_caption_remainder(text: str, label: str) -> str`** — line 158; function; internal. No docstring.
- **`_format_numbered_caption(label: str, number: int, text: str) -> str`** — line 172; function; internal. No docstring.
- **`_number_caption_tag(caption: Tag, label: str, number: int) -> None`** — line 177; function; internal. Number a caption without discarding hyperlinks or inline formatting.
- **`_promote_table_cell_figures(soup: BeautifulSoup) -> None`** — line 197; function; internal. Turn Word table-cell image/caption pairs into semantic figures.
- **`_normalize_captions(soup: BeautifulSoup) -> None`** — line 237; function; internal. No docstring.
- **`_caption_for_image(image_tag: Tag) -> str`** — line 253; function; internal. No docstring.
- **`_convert_to_webp(source: Path, destination: Path) -> None`** — line 265; function; internal. No docstring.
- **`_rewrite_extracted_images(soup: BeautifulSoup, *, document_stem: str) -> list[Path]`** — line 281; function; internal. Convert Pandoc-extracted images and rewrite their browser URLs.
- **`_add_image_accessibility_text(soup: BeautifulSoup) -> None`** — line 318; function; internal. No docstring.
- **`_document_specs(selected_sources: Iterable[str]) -> list[DocumentSpec]`** — line 330; function; internal. Build conversion specs from explicit names or every DOCX in the folder.
- **`convert_document(spec: DocumentSpec) -> tuple[Path, list[Path]]`** — line 367; function; public/exported. No docstring.
- **`parse_args() -> argparse.Namespace`** — line 407; function; public/exported. No docstring.
- **`main() -> int`** — line 422; function; public/exported. No docstring.

### `biochar_app/markdown/tools/markdown_config.py`

- **`output_name_for_spec(spec: DocumentSpec) -> str`** — line 43; function; public/exported. Return the configured output name or derive it from the DOCX stem.
- **`iter_document_specs() -> Iterable[DocumentSpec]`** — line 51; function; public/exported. Yield each configured source document once, in application order.
- **`build_markdown_mapping() -> dict[str, str]`** — line 63; function; public/exported. Map application container IDs to generated content URLs.

### `biochar_app/pakbus/core/archive.py`

- **`_load_archive_data(archive_root: Path) -> pd.DataFrame \| None`** — line 46; function; internal. Return the normalized annual archive, or ``None`` before the first run.
- **`_audit_continuity_frame(frame: pd.DataFrame, *, lookback_days: int) -> dict`** — line 59; function; internal. Audit one normalized archive-shaped frame for recent internal gaps.
- **`_atomic_write_csv(frame: pd.DataFrame, destination: Path) -> None`** — line 125; function; internal. No docstring.
- **`normalize_download_frame(frame: pd.DataFrame) -> pd.DataFrame`** — line 139; function; public/exported. Validate and canonicalize downloader rows for durable storage.
- **`promote_accepted_frame(frame: pd.DataFrame, *, archive_root: Path=DEFAULT_ARCHIVE_ROOT, start_year: int=ARCHIVE_START_YEAR) -> dict`** — line 163; function; public/exported. Atomically merge a complete accepted run into annual raw archives.
- **`promote_run_directory(run_dir: Path, archive_root: Path=DEFAULT_ARCHIVE_ROOT) -> dict`** — line 198; function; public/exported. Promote an existing run only when its report says it was accepted.
- **`audit_archive_continuity(*, archive_root: Path=DEFAULT_ARCHIVE_ROOT, lookback_days: int=7) -> dict`** — line 208; function; public/exported. Find recent internal 15-minute gaps and emit exact recovery ranges.
- **`audit_archive_candidate(frame: pd.DataFrame, *, archive_root: Path=DEFAULT_ARCHIVE_ROOT, lookback_days: int=7) -> dict`** — line 228; function; public/exported. Audit the archive as it would look after adding ``frame``, without writing.
- **`plan_archive_download_window(*, archive_root: Path, expected_stations: list[str] \| tuple[str, ...], stop: datetime \| pd.Timestamp, minimum_hours: int=26, overlap_hours: int=1, maximum_hours: int=96, lookback_days: int=7) -> dict`** — line 248; function; public/exported. Choose a bounded window from the oldest continuous archive watermark.
- **`repair_rejected_run(run_dir: Path, recovery_csvs: list[Path], *, output_dir: Path \| None=None) -> dict`** — line 388; function; public/exported. Create a separately validated run from a rejected run plus recovery rows.
- **`validate_archive_recovery(recovery_csvs: list[Path], *, archive_root: Path=DEFAULT_ARCHIVE_ROOT, output_dir: Path \| None=None) -> dict`** — line 476; function; public/exported. Validate targeted gap rows against their immediate archive neighbors.
- **`_read_toa5(path: Path) -> pd.DataFrame`** — line 635; function; internal. No docstring.
- **`compare_with_pc400(pakbus_csv: Path, dat_dir: Path, *, tolerance: float=0.0001) -> dict`** — line 653; function; public/exported. Compare overlapping PakBus and PC400 records using raw logger time.
- **`main() -> int`** — line 725; function; public/exported. No docstring.

### `biochar_app/pakbus/core/client.py`

- **`_load_legacy_transport() -> None`** — line 57; function; internal. Load the optional PyCampbell/PyLink transport only for real downloads.
- **`_logger_session(host, port, timeout, base_id, dest_id)`** — line 88; function; internal. Retire both sessions before their socket closes or a retry begins.
- **`configure_logging(level_name: str) -> None`** — line 119; function; public/exported. Configure concise normal output and opt-in packet-level debugging.
- **`ping6(host: str) -> bool`** — line 134; function; public/exported. ICMPv6 probe (macOS: ping6 or ping -6). Returns True on any reply. Advisory only; many networks rate-limit ICMPv6.
- **`quick_port_check_ipv6(host: str, port: int, timeout: float=3.0) -> tuple[bool, str]`** — line 156; function; public/exported. Small TCP handshake to verify the PakBus/TCP port is listening.
- **`_new_table1_fetch_state(start: datetime, stop: datetime) -> _Table1FetchState`** — line 220; function; internal. No docstring.
- **`_new_table1_record_range_state(record_start: int, record_end: int) -> _Table1FetchState`** — line 232; function; internal. Create a fetch cursor for an inclusive record-number range.
- **`_compute_window(hours: int, tz_name: str) -> tuple[datetime, datetime]`** — line 254; function; internal. No docstring.
- **`_resolve_window(hours: int, tz_name: str \| ZoneInfo, *, window_start: str \| datetime \| None=None, window_stop: str \| datetime \| None=None) -> tuple[datetime, datetime]`** — line 264; function; internal. Return either the requested fixed window or the normal relative window.
- **`_resolve_window.parse(value: str \| datetime) -> datetime`** — line 279; nested function; public/exported. No docstring.
- **`decode_table1_response(raw: bytes) -> pd.DataFrame`** — line 293; function; public/exported. Decode CR206 Table1 fragments without downloading the live TDF.
- **`_fetch_window(dev: CR1000, table: str, start: datetime, stop: datetime, state: _Table1FetchState \| None=None) -> Iterator[pd.DataFrame]`** — line 335; function; internal. No docstring.
- **`resolve_logger_ids(stations: Iterable[str] \| None) -> list[int]`** — line 554; function; public/exported. Resolve station names such as ``S1T`` to configured PakBus IDs.
- **`fetch_batch(table: str, hours: int, tz_name: str \| ZoneInfo, logger_ids: Iterable[int] \| None=None, station_attempts: int=DEFAULT_STATION_ATTEMPTS, retry_delay_seconds: float=DEFAULT_RETRY_DELAY_SECONDS, response_timeout_seconds: float=PAKBUS.response_timeout_seconds, record_start: int \| None=None, record_end: int \| None=None, defer_no_data: bool=False, window_start: str \| datetime \| None=None, window_stop: str \| datetime \| None=None) -> Iterator[tuple[int, pd.DataFrame]]`** — line 578; function; public/exported. Walk the logger IDs using an isolated IPv6/TCP connection per attempt. Yields (logger_id, DataFrame) pages.
- **`fetch_isolated_stations(station_names: Iterable[str], *, table: str, hours: int, timezone: str, attempts: int, station_pause_seconds: float, log_level: str='INFO', timing_output: Path \| None=None, response_timeout_seconds: float=PAKBUS.response_timeout_seconds, record_start: int \| None=None, record_end: int \| None=None, defer_no_data: bool=False, window_start: str \| datetime \| None=None, window_stop: str \| datetime \| None=None) -> list[dict]`** — line 773; function; public/exported. Fetch each station in a new Python interpreter and combine its rows.
- **`main() -> None`** — line 899; function; public/exported. No docstring.

### `biochar_app/pakbus/core/cr200_client.py`

- **`_iso_utc(ts: float \| None) -> str \| None`** — line 40; function; internal. No docstring.
- **`normalize_host(host: str \| None) -> str \| None`** — line 45; function; public/exported. Accept hostnames, literal IPv6 (with/without brackets), or full URLs, return bare host.
- **`_decode_name(x: Any) -> str`** — line 57; function; internal. No docstring.
- **`_resolve_table_entry(tdefs: List[Dict[str, Any]], requested: str) -> Tuple[Dict[str, Any], str, int]`** — line 65; function; internal. Find a table entry whose decoded name matches requested (case-sensitive), return (entry, wire_name, signature).
- **`_flatten_records(recs: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[str]]`** — line 84; function; internal. Accept a list of CollectData responses (dicts with RecFrag) and normalize to rows.
- **`normalize_to_parquet_schema(df: pd.DataFrame, drop_record: bool=False) -> pd.DataFrame`** — line 128; function; public/exported. No docstring.
- **`do_collect(*, sock, leaf: int, src: int, router: Optional[int], tdefs: List[Dict[str, Any]], table_name_req: str, num: int, collect_mode: str, tdef_sig_override: Optional[int], timeout: float, max_age_hours: Optional[float]=None, drop_record: bool=False) -> pd.DataFrame`** — line 162; function; public/exported. Perform CollectData with robust signature+mode fallback. Returns a normalized DataFrame (optionally filtered by max_age_hours).
- **`do_collect._collect_once(mode_code: int, p1, p2=0, sig_val: int=0, note: str='') -> List[Dict[str, Any]]`** — line 192; nested function; internal. No docstring.
- **`do_collect._try_all(sig_val: int) -> List[Dict[str, Any]]`** — line 223; nested function; internal. No docstring.
- **`main()`** — line 271; function; public/exported. No docstring.

### `biochar_app/pakbus/core/cr200_client_utils.py`

- **`new_tran_nbr() -> int`** — line 95; function; public/exported. No docstring.
- **`calc_sig_for(buff: BytesLike, seed: int=43690) -> int`** — line 107; function; public/exported. No docstring.
- **`calc_sig_nullifier(sig: int) -> bytes`** — line 118; function; public/exported. No docstring.
- **`quote(pkt: BytesLike) -> bytes`** — line 128; function; public/exported. No docstring.
- **`unquote(pkt: BytesLike) -> bytes`** — line 132; function; public/exported. No docstring.
- **`send(sock: socket.socket, pkt: BytesLike) -> None`** — line 136; function; public/exported. No docstring.
- **`_recv_byte(sock: socket.socket) -> int`** — line 141; function; internal. Receive exactly one byte and return it as an int (0..255). Raises TimeoutError on socket timeout; raises RuntimeError on EOF.
- **`recv(sock: socket.socket) -> Optional[bytes]`** — line 154; function; public/exported. Receive one framed PakBus packet (bytes) or None if signature check fails. Uses _recv_byte() which returns ints, making FRAME comparisons correct.
- **`pakbus_hdr(DstNodeId: int, SrcNodeId: int, HiProtoCode: int, ExpMoreCode: int=0, LinkState: int=0, Priority: int=0, HopCnt: int=0, DstPhyAddr: Optional[int]=None, SrcPhyAddr: Optional[int]=None) -> bytes`** — line 179; function; public/exported. No docstring.
- **`decode_bin(Types: Sequence[str], buff: BytesLike, length: int=1) -> Tuple[List[Any], int]`** — line 205; function; public/exported. Decode a sequence of BMP5 field types from a bytes-like buffer.
- **`decode_bin._require(n: int) -> None`** — line 214; nested function; internal. No docstring.
- **`encode_bin(Types: Sequence[str], Values: Sequence[Any]) -> bytes`** — line 268; function; public/exported. No docstring.
- **`decode_pkt(pkt: BytesLike) -> Tuple[Header, Message]`** — line 299; function; public/exported. No docstring.
- **`pkt_hello_cmd(DstNodeId: int, SrcNodeId: int, IsRouter: int=0, HopMetric: int=2, VerifyIntv: int=1800) -> Tuple[bytes, int]`** — line 325; function; public/exported. No docstring.
- **`msg_hello(msg: Message) -> Message`** — line 337; function; public/exported. No docstring.
- **`wait_pkt(s: socket.socket, DstNodeId: int, SrcNodeId: int, TranNbr: int, timeout: float=5.0) -> Tuple[Header, Message]`** — line 342; function; public/exported. Wait for a PakBus packet matching the expected Src/Dst/TranNbr. Returns (hdr, msg) upon match; if the deadline expires, returns the last decoded (hdr, msg) seen (which may be empty dicts) so callers can decide how to proceed.
- **`ping_node(s: socket.socket, *, DstNodeId: int, SrcNodeId: int, RouterPhyAddr: Optional[int]=None, timeout: float=5.0) -> Message`** — line 410; function; public/exported. No docstring.
- **`pkt_collectdata_cmd(DstNodeId: int, SrcNodeId: int, TableNbr: int, TableDefSig: int, FieldNbr: Sequence[int]=(), CollectMode: int=4, P1: int \| Tuple[int, int]=1, P2: int \| Tuple[int, int]=0, SecurityCode: int=0) -> Tuple[bytes, int]`** — line 439; function; public/exported. No docstring.
- **`msg_collectdata_response(msg: Message) -> Message`** — line 482; function; public/exported. No docstring.
- **`parse_tabledef(raw: BytesLike) -> List[Dict[str, Any]]`** — line 495; function; public/exported. Parse Table Definitions blob from 0x17 response into a structured list.
- **`parse_collectdata(raw: BytesLike, tabledef: List[Dict[str, Any]], FieldNbr: Sequence[int]=()) -> Tuple[List[Dict[str, Any]], bool]`** — line 561; function; public/exported. Parse the payload from a 0x89 response using the given table definition.
- **`nsec_to_time(nsec: Tuple[int, int], epoch: int=nsec_base, tick: float=nsec_tick) -> float`** — line 669; function; public/exported. No docstring.
- **`time_to_nsec(timestamp: float, epoch: int=nsec_base, tick: float=nsec_tick) -> Tuple[int, int]`** — line 672; function; public/exported. No docstring.
- **`open_socket(host: str, *, Port: int=6785, Timeout: float=20.0) -> Optional[socket.socket]`** — line 678; function; public/exported. Open a TCP socket to the CR800 (router) host:Port. Tries all address families returned by getaddrinfo and returns the first connected socket with Timeout applied. Returns None if all attempts fail.
- **`get_tabledefs_bmp5(s: socket.socket, *, DstNodeId: int, SrcNodeId: int, RouterPhyAddr: Optional[int]=None, timeout: float=10.0) -> bytes`** — line 709; function; public/exported. No docstring.
- **`get_tabledefs_bmp5._try_once(hdr_opt: Dict[str, Any], flag_byte: int) -> Optional[bytes]`** — line 723; nested function; internal. No docstring.
- **`ensure_tabledefs(s: socket.socket, *, DstNodeId: int, SrcNodeId: int, RouterPhyAddr: Optional[int]=None, timeout: float=10.0) -> List[Dict[str, Any]]`** — line 763; function; public/exported. No docstring.
- **`_get_table_number(tabledef: List[Dict[str, Any]], table_name: str) -> Optional[int]`** — line 774; function; internal. No docstring.
- **`collect_data(s: socket.socket, *, DstNodeId: int, SrcNodeId: int, TableDef: List[Dict[str, Any]], TableName: str, FieldNames: Sequence[str]=(), CollectMode: int=4, P1: Any=1, P2: Any=0, SecurityCode: int=0, RouterPhyAddr: Optional[int]=None, timeout: float=20.0, TableDefSigOverride: Optional[int]=None) -> Tuple[List[Dict[str, Any]], bool]`** — line 783; function; public/exported. Send CollectData and parse response into record fragments using TableDef.
- **`collect_by_time(s: socket.socket, *, DstNodeId: int, SrcNodeId: int, TableDef: List[Dict[str, Any]], TableName: str, BeginUnixUTC: float, EndUnixUTC: float, FieldNames: Sequence[str]=(), RouterPhyAddr: Optional[int]=None, timeout: float=20.0) -> Tuple[List[Dict[str, Any]], bool]`** — line 916; function; public/exported. Convenience: CollectData by time range (inclusive start, exclusive end).
- **`collect_most_recent(s: socket.socket, *, DstNodeId: int, SrcNodeId: int, TableDef: List[Dict[str, Any]], TableName: str, Count: int=1, FieldNames: Sequence[str]=(), RouterPhyAddr: Optional[int]=None, timeout: float=20.0) -> Tuple[List[Dict[str, Any]], bool]`** — line 943; function; public/exported. Convenience: most recent Count records from TableName.
- **`flatten_records(rec_frags: List[Dict[str, Any]]) -> List[Dict[str, Any]]`** — line 967; function; public/exported. Flatten parsed fragments into a simple list of row dicts: { "TableName": ..., "RecNbr": ..., "TimeOfRec": (sec,nsec), **fields }
- **`msg_fileupload_response(msg: Message) -> Message`** — line 991; function; public/exported. No docstring.
- **`fileupload(s: socket.socket, *, DstNodeId: int, SrcNodeId: int, FileName: str, SecurityCode: int=0, RouterPhyAddr: Optional[int]=None, timeout: float=12.0) -> Tuple[bytes, int]`** — line 1003; function; public/exported. No docstring.
- **`fileupload._hdr_variants()`** — line 1013; nested function; internal. No docstring.
- **`fileupload._try_one(req_name: str, hdr_opt: Dict[str, Any]) -> Tuple[bytes, int]`** — line 1033; nested function; internal. No docstring.

### `biochar_app/pakbus/core/daily_download.py`

- **`apply_archive_continuity(report: dict, findings: list[Finding], continuity: dict) -> None`** — line 74; function; public/exported. Attach continuity results and reject a run that would publish gaps.
- **`_write_json(path: Path, payload: dict) -> None`** — line 108; function; internal. No docstring.
- **`_acquire_lock(path: Path) -> int`** — line 112; function; internal. No docstring.
- **`_release_lock(fd: int) -> None`** — line 125; function; internal. No docstring.
- **`_station_names(items: Iterable[str]) -> str`** — line 130; function; internal. No docstring.
- **`_environment_flag(name: str, *, default: bool=False) -> bool`** — line 135; function; internal. No docstring.
- **`_build_report_email_body(report: dict) -> str`** — line 142; function; internal. Build an operational summary from a completed diagnostic report.
- **`_initial_failure_stations(report: dict) -> list[str]`** — line 453; function; internal. No docstring.
- **`build_communication_reliability(run_root: Path, current_report: dict, *, stations: Iterable[str]=EXPECTED_STATIONS) -> dict[str, dict]`** — line 457; function; public/exported. Summarize initial and unresolved failures from the most recent 30 runs.
- **`_build_success_email_body(report: dict) -> str`** — line 523; function; internal. No docstring.
- **`_publication_years(frame: pd.DataFrame) -> list[int]`** — line 549; function; internal. No docstring.
- **`_build_operational_outputs(year: int, log_path: Path) -> dict`** — line 555; function; internal. Run ETL and verify the outputs for one logger year.
- **`_publish_operational_update(years: list[int], run_dir: Path, *, restart: bool) -> dict`** — line 614; function; internal. Build all affected years before restarting the acquisition website.
- **`_publish_to_production(year: int, run_dir: Path, *, deploy_script: Path=DEFAULT_DEPLOY_SCRIPT) -> dict`** — line 661; function; internal. Synchronize validated website outputs and verify the production site.
- **`_send_report_email(report: dict, config_path: Path) -> str`** — line 703; function; internal. Send one nightly operational summary when SMTP is configured.
- **`_finish_report(report: dict, report_path: Path, config_path: Path) -> None`** — line 750; function; internal. No docstring.
- **`diagnose_download(frame: pd.DataFrame, *, expected_stations: Iterable[str]=EXPECTED_STATIONS, reference_time: pd.Timestamp \| None=None, station_reference_times: dict[str, pd.Timestamp] \| None=None, minimum_rows: int=90, maximum_gap_minutes: int=30, maximum_age_minutes: int=90, battery_warning: float=11.5, battery_critical: float=10.5) -> tuple[list[Finding], dict[str, dict]]`** — line 760; function; public/exported. Evaluate completeness, continuity, recency, and battery condition.
- **`missing_stations(frame: pd.DataFrame, expected_stations: Iterable[str]=EXPECTED_STATIONS) -> list[str]`** — line 884; function; public/exported. Return configured stations absent from a downloaded frame.
- **`merge_download_frames(initial: pd.DataFrame, recovery: pd.DataFrame) -> pd.DataFrame`** — line 894; function; public/exported. Merge recovery rows without duplicating previously downloaded records.
- **`_run_client(output: Path, *, hours: int, attempts: int, station_pause: float, timezone: str, stations: Iterable[str] \| None=None, timing_output: Path \| None=None, response_timeout: float=PAKBUS.response_timeout_seconds, host: str \| None=None, window_start: str \| None=None, window_stop: str \| None=None) -> subprocess.CompletedProcess`** — line 907; function; internal. No docstring.
- **`main(argv: list[str] \| None=None) -> int`** — line 955; function; public/exported. No docstring.

### `biochar_app/pakbus/core/gateway_discovery.py`

- **`_opener(verify_tls: bool, ca_bundle: str \| Path \| None=None) -> urllib.request.OpenerDirector`** — line 33; function; internal. No docstring.
- **`_read(opener: urllib.request.OpenerDirector, url: str, data: bytes \| None=None, *, headers: dict[str, str] \| None=None) -> str`** — line 48; function; internal. No docstring.
- **`login_router(router_url: str, username: str, password: str, *, verify_tls: bool, ca_bundle: str \| Path \| None=None) -> urllib.request.OpenerDirector`** — line 62; function; public/exported. Return an authenticated ASUS session without persisting credentials.
- **`discover_address_from_session(opener: urllib.request.OpenerDirector, router_url: str, client_mac: str, suffix: str) -> str`** — line 88; function; public/exported. Find the Campbell global IPv6 address in an authenticated ASUS session.
- **`discover_address(router_url: str, username: str, password: str, client_mac: str, suffix: str, verify_tls: bool, ca_bundle: str \| Path \| None=None) -> str`** — line 120; function; public/exported. No docstring.
- **`request_router_reboot(opener: urllib.request.OpenerDirector, router_url: str) -> None`** — line 139; function; public/exported. Submit one ASUSWRT reboot request through an authenticated session.
- **`update_settings_host(path: Path, host: str) -> None`** — line 162; function; public/exported. No docstring.
- **`main(argv: list[str] \| None=None) -> int`** — line 170; function; public/exported. No docstring.

### `biochar_app/pakbus/core/legacy_transport.py`

- **`ManagedPakBus.__del__(self)`** — line 17; method; internal. No docstring.
- **`ManagedPakBus.read(self)`** — line 21; method; public/exported. No docstring.
- **`ManagedCR1000.__init__(self, link, dest_addr=None, dest=1, src_addr=None, src=2050, security_code=0)`** — line 54; method; internal. No docstring.
- **`ManagedCR1000.__del__(self)`** — line 66; method; internal. No docstring.

### `biochar_app/pakbus/core/link.py`

- **`link_from_url(url: str)`** — line 34; function; public/exported. Parse a URL into the appropriate pylink.Link class: - tcp://host:port    → TCPLink(host, port) - udp://host:port    → UDPLink(host, port) - serial:///dev/...  → SerialLink(device)
- **`IPv6TCPLink.__init__(self, host: str, port: int, timeout: float \| None=None, tcp_keepalive: bool=True)`** — line 71; method; internal. No docstring.
- **`IPv6TCPLink.open(self)`** — line 91; method; public/exported. No docstring.
- **`IPv6TCPLink.close(self)`** — line 111; method; public/exported. No docstring.
- **`_link_override(url: str)`** — line 129; function; internal. No docstring.
- **`install_url_override() -> None`** — line 138; function; public/exported. Override pylink and pycampbellcr1000 URL factory to support IPv6. Call this once at startup.
- **`pakbus_url(host: str, port: int) -> str`** — line 150; function; public/exported. Construct a pakbus:// URL for IPv6 hosts.
- **`open_pakbus_link(host: str, port: int, connect_timeout: float=PAKBUS.response_timeout_seconds, tcp_keepalive: bool=True) -> Iterator[IPv6TCPLink]`** — line 156; function; public/exported. No docstring.

### `biochar_app/pakbus/core/network_preflight.py`

- **`_error_detail(exc: Exception) -> str`** — line 36; function; internal. No docstring.
- **`ping_router(host: str, timeout: float=3.0, count: int=3) -> tuple[bool, str]`** — line 40; function; public/exported. Resolve the router DDNS name and make a bounded ICMP reachability check.
- **`_probe_endpoint(host: str, port: int, *, attempts: int, timeout: float, retry_seconds: float, port_check: PortCheck, sleeper: Callable[[float], None], clock: Callable[[], datetime]) -> tuple[bool, str, list[dict]]`** — line 95; function; internal. No docstring.
- **`_last_reboot_attempt(state_path: Path) -> tuple[datetime \| None, str \| None]`** — line 131; function; internal. No docstring.
- **`_reserve_reboot(state_path: Path, *, now: datetime, configured_host: str, router_host: str) -> None`** — line 144; function; internal. Persist the attempt before submitting it so uncertainty cannot cause a retry.
- **`run_network_preflight(host: str, port: int, *, router_url: str, router_ping_host: str, router_ping_timeout: float, router_ping_count: int, client_mac: str, client_ipv6_suffix: str, recovery_enabled: bool, reboot_authorized: bool, username: str \| None, password: str \| None, verify_tls: bool, ca_bundle: str \| Path \| None, state_path: Path, attempts: int, timeout: float, retry_seconds: float, reboot_cooldown_seconds: float, reboot_wait_seconds: float, post_reboot_attempts: int, post_reboot_retry_seconds: float, port_check: PortCheck, ping_check: PingCheck=ping_router, sleeper: Callable[[float], None]=time.sleep, clock: Callable[[], datetime]=lambda: datetime.now(timezone.utc)) -> NetworkPreflightResult`** — line 172; function; public/exported. Gate all PakBus work on router ICMP, then check the logger endpoint.

### `biochar_app/scripts/aggregation.py`

- **`build_summary(df: pd.DataFrame, year: int, get_period_specs: PeriodSpecFn, variables: Iterable[str], strips: Iterable[str], depths: Iterable[str], compute_fn: ComputeFn, zero_ratio_for: Iterable[str]=()) -> dict[str, Dict]`** — line 19; function; public/exported. A generic driver that: - asks get_period_specs(year) for { code: (start_ts,end_ts) } - for each period code, slices df on that interval - for each var/strip/depth calls compute_fn → (raw,ratio) - zeroes out ratio if var in zero_ratio_for - returns nested dict[period][var][strip_depth] = {raw_statistics, ratio_statistics}

### `biochar_app/scripts/app.py`

- **`serve_spa(request: Request) -> HTMLResponse`** — line 78; async function; public/exported. No docstring.

### `biochar_app/scripts/backup_source_data.py`

- **`_require_nonempty_string(payload: dict[str, Any], key: str) -> str`** — line 63; function; internal. No docstring.
- **`_validate_relative_path(value: str) -> Path`** — line 70; function; internal. No docstring.
- **`load_config(path: Path=DEFAULT_MANIFEST) -> BackupConfig`** — line 77; function; public/exported. Load and validate the source-backup manifest.
- **`_validate_secret_exclusions(patterns: Sequence[str]) -> None`** — line 139; function; internal. No docstring.
- **`is_excluded(relative_path: PurePosixPath, patterns: Sequence[str]) -> bool`** — line 148; function; public/exported. Return whether a source-relative path matches an exclusion pattern.
- **`inventory_source(project_root: Path, source: SourceSpec, global_excludes: Sequence[str]) -> InventoryRecord`** — line 155; function; public/exported. Count regular, non-excluded files without following symbolic links.
- **`approved_source_files(project_root: Path, source: SourceSpec, global_excludes: Sequence[str]) -> list[tuple[Path, PurePosixPath]]`** — line 213; function; public/exported. Return approved regular files and their source-relative paths.
- **`object_key(config: BackupConfig, source: SourceSpec, relative_path: PurePosixPath) -> str`** — line 253; function; public/exported. Return the destination object key for one approved source file.
- **`missing_source_files(config: BackupConfig, source: SourceSpec, remote_keys: set[str], *, project_root: Path=PROJECT_ROOT) -> list[tuple[Path, str]]`** — line 266; function; public/exported. Return approved local files whose exact object keys are absent.
- **`build_conditional_put_command(config: BackupConfig, local_path: Path, key: str) -> list[str]`** — line 284; function; public/exported. Build an upload command that cannot replace an existing object key.
- **`build_sync_command(config: BackupConfig, source: SourceSpec, *, project_root: Path=PROJECT_ROOT, dry_run: bool) -> list[str]`** — line 309; function; public/exported. Build a deletion-free AWS CLI sync command for one source.
- **`_format_bytes(byte_count: int) -> str`** — line 343; function; internal. No docstring.
- **`_collect_inventory(config: BackupConfig) -> list[InventoryRecord]`** — line 353; function; internal. No docstring.
- **`_run_aws(command: Sequence[str], *, quiet: bool=False) -> None`** — line 374; function; internal. No docstring.
- **`_run_aws_json(command: Sequence[str]) -> Any`** — line 386; function; internal. No docstring.
- **`_list_remote_keys(config: BackupConfig) -> set[str]`** — line 400; function; internal. No docstring.
- **`_write_run_manifest(config: BackupConfig, records: Sequence[InventoryRecord]) -> Path`** — line 427; function; internal. No docstring.
- **`run_backup(config: BackupConfig, *, dry_run: bool, missing_only: bool=False) -> int`** — line 448; function; public/exported. Inventory configured sources and run deletion-free sync operations.
- **`build_parser() -> argparse.ArgumentParser`** — line 574; function; public/exported. No docstring.
- **`main(argv: Sequence[str] \| None=None) -> int`** — line 602; function; public/exported. No docstring.

### `biochar_app/scripts/build_logger_download.py`

- **`main() -> None`** — line 22; function; public/exported. No docstring.

### `biochar_app/scripts/bulk_download_utils.py`

- **`_inject_year_if_missing(df: pd.DataFrame, year: Optional[int]) -> pd.DataFrame`** — line 40; function; internal. No docstring.
- **`load_sheet_as_dataframe(xlsx_path: str \| Path, spec: BulkSheetSpec) -> pd.DataFrame`** — line 48; function; public/exported. No docstring.
- **`load_csv_as_dataframe(csv_path: str \| Path, spec: BulkSheetSpec) -> pd.DataFrame`** — line 55; function; public/exported. No docstring.
- **`load_spec_as_dataframe(xlsx_path: str \| Path, spec: BulkSheetSpec) -> pd.DataFrame`** — line 63; function; public/exported. No docstring.
- **`dataframe_to_csv_bytes(df: pd.DataFrame) -> bytes`** — line 68; function; public/exported. No docstring.
- **`build_zip_for_selection(xlsx_path: str \| Path, selected_keys: list[str], registry: Optional[list[BulkSheetSpec]]=None) -> bytes`** — line 77; function; public/exported. No docstring.
- **`default_bulk_registry() -> list[BulkSheetSpec]`** — line 115; function; public/exported. Add new datasets by appending new BulkSheetSpec entries. Keep sheet_name EXACT (including trailing spaces).
- **`build_manifest(xlsx_path: str \| Path) -> dict[str, Any]`** — line 162; function; public/exported. Compatibility wrapper for routes.py. Returns the full bulk download manifest, including: - entries - years - granularities

### `biochar_app/scripts/bulk_downloads.py`

- **`_safe_int(v: Any) -> Optional[int]`** — line 94; function; internal. No docstring.
- **`_list_years_on_disk() -> list[int]`** — line 100; function; internal. No docstring.
- **`_list_resolutions_on_disk(year: int) -> list[str]`** — line 121; function; internal. No docstring.
- **`_summary_logger_parquet_path(year: int, resolution: str) -> Path`** — line 130; function; internal. No docstring.
- **`_summary_logger_ratios_parquet_path(year: int, resolution: str) -> Path`** — line 133; function; internal. No docstring.
- **`_summary_weather_base_dir(resolution: str) -> Path`** — line 136; function; internal. No docstring.
- **`_summary_weather_parquet_candidates(year: int, resolution: str) -> list[Path]`** — line 145; function; internal. No docstring.
- **`_logger_parquet_path(year: int, resolution: str) -> Path`** — line 153; function; internal. No docstring.
- **`_logger_ratios_parquet_path(year: int, resolution: str) -> Optional[Path]`** — line 159; function; internal. No docstring.
- **`_weather_parquet_path(year: int, resolution: str) -> Optional[Path]`** — line 170; function; internal. No docstring.
- **`_read_parquet_df(path: Path) -> pd.DataFrame`** — line 187; function; internal. No docstring.
- **`_read_workbook_sheet_df(sheet_name: str) -> pd.DataFrame`** — line 195; function; internal. No docstring.
- **`_load_logger_download_df(year: int, resolution: str) -> pd.DataFrame`** — line 222; function; internal. No docstring.
- **`build_logger_download_files(year: int, resolution: str, unit_system: str) -> list[tuple[str, bytes]]`** — line 235; function; public/exported. Build the same logger export files for requests and offline publishing.
- **`_load_weather_download_df(year: int, resolution: str) -> pd.DataFrame`** — line 271; function; internal. No docstring.
- **`_zip_bytes(files: list[tuple[str, bytes]]) -> bytes`** — line 287; function; internal. No docstring.
- **`_build_biomass_hay_files() -> list[tuple[str, bytes]]`** — line 296; function; internal. Build the combined all-years field-biomass and hay-NIR archive files.
- **`bulk_download_manifest() -> dict[str, Any]`** — line 360; function; public/exported. No docstring.
- **`bulk_download(request: Request, payload: dict[str, Any])`** — line 474; async function; public/exported. No docstring.

### `biochar_app/scripts/cache.py`

- **`sizeof_df(df: pd.DataFrame) -> int`** — line 10; function; public/exported. Return the approximate in-memory size of a DataFrame in bytes, summing all its columns (deep=True counts object-dtypes accurately).
- **`available_memory_bytes() -> int`** — line 17; function; public/exported. Return how many bytes of RAM are currently available on this machine.
- **`MemoryBoundedCache.__init__(self, max_bytes: int, size_fn: Callable[[pd.DataFrame], int]=sizeof_df) -> None`** — line 24; method; internal. No docstring.
- **`MemoryBoundedCache.get(self, key: Hashable) -> pd.DataFrame \| None`** — line 35; method; public/exported. No docstring.
- **`MemoryBoundedCache.set(self, key: Hashable, value: pd.DataFrame) -> None`** — line 43; method; public/exported. No docstring.

### `biochar_app/scripts/csv_validation.py`

- **`normalize_dates(df: pd.DataFrame, *, source: str='') -> pd.DataFrame`** — line 5; function; public/exported. Enforce canonical date handling for Ward / biomass / soil CSVs.

### `biochar_app/scripts/data_loading.py`

- **`_load_logger_data_uncached(year: int, granularity: Optional[str]=None) -> pd.DataFrame`** — line 23; function; internal. Canonical loader for logger summary parquet data.
- **`_load_logger_data_uncached._normalize_timestamp_column(df_in: pd.DataFrame, col: str='timestamp') -> pd.DataFrame`** — line 35; nested function; internal. Force a clean, numpy-backed datetime64[ns] timestamp column.
- **`_load_logger_data_uncached._code_to_dt(code: str) -> datetime`** — line 79; nested function; internal. No docstring.
- **`_load_logger_data_cached(year: int, granularity: str) -> pd.DataFrame`** — line 122; function; internal. Load and merge one immutable runtime dataset per year/granularity.
- **`load_logger_data(year: int, granularity: Optional[str]=None) -> pd.DataFrame`** — line 127; function; public/exported. Return a process-cached logger, ratio, and weather dataset.
- **`clear_logger_data_cache() -> None`** — line 140; function; public/exported. Clear runtime data after an in-process data refresh or in tests.
- **`load_seasonal_logger_slice(year: int, variable: str, depth: str) -> pd.DataFrame`** — line 145; function; public/exported. Read only one variable/depth, without retaining full historical datasets.
- **`load_seasonal_logger_slice.wanted(name: str) -> bool`** — line 158; nested function; public/exported. No docstring.
- **`load_seasonal_logger_slice.read(path: Path, excluded: set[str]) -> pd.DataFrame`** — line 169; nested function; public/exported. No docstring.
- **`_weather_base_dir(granularity: str) -> Path`** — line 186; function; internal. No docstring.
- **`_weather_parquet_candidates(year: int, granularity: str) -> list[Path]`** — line 196; function; internal. No docstring.
- **`load_weather_data(year: int, granularity: Optional[str]=None) -> pd.DataFrame`** — line 208; function; public/exported. Canonical loader for processed weather parquet data.
- **`_parse_irrigation_timestamp(series: pd.Series) -> pd.Series`** — line 238; function; internal. No docstring.
- **`load_irrigation_data(path: Path \| str \| None=None) -> pd.DataFrame`** — line 256; function; public/exported. Canonical loader for cleaned irrigation management data.
- **`load_irrigation_data.expand_group(strip_group: object) -> list[str]`** — line 404; nested function; public/exported. No docstring.
- **`prepare_irrigation_input(df: pd.DataFrame) -> pd.DataFrame`** — line 616; function; public/exported. Prepare a dataframe for irrigation-analysis functions that require a DatetimeIndex with unique timestamps.

### `biochar_app/scripts/date_ranges.py`

- **`parquet_timestamp_range(path: Path) -> Optional[dict[str, str]]`** — line 7; function; public/exported. No docstring.
- **`parquet_gseason_range(path: Path) -> Optional[dict[str, str]]`** — line 28; function; public/exported. No docstring.
- **`build_date_ranges(base_dir: Path, years: list[int], granularities: list[str]) -> dict[int, dict[str, dict[str, str]]]`** — line 51; function; public/exported. Scan parquet files and return:

### `biochar_app/scripts/dev-tools/audit_unit_suffixes.py`

- **`iter_files(root: Path)`** — line 32; function; public/exported. No docstring.
- **`main()`** — line 45; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/build_documentation_catalog.py`

- **`clean_markdown(text: str) -> str`** — line 60; function; public/exported. No docstring.
- **`document_title(path: Path, text: str) -> str`** — line 68; function; public/exported. No docstring.
- **`document_description(text: str) -> str`** — line 76; function; public/exported. No docstring.
- **`classify(path: Path) -> tuple[str, str]`** — line 114; function; public/exported. No docstring.
- **`tracked_markdown_paths() -> list[Path]`** — line 149; function; public/exported. Return Markdown files represented in the repository index.
- **`collect_documents() -> list[DocumentEntry]`** — line 180; function; public/exported. No docstring.
- **`render_catalog(entries: list[DocumentEntry]) -> str`** — line 200; function; public/exported. No docstring.
- **`main() -> int`** — line 235; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/build_function_catalog.py`

- **`summary_line(text: str) -> str`** — line 58; function; public/exported. No docstring.
- **`safe_unparse(node: ast.AST \| None) -> str`** — line 66; function; public/exported. No docstring.
- **`PythonFunctionVisitor.__init__(self, relative_path: str) -> None`** — line 76; method; internal. No docstring.
- **`PythonFunctionVisitor.visit_ClassDef(self, node: ast.ClassDef) -> None`** — line 81; method; public/exported. No docstring.
- **`PythonFunctionVisitor.visit_FunctionDef(self, node: ast.FunctionDef) -> None`** — line 86; method; public/exported. No docstring.
- **`PythonFunctionVisitor.visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None`** — line 89; method; public/exported. No docstring.
- **`PythonFunctionVisitor._record_function(self, node: ast.FunctionDef \| ast.AsyncFunctionDef, *, is_async: bool) -> None`** — line 92; method; internal. No docstring.
- **`iter_source_files(root: Path, pattern: str) -> Iterable[Path]`** — line 133; function; public/exported. No docstring.
- **`collect_python_functions() -> tuple[list[FunctionEntry], list[str]]`** — line 140; function; public/exported. No docstring.
- **`nearest_jsdoc(lines: list[str], line_index: int) -> str`** — line 174; function; public/exported. No docstring.
- **`collect_javascript_from_text(text: str, relative_path: str, *, line_offset: int=0) -> list[FunctionEntry]`** — line 201; function; public/exported. No docstring.
- **`collect_javascript_functions() -> list[FunctionEntry]`** — line 267; function; public/exported. No docstring.
- **`markdown_safe(text: str) -> str`** — line 291; function; public/exported. No docstring.
- **`render_markdown(entries: list[FunctionEntry], errors: list[str]) -> str`** — line 295; function; public/exported. No docstring.
- **`main() -> int`** — line 344; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/check_battery_continuity.py`

- **`_load_year(path) -> pd.DataFrame \| None`** — line 21; function; internal. No docstring.
- **`_battery_cols(df: pd.DataFrame) -> list[str]`** — line 42; function; internal. No docstring.
- **`_continuity(ts: pd.Series) -> tuple[bool, pd.Timedelta \| None]`** — line 45; function; internal. No docstring.
- **`main() -> int`** — line 60; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/check_deployment_requirements.py`

- **`is_git_tracked(path: Path) -> bool`** — line 45; function; public/exported. Return whether Git tracks ``path`` relative to the repository root.
- **`directory_has_files(path: Path) -> bool`** — line 62; function; public/exported. No docstring.
- **`looks_like_readable_pdf(path: Path) -> bool`** — line 66; function; public/exported. No docstring.
- **`check_requirement(requirement: dict[str, str]) -> CheckResult`** — line 75; function; public/exported. No docstring.
- **`run_checks(*, git_only: bool=False) -> list[CheckResult]`** — line 115; function; public/exported. No docstring.
- **`parse_args() -> argparse.Namespace`** — line 124; function; public/exported. No docstring.
- **`main() -> int`** — line 139; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/check_irrigation_timing_alignment.py`

- **`load_logger_year(year: int) -> pd.DataFrame`** — line 27; function; public/exported. No docstring.
- **`first_positive_jump(series: pd.Series, irrigation_start: pd.Timestamp) -> dict[str, object]`** — line 44; function; public/exported. No docstring.
- **`main() -> None`** — line 96; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/check_lab_reference_anchors.py`

- **`ok(msg: str) -> None`** — line 58; function; public/exported. No docstring.
- **`warn(msg: str) -> None`** — line 61; function; public/exported. No docstring.
- **`fail(msg: str) -> None`** — line 64; function; public/exported. No docstring.
- **`IdCollector.__init__(self) -> None`** — line 70; method; internal. No docstring.
- **`IdCollector.handle_starttag(self, tag: str, attrs: list[tuple[str, Optional[str]]]) -> None`** — line 74; method; public/exported. No docstring.
- **`normalize_table_number(text: Optional[str]) -> Optional[str]`** — line 96; function; public/exported. Convert 'Table 18' -> 'table-18' Convert 'Table 7'  -> 'table-7'
- **`fetch_html(url: str, timeout: int=15) -> str`** — line 108; function; public/exported. No docstring.
- **`extract_ids(html: str) -> list[str]`** — line 113; function; public/exported. No docstring.
- **`simple_slug(text: str) -> str`** — line 118; function; public/exported. No docstring.
- **`score_candidate(fragment: str, candidate: str, table_hint: Optional[str], title_hint: Optional[str]) -> int`** — line 124; function; public/exported. Rough ranking for suggested ids. Higher is better.
- **`suggest_matches(fragment: str, ids_on_page: Sequence[str], table_number: Optional[str], table_title: Optional[str], limit: int=5) -> list[str]`** — line 155; function; public/exported. No docstring.
- **`build_anchor_records(lab_references: Mapping[str, object], only_page: Optional[str]=None) -> tuple[list[AnchorRecord], list[tuple[str, int, str]]]`** — line 181; function; public/exported. Returns: - records with fragments to validate - skipped refs without fragments: (lab_key, ref_index, source_url)
- **`semantic_checks(rec: AnchorRecord) -> list[SemanticIssue]`** — line 230; function; public/exported. Checks for anchors that exist but may still be poor semantic matches.
- **`parse_args() -> argparse.Namespace`** — line 362; function; public/exported. No docstring.
- **`main() -> int`** — line 386; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/check_lab_variable_metadata.py`

- **`check_csv_coverage(csv_path: Path, dataset_family: str, label: str, ignore_columns: set[str], ignore_compatibility_columns: set[str] \| None=None) -> list[str]`** — line 92; function; public/exported. No docstring.
- **`check_required_fields() -> list[str]`** — line 129; function; public/exported. No docstring.
- **`check_duplicate_aliases() -> list[str]`** — line 145; function; public/exported. No docstring.
- **`check_soil_bio_coverage() -> list[str]`** — line 168; function; public/exported. No docstring.
- **`check_nir_coverage() -> list[str]`** — line 176; function; public/exported. No docstring.
- **`check_soil_chem_coverage() -> list[str]`** — line 184; function; public/exported. No docstring.
- **`main() -> None`** — line 202; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/check_tables_soil_bio.py`

- **`main() -> None`** — line 7; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/check_tables_soil_chem.py`

- **`main() -> None`** — line 7; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/convert_images_to_webp.py`

- **`image_path(value: str \| Path) -> Path`** — line 42; function; public/exported. Resolve relative image paths beneath the static image directory.
- **`crop_white_border(img: Image.Image, padding: int=20) -> Image.Image`** — line 47; function; public/exported. No docstring.
- **`parse_args() -> argparse.Namespace`** — line 66; function; public/exported. No docstring.
- **`main() -> None`** — line 92; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/convert_kml_to_webp.py`

- **`main() -> None`** — line 19; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/convert_tex_to_word.py`

- **`run(cmd: list[str])`** — line 7; function; public/exported. Run a subprocess, printing its output on error.
- **`main()`** — line 15; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/convert_ward_docx_to_html.py`

- **`slugify(text: str) -> str`** — line 288; function; public/exported. No docstring.
- **`to_snake_case_filename(text: str) -> str`** — line 298; function; public/exported. No docstring.
- **`unique_slug(base: str, seen: set[str]) -> str`** — line 305; function; public/exported. No docstring.
- **`normalize_text(text: str) -> str`** — line 319; function; public/exported. No docstring.
- **`ensure_head(soup: BeautifulSoup) -> Tag`** — line 326; function; public/exported. No docstring.
- **`ensure_body(soup: BeautifulSoup) -> Tag`** — line 338; function; public/exported. No docstring.
- **`inject_css(soup: BeautifulSoup) -> None`** — line 350; function; public/exported. No docstring.
- **`wrap_body_content(soup: BeautifulSoup) -> None`** — line 356; function; public/exported. No docstring.
- **`collect_existing_ids(soup: BeautifulSoup) -> set[str]`** — line 366; function; public/exported. No docstring.
- **`add_heading_ids(soup: BeautifulSoup) -> None`** — line 376; function; public/exported. No docstring.
- **`add_explicit_named_anchors(soup: BeautifulSoup, output_name: str) -> None`** — line 394; function; public/exported. No docstring.
- **`_get_block_tags_in_order(soup: BeautifulSoup) -> list[Tag]`** — line 423; function; internal. No docstring.
- **`_find_first_matching_block(blocks: list[Tag], predicate: Callable[[str], bool]) -> tuple[Optional[int], Optional[Tag]]`** — line 430; function; internal. No docstring.
- **`_find_next_matching_block(blocks: list[Tag], start_idx: int, predicate: Callable[[str], bool], max_scan: int=80, used_indexes: Optional[set[int]]=None) -> tuple[Optional[int], Optional[Tag]]`** — line 440; function; internal. No docstring.
- **`_insert_anchor_before(tag: Tag, wanted_id: str, seen_ids: set[str]) -> bool`** — line 457; function; internal. No docstring.
- **`add_biological_report_anchors(soup: BeautifulSoup, output_name: str) -> None`** — line 490; function; public/exported. No docstring.
- **`add_biological_report_anchors.is_scale_rating(text: str) -> bool`** — line 529; nested function; public/exported. No docstring.
- **`add_biological_report_anchors.is_diversity_scale_text(text: str) -> bool`** — line 532; nested function; public/exported. No docstring.
- **`add_table_ids_from_captions(soup: BeautifulSoup) -> None`** — line 574; function; public/exported. No docstring.
- **`replace_word_bookmark_ids_with_table_ids(soup: BeautifulSoup) -> None`** — line 605; function; public/exported. No docstring.
- **`remove_empty_paragraphs(soup: BeautifulSoup) -> None`** — line 668; function; public/exported. No docstring.
- **`_basename_from_src(src: str) -> str`** — line 678; function; internal. No docstring.
- **`rewrite_image_paths(soup: BeautifulSoup, media_url_prefix: str) -> None`** — line 681; function; public/exported. No docstring.
- **`_remove_empty_ancestors(start_tag: Optional[Tag]) -> None`** — line 716; function; internal. No docstring.
- **`_paragraph_text_without_images(tag: Tag) -> str`** — line 738; function; internal. No docstring.
- **`_is_probable_page_footer_or_header(text: str) -> bool`** — line 747; function; internal. No docstring.
- **`remove_images_inside_headings(soup: BeautifulSoup) -> None`** — line 759; function; public/exported. No docstring.
- **`remove_page_header_footer_paragraphs(soup: BeautifulSoup) -> None`** — line 768; function; public/exported. No docstring.
- **`remove_decorative_transition_images(soup: BeautifulSoup, output_name: str) -> None`** — line 777; function; public/exported. No docstring.
- **`normalize_image_classes(soup: BeautifulSoup) -> None`** — line 806; function; public/exported. No docstring.
- **`apply_image_replacements(soup: BeautifulSoup, output_name: str) -> None`** — line 833; function; public/exported. No docstring.
- **`cleanup_html(soup: BeautifulSoup, output_name: str) -> None`** — line 951; function; public/exported. No docstring.
- **`output_name_for_docx(docx_name: str) -> str`** — line 978; function; public/exported. No docstring.
- **`convert_docx_to_html(docx_path: Path, media_dir: Path) -> str`** — line 987; function; public/exported. No docstring.
- **`iter_docx_files(directory: Path) -> Iterable[Path]`** — line 1007; function; public/exported. No docstring.
- **`main() -> int`** — line 1017; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/directory_map.py`

- **`generate_directory_map(start_path, level=0)`** — line 3; function; public/exported. Generate a map of the directory structure starting from the given path.

### `biochar_app/scripts/dev-tools/extract_field_photo_locations.py`

- **`strip_from_description(description: str) -> str`** — line 121; function; public/exported. No docstring.
- **`add_compass_rose(ax) -> None`** — line 133; function; public/exported. No docstring.
- **`write_png(rows: list[dict[str, object]]) -> None`** — line 157; function; public/exported. No docstring.
- **`write_png.find_by_description(pattern: str) -> pd.Series \| None`** — line 200; nested function; public/exported. No docstring.
- **`write_png.find_logger(label: str) -> pd.Series \| None`** — line 210; nested function; public/exported. No docstring.
- **`guess_pakbus_from_filename(path: Path) -> str`** — line 456; function; public/exported. Guess PakBus ID from filenames such as: PB10_IMG_7385.jpeg pb_10.jpg logger_PB02.jpeg
- **`photo_group_from_path(path: Path) -> str`** — line 470; function; public/exported. No docstring.
- **`load_existing_manual_fields() -> dict[str, dict[str, str]]`** — line 478; function; public/exported. No docstring.
- **`find_photos() -> list[Path]`** — line 502; function; public/exported. No docstring.
- **`read_exif(photo: Path) -> dict[str, Any]`** — line 517; function; public/exported. No docstring.
- **`build_rows(photos: list[Path]) -> list[dict[str, object]]`** — line 541; function; public/exported. No docstring.
- **`distance_ft(lat1: float, lon1: float, lat2: float, lon2: float) -> float`** — line 566; function; public/exported. Approximate distance between two lat/lon points in feet. Good enough for this small field-scale map.
- **`add_distance_label(ax, p1: pd.Series, p2: pd.Series, label_offset: tuple[float, float]=(0, 0), fontsize: int=7, draw_line: bool=True, linestyle: str='--') -> None`** — line 583; function; public/exported. No docstring.
- **`add_furrow_reference_lines(ax, nw: pd.Series \| None, ne: pd.Series \| None, sw: pd.Series \| None, se: pd.Series \| None, logger_df: pd.DataFrame) -> None`** — line 619; function; public/exported. No docstring.
- **`add_distance_tick(ax, edge_point: pd.Series, logger_point: pd.Series, tick_fraction: float=0.45) -> None`** — line 742; function; public/exported. No docstring.
- **`add_horizontal_tick_from_logger_to_edge(ax, edge_point: pd.Series, logger_point: pd.Series, tick_fraction: float=0.45) -> None`** — line 760; function; public/exported. No docstring.
- **`add_width_arrow_between_corners(ax, sw: pd.Series, se: pd.Series, y_offset: float=-5.5e-05) -> None`** — line 779; function; public/exported. No docstring.
- **`write_csv(rows: list[dict[str, object]]) -> None`** — line 811; function; public/exported. No docstring.
- **`write_geojson(rows: list[dict[str, object]]) -> None`** — line 833; function; public/exported. No docstring.
- **`main() -> int`** — line 870; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/find_max_vwc.py`

- **`get_vwc_columns(df: pd.DataFrame) -> list[str]`** — line 28; function; public/exported. No docstring.
- **`count_bad_episodes(mask: pd.Series) -> int`** — line 34; function; public/exported. No docstring.
- **`episode_stats(values: pd.Series, threshold: float) -> tuple[int, float]`** — line 41; function; public/exported. Return the longest continuous episode above threshold.
- **`get_episode_details(sub: pd.DataFrame, threshold: float) -> list[dict[str, Any]]`** — line 67; function; public/exported. Return detailed contiguous episodes where value > threshold.
- **`summarize_sensor_qa(all_values: pd.DataFrame) -> None`** — line 120; function; public/exported. No docstring.
- **`summarize_high_values_by_hour(all_values: pd.DataFrame) -> None`** — line 185; function; public/exported. No docstring.
- **`summarize_high_vwc_episodes(all_values: pd.DataFrame) -> None`** — line 206; function; public/exported. No docstring.
- **`main() -> None`** — line 243; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/find_unused_functions.py`

- **`get_py_files(root: Path)`** — line 21; function; public/exported. No docstring.
- **`collect_definitions(py_files)`** — line 24; function; public/exported. No docstring.
- **`collect_references(py_files)`** — line 40; function; public/exported. No docstring.
- **`main()`** — line 58; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/find_unused_scripts.py`

- **`iter_py_files(root: Path) -> Iterator[Path]`** — line 29; function; public/exported. No docstring.
- **`safe_read_text(path: Path) -> Optional[str]`** — line 39; function; public/exported. No docstring.
- **`parse_imports(py_file: Path) -> tuple[set[str], set[str]]`** — line 50; function; public/exported. Returns: (import_modules, from_modules)
- **`file_to_module(project_root: Path, file_path: Path) -> str`** — line 84; function; public/exported. Convert a file path like: <root>/biochar/scripts/convert_word_to_html.py into a module-ish name: biochar.scripts.convert_word_to_html
- **`module_prefixes(mod: str) -> set[str]`** — line 95; function; public/exported. "a.b.c" -> {"a", "a.b", "a.b.c"} Useful because code might import only "a.b" while the file is "a.b.c".
- **`is_likely_manual_script(path: Path) -> bool`** — line 106; function; public/exported. Heuristic: if the script looks like a CLI entrypoint, it may not be imported. We'll still report it, but you can optionally filter these out in output.
- **`main() -> None`** — line 121; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/function_doc_checker.py`

- **`extract_functions_with_doc(file_path, file_type='py')`** — line 4; function; public/exported. No docstring.
- **`scan_directory(base_path)`** — line 38; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/smoke_downloads.py`

- **`print_banner(title: str) -> None`** — line 154; function; public/exported. No docstring.
- **`content_disposition_filename(response: requests.Response) -> str`** — line 159; function; public/exported. No docstring.
- **`normalize_trace_option_for_test(trace_option: str) -> str`** — line 166; function; public/exported. No docstring.
- **`assert_filename_rules(filename: str, trace_option: str) -> None`** — line 174; function; public/exported. No docstring.
- **`preview_text(text: str, max_lines: int=35) -> str`** — line 193; function; public/exported. No docstring.
- **`validate_filename_rules(filename: str, trace_option: str) -> None`** — line 200; function; public/exported. No docstring.
- **`validate_zip(response: requests.Response, *, trace_option: str \| None=None) -> None`** — line 216; function; public/exported. No docstring.
- **`validate_csv_response(response: requests.Response) -> None`** — line 251; function; public/exported. No docstring.
- **`test_plot_download(case: dict[str, str]) -> None`** — line 271; function; public/exported. No docstring.
- **`get_summary_stats(variable: str=DEFAULT_VARIABLE) -> dict`** — line 300; function; public/exported. No docstring.
- **`test_summary_download(case: dict[str, str]) -> None`** — line 319; function; public/exported. No docstring.
- **`validate_smoke_metadata() -> None`** — line 352; function; public/exported. No docstring.
- **`main() -> None`** — line 366; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/summarize_diagnostics_metadata.py`

- **`get_module_docstring(path: Path) -> str`** — line 21; function; public/exported. No docstring.
- **`get_imports(path: Path) -> list[str]`** — line 29; function; public/exported. No docstring.
- **`get_top_level_functions(path: Path) -> list[str]`** — line 47; function; public/exported. No docstring.
- **`get_constants(path: Path) -> list[str]`** — line 59; function; public/exported. No docstring.
- **`find_keywords(text: str) -> list[str]`** — line 79; function; public/exported. No docstring.
- **`summarize_file(path: Path) -> str`** — line 108; function; public/exported. No docstring.
- **`main() -> None`** — line 145; function; public/exported. No docstring.

### `biochar_app/scripts/dev-tools/view_parquet.py`

- **`summarize_file(path: Path) -> None`** — line 13; function; public/exported. Print diagnostics for a single parquet file: filename, columns, shape, dtypes, and first rows.
- **`main()`** — line 31; function; public/exported. No docstring.

### `biochar_app/scripts/errors.py`

- **`UserFacingError.__str__(self) -> str`** — line 17; method; internal. No docstring.

### `biochar_app/scripts/etl.py`

- **`write_parquet_atomic(frame: pd.DataFrame, destination: Path) -> None`** — line 180; function; public/exported. Write Parquet beside its destination and replace only after success.
- **`require_frozen_year_permission(years: list[int], allow: bool) -> None`** — line 195; function; public/exported. No docstring.
- **`update_dataset_metadata(metadata: DatasetMetadata, key: str, values: pd.Series) -> None`** — line 214; function; public/exported. No docstring.
- **`write_dataset_metadata(metadata: DatasetMetadata, years: list[int]) -> None`** — line 243; function; public/exported. Write automatically generated dataset metadata constants.
- **`_metadata_product_paths(parquet_dir: Path, year: int) -> tuple[Path, Path]`** — line 281; function; internal. No docstring.
- **`_dataset_metadata_years(target_years: list[int], parquet_dir: Path=Path(PARQUET_DIR)) -> list[int]`** — line 288; function; internal. Include years with complete products and keep published years required.
- **`collect_dataset_metadata_from_processed_outputs(years: list[int], parquet_dir: Path=Path(PARQUET_DIR)) -> DatasetMetadata`** — line 301; function; public/exported. Calculate site-wide metadata from canonical outputs for every year.
- **`tz_name(tz_like: Any) -> str`** — line 821; function; public/exported. Return a pandas-friendly timezone name string.
- **`apply_logger_clock_corrections(ts: pd.Series, logger_tag: str) -> pd.Series`** — line 840; function; public/exported. Apply piecewise absolute clock offsets to a naive timestamp series.
- **`build_logger_clock_corrections_audit() -> pd.DataFrame`** — line 876; function; public/exported. Build an audit table documenting logger clock corrections.
- **`write_logger_clock_corrections_audit(output_path: Path) -> None`** — line 994; function; public/exported. Write logger clock correction metadata audit CSV.
- **`apply_logger_seasonal_civil_time(ts: pd.Series, *, fixed_tz: str=LOGGER_FIXED_STANDARD_TZ, local_tz: Any=DEFAULT_TIMEZONE) -> pd.Series`** — line 1018; function; public/exported. Convert corrected logger timestamps from a fixed MST base into America/Denver civil time.
- **`ts_to_iso_minute(ts_any: Any) -> str`** — line 1046; function; public/exported. No docstring.
- **`ts_to_iso_date(ts_any: Any) -> str`** — line 1057; function; public/exported. No docstring.
- **`make_timestamp_or_raise(value: str, *, context: str='') -> pd.Timestamp`** — line 1068; function; public/exported. No docstring.
- **`force_datetime64_ns(s: pd.Series) -> pd.Series`** — line 1075; function; public/exported. No docstring.
- **`normalize_logger_timestamp_series(ts: Series) -> Series`** — line 1080; function; public/exported. Parse raw logger timestamp text to naive datetime.
- **`normalize_weather_timestamp_series(ts: pd.Series, tz: Any=DEFAULT_TIMEZONE) -> pd.Series`** — line 1090; function; public/exported. Normalize CoAgMet timestamps: - parse - localize naive to tz, shifting DST gaps forward - convert any tz-aware to tz - drop tz info (timezone-naive)
- **`make_timestamp_column_naive(df_in: pd.DataFrame, col: str='timestamp') -> pd.DataFrame`** — line 1108; function; public/exported. If df[col] is timezone-aware, convert to DEFAULT_TIMEZONE and drop tz info.
- **`make_datetimeindex_naive(df_in: pd.DataFrame, copy: bool=True) -> pd.DataFrame`** — line 1121; function; public/exported. If df.index is a tz-aware DatetimeIndex, convert to DEFAULT_TIMEZONE and drop tz info.
- **`convert_soil_t_to_fahrenheit(df_in: pd.DataFrame, copy: bool=True) -> pd.DataFrame`** — line 1140; function; public/exported. No docstring.
- **`rename_logger_columns(df: pd.DataFrame, logger_name: str) -> pd.DataFrame`** — line 1153; function; public/exported. No docstring.
- **`_clean_col_name(s: object) -> str`** — line 1174; function; internal. No docstring.
- **`_read_toa5_table1_dat(datfile: Path) -> pd.DataFrame`** — line 1177; function; internal. No docstring.
- **`_candidate_logger_files(tag: str, year: int, data_raw_dir: Path=Path(DATA_RAW_DIR)) -> list[Path]`** — line 1200; function; internal. Resolve which .dat files should contribute to a (tag,year).
- **`_read_pakbus_archive(tag: str, year: int, archive_root: Path=Path(PAKBUS_ARCHIVE_DIR)) -> Optional[pd.DataFrame]`** — line 1232; function; internal. Read one station from the accepted annual PakBus archive.
- **`read_logger_data(tag: str, year: int, *, data_raw_dir: Path=Path(DATA_RAW_DIR), archive_root: Path=Path(PAKBUS_ARCHIVE_DIR)) -> Optional[pd.DataFrame]`** — line 1275; function; public/exported. No docstring.
- **`merge_all_loggers(year: int) -> Optional[pd.DataFrame]`** — line 1369; function; public/exported. No docstring.
- **`replace_bad_values(df_in: pd.DataFrame, threshold: float=DEFAULT_BAD_VALUE_THRESHOLD, copy: bool=True) -> pd.DataFrame`** — line 1387; function; public/exported. No docstring.
- **`scale_vwc_to_percent(df_in: pd.DataFrame, *, copy: bool=True) -> pd.DataFrame`** — line 1401; function; public/exported. No docstring.
- **`add_swc_cylinder_volumes(df_in: pd.DataFrame, copy: bool=True) -> pd.DataFrame`** — line 1410; function; public/exported. Retain legacy VWC-scaled reference-cylinder water volumes.
- **`add_cs650_sensing_volume_water(df_in: pd.DataFrame, copy: bool=True) -> pd.DataFrame`** — line 1435; function; public/exported. Estimate local water volume within the documented CS650 sensing volume.
- **`add_temperature_differences(df_in: pd.DataFrame, *, copy: bool=True) -> pd.DataFrame`** — line 1470; function; public/exported. No docstring.
- **`add_swc_differences(df_in: pd.DataFrame, *, copy: bool=True) -> pd.DataFrame`** — line 1499; function; public/exported. No docstring.
- **`unpack_gseason_period(period_code: str, period_meta: Any) -> tuple[str, str, str]`** — line 1540; function; public/exported. No docstring.
- **`write_gseason_summary(year: int, df_daily: pd.DataFrame) -> None`** — line 1556; function; public/exported. No docstring.
- **`write_logger_download_zip(year: int, df_15min: pd.DataFrame) -> None`** — line 1664; function; public/exported. No docstring.
- **`write_weather_download_zip(year: int, df_15min: pd.DataFrame, download_url: str='', builder_url: str='') -> None`** — line 1738; function; public/exported. No docstring.
- **`aggregate_and_write(year: int, df: pd.DataFrame) -> None`** — line 1777; function; public/exported. Aggregate logger data.
- **`clean_weather_frame(dfw: pd.DataFrame) -> pd.DataFrame`** — line 1830; function; public/exported. No docstring.
- **`validate_datfiles_for_year(year: int) -> None`** — line 1856; function; public/exported. No docstring.
- **`_read_backup_state() -> dict[str, Any]`** — line 1883; function; internal. No docstring.
- **`_write_backup_state(state: dict[str, Any]) -> None`** — line 1892; function; internal. No docstring.
- **`maybe_backup_raw_data(force: bool=False) -> Path \| None`** — line 1899; function; public/exported. No docstring.
- **`generate_summaries(years: list[int], *, include_weather: bool=True) -> None`** — line 1947; function; public/exported. No docstring.
- **`generate_summaries._fmt_ts(x: Any) -> str`** — line 1976; nested function; internal. No docstring.
- **`resolve_target_year(cli_year: Optional[int]=None) -> int`** — line 2139; function; public/exported. Determine the year to process.
- **`safe_series_ratio(num: pd.Series, denom: pd.Series, eps: float=0.001) -> pd.Series`** — line 2153; function; public/exported. Compute num / denom but avoid blow-ups when denom ≈ 0.
- **`calculate_ratios(df_in: pd.DataFrame) -> pd.DataFrame`** — line 2171; function; public/exported. Build a ratio-only dataframe.
- **`update_plot_metadata(weather_frames: dict[int, pd.DataFrame]) -> None`** — line 2214; function; public/exported. Generate plot metadata from processed weather data.
- **`refresh_master_workbook_snapshot() -> dict[str, Any]`** — line 2325; function; public/exported. Download and install a validated master workbook without desktop sync.
- **`main() -> None`** — line 2332; function; public/exported. No docstring.

### `biochar_app/scripts/field_utils.py`

- **`get_strip_width_ft(strip: str) -> float`** — line 9; function; public/exported. No docstring.
- **`get_strip_length_ft(strip: str) -> float`** — line 12; function; public/exported. No docstring.
- **`get_strip_area_acres(strip: str) -> float`** — line 15; function; public/exported. No docstring.
- **`total_to_lb_ac(total_lb: float, strip: str) -> float`** — line 18; function; public/exported. No docstring.
- **`lb_ac_to_total(lb_ac: float, strip: str) -> float`** — line 21; function; public/exported. No docstring.
- **`gallons_to_inches_applied(gallons: float, strip: str) -> float`** — line 24; function; public/exported. No docstring.
- **`gpm_per_foot(gpm: float, strip: str) -> float`** — line 28; function; public/exported. No docstring.

### `biochar_app/scripts/get_weather_data.py`

- **`get_weather_column_labels(units: str=DEFAULT_UNITS) -> dict[str, str]`** — line 94; function; public/exported. Build a mapping from base 15-min column names (e.g. "soil_temp_5cm", "precip") to final column names with proper unit suffixes (e.g. "_in" or "_mm"), and convert 5 cm / 15 cm soil depths to 2 in / 6 in when using US units.
- **`fetch_weather_data(year: int) -> pd.DataFrame`** — line 133; function; public/exported. Fetch a full year of CoAgMet weather data for `year` and return a 15-minute-aggregated DataFrame.

### `biochar_app/scripts/gseason.py`

- **`matched_ratio_of_means(df: pd.DataFrame, numerator: str, denominator: str) -> tuple[float \| None, int]`** — line 19; function; public/exported. Seasonal ratio using the same finite observations for both strip means.
- **`_slice_and_mean(df: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp) -> pd.Series`** — line 32; function; internal. Column-wise mean of df[start:end] (inclusive). Assumes DatetimeIndex.
- **`compute_seasons(df: pd.DataFrame, year: int, periods: Mapping[str, Mapping[str, Any]]=DEFAULT_GSEASON_PERIODS, *, include_precip: bool=True) -> pd.DataFrame`** — line 39; function; public/exported. Compute one row per custom period.
- **`assign_gseason_periods(ts: pd.Timestamp, year: int) -> str \| None`** — line 177; function; public/exported. Return the period code in DEFAULT_GSEASON_PERIODS that contains timestamp `ts`. Handles wrap-around windows (e.g., Nov–Feb maps to the given `year`).

### `biochar_app/scripts/gseason_cache_warmer.py`

- **`_dated_default_periods(year: int) -> list[dict[str, str]]`** — line 28; function; internal. Expand standard month-day periods exactly as the browser editor does.
- **`warm_standard_gseason_cache(year: int, *, variables: Iterable[str]=VARIABLES, strips: Iterable[str]=STRIPS, depths: Iterable[str]=SENSOR_DEPTH_CODES, unit_systems: Iterable[str]=('us', 'metric'), verify_only: bool=False) -> dict[str, Any]`** — line 46; function; public/exported. Materialize default seasonal summaries for every dashboard filter.
- **`standard_cache_years() -> list[int]`** — line 142; function; public/exported. Include all years through the website default and later years with data.
- **`warm_standard_gseason_caches(years: Iterable[int] \| None=None, *, verify_only: bool=False) -> dict[str, Any]`** — line 151; function; public/exported. Verify all configured years, computing only missing or stale entries.
- **`main(argv: list[str] \| None=None) -> int`** — line 179; function; public/exported. Warm the standard cache on demand, primarily for deployment checks.

### `biochar_app/scripts/gseason_materialized_cache.py`

- **`gseason_source_paths(year: int) -> list[Path]`** — line 25; function; public/exported. Return files whose metadata determines whether a cached year is current.
- **`_content_digest(path: str, size: int, mtime: int, ctime: int, inode: int) -> str`** — line 37; function; internal. No docstring.
- **`source_fingerprint(paths: Iterable[Path]) -> str`** — line 46; function; public/exported. Identify source roles and bytes independently of host paths and timestamps.
- **`_configuration(*, year: int, variable: str, strip: str, depth: str, unit_system: str, periods: list[dict[str, Any]]) -> dict[str, Any]`** — line 60; function; internal. No docstring.
- **`_cache_path(cache_dir: Path, configuration: dict[str, Any]) -> Path`** — line 87; function; internal. No docstring.
- **`load_materialized_gseason_summary(*, year: int, variable: str, strip: str, depth: str, unit_system: str, periods: list[dict[str, Any]], cache_dir: Path=DEFAULT_CACHE_DIR, source_paths: Iterable[Path] \| None=None) -> list[dict[str, Any]] \| None`** — line 95; function; public/exported. Return cached rows only when format, configuration, and sources match.
- **`save_materialized_gseason_summary(*, year: int, variable: str, strip: str, depth: str, unit_system: str, periods: list[dict[str, Any]], rows: list[dict[str, Any]], cache_dir: Path=DEFAULT_CACHE_DIR, source_paths: Iterable[Path] \| None=None) -> Path`** — line 137; function; public/exported. Atomically persist one year/configuration of seasonal summary rows.

### `biochar_app/scripts/gseason_utils.py`

- **`generate_gseason_summary(year: int, periods: dict[str, dict[str, str]] \| None=None, overwrite: bool=False) -> None`** — line 39; function; public/exported. Build and persist growing-season summary JSON for a given year directly from the 15-min logger parquet + 15-min ratio parquet.
- **`generate_gseason_summary.stats(series: pd.Series) -> dict[str, float]`** — line 145; nested function; public/exported. No docstring.
- **`load_or_generate_gseason_summary(year: int, overwrite: bool=False) -> dict`** — line 224; function; public/exported. Load the nested JSON summary (period → variable → strip_depth → stats). Returns the raw dict, not a DataFrame.
- **`compute_summary_statistics(df: pd.DataFrame, variable: str, strip: str, depth: str)`** — line 249; function; public/exported. Compute summary statistics for raw and ratio values filtered by variable, strip, and depth. Returns two dictionaries: raw_stats and ratio_stats.
- **`compute_period_summary_rows(df: pd.DataFrame, *, year: int, periods: Any, variable: str, strip: str, depth: str) -> list[dict[str, Any]]`** — line 362; function; public/exported. Compute summary-statistic rows for any number of named date periods.
- **`compute_period_summary_rows.period_bounds(period: Mapping[str, Any]) -> tuple[pd.Timestamp, pd.Timestamp]`** — line 414; nested function; public/exported. No docstring.
- **`compute_period_summary_rows.logger_location(column: str, *, swc_raw: bool=False) -> str`** — line 433; nested function; public/exported. No docstring.
- **`compute_period_summary_rows.observation_count(column: str, period_df: pd.DataFrame) -> int`** — line 439; nested function; public/exported. No docstring.
- **`compute_period_summary_rows.coverage_fields(count: int, start_ts: pd.Timestamp, end_exclusive: pd.Timestamp) -> dict[str, Any]`** — line 461; nested function; public/exported. No docstring.
- **`get_flat_gseason_summary(year: int) -> pd.DataFrame`** — line 557; function; public/exported. Flatten the nested gseason JSON into a wide, analysis-friendly table.
- **`format_gseason_label(code: str) -> str`** — line 690; function; public/exported. No docstring.
- **`add_gseason_precip_from_daily(df_gs: pd.DataFrame, year: int, periods_raw) -> pd.DataFrame`** — line 700; function; public/exported. Attach seasonal precip sums to the growing-season dataframe.
- **`periods_to_list_of_dicts(periods: Any, *, preserve_year: bool=False) -> list[dict[str, str]]`** — line 785; function; public/exported. Normalize various PeriodSpec shapes to a list of dicts: [{"code":..., "label":..., "start":"MM-DD", "end":"MM-DD"}, ...]
- **`rebase_periods_to_anchor_year(periods: Any, *, source_year: int, target_year: int) -> list[dict[str, str]]`** — line 856; function; public/exported. Shift fully dated custom periods to another anchor year.
- **`add_gseason_irrigation_from_events(df_gs: pd.DataFrame, year: int, strip: str, periods_raw=None) -> pd.DataFrame`** — line 884; function; public/exported. Attach seasonal strip-level irrigation totals to the growing-season dataframe.
- **`build_gseason_frame_for_strip_depth(year: int, variable: str, strip: str, depth: str) -> pd.DataFrame`** — line 967; function; public/exported. Build the 3-row dataframe used for gseason plots & CSV downloads for a specific variable / strip / depth.

### `biochar_app/scripts/lab/biomass_field_tables.py`

- **`_input_csv_path() -> Path`** — line 55; function; internal. Default CSV location for the cleaned wide-form Biomass Field dataset. Adjust this path if you move the processed CSV.
- **`_as_period_obj(p: str) -> dict[str, str]`** — line 62; function; internal. No docstring.
- **`_year_from_period(period: str) -> int \| None`** — line 67; function; internal. Return the four-digit year from a biomass sampling-period label.
- **`_build_annual_strip_total_set(df: pd.DataFrame, period_keys: list[str], col_map: dict[str, Any]) -> dict[str, Any] \| None`** — line 78; function; internal. Sum dry field-sample weights by strip and calendar year.
- **`_build_fertilizer_context_sets(fertilizer_csv_path: Path, *, min_year: int \| None) -> list[dict[str, Any]]`** — line 154; function; internal. Build recommendation and activity-date tables for biomass context.
- **`get_biomass_field_table_payload(csv_path: str \| Path \| None=None, min_year: int \| None=None, fertilizer_csv_path: str \| Path \| None=None) -> dict[str, Any]`** — line 281; function; public/exported. Build the wide-form Biomass Field table payload.

### `biochar_app/scripts/lab/build_field_biomass_from_master.py`

- **`_normalize_location(value: object) -> str \| None`** — line 43; function; internal. No docstring.
- **`_parse_date(value: object) -> str \| None`** — line 48; function; internal. No docstring.
- **`_read_hay_sample_dates(workbook_path: Path) -> dict[int, dict[int, str \| None]]`** — line 64; function; internal. Return authoritative year/event dates from ``FIELD ACTIVITY DATES``.
- **`_canonical_date_for_source(*, source_date: str, year: int, source_name: str, canonical_dates: dict[int, dict[int, str \| None]], used_sample_numbers: set[int], has_dry_values: bool) -> tuple[str, int] \| None`** — line 106; function; internal. Match a source heading to the nearest unused authoritative hay event.
- **`extract_biomass_sheet(workbook_path: Path, sheet_name: str, *, canonical_dates: dict[int, dict[int, str \| None]] \| None=None) -> pd.DataFrame`** — line 175; function; public/exported. Return location/sampling_date/dry_g rows from one biomass worksheet.
- **`read_historical_biomass(path: Path, *, canonical_dates: dict[int, dict[int, str \| None]] \| None=None) -> pd.DataFrame`** — line 271; function; public/exported. Normalize the reviewed two-header 2023-2025 CSV to wide form.
- **`_observations_to_wide(observations: pd.DataFrame) -> pd.DataFrame`** — line 307; function; internal. No docstring.
- **`build_field_biomass(*, workbook_path: Path=BIOCHAR_MASTER_WORKBOOK, historical_path: Path=BIOMASS_HISTORICAL_CSV) -> pd.DataFrame`** — line 314; function; public/exported. Build wide biomass data, with reviewed historical values taking priority.
- **`_atomic_write_csv(dataframe: pd.DataFrame, path: Path) -> None`** — line 365; function; internal. No docstring.
- **`build_and_install_field_biomass(*, workbook_path: Path=BIOCHAR_MASTER_WORKBOOK, historical_path: Path=BIOMASS_HISTORICAL_CSV, output_path: Path=BIOMASS_FIELD_CSV) -> dict[str, Any]`** — line 378; function; public/exported. No docstring.
- **`main() -> None`** — line 397; function; public/exported. Compatibility entry point; ETL is now the preferred orchestrator.

### `biochar_app/scripts/lab/clean_ward_master_common.py`

- **`make_machine_name(name: str) -> str`** — line 105; function; public/exported. Convert headers like: "CEC/Sum of Cations me/100g" -> "cec_sum_of_cations_me_100g" "1:1 Soil pH"               -> "1_1_soil_ph" "Gram(+):Gram(-)"           -> "gram_gram"
- **`normalize_strip(value: object) -> Optional[str]`** — line 128; function; public/exported. Convert common strip/sample-id variants to canonical lab-master strings: strip_1 .. strip_4
- **`canonical_strip_to_display(value: object) -> str`** — line 160; function; public/exported. strip_1 -> STRIP 1
- **`canonical_strip_to_etl(value: object) -> Optional[str]`** — line 170; function; public/exported. strip_1 -> S1
- **`normalize_strip_column(df: pd.DataFrame, *, strip_col: str='strip') -> pd.DataFrame`** — line 180; function; public/exported. Return a copy with df[strip_col] normalized to canonical strip_n strings.
- **`derive_strip_column(df: pd.DataFrame, *, source_candidates: Sequence[str], target_col: str='strip') -> pd.DataFrame`** — line 188; function; public/exported. Create/overwrite a canonical `strip` column from the first available source column among `source_candidates`.
- **`parse_to_iso_date(value: object) -> Optional[str]`** — line 208; function; public/exported. Parse a value into an ISO date (YYYY-MM-DD) string, or None.
- **`normalize_date_columns(df: pd.DataFrame, *, date_cols: Mapping[str, str]) -> pd.DataFrame`** — line 224; function; public/exported. Rename + normalize date columns to ISO 'YYYY-MM-DD'.
- **`normalize_special_ward_value(value: ScalarValue, *, below_detection_to_zero: bool=True) -> ScalarValue`** — line 250; function; public/exported. Normalize special strings used in Ward/Lobato files.
- **`normalize_special_ward_values(df: pd.DataFrame, *, below_detection_to_zero: bool=True, exclude_cols: Iterable[str]=('strip', 'date_rec', 'date_rept', 'date_recd')) -> pd.DataFrame`** — line 278; function; public/exported. Apply special-value normalization across most columns.
- **`normalize_special_ward_values._normalize_cell(x: ScalarValue) -> ScalarValue`** — line 290; nested function; internal. No docstring.
- **`coerce_numeric_series(s: pd.Series) -> pd.Series`** — line 303; function; public/exported. Best-effort numeric coercion for columns that might include commas, whitespace, or stray symbols.
- **`coerce_numeric_columns(df: pd.DataFrame, *, exclude_cols: Iterable[str]=('strip', 'date_rec', 'date_rept', 'date_recd')) -> pd.DataFrame`** — line 327; function; public/exported. Apply numeric coercion to all non-excluded columns. Leaves excluded columns untouched.
- **`first_present(columns: Iterable[str], *candidates: str) -> Optional[str]`** — line 349; function; public/exported. No docstring.
- **`ensure_compatibility_columns(df: pd.DataFrame) -> pd.DataFrame`** — line 356; function; public/exported. Add stable/legacy column names expected by downstream code/UI if they are missing but can be derived from newer/alternative Ward/Lobato naming.
- **`add_fixed_depth_columns(df: pd.DataFrame, *, begin_in: int, end_in: int) -> pd.DataFrame`** — line 398; function; public/exported. No docstring.
- **`drop_admin_columns(df: pd.DataFrame, *, extra_drop: Iterable[str] \| None=None, preserve_cols: Iterable[str] \| None=None) -> pd.DataFrame`** — line 407; function; public/exported. Drop known admin columns (case-insensitive) if present.
- **`print_strip_summary(df: pd.DataFrame, *, strip_col: str='strip') -> None`** — line 430; function; public/exported. No docstring.
- **`print_date_summary(df: pd.DataFrame, *, date_col: str='date_rept') -> None`** — line 440; function; public/exported. No docstring.
- **`report_missing_columns(df: pd.DataFrame, expected: Iterable[str]) -> list[str]`** — line 460; function; public/exported. No docstring.
- **`report_unmatched_source_columns(df: pd.DataFrame, *, matched_output_columns: Iterable[str], ignore_columns: Iterable[str]=()) -> list[str]`** — line 470; function; public/exported. No docstring.
- **`read_ward_two_header_csv(path: Path) -> tuple[pd.DataFrame, dict[str, str]]`** — line 491; function; public/exported. Ward export format: row 0 = human headers row 1 = machine headers row 2+ = data
- **`read_clean_one_header_csv(path: Path) -> tuple[pd.DataFrame, dict[str, str]]`** — line 527; function; public/exported. Clean export format: single header row (already machine-readable)
- **`read_ward_master_csv(path: Path) -> tuple[pd.DataFrame, dict[str, str]]`** — line 549; function; public/exported. Auto-detect: - Try one-header clean CSV first (works if file is already cleaned) - If that doesn't look like a cleaned file, fall back to two-header reader
- **`clean_compiled_workbook(df: pd.DataFrame, *, admin_drop_cols: Iterable[str]=ADMIN_DROP_COLS, preserve_cols: Iterable[str] \| None=None) -> tuple[pd.DataFrame, dict[str, str]]`** — line 576; function; public/exported. Normalize a compiled one-header workbook.
- **`standardize_ward_dataframe(df: pd.DataFrame, *, strip_source_candidates: Sequence[str]=('strip', 'sample_id', 'sample_id_1'), date_cols: Mapping[str, str] \| None=None, below_detection_to_zero: bool=True, extra_drop_cols: Iterable[str] \| None=None, fixed_depth: tuple[int, int] \| None=None, numeric_exclude_cols: Iterable[str]=('strip', 'date_rec', 'date_rept', 'date_recd'), add_compatibility_aliases: bool=True) -> pd.DataFrame`** — line 626; function; public/exported. Apply the common normalization steps used by Ward/Lobato cleaners.
- **`validate_and_report(df: pd.DataFrame, *, strip_col: str='strip', date_col: str='date_rept', expected_columns: Iterable[str] \| None=None, matched_output_columns: Iterable[str] \| None=None, ignore_unmatched_columns: Iterable[str]=()) -> dict[str, list[str]]`** — line 677; function; public/exported. Convenience reporting wrapper for cleaners.
- **`write_clean_outputs(df: pd.DataFrame, header_map: dict[str, str], *, out_csv: Path, out_headers_json: Optional[Path]=None) -> None`** — line 713; function; public/exported. No docstring.

### `biochar_app/scripts/lab/merge_nir_into_master_v2.py`

- **`_as_str_cell(x) -> str`** — line 46; function; internal. Exact-ish string conversion without numeric normalization. We DO normalize NaN/None to empty string so that blank cells compare cleanly.
- **`signature_from_col(df: pd.DataFrame, col_idx: int) -> str`** — line 60; function; public/exported. Build the signature string for a column from the 4 data rows, preserving exact string forms (except NaN->"").
- **`load_master_test(master_test_csv: Path) -> tuple[list[str], pd.DataFrame]`** — line 68; function; public/exported. Master_test format: row 0 = human headers row 1 = machine headers  <-- we want these as mapping targets rows 2-5 = 4 data rows
- **`is_unnamed_col(col: object) -> bool`** — line 85; function; public/exported. No docstring.
- **`load_old_reference(old_csv: Path) -> tuple[list[str], pd.DataFrame]`** — line 89; function; public/exported. Old NIR reference file: row 0 = headers rows 1-4 = 4 data rows
- **`build_mapping(master_machine_headers: list[str], master_data: pd.DataFrame, old_headers: list[str], old_data: pd.DataFrame) -> tuple[dict[str, str], dict[str, list[str]], list[str]]`** — line 117; function; public/exported. Returns: mapping: old_name -> master_machine_name ambiguous: old_name -> list of possible master columns (if signature matches >1) unmapped: list of old columns with no matches
- **`main() -> None`** — line 161; function; public/exported. No docstring.

### `biochar_app/scripts/lab/merge_soilchem_supplemental.py`

- **`parse_date(value: Any) -> str`** — line 85; function; public/exported. No docstring.
- **`coerce_value(col: str, value: Any) -> Any`** — line 91; function; public/exported. No docstring.
- **`build_supplemental_clean(raw_csv: Path, clean_columns: list[str]) -> pd.DataFrame`** — line 100; function; public/exported. No docstring.
- **`main() -> None`** — line 137; function; public/exported. No docstring.

### `biochar_app/scripts/lab/reference_helpers.py`

- **`get_reference_bundle(reference_key: Optional[str]) -> Optional[VariableReferenceBundle]`** — line 17; function; public/exported. No docstring.
- **`get_reference_for_varspec(var_spec: LabVarSpec) -> Optional[VariableReferenceBundle]`** — line 22; function; public/exported. No docstring.
- **`has_reference(var_spec: LabVarSpec) -> bool`** — line 25; function; public/exported. No docstring.
- **`get_matching_band(value: float, interpretation: Optional[InterpretationInfo]) -> Optional[InterpretationBand]`** — line 32; function; public/exported. No docstring.
- **`get_band_label_for_value(value: Optional[float], bundle: Optional[VariableReferenceBundle]) -> Optional[str]`** — line 45; function; public/exported. No docstring.

### `biochar_app/scripts/lab/serializers.py`

- **`serialize_reference_bundle(bundle: Optional[VariableReferenceBundle]) -> Optional[dict[str, Any]]`** — line 8; function; public/exported. No docstring.

### `biochar_app/scripts/lab/suggest_glossary_aliases.py`

- **`normalize_text(value: str) -> str`** — line 81; function; public/exported. No docstring.
- **`humanize_column(col: str) -> str`** — line 84; function; public/exported. No docstring.
- **`load_glossary() -> dict`** — line 107; function; public/exported. No docstring.
- **`existing_aliases(item: dict) -> set[str]`** — line 110; function; public/exported. No docstring.
- **`item_matches_column(item: dict, col: str) -> bool`** — line 118; function; public/exported. No docstring.
- **`suggest_for_item(section_key: str, item: dict, columns: list[str]) -> list[dict]`** — line 159; function; public/exported. No docstring.
- **`main() -> None`** — line 194; function; public/exported. No docstring.

### `biochar_app/scripts/lab/update_ward_master_nir.py`

- **`_apply_raw_to_canonical_map(df: pd.DataFrame) -> pd.DataFrame`** — line 118; function; internal. No docstring.
- **`_canonicalize_header_map(header_map: dict[str, str]) -> dict[str, str]`** — line 132; function; internal. Keep the label map synchronized with source-to-canonical renames.
- **`_read_supplemental_nir_csv(path: Path, header_map: dict[str, str]) -> pd.DataFrame`** — line 140; function; internal. Read one-header Ward NIR data and return canonical cleaned rows.
- **`_merge_supplemental_nir_rows(dataframe: pd.DataFrame, header_map: dict[str, str]) -> pd.DataFrame`** — line 210; function; internal. No docstring.
- **`_rename_nir_date(df: pd.DataFrame) -> pd.DataFrame`** — line 226; function; internal. No docstring.
- **`_canonicalize_strip(value: object) -> str \| None`** — line 232; function; internal. No docstring.
- **`_find_sheet_name(xls: pd.ExcelFile, patterns: tuple[str, ...]) -> str`** — line 254; function; internal. No docstring.
- **`_read_one_2024_mineral_workbook(path: Path) -> pd.DataFrame`** — line 265; function; internal. No docstring.
- **`_drop_as_received_pct_when_dry_basis_exists(df: pd.DataFrame) -> pd.DataFrame`** — line 333; function; internal. Drop as-received/wet-basis percentage columns when a dry-basis equivalent exists.
- **`_read_2024_mineral_supplements() -> pd.DataFrame`** — line 372; function; internal. No docstring.
- **`_patch_missing_minerals(df: pd.DataFrame, supplement_df: pd.DataFrame) -> pd.DataFrame`** — line 393; function; internal. No docstring.
- **`update_ward_master_nir() -> None`** — line 425; function; public/exported. No docstring.

### `biochar_app/scripts/lab/update_ward_master_soilbio.py`

- **`_apply_rename_map(df: pd.DataFrame, rename_map: dict[str, str]) -> pd.DataFrame`** — line 102; function; internal. No docstring.
- **`_print_date_counts(csv_path, label: str) -> None`** — line 108; function; internal. No docstring.
- **`_merge_supplemental_raw_files_if_present(supplemental_csvs: Sequence) -> None`** — line 126; function; internal. Merge known supplemental raw Ward soil-bio files into the canonical cleaned CSV.
- **`_resolve_master_input() -> Path`** — line 167; function; internal. Return the preferred compiled master file path, with CSV fallback.
- **`_read_compiled_master(path: Path) -> pd.DataFrame`** — line 185; function; internal. Read Ward's compiled PLFA file from CSV or Excel.
- **`update_ward_master_soilbio() -> None`** — line 204; function; public/exported. No docstring.

### `biochar_app/scripts/lab/update_ward_master_soilchem.py`

- **`_snake_col(name: str) -> str`** — line 65; function; internal. No docstring.
- **`_apply_raw_to_canonical_map(df: pd.DataFrame) -> pd.DataFrame`** — line 78; function; internal. Apply RAW_TO_CANONICAL by coalescing source values into canonical columns.
- **`_find_machine_col_by_human_header(header_map: dict[str, str], human_name: str) -> Optional[str]`** — line 110; function; internal. No docstring.
- **`_ensure_sample_id_column(df_clean: pd.DataFrame, header_map: dict[str, str]) -> pd.DataFrame`** — line 123; function; internal. No docstring.
- **`_filter_to_project_rows(df_clean: pd.DataFrame) -> pd.DataFrame`** — line 168; function; internal. No docstring.
- **`_drop_blank_key_rows(df_clean: pd.DataFrame) -> pd.DataFrame`** — line 186; function; internal. Remove footer/comment/blank rows that do not have both strip and date_rec.
- **`_ensure_expected_soilchem_columns(df_clean: pd.DataFrame) -> pd.DataFrame`** — line 206; function; internal. No docstring.
- **`_standardize_soilchem_dataframe(df_raw: pd.DataFrame, compiled_master: bool=True) -> tuple[pd.DataFrame, dict[str, str]]`** — line 258; function; internal. Shared cleaning logic for both the compiled master and supplemental files.
- **`_read_supplemental_file(path: Path) -> pd.DataFrame`** — line 324; function; internal. No docstring.
- **`_print_date_counts(df: pd.DataFrame, label: str) -> None`** — line 335; function; internal. No docstring.
- **`_prepare_soilchem_csv(clean_csv: Path, output_csv: Path, supplemental_raw_csv: Optional[Path]=None) -> Path`** — line 351; function; internal. Prepare the canonical soil chemistry CSV.
- **`update_ward_master_soilchem(sheet: Optional[str]=None) -> None`** — line 414; function; public/exported. No docstring.

### `biochar_app/scripts/lab/ward_find_image_context.py`

- **`clean_text(text: str) -> str`** — line 31; function; public/exported. No docstring.
- **`collect_text_blocks(soup: BeautifulSoup) -> list[tuple[Tag, str]]`** — line 34; function; public/exported. Build a linear list of meaningful text-containing block tags in document order.
- **`find_nearest_block_index(img_tag: Tag, blocks: list[tuple[Tag, str]]) -> int \| None`** — line 50; function; public/exported. Find the first text block that is the image's parent, next sibling, or nearby ancestor context.
- **`main() -> None`** — line 72; function; public/exported. No docstring.

### `biochar_app/scripts/lab/ward_search_reference_terms.py`

- **`parse_args() -> argparse.Namespace`** — line 234; function; public/exported. No docstring.
- **`normalize_text(text: str) -> str`** — line 256; function; public/exported. No docstring.
- **`build_pattern(term: str, case_sensitive: bool, whole_word: bool) -> re.Pattern[str]`** — line 263; function; public/exported. No docstring.
- **`should_skip(path: Path, include_hidden: bool) -> bool`** — line 269; function; public/exported. No docstring.
- **`iter_files(root: Path, extensions: Sequence[str], include_hidden: bool) -> Iterable[Path]`** — line 274; function; public/exported. No docstring.
- **`extract_docx_text(path: Path) -> str \| None`** — line 289; function; public/exported. No docstring.
- **`read_file(path: Path) -> str \| None`** — line 305; function; public/exported. No docstring.
- **`search_file(path: Path, terms: Sequence[str], case_sensitive: bool, whole_word: bool, context: int, max_matches: int) -> list[MatchRecord]`** — line 318; function; public/exported. No docstring.
- **`filename_matches(path: Path, terms: Sequence[str], case_sensitive: bool) -> list[str]`** — line 367; function; public/exported. No docstring.
- **`print_match(m: MatchRecord) -> None`** — line 378; function; public/exported. No docstring.
- **`search_schema_key_in_sources(schema_key: str, source_files: Sequence[Path], case_sensitive: bool, whole_word: bool, context: int, max_matches_per_file: int) -> dict[str, list[MatchRecord]]`** — line 390; function; public/exported. Returns dict term -> matches for that schema key.
- **`summarize_schema_audit(source_files: Sequence[Path], case_sensitive: bool, whole_word: bool, context: int, max_matches_per_file: int) -> int`** — line 418; function; public/exported. No docstring.
- **`main() -> int`** — line 491; function; public/exported. No docstring.

### `biochar_app/scripts/logger_toa5.py`

- **`normalize_logger_timestamp_series(ts: Series) -> Series`** — line 71; function; public/exported. Parse TOA5 TIMESTAMP strings into pandas datetimes (timezone-naive). Expected format: 'YYYY-MM-DD HH:MM:SS'
- **`_read_toa5_table1_dat(datfile: Path) -> pd.DataFrame`** — line 79; function; internal. Read a Campbell Scientific TOA5 Table1 .dat file and return a DataFrame with column names derived from the TOA5 header row.
- **`read_dat_timestamps(datfile: Path) -> pd.Series`** — line 108; function; public/exported. Convenience helper: - reads TOA5 Table1 .dat - normalizes TIMESTAMP -> 'timestamp' if needed - parses timestamps using normalize_logger_timestamp_series() - drops NaT - returns Series[datetime64[ns]] suitable for diff/gap analysis

### `biochar_app/scripts/management/analyze_precipitation_retention.py`

- **`parse_args() -> argparse.Namespace`** — line 50; function; public/exported. No docstring.
- **`main() -> None`** — line 63; function; public/exported. No docstring.

### `biochar_app/scripts/management/apply_duplicate_actions.py`

- **`parse_args() -> argparse.Namespace`** — line 75; function; public/exported. No docstring.
- **`calculate_sha256(path: Path, chunk_size: int=1024 * 1024) -> str`** — line 115; function; public/exported. No docstring.
- **`normalize_boolean_series(values: pd.Series) -> pd.Series`** — line 128; function; public/exported. No docstring.
- **`load_inventory(inventory_csv: Path) -> pd.DataFrame`** — line 148; function; public/exported. No docstring.
- **`validate_duplicate_decisions(inventory: pd.DataFrame) -> pd.DataFrame`** — line 206; function; public/exported. No docstring.
- **`resolve_source_path(photo_dir: Path, relative_path: str) -> Path`** — line 288; function; public/exported. No docstring.
- **`validate_files(delete_rows: pd.DataFrame, photo_dir: Path) -> list[tuple[str, Path]]`** — line 323; function; public/exported. No docstring.
- **`print_plan(validated_files: list[tuple[str, Path]], photo_dir: Path, apply_changes: bool) -> None`** — line 382; function; public/exported. No docstring.
- **`main() -> int`** — line 410; function; public/exported. No docstring.

### `biochar_app/scripts/management/audit_irrigation_event_ids.py`

- **`audit_text_files() -> None`** — line 27; function; public/exported. No docstring.
- **`audit_filenames() -> None`** — line 48; function; public/exported. No docstring.
- **`audit_csv_event_id_columns() -> None`** — line 57; function; public/exported. No docstring.
- **`audit_sqlite_databases() -> None`** — line 79; function; public/exported. No docstring.
- **`main() -> None`** — line 113; function; public/exported. No docstring.

### `biochar_app/scripts/management/build_irrigation_from_master.py`

- **`stable_event_id(date_value: object, start_value: object, strip_group: str) -> str`** — line 142; function; public/exported. Create a deterministic ID for a newly encountered workbook event.
- **`existing_event_ids(path: Path) -> dict[tuple[str, str, str], str]`** — line 155; function; public/exported. Read prior event IDs so unchanged events retain stable identifiers.
- **`retained_event_ids(*, candidate_path: Path, production_path: Path) -> dict[tuple[str, str, str], str]`** — line 192; function; public/exported. Retain IDs from prior products, with production as the authority.
- **`concurrent_group_counts(events: pd.DataFrame) -> pd.Series`** — line 208; function; public/exported. Count strip groups sharing one physical meter interval.
- **`build_candidate_from_events(events: pd.DataFrame, *, prior_event_ids: dict[tuple[str, str, str], str] \| None=None, source_workbook_name: str='biochar-data-master.xlsx') -> tuple[pd.DataFrame, pd.DataFrame]`** — line 219; function; public/exported. Expand valid group-level workbook events into canonical strip-level rows.
- **`build_qc_candidate(candidate: pd.DataFrame) -> pd.DataFrame`** — line 417; function; public/exported. Apply established photo-supported corrections and validate them.
- **`validate_production(production: pd.DataFrame, *, previous_production: pd.DataFrame \| None=None) -> None`** — line 446; function; public/exported. Validate schema, uniqueness, volumes, and accidental row loss.
- **`atomic_write_csv(path: Path, dataframe: pd.DataFrame) -> None`** — line 487; function; public/exported. Write one CSV through a temporary file and atomically replace it.
- **`atomic_write_json(path: Path, payload: dict[str, Any]) -> None`** — line 511; function; public/exported. Write one JSON audit through a temporary file.
- **`build_and_install_irrigation(*, workbook_path: Path=BIOCHAR_MASTER_WORKBOOK, candidate_path: Path=DEFAULT_CANDIDATE_CSV, qc_candidate_path: Path=IRRIGATION_QC_CSV, production_path: Path=IRRIGATION_PRODUCTION_CSV, invalid_rows_path: Path=DEFAULT_INVALID_ROWS_CSV, audit_path: Path=DEFAULT_AUDIT_JSON, dry_run: bool=False) -> dict[str, Any]`** — line 532; function; public/exported. Build, validate, and optionally install all irrigation products.
- **`parse_args() -> argparse.Namespace`** — line 594; function; public/exported. No docstring.
- **`main() -> None`** — line 614; function; public/exported. No docstring.

### `biochar_app/scripts/management/build_irrigation_qc_candidate.py`

- **`parse_args() -> argparse.Namespace`** — line 217; function; public/exported. No docstring.
- **`clean_text(value: object) -> str`** — line 263; function; public/exported. No docstring.
- **`normalize_strip_group(value: object) -> str`** — line 280; function; public/exported. No docstring.
- **`parse_datetime_column(series: pd.Series) -> pd.Series`** — line 308; function; public/exported. No docstring.
- **`require_columns(df: pd.DataFrame, required: list[str], source_name: str) -> None`** — line 318; function; public/exported. No docstring.
- **`make_event_id(start_timestamp: pd.Timestamp, end_timestamp: pd.Timestamp, strip_group: str) -> str`** — line 336; function; public/exported. Create an event ID from the corrected physical event identity.
- **`initialize_qc_columns(df: pd.DataFrame) -> pd.DataFrame`** — line 371; function; public/exported. No docstring.
- **`match_correction_rows(df: pd.DataFrame, correction: TimestampCorrection) -> pd.Series`** — line 410; function; public/exported. No docstring.
- **`apply_timestamp_corrections(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]`** — line 435; function; public/exported. No docstring.
- **`apply_shared_meter_classifications(df: pd.DataFrame) -> pd.DataFrame`** — line 650; function; public/exported. No docstring.
- **`validate_corrected_events(df: pd.DataFrame) -> None`** — line 688; function; public/exported. No docstring.
- **`format_output(df: pd.DataFrame) -> pd.DataFrame`** — line 766; function; public/exported. No docstring.
- **`build_pending_events(input_path: Path) -> pd.DataFrame`** — line 867; function; public/exported. No docstring.
- **`print_summary(input_df: pd.DataFrame, output_df: pd.DataFrame, audit: pd.DataFrame, pending: pd.DataFrame, output_path: Path) -> None`** — line 1041; function; public/exported. No docstring.
- **`main() -> int`** — line 1172; function; public/exported. No docstring.

### `biochar_app/scripts/management/build_meter_photo_inventory.py`

- **`parse_args() -> argparse.Namespace`** — line 176; function; public/exported. No docstring.
- **`resolve_exiftool(explicit_path: Path \| None) -> str`** — line 232; function; public/exported. No docstring.
- **`find_photos(photo_dir: Path) -> list[Path]`** — line 260; function; public/exported. No docstring.
- **`calculate_sha256(path: Path, chunk_size: int=1024 * 1024) -> str`** — line 290; function; public/exported. No docstring.
- **`read_exif_batch(exiftool: str, photo_dir: Path) -> dict[str, dict[str, Any]]`** — line 303; function; public/exported. No docstring.
- **`clean_text(value: object) -> str`** — line 394; function; public/exported. No docstring.
- **`optional_number(value: object) -> object`** — line 412; function; public/exported. No docstring.
- **`optional_integer(value: object) -> object`** — line 425; function; public/exported. No docstring.
- **`normalize_exif_datetime(value: object) -> str`** — line 438; function; public/exported. Convert common EXIF date formatting into an ISO-like string.
- **`select_timezone_offset(metadata: dict[str, Any]) -> tuple[str, str]`** — line 467; function; public/exported. No docstring.
- **`select_timestamp(metadata: dict[str, Any]) -> tuple[str, str, str]`** — line 496; function; public/exported. No docstring.
- **`derive_year(timestamp: object) -> object`** — line 514; function; public/exported. Derive a four-digit year from one timestamp value.
- **`infer_source_collection(relative_path: Path) -> str`** — line 547; function; public/exported. Infer provenance when originals are stored in source subdirectories.
- **`load_manual_values(output_csv: Path) -> dict[str, dict[str, str]]`** — line 562; function; public/exported. No docstring.
- **`build_inventory_rows(photos: list[Path], photo_dir: Path, metadata_by_path: dict[str, dict[str, Any]], preserved_manual: dict[str, dict[str, str]], progress_every: int) -> list[dict[str, object]]`** — line 612; function; public/exported. No docstring.
- **`apply_manual_datetime(inventory: pd.DataFrame) -> pd.DataFrame`** — line 815; function; public/exported. Build effective datetime and year using an optional manual timestamp.
- **`duplicate_filename_preference(filename: str) -> tuple[int, int, str]`** — line 887; function; public/exported. Return a deterministic archival-preference key.
- **`add_duplicate_information(inventory: pd.DataFrame) -> pd.DataFrame`** — line 961; function; public/exported. Add duplicate-group information and choose one preferred archival copy.
- **`order_columns(inventory: pd.DataFrame) -> pd.DataFrame`** — line 1176; function; public/exported. No docstring.
- **`print_summary(inventory: pd.DataFrame, output_csv: Path) -> None`** — line 1245; function; public/exported. No docstring.
- **`main() -> int`** — line 1384; function; public/exported. No docstring.

### `biochar_app/scripts/management/build_meter_review_workbook.py`

- **`parse_args() -> argparse.Namespace`** — line 102; function; public/exported. No docstring.
- **`find_column(df: pd.DataFrame, candidates: tuple[str, ...]) -> str \| None`** — line 177; function; public/exported. No docstring.
- **`normalize_filename(value: object) -> str`** — line 194; function; public/exported. No docstring.
- **`clean_text(value: object) -> str`** — line 200; function; public/exported. No docstring.
- **`valid_meter_reading(value: object) -> bool`** — line 209; function; public/exported. No docstring.
- **`load_corrections(corrections_csv: Path \| None) -> dict[str, dict[str, str]]`** — line 213; function; public/exported. No docstring.
- **`apply_corrections(metadata: pd.DataFrame, corrections: dict[str, dict[str, str]]) -> pd.DataFrame`** — line 257; function; public/exported. No docstring.
- **`load_metadata(metadata_csv: Path, photo_dir: Path) -> pd.DataFrame`** — line 289; function; public/exported. No docstring.
- **`select_inventory_photos(metadata: pd.DataFrame) -> pd.DataFrame`** — line 359; function; public/exported. Return every canonical inventory photo, ordered by timestamp and filename.
- **`register_heic_support() -> bool`** — line 396; function; public/exported. No docstring.
- **`read_image(image_path: Path, heic_available: bool) -> np.ndarray`** — line 404; function; public/exported. No docstring.
- **`resize_for_detection(image: np.ndarray, max_dimension: int=1800) -> tuple[np.ndarray, float]`** — line 423; function; public/exported. No docstring.
- **`detect_meter_face(image: np.ndarray) -> tuple[int, int, int] \| None`** — line 445; function; public/exported. Detect the circular meter face using a Hough-circle search.
- **`detect_meter_face.candidate_score(circle: np.ndarray) -> float`** — line 475; nested function; public/exported. No docstring.
- **`fixed_meter_head_crop(image: np.ndarray) -> np.ndarray`** — line 489; function; public/exported. Broad fallback crop for photographs where circle detection fails.
- **`crop_meter_head(image: np.ndarray) -> tuple[np.ndarray, str]`** — line 503; function; public/exported. Crop the complete meter head, retaining enough dial context for a human.
- **`save_workbook_crop(image_path: Path, crop_dir: Path, heic_available: bool) -> tuple[Path, str]`** — line 536; function; public/exported. No docstring.
- **`fit_thumbnail(image_path: Path, max_width: int, max_height: int) -> tuple[int, int]`** — line 580; function; public/exported. No docstring.
- **`add_instructions_sheet(workbook: Workbook) -> None`** — line 600; function; public/exported. No docstring.
- **`build_workbook(selected_photos: pd.DataFrame, output_xlsx: Path, crop_dir: Path, heic_available: bool, keep_crops: bool) -> None`** — line 643; function; public/exported. No docstring.
- **`count_reviewed_readings(workbook_path: Path) -> int`** — line 882; function; public/exported. No docstring.
- **`count_metadata_readings(metadata: pd.DataFrame) -> int`** — line 914; function; public/exported. No docstring.
- **`main() -> None`** — line 920; function; public/exported. No docstring.

### `biochar_app/scripts/management/compare_meter_photos_to_irrigation.py`

- **`parse_args() -> argparse.Namespace`** — line 125; function; public/exported. No docstring.
- **`clean_text(value: object) -> str`** — line 236; function; public/exported. No docstring.
- **`normalize_column_name(value: object) -> str`** — line 254; function; public/exported. No docstring.
- **`normalize_columns(df: pd.DataFrame) -> pd.DataFrame`** — line 260; function; public/exported. No docstring.
- **`require_columns(df: pd.DataFrame, required: tuple[str, ...], source_name: str) -> None`** — line 271; function; public/exported. No docstring.
- **`find_required_column(columns: list[str], candidates: tuple[str, ...], display_name: str, source_name: str) -> str`** — line 289; function; public/exported. No docstring.
- **`parse_datetime_series(series: pd.Series) -> pd.Series`** — line 307; function; public/exported. No docstring.
- **`parse_local_wall_datetime_series(series: pd.Series) -> pd.Series`** — line 323; function; public/exported. Parse local observations and discard offsets without shifting time.
- **`parse_local_wall_datetime_series.parse_one(value: object) -> pd.Timestamp`** — line 328; nested function; public/exported. No docstring.
- **`parse_numeric_series(series: pd.Series) -> pd.Series`** — line 350; function; public/exported. No docstring.
- **`join_unique_text(values: pd.Series) -> str`** — line 359; function; public/exported. No docstring.
- **`unique_numeric_values(values: pd.Series) -> list[float]`** — line 373; function; public/exported. No docstring.
- **`nullable_float(value: object) -> float \| None`** — line 389; function; public/exported. No docstring.
- **`normalize_strip_group(value: object) -> str \| None`** — line 403; function; public/exported. No docstring.
- **`normalize_location(value: object) -> str \| None`** — line 438; function; public/exported. No docstring.
- **`infer_location_from_strip_group(strip_group: str \| None) -> str \| None`** — line 452; function; public/exported. No docstring.
- **`parse_excel_date(value: object) -> date \| None`** — line 464; function; public/exported. No docstring.
- **`parse_excel_time(value: object) -> time \| None`** — line 490; function; public/exported. No docstring.
- **`combine_excel_date_and_time(date_value: object, time_value: object) -> pd.Timestamp`** — line 549; function; public/exported. No docstring.
- **`correct_overnight_end_times(start: pd.Series, end: pd.Series) -> pd.Series`** — line 575; function; public/exported. No docstring.
- **`load_photo_readings(path: Path) -> pd.DataFrame`** — line 599; function; public/exported. No docstring.
- **`find_irrigation_sheets(workbook_path: Path) -> list[tuple[int, str]]`** — line 766; function; public/exported. No docstring.
- **`load_master_irrigation_sheet(workbook_path: Path, sheet_name: str, year: int) -> pd.DataFrame`** — line 808; function; public/exported. No docstring.
- **`load_master_irrigation_events(workbook_path: Path) -> pd.DataFrame`** — line 1175; function; public/exported. No docstring.
- **`build_boundary_table(events: pd.DataFrame) -> pd.DataFrame`** — line 1219; function; public/exported. No docstring.
- **`candidate_photos_for_boundary(boundary: pd.Series, photos: pd.DataFrame, max_match_hours: float) -> pd.DataFrame`** — line 1406; function; public/exported. No docstring.
- **`select_best_photo(boundary: pd.Series, photos: pd.DataFrame, max_match_hours: float, time_tolerance_minutes: float, counter_tolerance_units: int) -> pd.Series \| None`** — line 1467; function; public/exported. No docstring.
- **`classify_boundary_comparison(photo_found: bool, within_time_tolerance: bool, workbook_counter_present: bool, within_counter_tolerance: bool) -> tuple[str, str]`** — line 1538; function; public/exported. No docstring.
- **`compare_boundary_to_camera(boundary: pd.Series, photos: pd.DataFrame, max_match_hours: float, time_tolerance_minutes: float, counter_tolerance_units: int) -> dict[str, object]`** — line 1610; function; public/exported. No docstring.
- **`build_boundary_comparison(boundaries: pd.DataFrame, photos: pd.DataFrame, max_match_hours: float, time_tolerance_minutes: float, counter_tolerance_units: int) -> pd.DataFrame`** — line 1848; function; public/exported. No docstring.
- **`boundary_record_for_event(event_key: str, boundary_type: str, boundary_qc: pd.DataFrame) -> pd.Series \| None`** — line 1886; function; public/exported. No docstring.
- **`prefixed_boundary_fields(prefix: str, row: pd.Series \| None) -> dict[str, object]`** — line 1916; function; public/exported. No docstring.
- **`classify_event_qc(start_status: str, end_status: str, volume_difference: float \| None, volume_tolerance_gallons: float) -> tuple[str, str]`** — line 2004; function; public/exported. No docstring.
- **`build_event_qc(events: pd.DataFrame, boundary_qc: pd.DataFrame, volume_tolerance_gallons: float) -> pd.DataFrame`** — line 2095; function; public/exported. No docstring.
- **`build_unmatched_photo_table(photos: pd.DataFrame, boundary_qc: pd.DataFrame) -> pd.DataFrame`** — line 2355; function; public/exported. No docstring.
- **`round_numeric_columns(df: pd.DataFrame) -> pd.DataFrame`** — line 2386; function; public/exported. No docstring.
- **`write_csv(df: pd.DataFrame, path: Path) -> None`** — line 2423; function; public/exported. No docstring.
- **`print_console_summary(photos: pd.DataFrame, events: pd.DataFrame, boundaries: pd.DataFrame, boundary_qc: pd.DataFrame, event_qc: pd.DataFrame, unmatched_photos: pd.DataFrame) -> None`** — line 2439; function; public/exported. No docstring.
- **`main() -> None`** — line 2584; function; public/exported. No docstring.

### `biochar_app/scripts/management/consolidate_meter_photo_review.py`

- **`clean(value: object) -> str`** — line 34; function; public/exported. No docstring.
- **`headers(sheet, row: int) -> dict[str, int]`** — line 45; function; public/exported. No docstring.
- **`copy_row_style(sheet, source_row: int, target_row: int) -> None`** — line 49; function; public/exported. No docstring.
- **`extend_data_validations(sheet, new_last_row: int) -> None`** — line 63; function; public/exported. No docstring.
- **`atomic_save(workbook, output_path: Path) -> None`** — line 72; function; public/exported. No docstring.
- **`consolidate(main_workbook: Path, supplemental_workbook: Path, originals_dir: Path, output_workbook: Path) -> dict[str, int]`** — line 88; function; public/exported. No docstring.
- **`parse_args() -> argparse.Namespace`** — line 197; function; public/exported. No docstring.
- **`main() -> None`** — line 206; function; public/exported. No docstring.

### `biochar_app/scripts/management/estimate_irrigation_holding_capacity.py`

- **`prune_stale_multidepth_figures(*, year: int, plot_log: pd.DataFrame, multidepth_plot_dir: Path) -> list[Path]`** — line 206; function; public/exported. Remove obsolete generated event plots for one successfully built year.
- **`concat_nonempty_informative_frames(frames: list[pd.DataFrame]) -> pd.DataFrame`** — line 252; function; public/exported. Concatenate nonempty frames without pandas' all-NA dtype warning.
- **`logger_order_flag_summary(arrival_order_table: pd.DataFrame) -> pd.DataFrame`** — line 276; function; public/exported. Return one console-summary row per flagged event and strip.
- **`build_irrigation_event_response_summary(arrival_times: pd.DataFrame, event_results: pd.DataFrame) -> pd.DataFrame`** — line 310; function; public/exported. Build one summary row per logger position for each irrigation event.
- **`analyze_loggers_all_depths(df_15min: pd.DataFrame, irrigation_events: pd.DataFrame, strips: list[str], year: int, logger_positions: list[str] \| None=None) -> pd.DataFrame`** — line 640; function; public/exported. Analyze irrigation responses for all available depths and selected loggers.
- **`build_enhanced_event_debug_table(event_results: pd.DataFrame, decimals: int=2) -> pd.DataFrame`** — line 803; function; public/exported. No docstring.
- **`build_enhanced_runtime_table(event_results: pd.DataFrame, min_events: int=3) -> pd.DataFrame`** — line 866; function; public/exported. No docstring.
- **`write_year_outputs(year: int, df_15min: pd.DataFrame, results: pd.DataFrame, zone_storage_table: pd.DataFrame, plot_results: pd.DataFrame \| None=None, *, diagnostics_dir: Path=IRRIGATION_DIAGNOSTICS_DIR, holding_capacity_dir: Path=HOLDING_CAPACITY_DIR, figures_dir: Path=IRRIGATION_FIGURES_DIR) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]`** — line 946; function; public/exported. Write yearly irrigation-analysis outputs.
- **`_append_if_not_empty(collection: list[pd.DataFrame], df: pd.DataFrame) -> None`** — line 1795; function; internal. No docstring.
- **`_write_zone_storage_outputs(all_event_storage_zone_tables: list[pd.DataFrame], *, holding_capacity_dir: Path) -> pd.DataFrame`** — line 1799; function; internal. No docstring.
- **`write_all_logger_debug_table(*, year: int, all_logger_results: pd.DataFrame, holding_capacity_dir: Path) -> pd.DataFrame`** — line 1890; function; public/exported. Write depth-level irrigation diagnostics for all logger positions.
- **`_write_combined_year_outputs(all_pre_start_flags: list[pd.DataFrame], all_trustworthy_tables: list[pd.DataFrame], all_position_pre_start_flags: list[pd.DataFrame], all_position_trustworthy_tables: list[pd.DataFrame], all_holding_capacity_tables: list[pd.DataFrame], all_water_balance_tables: list[pd.DataFrame], all_matched_sensor_event_tables: list[pd.DataFrame], combined_zone_storage: pd.DataFrame, *, diagnostics_dir: Path, holding_capacity_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]`** — line 1956; function; internal. No docstring.
- **`main() -> None`** — line 2132; function; public/exported. No docstring.

### `biochar_app/scripts/management/extract_irrigation_photo_events.py`

- **`parse_args() -> argparse.Namespace`** — line 84; function; public/exported. No docstring.
- **`get_exif_datetime_image(path: Path) -> tuple[str \| None, str]`** — line 138; function; public/exported. Extract DateTimeOriginal/DateTimeDigitized/DateTime from image EXIF.
- **`parse_exif_datetime(raw: str) -> str \| None`** — line 168; function; public/exported. No docstring.
- **`get_video_metadata_with_exiftool(path: Path) -> tuple[str \| None, str]`** — line 189; function; public/exported. Try to read video capture metadata using exiftool if available.
- **`parse_video_datetime(raw: str) -> str \| None`** — line 229; function; public/exported. Parse common exiftool video date strings.
- **`get_file_modified_timestamp(path: Path) -> tuple[str, str]`** — line 258; function; public/exported. No docstring.
- **`get_capture_timestamp(path: Path) -> tuple[str \| None, str]`** — line 262; function; public/exported. No docstring.
- **`list_media_files(photo_dir: Path) -> list[Path]`** — line 279; function; public/exported. No docstring.
- **`build_initial_photo_index(photo_dir: Path) -> pd.DataFrame`** — line 286; function; public/exported. No docstring.
- **`load_or_create_review_csv(photo_dir: Path, year: int, use_review: bool) -> pd.DataFrame`** — line 327; function; public/exported. No docstring.
- **`normalize_review_df(df: pd.DataFrame) -> pd.DataFrame`** — line 346; function; public/exported. No docstring.
- **`suggest_pairs(df: pd.DataFrame, max_event_hours: float, min_gallons: float) -> pd.DataFrame`** — line 383; function; public/exported. Greedy pairing: - Sort by timestamp. - Treat each reading as a possible start. - Pair with the next later reading that increases by at least min_gallons and is within max_event_hours. - Skip readings already consumed by a pair.
- **`enrich_with_irrigation_comparison(events_df: pd.DataFrame, irrigation_csv: Path)`** — line 466; function; public/exported. No docstring.
- **`suggest_pairs_from_known_irrigation_events(photo_df: pd.DataFrame, irrigation_csv: Path, max_start_window_hours: float=4.0, max_end_window_hours: float=4.0) -> pd.DataFrame`** — line 525; function; public/exported. Event-driven matching.
- **`append_unmatched_rows(events_df: pd.DataFrame, photo_df: pd.DataFrame) -> pd.DataFrame`** — line 691; function; public/exported. No docstring.
- **`attach_irrigation_matches(photo_df: pd.DataFrame, irrigation_csv: Path, max_match_minutes: float=90.0) -> pd.DataFrame`** — line 775; function; public/exported. No docstring.
- **`main() -> int`** — line 879; function; public/exported. No docstring.
- **`detect_irrigation_events_from_meter(df: pd.DataFrame, min_event_gallons: float=20000, max_gap_minutes: float=180) -> pd.DataFrame`** — line 965; function; public/exported. Detect irrigation events based purely on meter reading increases.

### `biochar_app/scripts/management/finalize_meter_photo_inventory.py`

- **`clean(value: object) -> str`** — line 89; function; public/exported. No docstring.
- **`normalize_reading(value: object) -> str`** — line 98; function; public/exported. No docstring.
- **`normalize_photo_datetime(value: object) -> str`** — line 105; function; public/exported. Return a capture timestamp normalized to second precision.
- **`valid_reading(value: object) -> bool`** — line 131; function; public/exported. No docstring.
- **`photo_family(filename: str) -> str`** — line 135; function; public/exported. No docstring.
- **`integer(value: object) -> int`** — line 140; function; public/exported. No docstring.
- **`read_csv_rows(path: Path) -> tuple[list[str], list[dict[str, str]]]`** — line 147; function; public/exported. No docstring.
- **`write_csv_rows(path: Path, fieldnames: list[str], rows: Iterable[dict[str, object]]) -> None`** — line 153; function; public/exported. No docstring.
- **`workbook_rows(path: Path, sheet_name: str, *, header_row: int=1) -> list[dict[str, object]]`** — line 161; function; public/exported. No docstring.
- **`read_main_review(path: Path) -> list[ReviewReading]`** — line 176; function; public/exported. No docstring.
- **`read_supplemental_review(path: Path) -> list[ReviewReading]`** — line 197; function; public/exported. Read the compact unresolved-photo review workbook.
- **`read_full_resolution_review(path: Path) -> list[ReviewReading]`** — line 247; function; public/exported. No docstring.
- **`read_corrections(path: Path \| None) -> dict[str, ReviewReading]`** — line 270; function; public/exported. No docstring.
- **`main_family_consensus(main_rows: list[ReviewReading]) -> tuple[dict[str, str], dict[str, list[str]]]`** — line 294; function; public/exported. No docstring.
- **`main_timestamp_consensus(main_rows: list[ReviewReading]) -> tuple[dict[str, str], dict[str, list[str]], dict[str, list[dict[str, str]]]]`** — line 314; function; public/exported. Return unambiguous reviewed readings keyed by exact capture second.
- **`choose_reading(inventory_row: dict[str, str], main_by_sha: dict[str, ReviewReading], supplemental_by_sha: dict[str, ReviewReading], followup_by_sha: dict[str, ReviewReading], corrections: dict[str, ReviewReading], family_consensus: dict[str, str], timestamp_consensus: dict[str, str]) -> tuple[str, str, str, list[dict[str, str]]]`** — line 358; function; public/exported. No docstring.
- **`preferred_record(rows: list[dict[str, str]]) -> dict[str, str]`** — line 440; function; public/exported. No docstring.
- **`duplicate_filename_preference(filename: str) -> int`** — line 452; function; public/exported. Prefer camera/date/descriptive names over UUID rendition names.
- **`finalize_inventory(inventory_csv: Path, main_workbook: Path, full_resolution_workbook: Path \| None, corrections_csv: Path \| None, output_csv: Path, manifest_csv: Path, audit_json: Path, supplemental_workbook: Path \| None=None, transfer_audit_csv: Path \| None=None, copy_unique_dir: Path \| None=None, originals_dir: Path \| None=None) -> dict[str, object]`** — line 475; function; public/exported. No docstring.
- **`parse_args() -> argparse.Namespace`** — line 701; function; public/exported. No docstring.
- **`main() -> None`** — line 717; function; public/exported. No docstring.

### `biochar_app/scripts/management/generate_fertilizer_clean.py`

- **`parse_args() -> argparse.Namespace`** — line 63; function; public/exported. No docstring.
- **`make_backup(path: Path, backup_dir: Path) -> Path \| None`** — line 77; function; public/exported. No docstring.
- **`strip_group_for_strip(strip: str) -> str`** — line 88; function; public/exported. No docstring.
- **`location_for_strip(strip: str) -> str`** — line 96; function; public/exported. No docstring.
- **`numeric_value(value: object) -> float`** — line 104; function; public/exported. No docstring.
- **`normalize_product_name(value: object) -> str`** — line 111; function; public/exported. No docstring.
- **`canonical_product_name(value: object) -> str`** — line 116; function; public/exported. No docstring.
- **`_excel_column_name(column_number: int) -> str`** — line 121; function; internal. No docstring.
- **`_product_rates_from_targets(*, n_lb_per_acre: float, p2o5_lb_per_acre: float, k2o_lb_per_acre: float, mn_lb_per_acre: float) -> dict[str, float]`** — line 129; function; internal. Return product rates needed to meet one strip's nutrient targets.
- **`_recommendation_row(*, year: int, strip: str, source_sheet: str, source_cell: str, source_product: object, product: str, product_rate: float) -> dict[str, object]`** — line 163; function; internal. No docstring.
- **`_append_strip_rows(rows: list[dict[str, object]], *, year: int, strip: str, source_sheet: str, targets: tuple[float, float, float, float], source_products: dict[str, object], source_cells: dict[str, str]) -> None`** — line 215; function; internal. No docstring.
- **`parse_2023_sheet(workbook: Path, sheet_name: str) -> pd.DataFrame`** — line 248; function; public/exported. No docstring.
- **`parse_modern_sheet(workbook: Path, sheet_name: str, year: int) -> pd.DataFrame`** — line 291; function; public/exported. No docstring.
- **`parse_fertilization_activity_dates(workbook: Path) -> pd.DataFrame`** — line 329; function; public/exported. Read field-level fertilization dates without inferring products or strips.
- **`build_fertilizer_clean(input_workbook: Path) -> pd.DataFrame`** — line 399; function; public/exported. No docstring.
- **`write_csv_atomic(frame: pd.DataFrame, destination: Path) -> None`** — line 447; function; public/exported. No docstring.
- **`build_and_install_fertilizer(input_workbook: Path=DEFAULT_INPUT_WORKBOOK, output_csv: Path=DEFAULT_OUTPUT_CSV) -> dict[str, object]`** — line 461; function; public/exported. No docstring.
- **`main() -> int`** — line 482; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/analyze_flow_infiltration.py`

- **`robust_model(outcome: str, data: pd.DataFrame, predictors: list[str] \| None=None) -> dict`** — line 26; function; public/exported. No docstring.
- **`corr(x: pd.Series, y: pd.Series) -> dict`** — line 67; function; public/exported. No docstring.
- **`bootstrap_ci(x: pd.Series, nboot: int=10000) -> tuple[float, float]`** — line 86; function; public/exported. No docstring.
- **`sign_flip_p(x: pd.Series, nperm: int=20000) -> float`** — line 94; function; public/exported. No docstring.
- **`build_zone_capacity_table(capacity: pd.DataFrame) -> pd.DataFrame`** — line 103; function; public/exported. Return a compact reader-facing summary of modeled zone capacity.
- **`build_typical_event_summary(water_balance: pd.DataFrame) -> pd.DataFrame`** — line 133; function; public/exported. Summarize the middle 50% of eligible observed events by strip.
- **`build_report(result: dict, correlations: dict, models: dict, paired_stats: dict, notes_n: int) -> str`** — line 190; function; public/exported. Build the research summary from the current model results.
- **`build_report.percent_change(model: dict) -> tuple[float, float, float]`** — line 193; nested function; public/exported. No docstring.
- **`build_report.point_change(model: dict) -> tuple[float, float, float]`** — line 198; nested function; public/exported. No docstring.
- **`main() -> None`** — line 300; function; public/exported. No docstring.
- **`main.pct_change(model: dict) -> tuple[float, float, float]`** — line 517; nested function; public/exported. No docstring.
- **`main.point_change(model: dict) -> tuple[float, float, float]`** — line 522; nested function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/analyze_irrigation_cessation.py`

- **`build_strip_profile_water(logger_df: pd.DataFrame, *, strip: str) -> pd.DataFrame`** — line 68; function; public/exported. Build complete area-weighted three-depth profile water for one strip.
- **`build_daily_profile(profile: pd.DataFrame) -> pd.DataFrame`** — line 133; function; public/exported. Summarize complete 15-minute profiles into robust daily medians.
- **`build_year_scenario(logger_df: pd.DataFrame, *, year: int) -> pd.DataFrame`** — line 155; function; public/exported. Calculate July 4 reserves and full-use days for every strip in one year.
- **`build_pair_summary(strip_summary: pd.DataFrame) -> pd.DataFrame`** — line 230; function; public/exported. Compare paired biochar and control July 4 storage and durations.
- **`signed(value: float, decimals: int=2) -> str`** — line 295; function; public/exported. Format one signed numeric result.
- **`write_report(strip_summary: pd.DataFrame, pair_summary: pd.DataFrame) -> None`** — line 300; function; public/exported. Write the maintained interpretation of the July 4 scenario.
- **`write_csv(frame: pd.DataFrame, path: Path) -> None`** — line 441; function; public/exported. Write one stable machine-readable result table.
- **`main() -> None`** — line 448; function; public/exported. Run the July 4 irrigation-cessation screening calculation.

### `biochar_app/scripts/management/irrigation_analysis/analyze_s3m_timing.py`

- **`_s3m_clock_state_for_event(timestamp: pd.Timestamp) -> tuple[str, int]`** — line 27; function; internal. Return the documented S3M correction state covering an event date.
- **`_read_yearly(prefix: str) -> pd.DataFrame`** — line 45; function; internal. No docstring.
- **`_as_datetime(frame: pd.DataFrame, columns: list[str]) -> pd.DataFrame`** — line 50; function; internal. No docstring.
- **`_earliest_delay(group: pd.DataFrame, strip: str, position: str) -> float`** — line 57; function; internal. No docstring.
- **`_photo_table() -> pd.DataFrame`** — line 66; function; internal. No docstring.
- **`build_lateral_diagnostics(prestart: pd.DataFrame) -> pd.DataFrame`** — line 90; function; public/exported. No docstring.
- **`build_variable_coherence(arrivals: pd.DataFrame) -> pd.DataFrame`** — line 144; function; public/exported. No docstring.
- **`classify_events(arrivals: pd.DataFrame, photo: pd.DataFrame, lateral: pd.DataFrame) -> pd.DataFrame`** — line 210; function; public/exported. No docstring.
- **`build_state_summary(classified: pd.DataFrame) -> pd.DataFrame`** — line 303; function; public/exported. No docstring.
- **`main() -> None`** — line 339; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/analyze_shallow_layer_retention.py`

- **`first_existing_column(frame: pd.DataFrame, candidates: tuple[str, ...]) -> str \| None`** — line 123; function; public/exported. Return the first candidate column present in a data frame.
- **`load_irrigation_events() -> pd.DataFrame`** — line 131; function; public/exported. Load the canonical irrigation table and define drying intervals.
- **`find_logger_parquet(year: int) -> Path`** — line 221; function; public/exported. Locate the canonical raw logger parquet for one year.
- **`load_logger_year(year: int) -> pd.DataFrame`** — line 238; function; public/exported. Load and normalize one year of 15-minute logger observations.
- **`find_weather_parquet(year: int) -> Path`** — line 264; function; public/exported. Locate processed 15-minute CoAgMet data for one year.
- **`load_weather_year(year: int) -> pd.DataFrame`** — line 279; function; public/exported. Load precipitation increments without fetching external data.
- **`accumulated_precipitation(weather: pd.DataFrame, *, start: pd.Timestamp, end: pd.Timestamp) -> float`** — line 299; function; public/exported. Sum precipitation increments in the half-open interval [start, end).
- **`build_shallow_strip_water(logger_df: pd.DataFrame, *, strip: str) -> pd.DataFrame`** — line 315; function; public/exported. Build a complete, area-weighted shallow-band time series for one strip.
- **`last_complete_source_day(source_end: pd.Timestamp, *, year: int) -> pd.Timestamp`** — line 388; function; public/exported. Return the last complete irrigation-season day available in a source.
- **`build_daily_pair_differences(shallow_by_strip: dict[str, pd.DataFrame], *, year: int, source_end: pd.Timestamp, minimum_observations: int=MIN_DAILY_PAIRED_OBSERVATIONS) -> pd.DataFrame`** — line 405; function; public/exported. Build simultaneous daily shallow-water differences for each strip pair.
- **`summarize_daily_irrigation_seasons(daily: pd.DataFrame) -> pd.DataFrame`** — line 477; function; public/exported. Summarize daily means and signed water-inch days by pair and year.
- **`extract_interval_series(shallow_df: pd.DataFrame, event: pd.Series) -> pd.DataFrame`** — line 529; function; public/exported. Extract one drying interval after an irrigation event.
- **`nearest_water_value(interval: pd.DataFrame, target: pd.Timestamp) -> tuple[float, pd.Timestamp \| pd.NaT]`** — line 560; function; public/exported. Return the closest complete spatial value within the configured tolerance.
- **`summarize_interval(interval: pd.DataFrame, weather: pd.DataFrame) -> dict[str, object] \| None`** — line 575; function; public/exported. Summarize shallow water and precipitation for one strip interval.
- **`summarize_interval.precip_to(target: pd.Timestamp) -> float`** — line 636; nested function; public/exported. No docstring.
- **`build_matched_events(event_summary: pd.DataFrame) -> pd.DataFrame`** — line 683; function; public/exported. Pair biochar and control intervals and add interpretable differences.
- **`stratified_bootstrap_ci(values: np.ndarray, years: np.ndarray, *, replicates: int=BOOTSTRAP_REPLICATES) -> tuple[float, float]`** — line 714; function; public/exported. Bootstrap a paired mean within years, preserving observed year weights.
- **`summarize_pairs(matched: pd.DataFrame, *, bootstrap_replicates: int=BOOTSTRAP_REPLICATES) -> pd.DataFrame`** — line 732; function; public/exported. Summarize all matched events and a rain-free sensitivity subset.
- **`summarize_by_year(matched: pd.DataFrame) -> pd.DataFrame`** — line 807; function; public/exported. Show whether the estimated paired difference is stable across years.
- **`_format_signed(value: float, decimals: int=3) -> str`** — line 836; function; internal. No docstring.
- **`write_markdown_report(pair_summary: pd.DataFrame, year_summary: pd.DataFrame, daily_season_summary: pd.DataFrame, matched: pd.DataFrame, *, source_end: pd.Timestamp) -> None`** — line 840; function; public/exported. Write the concise, maintained interpretation of the generated tables.
- **`write_markdown_report.value(outcome: str) -> str`** — line 1083; nested function; public/exported. No docstring.
- **`write_csv(frame: pd.DataFrame, path: Path) -> None`** — line 1129; function; public/exported. No docstring.
- **`main() -> None`** — line 1135; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/arrival.py`

- **`detect_sustained_baseline_arrival(vwc_series: pd.Series, baseline_vwc: float, irrigation_start: pd.Timestamp, response_threshold_vwc: float, min_persist_points: int=4, min_followup_rise_vwc: float=0.5) -> tuple[pd.Timestamp \| None, float \| None]`** — line 13; function; public/exported. Standard arrival: first time after irrigation start that VWC exceeds baseline by threshold and is followed by a sustained rise.
- **`detect_alt_arrival_from_vwc_step(vwc_series: pd.Series, response_threshold_vwc: float, min_persist_points: int=4, min_total_rise_vwc: float \| None=None) -> tuple[pd.Timestamp \| None, float \| None, float \| None]`** — line 65; function; public/exported. Detect alternate arrival from the VWC trace itself.
- **`build_irrigation_arrival_times(df_15min: pd.DataFrame, event_results: pd.DataFrame, response_threshold_vwc: float=ARRIVAL_RESPONSE_THRESHOLD_VWC, hours_before: float=EVENT_PLOT_HOURS_BEFORE, hours_after: float=EVENT_PLOT_HOURS_AFTER) -> pd.DataFrame`** — line 130; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/diagnostics.py`

- **`_first_existing_column(df: pd.DataFrame, candidates: tuple[str, ...]) -> str \| None`** — line 30; function; internal. Return the first candidate column present in a DataFrame.
- **`_normalize_event_id(series: pd.Series) -> pd.Series`** — line 40; function; internal. Normalize event IDs for reliable joins.
- **`build_photo_recorded_timestamp_audit(irrigation_events: pd.DataFrame, photo_events: pd.DataFrame, *, year: int \| None=None, review_threshold_min: float=PHOTO_TIMESTAMP_REVIEW_THRESHOLD_MIN) -> pd.DataFrame`** — line 51; function; public/exported. Compare photo-derived irrigation timestamps with recorded event timestamps.
- **`build_photo_recorded_timestamp_audit.build_review_reason(row: pd.Series) -> str`** — line 325; nested function; public/exported. No docstring.
- **`_logger_distance_ft(logger_position: object) -> float \| None`** — line 400; function; internal. No docstring.
- **`add_vertical_velocity_fields(response_summary: pd.DataFrame) -> pd.DataFrame`** — line 406; function; public/exported. Add vertical wetting-front velocity estimates to logger-level response table. Units: inches per minute.
- **`build_irrigation_horizontal_advance_summary(arrival_times: pd.DataFrame) -> pd.DataFrame`** — line 443; function; public/exported. Build one row per event × strip × depth summarizing movement along the furrow.
- **`build_irrigation_horizontal_advance_summary._val(loc: str, key: str) -> float \| None`** — line 496; nested function; internal. No docstring.
- **`build_irrigation_horizontal_advance_summary._meta(key: str) -> object`** — line 501; nested function; internal. No docstring.
- **`build_irrigation_horizontal_advance_summary._delta_time(a: float \| None, b: float \| None) -> float \| None`** — line 519; nested function; internal. No docstring.
- **`build_irrigation_horizontal_advance_summary._velocity(d1: float \| None, d2: float \| None, t1: float \| None, t2: float \| None) -> float \| None`** — line 524; nested function; internal. No docstring.
- **`battery_col_for_sensor(sensor_col: str) -> str \| None`** — line 597; function; public/exported. No docstring.
- **`battery_window_summary(df_15min: pd.DataFrame, battery_col: str \| None, start: pd.Timestamp, end: pd.Timestamp, vmin_ok: float=BATTERY_MIN_OK, vmax_ok: float=BATTERY_MAX_OK) -> dict[str, object]`** — line 603; function; public/exported. No docstring.
- **`detect_pre_start_response(df_15min: pd.DataFrame, event_results: pd.DataFrame, lookback_hours: float=6.0, min_increase: float=0.5, precip_col: str='precip_in', min_precip_in: float=MIN_PRECIP_IN) -> pd.DataFrame`** — line 648; function; public/exported. No docstring.
- **`classify_trustworthy_irrigation_events(pre_start_table: pd.DataFrame, min_bottom_response_delay_hr: float=MIN_BOTTOM_RESPONSE_DELAY_HR) -> pd.DataFrame`** — line 862; function; public/exported. No docstring.
- **`build_arrival_order_diagnostics(arrival_times: pd.DataFrame) -> pd.DataFrame`** — line 953; function; public/exported. No docstring.
- **`build_arrival_order_diagnostics._as_float_or_none(value: object) -> float \| None`** — line 959; nested function; internal. No docstring.
- **`build_arrival_order_diagnostics._as_bool(value: object) -> bool`** — line 963; nested function; internal. No docstring.
- **`build_arrival_order_diagnostics._depth_order_class(v6: float \| None, v12: float \| None, v18: float \| None) -> str`** — line 975; nested function; internal. No docstring.
- **`build_arrival_order_diagnostics._logger_order_class(top: float \| None, middle: float \| None, bottom: float \| None) -> str`** — line 992; nested function; internal. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/diagnostics/analyze_post_irrigation_retention_statistics.py`

- **`print_section(title: str) -> None`** — line 100; function; public/exported. No docstring.
- **`bh_adjust(p_values: pd.Series) -> pd.Series`** — line 106; function; public/exported. Benjamini-Hochberg adjustment, preserving missing values and index.
- **`stratified_bootstrap_mean_ci(values: np.ndarray, years: np.ndarray) -> tuple[float, float]`** — line 120; function; public/exported. Resample events within each year, retaining observed year weights.
- **`make_matched_events(events: pd.DataFrame) -> pd.DataFrame`** — line 135; function; public/exported. No docstring.
- **`paired_summary(matched: pd.DataFrame) -> pd.DataFrame`** — line 162; function; public/exported. No docstring.
- **`fit_hc3_model(data: pd.DataFrame) -> dict[str, float] \| None`** — line 218; function; public/exported. Fit difference ~ centered precipitation + year FE with HC3 covariance.
- **`adjusted_models(matched: pd.DataFrame) -> pd.DataFrame`** — line 294; function; public/exported. No docstring.
- **`write_csv(df: pd.DataFrame, filename: str) -> None`** — line 330; function; public/exported. No docstring.
- **`main() -> None`** — line 336; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/diagnostics/inspect_post_irrigation_retention.py`

- **`print_section(title: str) -> None`** — line 218; function; public/exported. No docstring.
- **`require_columns(df: pd.DataFrame, columns: list[str], *, table_name: str) -> None`** — line 225; function; public/exported. No docstring.
- **`first_existing_column(df: pd.DataFrame, candidates: list[str]) -> str \| None`** — line 244; function; public/exported. No docstring.
- **`write_csv(df: pd.DataFrame, filename: str) -> None`** — line 255; function; public/exported. No docstring.
- **`load_irrigation_events() -> pd.DataFrame`** — line 276; function; public/exported. No docstring.
- **`find_raw_logger_parquet(year: int) -> Path`** — line 517; function; public/exported. Locate the raw logger parquet for one year.
- **`load_logger_year(year: int) -> pd.DataFrame`** — line 568; function; public/exported. No docstring.
- **`find_weather_parquet(year: int) -> Path`** — line 648; function; public/exported. Locate the canonical processed 15-minute CoAgMet parquet.
- **`load_weather_year(year: int) -> pd.DataFrame`** — line 668; function; public/exported. Load cleaned precipitation increments; do not fetch external data.
- **`accumulated_precipitation(weather_df: pd.DataFrame, *, start: pd.Timestamp, end: pd.Timestamp) -> float`** — line 691; function; public/exported. Sum CoAgMet precipitation increments in the half-open [start, end).
- **`build_logger_profile_water(logger_df: pd.DataFrame, *, strip: str, logger_position: str) -> pd.DataFrame`** — line 712; function; public/exported. Calculate actual 0-18 inch profile water for one logger.
- **`build_strip_profile_water(logger_df: pd.DataFrame, *, strip: str) -> pd.DataFrame`** — line 846; function; public/exported. Build strip-level actual 0-18 inch soil-water storage.
- **`extract_event_retention_series(profile_df: pd.DataFrame, event: pd.Series) -> pd.DataFrame`** — line 972; function; public/exported. No docstring.
- **`nearest_checkpoint_row(event_df: pd.DataFrame, *, target_timestamp: pd.Timestamp) -> pd.Series \| None`** — line 1088; function; public/exported. No docstring.
- **`build_event_checkpoints(event_df: pd.DataFrame, weather_df: pd.DataFrame) -> pd.DataFrame`** — line 1141; function; public/exported. No docstring.
- **`trapezoid_auc(hours: pd.Series, water: pd.Series) -> float`** — line 1408; function; public/exported. No docstring.
- **`build_event_summary(event_df: pd.DataFrame, checkpoints: pd.DataFrame, weather_df: pd.DataFrame) -> dict[str, object] \| None`** — line 1444; function; public/exported. No docstring.
- **`build_event_summary.cp_value(label: str, col: str) -> float`** — line 1498; nested function; public/exported. No docstring.
- **`treatment_name(strip: str) -> str`** — line 1676; function; public/exported. No docstring.
- **`build_pair_summary(event_summary: pd.DataFrame) -> pd.DataFrame`** — line 1689; function; public/exported. Compare matched biochar/control intervals.
- **`main() -> None`** — line 1888; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/diagnostics/inspect_water_balance_outputs.py`

- **`require_columns(df: pd.DataFrame, columns: list[str], *, table_name: str) -> None`** — line 152; function; public/exported. Raise a clear error if required columns are missing.
- **`numeric_if_present(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame`** — line 173; function; public/exported. Convert listed columns to numeric where present.
- **`round_numeric(df: pd.DataFrame, decimals: int=2) -> pd.DataFrame`** — line 191; function; public/exported. Round numeric reporting columns.
- **`print_section(title: str) -> None`** — line 210; function; public/exported. No docstring.
- **`bool_series_if_present(df: pd.DataFrame, column: str, *, default: bool=False) -> pd.Series`** — line 217; function; public/exported. Return a boolean Series for a column when present.
- **`load_water_balance() -> pd.DataFrame`** — line 248; function; public/exported. No docstring.
- **`build_overall_summary(df: pd.DataFrame) -> pd.DataFrame`** — line 308; function; public/exported. No docstring.
- **`build_strip_summary(df: pd.DataFrame) -> pd.DataFrame`** — line 374; function; public/exported. No docstring.
- **`build_zone_summary(df: pd.DataFrame) -> pd.DataFrame`** — line 445; function; public/exported. No docstring.
- **`build_arrival_summary(df: pd.DataFrame) -> pd.DataFrame`** — line 504; function; public/exported. No docstring.
- **`build_correlation_table(df: pd.DataFrame) -> pd.DataFrame`** — line 593; function; public/exported. No docstring.
- **`build_correlations_by_strip(df: pd.DataFrame) -> pd.DataFrame`** — line 647; function; public/exported. No docstring.
- **`build_largest_residuals(df: pd.DataFrame) -> pd.DataFrame`** — line 718; function; public/exported. No docstring.
- **`build_storage_exceeds_applied_events(df: pd.DataFrame) -> pd.DataFrame`** — line 770; function; public/exported. No docstring.
- **`build_incomplete_zone_events(df: pd.DataFrame) -> pd.DataFrame`** — line 812; function; public/exported. No docstring.
- **`build_negative_zone_storage_events(df: pd.DataFrame) -> pd.DataFrame`** — line 854; function; public/exported. No docstring.
- **`build_complete_zone_strip_summary(df: pd.DataFrame) -> pd.DataFrame`** — line 905; function; public/exported. No docstring.
- **`build_complete_vs_all_summary(all_summary: pd.DataFrame, complete_summary: pd.DataFrame) -> pd.DataFrame`** — line 983; function; public/exported. No docstring.
- **`build_consistency_checks(df: pd.DataFrame) -> pd.DataFrame`** — line 1098; function; public/exported. No docstring.
- **`write_csv(df: pd.DataFrame, filename: str) -> None`** — line 1194; function; public/exported. No docstring.
- **`main() -> None`** — line 1210; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/holding_capacity.py`

- **`build_event_storage_by_event(zone_df: pd.DataFrame) -> pd.DataFrame`** — line 75; function; public/exported. Build one whole-strip storage row per irrigation event.
- **`build_zone_storage_summary(zone_df: pd.DataFrame) -> pd.DataFrame`** — line 344; function; public/exported. Summarize event storage by year, strip, and logger influence zone.
- **`build_flow_storage_correlation_summary(zone_df: pd.DataFrame) -> pd.DataFrame`** — line 456; function; public/exported. Summarize the relationship between average irrigation flow rate and estimated 0-18 inch zone storage.
- **`build_zone_ordering_frequency(zone_df: pd.DataFrame) -> pd.DataFrame`** — line 541; function; public/exported. Summarize the frequency of relative top/middle/bottom zone-storage ordering across complete events.
- **`build_zone_ordering_frequency.ordering(row: pd.Series) -> str`** — line 589; nested function; public/exported. No docstring.
- **`build_zone_anomaly_diagnostics(zone_df: pd.DataFrame) -> pd.DataFrame`** — line 638; function; public/exported. Identify selected historical zone-storage patterns that were previously flagged for closer review.
- **`build_event_storage_by_zone(event_results: pd.DataFrame) -> pd.DataFrame`** — line 755; function; public/exported. Estimate 0-18 inch irrigation-induced soil-water storage by logger zone.
- **`add_response_delta_fields(df: pd.DataFrame) -> pd.DataFrame`** — line 1412; function; public/exported. Add simple response (peak - baseline) fields.
- **`build_first_pass_water_balance_table(trustworthy_table: pd.DataFrame, zone_storage_table: pd.DataFrame, arrival_times: pd.DataFrame) -> pd.DataFrame`** — line 1439; function; public/exported. Build a first-pass whole-strip irrigation water balance.
- **`build_first_pass_water_balance_table.combine_qc_reasons(values: pd.Series) -> str`** — line 1541; nested function; public/exported. No docstring.
- **`build_biochar_performance_summary(water_balance: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]`** — line 1975; function; public/exported. Build compact biochar irrigation-performance summaries.
- **`build_biochar_performance_summary.numeric_values(frame: pd.DataFrame, column: str) -> pd.Series`** — line 2236; nested function; public/exported. No docstring.
- **`build_biochar_performance_summary.mean_value(frame: pd.DataFrame, column: str) -> float \| object`** — line 2253; nested function; public/exported. No docstring.
- **`build_biochar_performance_summary.median_value(frame: pd.DataFrame, column: str) -> float \| object`** — line 2269; nested function; public/exported. No docstring.
- **`build_biochar_performance_summary.pct_true(values: pd.Series) -> float \| object`** — line 2285; nested function; public/exported. No docstring.
- **`build_biochar_performance_summary.compact_round(frame: pd.DataFrame) -> pd.DataFrame`** — line 2300; nested function; public/exported. Apply reporting-specific rounding.
- **`build_biochar_performance_summary.numeric_values(frame: pd.DataFrame, column: str) -> pd.Series`** — line 3475; nested function; public/exported. No docstring.
- **`build_biochar_performance_summary.mean_value(frame: pd.DataFrame, column: str) -> float \| object`** — line 3492; nested function; public/exported. No docstring.
- **`build_biochar_performance_summary.median_value(frame: pd.DataFrame, column: str) -> float \| object`** — line 3508; nested function; public/exported. No docstring.
- **`build_biochar_performance_summary.pct_true(values: pd.Series) -> float \| object`** — line 3524; nested function; public/exported. No docstring.
- **`build_biochar_performance_summary.compact_round(frame: pd.DataFrame) -> pd.DataFrame`** — line 3539; nested function; public/exported. Apply reporting-specific rounding.
- **`summarize_holding_capacity_from_trustworthy_events(trustworthy_table: pd.DataFrame) -> pd.DataFrame`** — line 4463; function; public/exported. Estimate logger-location holding capacity from trustworthy irrigation events.
- **`summarize_holding_capacity_from_trustworthy_events.capacity_confidence(row: pd.Series) -> str`** — line 4605; nested function; public/exported. No docstring.
- **`build_trustworthy_holding_capacity_summary(trustworthy_table: pd.DataFrame, event_results: pd.DataFrame) -> pd.DataFrame`** — line 4651; function; public/exported. Summarize trustworthy bottom-logger irrigation responses by sensor depth.
- **`build_holding_capacity_year_stability_summary(annual_summary: pd.DataFrame) -> pd.DataFrame`** — line 4956; function; public/exported. Compare annual holding-capacity estimates before years are pooled.
- **`build_holding_capacity_annual_comparison(annual_summary: pd.DataFrame, stability_summary: pd.DataFrame) -> pd.DataFrame`** — line 5046; function; public/exported. Build a compact annual-versus-pooled holding-capacity comparison.
- **`build_matched_sensor_treatment_events(event_results: pd.DataFrame, trustworthy_table: pd.DataFrame) -> pd.DataFrame`** — line 5130; function; public/exported. Pair biochar and control sensor responses within irrigation events.
- **`summarize_matched_sensor_treatment_events(matched_events: pd.DataFrame) -> pd.DataFrame`** — line 5234; function; public/exported. Summarize paired biochar-minus-control responses and variability.
- **`add_scaled_storage_fields(results: pd.DataFrame) -> pd.DataFrame`** — line 5314; function; public/exported. Add explicit layer-scale storage fields to irrigation event results.

### `biochar_app/scripts/management/irrigation_analysis/irrigation_response_analysis.py`

- **`build_bottom_control_sensor_map() -> dict[str, str]`** — line 121; function; public/exported. No docstring.
- **`build_bottom_logger_profile_map() -> dict[str, list[str]]`** — line 129; function; public/exported. No docstring.
- **`build_bottom_profile_sensor_map(depth_index: int=3) -> dict[str, str]`** — line 137; function; public/exported. No docstring.
- **`build_all_bottom_sensor_cols() -> list[str]`** — line 148; function; public/exported. No docstring.
- **`parse_vwc_sensor_column(sensor_col: str) -> SensorMeta`** — line 155; function; public/exported. No docstring.
- **`_build_profile_swc_gal_cols(strip: str, logger_position: str) -> list[str]`** — line 175; function; internal. Return legacy reference-cylinder SWC columns for compatibility.
- **`_build_profile_cs650_water_gal_cols(strip: str, logger_position: str) -> list[str]`** — line 184; function; internal. Return local-water columns based on the documented CS650 volume.
- **`_is_missing(value: object) -> bool`** — line 198; function; internal. No docstring.
- **`_as_float_or_none(value: object) -> Optional[float]`** — line 201; function; internal. No docstring.
- **`_coerce_optional_timestamp(value: object) -> Optional[pd.Timestamp]`** — line 207; function; internal. No docstring.
- **`_validate_datetime_index(df: pd.DataFrame) -> None`** — line 220; function; internal. No docstring.
- **`_coerce_datetime_column(events: pd.DataFrame, column: str) -> pd.Series`** — line 228; function; internal. No docstring.
- **`_hours_from_timedelta(td: pd.Timedelta) -> float`** — line 233; function; internal. No docstring.
- **`_infer_step_minutes(index: pd.DatetimeIndex) -> float`** — line 236; function; internal. No docstring.
- **`_run_lengths(mask: pd.Series) -> pd.Series`** — line 242; function; internal. No docstring.
- **`_group_iter(df: pd.DataFrame, group_cols: Sequence[str]) -> Iterable[tuple[Any, pd.DataFrame]]`** — line 247; function; internal. No docstring.
- **`_safe_value_at_timestamp(df: pd.DataFrame, timestamp: Optional[pd.Timestamp], column: str) -> Optional[float]`** — line 258; function; internal. No docstring.
- **`build_variable_definitions_table() -> pd.DataFrame`** — line 272; function; public/exported. No docstring.
- **`compute_event_storage_metrics(df: pd.DataFrame, sensor_meta: SensorMeta, baseline_time: Optional[pd.Timestamp], plateau_time: Optional[pd.Timestamp], gallons_strip: Optional[float]) -> dict[str, object]`** — line 522; function; public/exported. Build local sensor-volume diagnostics for an event.
- **`compute_event_storage_metrics.values_at(columns: Sequence[str], timestamp: Optional[pd.Timestamp]) -> list[float]`** — line 565; nested function; public/exported. No docstring.
- **`find_event_baseline(series: pd.Series, irrigation_start: pd.Timestamp, baseline_lookback_hours: float=2.0) -> tuple[Optional[float], Optional[pd.Timestamp]]`** — line 650; function; public/exported. No docstring.
- **`find_event_peak(series: pd.Series, irrigation_start: pd.Timestamp, peak_search_hours_after_start: float=24.0, min_peak_increase: float=0.5, baseline_vwc: Optional[float]=None) -> dict[str, object]`** — line 664; function; public/exported. No docstring.
- **`find_post_peak_plateau(series: pd.Series, peak_time: pd.Timestamp, config: PlateauConfig) -> dict[str, object]`** — line 695; function; public/exported. No docstring.
- **`analyze_single_event_sensor(df: pd.DataFrame, sensor_col: str, irrigation_start: pd.Timestamp, irrigation_end: Optional[pd.Timestamp]=None, gallons_strip: Optional[float]=None, gallons_group: Optional[float]=None, strip: Optional[str]=None, year: Optional[int]=None, event_id: Optional[object]=None, search_config: Optional[EventSearchConfig]=None, plateau_config: Optional[PlateauConfig]=None) -> dict[str, object]`** — line 770; function; public/exported. No docstring.
- **`analyze_irrigation_events(df: pd.DataFrame, events: pd.DataFrame, sensor_cols: Sequence[str], start_col: str='start', end_col: str='end', gallons_strip_col: str='gallons_strip', gallons_group_col: Optional[str]='gallons_group', strip: Optional[str]=None, year: Optional[int]=None, event_id_col: Optional[str]=None, search_config: Optional[EventSearchConfig]=None, plateau_config: Optional[PlateauConfig]=None, layer_thickness_inches: float=6.0) -> pd.DataFrame`** — line 912; function; public/exported. Analyze irrigation events for selected VWC sensors.
- **`analyze_irrigation_events.count_numeric_values(s: pd.Series) -> int`** — line 1081; nested function; public/exported. No docstring.
- **`analyze_bottom_logger_controls(df_15min: pd.DataFrame, strips: Sequence[str], year: int, strip_to_bottom_sensor: Optional[dict[str, str]]=None, search_config: Optional[EventSearchConfig]=None, plateau_config: Optional[PlateauConfig]=None) -> pd.DataFrame`** — line 1174; function; public/exported. No docstring.
- **`add_derived_event_fields(event_results: pd.DataFrame) -> pd.DataFrame`** — line 1255; function; public/exported. No docstring.
- **`build_event_debug_table(event_results: pd.DataFrame, decimals: int=2) -> pd.DataFrame`** — line 1301; function; public/exported. No docstring.
- **`estimate_statistical_target(event_results: pd.DataFrame, value_col: str='plateau_vwc', group_cols: Optional[Sequence[str]]=None, target_config: Optional[TargetConfig]=None) -> pd.DataFrame`** — line 1350; function; public/exported. No docstring.
- **`recommend_runtime_from_history(event_results: pd.DataFrame, target_time_col: str='time_to_plateau_hours', group_cols: Optional[Sequence[str]]=None, min_events: int=3, summary_stat: str='median') -> pd.DataFrame`** — line 1401; function; public/exported. No docstring.
- **`summarize_targets_and_runtimes(event_results: pd.DataFrame, group_cols: Sequence[str]=('strip', 'sensor_col'), min_events: int=3, k_std: float=0.5, runtime_summary_stat: str='median') -> tuple[pd.DataFrame, pd.DataFrame]`** — line 1452; function; public/exported. No docstring.
- **`build_depth_target_runtime_summary(event_results: pd.DataFrame, min_events: int=3, k_std: float=0.5) -> pd.DataFrame`** — line 1476; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/plot_zone_capacity_field_layout.py`

- **`build_plot_data() -> pd.DataFrame`** — line 50; function; public/exported. No docstring.
- **`render() -> Path`** — line 66; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/plotting.py`

- **`_depth_color_for_sensor(sensor_col: str) -> str`** — line 60; function; internal. No docstring.
- **`_is_missing(value: object) -> bool`** — line 67; function; internal. No docstring.
- **`_as_float_or_none(value: object) -> float \| None`** — line 70; function; internal. No docstring.
- **`_safe_filename(text: str) -> str`** — line 76; function; internal. No docstring.
- **`_fmt1(value: object) -> str`** — line 81; function; internal. No docstring.
- **`_fmt_event_id(value: object) -> str`** — line 87; function; internal. No docstring.
- **`coerce_optional_timestamp(value: object) -> Optional[pd.Timestamp]`** — line 105; function; public/exported. No docstring.
- **`_datetime_index_to_mpl_nums(index: pd.Index) -> np.ndarray`** — line 118; function; internal. No docstring.
- **`_timestamp_to_mpl_num(ts: pd.Timestamp) -> float`** — line 123; function; internal. No docstring.
- **`_get_strip_volume_and_flow(first_row: pd.Series) -> tuple[object, object, object]`** — line 126; function; internal. No docstring.
- **`_get_plot_window_series(df: pd.DataFrame, sensor_col: str, irrigation_start: pd.Timestamp, hours_before: float, hours_after: float) -> pd.Series`** — line 145; function; internal. No docstring.
- **`_prepare_plot_window_df(df: pd.DataFrame, start: pd.Timestamp \| str, end: pd.Timestamp \| str) -> pd.DataFrame`** — line 158; function; internal. No docstring.
- **`_collect_multidepth_cols(strip: str, logger_position: str='B', depths: Sequence[int]=(1, 2, 3)) -> list[tuple[str, str]]`** — line 166; function; internal. No docstring.
- **`_collect_multilocation_cols(strip: str, depth: int=1, logger_positions: Sequence[str]=('T', 'M', 'B')) -> list[tuple[str, str]]`** — line 182; function; internal. No docstring.
- **`_event_id_mask(series: pd.Series, event_id: object) -> pd.Series`** — line 198; function; internal. No docstring.
- **`_event_label_for_filename(event_id: object, irrigation_start: pd.Timestamp, strip: str) -> str`** — line 203; function; internal. No docstring.
- **`compute_event_plot_ylim(df: pd.DataFrame, event_results: pd.DataFrame, hours_before: float=6.0, hours_after: float=36.0, strip_filter: Optional[Sequence[str]]=None, sensor_filter: Optional[Sequence[str]]=None, pad_fraction: float=0.05) -> tuple[float, float] \| None`** — line 212; function; public/exported. No docstring.
- **`plot_irrigation_event_inspection(df: pd.DataFrame, event_row: pd.Series, output_path: Optional[str \| Path]=None, hours_before: float=6.0, hours_after: float=36.0, show: bool=False, y_limits: Optional[tuple[float, float]]=None, precip_col: Optional[str]='precip_in') -> None`** — line 270; function; public/exported. No docstring.
- **`save_irrigation_event_inspection_plots(df: pd.DataFrame, event_results: pd.DataFrame, output_dir: str \| Path, hours_before: float=6.0, hours_after: float=36.0, strip_filter: Optional[Sequence[str]]=None, sensor_filter: Optional[Sequence[str]]=None, max_plots: Optional[int]=None, skip_no_peak: bool=False, use_common_y_axis: bool=True, precip_col: Optional[str]='precip_in') -> pd.DataFrame`** — line 462; function; public/exported. No docstring.
- **`plot_event_multidepth(df: pd.DataFrame, cols: Sequence[tuple[str, str]], start: pd.Timestamp \| str, end: pd.Timestamp \| str, event_id: Optional[object]=None, strip: Optional[str]=None, logger_position: Optional[str]=None, year: Optional[int]=None, irrigation_start: Optional[pd.Timestamp \| str]=None, irrigation_end: Optional[pd.Timestamp \| str]=None, peaks: Optional[Mapping[str, pd.Timestamp \| str]]=None, baselines: Optional[Mapping[str, pd.Timestamp \| str]]=None, plateaus: Optional[Mapping[str, pd.Timestamp \| str]]=None, arrivals: Optional[Mapping[str, pd.Timestamp \| str]]=None, alt_arrivals: Optional[Mapping[str, pd.Timestamp \| str]]=None, output_path: Optional[str \| Path]=None, show: bool=False, precip_col: Optional[str]='precip_in', y_limits: Optional[tuple[float, float]]=None, title_prefix: str='Event Multi-depth VWC', response_threshold: float=ARRIVAL_RESPONSE_THRESHOLD_VWC, workbook_start_flow_gpm: Optional[float]=None, workbook_end_flow_gpm: Optional[float]=None, calculated_avg_flow_gpm_group: Optional[float]=None, flow_rate_comparison_status: Optional[str]=None, line_colors: Optional[Mapping[str, str]]=None, arrival_labels: Optional[Mapping[str, str]]=None, extra_footer_lines: Optional[Sequence[str]]=None) -> None`** — line 545; function; public/exported. No docstring.
- **`plot_event_multidepth.flow_text(value: Optional[float]) -> str`** — line 871; nested function; public/exported. No docstring.
- **`plot_event_multidepth_from_results(df: pd.DataFrame, event_results: pd.DataFrame, strip: str, event_id: object, logger_position: str='B', depths: Sequence[int]=(1, 2, 3), hours_before: float=12.0, hours_after: float=30.0, output_path: Optional[str \| Path]=None, show: bool=False, precip_col: Optional[str]='precip_in', y_limits: Optional[tuple[float, float]]=None) -> None`** — line 942; function; public/exported. No docstring.
- **`save_irrigation_event_multidepth_plots(df: pd.DataFrame, event_results: pd.DataFrame, output_dir: str \| Path, strip_filter: Optional[Sequence[str]]=None, event_ids: Optional[Sequence[object]]=None, logger_position: str='B', depths: Sequence[int]=(1, 2, 3), hours_before: float=12.0, hours_after: float=30.0, max_plots: Optional[int]=None, precip_col: Optional[str]='precip_in', use_common_y_axis: bool=True) -> pd.DataFrame`** — line 1081; function; public/exported. No docstring.
- **`plot_event_multilocation_from_results(df: pd.DataFrame, event_results: pd.DataFrame, strip: str, event_id: object, depth: int=1, logger_positions: Sequence[str]=('T', 'M', 'B'), hours_before: float=12.0, hours_after: float=30.0, output_path: Optional[str \| Path]=None, show: bool=False, precip_col: Optional[str]='precip_in', y_limits: Optional[tuple[float, float]]=None) -> None`** — line 1298; function; public/exported. Plot one sensor depth across top, middle, and bottom logger positions.
- **`save_irrigation_event_multilocation_plots(df: pd.DataFrame, event_results: pd.DataFrame, output_dir: str \| Path, strip_filter: Optional[Sequence[str]]=None, event_ids: Optional[Sequence[object]]=None, depth: int=1, logger_positions: Sequence[str]=('T', 'M', 'B'), hours_before: float=12.0, hours_after: float=30.0, max_plots: Optional[int]=None, precip_col: Optional[str]='precip_in', use_common_y_axis: bool=True) -> pd.DataFrame`** — line 1458; function; public/exported. Write one constant-depth, multi-location plot per strip event.
- **`save_failed_event_pair_qc_plots(df: pd.DataFrame, trustworthy_table: pd.DataFrame, output_dir: str \| Path, hours_before: float=6.0, hours_after: float=24.0) -> pd.DataFrame`** — line 1562; function; public/exported. Write paired-strip T/M/B comparison figures for failed QC events.
- **`plot_mean_storage_depth_by_zone_by_year(zone_df: pd.DataFrame, HOLDING_CAPACITY_DIR: Path) -> None`** — line 1652; function; public/exported. No docstring.
- **`plot_mean_storage_by_zone(zone_df: pd.DataFrame, HOLDING_CAPACITY_DIR: Path) -> None`** — line 1695; function; public/exported. No docstring.
- **`plot_mean_storage_by_zone_by_year(zone_df: pd.DataFrame, HOLDING_CAPACITY_DIR: Path) -> None`** — line 1757; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/precipitation_retention.py`

- **`_with_datetime_index(frame: pd.DataFrame) -> pd.DataFrame`** — line 79; function; internal. No docstring.
- **`identify_precipitation_events(weather: pd.DataFrame, *, config: PrecipitationRetentionConfig=PrecipitationRetentionConfig()) -> pd.DataFrame`** — line 90; function; public/exported. Group wet days, allowing configured dry days inside one event.
- **`flag_irrigation_overlap(events: pd.DataFrame, irrigation: pd.DataFrame, *, config: PrecipitationRetentionConfig=PrecipitationRetentionConfig()) -> pd.DataFrame`** — line 133; function; public/exported. Flag events whose baseline-to-72-hour window includes irrigation.
- **`_window_stats(series: pd.Series, start: pd.Timestamp, end: pd.Timestamp) -> tuple[float, float]`** — line 155; function; internal. No docstring.
- **`analyze_precipitation_sensor_responses(logger: pd.DataFrame, events: pd.DataFrame, *, config: PrecipitationRetentionConfig=PrecipitationRetentionConfig()) -> pd.DataFrame`** — line 164; function; public/exported. Calculate VWC response, local temperature and QC for every sensor/event.
- **`build_profile_retention(sensor_results: pd.DataFrame) -> pd.DataFrame`** — line 290; function; public/exported. Combine complete eligible 6/12/18-inch profiles into water inches.
- **`build_paired_treatment_summary(sensor_results: pd.DataFrame) -> pd.DataFrame`** — line 312; function; public/exported. Create matched biochar-minus-control sensor comparisons by event.
- **`summarize_empirical_maxima(sensor_results: pd.DataFrame) -> pd.DataFrame`** — line 333; function; public/exported. Summarize repeated upper retained VWC observations by physical sensor.
- **`_add_adoption_fields(summary: pd.DataFrame) -> pd.DataFrame`** — line 367; function; internal. Add common support and maximum-versus-P90 review fields.
- **`_add_adoption_fields.classify(row: pd.Series) -> str`** — line 376; nested function; public/exported. No docstring.
- **`build_irrigation_capacity_observations(event_results: pd.DataFrame, trustworthy_events: pd.DataFrame) -> pd.DataFrame`** — line 393; function; public/exported. Return trustworthy, physically plausible irrigation plateau observations.
- **`build_combined_empirical_capacity(precipitation_sensor_results: pd.DataFrame, irrigation_observations: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]`** — line 431; function; public/exported. Combine eligible precipitation and irrigation capacity evidence by sensor.
- **`build_combined_empirical_capacity.summarize(group: pd.DataFrame) -> pd.Series`** — line 460; nested function; public/exported. No docstring.
- **`build_zone_upper_retained_water(combined_capacity: pd.DataFrame) -> pd.DataFrame`** — line 533; function; public/exported. Convert three-depth P90 VWC profiles to water volume by logger zone.
- **`build_irrigation_available_storage_comparison(irrigation_events: pd.DataFrame, irrigation_qc: pd.DataFrame, combined_capacity: pd.DataFrame) -> pd.DataFrame`** — line 680; function; public/exported. Compare applied irrigation with pre-event available profile storage.
- **`build_irrigation_operational_diagnostics(available_storage: pd.DataFrame, arrival_times: pd.DataFrame, irrigation_metadata: pd.DataFrame) -> pd.DataFrame`** — line 841; function; public/exported. Add flow, duration, arrival, and candidate alert times to capacity rows.
- **`build_matched_complete_profiles(capacity_observations: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]`** — line 1001; function; public/exported. Build complete three-depth profiles and matched treatment differences.
- **`bootstrap_matched_profile_differences(matched_profiles: pd.DataFrame, *, iterations: int=10000, random_seed: int=20260830, minimum_directional_events: int=4) -> pd.DataFrame`** — line 1058; function; public/exported. Bootstrap paired event-level profile differences with replacement.
- **`bootstrap_unmatched_profile_differences(complete_profiles: pd.DataFrame, *, iterations: int=10000, random_seed: int=20260830, minimum_directional_events: int=4) -> pd.DataFrame`** — line 1125; function; public/exported. Independently bootstrap all complete biochar and control profiles.
- **`compare_matched_and_unmatched_bootstraps(matched_summary: pd.DataFrame, unmatched_summary: pd.DataFrame) -> pd.DataFrame`** — line 1216; function; public/exported. Place pooled matched and unmatched profile results side by side.
- **`build_profile_best_results(bootstrap_comparison: pd.DataFrame) -> pd.DataFrame`** — line 1250; function; public/exported. Create a concise result table with statistical and causal confidence.
- **`save_empirical_maxima_map(maxima: pd.DataFrame, output_path: Path, *, title: str='Empirical upper retained VWC from warm precipitation events', event_label: str='eligible warm events', include_profile: bool=False) -> None`** — line 1349; function; public/exported. Plot depth P90s and, optionally, equivalent three-depth profile water.
- **`save_event_pair_plots(logger: pd.DataFrame, events: pd.DataFrame, sensor_results: pd.DataFrame, output_dir: Path) -> pd.DataFrame`** — line 1484; function; public/exported. Write 3-position by 2-strip review plots for each event and pair.

### `biochar_app/scripts/management/irrigation_analysis/reporting.py`

- **`validate_reporting_inputs() -> None`** — line 37; function; public/exported. Verify that the selected analysis variant has reporting inputs.
- **`_fmt_minutes(value: object) -> str`** — line 60; function; internal. No docstring.
- **`_fmt_datetime(value: object) -> str`** — line 65; function; internal. No docstring.
- **`_fmt_bool_flag(value: object) -> bool`** — line 75; function; internal. No docstring.
- **`add_arrival_definitions_section(doc: Document) -> None`** — line 84; function; public/exported. No docstring.
- **`build_arrival_diagnostics_report(year: int, include_expected: bool=False, output_path: Optional[str \| Path]=None) -> Path`** — line 126; function; public/exported. No docstring.
- **`build_holding_capacity_report() -> None`** — line 335; function; public/exported. No docstring.
- **`build_trustworthy_events_report() -> None`** — line 338; function; public/exported. No docstring.
- **`main() -> None`** — line 341; function; public/exported. No docstring.

### `biochar_app/scripts/management/irrigation_analysis/utils.py`

- **`force_float(df: pd.DataFrame) -> pd.DataFrame`** — line 18; function; public/exported. No docstring.
- **`move_id_columns_left(df: pd.DataFrame) -> pd.DataFrame`** — line 24; function; public/exported. No docstring.
- **`round_for_reporting(df: pd.DataFrame) -> pd.DataFrame`** — line 39; function; public/exported. No docstring.
- **`build_bottom_logger_profile_map() -> dict[str, list[str]]`** — line 105; function; public/exported. No docstring.
- **`prepare_15min_logger_data(year: int, VERBOSE=None) -> pd.DataFrame`** — line 111; function; public/exported. No docstring.
- **`add_derived_event_fields(event_results: pd.DataFrame) -> pd.DataFrame`** — line 140; function; public/exported. No docstring.
- **`attach_event_metadata(results: pd.DataFrame, events: pd.DataFrame) -> pd.DataFrame`** — line 183; function; public/exported. No docstring.
- **`add_flow_rate_comparison_fields(df: pd.DataFrame) -> pd.DataFrame`** — line 246; function; public/exported. Compare workbook boundary GPM readings with calculated event-average GPM.
- **`add_flow_rate_comparison_fields.numeric(column: str) -> pd.Series`** — line 258; nested function; public/exported. No docstring.
- **`load_irrigation_photo_review(year: int) -> pd.DataFrame`** — line 312; function; public/exported. No docstring.

### `biochar_app/scripts/management/management_db.py`

- **`utc_now_iso() -> str`** — line 11; function; public/exported. Return current UTC time in ISO format.
- **`get_connection() -> sqlite3.Connection`** — line 15; function; public/exported. Get SQLite connection, creating the parent directory if needed.
- **`initialize_management_db() -> None`** — line 22; function; public/exported. Create management tables if they do not exist.
- **`insert_irrigation_event(row: dict[str, Any]) -> None`** — line 62; function; public/exported. Insert a new irrigation event.
- **`update_irrigation_event(event_id: str, updates: dict[str, Any]) -> None`** — line 82; function; public/exported. Update an existing irrigation event.
- **`get_irrigation_event(event_id: str) -> dict[str, Any] \| None`** — line 101; function; public/exported. Fetch a single irrigation event.
- **`list_irrigation_events(limit: int=100) -> list[dict[str, Any]]`** — line 111; function; public/exported. List recent irrigation events.
- **`delete_irrigation_event(event_id: str) -> None`** — line 126; function; public/exported. Delete an irrigation event.

### `biochar_app/scripts/management/management_routes.py`

- **`_year_from_timestamp(ts: str) -> int`** — line 40; function; internal. No docstring.
- **`_date_from_timestamp(ts: str) -> str`** — line 43; function; internal. No docstring.
- **`_normalize_strip_group(value: str) -> str`** — line 46; function; internal. No docstring.
- **`_location_for_group(strip_group: str, fallback: str) -> str`** — line 56; function; internal. No docstring.
- **`_compute_total_meter_gallons(start_totalizer_gal_x100: Optional[float], end_totalizer_gal_x100: Optional[float]) -> Optional[float]`** — line 63; function; internal. No docstring.
- **`_compute_gallons_group(total_meter_gallons: Optional[float], flow_allocation_fraction: float \| int \| str \| None) -> Optional[float]`** — line 82; function; internal. No docstring.
- **`_compute_avg_flow_gpm_group(start_flow_gpm: Optional[float], end_flow_gpm: Optional[float], flow_allocation_fraction: float \| int \| str \| None) -> Optional[float]`** — line 99; function; internal. No docstring.
- **`startup_management_db() -> None`** — line 121; async function; public/exported. No docstring.
- **`start_irrigation_event(req: StartIrrigationRequest)`** — line 125; async function; public/exported. No docstring.
- **`finish_irrigation_event(event_id: str, req: FinishIrrigationRequest)`** — line 155; async function; public/exported. No docstring.
- **`api_list_irrigation_events(limit: int=100)`** — line 207; async function; public/exported. No docstring.
- **`api_get_irrigation_event(event_id: str)`** — line 211; async function; public/exported. No docstring.
- **`_photo_path(event_id: str, photo_type: str, original_filename: str) -> Path`** — line 224; function; internal. No docstring.
- **`upload_irrigation_photo(event_id: str, photo_type: str, file: UploadFile=File(...))`** — line 240; async function; public/exported. No docstring.

### `biochar_app/scripts/management/refresh_irrigation.py`

- **`refresh_irrigation_products() -> dict`** — line 13; function; public/exported. Validate the incoming workbook and proposed irrigation before installing.

### `biochar_app/scripts/management/update_master_workbook_snapshot.py`

- **`download_snapshot(*, destination: Path, audit_path: Path, validate_only: bool=False) -> dict[str, Any]`** — line 69; function; public/exported. Retrieve the shared workbook anonymously, then validate/install atomically.
- **`require_onedrive_desktop_app() -> None`** — line 108; function; public/exported. Stop when the macOS OneDrive synchronization application is not running.
- **`sha256_file(path: Path) -> str`** — line 146; function; public/exported. Return the SHA-256 digest of a file.
- **`normalize_sheet_name(name: str) -> str`** — line 157; function; public/exported. Normalize harmless worksheet-name whitespace for validation.
- **`validate_workbook(path: Path, required_sheets: tuple[str, ...]) -> dict[str, Any]`** — line 167; function; public/exported. Validate that ``path`` is an XLSX workbook with required worksheets.
- **`write_audit(audit_path: Path, audit: dict[str, Any]) -> None`** — line 251; function; public/exported. Write the audit JSON atomically.
- **`update_snapshot(*, source: Path, destination: Path, required_sheets: tuple[str, ...], audit_path: Path, validate_only: bool) -> dict[str, Any]`** — line 282; function; public/exported. Copy, validate, and optionally install the master-workbook snapshot.
- **`parse_args() -> argparse.Namespace`** — line 392; function; public/exported. Parse command-line arguments.
- **`main() -> None`** — line 446; function; public/exported. Run the master-workbook snapshot update.

### `biochar_app/scripts/plot_builder.py`

- **`round_axis_limit(value: float, step: float) -> float`** — line 93; function; public/exported. Round a positive axis limit up to the next multiple of `step`.
- **`bad_request(msg: str) -> None`** — line 101; function; public/exported. No docstring.
- **`coerce_unit_system(unit_system: str) -> UnitSystem`** — line 104; function; public/exported. No docstring.
- **`_depth_color(depth_key: str) -> Optional[str]`** — line 112; function; internal. No docstring.
- **`_plot_margin(preset: str) -> dict[str, int]`** — line 115; function; internal. No docstring.
- **`_ensure_timestamp_datetime(df_in: pd.DataFrame) -> pd.DataFrame`** — line 123; function; internal. No docstring.
- **`_x_time_strings(df: pd.DataFrame) -> list[str]`** — line 129; function; internal. No docstring.
- **`_time_series_trace(*, point_count: int, **kwargs: Any) -> go.BaseTraceType`** — line 136; function; internal. No docstring.
- **`prepare_plot_for_json(fig: go.Figure) -> dict[str, Any]`** — line 140; function; public/exported. No docstring.
- **`_compact_unit_phrase(label: str) -> str`** — line 144; function; internal. No docstring.
- **`_depth_display_label(depth_key: str \| int, usys: UnitSystem, *, compact: bool=False) -> str`** — line 156; function; internal. No docstring.
- **`_logger_display_label(logger_location: str) -> str`** — line 164; function; internal. No docstring.
- **`_normalize_trace_grouping(trace_option: str) -> str`** — line 167; function; internal. No docstring.
- **`build_raw_plot_title(*, granularity: str, human_var: str, strip: str, year: int, trace_option: str, logger_location: str, depth: str \| int, unit_system: str, is_gseason: bool=False) -> str`** — line 171; function; public/exported. No docstring.
- **`build_ratio_plot_title(*, granularity: str, variable: str, logger_location: str, depth: str \| int, unit_system: str, year: int, is_gseason: bool=False, no_data: bool=False) -> str`** — line 198; function; public/exported. No docstring.
- **`add_precipitation_bars(fig: go.Figure, df: pd.DataFrame, unit_system: str, granularity: str, precipitation_axis_max_in: float=DAILY_PRECIPITATION_MAX_IN) -> None`** — line 228; function; public/exported. No docstring.
- **`add_irrigation_shapes(fig: go.Figure, strip: str, year: int, unit_system: str, sum_only: bool=False, periods: Optional[Sequence[Any]]=None, category_labels: Optional[list[str]]=None, color: Optional[str]=None, legend_name: str='Irrigation', show_volume_labels: bool=True, granularity: Optional[str]=None) -> None`** — line 357; function; public/exported. No docstring.
- **`add_fertilization_shapes(fig: go.Figure, year: int, start: Optional[str]=None, end: Optional[str]=None, legend_name: str='Fertilization') -> None`** — line 493; function; public/exported. Add field-level fertilization dates without inferring strip applications.
- **`configure_primary_yaxis(fig: go.Figure, df: pd.DataFrame, y_cols: list[str], variable: str, unit_system: str, kind: str) -> None`** — line 559; function; public/exported. No docstring.
- **`make_raw_figure(*, df: pd.DataFrame, variable: str, strip: str, logger_location: str, depth: str, unit_system: str, year: int, granularity: str, start: str, end: str, trace_option: str) -> dict[str, Any]`** — line 602; function; public/exported. No docstring.
- **`make_raw_figure.swc_from_vwc(series: pd.Series, depth_key: str) -> pd.Series`** — line 635; nested function; public/exported. No docstring.
- **`make_ratio_figure(df: pd.DataFrame, variable: str, strip: str, logger_location: str, unit_system: str, granularity: str, year: int, start: str, end: str, depth: str) -> dict[str, Any]`** — line 796; function; public/exported. No docstring.
- **`make_temperature_delta_figure(df: pd.DataFrame, depth: int, logger_location: str, unit_system: str, granularity: str, year: int, start: str, end: str) -> dict[str, Any]`** — line 961; function; public/exported. No docstring.
- **`_season_plot_labels(periods, frame)`** — line 1078; function; internal. No docstring.
- **`_add_season_coverage_note(fig, periods, frame)`** — line 1096; function; internal. No docstring.
- **`make_raw_gseason_figure(*, df: pd.DataFrame, periods: list[Any], variable: str, strip: str, logger_location: str, depth: int, unit_system: str, year: int, trace_option: str) -> dict[str, Any]`** — line 1131; function; public/exported. No docstring.
- **`make_ratio_gseason_figure(*, df: pd.DataFrame, periods: list[Any], variable: str, strip: str, logger_location: str, depth: int, unit_system: str, year: int) -> dict[str, Any]`** — line 1349; function; public/exported. No docstring.

### `biochar_app/scripts/plot_components.py`

- **`bad_request(msg: str) -> None`** — line 66; function; public/exported. No docstring.
- **`sanitize_json(obj: Any) -> Any`** — line 69; function; public/exported. No docstring.
- **`compute_global_min_max(df: pd.DataFrame, cols: list[str]) -> tuple[float, float]`** — line 101; function; public/exported. No docstring.
- **`common_xaxis_config(_granularity: str, start: str, end: str) -> dict[str, Any]`** — line 122; function; public/exported. No docstring.
- **`common_yaxis_config(kind: str, variable: str, unit_system: UnitSystem, global_min: Optional[float], global_max: Optional[float], padding_fraction: float=0.05) -> dict[str, Any]`** — line 203; function; public/exported. No docstring.
- **`common_yaxis2_config(unit_system: UnitSystem='us') -> dict[str, Any]`** — line 270; function; public/exported. No docstring.
- **`common_legend_config(title: str, *, secondary_y: bool=False) -> dict`** — line 293; function; public/exported. No docstring.
- **`get_unit_aware_label(variable: str, unit_system: UnitSystem) -> str`** — line 321; function; public/exported. No docstring.
- **`convert_units(df: pd.DataFrame, unit_system: UnitSystem) -> pd.DataFrame`** — line 336; function; public/exported. No docstring.
- **`parse_sensor_column(col: str, unit_system: UnitSystem) -> dict[str, str]`** — line 354; function; public/exported. No docstring.
- **`_get_irrigation_workbook() -> Optional[pd.ExcelFile]`** — line 384; function; internal. Legacy workbook helper retained for diagnostics only.
- **`_clean_irrigation_column(name: str) -> str`** — line 411; function; internal. No docstring.
- **`_find_irrigation_sheet_name(xls: pd.ExcelFile, year: int) -> Optional[str]`** — line 424; function; internal. No docstring.
- **`_load_irrigation_sheet(year: int) -> pd.DataFrame`** — line 432; function; internal. Legacy workbook loader retained for diagnostics only.
- **`_safe_datestr(val: Any) -> str`** — line 485; function; internal. No docstring.
- **`_reconcile_irrigation_volume_with_acre_ft(df: pd.DataFrame, year: int, group: str, volume_col: str='gallons_group', acreft_col: str='acre_ft', rel_tol: float=0.15) -> None`** — line 501; function; internal. Diagnostic helper for checking a group-level gallons column against acre-ft.
- **`load_irrigation_events(strip: str, year: int) -> pd.DataFrame`** — line 587; function; public/exported. Return strip-level irrigation events for one strip and year.
- **`load_fertilization_events(year: int) -> pd.DataFrame`** — line 730; function; public/exported. Return dated field-level fertilization events for one year.

### `biochar_app/scripts/prebuilt_logger_download.py`

- **`_file_identity(info: os.stat_result) -> tuple[int, ...]`** — line 19; function; internal. No docstring.
- **`_digest_at(path: Path, identity: tuple[int, ...]) -> str`** — line 24; function; internal. No docstring.
- **`file_digest(path: Path) -> str`** — line 34; function; public/exported. No docstring.
- **`logger_inputs(year: int) -> dict[str, str \| None]`** — line 38; function; public/exported. No docstring.
- **`archive_name(year: int) -> str`** — line 51; function; public/exported. No docstring.
- **`stored_archive_name(year: int, unit_system: str) -> str`** — line 55; function; public/exported. No docstring.
- **`manifest_path(archive: Path) -> Path`** — line 61; function; public/exported. No docstring.
- **`open_current_archive(year: int, unit_system: str) -> tuple[BinaryIO, int] \| None`** — line 65; function; public/exported. No docstring.

### `biochar_app/scripts/readme_builders.py`

- **`build_plot_download_readme(*, download_type: str, year: int, variable: str, strip: str, granularity: str, unit_system: str, logger_location: str, trace_option: str, depth: str) -> str`** — line 43; function; public/exported. No docstring.
- **`load_readme_fragment(name: str) -> str`** — line 157; function; public/exported. No docstring.
- **`format_resolution_label(resolution: str) -> str`** — line 163; function; public/exported. No docstring.
- **`build_nir_reference_note() -> str`** — line 169; function; public/exported. No docstring.
- **`_join_readme_lines(lines: list[str]) -> str`** — line 183; function; internal. No docstring.
- **`_normalize_unit_system(unit_system: str='us') -> str`** — line 186; function; internal. No docstring.
- **`_unit_system_label(unit_system: str='us') -> str`** — line 192; function; internal. No docstring.
- **`build_download_header(*, title: str, year: int, variable: str, strip: str, granularity: str, unit_system: str, extra_lines: list[str] \| None=None) -> str`** — line 199; function; public/exported. No docstring.
- **`_detect_year_span(df: pd.DataFrame) -> str`** — line 226; function; internal. No docstring.
- **`_dataset_summary(df: pd.DataFrame) -> str`** — line 256; function; internal. No docstring.
- **`build_project_reference_note() -> str`** — line 262; function; public/exported. No docstring.
- **`build_depth_codes_section(unit_system: str='us') -> str`** — line 275; function; public/exported. No docstring.
- **`build_logger_location_codes_section() -> str`** — line 283; function; public/exported. No docstring.
- **`build_logger_variable_codes_section() -> str`** — line 289; function; public/exported. No docstring.
- **`build_strip_codes_section() -> str`** — line 295; function; public/exported. No docstring.
- **`build_weather_variable_codes_section() -> str`** — line 305; function; public/exported. No docstring.
- **`build_logger_units_section(unit_system: str='us') -> str`** — line 317; function; public/exported. No docstring.
- **`build_weather_units_section(unit_system: str='us') -> str`** — line 349; function; public/exported. No docstring.
- **`build_management_units_section(dataset: str, unit_system: str='us') -> str`** — line 369; function; public/exported. No docstring.
- **`build_units_text(dataset: str, unit_system: str='us') -> str`** — line 397; function; public/exported. No docstring.
- **`build_logger_column_naming_section(unit_system: str='us') -> str`** — line 411; function; public/exported. No docstring.
- **`_example_columns(cols: list[str], max_columns: int=4) -> str`** — line 450; function; internal. No docstring.
- **`_variable_line(label: str, cols: list[str], units: str='') -> list[str]`** — line 463; function; internal. No docstring.
- **`_glossary_definition_for_key(key: str) -> str`** — line 473; function; internal. No docstring.
- **`_variable_line_from_glossary(label: str, cols: list[str], glossary_key: str, units: str='') -> list[str]`** — line 480; function; internal. No docstring.
- **`build_logger_variable_section(df: pd.DataFrame, unit_system: str='us') -> str`** — line 502; function; public/exported. No docstring.
- **`build_timeseries_yearly_readme(*, dataset: str, year: int, resolution: str, notes: str='', df: Optional[pd.DataFrame]=None, units_text: str='', unit_system: str='us', season_periods_text: str='') -> str`** — line 628; function; public/exported. No docstring.
- **`build_management_readme(*, dataset: str, dataset_label: str, df: pd.DataFrame, unit_system: str='us') -> str`** — line 732; function; public/exported. No docstring.
- **`build_soilchem_readme(dataset_label: str, df: pd.DataFrame) -> str`** — line 796; function; public/exported. No docstring.
- **`build_soilbio_readme(dataset_label: str, df: pd.DataFrame) -> str`** — line 832; function; public/exported. No docstring.
- **`build_hay_readme(dataset_label: str, df: pd.DataFrame) -> str`** — line 870; function; public/exported. No docstring.
- **`build_hay_variable_section(df: pd.DataFrame) -> str`** — line 905; function; public/exported. No docstring.
- **`build_hay_variable_section.present(names: list[str]) -> list[str]`** — line 908; nested function; public/exported. No docstring.
- **`build_soilchem_variable_section(df: pd.DataFrame) -> str`** — line 1014; function; public/exported. No docstring.
- **`build_soilchem_variable_section.present(names: list[str]) -> list[str]`** — line 1017; nested function; public/exported. No docstring.
- **`build_soilbio_variable_section(df: pd.DataFrame) -> str`** — line 1207; function; public/exported. No docstring.
- **`build_soilbio_variable_section.present(names: list[str]) -> list[str]`** — line 1210; nested function; public/exported. No docstring.
- **`build_experiment_lookup_section(unit_system: str='us') -> str`** — line 1341; function; public/exported. No docstring.
- **`build_generic_file_readme(dataset_label: str, df: pd.DataFrame) -> str`** — line 1354; function; public/exported. No docstring.
- **`build_file_dataset_readme(dataset_key: str, dataset_label: str, df: pd.DataFrame) -> str`** — line 1386; function; public/exported. No docstring.
- **`build_variable_section(df: pd.DataFrame, *, max_terms: int=40, max_columns_per_term: int=4) -> str`** — line 1402; function; public/exported. No docstring.
- **`_display_glossary_term(entry: dict[str, Any]) -> str`** — line 1484; function; internal. No docstring.
- **`_normalize_match_text(value: str) -> str`** — line 1492; function; internal. No docstring.
- **`load_glossary_entries() -> list[dict[str, Any]]`** — line 1497; function; public/exported. No docstring.
- **`_entry_matches_column(entry: dict[str, Any], column_name: str) -> bool`** — line 1523; function; internal. No docstring.

### `biochar_app/scripts/research/analyze_ec25_temperature_sensitivity.py`

- **`Sensor.ec_column(self) -> str`** — line 79; method; public/exported. No docstring.
- **`Sensor.temperature_column(self) -> str`** — line 83; method; public/exported. No docstring.
- **`Sensor.suffix(self) -> str`** — line 87; method; public/exported. No docstring.
- **`sensors() -> Iterable[Sensor]`** — line 91; function; public/exported. No docstring.
- **`fahrenheit_to_celsius(values: pd.Series) -> pd.Series`** — line 98; function; public/exported. No docstring.
- **`season_for_month(month: pd.Series) -> pd.Series`** — line 102; function; public/exported. Use the repository's Apr-Oct growing / Nov-Mar winter convention.
- **`correction_denominator(temperature_c: pd.Series) -> pd.Series`** — line 111; function; public/exported. No docstring.
- **`formula_valid_mask(ec: pd.Series, temperature_c: pd.Series, denominator: pd.Series) -> pd.Series`** — line 117; function; public/exported. No docstring.
- **`scope_mask(valid: pd.Series, temperature_c: pd.Series, scope: str) -> pd.Series`** — line 128; function; public/exported. No docstring.
- **`safe_ratio(numerator: float, denominator: float) -> float`** — line 136; function; public/exported. No docstring.
- **`exact_direction(value: float) -> str`** — line 142; function; public/exported. No docstring.
- **`descriptive_band(value: float) -> str`** — line 152; function; public/exported. Descriptive only; the 5% band is not an uncertainty interval.
- **`quantile(values: pd.Series, probability: float) -> float`** — line 163; function; public/exported. No docstring.
- **`sha256(path: Path) -> str`** — line 171; function; public/exported. No docstring.
- **`write_csv(frame: pd.DataFrame, path: Path) -> None`** — line 179; function; public/exported. No docstring.
- **`load_year(path: Path) -> pd.DataFrame`** — line 183; function; public/exported. No docstring.
- **`derived_sensor_values(frame: pd.DataFrame, sensor: Sensor) -> dict[str, pd.Series]`** — line 202; function; public/exported. No docstring.
- **`sensor_coverage_rows(frame: pd.DataFrame, year: int, sensor: Sensor, values: dict[str, pd.Series]) -> dict[str, object]`** — line 221; function; public/exported. No docstring.
- **`sensor_summary_row(frame: pd.DataFrame, year: int, sensor: Sensor, values: dict[str, pd.Series], season: str, scope: str) -> dict[str, object]`** — line 260; function; public/exported. No docstring.
- **`pair_group_row(frame: pd.DataFrame, treated: dict[str, pd.Series], control: dict[str, pd.Series], group_mask: pd.Series, scope: str) -> dict[str, object]`** — line 304; function; public/exported. No docstring.
- **`instantaneous_ratio_row(treated: dict[str, pd.Series], control: dict[str, pd.Series], base_mask: pd.Series, scope: str) -> dict[str, object]`** — line 368; function; public/exported. No docstring.
- **`plot_monthly_ratios(monthly: pd.DataFrame, output_path: Path) -> None`** — line 397; function; public/exported. No docstring.
- **`plot_ratio_change_heatmap(seasonal: pd.DataFrame, output_path: Path) -> None`** — line 451; function; public/exported. No docstring.
- **`plot_correction_factor_monthly(series: pd.DataFrame, output_path: Path) -> None`** — line 484; function; public/exported. No docstring.
- **`plot_growing_season_6in_attached_metric(focused: pd.DataFrame, output_path: Path) -> None`** — line 502; function; public/exported. Reproduce the attached EC estimator before and after normalization.
- **`plot_growing_season_6in_attached_metric.ratio_panel(ax: plt.Axes, field: str, title: str) -> None`** — line 541; nested function; public/exported. No docstring.
- **`parse_args() -> argparse.Namespace`** — line 655; function; public/exported. No docstring.
- **`main() -> None`** — line 664; function; public/exported. No docstring.

### `biochar_app/scripts/research/analyze_ec_adjustment.py`

- **`huber_irls(x: np.ndarray, y: np.ndarray, *, max_iter: int=100) -> np.ndarray`** — line 31; function; public/exported. Huber M-estimator using iteratively reweighted least squares.
- **`load_daily_pairs(*, growing_only: bool=True) -> pd.DataFrame`** — line 52; function; public/exported. No docstring.
- **`design_matrix(data: pd.DataFrame, centers: dict[str, float] \| None=None) -> tuple[pd.DataFrame, dict[str, float]]`** — line 139; function; public/exported. No docstring.
- **`target_vector(columns: list[str], pair: str, position: str) -> np.ndarray`** — line 170; function; public/exported. No docstring.
- **`cluster_bootstrap(data: pd.DataFrame, x: pd.DataFrame, *, repetitions: int=1000, seed: int=20260926) -> tuple[np.ndarray, np.ndarray]`** — line 184; function; public/exported. No docstring.
- **`summarize_temperature(data: pd.DataFrame) -> pd.DataFrame`** — line 213; function; public/exported. No docstring.
- **`analyze_chemistry() -> tuple[pd.DataFrame, pd.DataFrame]`** — line 241; function; public/exported. No docstring.
- **`compare_logger_with_chemistry(all_year_data: pd.DataFrame, centers: dict[str, float], beta: np.ndarray, columns: list[str], lab_ratios: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]`** — line 278; function; public/exported. Compare shallow logger contrasts near sampling with whole-strip ions.
- **`main() -> None`** — line 334; function; public/exported. No docstring.

### `biochar_app/scripts/research/analyze_ec_irrigation_intervals.py`

- **`SensorSpec.ec(self) -> str`** — line 61; method; public/exported. No docstring.
- **`SensorSpec.vwc(self) -> str`** — line 65; method; public/exported. No docstring.
- **`SensorSpec.temperature(self) -> str`** — line 69; method; public/exported. No docstring.
- **`temperature_correct_ec25(ec_bulk: pd.Series \| np.ndarray, temperature_f: pd.Series \| np.ndarray) -> np.ndarray`** — line 73; function; public/exported. Apply the manufacturer's generic 2%/C bulk-EC sensitivity equation.
- **`build_irrigation_intervals(events: pd.DataFrame) -> pd.DataFrame`** — line 94; function; public/exported. Build complete calendar-day drydowns bounded by consecutive events.
- **`_wanted_columns() -> list[str]`** — line 138; function; internal. No docstring.
- **`load_daily_drydowns(intervals: pd.DataFrame) -> pd.DataFrame`** — line 147; function; public/exported. Read 15-minute values, correct EC, and summarize complete drydown days.
- **`_fixed_effect_exponent(frame: pd.DataFrame) -> float`** — line 231; function; internal. Estimate log(EC25)~m*log(theta) after interval-strip demeaning.
- **`_exponent_contributions(frame: pd.DataFrame) -> pd.DataFrame`** — line 242; function; internal. Return interval-level sufficient statistics for fast block bootstrap.
- **`estimate_moisture_exponents(daily: pd.DataFrame) -> pd.DataFrame`** — line 269; function; public/exported. Estimate pooled and treatment-specific within-drydown exponents.
- **`add_pore_ec_indices(daily: pd.DataFrame, exponents: pd.DataFrame) -> pd.DataFrame`** — line 313; function; public/exported. Add empirical and prespecified VWC-normalized EC25 indices.
- **`make_daily_pair_contrasts(daily: pd.DataFrame) -> pd.DataFrame`** — line 337; function; public/exported. Match biochar and control observations within date and irrigation interval.
- **`_bootstrap_interval_mean(interval_values: pd.DataFrame, value_column: str, rng: np.random.Generator) -> tuple[float, float, float]`** — line 378; function; internal. No docstring.
- **`summarize_pair_ratios(contrasts: pd.DataFrame, group_columns: Iterable[str]=('pair', 'position')) -> pd.DataFrame`** — line 395; function; public/exported. Give each irrigation interval equal weight in treatment contrasts.
- **`summarize_drydown_trends(daily: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]`** — line 439; function; public/exported. Estimate interval-specific and treatment-summary trends with drydown day.
- **`plot_ec25_vs_vwc(daily: pd.DataFrame, output_path: Path) -> None`** — line 483; function; public/exported. No docstring.
- **`plot_pore_index_drydown(daily: pd.DataFrame, output_path: Path) -> None`** — line 525; function; public/exported. No docstring.
- **`plot_pair_ratio_summary(summary: pd.DataFrame, output_path: Path) -> None`** — line 587; function; public/exported. No docstring.
- **`_markdown_table(frame: pd.DataFrame, columns: list[str], digits: int=3) -> str`** — line 643; function; internal. No docstring.
- **`write_report(intervals: pd.DataFrame, daily: pd.DataFrame, exponents: pd.DataFrame, ratio_summary: pd.DataFrame, trend_summary: pd.DataFrame) -> None`** — line 663; function; public/exported. No docstring.
- **`main() -> None`** — line 833; function; public/exported. No docstring.

### `biochar_app/scripts/research/analyze_s3_s4_multiyear_water.py`

- **`load_irrigation() -> pd.DataFrame`** — line 44; function; public/exported. No docstring.
- **`build_daily_profiles() -> pd.DataFrame`** — line 51; function; public/exported. No docstring.
- **`summarize_deep_dominance(daily: pd.DataFrame) -> pd.DataFrame`** — line 115; function; public/exported. No docstring.
- **`identify_unexplained_deep_rises(daily: pd.DataFrame) -> pd.DataFrame`** — line 164; function; public/exported. No docstring.
- **`group_deep_wetting_episodes(rises: pd.DataFrame) -> pd.DataFrame`** — line 236; function; public/exported. Combine candidate days separated by at most two days into episodes.
- **`build_2026_event_audit() -> pd.DataFrame`** — line 294; function; public/exported. No docstring.
- **`summarize_photo_source(event_audit: pd.DataFrame) -> dict[str, object]`** — line 381; function; public/exported. No docstring.
- **`build_paired_water_balance() -> tuple[pd.DataFrame, pd.DataFrame]`** — line 445; function; public/exported. No docstring.
- **`build_questionable_event_contact_sheets(event_audit: pd.DataFrame) -> list[str]`** — line 539; function; public/exported. Combine the existing S3/S4 multidepth plots for each flagged event.
- **`plot_directional_episode_multilocation(episodes: pd.DataFrame) -> list[str]`** — line 586; function; public/exported. Plot 15-minute 18-inch VWC at all S3/S4 logger positions.
- **`plot_multiyear_top_profiles(daily: pd.DataFrame, path: Path) -> None`** — line 649; function; public/exported. No docstring.
- **`plot_multiyear_deep_dominance(daily: pd.DataFrame, path: Path) -> None`** — line 729; function; public/exported. No docstring.
- **`plot_lateral_episode_comparison(daily: pd.DataFrame, episodes: pd.DataFrame, path: Path) -> None`** — line 790; function; public/exported. Compare east and west 18-inch traces during the strongest candidate years.
- **`write_report(dominance: pd.DataFrame, rises: pd.DataFrame, episodes: pd.DataFrame, event_audit: pd.DataFrame, pair_summary: pd.DataFrame, photo_source: dict[str, object], questionable_plot_names: list[str], directional_plot_names: list[str], path: Path) -> None`** — line 855; function; public/exported. No docstring.
- **`main() -> None`** — line 1221; function; public/exported. No docstring.

### `biochar_app/scripts/routes.py`

- **`get_latest_ward_html(pattern: str) -> Path`** — line 146; function; public/exported. No docstring.
- **`get_latest_ward_pdf(pattern: str) -> Path`** — line 152; function; public/exported. No docstring.
- **`_spec_dicts_to_objs(specs: list[dict[str, Any]]) -> list[Any]`** — line 196; function; internal. tables_lab.py expects each variable spec to have .key .label .candidates. In table_specs.py we store dicts, so convert dict -> SimpleNamespace.
- **`_normalize_sheet_name(s: str) -> str`** — line 214; function; internal. No docstring.
- **`_clean_for_json(obj: Any) -> Any`** — line 217; function; internal. No docstring.
- **`_ensure_year_allowed(year: int) -> None`** — line 228; function; internal. No docstring.
- **`_normalize_unit_system(raw: Any) -> UnitSystem`** — line 232; function; internal. Narrow arbitrary user input to UnitSystem = Literal["us","metric"].
- **`_round_ratio_columns(df: pd.DataFrame, decimals: int=6) -> pd.DataFrame`** — line 239; function; internal. No docstring.
- **`_select_trace_columns(df: pd.DataFrame, variable: str, strip: str, depth: str, logger_location: str, trace_option: str, kind: str) -> pd.DataFrame`** — line 246; function; internal. No docstring.
- **`_select_trace_columns.is_ratio_col(col: str) -> bool`** — line 275; nested function; public/exported. No docstring.
- **`_add_unit_suffixes_for_download(df: pd.DataFrame, variable: str) -> pd.DataFrame`** — line 322; function; internal. No docstring.
- **`get_bulk_download_options()`** — line 352; async function; public/exported. No docstring.
- **`download_loggers_zip(year: int)`** — line 377; async function; public/exported. No docstring.
- **`download_weather_zip(year: int)`** — line 387; async function; public/exported. No docstring.
- **`download_irrigation_zip(year: int)`** — line 397; async function; public/exported. No docstring.
- **`download_soil_chem_zip(year: int)`** — line 407; async function; public/exported. No docstring.
- **`download_soil_bio_zip(year: int)`** — line 417; async function; public/exported. No docstring.
- **`download_biomass_zip(year: int)`** — line 427; async function; public/exported. No docstring.
- **`_find_sheet_for_year(xlsx_path: Path \| str, base_sheet: str, year: int) -> Optional[str]`** — line 443; function; internal. No docstring.
- **`_load_ancillary_df_for_year(xlsx_path: Path \| str, dataset_key: str, year: int) -> pd.DataFrame`** — line 469; function; internal. No docstring.
- **`_build_ancillary_zip_bytes(xlsx_path: Path \| str, dataset_key: str, year: int) -> bytes`** — line 494; function; internal. No docstring.
- **`_ancillary_available_for_year(xlsx_path: Path \| str, dataset_key: str, year: int) -> bool`** — line 543; function; internal. No docstring.
- **`get_markdown_files()`** — line 554; async function; public/exported. No docstring.
- **`get_defaults_and_options()`** — line 559; async function; public/exported. No docstring.
- **`api_plot_raw(req: PlotRequest)`** — line 660; async function; public/exported. No docstring.
- **`api_plot_ratio(req: PlotRequest)`** — line 761; async function; public/exported. No docstring.
- **`api_get_summary_stats(payload: dict[str, Any]=Body(...))`** — line 834; async function; public/exported. No docstring.
- **`api_get_summary_stats._clean(obj: Any) -> Any`** — line 851; nested function; internal. No docstring.
- **`api_get_summary_stats.load_or_compute_year_unlocked(summary_year: int, summary_periods: list[dict[str, Any]]) -> list[dict[str, Any]]`** — line 891; nested function; public/exported. No docstring.
- **`api_get_summary_stats.load_or_compute_year(summary_year, summary_periods)`** — line 943; nested function; public/exported. No docstring.
- **`api_get_summary_stats.relative_bound(value: Any) -> tuple[int, str]`** — line 952; nested function; public/exported. No docstring.
- **`api_get_summary_stats.build_comparison_year(comparison_year: int) -> dict[str, Any]`** — line 991; nested function; public/exported. No docstring.
- **`api_download_summary_data(req: DownloadSummaryDataRequest)`** — line 1095; async function; public/exported. No docstring.
- **`api_download_summary_data._stats_dict_to_df(stats: Any) -> pd.DataFrame`** — line 1107; nested function; internal. No docstring.
- **`api_get_soilbio_table()`** — line 1228; async function; public/exported. No docstring.
- **`api_get_soilchem_table()`** — line 1233; async function; public/exported. No docstring.
- **`api_get_nir_table()`** — line 1238; async function; public/exported. No docstring.
- **`api_get_nir_table._coerce_to_set(obj: dict[str, Any], fallback_key: str, fallback_label: str) -> dict[str, Any]`** — line 1244; nested function; internal. No docstring.
- **`serve_markdown(filename: str)`** — line 1292; async function; public/exported. No docstring.
- **`custom_gseason(request: Request)`** — line 1301; async function; public/exported. No docstring.
- **`api_bulk_download_manifest()`** — line 1314; async function; public/exported. No docstring.
- **`api_bulk_download(req: BulkDownloadRequest)`** — line 1319; async function; public/exported. No docstring.
- **`api_get_biomass_field_table()`** — line 1345; async function; public/exported. No docstring.
- **`_download_depth_lookup_text(unit_system: str='us') -> str`** — line 1349; function; internal. No docstring.
- **`api_download_plot_data(req: DownloadDataRequest)`** — line 1358; async function; public/exported. No docstring.
- **`api_get_lab_table(table_key: str)`** — line 1590; async function; public/exported. No docstring.
- **`ward_guide()`** — line 1615; async function; public/exported. No docstring.
- **`soil_health_guide()`** — line 1620; async function; public/exported. No docstring.
- **`ward_biological_report()`** — line 1625; async function; public/exported. No docstring.
- **`ward_biological_report_pdf()`** — line 1630; async function; public/exported. No docstring.
- **`biochar_lab_report(report_key: str, download: bool=False)`** — line 1640; async function; public/exported. Serve one explicitly configured biochar analysis report.
- **`ward_nirs_report()`** — line 1663; async function; public/exported. No docstring.
- **`ward_soil_sha_report()`** — line 1668; async function; public/exported. No docstring.
- **`irrigation_entry_page(request: Request)`** — line 1673; async function; public/exported. No docstring.

### `biochar_app/scripts/routes_smoke_check.py`

- **`client()`** — line 5; function; public/exported. No docstring.
- **`test_home_route(client)`** — line 10; function; public/exported. No docstring.
- **`test_plot_raw_route(client)`** — line 16; function; public/exported. No docstring.
- **`test_plot_raw_route_bad_input(client)`** — line 29; function; public/exported. No docstring.
- **`test_plot_ratio_route(client)`** — line 38; function; public/exported. No docstring.
- **`test_plot_ratio_route_bad_input(client)`** — line 50; function; public/exported. No docstring.

### `biochar_app/scripts/routes_utils.py`

- **`load_projected_seasons(year, periods, variable, unit_system)`** — line 35; function; public/exported. Bound custom-plot memory and share small results between raw/ratio requests.
- **`load_summary_df(year: int, granularity: str, variable: str, strip: str) -> pd.DataFrame`** — line 74; function; public/exported. No docstring.
- **`merge_all_loggers(year: int) -> pd.DataFrame`** — line 79; function; public/exported. No docstring.
- **`load_gseason_df(year: int, periods: Any, unit_system: str='us', use_ratios: bool=False, variable: str \| None=None) -> pd.DataFrame`** — line 97; function; public/exported. Load growing-season aggregated data for `year`.
- **`restrict_to_year(df: pd.DataFrame, year: int) -> pd.DataFrame`** — line 166; function; public/exported. No docstring.

### `biochar_app/scripts/tables/table_metadata_helpers.py`

- **`metadata_label(key: str, fallback: str \| None=None) -> str`** — line 8; function; public/exported. No docstring.
- **`metadata_note(key: str, fallback: str \| None=None) -> str`** — line 12; function; public/exported. No docstring.

### `biochar_app/scripts/tables/tables_common.py`

- **`_dedupe_note(group_note: str, top_note: str) -> str`** — line 24; function; internal. Return group_note unless it is empty or matches top_note (after strip).
- **`make_set(*, key: str, label: str, payload: dict[str, Any], top_note: str='', group_note: str='', display_label: Optional[str]=None) -> dict[str, Any]`** — line 36; function; public/exported. Standardize a single set object.
- **`build_grouped_tab_payload(*, title: str, top_note: str, groups: Sequence[dict[str, Any]], build_payload_for_group: Callable[[dict[str, Any]], dict[str, Any]], include_display_labels: bool=False) -> dict[str, Any]`** — line 69; function; public/exported. Build a tab payload with a shared top-level note and grouped sets.
- **`build_variable_meta(var_spec: Any) -> dict[str, Any]`** — line 116; function; public/exported. Build a standard variable metadata payload, including optional Ward reference info.

### `biochar_app/scripts/tables/tables_lab.py`

- **`normalize_strip(value: Any) -> str`** — line 15; function; public/exported. Normalize strip variants to 'STRIP 1'..'STRIP 4'.
- **`coerce_date_to_iso(series: pd.Series) -> pd.Series`** — line 48; function; public/exported. No docstring.
- **`choose_first_present(columns: Iterable[str], candidates: Sequence[str]) -> Optional[str]`** — line 52; function; public/exported. No docstring.
- **`_payload_template(label: str, note: str='') -> dict[str, Any]`** — line 63; function; internal. No docstring.
- **`build_lab_table_payload_long(df: pd.DataFrame, *, set_label: str, set_note: str, row_key: str, period_key: str, variable_specs: Sequence[Any], normalize_row_as_strip: bool=False) -> dict[str, Any]`** — line 79; function; public/exported. Convert a LONG-ish lab dataset into the wide-table payload: rows => entity (strip or location) columns => sampling event dates (ISO) values => each variable
- **`build_lab_table_payload_wide(df: pd.DataFrame, *, set_label: str, set_note: str, row_key: str, normalize_row_as_strip: bool=False, wide_variable_key: str='value') -> dict[str, Any]`** — line 156; function; public/exported. Wide dataset: first column = row_key remaining columns = event dates (often m/d/yy) single “variable” (e.g., biomass dry grams)
- **`_load_csv(path: Path) -> pd.DataFrame`** — line 224; function; internal. No docstring.
- **`build_lab_table(tab_key: str) -> dict[str, Any]`** — line 229; function; public/exported. Generic builder for ALL lab-based wide tables.

### `biochar_app/scripts/tables/tables_nir.py`

- **`_normalize_colname(s: str) -> str`** — line 363; function; internal. No docstring.
- **`_pick_first_existing(df: pd.DataFrame, candidates: Sequence[str]) -> Optional[str]`** — line 366; function; internal. No docstring.
- **`_parse_date_any(x: Any) -> Optional[pd.Timestamp]`** — line 381; function; internal. No docstring.
- **`_clean_strip_id(sample_id: Any) -> Optional[str]`** — line 391; function; internal. No docstring.
- **`_canonicalize_strip_value(x: Any) -> Optional[str]`** — line 413; function; internal. No docstring.
- **`_ensure_strip_and_date_columns(df: pd.DataFrame, source_name: str) -> pd.DataFrame`** — line 435; function; internal. No docstring.
- **`safe_ratio(numer: Optional[float], denom: Optional[float]) -> Optional[float]`** — line 465; function; public/exported. No docstring.
- **`_filter_period_years(df: pd.DataFrame) -> pd.DataFrame`** — line 470; function; internal. No docstring.
- **`load_ward_master_csv(ward_master_csv: Path) -> pd.DataFrame`** — line 483; function; public/exported. No docstring.
- **`load_single_event_csv(event_path: Path) -> pd.DataFrame`** — line 532; function; public/exported. No docstring.
- **`_build_period_list(df: pd.DataFrame) -> list[dict[str, str]]`** — line 551; function; internal. No docstring.
- **`_build_nir_table_payload(df: pd.DataFrame, variables: Sequence[LabVarSpec], extra_event_csvs: Optional[list[Path]]=None) -> dict[str, Any]`** — line 570; function; internal. No docstring.
- **`build_nir_set1_table(ward_master_csv: Path, extra_event_csvs: Optional[list[Path]]=None) -> dict[str, Any]`** — line 649; function; public/exported. No docstring.
- **`build_nir_set2_table(ward_master_csv: Path, extra_event_csvs: Optional[list[Path]]=None) -> dict[str, Any]`** — line 653; function; public/exported. No docstring.
- **`build_nir_set3_table(ward_master_csv: Path, extra_event_csvs: Optional[list[Path]]=None) -> dict[str, Any]`** — line 657; function; public/exported. No docstring.
- **`build_nir_set4_table(ward_master_csv: Path, extra_event_csvs: Optional[list[Path]]=None) -> dict[str, Any]`** — line 661; function; public/exported. No docstring.
- **`build_nir_tables(ward_master_csv: Path=WARD_MASTER_NIR_CSV, extra_event_csvs: Optional[list[Path]]=None) -> dict[str, Any]`** — line 665; function; public/exported. Build the full NIR payload (title + 4 sets) from the authoritative Ward master CSV.

### `biochar_app/scripts/tables/tables_soil_bio.py`

- **`_normalize_strip(value: Any) -> str`** — line 452; function; internal. Normalize common strip variants to the dashboard-standard form: strip_1..strip_4
- **`_coerce_numeric(value: Any) -> Optional[float]`** — line 472; function; internal. Convert Ward-style numeric strings to float.
- **`_parse_date_iso(value: Any) -> str`** — line 502; function; internal. No docstring.
- **`_normalize_raw_header(header: Any) -> str`** — line 510; function; internal. Normalize raw Ward headers so small punctuation/spacing differences do not break matching.
- **`_build_raw_header_lookup(columns: Iterable[Any]) -> dict[str, str]`** — line 520; function; internal. Build normalized_header -> actual_header lookup. If duplicates normalize to the same key, the first one wins.
- **`_find_actual_raw_col(raw_lookup: dict[str, str], aliases: Sequence[str]) -> Optional[str]`** — line 532; function; internal. Find the actual raw column name for one cleaned field.
- **`_first_matching_raw_value(row: pd.Series, raw_lookup: dict[str, str], aliases: Sequence[str]) -> Any`** — line 575; function; internal. Return the first raw value whose alias exists in the raw file.
- **`_backfill_blank_strips(clean_df: pd.DataFrame) -> pd.DataFrame`** — line 588; function; internal. Fix existing cleaned rows that have blank strip values.
- **`_infer_supplemental_raw_path(clean_csv: Path) -> Optional[Path]`** — line 612; function; internal. Try to infer a matching raw Ward file from the cleaned filename.
- **`_convert_raw_bio_to_clean_shape(raw_csv: Path, clean_columns: Iterable[str]) -> pd.DataFrame`** — line 644; function; internal. Convert a raw Ward Biological_*.csv file into the cleaned machine-readable schema.
- **`_prepare_soilbio_csv(clean_csv: Path, output_csv: Path, supplemental_raw_csv: Optional[Path]=None) -> Path`** — line 695; function; internal. Create a prepared soil-bio CSV for table rendering.
- **`build_soilbio_table(clean_csv: Path, min_year: int=2023, supplemental_raw_csv: Optional[Path]=None) -> dict[str, Any]`** — line 750; function; public/exported. Build the soil biology tab payload.
- **`build_soilbio_table._builder(grp: dict[str, Any]) -> dict[str, Any]`** — line 766; nested function; internal. No docstring.

### `biochar_app/scripts/tables/tables_soil_chem.py`

- **`build_soilchem_table(clean_csv: Path, min_year: int=2023) -> dict[str, Any]`** — line 412; function; public/exported. No docstring.
- **`build_soilchem_table._builder(grp: dict[str, Any]) -> dict[str, Any]`** — line 413; nested function; internal. No docstring.

### `biochar_app/scripts/tables/tables_soil_common.py`

- **`_norm(s: Any) -> str`** — line 51; function; internal. No docstring.
- **`_keyify(s: str) -> str`** — line 54; function; internal. Make a stable key from a label.
- **`_is_missing(v: Any) -> bool`** — line 69; function; internal. No docstring.
- **`_to_float(v: Any) -> Optional[float]`** — line 78; function; internal. Convert to float if possible; otherwise None.
- **`_is_numeric_value(v: Any) -> bool`** — line 100; function; internal. No docstring.
- **`_normalize_strip(x: Any) -> str`** — line 103; function; internal. Normalize strip identifiers to STRIP 1..4 when possible. Assumes cleaned master may already use values like "strip_1", "S1", etc.
- **`require_date_rec(df: pd.DataFrame, source_name: str) -> None`** — line 127; function; public/exported. No docstring.
- **`_parse_date_rec(df: pd.DataFrame) -> pd.DataFrame`** — line 134; function; internal. Keep original date_rec string for payload keys, but also create a parsed datetime column for sorting/filtering.
- **`read_clean_master_csv(csv_path: Path, source_name: str) -> pd.DataFrame`** — line 182; function; public/exported. No docstring.
- **`_pick_first_existing_column(df: pd.DataFrame, candidates: Sequence[str]) -> Optional[str]`** — line 216; function; internal. Prefer exact candidate matches, but allow a case-insensitive fallback.
- **`_aggregate_value(series: pd.Series) -> Any`** — line 238; function; internal. Preserve text if unique; average numeric if multiple numeric values; else None.
- **`_compute_ratio(numer: Any, denom: Any) -> Optional[float]`** — line 273; function; internal. No docstring.
- **`build_soil_table_payload(clean_csv: Path, variables: Sequence[VariableSpec], min_year: int=2023, include_ratio_rows: bool=True) -> dict[str, Any]`** — line 283; function; public/exported. Build the standard soil table payload.

### `biochar_app/scripts/type_utils.py`

- **`df_cols(df: pd.DataFrame, cols: Sequence[str]) -> pd.DataFrame`** — line 26; function; public/exported. Always return a DataFrame (helps df[cols] stub issues). Using .loc keeps this stable and type checkers like it.
- **`to_float_series(s: Any) -> pd.Series`** — line 33; function; public/exported. Best-effort numeric conversion to a *pandas Series[float]*.
- **`safe_tolist(x: Any) -> list[Any]`** — line 53; function; public/exported. Convert series/array/scalar to JSON-safe list without Optional issues.
- **`finite_min_max(block: pd.DataFrame) -> tuple[Optional[float], Optional[float]]`** — line 73; function; public/exported. Scalar min/max ignoring NaN/inf.
- **`safe_timestamp(value: Any) -> Optional[pd.Timestamp]`** — line 104; function; public/exported. Return scalar Timestamp or None; avoids container types and type unions.
- **`agg(self, spec: Any) -> Any`** — line 142; function; public/exported. No docstring.
- **`df_agg(obj: Any, spec: AggDict) -> pd.DataFrame`** — line 144; function; public/exported. Typed wrapper around obj.agg(spec) for DataFrame/Resampler/GroupBy.
- **`gb_agg(gb: Any, spec: AggDict) -> pd.DataFrame`** — line 150; function; public/exported. Typed wrapper around groupby.agg(spec).

### `biochar_app/scripts/utils/type_coercion.py`

- **`coerce_optional_timestamp(value: object) -> Optional[pd.Timestamp]`** — line 7; function; public/exported. Convert a scalar-like value to pd.Timestamp.
- **`coerce_optional_float(value: object) -> Optional[float]`** — line 26; function; public/exported. Convert a scalar-like value to float.
- **`coerce_optional_int(value: object) -> Optional[int]`** — line 40; function; public/exported. Convert a scalar-like value to int.

### `biochar_app/scripts/weather_runtime.py`

- **`load_weather_year(year: int) -> pd.DataFrame`** — line 9; function; public/exported. Load one year of weather, normalized, with both inch/mm + °F/°C.
- **`load_weather_range(start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame`** — line 33; function; public/exported. No docstring.

### `biochar_app/tests/playwright_smoke.py`

- **`local_server_for_pytest()`** — line 18; function; public/exported. Ensure the local FastAPI server is running when tests are launched by pytest. When this file is run directly as a script, the __main__ block handles server startup/shutdown. When PyCharm or pytest runs test_* functions directly, this fixture handles it instead.
- **`is_server_running(host: str='127.0.0.1', port: int=8000) -> bool`** — line 37; function; public/exported. Return True if the local FastAPI server is already accepting connections.
- **`ensure_server_running() -> subprocess.Popen \| None`** — line 46; function; public/exported. Start the local FastAPI server if it is not already running.
- **`new_page_with_console_capture(p: Playwright)`** — line 84; function; public/exported. No docstring.
- **`assert_no_console_errors(console_errors: list[str]) -> None`** — line 100; function; public/exported. No docstring.
- **`assert_filename_contains(filename: str, expected_parts: list[str]) -> None`** — line 107; function; public/exported. No docstring.
- **`download_filename(download) -> str`** — line 119; function; public/exported. No docstring.
- **`assert_download_exists(download) -> Path`** — line 125; function; public/exported. No docstring.
- **`open_bulk_downloads_tab(page) -> None`** — line 135; function; public/exported. No docstring.
- **`test_home_page() -> None`** — line 140; function; public/exported. No docstring.
- **`test_soil_biology_bulk_download() -> None`** — line 154; function; public/exported. No docstring.
- **`test_logger_bulk_download() -> None`** — line 188; function; public/exported. No docstring.
- **`test_plot_raw_download() -> None`** — line 222; function; public/exported. No docstring.

### `biochar_app/tests/test_analyze_ec_irrigation_intervals.py`

- **`ECIntervalAnalysisTests.test_temperature_correction_converts_stored_fahrenheit(self) -> None`** — line 18; method; public/exported. No docstring.
- **`ECIntervalAnalysisTests.test_intervals_exclude_both_irrigation_dates(self) -> None`** — line 27; method; public/exported. No docstring.
- **`ECIntervalAnalysisTests.test_fixed_effect_exponent_removes_interval_intercepts(self) -> None`** — line 55; method; public/exported. No docstring.

### `biochar_app/tests/test_anonymous_master_refresh.py`

- **`workbook_bytes(tmp_path)`** — line 13; function; public/exported. No docstring.
- **`session_mock(payload)`** — line 24; function; public/exported. No docstring.
- **`test_anonymous_download_redeems_share_before_downloading(tmp_path)`** — line 32; function; public/exported. No docstring.
- **`test_http_failure_does_not_install_or_write_success_audit(tmp_path)`** — line 47; function; public/exported. No docstring.
- **`test_login_html_never_replaces_existing_snapshot(tmp_path)`** — line 61; function; public/exported. No docstring.
- **`test_refresh_failure_preserves_previous_products(tmp_path, failure_stage)`** — line 74; function; public/exported. No docstring.
- **`test_refresh_validates_irrigation_before_snapshot_install(tmp_path)`** — line 90; function; public/exported. No docstring.
- **`test_refresh_validates_irrigation_before_snapshot_install.build_result(**kwargs)`** — line 97; nested function; public/exported. No docstring.

### `biochar_app/tests/test_apply_duplicate_actions.py`

- **`sha256(content: bytes) -> str`** — line 17; function; public/exported. No docstring.
- **`inventory_row(relative_path: str, action: str, digest: str, *, group: str='duplicate_0001', exact: str='TRUE') -> dict[str, str]`** — line 21; function; public/exported. No docstring.
- **`write_inventory(tmp_path, rows: list[dict[str, str]]) -> pd.DataFrame`** — line 38; function; public/exported. No docstring.
- **`test_valid_group_verifies_keep_and_delete_files(tmp_path) -> None`** — line 44; function; public/exported. No docstring.
- **`test_rejects_group_without_exactly_one_keep(tmp_path) -> None`** — line 68; function; public/exported. No docstring.
- **`test_rejects_path_that_escapes_photo_directory(tmp_path) -> None`** — line 82; function; public/exported. No docstring.
- **`test_rejects_hash_mismatch(tmp_path) -> None`** — line 91; function; public/exported. No docstring.
- **`test_rejects_missing_retained_copy(tmp_path) -> None`** — line 101; function; public/exported. No docstring.

### `biochar_app/tests/test_biochar_lab_reports.py`

- **`test_configured_biochar_lab_reports_exist_and_are_pdfs() -> None`** — line 8; function; public/exported. No docstring.
- **`test_biochar_subtab_and_report_links_are_present() -> None`** — line 21; function; public/exported. No docstring.

### `biochar_app/tests/test_biomass_field_tables.py`

- **`_set_by_key(payload: dict, key: str) -> dict`** — line 11; function; internal. No docstring.
- **`test_payload_adds_annual_strip_totals_and_preserves_samples(tmp_path) -> None`** — line 15; function; public/exported. No docstring.
- **`test_payload_adds_labeled_fertilizer_context(tmp_path) -> None`** — line 49; function; public/exported. No docstring.

### `biochar_app/tests/test_build_fruita_field_layout.py`

- **`test_logger_influence_zones_partition_field_boundary() -> None`** — line 40; function; public/exported. No docstring.
- **`test_render_field_layout_writes_png_and_webp(tmp_path) -> None`** — line 52; function; public/exported. No docstring.
- **`test_experiment_design_uses_current_field_layout() -> None`** — line 87; function; public/exported. Keep the Word source and published page synchronized with the map.

### `biochar_app/tests/test_build_irrigation_from_master.py`

- **`event(*, strip_group: str, reported_gallons: float \| None, source_row: int) -> dict[str, object]`** — line 40; function; public/exported. No docstring.
- **`BuildIrrigationFromMasterTests.test_shared_meter_event_expands_to_four_strip_rows(self) -> None`** — line 79; method; public/exported. No docstring.
- **`BuildIrrigationFromMasterTests.test_single_group_event_uses_full_meter_volume(self) -> None`** — line 124; method; public/exported. No docstring.
- **`BuildIrrigationFromMasterTests.test_field_design_corrects_mistyped_workbook_location(self) -> None`** — line 146; method; public/exported. No docstring.
- **`BuildIrrigationFromMasterTests.test_missing_totalizer_uses_allocated_group_fallback(self) -> None`** — line 161; method; public/exported. No docstring.
- **`BuildIrrigationFromMasterTests.test_missing_volume_event_is_excluded_for_review(self) -> None`** — line 187; method; public/exported. No docstring.
- **`BuildIrrigationFromMasterTests.test_event_id_is_deterministic(self) -> None`** — line 209; method; public/exported. No docstring.
- **`BuildIrrigationFromMasterTests.test_production_ids_survive_when_candidate_is_missing(self) -> None`** — line 227; method; public/exported. No docstring.
- **`BuildIrrigationFromMasterTests.test_production_ids_override_candidate_ids(self) -> None`** — line 261; method; public/exported. No docstring.

### `biochar_app/tests/test_build_meter_review_workbook.py`

- **`MeterReviewWorkbookTests.test_load_metadata_preserves_leading_zero_reading(self) -> None`** — line 32; method; public/exported. No docstring.
- **`MeterReviewWorkbookTests.test_correction_populates_new_photo(self) -> None`** — line 50; method; public/exported. No docstring.
- **`MeterReviewWorkbookTests.test_workbook_contains_preserved_fields_and_sha256(self) -> None`** — line 82; method; public/exported. No docstring.
- **`MeterReviewWorkbookTests.test_counts_existing_six_digit_readings(self) -> None`** — line 138; method; public/exported. No docstring.

### `biochar_app/tests/test_bulk_download_current_data.py`

- **`BulkDownloadCurrentDataTests.test_biomass_hay_bundle_contains_two_distinct_datasets(self) -> None`** — line 23; method; public/exported. No docstring.
- **`BulkDownloadCurrentDataTests.test_plot_irrigation_source_includes_august_14_event(self) -> None`** — line 46; method; public/exported. No docstring.
- **`LoggerRatioBulkDownloadTests.test_logger_bundle_contains_ratio_csv_when_parquet_exists(self) -> None`** — line 57; async method; public/exported. No docstring.

### `biochar_app/tests/test_bulk_download_feedback.py`

- **`test_bulk_download_feedback_pending_success_failure_and_retry()`** — line 9; function; public/exported. No docstring.

### `biochar_app/tests/test_compare_meter_photos_to_irrigation.py`

- **`test_loads_only_usable_canonical_inventory_rows(tmp_path) -> None`** — line 12; function; public/exported. No docstring.
- **`test_legacy_clean_photo_schema_remains_supported(tmp_path) -> None`** — line 76; function; public/exported. No docstring.

### `biochar_app/tests/test_comparison_chart_headings.py`

- **`test_chart_titles_wrap_and_historical_partial_years_are_not_unfinished()`** — line 8; function; public/exported. No docstring.

### `biochar_app/tests/test_consolidate_meter_photo_review.py`

- **`test_consolidation_updates_exact_sha_and_appends_new_photo(tmp_path: Path) -> None`** — line 11; function; public/exported. No docstring.

### `biochar_app/tests/test_convert_word_to_html.py`

- **`test_table_cell_images_become_numbered_figures_with_source_links() -> None`** — line 9; function; public/exported. No docstring.

### `biochar_app/tests/test_core_defaults.py`

- **`test_default_year_dates_are_bounded_to_2026() -> None`** — line 17; function; public/exported. No docstring.
- **`test_logger_ec_labels_identify_bulk_measurement() -> None`** — line 26; function; public/exported. No docstring.

### `biochar_app/tests/test_custom_gseason_summary.py`

- **`test_vwc_seasonal_ratio_uses_matched_means_not_mean_ratios(pair)`** — line 13; function; public/exported. No docstring.
- **`test_vwc_seasonal_ratio_zero_denominator_is_unavailable()`** — line 31; function; public/exported. No docstring.
- **`test_three_named_custom_periods_are_summarized_independently() -> None`** — line 41; function; public/exported. No docstring.
- **`test_period_summary_reports_valid_observations_and_coverage() -> None`** — line 80; function; public/exported. No docstring.
- **`test_custom_periods_are_rebased_for_cross_year_comparisons() -> None`** — line 119; function; public/exported. No docstring.
- **`test_period_summary_ignores_unrelated_measurement_columns() -> None`** — line 157; function; public/exported. No docstring.

### `biochar_app/tests/test_custom_season_browser.py`

- **`test_apply_seasons_and_change_plot_year_without_changing_resolution()`** — line 8; function; public/exported. No docstring.

### `biochar_app/tests/test_custom_season_editor.py`

- **`test_anchor_dates_and_detached_controls()`** — line 9; function; public/exported. No docstring.
- **`test_seasonal_year_filters_ignore_calendar_range_and_use_applied_snapshot()`** — line 64; function; public/exported. No docstring.

### `biochar_app/tests/test_custom_season_plots.py`

- **`seasonal_sources(tmp_path, monkeypatch)`** — line 10; function; public/exported. No docstring.
- **`test_plot_custom_window_includes_prior_year_and_shares_aggregation(seasonal_sources, monkeypatch)`** — line 30; function; public/exported. No docstring.
- **`test_plot_custom_window_includes_prior_year_and_shares_aggregation.forbidden(*args, **kwargs)`** — line 37; nested function; public/exported. No docstring.
- **`test_empty_first_winter_is_not_reported_complete(seasonal_sources)`** — line 43; function; public/exported. No docstring.
- **`test_plot_labels_identify_partial_periods(seasonal_sources)`** — line 49; function; public/exported. No docstring.
- **`test_duplicate_timestamps_do_not_hide_missing_intervals()`** — line 65; function; public/exported. No docstring.
- **`test_unfinished_label_is_separate_from_missing_observations()`** — line 76; function; public/exported. No docstring.
- **`test_month_day_defaults_are_expanded_for_requested_year(seasonal_sources)`** — line 90; function; public/exported. No docstring.
- **`test_plot_year_rebases_applied_dates(seasonal_sources, monkeypatch)`** — line 96; function; public/exported. No docstring.
- **`test_plot_year_rebases_applied_dates.figure(**kwargs)`** — line 98; nested function; public/exported. No docstring.
- **`test_seasonal_plot_download_zip_uses_applied_window(seasonal_sources, monkeypatch)`** — line 111; function; public/exported. No docstring.

### `biochar_app/tests/test_daily_pakbus_download.py`

- **`_station_rows(station: str, logger_id: int, *, periods: int=96, battery: float=12.4) -> pd.DataFrame`** — line 24; function; internal. No docstring.
- **`test_empty_initial_pass_reaches_recovery_and_never_publishes_incomplete_data(monkeypatch, tmp_path, recover)`** — line 45; function; public/exported. No docstring.
- **`test_empty_initial_pass_reaches_recovery_and_never_publishes_incomplete_data.run(output, **kwargs)`** — line 52; nested function; public/exported. No docstring.
- **`test_candidate_gap_is_rejected_before_archive_promotion(monkeypatch, tmp_path) -> None`** — line 93; function; public/exported. No docstring.
- **`test_candidate_gap_is_rejected_before_archive_promotion.run(output, **kwargs)`** — line 114; nested function; public/exported. No docstring.
- **`test_daily_client_command_enables_hybrid_policy(monkeypatch, tmp_path)`** — line 165; function; public/exported. No docstring.
- **`test_healthy_download_is_accepted() -> None`** — line 182; function; public/exported. No docstring.
- **`test_routine_report_email_uses_compact_summary() -> None`** — line 194; function; public/exported. No docstring.
- **`test_report_email_includes_archive_gap_recovery_command() -> None`** — line 248; function; public/exported. No docstring.
- **`test_archive_gap_rejects_run_before_publication() -> None`** — line 293; function; public/exported. No docstring.
- **`test_missing_station_gap_and_low_battery_are_critical() -> None`** — line 330; function; public/exported. No docstring.
- **`test_moderately_low_battery_is_warning() -> None`** — line 343; function; public/exported. No docstring.
- **`test_freshness_uses_each_station_download_completion_time() -> None`** — line 353; function; public/exported. No docstring.
- **`test_recovery_rows_fill_missing_station_without_duplicates() -> None`** — line 369; function; public/exported. No docstring.
- **`test_summary_records_exact_missing_time_range() -> None`** — line 383; function; public/exported. No docstring.
- **`test_report_email_summarizes_recovery_gaps_battery_and_next_steps() -> None`** — line 400; function; public/exported. No docstring.
- **`test_report_marks_missing_station_gap_coverage_unavailable() -> None`** — line 462; function; public/exported. No docstring.
- **`test_router_preflight_failure_points_to_network_evidence() -> None`** — line 483; function; public/exported. No docstring.
- **`test_communication_history_flags_repeated_initial_failures(tmp_path) -> None`** — line 502; function; public/exported. No docstring.
- **`test_success_email_is_one_line_and_mentions_recovery() -> None`** — line 532; function; public/exported. No docstring.
- **`test_publish_to_production_runs_guarded_deploy_and_records_log(tmp_path, monkeypatch) -> None`** — line 553; function; public/exported. No docstring.
- **`test_publish_to_production_runs_guarded_deploy_and_records_log.fake_run(command, **kwargs)`** — line 560; nested function; public/exported. No docstring.
- **`test_report_email_includes_failed_production_publication() -> None`** — line 588; function; public/exported. No docstring.
- **`test_publication_failure_email_recommends_retry_from_archive() -> None`** — line 613; function; public/exported. No docstring.

### `biochar_app/tests/test_data_loading_cache.py`

- **`test_logger_loader_reuses_year_granularity_frame(monkeypatch) -> None`** — line 10; function; public/exported. No docstring.
- **`test_logger_loader_reuses_year_granularity_frame.fake_loader(year: int, granularity: str \| None=None) -> pd.DataFrame`** — line 16; nested function; public/exported. No docstring.
- **`test_logger_cache_can_be_cleared(monkeypatch) -> None`** — line 32; function; public/exported. No docstring.
- **`test_logger_cache_can_be_cleared.fake_loader(year: int, granularity: str \| None=None) -> pd.DataFrame`** — line 35; nested function; public/exported. No docstring.

### `biochar_app/tests/test_deep_links.py`

- **`test_every_deep_link_button_exists_in_page_template() -> None`** — line 13; function; public/exported. No docstring.
- **`test_what_is_biochar_tab_has_content_mapping_and_pane() -> None`** — line 23; function; public/exported. No docstring.
- **`test_deep_links_are_initialized_after_tab_renderers_are_wired() -> None`** — line 34; function; public/exported. No docstring.
- **`test_monitoring_links_apply_all_supported_filter_parameters() -> None`** — line 43; function; public/exported. No docstring.
- **`test_soil_biology_report_anchor_is_stable_and_documented() -> None`** — line 59; function; public/exported. No docstring.
- **`test_deep_linked_dropdown_tab_closes_its_navigation_menu() -> None`** — line 70; function; public/exported. No docstring.

### `biochar_app/tests/test_deploy_seasonal_cache.py`

- **`test_deploy_prepares_transfers_and_verifies_before_start()`** — line 5; function; public/exported. No docstring.

### `biochar_app/tests/test_draft_report_tab.py`

- **`test_introduction_is_first_and_draft_report_remains_second() -> None`** — line 21; function; public/exported. No docstring.
- **`test_draft_report_has_stable_deep_link() -> None`** — line 35; function; public/exported. No docstring.
- **`test_report_assets_and_feedback_address_are_wired() -> None`** — line 43; function; public/exported. No docstring.
- **`test_embedded_pdf_reader_assets_are_available() -> None`** — line 67; function; public/exported. No docstring.

### `biochar_app/tests/test_ec_adjustment_analysis.py`

- **`test_huber_fit_limits_single_extreme_outlier()`** — line 11; function; public/exported. No docstring.
- **`test_target_vector_encodes_pair_position_and_equal_year_weights()`** — line 23; function; public/exported. No docstring.

### `biochar_app/tests/test_etl_cs650_sensing_volume_water.py`

- **`test_calculates_water_from_vwc_and_documented_sensing_volume() -> None`** — line 17; function; public/exported. No docstring.
- **`test_skips_sensor_combinations_without_a_vwc_column() -> None`** — line 34; function; public/exported. No docstring.
- **`test_coerces_non_numeric_vwc_values_to_missing() -> None`** — line 45; function; public/exported. No docstring.
- **`test_copy_option_controls_whether_input_is_mutated() -> None`** — line 55; function; public/exported. No docstring.

### `biochar_app/tests/test_etl_dataset_metadata.py`

- **`_write_processed_year(root: Path, year: int, *, vwc: float, air: float) -> None`** — line 10; function; internal. No docstring.
- **`test_global_metadata_uses_every_processed_year(tmp_path: Path) -> None`** — line 35; function; public/exported. No docstring.
- **`test_global_metadata_refuses_incomplete_year_set(tmp_path: Path) -> None`** — line 52; function; public/exported. No docstring.
- **`test_rollover_requires_only_existing_or_targeted_metadata_years(tmp_path: Path, monkeypatch) -> None`** — line 61; function; public/exported. No docstring.

### `biochar_app/tests/test_etl_logger_clock_corrections.py`

- **`LoggerClockCorrectionTests.test_s3m_offsets_are_absolute_states_not_cumulative(self) -> None`** — line 23; method; public/exported. No docstring.
- **`LoggerClockCorrectionTests.test_s3m_2026_clock_reset_ends_the_manual_offset(self) -> None`** — line 51; method; public/exported. No docstring.
- **`LoggerClockCorrectionTests.test_s3t_forward_change_ends_february_stitching_offset(self) -> None`** — line 75; method; public/exported. No docstring.
- **`LoggerClockCorrectionTests.test_latest_s4b_state_replaces_prior_states(self) -> None`** — line 103; method; public/exported. No docstring.
- **`LoggerClockCorrectionTests.test_s2t_2026_mst_sync_ends_the_manual_offset(self) -> None`** — line 111; method; public/exported. No docstring.
- **`LoggerClockCorrectionTests.test_february_2026_resets_end_absolute_pre_reset_states(self) -> None`** — line 141; method; public/exported. No docstring.
- **`LoggerClockCorrectionTests.test_summer_standard_time_is_converted_to_denver_daylight_time(self) -> None`** — line 163; method; public/exported. No docstring.
- **`LoggerClockCorrectionTests.test_audit_marks_screenshot_anchored_states_as_absolute(self) -> None`** — line 170; method; public/exported. No docstring.

### `biochar_app/tests/test_etl_pakbus_archive.py`

- **`test_pakbus_archive_timestamp_returns_to_fixed_mst(tmp_path: Path) -> None`** — line 17; function; public/exported. No docstring.
- **`test_pc400_value_wins_over_overlapping_pakbus_value(tmp_path: Path) -> None`** — line 47; function; public/exported. No docstring.
- **`test_frozen_year_requires_explicit_permission() -> None`** — line 88; function; public/exported. No docstring.
- **`test_atomic_parquet_write_replaces_complete_file(tmp_path: Path) -> None`** — line 101; function; public/exported. No docstring.
- **`test_atomic_parquet_failure_preserves_existing_file(tmp_path: Path, monkeypatch) -> None`** — line 109; function; public/exported. No docstring.
- **`test_atomic_parquet_failure_preserves_existing_file.fail_write(*args, **kwargs) -> None`** — line 115; nested function; public/exported. No docstring.

### `biochar_app/tests/test_field_management_metadata.py`

- **`test_photo_gps_width_is_retained_as_diagnostic_only() -> None`** — line 14; function; public/exported. No docstring.
- **`test_capacity_zone_areas_use_nominal_strip_width() -> None`** — line 21; function; public/exported. No docstring.

### `biochar_app/tests/test_finalize_meter_photo_inventory.py`

- **`write_csv(path: Path, rows: list[dict[str, object]]) -> None`** — line 25; function; public/exported. No docstring.
- **`make_main(path: Path, *, conflicting_timestamp: bool=False) -> None`** — line 32; function; public/exported. No docstring.
- **`make_followup(path: Path) -> None`** — line 55; function; public/exported. No docstring.
- **`make_supplemental(path: Path) -> None`** — line 72; function; public/exported. No docstring.
- **`FinalizeInventoryTests.test_supplemental_review_imports_reading_and_non_meter_status(self) -> None`** — line 97; method; public/exported. No docstring.
- **`FinalizeInventoryTests.test_precedence_and_unique_selection(self) -> None`** — line 148; method; public/exported. No docstring.
- **`FinalizeInventoryTests.test_exact_timestamp_transfers_reviewed_reading_to_new_original(self) -> None`** — line 207; method; public/exported. No docstring.
- **`FinalizeInventoryTests.test_low_confidence_or_ambiguous_timestamp_is_not_transferred(self) -> None`** — line 251; method; public/exported. No docstring.
- **`FinalizeInventoryTests.test_exact_byte_duplicate_files_select_only_one_row(self) -> None`** — line 294; method; public/exported. No docstring.
- **`FinalizeInventoryTests.test_conflicting_readable_main_family_is_not_propagated(self) -> None`** — line 333; method; public/exported. No docstring.

### `biochar_app/tests/test_gateway_discovery.py`

- **`test_discover_address_selects_global_campbell_suffix(monkeypatch)`** — line 11; function; public/exported. No docstring.
- **`test_update_settings_host_changes_only_connection_host(tmp_path)`** — line 28; function; public/exported. No docstring.
- **`test_router_reboot_uses_asuswrt_reboot_form_once(monkeypatch)`** — line 39; function; public/exported. No docstring.

### `biochar_app/tests/test_generate_fertilizer_clean.py`

- **`fertilizer_data()`** — line 15; function; public/exported. No docstring.
- **`_rate(frame, year: int, strip: str, product: str) -> float`** — line 19; function; internal. No docstring.
- **`test_builds_recommendations_and_separate_field_activity_events(fertilizer_data) -> None`** — line 31; function; public/exported. No docstring.
- **`test_recalculates_product_rates_instead_of_using_bad_sheet_formulas(fertilizer_data) -> None`** — line 62; function; public/exported. No docstring.
- **`test_product_totals_use_strip_area(fertilizer_data) -> None`** — line 86; function; public/exported. No docstring.
- **`test_normalizes_product_aliases(source_name: str, canonical: str) -> None`** — line 106; function; public/exported. No docstring.
- **`test_build_and_install_fertilizer_writes_atomic_output(tmp_path) -> None`** — line 110; function; public/exported. No docstring.

### `biochar_app/tests/test_gseason_cache_warmer.py`

- **`test_verify_only_rejects_stale_cache_without_loading_data(monkeypatch)`** — line 9; function; public/exported. No docstring.
- **`test_verify_only_rejects_stale_cache_without_loading_data.forbidden(*args, **kwargs)`** — line 11; nested function; public/exported. No docstring.
- **`test_warmer_materializes_each_requested_filter_and_unit(monkeypatch) -> None`** — line 20; function; public/exported. No docstring.
- **`test_warmer_reuses_valid_entries_without_loading_source(monkeypatch) -> None`** — line 79; function; public/exported. No docstring.
- **`test_verify_cli_checks_all_years(monkeypatch, capsys)`** — line 106; function; public/exported. No docstring.
- **`test_verify_cli_checks_all_years.verify(**kwargs)`** — line 108; nested function; public/exported. No docstring.
- **`test_all_years_aggregates_computed_and_reused_entries(monkeypatch) -> None`** — line 116; function; public/exported. No docstring.
- **`test_main_runs_requested_year_and_prints_result(monkeypatch, capsys) -> None`** — line 140; function; public/exported. No docstring.

### `biochar_app/tests/test_gseason_materialized_cache.py`

- **`cache_arguments(tmp_path: Path, source: Path) -> dict`** — line 13; function; public/exported. No docstring.
- **`test_materialized_summary_is_reused_until_source_changes(tmp_path: Path) -> None`** — line 33; function; public/exported. No docstring.
- **`test_period_configuration_has_its_own_cache_entry(tmp_path: Path) -> None`** — line 48; function; public/exported. No docstring.
- **`test_transferred_cache_accepts_same_bytes_not_changed_bytes(tmp_path: Path) -> None`** — line 67; function; public/exported. No docstring.

### `biochar_app/tests/test_irrigation_cessation.py`

- **`test_profile_water_requires_all_nine_sensors() -> None`** — line 15; function; public/exported. No docstring.
- **`test_daily_profile_requires_72_complete_observations() -> None`** — line 30; function; public/exported. No docstring.
- **`test_pair_summary_keeps_storage_and_duration_questions_separate() -> None`** — line 45; function; public/exported. No docstring.

### `biochar_app/tests/test_irrigation_figure_cleanup_and_depth_context.py`

- **`FlowRateComparisonTests.test_large_boundary_difference_is_flagged(self) -> None`** — line 37; method; public/exported. No docstring.
- **`FlowRateComparisonTests.test_normal_boundary_variation_is_not_flagged(self) -> None`** — line 53; method; public/exported. No docstring.
- **`MultiLocationEventPlotTests.test_writes_constant_depth_plot_across_logger_positions(self) -> None`** — line 70; method; public/exported. No docstring.
- **`UnretainedWaterTests.test_complete_profile_reports_short_unretained_fields(self) -> None`** — line 120; method; public/exported. No docstring.
- **`UnretainedWaterTests.test_incomplete_profile_does_not_inflate_unretained_water(self) -> None`** — line 140; method; public/exported. No docstring.
- **`UnretainedWaterTests.test_unretained_water_does_not_require_bottom_arrival(self) -> None`** — line 156; method; public/exported. No docstring.
- **`UnretainedWaterTests.test_credible_bottom_arrival_enables_end_of_field_proxy(self) -> None`** — line 196; method; public/exported. No docstring.
- **`UnretainedWaterTests.test_pre_start_bottom_response_does_not_enable_proxy(self) -> None`** — line 238; method; public/exported. No docstring.
- **`HoldingCapacityYearStabilityTests.test_logger_positions_are_summarized_independently(self) -> None`** — line 280; method; public/exported. No docstring.
- **`HoldingCapacityYearStabilityTests.test_summary_includes_2023_and_quantifies_annual_variation(self) -> None`** — line 302; method; public/exported. No docstring.
- **`HoldingCapacityYearStabilityTests.test_annual_comparison_shows_difference_from_pooled_estimate(self) -> None`** — line 330; method; public/exported. No docstring.
- **`IrrigationFigureCleanupTests.test_failed_event_plot_compares_both_strips_and_three_loggers(self) -> None`** — line 357; method; public/exported. No docstring.
- **`IrrigationFigureCleanupTests.test_successful_build_removes_only_stale_year_figures(self) -> None`** — line 383; method; public/exported. No docstring.
- **`IrrigationFigureCleanupTests.test_failed_build_does_not_remove_stale_figures(self) -> None`** — line 410; method; public/exported. No docstring.
- **`ElevatedDepthContextTests.test_elevated_18in_baseline_is_context_not_order_override(self) -> None`** — line 433; method; public/exported. No docstring.
- **`ElevatedDepthContextTests.test_logger_position_order_classes_are_canonical(self) -> None`** — line 461; method; public/exported. No docstring.
- **`CombinedOutputTests.test_concat_drops_per_frame_all_na_columns_but_keeps_real_values(self) -> None`** — line 506; method; public/exported. No docstring.
- **`CombinedOutputTests.test_logger_order_summary_has_one_row_per_event(self) -> None`** — line 523; method; public/exported. No docstring.
- **`MatchedSensorTreatmentTests._event_results() -> pd.DataFrame`** — line 553; method; internal. No docstring.
- **`MatchedSensorTreatmentTests.test_matches_same_event_position_and_depth(self) -> None`** — line 588; method; public/exported. No docstring.
- **`MatchedSensorTreatmentTests.test_summary_reports_paired_effect_and_variability(self) -> None`** — line 600; method; public/exported. No docstring.

### `biochar_app/tests/test_lab_etl_builders.py`

- **`_add_sheet(workbook: Workbook, name: str, year: int, old_layout: bool=False) -> None`** — line 28; function; internal. No docstring.
- **`_add_activity_sheet(workbook: Workbook, dates_by_year: dict[int, list[datetime \| str \| None]]) -> None`** — line 48; function; internal. No docstring.
- **`LabEtlBuilderTests.test_biomass_preserves_history_and_adds_only_new_dates(self) -> None`** — line 71; method; public/exported. No docstring.
- **`LabEtlBuilderTests.test_field_activity_date_replaces_stale_biomass_heading(self) -> None`** — line 118; method; public/exported. No docstring.
- **`LabEtlBuilderTests.test_completed_biomass_event_requires_resolved_activity_date(self) -> None`** — line 151; method; public/exported. No docstring.
- **`LabEtlBuilderTests.test_2026_nir_file_uses_filename_sampling_date(self) -> None`** — line 181; method; public/exported. No docstring.
- **`LabEtlBuilderTests.test_ward_results_filename_uses_compact_sampling_date(self) -> None`** — line 204; method; public/exported. No docstring.
- **`LabEtlBuilderTests.test_nir_table_includes_latest_year_from_clean_master(self) -> None`** — line 227; method; public/exported. No docstring.

### `biochar_app/tests/test_new_year_rollover.py`

- **`NewYearRolloverTests.test_publication_targets_the_logger_years_present(self)`** — line 16; method; public/exported. No docstring.
- **`NewYearRolloverTests.test_etl_recovers_december_evening_from_the_next_utc_archive(self)`** — line 23; method; public/exported. No docstring.
- **`NewYearRolloverTests.test_two_year_publication_builds_both_years_before_restart(self)`** — line 43; method; public/exported. No docstring.
- **`NewYearRolloverTests.test_cache_checks_include_2027_only_after_data_arrives(self)`** — line 67; method; public/exported. No docstring.

### `biochar_app/tests/test_pakbus_archive.py`

- **`_download_rows() -> pd.DataFrame`** — line 24; function; internal. No docstring.
- **`_write_toa5(path: Path, rows: pd.DataFrame) -> None`** — line 39; function; internal. No docstring.
- **`test_promote_merges_and_deduplicates_accepted_rows(tmp_path: Path) -> None`** — line 54; function; public/exported. No docstring.
- **`test_rejected_run_cannot_be_promoted(tmp_path: Path) -> None`** — line 65; function; public/exported. No docstring.
- **`test_repair_rejected_run_creates_separate_accepted_artifact(tmp_path: Path) -> None`** — line 75; function; public/exported. No docstring.
- **`test_repair_rejected_run_creates_separate_accepted_artifact.station_rows(station: str, periods: int) -> pd.DataFrame`** — line 83; nested function; public/exported. No docstring.
- **`test_validate_archive_recovery_checks_immediate_neighbors(tmp_path: Path) -> None`** — line 129; function; public/exported. No docstring.
- **`test_validate_archive_recovery_checks_immediate_neighbors.row(record: int, minute: int) -> dict`** — line 132; nested function; public/exported. No docstring.
- **`test_archive_continuity_audit_emits_exact_recovery_plan(tmp_path: Path) -> None`** — line 177; function; public/exported. No docstring.
- **`test_candidate_continuity_is_checked_without_promoting(tmp_path: Path) -> None`** — line 217; function; public/exported. No docstring.
- **`test_window_plan_uses_record_before_recent_gap(tmp_path: Path) -> None`** — line 245; function; public/exported. No docstring.
- **`test_window_plan_keeps_minimum_and_blocks_unbounded_lookback(tmp_path: Path) -> None`** — line 282; function; public/exported. No docstring.
- **`test_compare_matches_pc400_with_rounding_tolerance(tmp_path: Path) -> None`** — line 314; function; public/exported. No docstring.
- **`test_compare_detects_value_mismatch(tmp_path: Path) -> None`** — line 334; function; public/exported. No docstring.

### `biochar_app/tests/test_pakbus_client.py`

- **`test_pakbus_config_has_explicit_router_and_leaf_addresses() -> None`** — line 31; function; public/exported. No docstring.
- **`test_resolve_logger_ids_preserves_order_and_removes_duplicates() -> None`** — line 37; function; public/exported. No docstring.
- **`test_resolve_logger_ids_rejects_router_and_unknown_station() -> None`** — line 41; function; public/exported. No docstring.
- **`test_compute_window_uses_requested_duration_and_timezone() -> None`** — line 48; function; public/exported. No docstring.
- **`test_resolve_window_preserves_fixed_utc_boundaries() -> None`** — line 54; function; public/exported. No docstring.
- **`test_preflight_does_not_load_legacy_transport(monkeypatch, capsys) -> None`** — line 74; function; public/exported. No docstring.
- **`test_decode_fixed_table1_response() -> None`** — line 96; function; public/exported. No docstring.
- **`test_fetch_window_continues_multi_fragment_table1_response() -> None`** — line 119; function; public/exported. No docstring.
- **`test_fetch_window_continues_multi_fragment_table1_response.response(first_record: int, times: list[datetime], more: bool) -> bytes`** — line 120; nested function; public/exported. No docstring.
- **`test_fetch_window_continues_multi_fragment_table1_response.FakePakbus.__init__(self) -> None`** — line 136; method; internal. No docstring.
- **`test_fetch_window_continues_multi_fragment_table1_response.FakePakbus.get_collectdata_cmd(self, _table, _signature, *, mode, p1, p2)`** — line 139; method; public/exported. No docstring.
- **`test_fetch_window_continues_multi_fragment_table1_response.FakeDevice.__init__(self) -> None`** — line 144; method; internal. No docstring.
- **`test_fetch_window_continues_multi_fragment_table1_response.FakeDevice.send_wait(self, _command)`** — line 151; method; public/exported. No docstring.
- **`test_fetch_window_collects_exact_explicit_record_range() -> None`** — line 170; function; public/exported. No docstring.
- **`test_fetch_window_collects_exact_explicit_record_range.response(first_record: int, count: int, more: bool) -> bytes`** — line 171; nested function; public/exported. No docstring.
- **`test_fetch_window_collects_exact_explicit_record_range.FakePakbus.__init__(self) -> None`** — line 193; method; internal. No docstring.
- **`test_fetch_window_collects_exact_explicit_record_range.FakePakbus.get_collectdata_cmd(self, _table, _signature, *, mode, p1, p2)`** — line 196; method; public/exported. No docstring.
- **`test_fetch_window_collects_exact_explicit_record_range.FakeDevice.__init__(self) -> None`** — line 201; method; internal. No docstring.
- **`test_fetch_window_collects_exact_explicit_record_range.FakeDevice.send_wait(self, _command)`** — line 208; method; public/exported. No docstring.
- **`test_fetch_window_rejects_incomplete_explicit_record_range() -> None`** — line 233; function; public/exported. No docstring.
- **`test_fetch_window_rejects_incomplete_explicit_record_range.FakePakbus.get_collectdata_cmd(*_args, **_kwargs)`** — line 247; method; public/exported. No docstring.
- **`test_fetch_window_rejects_incomplete_explicit_record_range.FakeDevice.send_wait(_command)`** — line 254; method; public/exported. No docstring.
- **`test_fetch_window_reports_oldest_record_when_requested_range_rolled_out() -> None`** — line 270; function; public/exported. No docstring.
- **`test_fetch_window_reports_oldest_record_when_requested_range_rolled_out.FakePakbus.get_collectdata_cmd(*_args, **_kwargs)`** — line 284; method; public/exported. No docstring.
- **`test_fetch_window_reports_oldest_record_when_requested_range_rolled_out.FakeDevice.send_wait(_command)`** — line 291; method; public/exported. No docstring.
- **`test_fetch_batch_does_not_retry_unavailable_record_range(monkeypatch) -> None`** — line 310; function; public/exported. No docstring.
- **`test_fetch_batch_does_not_retry_unavailable_record_range.fake_open_link(_host, _port, **_kwargs)`** — line 315; nested function; public/exported. No docstring.
- **`test_fetch_batch_does_not_retry_unavailable_record_range.fake_cr1000(_link, **_kwargs)`** — line 320; nested function; public/exported. No docstring.
- **`test_fetch_batch_does_not_retry_unavailable_record_range.unavailable(*_args, **_kwargs)`** — line 325; nested function; public/exported. No docstring.
- **`test_fetch_window_caps_initial_multi_day_request_at_safe_payload() -> None`** — line 354; function; public/exported. No docstring.
- **`test_fetch_window_caps_initial_multi_day_request_at_safe_payload.FakePakbus.__init__(self) -> None`** — line 356; method; internal. No docstring.
- **`test_fetch_window_caps_initial_multi_day_request_at_safe_payload.FakePakbus.get_collectdata_cmd(self, _table, _signature, *, mode, p1, p2)`** — line 359; method; public/exported. No docstring.
- **`test_fetch_window_caps_initial_multi_day_request_at_safe_payload.FakeDevice.__init__(self) -> None`** — line 364; method; internal. No docstring.
- **`test_fetch_window_caps_initial_multi_day_request_at_safe_payload.FakeDevice.send_wait(_command)`** — line 368; method; public/exported. No docstring.
- **`test_fetch_window_pages_backward_for_multi_day_request(caplog) -> None`** — line 383; function; public/exported. No docstring.
- **`test_fetch_window_pages_backward_for_multi_day_request.response(first_record: int, timestamp: datetime) -> bytes`** — line 384; nested function; public/exported. No docstring.
- **`test_fetch_window_pages_backward_for_multi_day_request.FakePakbus.__init__(self) -> None`** — line 397; method; internal. No docstring.
- **`test_fetch_window_pages_backward_for_multi_day_request.FakePakbus.get_collectdata_cmd(self, _table, _signature, *, mode, p1, p2)`** — line 400; method; public/exported. No docstring.
- **`test_fetch_window_pages_backward_for_multi_day_request.FakeDevice.__init__(self) -> None`** — line 405; method; internal. No docstring.
- **`test_fetch_window_pages_backward_for_multi_day_request.FakeDevice.send_wait(self, _command)`** — line 412; method; public/exported. No docstring.
- **`test_fetch_window_translates_missing_library_response_to_timeout(monkeypatch) -> None`** — line 438; function; public/exported. No docstring.
- **`test_fetch_window_translates_missing_library_response_to_timeout.FakePakbus.get_collectdata_cmd(*_args, **_kwargs)`** — line 447; method; public/exported. No docstring.
- **`test_fetch_window_translates_missing_library_response_to_timeout.FakeDevice.send_wait(_command)`** — line 454; method; public/exported. No docstring.
- **`test_fetch_window_translates_truncated_pakbus_frame_to_connection_error(monkeypatch) -> None`** — line 472; function; public/exported. No docstring.
- **`test_fetch_window_translates_truncated_pakbus_frame_to_connection_error.FakePakbus.get_collectdata_cmd(*_args, **_kwargs)`** — line 481; method; public/exported. No docstring.
- **`test_fetch_window_translates_truncated_pakbus_frame_to_connection_error.FakeDevice.send_wait(_command)`** — line 488; method; public/exported. No docstring.
- **`test_fetch_window_translates_missing_record_data_to_timeout(monkeypatch) -> None`** — line 503; function; public/exported. No docstring.
- **`test_fetch_window_translates_missing_record_data_to_timeout.FakePakbus.get_collectdata_cmd(*_args, **_kwargs)`** — line 510; method; public/exported. No docstring.
- **`test_fetch_window_translates_missing_record_data_to_timeout.FakeDevice.send_wait(_command)`** — line 517; method; public/exported. No docstring.
- **`test_fetch_window_retries_page_on_same_connection(monkeypatch, caplog) -> None`** — line 535; function; public/exported. No docstring.
- **`test_fetch_window_retries_page_on_same_connection.FakePakbus.__init__(self) -> None`** — line 539; method; internal. No docstring.
- **`test_fetch_window_retries_page_on_same_connection.FakePakbus.get_collectdata_cmd(self, _table, _signature, *, mode, p1, p2)`** — line 542; method; public/exported. No docstring.
- **`test_fetch_window_retries_page_on_same_connection.FakeDevice.__init__(self) -> None`** — line 558; method; internal. No docstring.
- **`test_fetch_window_retries_page_on_same_connection.FakeDevice.send_wait(self, _command)`** — line 565; method; public/exported. No docstring.
- **`test_fetch_batch_reopens_connection_and_retries_missing_response(monkeypatch) -> None`** — line 589; function; public/exported. No docstring.
- **`test_fetch_batch_reopens_connection_and_retries_missing_response.fake_open_link(_host, _port, **_kwargs)`** — line 595; nested function; public/exported. No docstring.
- **`test_fetch_batch_reopens_connection_and_retries_missing_response.fake_cr1000(link, **_kwargs)`** — line 600; nested function; public/exported. No docstring.
- **`test_fetch_batch_keeps_router_session_alive_for_leaf_handshake(monkeypatch) -> None`** — line 634; function; public/exported. No docstring.
- **`test_fetch_batch_keeps_router_session_alive_for_leaf_handshake.FakeDevice.gettime()`** — line 644; method; public/exported. No docstring.
- **`test_fetch_batch_keeps_router_session_alive_for_leaf_handshake.fake_cr1000(_link, **kwargs)`** — line 647; nested function; public/exported. No docstring.
- **`test_fetch_batch_retries_broken_pipe_with_fresh_connection(monkeypatch) -> None`** — line 669; function; public/exported. No docstring.
- **`test_fetch_batch_retries_broken_pipe_with_fresh_connection.fake_open_link(_host, _port, **_kwargs)`** — line 675; nested function; public/exported. No docstring.
- **`test_fetch_batch_retries_broken_pipe_with_fresh_connection.fake_cr1000(link, **kwargs)`** — line 680; nested function; public/exported. No docstring.
- **`test_fetch_batch_resumes_failed_page_with_preserved_records(monkeypatch, caplog) -> None`** — line 713; function; public/exported. No docstring.
- **`test_fetch_batch_resumes_failed_page_with_preserved_records.response(first_record: int, timestamp: datetime) -> bytes`** — line 718; nested function; public/exported. No docstring.
- **`test_fetch_batch_resumes_failed_page_with_preserved_records.FakePakbus.get_collectdata_cmd(_table, _signature, *, mode, p1, p2)`** — line 734; method; public/exported. No docstring.
- **`test_fetch_batch_resumes_failed_page_with_preserved_records.FakeDevice.__init__(self, actions)`** — line 741; method; internal. No docstring.
- **`test_fetch_batch_resumes_failed_page_with_preserved_records.FakeDevice.gettime()`** — line 745; method; public/exported. No docstring.
- **`test_fetch_batch_resumes_failed_page_with_preserved_records.FakeDevice.send_wait(self, _command)`** — line 748; method; public/exported. No docstring.
- **`test_fetch_batch_resumes_failed_page_with_preserved_records.fake_cr1000(_link, **kwargs)`** — line 766; nested function; public/exported. No docstring.
- **`test_hybrid_retry_moves_on_when_station_returns_no_records(monkeypatch, caplog)`** — line 814; function; public/exported. No docstring.
- **`test_hybrid_retry_moves_on_when_station_returns_no_records.connect(link, **kwargs)`** — line 819; nested function; public/exported. No docstring.
- **`test_fetch_batch_retries_delivery_failure(monkeypatch) -> None`** — line 836; function; public/exported. No docstring.
- **`test_fetch_batch_retries_delivery_failure.fake_open_link(_host, _port, **_kwargs)`** — line 842; nested function; public/exported. No docstring.
- **`test_fetch_batch_retries_delivery_failure.fake_cr1000(link, **kwargs)`** — line 850; nested function; public/exported. No docstring.
- **`test_fetch_isolated_stations_uses_new_process_and_pause(monkeypatch, tmp_path) -> None`** — line 884; function; public/exported. No docstring.
- **`test_fetch_isolated_stations_uses_new_process_and_pause.fake_run(command, check)`** — line 890; nested function; public/exported. No docstring.

### `biochar_app/tests/test_pakbus_network_preflight.py`

- **`test_ping_router_resolves_ddns_and_uses_bounded_icmp(monkeypatch)`** — line 17; function; public/exported. No docstring.
- **`test_ping_router_resolves_ddns_and_uses_bounded_icmp.run(command, **kwargs)`** — line 28; nested function; public/exported. No docstring.
- **`test_ping_router_prefers_reachable_ipv6_when_ddns_also_has_ipv4(monkeypatch)`** — line 45; function; public/exported. No docstring.
- **`test_ping_router_tries_another_resolved_address_after_no_reply(monkeypatch)`** — line 78; function; public/exported. No docstring.
- **`test_ping_router_tries_another_resolved_address_after_no_reply.run(command, **_kwargs)`** — line 92; nested function; public/exported. No docstring.
- **`_arguments(tmp_path, port_check, **overrides)`** — line 108; function; internal. No docstring.
- **`test_router_ping_is_first_and_healthy_path_never_contacts_router(monkeypatch, tmp_path)`** — line 139; function; public/exported. No docstring.
- **`test_failed_router_ping_stops_before_endpoint_without_reboot_authorization(tmp_path)`** — line 161; function; public/exported. No docstring.
- **`test_inconclusive_router_probe_never_triggers_reboot(monkeypatch, tmp_path)`** — line 178; function; public/exported. No docstring.
- **`test_router_recovery_before_final_ping_avoids_reboot(monkeypatch, tmp_path)`** — line 208; function; public/exported. No docstring.
- **`test_authorized_router_reboot_happens_before_endpoint_and_only_once(monkeypatch, tmp_path)`** — line 238; function; public/exported. No docstring.
- **`test_router_must_recover_before_any_endpoint_attempt(monkeypatch, tmp_path)`** — line 286; function; public/exported. No docstring.
- **`test_recent_reboot_attempt_blocks_another_reboot(monkeypatch, tmp_path)`** — line 309; function; public/exported. No docstring.
- **`test_invalid_cooldown_state_fails_closed(monkeypatch, tmp_path)`** — line 333; function; public/exported. No docstring.
- **`test_reboot_refuses_unverified_router_tls(monkeypatch, tmp_path)`** — line 360; function; public/exported. No docstring.
- **`test_endpoint_failure_can_rediscover_address_but_does_not_reboot(monkeypatch, tmp_path)`** — line 386; function; public/exported. No docstring.

### `biochar_app/tests/test_pakbus_transport.py`

- **`MemoryLink.__init__(self, data=b'')`** — line 19; method; internal. No docstring.
- **`MemoryLink.open(self)`** — line 24; method; public/exported. No docstring.
- **`MemoryLink.write(self, data)`** — line 27; method; public/exported. No docstring.
- **`MemoryLink.read(self, size)`** — line 30; method; public/exported. No docstring.
- **`MemoryLink.close(self)`** — line 35; method; public/exported. No docstring.
- **`test_actual_checksum_valid_finished_frame_requests_reconnection()`** — line 39; function; public/exported. No docstring.
- **`test_ready_control_is_skipped_before_application_packet(monkeypatch)`** — line 48; function; public/exported. No docstring.
- **`test_unrelated_finished_packet_is_not_our_session(monkeypatch)`** — line 56; function; public/exported. No docstring.
- **`test_genuinely_incomplete_application_packet_is_rejected(monkeypatch)`** — line 63; function; public/exported. No docstring.
- **`test_control_packet_flood_is_bounded(monkeypatch)`** — line 70; function; public/exported. No docstring.
- **`test_session_and_packet_destructors_do_not_touch_socket()`** — line 77; function; public/exported. No docstring.
- **`test_failed_handshake_does_not_reconnect_without_router(monkeypatch)`** — line 89; function; public/exported. No docstring.
- **`test_failed_handshake_does_not_reconnect_without_router.ping(device)`** — line 96; nested function; public/exported. No docstring.
- **`test_retry_retires_sessions_before_new_handshake(monkeypatch)`** — line 114; function; public/exported. No docstring.
- **`test_retry_retires_sessions_before_new_handshake.open_link(*args, **kwargs)`** — line 119; nested function; public/exported. No docstring.
- **`test_retry_retires_sessions_before_new_handshake.Session.__init__(self, link, **kwargs)`** — line 129; method; internal. No docstring.
- **`test_retry_retires_sessions_before_new_handshake.Session.gettime(self)`** — line 138; method; public/exported. No docstring.
- **`test_retry_retires_sessions_before_new_handshake.Session.bye(self)`** — line 141; method; public/exported. No docstring.
- **`test_retry_retires_sessions_before_new_handshake.fetch(device, *args)`** — line 145; nested function; public/exported. No docstring.

### `biochar_app/tests/test_plausible_range_audit.py`

- **`_frame() -> pd.DataFrame`** — line 10; function; internal. No docstring.
- **`test_audit_frame_counts_strict_threshold_exceedances() -> None`** — line 23; function; public/exported. No docstring.
- **`test_run_audit_summarizes_variables_across_years() -> None`** — line 41; function; public/exported. No docstring.
- **`test_write_audit_creates_csv_and_json(tmp_path) -> None`** — line 51; function; public/exported. No docstring.

### `biochar_app/tests/test_plot_builder_precipitation_bars.py`

- **`PrecipitationBarWidthTests.setUp(self) -> None`** — line 27; method; public/exported. No docstring.
- **`PrecipitationBarWidthTests.precipitation_width(self, granularity: str) -> int`** — line 37; method; public/exported. No docstring.
- **`PrecipitationBarWidthTests.test_right_axis_identifies_precipitation_and_units(self) -> None`** — line 48; method; public/exported. No docstring.
- **`PrecipitationBarWidthTests.test_15min_bar_uses_visible_three_hour_display_width(self) -> None`** — line 64; method; public/exported. No docstring.
- **`PrecipitationBarWidthTests.test_15minute_alias_uses_15min_width(self) -> None`** — line 70; method; public/exported. No docstring.
- **`PrecipitationBarWidthTests.test_hourly_bar_uses_one_hour_width(self) -> None`** — line 76; method; public/exported. No docstring.
- **`PrecipitationBarWidthTests.test_daily_bar_uses_half_day_width(self) -> None`** — line 82; method; public/exported. No docstring.
- **`PrecipitationBarWidthTests.test_zero_precipitation_rows_are_omitted_from_trace(self) -> None`** — line 88; method; public/exported. No docstring.
- **`ECHydrologyOverlayTests.irrigation_events(strip: str, _year: int) -> pd.DataFrame`** — line 112; method; public/exported. No docstring.
- **`ECHydrologyOverlayTests.test_raw_ec_includes_precipitation_and_irrigation(self, _mock_events) -> None`** — line 129; method; public/exported. No docstring.
- **`ECHydrologyOverlayTests.test_ec_ratio_distinguishes_the_two_irrigation_groups(self, _mock_events) -> None`** — line 182; method; public/exported. No docstring.
- **`ECHydrologyOverlayTests.test_finer_resolution_irrigation_marker_keeps_recorded_time(self, _mock_events) -> None`** — line 245; method; public/exported. No docstring.
- **`ECHydrologyOverlayTests.test_fertilization_marker_is_range_filtered_and_distinct(self, _mock_fertilizer) -> None`** — line 272; method; public/exported. No docstring.
- **`ECHydrologyOverlayTests.test_loader_excludes_recommendation_rows(self) -> None`** — line 304; method; public/exported. No docstring.
- **`ECHydrologyOverlayTests.test_standard_raw_and_ratio_ec_figures_omit_fertilization_marker(self) -> None`** — line 312; method; public/exported. No docstring.

### `biochar_app/tests/test_plot_builder_webgl.py`

- **`_raw_frame(row_count: int) -> pd.DataFrame`** — line 14; function; internal. No docstring.
- **`_figure(row_count: int) -> dict`** — line 26; function; internal. No docstring.
- **`test_large_time_series_use_webgl_without_dropping_points() -> None`** — line 42; function; public/exported. No docstring.
- **`test_small_time_series_keep_svg_scatter_traces() -> None`** — line 51; function; public/exported. No docstring.
- **`test_large_ratio_series_use_webgl_without_dropping_points() -> None`** — line 57; function; public/exported. No docstring.

### `biochar_app/tests/test_precipitation_retention.py`

- **`test_identifies_events_and_allows_one_dry_day() -> None`** — line 34; function; public/exported. No docstring.
- **`test_irrigation_overlap_uses_full_analysis_window() -> None`** — line 46; function; public/exported. No docstring.
- **`_logger_frame(*, minimum_temperature: float=40.0) -> pd.DataFrame`** — line 64; function; internal. No docstring.
- **`_event_frame() -> pd.DataFrame`** — line 78; function; internal. No docstring.
- **`test_uses_matching_logger_temperature_and_builds_profiles_and_pairs() -> None`** — line 87; function; public/exported. No docstring.
- **`test_freeze_flag_is_sensor_level_and_blocks_eligibility() -> None`** — line 103; function; public/exported. No docstring.
- **`test_remote_gauge_event_without_field_corroboration_is_excluded() -> None`** — line 114; function; public/exported. No docstring.
- **`test_cold_nonfreezing_events_are_corroborating_not_empirical_maxima() -> None`** — line 129; function; public/exported. No docstring.
- **`test_empirical_maxima_are_rounded_and_classified() -> None`** — line 139; function; public/exported. No docstring.
- **`test_combines_trustworthy_irrigation_and_precipitation_capacity() -> None`** — line 158; function; public/exported. No docstring.
- **`test_converts_three_depth_p90_profile_to_zone_water_volume() -> None`** — line 196; function; public/exported. No docstring.
- **`test_compares_irrigation_with_available_nine_sensor_storage() -> None`** — line 226; function; public/exported. No docstring.
- **`test_builds_retrospective_candidate_inspection_alert() -> None`** — line 267; function; public/exported. No docstring.
- **`test_bootstraps_only_matched_complete_three_depth_profiles() -> None`** — line 312; function; public/exported. No docstring.

### `biochar_app/tests/test_project_inventories.py`

- **`test_deployment_requirement_keys_are_unique() -> None`** — line 21; function; public/exported. No docstring.
- **`test_git_deployment_requirements_pass_preflight() -> None`** — line 28; function; public/exported. No docstring.
- **`test_documentation_catalog_contains_operational_guides() -> None`** — line 46; function; public/exported. No docstring.
- **`test_function_catalog_is_searchable_and_parseable() -> None`** — line 53; function; public/exported. No docstring.

### `biochar_app/tests/test_s3_s4_multiyear_water.py`

- **`_daily_rows(strip: str, position: str, values: list[tuple[float, float, float]]) -> pd.DataFrame`** — line 18; function; internal. No docstring.
- **`test_deep_dominance_summary_excludes_western_comparison_strips() -> None`** — line 38; function; public/exported. No docstring.
- **`test_unexplained_rise_screen_tracks_western_comparison_and_exclusions() -> None`** — line 52; function; public/exported. No docstring.
- **`test_episode_grouping_identifies_s4_first_s3_later() -> None`** — line 72; function; public/exported. No docstring.
- **`test_lateral_diagnostic_rejects_field_wide_pre_start_response() -> None`** — line 96; function; public/exported. No docstring.
- **`test_photo_availability_is_separate_from_exact_time_agreement() -> None`** — line 122; function; public/exported. No docstring.
- **`test_equal_applied_water_makes_residual_difference_negative_storage_difference() -> None`** — line 135; function; public/exported. No docstring.
- **`test_photo_source_uses_canonical_inventory_and_retains_unmatched_latest_photos() -> None`** — line 146; function; public/exported. No docstring.

### `biochar_app/tests/test_seasonal_comparison_zip.py`

- **`test_comparison_image_export_keeps_compact_notes_above_legend()`** — line 13; function; public/exported. No docstring.
- **`test_comparison_chart_selects_ratio_of_means_for_vwc()`** — line 52; function; public/exported. No docstring.
- **`test_seasonal_comparison_download_includes_csv_and_column_readme()`** — line 79; function; public/exported. No docstring.

### `biochar_app/tests/test_seasonal_controls_monthly_axis.py`

- **`test_monthly_axis_labels_every_month()`** — line 11; function; public/exported. No docstring.
- **`test_seasonal_mode_disables_dates_but_not_year()`** — line 18; function; public/exported. No docstring.

### `biochar_app/tests/test_seasonal_logger_slice.py`

- **`test_projected_slice_matches_full_custom_summary(tmp_path, monkeypatch, variable, depth)`** — line 11; function; public/exported. No docstring.
- **`test_projected_slice_matches_full_custom_summary.projected(path, **kwargs)`** — line 29; nested function; public/exported. No docstring.
- **`test_seasonal_route_does_not_retain_full_frames_or_parallelize_years()`** — line 43; function; public/exported. No docstring.

### `biochar_app/tests/test_seasonal_ratio_consistency.py`

- **`test_seasonal_bars_and_export_rows_match_comparison(num, den)`** — line 15; function; public/exported. No docstring.
- **`test_unavailable_seasonal_ratio_does_not_fall_back_to_mean_ratios(values)`** — line 42; function; public/exported. No docstring.
- **`test_detailed_browser_summary_uses_matched_ratio_and_coverage()`** — line 51; function; public/exported. No docstring.
- **`test_detailed_browser_summary_distinguishes_period_and_coverage_warnings()`** — line 77; function; public/exported. No docstring.

### `biochar_app/tests/test_september_irrigation_correction.py`

- **`test_september_correction_preserves_volume_and_source(date, monkeypatch)`** — line 8; function; public/exported. No docstring.
- **`test_september_correction_rejects_different_meter_readings()`** — line 30; function; public/exported. No docstring.

### `biochar_app/tests/test_shallow_layer_retention.py`

- **`test_shallow_water_requires_and_area_weights_all_three_positions() -> None`** — line 19; function; public/exported. No docstring.
- **`_event_row(*, strip: str, group: str, reference: float, rain: float, year: int=2026) -> dict[str, object]`** — line 44; function; internal. No docstring.
- **`test_matched_summary_reports_inches_and_gallons_per_acre() -> None`** — line 77; function; public/exported. No docstring.
- **`test_daily_season_requires_75_percent_simultaneous_coverage() -> None`** — line 110; function; public/exported. No docstring.
- **`test_interval_mean_requires_75_percent_complete_coverage() -> None`** — line 149; function; public/exported. No docstring.

### `biochar_app/tests/test_source_backup.py`

- **`test_source_backup_manifest_is_valid_and_scoped() -> None`** — line 21; function; public/exported. No docstring.
- **`test_source_backup_manifest_excludes_secrets_and_retired_sources() -> None`** — line 36; function; public/exported. No docstring.
- **`test_sync_command_is_deletion_free_and_preserves_relative_path() -> None`** — line 66; function; public/exported. No docstring.
- **`test_inventory_skips_excluded_files_and_symlinks(tmp_path: Path) -> None`** — line 80; function; public/exported. No docstring.
- **`test_missing_only_selection_never_includes_existing_keys(tmp_path: Path) -> None`** — line 106; function; public/exported. No docstring.
- **`test_conditional_put_cannot_replace_an_existing_object(tmp_path: Path) -> None`** — line 140; function; public/exported. No docstring.
- **`test_default_manifest_project_root_matches_repository() -> None`** — line 151; function; public/exported. No docstring.

### `biochar_app/tests/test_summary_downloads.py`

- **`test_seasonal_zip_has_descriptive_separated_files() -> None`** — line 13; function; public/exported. No docstring.

### `biochar_app/tests/test_trace_plot_layout.py`

- **`test_trace_plots_use_responsive_positioned_cards()`** — line 9; function; public/exported. No docstring.
- **`test_trace_plot_legend_clears_secondary_axis_and_pair_gap_is_compact()`** — line 25; function; public/exported. No docstring.

### `biochar_app/tests/test_update_master_workbook_snapshot.py`

- **`create_workbook(path: Path, sheet_names: tuple[str, ...]) -> None`** — line 55; function; public/exported. Create a small workbook containing exactly ``sheet_names``.
- **`MasterWorkbookSnapshotTests.test_onedrive_process_check_accepts_running_app(self, run_mock: Mock) -> None`** — line 80; method; public/exported. No docstring.
- **`MasterWorkbookSnapshotTests.test_onedrive_process_check_rejects_stopped_app(self, run_mock: Mock) -> None`** — line 104; method; public/exported. No docstring.
- **`MasterWorkbookSnapshotTests.test_onedrive_process_check_rejects_non_macos(self) -> None`** — line 121; method; public/exported. No docstring.
- **`MasterWorkbookSnapshotTests.test_validation_accepts_harmless_sheet_name_whitespace(self) -> None`** — line 125; method; public/exported. No docstring.
- **`MasterWorkbookSnapshotTests.test_validation_rejects_a_missing_required_sheet(self) -> None`** — line 150; method; public/exported. No docstring.
- **`MasterWorkbookSnapshotTests.test_validate_only_does_not_replace_destination(self) -> None`** — line 164; method; public/exported. No docstring.
- **`MasterWorkbookSnapshotTests.test_install_replaces_destination_with_identical_copy(self) -> None`** — line 192; method; public/exported. No docstring.

### `biochar_app/tests/test_usage_admin.py`

- **`_request(*, cookies: dict[str, str] \| None=None, admin_action: bool=False) -> Request`** — line 36; function; internal. No docstring.
- **`admin_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path`** — line 64; function; public/exported. No docstring.
- **`test_dashboard_authentication_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None`** — line 74; function; public/exported. No docstring.
- **`test_cancelled_dashboard_login_offers_a_fresh_retry() -> None`** — line 98; function; public/exported. No docstring.
- **`test_cancelled_api_login_remains_json() -> None`** — line 117; function; public/exported. No docstring.
- **`test_summary_and_csv_use_mountain_dates(admin_environment: Path) -> None`** — line 134; function; public/exported. No docstring.
- **`test_internal_browser_registration_sets_signed_cookie(admin_environment: Path) -> None`** — line 185; function; public/exported. No docstring.
- **`test_dashboard_template_contains_required_review_sections() -> None`** — line 208; function; public/exported. No docstring.

### `biochar_app/tests/test_usage_analytics.py`

- **`_record(db_path: Path, **values: object) -> None`** — line 26; function; internal. No docstring.
- **`test_mountain_date_handles_dst_boundary(tmp_path: Path) -> None`** — line 30; function; public/exported. No docstring.
- **`test_daily_and_cumulative_totals_exclude_internal_and_bots(tmp_path: Path) -> None`** — line 56; function; public/exported. No docstring.
- **`test_dimension_breakdowns_preserve_download_details(tmp_path: Path) -> None`** — line 151; function; public/exported. No docstring.
- **`test_exclusion_rules_are_explicit_and_internal_takes_precedence() -> None`** — line 210; function; public/exported. No docstring.
- **`test_session_hash_is_stable_without_storing_the_raw_token() -> None`** — line 224; function; public/exported. No docstring.
- **`test_invalid_events_are_rejected(tmp_path: Path) -> None`** — line 234; function; public/exported. No docstring.

### `biochar_app/tests/test_usage_routes.py`

- **`usage_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path`** — line 38; function; public/exported. No docstring.
- **`_request(path: str, *, method: str='GET', cookies: dict[str, str] \| None=None, user_agent: str='Mozilla/5.0 Safari/605.1.15') -> Request`** — line 46; function; internal. No docstring.
- **`_dispatch(request: Request, endpoint: Endpoint) -> Response`** — line 73; function; internal. No docstring.
- **`_ok_response(_request: Request) -> Response`** — line 78; async function; internal. No docstring.
- **`_session_cookie(response: Response) -> str`** — line 82; function; internal. No docstring.
- **`test_page_views_share_one_short_lived_anonymous_visit(usage_environment: Path) -> None`** — line 88; function; public/exported. No docstring.
- **`test_allowlisted_tab_event_is_recorded(usage_environment: Path) -> None`** — line 106; function; public/exported. No docstring.
- **`test_allowlisted_tab_event_is_recorded.endpoint(active_request: Request) -> Response`** — line 110; nested async function; public/exported. No docstring.
- **`test_internal_and_bot_requests_are_retained_but_excluded(usage_environment: Path) -> None`** — line 122; function; public/exported. No docstring.
- **`test_explicit_draft_download_records_version_and_format(usage_environment: Path, file_format: str) -> None`** — line 143; function; public/exported. No docstring.
- **`test_explicit_draft_download_records_version_and_format.endpoint(active_request: Request) -> Response`** — line 149; nested async function; public/exported. No docstring.
- **`test_active_bulk_route_records_manifest_dimensions(usage_environment: Path) -> None`** — line 162; function; public/exported. No docstring.
- **`test_active_bulk_route_records_manifest_dimensions.endpoint(active_request: Request) -> Response`** — line 170; nested async function; public/exported. No docstring.
- **`test_failed_bulk_request_is_recorded_separately(usage_environment: Path) -> None`** — line 201; function; public/exported. No docstring.
- **`test_failed_bulk_request_is_recorded_separately.endpoint(active_request: Request) -> Response`** — line 206; nested async function; public/exported. No docstring.
- **`test_retained_direct_download_path_preserves_underscore_dataset(usage_environment: Path) -> None`** — line 226; function; public/exported. No docstring.

## JavaScript

### `biochar_app/diagnostics/debug_plotly_layout.js`

- **`rect(sel)`** — line 18; function; internal. No JSDoc summary.

### `biochar_app/static/js/api_requests.js`

- **`capitalizeFirst(str)`** — line 39; function; internal. Simple helper to capitalize the first letter of a string.
- **`resolveUnitLabelStrict(labelEntry, unitSystem, fallback = "")`** — line 61; function; public/exported. Strict unit-aware label resolver. Accepts: - string - object like { us: "...", metric: "..." } Rules: - if object form is used, BOTH keys must exist - NO fallback to the other unit system - throws on invalid shape so we catch bugs early
- **`formatGseasonLabel(code, spec, prettyVarWithContext)`** — line 114; function; public/exported. Helper: format the accordion header title e.g. "Winter (Nov–Apr) — Volumetric Water Content (%)"
- **`fmtMonth(md)`** — line 126; function; internal. No JSDoc summary.
- **`fetchJson(url, init = {})`** — line 151; async function; public/exported. Fetch JSON with sensible defaults and clearer errors.
- **`generateSummaryTable(stats, variable, opts = {})`** — line 186; function; public/exported. Build a summary table from one of several supported summary-stat shapes.
- **`finish()`** — line 199; function; internal. No JSDoc summary.
- **`isPlainObject(v)`** — line 216; function; internal. No JSDoc summary.
- **`displayValue(v)`** — line 223; function; internal. No JSDoc summary.

### `biochar_app/static/js/config.js`

- **`fetchMarkdownFiles()`** — line 9; async function; public/exported. Fetch Markdown container-id → URL mapping from the backend. Source of truth is markdown_config.build_markdown_mapping() in Python.

### `biochar_app/static/js/control_panel.js`

- **`updateMainTraceControlState(traceOption)`** — line 34; function; internal. Keep both top-plot controls available. Current UI behavior: - "Top Plot grouped by" affects only how the TOP plot is grouped - Depth and Logger Location are both still meaningful selections overall because the ratio plot uses both selections So we no longer disable either control here.
- **`clearMainPlots()`** — line 59; function; internal. Clear stale plot output when an invalid date/filter cancels an update.
- **`initializeTraceOptionControls()`** — line 90; function; public/exported. Wire the main trace-option dropdown. We still react to changes so helper text / future logic can stay synced, but we no longer disable Depth or Logger Location.
- **`initializeUpdateButtons()`** — line 115; function; public/exported. Wire the "Update Plots" button. The Summary tab owns its update button so the expensive seasonal request cannot be registered twice.
- **`setupUnitToggleHandlers(initialUnitSystem)`** — line 152; function; public/exported. Configure the US/Metric toggle on both Main + Summary. Keeps them in sync and updates: - window.unitSystem - depth dropdown labels - plots - summary tables
- **`mirrorToggles(isMetric)`** — line 166; function; internal. No JSDoc summary.
- **`onToggleChange(event)`** — line 179; async function; internal. No JSDoc summary.
- **`triggerUpdates()`** — line 234; function; public/exported. Convenience helper used elsewhere to trigger both updates.
- **`getAllDropdownIds()`** — line 244; function; public/exported. The IDs we wait for before doing certain operations (like in waitForAllDropdowns).

### `biochar_app/static/js/custom_gseason.js`

- **`nextCustomPeriodCode(periods)`** — line 14; function; public/exported. Initialize the “Custom Season” editor.
- **`initCustomGseason(cfg)`** — line 21; function; public/exported. No JSDoc summary.
- **`markPending()`** — line 42; function; internal. No JSDoc summary.
- **`applySeasons()`** — line 45; function; internal. No JSDoc summary.
- **`realDate(s)`** — line 53; function; internal. No JSDoc summary.
- **`formatDateLabel(dateString)`** — line 82; function; internal. No JSDoc summary.
- **`updateSeasonalPeriodSummary()`** — line 94; function; internal. No JSDoc summary.
- **`initPeriodsData()`** — line 124; function; internal. No JSDoc summary.
- **`renderPeriods()`** — line 147; function; internal. No JSDoc summary.

### `biochar_app/static/js/debug_utils.js`

- **`debugLog(...args)`** — line 7; function; public/exported. No JSDoc summary.
- **`debugGroup(title, callback)`** — line 16; function; public/exported. No JSDoc summary.

### `biochar_app/static/js/deep_links.js`

- **`slugifyDeepLinkText(value)`** — line 91; function; public/exported. Convert visible heading text into the stable lowercase form used in URLs.
- **`makeDeepLinkAnchorId(paneId, headingText)`** — line 107; function; public/exported. No JSDoc summary.
- **`resolveTab(requested)`** — line 117; function; internal. No JSDoc summary.
- **`addHeadingAnchors(root)`** — line 137; function; public/exported. Add IDs to headings rendered from Markdown or JSON after the initial page load. Existing authored IDs are retained. Duplicate headings receive a deterministic numeric suffix.
- **`observeDynamicHeadings()`** — line 166; function; internal. No JSDoc summary.
- **`scrollToAnchorWhenAvailable(hash)`** — line 186; function; internal. Scroll to an anchor that may be created by an asynchronous table renderer.
- **`scrollIfPresent()`** — line 197; function; internal. No JSDoc summary.
- **`closeContainingDropdown(button)`** — line 225; function; internal. Bootstrap's tab handling marks the dropdown menu containing an active tab as shown. That is useful for some tab layouts, but leaves the website's navigation menu covering the newly opened page. Explicitly dismiss the containing navigation dropdown after its child tab becomes active.
- **`replaceAddressForTab(config)`** — line 250; function; internal. No JSDoc summary.
- **`initializeDeepLinks()`** — line 268; function; public/exported. Activate a tab requested by `?tab=...`, wait for an optional section hash, and keep the address bar synchronized with later tab selections.

### `biochar_app/static/js/downloads.js`

- **`downloadBrowserBlob(blob, filename)`** — line 19; function; internal. const downloadsWindow = /** @type {DownloadsWindow} */ (window);
- **`buildFilename(parts)`** — line 34; function; internal. No JSDoc summary.
- **`getFilenameFromContentDisposition(cd)`** — line 46; function; internal. No JSDoc summary.
- **`extFromContentType(ct)`** — line 68; function; internal. No JSDoc summary.
- **`postAndDownload(url, payload, fallbackFilename)`** — line 90; async function; internal. No JSDoc summary.
- **`downloadTraceData(kind = "all")`** — line 137; async function; public/exported. No JSDoc summary.
- **`downloadSummaryData(mode = "all")`** — line 204; async function; public/exported. No JSDoc summary.
- **`seasonalComparisonFilename(suffix, extension)`** — line 259; function; internal. No JSDoc summary.
- **`csvCell(value)`** — line 276; function; internal. No JSDoc summary.
- **`comparisonZip(files)`** — line 283; function; internal. No JSDoc summary.
- **`seasonalComparisonReadme(comparison, csvName)`** — line 336; function; internal. No JSDoc summary.
- **`downloadSeasonalComparisonData()`** — line 381; function; public/exported. No JSDoc summary.
- **`comparisonExportHeading({ heading, context, note }, width = 1600)`** — line 414; function; internal. No JSDoc summary.
- **`escape(text)`** — line 415; function; internal. No JSDoc summary.
- **`wrap(text, size)`** — line 416; function; internal. No JSDoc summary.
- **`downloadSeasonalComparisonPlot(chartType)`** — line 452; async function; public/exported. No JSDoc summary.
- **`initSummaryDownloadMenu()`** — line 557; function; public/exported. No JSDoc summary.
- **`buildPlotFilename({ plotType, format })`** — line 619; function; internal. No JSDoc summary.
- **`getVal(id, fallback = "")`** — line 625; function; internal. No JSDoc summary.
- **`downloadPlot(target = "raw", format = "png", sizeMode = "screen")`** — line 672; async function; public/exported. No JSDoc summary.
- **`normalizeBulkDataset(uiDatasetRaw)`** — line 801; function; internal. No JSDoc summary.
- **`isAllYearsDataset(normalizedDataset)`** — line 813; function; internal. No JSDoc summary.
- **`allYearsManifestKey(normalizedDataset)`** — line 821; function; internal. No JSDoc summary.
- **`normalizeResolution(raw)`** — line 829; function; internal. No JSDoc summary.
- **`getManifestEntries(manifest)`** — line 866; function; internal. No JSDoc summary.
- **`findEntryByKey(manifest, key)`** — line 878; function; internal. No JSDoc summary.
- **`findManifestKey(manifest, { dataset, year, granularity })`** — line 889; function; internal. No JSDoc summary.
- **`selectHasRealOptions(el)`** — line 922; function; internal. No JSDoc summary.
- **`hasDatasetFamily(manifest, dataset)`** — line 933; function; internal. No JSDoc summary.
- **`selectedBulkUnitSystem()`** — line 950; function; internal. No JSDoc summary.
- **`runBulkDownloadWithFeedback(btn, download, refreshState)`** — line 964; async function; internal. No JSDoc summary.
- **`initBulkDownloadTab()`** — line 1003; async function; public/exported. No JSDoc summary.
- **`selectedYear()`** — line 1027; function; internal. No JSDoc summary.
- **`selectedGranularity()`** — line 1034; function; internal. No JSDoc summary.
- **`setButtonState(btn, { visualEnabled, hardDisable = false })`** — line 1039; function; internal. No JSDoc summary.
- **`refreshEnabledState()`** — line 1105; function; internal. No JSDoc summary.

### `biochar_app/static/js/glossary.js`

- **`glossaryDisplayTerm(entry)`** — line 60; function; internal. No JSDoc summary.
- **`normalizeSearchText(value)`** — line 70; function; internal. No JSDoc summary.
- **`searchableEntryText(entry)`** — line 78; function; internal. No JSDoc summary.
- **`escapeRegex(value)`** — line 96; function; internal. No JSDoc summary.
- **`clearHighlights(root)`** — line 100; function; internal. No JSDoc summary.
- **`highlightMatches(root, query)`** — line 107; function; internal. No JSDoc summary.
- **`relatedTermsText(allEntries, relatedKeys)`** — line 135; function; internal. No JSDoc summary.
- **`setEntryVisible(container, show)`** — line 150; function; internal. No JSDoc summary.
- **`loadGlossaryData()`** — line 157; async function; public/exported. No JSDoc summary.
- **`renderGlossary()`** — line 175; async function; public/exported. No JSDoc summary.
- **`buildGlossaryLookup()`** — line 385; async function; public/exported. No JSDoc summary.
- **`applyGlossaryTooltips(root = document)`** — line 413; async function; public/exported. No JSDoc summary.

### `biochar_app/static/js/irrigation_entry.js`

- **`mustGet(id)`** — line 32; function; internal. No JSDoc summary.
- **`input(id)`** — line 42; function; internal. No JSDoc summary.
- **`textarea(id)`** — line 50; function; internal. No JSDoc summary.
- **`select(id)`** — line 58; function; internal. No JSDoc summary.
- **`pad2(n)`** — line 66; function; internal. No JSDoc summary.
- **`setInputValue(id, value)`** — line 75; function; internal. No JSDoc summary.
- **`getInputValue(id)`** — line 85; function; internal. No JSDoc summary.
- **`fillPhoneTime(prefix)`** — line 94; function; internal. No JSDoc summary.
- **`normalizeDateValue(raw)`** — line 117; function; internal. No JSDoc summary.
- **`getTimestampFromParts(prefix)`** — line 154; function; internal. No JSDoc summary.
- **`setStatus(msg, kind = "info")`** — line 181; function; internal. No JSDoc summary.
- **`selectedGroups()`** — line 190; function; internal. No JSDoc summary.
- **`selectedFlowAllocationFraction()`** — line 206; function; internal. No JSDoc summary.
- **`nullableNumber(value)`** — line 216; function; internal. No JSDoc summary.
- **`loadActiveEvents()`** — line 226; function; internal. No JSDoc summary.
- **`saveActiveEvents(events)`** — line 237; function; internal. No JSDoc summary.
- **`saveFormState()`** — line 244; function; internal. No JSDoc summary.
- **`restoreFormState()`** — line 272; function; internal. No JSDoc summary.
- **`postJson(endpoint, payload)`** — line 311; async function; internal. No JSDoc summary.
- **`refreshRecentEvents()`** — line 326; async function; internal. No JSDoc summary.
- **`updateFlowAllocationUI()`** — line 377; function; internal. No JSDoc summary.
- **`uploadPhotoIfPresent(eventId, photoType, fileInput)`** — line 408; async function; internal. No JSDoc summary.
- **`startIrrigation()`** — line 429; async function; internal. No JSDoc summary.
- **`finishIrrigation()`** — line 503; async function; internal. No JSDoc summary.
- **`exportIrrigationCleanCsv()`** — line 566; async function; internal. No JSDoc summary.
- **`attachAutosave()`** — line 598; function; internal. No JSDoc summary.
- **`init()`** — line 634; function; internal. No JSDoc summary.

### `biochar_app/static/js/main.js`

- **`hideBootLoading()`** — line 76; function; internal. Hide the initial boot/loading overlay if present. Kept local so main.js does not depend on a missing export.
- **`applyFilterLinkParameters(controlPrefix, dispatchChanges = false)`** — line 99; function; internal. Apply supported filter query parameters after a tab's dropdowns have been populated.
- **`applyMonitoringLinkParameters()`** — line 133; function; internal. Apply supported Continuous Monitoring query parameters. Change events keep the date range and other dependent controls synchronized with the linked year and time resolution.
- **`applySummaryLinkParameters()`** — line 146; function; internal. Apply supported Summary Statistics query parameters.
- **`wireTabRender({ href, tabId, paneId, renderFn, label })`** — line 173; function; internal. No JSDoc summary.

### `biochar_app/static/js/markdown.js`

- **`getMarkdownRenderer()`** — line 35; function; internal. No JSDoc summary.
- **`prettyNameFromContainerId(containerId)`** — line 54; function; internal. No JSDoc summary.
- **`loadMarkdownContent(containerId, markdownPath)`** — line 72; async function; public/exported. Fetch a Markdown file, render it to HTML, and inject into the container. Then, if MathJax is present, re-typeset that container so TeX equations render.

### `biochar_app/static/js/plot_utils.js`

- **`getPlotly()`** — line 26; function; internal. Return Plotly from the global window object. Kept as a helper so TypeScript stops complaining about the bare global.
- **`waitForAllDropdowns(ids)`** — line 74; async function; public/exported. Pause until each of the given dropdown IDs exists in the DOM and has been populated with at least one <option>.
- **`delay(ms)`** — line 79; function; internal. No JSDoc summary.
- **`syncZoom(sourceDiv, targetDiv, eventData)`** — line 111; function; internal. Apply the x-axis range from one plot to another.
- **`maybeAttachZoomSyncHandlers()`** — line 152; function; internal. Once both plots exist, attach relayout handlers in both directions.
- **`makeHandler(source, target, label)`** — line 163; function; internal. No JSDoc summary.
- **`measurePlotWidth(el)`** — line 188; function; internal. No JSDoc summary.
- **`getSharedPlotWidth(targetId, container)`** — line 205; function; internal. No JSDoc summary.
- **`computeRightGutterPx(containerOrGd, plotType, plotLayout = null, plotData = null)`** — line 238; function; public/exported. No JSDoc summary.
- **`chooseSharedLegendMode(targetId, rightGutterPx)`** — line 268; function; internal. Choose a single legend mode for the pair. plot-1 decides, plot-2 follows.
- **`applyResponsiveLegend(layout, rightGutterPx, targetId)`** — line 296; function; internal. Update legend placement based on gutter choice and shared pair mode.
- **`compactTracePairMargins(targetId, topMargin, bottomMargin, legendMode)`** — line 343; function; internal. Reduce only the facing margins between the paired trace plots. The raw plot keeps its generous top margin for irrigation labels, while the ratio plot keeps its normal bottom margin for date labels.
- **`computeResponsivePlotGeometry(rightGutterPx,   legendResponse,   baseHeight = FALLBACK_PLOT_HEIGHT,   baseBottomMargin = DEFAULT_BOTTOM_MARGIN)`** — line 369; function; internal. Calculate the responsive dimensions used by every plot layout path. Keeping this in one helper prevents initial render and resize behavior from drifting apart.
- **`syncPairGeometryFromRaw()`** — line 395; async function; internal. No JSDoc summary.
- **`fetchAndRenderPlot(plotType, plotDivId, filterSnapshot = null)`** — line 446; async function; public/exported. No JSDoc summary.
- **`refineGutter()`** — line 592; async function; internal. No JSDoc summary.
- **`relayoutOne(el, kind, targetIdForLegend, forceGutter = null, forceWidth = null)`** — line 672; async function; internal. No JSDoc summary.
- **`renderMainPlots()`** — line 770; async function; public/exported. No JSDoc summary.
- **`wireMainPlotZoomSync()`** — line 808; function; public/exported. Optional explicit hook for existing callers. The handlers are also attached automatically after both plots render.

### `biochar_app/static/js/plots.js`

- **`updatePlot(plotType, plotDivId)`** — line 25; async function; public/exported. No JSDoc summary.
- **`capitalize(s)`** — line 33; function; public/exported. No JSDoc summary.

### `biochar_app/static/js/report_pdf_viewer.js`

- **`updateControls()`** — line 33; function; internal. No JSDoc summary.
- **`scaleForWidth(baseWidth)`** — line 48; function; internal. No JSDoc summary.
- **`sizePageShell(state)`** — line 54; function; internal. No JSDoc summary.
- **`createPageState(number, baseViewport)`** — line 61; function; internal. No JSDoc summary.
- **`releasePage(number)`** — line 94; function; internal. No JSDoc summary.
- **`followInternalDestination(destination)`** — line 106; async function; internal. No JSDoc summary.
- **`renderAnnotations(page, viewport, annotationsElement)`** — line 117; async function; internal. No JSDoc summary.
- **`renderPage(number)`** — line 162; async function; internal. No JSDoc summary.
- **`refreshVisiblePages()`** — line 206; function; internal. No JSDoc summary.
- **`refreshLayout()`** — line 210; function; internal. No JSDoc summary.
- **`updateCurrentPageFromScroll()`** — line 223; function; internal. No JSDoc summary.
- **`goToPage(requestedPage, behavior = "smooth")`** — line 252; async function; internal. No JSDoc summary.
- **`createObservers()`** — line 266; function; internal. No JSDoc summary.

### `biochar_app/static/js/tab_biomass_field.js`

- **`renderBiomassFieldTables()`** — line 9; async function; public/exported. No JSDoc summary.

### `biochar_app/static/js/tab_nir.js`

- **`renderNirTables()`** — line 16; async function; public/exported. No JSDoc summary.

### `biochar_app/static/js/tab_soil.js`

- **`renderSoilTab({   containerId,   endpoint,   fallbackLabel,   subtitleText = "", })`** — line 20; async function; internal. No JSDoc summary.
- **`renderSoilChemTable()`** — line 88; async function; public/exported. No JSDoc summary.
- **`renderSoilBioTable()`** — line 96; async function; public/exported. No JSDoc summary.

### `biochar_app/static/js/tab_summary.js`

- **`capitalizeFirst(str)`** — line 36; function; internal. No JSDoc summary.
- **`isTemperatureVariable(variableKey)`** — line 45; function; internal. No JSDoc summary.
- **`resolveUnitLabelStrict(labelEntry, unitSystem, fallback)`** — line 55; function; internal. No JSDoc summary.
- **`getUnitSystemForSummary()`** — line 96; function; internal. No JSDoc summary.
- **`isPlainObject(v)`** — line 107; function; internal. No JSDoc summary.
- **`getDepthDisplayLabel(unitSystem)`** — line 119; function; internal. Convert depth dropdown value to a display label: - Assumes dropdown value is inches as a string like "6", "12", "18" - Uses the dropdown selected text if parsing fails
- **`buildSummaryTitle({ year, variable, strip, granularity, unitSystem })`** — line 139; function; internal. No JSDoc summary.
- **`prettifyStatsKeys(stats, variable, unitSystem)`** — line 165; function; internal. No JSDoc summary.
- **`getIncompletePeriodNotice(spec, anchorYear, today = new Date()`** — line 234; function; public/exported. Return a user-facing notice when a configured seasonal period is not complete. Seasonal periods that wrap across New Year are anchored to the year in which they end, matching the Custom Seasons editor.
- **`buildGseasonSummaryTableHTML(gseasonStats, variable, unitSystem, anchorYear, periodsRaw)`** — line 284; function; internal. No JSDoc summary.
- **`seasonPriority([code, spec])`** — line 293; function; internal. No JSDoc summary.
- **`normalizeFlatGseasonStats(stats)`** — line 307; function; internal. No JSDoc summary.
- **`escapeHTML(value)`** — line 394; function; internal. No JSDoc summary.
- **`formatNumber(value)`** — line 401; function; internal. No JSDoc summary.
- **`positionForKey(key)`** — line 406; function; internal. No JSDoc summary.
- **`renderRows(stats, rowAttributes = "")`** — line 413; function; internal. No JSDoc summary.
- **`escapeSummaryHTML(value)`** — line 545; function; internal. No JSDoc summary.
- **`comparisonRowsForPeriod(yearEntries, periodCode, variable)`** — line 554; function; internal. No JSDoc summary.
- **`setComparisonDownloadsAvailable(available, visible = true)`** — line 588; function; internal. No JSDoc summary.
- **`comparisonPartialNote(rows, yearEntries, periodCode, today = new Date()`** — line 597; function; public/exported. No JSDoc summary.
- **`comparisonChartHeading(heading, context, note, width = 640)`** — line 608; function; public/exported. No JSDoc summary.
- **`wrap(text, size)`** — line 609; function; internal. No JSDoc summary.
- **`renderMultiYearComparison(section, yearEntries, periods, variable, unitSystem, selectedCode, metadata = {})`** — line 648; async function; internal. No JSDoc summary.
- **`numberText(value)`** — line 653; function; internal. No JSDoc summary.
- **`coverageText(value)`** — line 656; function; internal. No JSDoc summary.
- **`yearStatus(year)`** — line 660; function; internal. No JSDoc summary.
- **`yearLabel(year)`** — line 726; function; internal. No JSDoc summary.
- **`ratioTrace(group, field, color)`** — line 787; function; internal. No JSDoc summary.
- **`defaultComparisonPeriod(periods)`** — line 869; function; public/exported. No JSDoc summary.
- **`appendMultiYearComparison(container, yearEntries, periods, variable, unitSystem, metadata = {})`** — line 875; function; internal. No JSDoc summary.
- **`render()`** — line 892; function; internal. No JSDoc summary.
- **`showSummaryStatus(text = "")`** — line 925; function; internal. No JSDoc summary.
- **`hideSummaryStatus()`** — line 935; function; internal. No JSDoc summary.
- **`getCustomPeriodsAnchorYear(fallbackYear)`** — line 942; function; internal. No JSDoc summary.
- **`multiYearComparisonCacheKey({ periods, periodsAnchorYear, variable, strip, depth, unitSystem })`** — line 952; function; internal. No JSDoc summary.
- **`relativeDate(value)`** — line 954; function; internal. No JSDoc summary.
- **`updateSummaryStatistics()`** — line 972; async function; public/exported. No JSDoc summary.
- **`initSummaryTab()`** — line 1295; function; public/exported. No JSDoc summary.

### `biochar_app/static/js/tab_ui.js`

- **`makeSetSectionTitle(titleText, subtitleText = "", variant = "nir")`** — line 18; function; public/exported. No JSDoc summary.
- **`renderLabContents(container)`** — line 55; function; public/exported. Link to the sections and tables the lab renderer actually produced.
- **`updateHeaderHeight()`** — line 85; function; internal. No JSDoc summary.

### `biochar_app/static/js/tables.js`

- **`isObject(x)`** — line 59; function; public/exported. No JSDoc summary.
- **`safeStr(v, fallback = "")`** — line 68; function; public/exported. No JSDoc summary.
- **`appendTextWithLinks(parentEl, text)`** — line 88; function; internal. Append a note string to a container, converting plain http(s) URLs into clickable <a> links WITHOUT using innerHTML (avoids XSS). Example: "Source: https://example.com/foo" => Source: [link]
- **`normalizeOneSet(s, idx = 0, totalSets = null)`** — line 131; function; internal. No JSDoc summary.
- **`normalizeKeyLabelItem(x)`** — line 159; function; internal. No JSDoc summary.
- **`normalizeKeyLabelList(arr)`** — line 190; function; internal. No JSDoc summary.
- **`normalizePayload(raw)`** — line 233; function; public/exported. normalizePayload supports BOTH: A) Standard multi-set: { title, sets: [ {key,label,periods,variables,rows,rowLabels,data,note/notes?}, ... ] } B) Legacy single-set: { title, periods, variables, rows, rowLabels, data, note/notes? } C) Legacy wrapper: { title, set: { ...single set... } }
- **`renderOneSetFromPayload(parentEl, setPayload)`** — line 301; function; public/exported. No JSDoc summary.
- **`escapeHtml(s)`** — line 366; function; internal. No JSDoc summary.
- **`formatBandRange(band)`** — line 379; function; internal. No JSDoc summary.
- **`openReferenceModal(variable)`** — line 399; function; internal. No JSDoc summary.
- **`buildTableForVariable(setPayload, variableKey, variableLabel, variableNote = "")`** — line 505; function; public/exported. No JSDoc summary.
- **`norm(s)`** — line 542; function; internal. No JSDoc summary.
- **`isRatioRowKey(rowKey)`** — line 548; function; internal. No JSDoc summary.
- **`looksNumeric(s)`** — line 564; function; internal. No JSDoc summary.
- **`formatValue(v, rowKey)`** — line 573; function; internal. No JSDoc summary.

### `biochar_app/static/js/ui_controls.js`

- **`applyDateRangeFromDefaults(year, granularity, dateRanges)`** — line 52; function; public/exported. Apply DATE_RANGES[year][granularity] to the main start/end date inputs. Falls back to year-wide dates only if no mapping exists.
- **`wireMainDateRangeListeners()`** — line 79; function; public/exported. Wire up listeners so changing year or granularity updates the main date inputs using DATE_RANGES.
- **`markUserEdited()`** — line 98; function; internal. No JSDoc summary.
- **`applyDefaults()`** — line 105; function; internal. No JSDoc summary.
- **`fetchDefaultsAndOptions()`** — line 133; async function; public/exported. 1) Fetch the JSON of defaults & options from your API.
- **`populateAllDropdowns(options)`** — line 186; function; public/exported. 2) Populate every <select> across both tabs using your mapping. We no longer sort — we respect the server’s order.
- **`populateDropdown(elementId,   values,   defaultValue,   labelMapping = {})`** — line 234; function; public/exported. Helper to fill a single <select> with <option>s.
- **`getSelectedFilters(tab)`** — line 273; function; public/exported. Collects all of the controls for the given tab, and if on the Main tab with granularity="gseason", also pulls in your custom-season rows.
- **`parseStrictDate(value)`** — line 315; function; internal. No JSDoc summary.
- **`getCustomSeasonPeriods()`** — line 410; function; public/exported. Read the current Custom Seasons editor rows in display order.
- **`validateCustomSeasonPeriods(periods)`** — line 440; function; public/exported. No JSDoc summary.
- **`parseIsoDateStrict(value)`** — line 441; function; internal. No JSDoc summary.
- **`updateDepthLabels(unitSystem)`** — line 490; function; public/exported. Update the depth dropdown labels on both tabs based on window.depthMapping and the current unit system.
- **`initializeMainDatepickers()`** — line 538; function; public/exported. Wire up the two main-tab date inputs. Uses DATE_RANGES if available; falls back to defaults.
- **`toIsoDate(value)`** — line 560; function; internal. No JSDoc summary.
- **`handleTraceOptionChange(event)`** — line 603; function; public/exported. Placeholder for traceOption logic (kept so imports don’t break).
- **`attachNativeDateInputGuards(startEl, endEl)`** — line 611; function; internal. No JSDoc summary.
- **`clearIfInvalid(el)`** — line 615; function; internal. No JSDoc summary.

### `biochar_app/static/js/ui_loading.js`

- **`ensurePositioned(el)`** — line 11; function; internal. Ensure the container has non-static positioning so an absolute overlay can be placed inside it safely.
- **`ensureMinHeight(el, px = 160)`** — line 29; function; internal. Ensure the container has a minimum height while loading so the overlay has visible space even before Plotly finishes rendering.
- **`showLoadingOverlay(container, label = "Loading")`** — line 48; function; public/exported. Show a loading overlay inside the given container.
- **`hideLoadingOverlay(container)`** — line 125; function; public/exported. Hide the loading overlay inside the given container and restore any temporary sizing/positioning adjustments.
- **`startLoadingDots(elId, baseText = "Loading")`** — line 154; function; public/exported. Start animated loading dots in a text element.
- **`stopLoadingDots(elId, finalText = "")`** — line 176; function; public/exported. Stop animated loading dots and optionally set final text.

### `biochar_app/static/js/ui_utils.js`

- **`getDropdownValue(id, parseAsInt = false)`** — line 9; function; public/exported. Return a select dropdown value by element id.
- **`showAlert(message)`** — line 24; function; public/exported. Show an alert to the user.
- **`getInputValue(id)`** — line 34; function; public/exported. Get the value of an input element by id.
- **`setInputValue(id, value)`** — line 44; function; public/exported. Set the value of an input element by id.
- **`getElementByIdSafe(id)`** — line 54; function; public/exported. Safely get any element by id.
- **`formatValue(value)`** — line 67; function; public/exported. Format a numeric value for display.
- **`isMobileDevice()`** — line 78; function; public/exported. Detect whether the current device is likely mobile.

### `biochar_app/static/js/usage_dashboard.js`

- **`textCell(value)`** — line 15; function; internal. No JSDoc summary.
- **`emptyRow(columns, label = "No activity in this period")`** — line 21; function; internal. No JSDoc summary.
- **`renderMetrics(containerId, values)`** — line 30; function; internal. No JSDoc summary.
- **`renderComparison(previous, selected)`** — line 47; function; internal. No JSDoc summary.
- **`renderTrend(rows)`** — line 66; function; internal. No JSDoc summary.
- **`renderFeatures(rows)`** — line 97; function; internal. No JSDoc summary.
- **`renderDownloads(rows)`** — line 111; function; internal. No JSDoc summary.
- **`renderExclusions(rows)`** — line 143; function; internal. No JSDoc summary.
- **`renderInternalStatus(data)`** — line 157; function; internal. No JSDoc summary.
- **`loadDashboard()`** — line 174; async function; internal. No JSDoc summary.
- **`updateInternalBrowser(method)`** — line 218; async function; internal. No JSDoc summary.

### `biochar_app/static/js/usage_tracking.js`

- **`sendFeatureEvent(eventName)`** — line 23; function; internal. No JSDoc summary.

### `biochar_app/templates/index.html`

- **`toggleDateControls()`** — line 1041; function; internal. No JSDoc summary.
- **`clearActive()`** — line 1061; function; internal. No JSDoc summary.
- **`getMainUnitSystem()`** — line 1087; function; internal. No JSDoc summary.
- **`downloadTraceBundleZip()`** — line 1092; async function; internal. No JSDoc summary.
- **`updateTraceHelp()`** — line 1187; function; internal. No JSDoc summary.
- **`updateFlowAllocationUI()`** — line 1215; function; internal. No JSDoc summary.
