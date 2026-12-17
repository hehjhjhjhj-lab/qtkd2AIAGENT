# DataPilot AI & DA301 Analytics Agent Workspace Rules

This repository is the unified **DataPilot AI v2.2 / v4.0 / v5.0** multi-agent analytics web platform, integrating **45 Universal & Galaxy Cinema BI/BA Skills** (`skills_catalog/registry_30_skills.json`), **12 Universal Analytic Skills + 9-Part Method Explainer** (`datapilot_universal_engine.py`), and **04 Core B2B Skills** (`agent_config.json`, Đề 09 Công ty Thành Công).

## 1. Repository Structure (Root)

- **Web Frontend & Serverless Entry:** `index.html`, `app.py`, `pyproject.toml`, `server_agent_nhom7.py`
- **Antigravity Workspace Skills (10 Suites):** `.agents/skills/*/SKILL.md` (registered via `.agents/skills.json`)
- **Skill Registry (45 skills, 7 agents):** `skills_catalog/registry_30_skills.json`
- **Đề 08 Galaxy Cinema Warehouse & Artifacts:** `de08_ket_qua/`
  - Analytical SQLite DB: `galaxy_cinema_agg.db`
  - Summary & Deep Q1–Q8 JSONs: `de08_summary.json`, `bg5_q1_q8_deep_analysis.json`, `bg4_forecast_evaluation.json`, `de08_review_evidence.json`, `de08_agent_30tests.json`
  - Reports & Slides: `DA301_De08_GalaxyCinema_BaoCao_DayDu_16Muc.md`, `DA301_De08_GalaxyCinema_BaoCao_DayDu_16Muc.docx`, `DA301_De08_GalaxyCinema_Slide_TrinhBay.pptx`
- **Đề 09 B2B Thành Công Raw Data (Read-Only, 12 files):** `du_lieu_goc/`
  - `source_A.csv` (24,000 rows), `source_B.csv` (24,480 rows), `units.csv`, `items.csv`, `parties.csv`, `events.csv`, `targets.csv`, `context.csv`, `replay_batch.csv`, `schema_mapping.json`, `manifest.json`, `DATA_DICTIONARY.md`
- **Core Python Engines:** `universal_orchestrator.py`, `datapilot_universal_engine.py`, `datapilot_rca_engine.py`, `datapilot_abfh_engine.py`, `datapilot_l3_proactive_engine.py`, `datapilot_tier23_engine.py`, `de08_agent_assistant.py`, `de08_galaxy_pipeline.py`, `qa_enterprise_engine.py`, `bi_reporting_agent.py`, `admin_platform_engine.py`, `agent_evaluator.py`.

## 2. Mandatory Guardrails & Analytical Standards

1. **Read-Only Raw Data:** Never overwrite or mutate original source files inside `du_lieu_goc/` or `de08_ket_qua/galaxy_cinema_agg.db`. Write runtime outputs to `outputs/` (ignored by `.gitignore`).
2. **100% Deterministic Sandbox Computation:** Never estimate or hallucinate numbers in prose. Execute all aggregations, KPIs, PVM decompositions, Pareto rankings, statistical tests, and forecasts via deterministic scripts (Python / SQLite / PowerShell Sandbox). Round VND currency consistently (`Decimal ROUND_HALF_UP`) and verify Control Totals (`diff = 0` against independent SQLite checks).
3. **Anti-Fan-out JOIN Guard:** Aggregate 1-to-many event/log tables (`events.csv`, F&B transactions) to `1 row per key` before joining onto transaction facts and assert post-join row count equals pre-join clean row count.
4. **Human-in-the-loop (HITL) & Scope Gates:**
   - **Gate 1 (Schema):** Halt if mandatory schema columns are missing.
   - **Gate 2 (Quarantine > 5.0%):** Require human review when quarantined error rows exceed `5.0%` of raw volume (e.g., Đề 09 `5.94%`). Never silently drop valid high-value business outliers.
   - **Gate 3 (Validation & Scope):** Respect `no_forecast_guardrail: true` when set; disclose missing cost inputs instead of fabricating ROI; block PII (`MB001`, phone, email), confidential distributor contracts, and private competitor data.

