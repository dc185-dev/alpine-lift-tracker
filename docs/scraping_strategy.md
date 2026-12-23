# **Alpine Ski Resort Lift & Piste Scraping Strategy**

# **1\. Project Goals & Core Questions to Answer**

The primary objective of this automated data pipeline is to ingest, standardize, and maintain multi-year operational reliability statistics across approximately 65–80 premier destination ski resorts in the European Alps. Trip planning decisions are frequently distorted by resort marketing claims, theoretical maximum piste kilometers, or static trail map footprints that fail to reflect actual winter operating conditions. By capturing empirical operational states, this system provides per-date statistical probabilities for trip risk assessment.

The database is built to resolve five core operational queries across specific calendar windows (e.g., February 28 through March 5):

* **Key Connector & Bottleneck Lift Reliability:** Measures the empirical probability that high-consequence connecting lifts operate on any given calendar date. Examples include the Auenfeldjet linking Warth–Schröcken to Lech–Zürs, the Urdenbahn connecting Arosa and Lenzerheide, or wind-exposed high-alpine links such as the Peak Walk / glacier access trams.  
* **High-Point & Signature Piste Availability:** Quantifies the historical operating percentage of signature, top-elevation descents (e.g., skiing down from Eggishorn in Aletsch Arena, the Mont-Fort sector in 4 Vallées, or high-altitude glacier runs) that are frequently decommissioned due to wind, thin coverage, or avalanche mitigations.  
* **Valley Run (Talabfahrt) Status:** Identifies historical operational status and elevation durability for descents returning to village baselines across early, peak, and late winter periods, distinguishing rideable groomed pistes from slush-compromised or closed tracks.  
* **Intraday Wind-Hold & Weather Sensitivity:** Tracks intraday temporal state transitions to identify which lift corridors open reliably at 09:00 but systematically suspend operations mid-day due to prevailing alpine ridge winds, thermal shifts, or storm tracking.  
* **Overall Terrain Percentage Open:** Aggregates real-time open lift counts and groomed piste kilometers against official resort maximums, mapping macroscopic terrain availability across multi-year seasonal cycles.

# **2\. Three-Tier Data Acquisition Strategy**

To bypass the engineering and maintenance overhead of building 80 bespoke scrapers, this architecture employs a three-tier hybrid pipeline that converges historical backfills, public aggregator datasets, and unified multi-resort provider adapters.

## **Tier A: Immediate Multi-Year Historical Backfill (Pre-2026 Seasons)**

Because granular per-lift public archives prior to 2026 do not exist systematically, the system leverages resort-level macro daily series combined with weather-correlated proxy modeling.

* **Skiresort.com (formerly Skiresort.info):** Implement a single extraction module targeting the historical snow report chart series (`max` timeframe) via each resort's `/snow-report/` endpoint.  
  * **Ingested Historical Metrics (10+ Seasons):** Daily timeseries encompassing Valley Run Open/Closed state, Open Lifts count, Open Slopes (km), Macro Resort Operating status, and Base/Mountain Snow Depths.  
* **Historical Weather Backfill (Wind-Hold Proxy Model):** Connect historical weather grids via the Open-Meteo API suite (incorporating MeteoSchweiz ICON-CH2 and GeoSphere Austria high-resolution reanalysis).  
  * **Attributes:** Hourly ridge-level wind velocity, maximum wind gusts, wind direction vectors, 0°C freezing level elevation, and 24-hour snowfall water equivalents.  
  * **Empirical Wind-Hold Projection:** By capturing empirical lift closures alongside ridge-level wind data during the live 2026/27 season (e.g., measuring exact shutdown gust velocities on the Auenfeldjet), the system calibrates individual aerodynamic thresholds per lift. These thresholds are retroactively mapped against 10–15 years of reanalysis data to extrapolate historical closure likelihoods.

## **Tier B: Zero-Scraper Open Feeds (2026/27 Season & Going Forward)**

Prior to invoking direct provider scrapers, the pipeline ingests two zero-credential, CC BY 4.0 open datasets providing pre-normalized telemetry across hundreds of resorts.

* [**LiftRadar API**](https://liftradar.eu/api)**:** Provides keyless, CORS-accessible static JSON feeds indexing over 900 resorts across 13 European territories, with an active Model Context Protocol (MCP) server at `https://liftradar.eu/mcp`.  
  * `GET https://liftradar.eu/json/index.json`: Master directory covering national designations, resort identifiers, status, open/total lift and slope counts, open kilometers, measured snow depth, avalanche danger levels, and conglomerate associations.  
  * `GET https://liftradar.eu/json/groups.json`: Topographical linkages (e.g., Les 3 Vallées) and multi-resort commercial alliances (e.g., Dolomiti Superski).  
  * `GET https://liftradar.eu/json/{country}/{id}.json`: Resort report with structural breakdowns of lifts by mechanical subtype and slopes categorized by technical grade.  
  * `GET https://liftradar.eu/history/{country}/{id}.json`: Rolling 365-day granular run history, logged continuously since October 24, 2026\.  
  * `GET https://liftradar.eu/history/{country}/{id}.lifts.json`: Experimental granular lift-state historical series (`id`, `ref`, `name`, `type`, `first_seen`, `last_seen`), initialized November 21, 2026\.  
  * *Deployment Function:* Establishes the authoritative master index of Alpine properties while securing immediate access to pre-logged late-2026 lift states.  
* [**open-piste**](https://open-piste.raed.dev/)**:** Free REST API (`/resorts`, `/resorts/:slug`, `/openapi.json`) generating daily Apache Parquet distribution snapshots encompassing 149 resorts (115 Alpine, focused heavily on France and border regions) and 2,269 lifts.  
  * Execution cadence: Polled 4 times daily at 05:00, 08:00, 14:00, and 21:00 UTC. Daily compilation exported at 00:30 UTC containing `lifts.parquet`, `pistes.parquet`, `weather.parquet`, `roads.parquet`, `resorts.parquet`, accompanied by `_SUCCESS` validation flags and `index.json`.  
  * Normalizes granular lift states (`open`, `scheduled`, `on hold`, `closed`), operating windows, and piste grooming/difficulty metadata.  
  * *Deployment Function:* Completely replaces custom Lumiplan web scrapers for French Alpine destinations.

## **Tier C: Direct Provider Adapters (Custom Daily Logger for Lifts \+ Pistes)**

To achieve fine-grained intraday wind-hold capture and comprehensive piste-level logging across non-French territories (Austria, Switzerland, and Italy), an adapter-based ingestion engine targets 4–5 foundational digital map engines:

* **Intermaps (`winter.intermaps.com`):** Serves interactive geographic maps for the majority of Austrian destinations, along with major Swiss and Italian properties. Ingestion targets internal Network XHR/Fetch JSON feeds rather than DOM elements, allowing a single parameterized client to ingest dozens of resorts by modifying the URI resort slug.  
* **Infosnow / MySwitzerland (`infosnow.ch`, `snow.myswitzerland.com`, `sisag.ch`, `green-solutions.info`):** Official Swiss federal and regional tourism clearinghouses aggregating lift, piste, and valley status via structured XML/JSON interfaces. Ingestion captures data via Infosnow API backends, SISAG feeds, and MySwitzerland structured endpoints.  
* **Open Data Hub South Tyrol (`tourism.api.opendatahub.com`):** Direct public REST JSON service (referencing the [Open Data Hub Dataset Browser](https://databrowser.opendatahub.com/dataset-overview/21bfb1f4-0274-45f0-8789-211955e95e20)) providing schema-defined coverage for Dolomiti Superski and provincial South Tyrol infrastructures, including lift coordinates, geometry, vertical profiles, and status flags.  
* **Lumiplan (Fallback / Direct French Option):** Reserved solely as an ad-hoc fallback if polling frequencies outside `open-piste`'s 4x/day Parquet snapshots are needed.  
* **Feratel / AlpineBits / Custom Regional JSON:** Dedicated parsers extracting live data for discrete Austrian collectives (e.g., Ski amadé) and autonomous Italian/Swiss domains via internal JSON endpoints.

# **3\. What Information to Collect (Data Model & Schema)**

The storage architecture implements a normalized two-tier hierarchy distinguishing macro commercial designations (destinations) from discrete geographical networks (sectors).

```
Destinations (1) ───< Sectors (N) ───< Entities [Lifts & Pistes] (N)
                           │
                           └───< Daily Snapshots (N)
```

## **A. Static Registry Tables**

### **Destination Registry (`destinations`)**

* `destination_id` (PK, string, e.g., `"ski_arlberg"`, `"zermatt"`)  
* `name` (string)  
* `country` (ISO-3166-1 alpha-2)  
* `region` (string, e.g., `"Tyrol"`, `"Valais"`)  
* `total_piste_km_claimed` (float)  
* `base_elev_m` (integer)  
* `top_elev_m` (integer)  
* `pass_type` (enum: `'linked'`, `'valley_pass'`)  
* `airport_hub` (string, e.g., `"Zurich"`, `"Innsbruck"`, `"Geneva"`, `"Milan"`)

### **Sector Registry (`sectors`)**

* `sector_id` (PK, string, e.g., `"arlberg_warth_schroecken"`)  
* `destination_id` (FK, string)  
* `sector_name` (string)  
* `provider` (enum: `'intermaps'`, `'open_piste'`, `'infosnow'`, `'myswitzerland'`, `'opendatahub'`, `'lumiplan'`, `'custom'`)  
* `endpoint_slug_or_url` (string)  
* `skiresort_com_slug` (string)  
* `liftradar_id` (string)  
* `priority_tier` (enum: `'core'`, `'secondary'`)

### **Entity Metadata Registry (`entities`)**

* `entity_id` (PK, string, compound deterministic hash or stable upstream key)  
* `sector_id` (FK, string)  
* `entity_type` (enum: `'lift'`, `'piste'`)  
* `name` (string)  
* `official_number_ref` (string, nullable)  
* `subtype` (string: lifts `['gondola', 'chairlift', 'tram', 'drag', 'funicular', 'carpet']`; pistes `['green', 'blue', 'red', 'black', 'ski_route']`)  
* `is_valley_run` (boolean)  
* `is_connector` (boolean, manually tagged for strategic links)  
* `is_highpoint` (boolean, manually tagged for summit-access runs)  
* `bottom_elev_m` (integer, nullable)  
* `top_elev_m` (integer, nullable)  
* `length_m` (integer, nullable)  
* `scheduled_open_time` (time, nullable)  
* `scheduled_close_time` (time, nullable)

## **B. Time-Series Snapshot Table (`daily_status_snapshots`)**

Snapshots are written as append-only Parquet datasets partitioned along `season={YYYY-YY}/month={MM}/`. Across roughly 100 sectors tracking \~10,000 infrastructure entities, a full winter season across three daily polls stores in a compressed footprint of under 50 MB.

* `snapshot_utc` (timestamp without timezone, ISO-8601)  
* `local_date` (date, `Europe/Zurich` or CET zone)  
* `poll_slot` (enum: `'morning_1000'`, `'midday_1230'`, `'afternoon_1500'`)  
* `sector_id` (FK, string)  
* `entity_id` (FK, string)  
* `entity_type` (enum: `'lift'`, `'piste'`)  
* `raw_status` (string, verbatim response string from upstream)  
* `normalized_status` (enum: `'open'`, `'closed'`, `'wind_hold'`, `'scheduled'`, `'preparation'`, `'unknown'`)  
* `groomed` (boolean, nullable, true if piste grooming is indicated)  
* `note_or_reason` (string, nullable, captures explicit meteorological or operational causes)

## **C. Resort-Level Daily Summary & Weather Table (`daily_resort_metrics`)**

Aggregated daily record joined against surface and atmospheric modeling.

* `local_date` (date)  
* `sector_id` (FK, string)  
* `lifts_open` (integer)  
* `lifts_total` (integer)  
* `pistes_open_km` (float)  
* `pistes_total_km` (float)  
* `valley_runs_open` (integer)  
* `valley_runs_total` (integer)  
* `valley_run_status` (enum: `'open'`, `'partial'`, `'closed'`)  
* `snow_base_cm` (integer)  
* `snow_mountain_cm` (integer)  
* `fresh_snow_24h_cm` (integer)  
* `avalanche_level` (smallint, 1–5 scale)  
* `ridge_wind_max_kmh` (float, Open-Meteo join)  
* `ridge_gust_max_kmh` (float, Open-Meteo join)  
* `wind_dir_deg` (integer, Open-Meteo join)  
* `temp_top_c` (float, Open-Meteo join)  
* `freezing_level_m` (integer, Open-Meteo join)

# **4\. Polling Schedule, Anti-Fragility & Analytics Pipeline**

## **Polling Cadence (CET/CEST, Active Nov 15 – Apr 30\)**

* **10:00 CET (Morning Ingestion):** Captures post-startup baseline configurations. Many alpine connectors exhibit delayed openings (e.g., the Auenfeldjet commences at 09:15 CET, whereas local lifts open at 08:30 CET). An early morning run (e.g., 08:30) introduces widespread false negatives on critical interconnects.  
* **12:30 CET (Peak Midday Ingestion):** Evaluates stable operational capacity. This window captures late clearances following delayed avalanche blasting along with early midday suspensions induced by thermal winds or inbound weather fronts.  
* **15:00 CET (Afternoon Ingestion):** Identifies premature shutdowns driven by sustained afternoon storm developments prior to the standard 16:00–16:30 end-of-day closure sequence.

## **Orchestration & Infrastructure Architecture**

The pipeline runs via scheduled GitHub Actions cron runners (utilizing free core-minute allowances) or dedicated local lightweight cron jobs, writing direct output partitions to Cloudflare R2 object storage, private repositories, or an internal DuckDB instance.

```
                  ┌──────────────────────┐
                  │ GitHub Actions Cron  │
                  │ (10:00, 12:30, 15:00)│
                  └──────────┬───────────┘
                             │
     ┌───────────────────────┼────────────────────────┐
     ▼                       ▼                        ▼
┌──────────────┐    ┌─────────────────┐    ┌────────────────────┐
│  Tier B:     │    │  Tier C:        │    │  Tier C:           │
│  open-piste  │    │  Intermaps API  │    │  Open Data Hub /   │
│  Parquet Sync│    │  JSON Client    │    │  Infosnow Adapters │
└──────┬───────┘    └────────┬────────┘    └─────────┬──────────┘
       │                     │                       │
       └────────────────► Data Normalizer ◄──────────┘
                             │
                             ▼
                  ┌──────────────────────┐
                  │ Partitioned Parquet  │
                  │   R2 / S3 / DuckDB   │
                  └──────────┬───────────┘
                             │
                             ▼
                  ┌──────────────────────┐
                  │ Polars/DuckDB Views  │
                  │ Reliability Analytics│
                  └──────────────────────┘
```

## **Scraping Protocol & Hygiene**

* **Caching Compliance:** Transmit and preserve HTTP `ETag` and `If-Modified-Since` headers on all provider operations (explicitly mandated by LiftRadar static infrastructure).  
* **Connection Throttling:** Enforce a hard ceiling of 2–3 requests per second per provider domain with backoff curves to prevent IP-level rate-limiting.  
* **Identification:** Maintain a descriptive `User-Agent` detailing the project identity and operational contact information.  
* **Failure Handling:** HTTP timeouts or parse errors are isolated per sector; failed requests are logged without overriding earlier valid runs. A daily summary log tracks operational health, the presence of the `_SUCCESS` flag, and aggregate error counts.

## **Derived Analytical Metrics (DuckDB / Polars SQL Views)**

```
-- Metric 1: Core Lift/Piste Open Probability by Calendar Week
CREATE VIEW open_probability_by_week AS
SELECT 
    entity_id,
    EXTRACT(week FROM local_date) AS iso_week,
    COUNT(*) FILTER (WHERE normalized_status = 'open' AND poll_slot IN ('morning_1000', 'midday_1230')) * 1.0 
    / COUNT(*) AS open_probability
FROM daily_status_snapshots
GROUP BY entity_id, iso_week;

-- Metric 2: Intraday Wind-Hold Incident Rate
CREATE VIEW wind_hold_rate AS
WITH morning_states AS (
    SELECT local_date, entity_id, normalized_status AS status_am
    FROM daily_status_snapshots
    WHERE poll_slot = 'morning_1000'
),
afternoon_states AS (
    SELECT local_date, entity_id, normalized_status AS status_pm
    FROM daily_status_snapshots
    WHERE poll_slot IN ('midday_1230', 'afternoon_1500')
)
SELECT 
    m.entity_id,
    COUNT(*) FILTER (WHERE m.status_am = 'open' AND a.status_pm IN ('wind_hold', 'closed')) * 1.0
    / COUNT(*) FILTER (WHERE m.status_am = 'open') AS intraday_hold_frequency
FROM morning_states m
JOIN afternoon_states a ON m.local_date = a.local_date AND m.entity_id = a.entity_id
GROUP BY m.entity_id;

-- Metric 3: Multi-Year Valley Run Operating Probability
CREATE VIEW valley_run_open_rate AS
SELECT 
    destination_id,
    EXTRACT(week FROM local_date) AS iso_week,
    AVG(CASE WHEN valley_run_status = 'open' THEN 1.0 ELSE 0.0 END) as valley_run_open_rate
FROM daily_resort_metrics
GROUP BY destination_id, iso_week;
```

# **5\. Relevant Alpine Destination Ski Resorts & Map Backends**

*Backend Verification Note:* Systems cataloged as **Verified** have been confirmed directly against active operational JSON/API schemas (`winter.intermaps.com`, `lumiplan.com`, `open-piste.raed.dev`, `infosnow.ch`, `opendatahub.com`). Targets classified as **Likely / Verify XHR** match the prevailing software footprint of the operating entity (e.g., Intermaps/iSKI or regional tourism setups) and should be confirmed via browser network telemetry upon onboarding.

## **Austria (22 Destinations)**

| Destination | Approx. Pistes | Primary Map / Live Backend | Notes & Slug / Feed Hints |
| :---- | :---- | :---- | :---- |
| **Ski Arlberg** (St. Anton, Lech–Zürs, Warth–Schröcken) | \~300 km (linked) | **Intermaps (Verified)** | Endpoint: `winter.intermaps.com/skiarlberg`; critical Auenfeldjet connector; mirrored in LiftRadar. |
| **SkiWelt Wilder Kaiser – Brixental** | \~275–284 km (linked) | **Intermaps (Likely / Verify XHR)** | Major Tyrolean hub; verify via `winter.intermaps.com` and LiftRadar directory. |
| **Skicircus Saalbach Hinterglemm Leogang Fieberbrunn** | \~270 km (linked) | **Intermaps (Likely / Verify XHR)** | Interlinked with Zell am See via zellamseeXpress; cross-check Intermaps/LiftRadar. |
| **Ischgl – Samnaun (Silvretta Arena)** | \~239 km (linked, AT/CH) | **Intermaps (Verified)** | Endpoint: `winter.intermaps.com/silvretta_arena`; monitor Swiss border connectors. |
| **Kitzbühel – Kirchberg (KitzSki)** | \~188–233 km (linked) | **Intermaps (Likely / Verify XHR)** | Query Intermaps / KitzSki live JSON endpoints; confirm via LiftRadar. |
| **Serfaus – Fiss – Ladis** | \~214 km (linked) | **Intermaps (Likely / Verify XHR)** | High-altitude plateau; confirm Intermaps slug via network capture. |
| **Zillertal Arena** (Zell–Gerlos–Königsleiten) | \~150 km (linked) | **Intermaps (Likely / Verify XHR)** | Integral component of Zillertal Superskipass (544 km regional total). |
| **Mayrhofen – Hippach (Penken / Ahorn)** | \~142 km (linked) | **Feratel / Intermaps (Verify XHR)** | Blend of Feratel municipal data and interactive map XHR calls. |
| **Sölden** | \~144 km (linked \+ 2 glaciers) | **Intermaps (Verified)** | Endpoint: `winter.intermaps.com/soelden`; primary snow reliability benchmark. |
| **Silvretta Montafon** | \~140 km (linked: Hochjoch \+ Nova) | **Intermaps (Likely / Verify XHR)** | Vorarlberg focus area proximate to Zurich; cross-reference LiftRadar. |
| **Schladming – Dachstein (4-Berge-Skischaukel)** | \~123 km (linked) | **Ski amadé / Feratel / RealityMaps (Verify XHR)** | Core Ski amadé property; inspect Ski amadé API, AlpineBits, or LiftRadar. |
| **Snow Space Salzburg** (Flachau – Wagrain – St. Johann) | \~120–210 km (linked w/ Zauchensee) | **Ski amadé / Feratel (Verify XHR)** | Interconnected via Panorama Link gondola; inspect Ski amadé JSON feeds. |
| **Hochzillertal – Hochfügen** | \~90–100 km (linked) | **Intermaps (Likely / Verify XHR)** | Lower Zillertal; confirm Intermaps endpoint configuration. |
| **Obergurgl – Hochgurgl (Gurgl)** | \~112 km (linked) | **Intermaps (Likely / Verify XHR)** | High-elevation Ötztal terminal destination; strong wind sensitivity. |
| **Damüls – Mellau** | \~109 km (linked) | **Intermaps (Likely / Verify XHR)** | High microclimate precipitation basin in Bregenzerwald. |
| **Obertauern** | \~100 km (linked) | **Intermaps (Likely / Verify XHR)** | High-altitude bowl; baseline snow depths ensure valley run availability. |
| **Ski Juwel Alpbachtal Wildschönau** | \~98–113 km (linked) | **Intermaps (Likely / Verify XHR)** | Interconnected valley network; inspect active Intermaps slug. |
| **Zell am See – Kaprun (Schmittenhöhe \+ Kitzsteinhorn)** | \~138 km (2 sectors: 77 \+ 61 km) | **Intermaps (Likely / Verify XHR)** | Divide into two operational sectors: Schmittenhöhe and Kitzsteinhorn Glacier. |
| **Stubai Glacier (Stubaier Gletscher)** | \~65 km (glacier) | **Intermaps (Verified)** | Endpoint verified via Intermaps; primary early/late seasonal anchor. |
| **Hintertux Glacier** | \~60 km (year-round glacier) | **Intermaps / Custom (Verify XHR)** | High altitude year-round setup; track `liftradar.eu/json/at/hintertux.json`. |
| **Nassfeld (Carinthia)** | \~110 km (linked) | **Intermaps (Likely / Verify XHR)** | Distinct Southern Alpine weather patterns; confirm Intermaps slug. |
| **Hochkönig / Gastein (Ski amadé)** | \~120 km / \~87 km | **Ski amadé / Feratel (Verify XHR)** | Ski amadé affiliates; shared regional API infrastructure. |

## **Switzerland (17 Destinations)**

*Note:* Swiss resorts report standardized infrastructure status to **MySwitzerland (`snow.myswitzerland.com`)** via **Infosnow (`infosnow.ch`)**, **SISAG (`sisag.ch`)**, or **Green Solutions (`green-solutions.info`)**.

| Destination | Approx. Pistes | Primary Map / Live Backend | Notes & Slug / Feed Hints |
| :---- | :---- | :---- | :---- |
| **4 Vallées** (Verbier – Nendaz – Veysonnaz – Thyon) | \~412 km (linked) | **Infosnow / MySwitzerland (Verified)** | Verified on `infosnow.ch` via MySwitzerland endpoint `verbier-132`; track Mont-Fort. |
| **Zermatt – Cervinia – Valtournenche** | \~360 km (linked, CH/IT) | **Infosnow / Custom (Matterhorn Paradise) (Verify XHR)** | Key connector: Theodulpass / Klein Matterhorn international border tram. |
| **St. Moritz / Engadin** (Corviglia, Corvatsch, Diavolezza) | \~350 km (valley pass, 3 sectors) | **Green Solutions / MySwitzerland (Verified)** | Corviglia verified on `green-solutions.info`; partition Corviglia, Corvatsch, Diavolezza. |
| **Davos Klosters** (Parsenn, Jakobshorn, Madrisa, Rinerhorn) | \~255–300 km (valley pass) | **Intermaps (Verified)** | Endpoint: `winter.intermaps.com/davos/swiss`; track Parsenn and Jakobshorn. |
| **Arosa Lenzerheide** | \~225 km (linked) | **Intermaps \+ Infosnow/MySwitzerland (Verified)** | Endpoint: `winter.intermaps.com/lenzerheide`; Urdenbahn is primary wind bottleneck. |
| **Flims Laax Falera** | \~224 km (linked) | **Inside Labs / Infosnow / MySwitzerland (Verify XHR)** | High-alpine Vorab glacier tracking; monitor LAAX platform and MySwitzerland feeds. |
| **Jungfrau Region** (Grindelwald–Wengen, First, Mürren) | \~206 km (valley pass, 3 sectors) | **Infosnow / Custom / MySwitzerland (Verify XHR)** | Kleine Scheidegg–Männlichen is primary connected network (\~102 km). |
| **Adelboden – Lenk** | \~205 km (region, \~86–100 km core) | **Infosnow / MySwitzerland (Verified)** | Verified via `snow.myswitzerland.com/schneebericht/adelboden-102/`. |
| **Gstaad** (Glacier 3000 \+ sectors) | \~200 km (valley pass) | **Intermaps \+ Infosnow (Verified)** | Intermaps verified via Preisalp integration; isolate Glacier 3000 sector. |
| **Andermatt \+ Sedrun \+ Disentis** | \~180 km (2–3 sectors, train-linked) | **Intermaps / Infosnow / MySwitzerland (Verify XHR)** | Partition tracking: Gemsstock (freeride/steep), Andermatt–Sedrun, and Disentis. |
| **Crans-Montana** | \~140 km (linked) | **Infosnow / MySwitzerland (Verified)** | Verified on `infosnow.ch` via MySwitzerland endpoint `crans-montana-142`. |
| **Aletsch Arena** (Riederalp – Bettmeralp – Fiescheralp) | \~104 km (linked) | **Infosnow / Custom / MySwitzerland (Verify XHR)** | Critical focus: Eggishorn aerial tram and the returning summit ski descent. |
| **Saas-Fee (Saastal)** | \~101 km (Saas-Fee) / \~143 km (valley) | **Intermaps \+ Infosnow (Verified)** | Verified on Intermaps; track high-altitude Mittelallalin glacier infrastructure. |
| **Portes du Soleil (Swiss Side: Champéry – Les Crosets)** | Part of \~600 km (CH/FR) | **Lumiplan / Intermaps / Infosnow (Verify XHR)** | Swiss sector reports via `skipass-pds-ch.ch`; French areas covered by `open-piste`. |
| **Engelberg – Titlis** | \~70–82 km (linked) | **Infosnow / SISAG / Custom (Verify XHR)** | High continuous vertical; track Titlis glacier status and base valley runs. |
| **Grimentz – Zinal (Val d'Anniviers)** | \~115 km (linked) | **Infosnow / MySwitzerland (Verify XHR)** | High-elevation Valais domain interlinked via aerial tramway. |
| **Samnaun** | Linked with Ischgl (AT) | **Intermaps (Verified)** | Verified within `winter.intermaps.com/silvretta_arena` schema. |

## **France (17 Destinations)**

*Major Shortcut:* Almost all French Alpine operations are integrated into **Lumiplan** and are systematically ingested 4 times daily by [**open-piste**](https://open-piste.raed.dev/), yielding direct Apache Parquet and REST summaries. Direct Lumiplan calls are kept only as an intraday polling override.

| Destination | Approx. Pistes | Primary Map / Live Backend | Notes & Slug / Feed Hints |
| :---- | :---- | :---- | :---- |
| **Les 3 Vallées** (Val Thorens, Courchevel, Méribel, Menuires) | \~600 km (linked) | **Lumiplan / open-piste (Verified)** | Ingested via `open-piste`; monitor ridge passes (Cime Caron, Saulire, Chambre). |
| **Portes du Soleil (French Side: Avoriaz, Morzine, Les Gets)** | \~600 km total (FR/CH) | **Lumiplan / open-piste (Verified)** | Ingested via `open-piste`; track elevation limits on low Morzine/Les Gets valley runs. |
| **Paradiski (La Plagne – Les Arcs)** | \~425 km (linked via Vanoise Express) | **Lumiplan / open-piste (Verified)** | Monitored by `open-piste`; track Vanoise Express and Aiguille Rouge descent. |
| **Tignes – Val d'Isère** | \~300 km (linked) | **Lumiplan / open-piste (Verified)** | Ingested via `open-piste`; track Grande Motte and Tommeuses inter-valley links. |
| **Les Sybelles** | \~310 km (linked) | **Lumiplan / open-piste (Verified)** | Maurienne valley hub; ingested directly from `open-piste`. |
| **Le Grand Massif** (Flaine, Samoëns, Les Carroz, Morillon) | \~265 km (linked) | **Lumiplan / open-piste (Verified)** | Verified on `open-piste`; track Grandes Platières high bowl and Cascades route. |
| **Serre Chevalier Vallée** | \~250 km (linked) | **Lumiplan / open-piste (Verified)** | Southern Alps reference property; ingested directly via `open-piste`. |
| **Alpe d'Huez Grand Domaine** (incl. Oz–Vaujany) | \~250 km (linked) | **Lumiplan / open-piste (Verified)** | Verified on `open-piste`; track Pic Blanc cable car and 16 km Sarenne piste. |
| **Les 2 Alpes** | \~200–225 km (linked \+ glacier) | **Lumiplan / open-piste (Verified)** | Verified on `open-piste`; tracks Jandri 3S and high glacier terrain. |
| **Évasion Mont-Blanc** (Megève, Saint-Gervais, Contamines) | \~400 km (mostly linked \+ bus) | **Lumiplan / open-piste (Verified)** | Low-elevation base profiles require strict monitoring of valley run status. |
| **Espace Diamant** (Les Saisies, Praz, Crest-Voland) | \~192 km (linked) | **Lumiplan / open-piste (Verified)** | Fully integrated and ingested via `open-piste`. |
| **La Forêt Blanche (Risoul – Vars)** | \~185 km (linked) | **Lumiplan / open-piste (Verified)** | Verified on `open-piste`; monitor high pass connectors linking Risoul and Vars. |
| **Chamonix Mont-Blanc** (Grands Montets, Brévent, Balme) | \~155–170 km (valley pass, bus) | **Lumiplan / open-piste (Verified)** | Disconnected topography; partition into discrete sectors in the sector registry. |
| **Espace San Bernardo (La Rosière – La Thuile)** | \~152 km (linked, FR/IT) | **Lumiplan / open-piste (Verified)** | High-alpine link across Col du Petit Saint-Bernard; vulnerable to wind holds. |
| **Galibier – Thabor (Valloire – Valmeinier)** | \~160 km (linked) | **Lumiplan / open-piste (Verified)** | Verified on `open-piste`; track valley transit chairlifts. |
| **Grand Domaine (Valmorel – Saint-François-Longchamp)** | \~165 km (linked) | **Lumiplan / open-piste (Likely / Verify in open-piste)** | Check slug availability directly inside `open-piste` `/resorts` endpoint. |
| **Les Orres / Isola 2000 / Val Cenis** | \~100–125 km each | **Lumiplan / open-piste (Likely / Verify in open-piste)** | Secondary Southern Alps and Maurienne sites; zero marginal cost via `open-piste`. |

## **Italy (12 Destinations)**

*Note:* Dolomiti Superski encompasses \~1,200 km across 12 zones; South Tyrol sectors are cleanly exposed through the **Open Data Hub South Tyrol REST JSON API** (`tourism.api.opendatahub.com`) alongside Intermaps/iSKI network calls.

| Destination | Approx. Pistes | Primary Map / Live Backend | Notes & Slug / Feed Hints |
| :---- | :---- | :---- | :---- |
| **Dolomiti Superski — Sellaronda Core** | \~500 km (linked) | **Open Data Hub \+ Dolomiti Superski JSON (Verified)** | Queries `tourism.api.opendatahub.com`; track Sellaronda status (CW/CCW). |
| **Kronplatz (Plan de Corones)** | \~121 km (linked) | **Open Data Hub South Tyrol \+ Intermaps (Verified)** | Verified on both Open Data Hub and Intermaps/iSKI feeds. |
| **3 Zinnen Dolomites** | \~115 km (linked) | **Open Data Hub South Tyrol \+ Intermaps (Verified)** | Cross-verified on Open Data Hub and Intermaps engine. |
| **Cortina d'Ampezzo** | \~120 km (valley pass, 3 sectors) | **Dolomiti Superski / Intermaps (iSKI) (Verified)** | Track discrete areas: Tofana, Faloria–Cristallo, and Lagazuoi–5 Torri. |
| **Via Lattea (Milky Way)** (Sestriere, Sauze d'Oulx) | \~400 km (linked, IT/FR) | **Custom / Lumiplan (Montgenèvre) (Verify XHR)** | Montgenèvre covered via `open-piste`; parse Italian side via Via Lattea JSON. |
| **Skirama Dolomiti — Madonna di Campiglio** | \~150–156 km (linked) | **Intermaps (iSKI) / VisitTrentino (Verified)** | Folgarida–Marilleva verified on Intermaps; monitor Campiglio via XHR. |
| **Monterosa Ski** (Champoluc – Gressoney – Alagna) | \~132–180 km (linked) | **Custom / VisitMonterosa JSON (Verify XHR)** | Track Passo dei Salati and Colle Bettaforca wind bottlenecks. |
| **Cervinia – Valtournenche** | \~150 km IT / \~360 km w/ Zermatt | **Custom (Cervinia) \+ Zermatt Feed (Verify XHR)** | Isolate Italian domestic sectors from the Plateau Rosa transnational link. |
| **Livigno** | \~115 km (2 sides: Mottolino \+ Carosello) | **Intermaps (iSKI) / Custom (Verified)** | Duty-free high cold basin; confirm via Intermaps iSKI Italia. |
| **Ponte di Legno – Tonale (Presena Glacier)** | \~100 km (linked) | **Custom / VisitTrentino (Verify XHR)** | Captures Presena Glacier high-altitude operating window. |
| **Bormio (Alta Valtellina)** | \~50 km (Bormio) / \~110 km region | **Custom / Bormio Ski JSON (Verify XHR)** | 1,787 m continuous vertical; evaluate valley run durability down to 1,225 m. |
| **Pila / Courmayeur (Aosta Valley)** | \~70 km / \~42 km | **Custom / Valle d'Aosta Snow JSON (Verify XHR)** | Regional Aosta alternatives operating alongside Cervinia and Monterosa. |

# **6\. Recommended Build Order in Antigravity (Implementation Roadmap)**

```
┌────────────────────────────────────────────────────────────────────────┐
│                        PHASED IMPLEMENTATION                           │
├────────────────────┬───────────────────────────────────────────────────┤
│ Phase 1: Days 1–2  │ Master Registry & Zero-Scraper Ingestion          │
│ Phase 2: Days 3–4  │ Intermaps Adapter (Austria/Switzerland/Italy)      │
│ Phase 3: Days 5–7  │ Switzerland & South Tyrol Hub Adapters            │
│ Phase 4: Week 2    │ Historical Backfill & Wind Proxy Calibration      │
│ Phase 5: Week 2+   │ Production Scheduler & Derived Metrics Engine     │
└────────────────────┴───────────────────────────────────────────────────┘
```

## **Phase 1: Master Registry & Zero-Scraper Ingestion (Days 1–2)**

* Query `liftradar.eu/json/index.json` and `open-piste.raed.dev/resorts` to bootstrap `destinations` and `sectors` tables in `resorts.yaml`.  
* Deploy automated ingestion syncing `open-piste` Parquet partitions (`lifts.parquet`, `pistes.parquet`) across all 17 French Alpine resorts.  
* Set up nightly synchronization to archive rolling historical logs from `liftradar.eu/history/`.

## **Phase 2: Intermaps Adapter (Days 3–4)**

* Develop a parameter-driven Python adapter utilizing `httpx` targeting `winter.intermaps.com/{slug}/...` JSON feeds.  
* Test against primary reference configurations: `skiarlberg`, `silvretta_arena`, `soelden`, and `davos/swiss`.  
* Onboard the remaining \~25–30 Intermaps-backed resorts across Austria, Switzerland, and Italy by resolving endpoint slugs in DevTools.

## **Phase 3: Switzerland (MySwitzerland / Infosnow) & South Tyrol (Open Data Hub) Adapters (Days 5–7)**

* Integrate the Open Data Hub South Tyrol REST JSON adapter to cover Dolomiti Superski, Kronplatz, and 3 Zinnen.  
* Build the MySwitzerland / Infosnow aggregator adapter to harvest structured piste, lift, and valley-run states for Verbier, Crans-Montana, Adelboden, St. Moritz, and Aletsch Arena.

## **Phase 4: Skiresort.com Multi-Year Backfill \+ Open-Meteo Weather Join (Week 2\)**

* Execute a backfill module extracting historical series from Skiresort.com snow-report charts across the target 68 destinations.  
* Backfill historical macro indicators: Valley Run Open/Closed state, Open Lift counts, and Open Piste lengths.  
* Join historical hourly weather grids from Open-Meteo (gusts, ridge wind velocity, 0°C isotherm) against logged lift states to parameterize wind-hold thresholds.

## **Phase 5: Tag Critical Entities & Deploy 3x/Daily Cron (Week 2+)**

* Deploy the scheduled GitHub Actions collector targeting the 10:00, 12:30, and 15:00 CET operating windows.  
* Manually apply boolean metadata flags (`is_connector`, `is_highpoint`, `is_valley_run`) across critical entities:  
  * *Connectors:* Auenfeldjet (Arlberg), Urdenbahn (Arosa-Lenzerheide), Vanoise Express (Paradiski), Klein Matterhorn (Zermatt-Cervinia), Peak Walk / Col du Petit Saint-Bernard.  
  * *High Points:* Eggishorn (Aletsch Arena), Mont-Fort (Verbier), Pic Blanc (Alpe d'Huez), Aiguille Rouge (Les Arcs).  
  * *Valley Descents:* All identified Talabfahrten in lower-altitude destination valleys.  
* Build analytical views in DuckDB/Polars to evaluate date-specific operational probabilities for multi-year trip planning.

