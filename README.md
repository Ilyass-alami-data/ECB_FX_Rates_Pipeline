# ECB FX Rates Pipeline — Python · PostgreSQL · Docker · dbt

🇬🇧 [English](#-english) | 🇫🇷 [Français](#-français)

---

## 🇬🇧 English

### Overview
An end-to-end **ELT pipeline** that loads daily euro exchange rates published by the **European Central Bank** (via the free [Frankfurter API](https://frankfurter.dev)), stores them in **PostgreSQL** running in **Docker**, and transforms them with **dbt** into a tested **star schema** ready for BI tools such as Power BI.

Tracked currencies (base EUR): **USD, GBP, JPY, CHF, CAD, AUD**.

### Architecture

```
Frankfurter API (ECB rates)
        │  Python (incremental load, watermark)
        ▼
PostgreSQL in Docker — schema public (raw)
   fact_fx_rates (wide: 1 row per day)   etl_run_log (1 row per run)
        │  dbt (ELT)
        ▼
schema analytics
   stg_fx_rates (view, long format: 1 row per day and currency)
        ├── dim_date      (table)
        ├── dim_currency  (table)
        └── fct_fx_rates  (table)
```

One command runs everything: `python run_pipeline.py`.

### Pipeline steps

| Step | Script | What it does |
|---|---|---|
| 1 | `1_init_database.py` | Creates `fact_fx_rates` and `etl_run_log` (`CREATE TABLE IF NOT EXISTS`, idempotent). |
| 2 | `2_load_incremental_rates.py` | Reads the watermark (latest loaded date), fetches only new days from the API, inserts with `ON CONFLICT DO NOTHING`, and logs each run as `SUCCESS`, `NO_NEW_DATA` or `FAILED`. |
| 3 | `3_report.py` | Read-only report: freshness check (alert if data is older than 4 days), min/max, year-to-date change, monthly averages with day counts. |
| 4 | `4_dbt_build.py` | Loads `.env` and runs `dbt build` (models + tests, in dependency order). |
| — | `run_pipeline.py` | Runs steps 1 to 4 in order, stops at the first failure and exits with code 1 (ready for Airflow or CI). |

### dbt layer
- **Source** `fx_raw` declares the raw tables loaded by Python.
- **Staging** `stg_fx_rates`: unpivots the 6 currency columns into a long format with a Jinja loop (253 business days × 6 currencies = 1,518 rows as of 2026-12-24).
- **Marts**: `dim_currency` (reference table: code, name, country), `dim_date` (year, month, day name…), `fct_fx_rates` (one row per date and currency).
- **15 data tests**:
  - generic: `not_null`, `unique`, `accepted_values` (only the 6 currencies), `relationships` (every fact row matches a dimension);
  - custom: no duplicate date + currency, no weekend dates, no future dates, strictly positive rates, and a **warning** when a rate moves more than 10% versus the previous trading day (window function `LAG`).
- Result: `dbt build` → **PASS=19, ERROR=0**.

### Results (as of 2026-12-24)
Change of each currency against the euro since 2025-12-31:

| USD | GBP | JPY | CHF | CAD | AUD |
|---|---|---|---|---|---|
| −8.98% | −4.06% | −5.91% | −0.70% | −4.51% | −6.65% |

### Challenges and decisions
1. **January 1 is a holiday.** With `START_DATE=2026-01-01`, the API returned the previous business day, 2025-12-31. This date is kept as the **baseline** for year-to-date changes.
2. **Port conflict.** Another project's PostgreSQL container already used port 5432, so this one is mapped to **5433**.
3. **Publication timing.** The ECB publishes around 16:00 CET, and nothing on weekends or holidays. The freshness alert therefore allows **4 days** instead of 1 to avoid false alarms.
4. **No secrets in code.** Credentials live only in a git-ignored `.env`. `profiles.yml` reads them with `env_var()`, and `4_dbt_build.py` loads them with `python-dotenv`.
5. **Idempotence.** Re-running the pipeline never duplicates data: `IF NOT EXISTS` in step 1, watermark + `ON CONFLICT DO NOTHING` in step 2.
6. **Wrong Python environment.** dbt was first installed in the global Python instead of the virtual environment. It worked from the terminal but failed from the script (`FileNotFoundError: [WinError 2]`). Fixed by reinstalling it in the venv with `python -m pip install`.
7. **Day-over-day test.** Comparing with the previous *calendar* day would break on Mondays, so the test uses `LAG()` over trading days. It is a warning, not an error, because a large move can be real.
8. **Wide vs long.** The raw table stays wide (simple to load), and the analytics model is built in dbt (ELT), so the raw data is never modified.

### Screenshots
**Full pipeline run**
![Pipeline run](docs/screenshots/03_run_pipeline_success.png)

**dbt build: 19/19 PASS**
![dbt build](docs/screenshots/01_dbt_build_19_pass.png)

**dbt lineage graph**
![Lineage graph](docs/screenshots/02_dbt_lineage_graph.png)

### How to run
Requirements: Python 3.12, Docker Desktop.

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements.txt
```

Create a `.env` file (never commit it):

```
POSTGRES_USER=your_user
POSTGRES_PASSWORD=your_password
POSTGRES_DB=fx_warehouse
POSTGRES_HOST=localhost
POSTGRES_PORT=5433
START_DATE=2026-01-01
```

```bash
docker compose up -d
python run_pipeline.py
```

### Project structure
```
Fx_Pipeline/
├── db.py                         # PostgreSQL connection
├── 1_init_database.py
├── 2_load_incremental_rates.py
├── 3_report.py
├── 4_dbt_build.py
├── run_pipeline.py
├── docker-compose.yml
├── requirements.txt
├── docs/screenshots/
└── fx_dbt/
    ├── dbt_project.yml
    ├── profiles.yml              # credentials via env_var()
    ├── models/staging/           # sources.yml, stg_fx_rates
    ├── models/marts/             # dim_currency, dim_date, fct_fx_rates, marts.yml
    └── tests/                    # 5 custom tests
```

### Next steps
- Orchestration with **Apache Airflow** (daily schedule after the ECB publication).
- **CI with GitHub Actions** (run dbt tests on every push).
- **Power BI** dashboard connected to the dbt marts.

---

## 🇫🇷 Français

### Présentation
Un **pipeline ELT** complet qui charge les taux de change quotidiens de l'euro publiés par la **Banque centrale européenne** (via l'API gratuite [Frankfurter](https://frankfurter.dev)), les stocke dans **PostgreSQL** sous **Docker**, puis les transforme avec **dbt** en un **schéma en étoile** testé, prêt pour un outil BI comme Power BI.

Devises suivies (base EUR) : **USD, GBP, JPY, CHF, CAD, AUD**.

### Étapes du pipeline

| Étape | Script | Rôle |
|---|---|---|
| 1 | `1_init_database.py` | Crée `fact_fx_rates` et `etl_run_log` (`CREATE TABLE IF NOT EXISTS`, idempotent). |
| 2 | `2_load_incremental_rates.py` | Lit le watermark (dernière date chargée), récupère uniquement les nouveaux jours, insère avec `ON CONFLICT DO NOTHING` et journalise chaque exécution (`SUCCESS`, `NO_NEW_DATA`, `FAILED`). |
| 3 | `3_report.py` | Rapport en lecture seule : fraîcheur (alerte au-delà de 4 jours), min/max, variation depuis le début de l'année, moyennes mensuelles. |
| 4 | `4_dbt_build.py` | Charge le `.env` et lance `dbt build` (modèles + tests, dans l'ordre des dépendances). |
| — | `run_pipeline.py` | Enchaîne les étapes 1 à 4, s'arrête au premier échec et renvoie le code 1 (prêt pour Airflow ou une CI). |

### Couche dbt
- **Staging** `stg_fx_rates` : passage du format large au format long avec une boucle Jinja (1 ligne = 1 date + 1 devise).
- **Marts** : `dim_currency`, `dim_date`, `fct_fx_rates`.
- **15 tests** : `not_null`, `unique`, `accepted_values`, `relationships`, plus 5 tests maison (pas de doublon, pas de week-end, pas de date future, taux positifs, alerte si variation > 10 % par rapport au jour de cotation précédent avec `LAG`).
- Résultat : `dbt build` → **PASS=19, ERROR=0**.

### Contraintes rencontrées et décisions
1. **Le 1er janvier est férié** : l'API a renvoyé le 31/12/2025, conservé comme **date de référence** pour les variations annuelles.
2. **Conflit de port** : le port 5432 était déjà pris par un autre projet, donc PostgreSQL tourne sur **5433**.
3. **Horaires de publication** : la BCE publie vers 16h00 (heure de Paris) et pas le week-end ni les jours fériés, d'où une tolérance de fraîcheur de **4 jours**.
4. **Aucun secret dans le code** : identifiants uniquement dans un `.env` ignoré par Git, lus par dbt via `env_var()`.
5. **Idempotence** : relancer le pipeline ne crée jamais de doublons.
6. **Mauvais environnement Python** : dbt était installé dans le Python global au lieu du venv. Il marchait dans le terminal mais pas depuis le script (`WinError 2`). Corrigé avec `python -m pip install` dans le venv.
7. **Test de variation journalière** : comparaison avec le jour de cotation précédent (`LAG`) et non le jour calendaire (sinon chaque lundi poserait problème), en simple avertissement.
8. **Large vs long** : la table brute reste au format large, et le modèle analytique est construit dans dbt (ELT) sans modifier les données brutes.

### Lancer le projet
Voir la section [How to run](#how-to-run) ci-dessus.

---

**Author:** Ahmed Alami Marrouni — Data Engineer in training · [GitHub](https://github.com/Ilyass-alami-data)
