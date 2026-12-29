# ECB FX Rates Pipeline — Python · PostgreSQL · Docker · dbt · Airflow

![CI](https://github.com/Ilyass-alami-data/ECB_FX_Rates_Pipeline/actions/workflows/ci.yml/badge.svg)

🇬🇧 [English](#-english) | 🇫🇷 [Français](#-français)

---

## 🇬🇧 English

### Overview
An end-to-end **ELT pipeline** that loads daily euro exchange rates published by the **European Central Bank** (via the free [Frankfurter API](https://frankfurter.dev)), stores them in **PostgreSQL** running in **Docker**, and transforms them with **dbt** into a tested **star schema** ready for BI tools such as Power BI.
The whole pipeline is orchestrated by **Apache Airflow**, which runs it automatically every weekday after the ECB publication.

Tracked currencies (base EUR): **USD, GBP, JPY, CHF, CAD, AUD**.

### Architecture

```
Apache Airflow (DAG fx_pipeline, weekdays at 16:00 UTC)
        │  orchestrates every step below
        ▼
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

### Orchestration with Airflow
The pipeline runs in **Apache Airflow 3.4.1**, in Docker next to PostgreSQL.

- **DAG** `fx_pipeline`: `init_database` → `load_rates` → `report` → `dbt_build` (4 `BashOperator` tasks).
- **Schedule** `0 16 * * 1-5`: every weekday at 16:00 UTC, about one hour after the ECB publication (around 16:00 CET). No runs on weekends, when the ECB publishes nothing.
- **Retries**: 2 retries, 5 minutes apart, in case the API is briefly unavailable.
- **`catchup=False`**: after a pause, Airflow runs only the latest missed slot, not every past day.
- **Trigger rule `all_success`**: `dbt_build` starts only if the 3 previous tasks succeeded, so dbt never builds tables on missing or partial data.
- **Custom Docker image**: the official Airflow image plus dbt installed in its own virtual environment (`/home/airflow/dbt_venv`).

### Continuous integration (GitHub Actions)
On every push, `.github/workflows/ci.yml` starts a throwaway PostgreSQL 16 on a fresh Ubuntu machine (test credentials only, never the real `.env`), installs `requirements.txt`, creates the tables, loads the ECB rates from scratch and runs `dbt build`. If any of the 15 tests fails, the commit is marked as failed. This proves the project rebuilds from zero on any machine.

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
9. **`localhost` inside a container.** Inside the Airflow container, `localhost` points to the container itself, not to PostgreSQL. Docker Compose puts all services on one shared network where each one is reachable by its service name, so Airflow connects to `postgres:5432` (overridden in `docker-compose.yml`), while the host machine keeps using `localhost:5433`.
10. **Windows-only dbt script.** `4_dbt_build.py` calls `dbt.exe`, which does not exist in the Linux container. In Airflow, the `dbt_build` task calls dbt directly with its full path instead.
11. **Dependency conflicts.** Airflow and dbt share some libraries but require different versions of them. dbt is therefore installed in a separate virtual environment inside a custom image (`Dockerfile`), with the same pinned versions as the local setup (dbt-core 1.11.17, dbt-postgres 1.11.0).
12. **Container vs volume.** In standalone mode, Airflow keeps its run history inside the container, so rebuilding the image erased it. The FX data was not affected because it lives in the PostgreSQL volume `fx_pgdata`, outside the container. In production, Airflow's metadata would also be stored in PostgreSQL.

### Screenshots
**CI: GitHub Actions run, all steps green**
![CI run](docs/screenshots/08_github_actions_ci_success.png)

**CI: dbt build on a fresh database, PASS=19**
![CI dbt build](docs/screenshots/09_github_actions_dbt_pass.png)

**Airflow: DAG run with all 4 tasks green and dbt PASS=19**
![Airflow DAG success](docs/screenshots/05_airflow_dag_success.png)

**Airflow UI: fx_pipeline DAG**
![Airflow UI](docs/screenshots/04_airflow_ui_running.png)

**Airflow: automatic scheduled run (16:00 UTC, type "Scheduled")**
![Airflow scheduled run](docs/screenshots/07_airflow_scheduled_run.png)

**Run log: automatic 16:00 UTC run, idempotent (NO_NEW_DATA, no duplicates)**
![ETL run log](docs/screenshots/06_etl_run_log_scheduled_run.png)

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

**Run with Airflow** (scheduled every weekday at 16:00 UTC):

```bash
docker compose up -d --build
```

Open http://localhost:8080 and sign in as `admin`. The password is generated when the container starts:

```bash
docker exec fx_airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Then enable the `fx_pipeline` DAG, or trigger it manually.

### Project structure
```
Fx_Pipeline/
├── db.py                         # PostgreSQL connection
├── 1_init_database.py
├── 2_load_incremental_rates.py
├── 3_report.py
├── 4_dbt_build.py
├── run_pipeline.py
├── dags/
│   └── fx_pipeline_dag.py        # Airflow DAG (4 tasks)
├── Dockerfile                    # Airflow image + dbt in its own venv
├── .dockerignore
├── docker-compose.yml            # PostgreSQL + Airflow services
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

- **Power BI** dashboard connected to the dbt marts.

---

## 🇫🇷 Français

### Présentation
Un **pipeline ELT** complet qui charge les taux de change quotidiens de l'euro publiés par la **Banque centrale européenne** (via l'API gratuite [Frankfurter](https://frankfurter.dev)), les stocke dans **PostgreSQL** sous **Docker**, puis les transforme avec **dbt** en un **schéma en étoile** testé, prêt pour un outil BI comme Power BI.
L'ensemble du pipeline est orchestré par **Apache Airflow**, qui le lance automatiquement chaque jour ouvré après la publication de la BCE.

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

### Orchestration avec Airflow
Le pipeline tourne dans **Apache Airflow 3.4.1**, sous Docker à côté de PostgreSQL.

- **DAG** `fx_pipeline` : `init_database` → `load_rates` → `report` → `dbt_build` (4 tâches `BashOperator`).
- **Planification** `0 16 * * 1-5` : chaque jour ouvré à 16h00 UTC, environ une heure après la publication de la BCE (vers 16h00 heure de Paris). Aucun run le week-end, quand la BCE ne publie rien.
- **Relances** : 2 tentatives supplémentaires, espacées de 5 minutes, si l'API est momentanément indisponible.
- **`catchup=False`** : après une pause, Airflow ne rattrape que le dernier créneau manqué, pas tous les jours passés.
- **Règle `all_success`** : `dbt_build` ne démarre que si les 3 tâches précédentes ont réussi, donc dbt ne construit jamais de tables sur des données absentes ou partielles.
- **Image Docker personnalisée** : l'image officielle d'Airflow, plus dbt installé dans son propre environnement virtuel (`/home/airflow/dbt_venv`).

### Intégration continue (GitHub Actions)
À chaque push, `.github/workflows/ci.yml` démarre un PostgreSQL 16 jetable sur une machine Ubuntu neuve (identifiants de test uniquement, jamais le vrai `.env`), installe `requirements.txt`, crée les tables, charge les taux de la BCE depuis zéro et lance `dbt build`. Si un seul des 15 tests échoue, le commit est marqué en échec. Cela prouve que le projet se reconstruit de zéro sur n'importe quelle machine.

### Contraintes rencontrées et décisions
1. **Le 1er janvier est férié** : l'API a renvoyé le 31/12/2025, conservé comme **date de référence** pour les variations annuelles.
2. **Conflit de port** : le port 5432 était déjà pris par un autre projet, donc PostgreSQL tourne sur **5433**.
3. **Horaires de publication** : la BCE publie vers 16h00 (heure de Paris) et pas le week-end ni les jours fériés, d'où une tolérance de fraîcheur de **4 jours**.
4. **Aucun secret dans le code** : identifiants uniquement dans un `.env` ignoré par Git, lus par dbt via `env_var()`.
5. **Idempotence** : relancer le pipeline ne crée jamais de doublons.
6. **Mauvais environnement Python** : dbt était installé dans le Python global au lieu du venv. Il marchait dans le terminal mais pas depuis le script (`WinError 2`). Corrigé avec `python -m pip install` dans le venv.
7. **Test de variation journalière** : comparaison avec le jour de cotation précédent (`LAG`) et non le jour calendaire (sinon chaque lundi poserait problème), en simple avertissement.
8. **Large vs long** : la table brute reste au format large, et le modèle analytique est construit dans dbt (ELT) sans modifier les données brutes.
9. **`localhost` dans un conteneur** : dans le conteneur Airflow, `localhost` désigne le conteneur lui-même, pas PostgreSQL. Docker Compose place tous les services sur un réseau commun où chacun est joignable par son nom, donc Airflow se connecte à `postgres:5432` (surchargé dans `docker-compose.yml`), tandis que la machine hôte garde `localhost:5433`.
10. **Script dbt réservé à Windows** : `4_dbt_build.py` appelle `dbt.exe`, qui n'existe pas dans le conteneur Linux. Dans Airflow, la tâche `dbt_build` appelle donc dbt directement par son chemin complet.
11. **Conflits de dépendances** : Airflow et dbt partagent des bibliothèques mais en exigent des versions différentes. dbt est donc installé dans un environnement virtuel séparé, dans une image personnalisée (`Dockerfile`), avec les mêmes versions figées qu'en local (dbt-core 1.11.17, dbt-postgres 1.11.0).
12. **Conteneur vs volume** : en mode standalone, Airflow garde son historique dans le conteneur, effacé lors du rebuild de l'image. Les données FX n'ont pas été touchées, car elles sont dans le volume PostgreSQL `fx_pgdata`, hors du conteneur. En production, l'historique d'Airflow serait lui aussi stocké dans PostgreSQL.

### Lancer le projet
Voir la section [How to run](#how-to-run) ci-dessus.

---

**Author:** Ahmed Alami Marrouni — Data Engineer in training · [GitHub](https://github.com/Ilyass-alami-data)
