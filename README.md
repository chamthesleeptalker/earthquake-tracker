# Earthquake Tracker  
A simple Python tool to scrape and track earthquake data for the Philippines from the PHIVOLCS site, store it, and provide a CSV output.

## 🧭 Overview  
This project provides the following functionality:  
- Connects to the PHIVOLCS website / RSS or data feed and scrapes recent earthquake events.  
- Stores the full archive of events in `earthquake_historical.csv` and a current-month view in `earthquakes.csv`.  
- Provides a `scrape_phivolcs.py` script to automate retrieval of new events.  
- Has a `requirements.txt` listing dependencies needed.
- Current dash is using Flourish — see [Flourish Dashboard](#-flourish-dashboard).

## 📊 Flourish Dashboard
The CSV datasets in this repository feed a Flourish container that embeds several visualisations ("viz-ception").

**Container:** https://public.flourish.studio/visualisation/25593812/?full

| Visualisation | Link | Dataset |
|---|---|---|
| Container | https://public.flourish.studio/visualisation/25593812/?full | — |
| Past Hour Map | https://public.flourish.studio/visualisation/25605400/ | `earthquakes_past_hour.csv` |
| Today Map | https://public.flourish.studio/visualisation/25605691/ | `earthquakes_today.csv` |
| Past 24 Hours Map | https://public.flourish.studio/visualisation/25605748/ | `earthquakes_past_24_hours.csv` |
| Past 7 Days Map | https://public.flourish.studio/visualisation/25605767/ | `earthquakes_past_7_days.csv` |
| This Month Map | https://public.flourish.studio/visualisation/25597023/ | `earthquakes.csv` |
| Summary dash | https://public.flourish.studio/visualisation/25605906/ | embeds the three views below |
| ↳ Overview (7 days) | https://public.flourish.studio/visualisation/25626096/ | `earthquake_summary_stats.csv` |
| ↳ Seismic events | https://public.flourish.studio/visualisation/25626883/ | `earthquake_temporal_stats.csv` |
| ↳ Depth Distribution (7 days) | https://public.flourish.studio/visualisation/25635071/ | `earthquakes_past_7_days.csv` |

## 📂 Repository Structure  
- `scrape_phivolcs.py` – main Python script to fetch new earthquake data.  
- `earthquake_historical.csv` – full list of every event ever scraped; new events are added here and old events are kept (a revised event updates its existing row).  
- `earthquakes.csv` – events for the current Philippine month only, rebuilt from the historical file on each run.  
- `earthquakes_past_hour.csv`, `earthquakes_today.csv`, `earthquakes_past_24_hours.csv`, `earthquakes_past_7_days.csv`, `top_ten_events.csv`, `top_ten_locations.csv`, `earthquake_summary_stats.csv`, `earthquake_temporal_stats.csv` – derived views regenerated from the full historical list on each run.  
- `requirements.txt` – list of Python dependencies for the project.  
- `.github/workflows/` – GitHub Actions workflow(s) for automation (if applicable).  

## 🚀 Getting Started  
### Prerequisites  
- Python 3.7+ (or whichever version the project supports).  
- Internet access to fetch PHIVOLCS data.  
- (Optional) A scheduler (cron job, GitHub Actions) if you’d like to run the scraper periodically.

### Installation  
1. Clone the repo:  
   ```bash
   git clone https://github.com/chamthesleeptalker/earthquake-tracker.git  
   cd earthquake-tracker  
   ```
2. Install dependencies:  
   ```bash
   pip install -r requirements.txt  
   ```
3. Run the scraper:  
   ```bash
   python scrape_phivolcs.py  
   ```
   This will fetch recent quake events and update or produce a CSV file.

## 🧮 Usage  
- After execution, `earthquake_historical.csv` is the complete list of events and `earthquakes.csv` holds only the current Philippine month. Both carry the same columns (e.g., date/time, magnitude, location, depth).  
- You can incorporate this CSV into further analysis, dashboards, or alerts.  
- If you wish, schedule the script to run at regular intervals (e.g., hourly/daily) so you have continuous updates.

## ✨ Features & Benefits  
- Focused on Philippine seismic events via PHIVOLCS — useful for local monitoring.  
- CSV output makes it easy to integrate with other tools (Excel, Python/pandas, dashboards).  
- Lightweight: Easy to run, minimal dependencies.  
- Extensible: You could adapt the scraper to other sources (USGS, etc) or expand into dashboards.

## 🔧 Next steps
Here are some ways you can build on this project:  
- **Add more data sources**: Extend to scrape from the USGS earthquake API, or other global feeds.  
- **Alerting**: Automatically send email, SMS or push notification when an event above a threshold magnitude occurs.  
- **Storage**: Instead of CSV, store events in a database (PostgreSQL, SQLite) for long‑term historical analysis.  
- **Automation**: Use GitHub Actions (already partially set up) or cron to run the scraper automatically on a schedule.

