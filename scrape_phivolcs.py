import requests
from bs4 import BeautifulSoup
import csv
from datetime import datetime, timedelta, timezone
import os
import re
import pandas as pd

URL = "https://earthquake.phivolcs.dost.gov.ph/"
USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
PH_TZ = timezone(timedelta(hours=8))
EARTHQUAKE_CSV_FILE = "earthquakes.csv"
EARTHQUAKE_HISTORICAL_CSV_FILE = "earthquake_historical.csv"
EARTHQUAKE_PAST_HOUR_CSV_FILE = "earthquakes_past_hour.csv"
EARTHQUAKE_TODAY_CSV_FILE = "earthquakes_today.csv"
EARTHQUAKE_PAST_7_DAYS_CSV_FILE = "earthquakes_past_7_days.csv"
EARTHQUAKE_PAST_24_HOURS_CSV_FILE = "earthquakes_past_24_hours.csv"
EARTHQUAKE_SUMMARY_CSV_FILE = "earthquake_summary_stats.csv"
EARTHQUAKE_TEMPORAL_CSV_FILE = "earthquake_temporal_stats.csv"
TOP_TEN_EVENTS_CSV_FILE = "top_ten_events.csv"
TOP_TEN_LOCATIONS_CSV_FILE = "top_ten_locations.csv"


COLUMN_MAP = {
    "Date - Time (Philippine Time)": "datetime_ph",
    "Latitude (ºN)": "latitude",
    "Longitude (ºE)": "longitude",
    "Depth (km)": "depth_km",
    "Magnitude": "magnitude",
    "Location": "location" 
}

def fetch_html():
    resp = requests.get(
        URL,
        headers={"User-Agent": USER_AGENT},
        # shortcut: PHIVOLCS serves an incomplete cert chain that GitHub runners reject; re-enable verification when it validates there.
        verify=False,
        timeout=10)
    resp.raise_for_status()
    return resp.text

def parse_location(location_str):
    location_str = " ".join(location_str.split())
    match = re.match(r"^(\d+)\s*km\s+(.+?)\s+of\s+(.+)$", location_str)
    if not match:
        return None, None, location_str or None
    distance, bearing, ref_location = match.groups()
    return distance, bearing, ref_location

def parse_table(html):
    
    soup = BeautifulSoup(html,"html.parser")
    table = None
    for candidate in soup.find_all("table"):
        first_row = candidate.find("tr")
        texts = [th.get_text(" ", strip=True) for th in first_row.find_all("th")] if first_row else []
        if "Date - Time (Philippine Time)" in texts and "Location" in texts:
            table = candidate
            break
    if table is None:
        raise Exception("Could not find earthquake table with expected headers.")
    tbody = table.find("tbody")
    rows = tbody.find_all("tr")

    header_cells = rows[0].find_all("th")
    raw_headers = [th.get_text(separator=" ", strip=True) for th in header_cells]
    headers = [COLUMN_MAP.get(h, h.lower().replace(" ","_")) for h in raw_headers]
    headers = [h.encode("latin1").strip().decode('utf-8', errors='ignore') for h in headers]
    final_headers = ["datetime_iso"] + headers + ["distance_km", "bearing", "reference_location"]
    records = []
    
    #print(rows[1:]) #check
    for row in rows[1:]:
        cells = row.find_all("td")
        #print("after cells") #check
        #print(f"{len(cells)} , {len(headers)}") #check
        if len(cells) != len(headers):
            continue
        
        raw_values = []
        

        for i,td in enumerate(cells):
            # print(f'td check: {td.find("a")}')
            if i==0 and td.find("a"):
                raw_values.append(td.find("a").get_text(strip=True))
                # print(raw_values)
            else:
                raw_values.append(td.get_text(strip=True))
                # print(raw_values)

        if len(raw_values) != len(headers):
            continue

        record = dict(zip(headers, raw_values))
        dt_ph_str = record["datetime_ph"]
       

        try:
            dt_ph = datetime.strptime(dt_ph_str, "%d %B %Y - %I:%M %p")
            dt_utc = dt_ph
            record["datetime_iso"] = dt_utc.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        except Exception:
            print(f"Skipping row with invalid datetime: {dt_ph_str}")
            continue

        record["location"] = record["location"].encode("latin1").strip().decode('utf-8', errors='ignore')
        loc_str = record["location"]

        dist, bearing, ref = parse_location(loc_str)

        record["distance_km"] = dist or ""
        record["bearing"] = bearing or ""
        record["reference_location"] = ref or ""
        full_record = {key: record.get(key, "") for key in final_headers}
        records.append(full_record)
      
    return final_headers, records

def generate_summary_stats(past_hour, today, past_24h, past_7d):
    """ Generates summary statistics from segmented earthquake data.
    Each parameter is a DataFrame corresponding to a time segment."""

    print(f'generate_summary_stats_def')
    
    # Overview
    # Total (1h)
    total_1h = len(past_hour)
    # print(f'total_1h: {total_1h}')

    # Total (today)
    total_today  = len(today)
    # print(f'total_today: {total_today}')    

    # Total (24h)
    total_24h = len(past_24h)
    # print(f'total_24h: {total_24h}')

    # Total (7d)            
    total_7d = len(past_7d) 
    # print(f'total_7d: {total_7d}')

    # Key insights (7 days)
    # Strongest event
    strongest_event = past_7d.loc[past_7d['mag'].idxmax()] if not past_7d.empty else None
    # print(f'strongest_event: {strongest_event}')

    # Most active region
    most_active_region = past_7d['reference_location'].mode()[0] if not past_7d.empty else None
    # print(f'most_active_region: {most_active_region}')

    # Convert depth_km to numeric for calculations
    past_7d['depth_km'] = pd.to_numeric(past_7d['depth_km'], errors='coerce')
    average_depth = past_7d['depth_km'].mean() if not past_7d.empty else None
    if average_depth is not None:
        average_depth = round(average_depth, 2)
    # print(f'average_depth: {average_depth}')

    # Average magnitude
    past_7d['mag'] = pd.to_numeric(past_7d['mag'], errors='coerce')
    average_magnitude = past_7d['mag'].mean() if not past_7d.empty else None
    if average_magnitude is not None:
        average_magnitude = round(average_magnitude, 2)
    # print(f'average_magnitude: {average_magnitude}')

    # Top 10 Seismic events (7 days)
    top_10_events = past_7d.nlargest(10, 'mag') if not past_7d.empty else pd.DataFrame()
    # print(f'top_10_events: {top_10_events}')

    # Top 10 Locations (7 days)
    top_10_locations = past_7d['reference_location'].value_counts().head(10) if not past_7d.empty else pd.Series()
    # Create a new DataFrame from top_10_locations
    top_10_locations_df = top_10_locations.reset_index()
    top_10_locations_df.columns = ['reference_location', 'count']
    # print('Top 10 Locations DataFrame:')
    # print(top_10_locations_df)

    # Prepare summary stats for CSV
    summary_headers = [
        "strongest_event",
        "most_active_region",
        "average_depth",
        "average_magnitude"
    ]

    # Extract values for the summary row
    summary_values = [
        f'<p id="strongest_event">Magnitude: { strongest_event["mag"] if strongest_event is not None else None }<br>Depth: {strongest_event["depth_km"] if strongest_event is not None else None} km<br> {strongest_event["location"] if strongest_event is not None else None}</p>',
        most_active_region,
        average_depth,
        average_magnitude
    ]

    summary_titles = [
        "Strongest Event",
        "Most Active Region",
        "Average Depth (km)",
        "Average Magnitude"
    ]

    # Write summary stats to CSV with 'figures' and 'values' columns
    if os.path.exists(EARTHQUAKE_SUMMARY_CSV_FILE):
        print(f"'{EARTHQUAKE_SUMMARY_CSV_FILE}' exists — replacing old file.")
        os.remove(EARTHQUAKE_SUMMARY_CSV_FILE)

    with open(EARTHQUAKE_SUMMARY_CSV_FILE, "w", newline="", encoding="utf-8") as f:
        print(f"Creating new file '{EARTHQUAKE_SUMMARY_CSV_FILE}'.")
        writer = csv.writer(f)
        writer.writerow(["figures", "values", "titles"])
        for header, value, titles in zip(summary_headers, summary_values, summary_titles):
            writer.writerow([header, value, titles])
    print(f"Saved summary stats to {EARTHQUAKE_SUMMARY_CSV_FILE}")

     # Prepare summary stats for CSV
    temporal_headers = [
        "total_1h",
        "total_today",
        "total_24h",
        "total_7d",
    ]

    # Extract values for the summary row
    temporal_values = [
        total_1h,
        total_today,
        total_24h,
        total_7d,
    ]

    temporal_titles = [
        "in the Past Hour",
        "today",
        "in the Past 24 Hours",
        "in the Past 7 Days",
    ]

    # Write summary stats to CSV with 'figures' and 'values' columns
    
    if os.path.exists(EARTHQUAKE_TEMPORAL_CSV_FILE):
        print(f"'{EARTHQUAKE_TEMPORAL_CSV_FILE}' exists — replacing old file.")
        os.remove(EARTHQUAKE_TEMPORAL_CSV_FILE)

    with open(EARTHQUAKE_TEMPORAL_CSV_FILE, "w", newline="", encoding="utf-8") as f:
        print(f"Creating new file '{EARTHQUAKE_TEMPORAL_CSV_FILE}'.")
        writer = csv.writer(f)
        writer.writerow(["figures", "values", "titles"])
        for header, value, titles in zip(temporal_headers, temporal_values, temporal_titles):
            writer.writerow([header, value, titles])
    print(f"Saved summary stats to {EARTHQUAKE_TEMPORAL_CSV_FILE}")


    # Save to CSV Files
    output_files = {
        TOP_TEN_EVENTS_CSV_FILE: top_10_events,
        TOP_TEN_LOCATIONS_CSV_FILE: top_10_locations_df,
    }

    # Save to CSV Files (overwrite if existing)
    for filename, subset in output_files.items():
        if os.path.exists(filename):
            print(f"'{filename}' exists — replacing old file.")
            os.remove(filename)

        subset.to_csv(filename, index=False, mode="w")
        print(f"Saved {len(subset)} entries to {filename}")

def segment_earthquake_data(data):
    """
    Segments earthquake data (list of dicts) into four time-based categories
    and writes each category to a separate CSV file.
    """

    # Convert array of dictionaries to DataFrame
    df = pd.DataFrame(data)

    # Ensure datetime column exists
    if "datetime_iso" not in df.columns:
        raise ValueError("Input data must include a 'datetime_iso' field.")

    # Convert to datetime
    df["datetime_iso"] = pd.to_datetime(df["datetime_iso"], utc=True)

    # datetime_iso holds Philippine wall-clock time with a Z suffix; "now" must use the same basis.
    now_ph = pd.Timestamp(datetime.now(PH_TZ).replace(tzinfo=None), tz="UTC")
    # A timestamp slightly ahead of the clock must not fall outside every window.
    reference_time = max(now_ph, df["datetime_iso"].max())
    current_date = reference_time.date()

    print(f"Reference timestamp: {reference_time} (datetime_iso basis)")

    # Segment Data 
    past_hour = df[df["datetime_iso"] >= reference_time - timedelta(hours=1)]
    today = df[df["datetime_iso"].dt.date == current_date]
    past_24h = df[df["datetime_iso"] >= reference_time - timedelta(hours=24)]
    past_7d = df[df["datetime_iso"] >= reference_time - timedelta(days=7)]

    # Format datetime_iso
    def format_datetime_column(df_segment):
        df_segment = df_segment.copy()
        df_segment["datetime_iso"] = df_segment["datetime_iso"].dt.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        return df_segment

    past_hour = format_datetime_column(past_hour)
    today = format_datetime_column(today)
    past_24h = format_datetime_column(past_24h)
    past_7d = format_datetime_column(past_7d)

    # Save to CSV Files
    output_files = {
        EARTHQUAKE_PAST_HOUR_CSV_FILE: past_hour,
        EARTHQUAKE_TODAY_CSV_FILE: today,
        EARTHQUAKE_PAST_24_HOURS_CSV_FILE: past_24h,
        EARTHQUAKE_PAST_7_DAYS_CSV_FILE: past_7d,
    }

    # Save to CSV Files (overwrite if existing)
    for filename, subset in output_files.items():
        if os.path.exists(filename):
            print(f"'{filename}' exists — replacing old file.")
            os.remove(filename)

        subset.to_csv(filename, index=False, mode="w")
        print(f"Saved {len(subset)} entries to {filename}")

    generate_summary_stats(past_hour, today, past_24h, past_7d)

    print("\nSegmentation complete.")


def event_key(record):
    return (record["datetime_iso"], record["latitude_(n)"], record["longitude_(e)"])

def write_csv(filename, fieldnames, rows):
    with open(filename, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

def save_new_records(headers, records):
    print(f'save_new_records_def')

    with open(EARTHQUAKE_HISTORICAL_CSV_FILE, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != headers:
            raise ValueError(f"Scraped headers {headers} do not match {EARTHQUAKE_HISTORICAL_CSV_FILE}: {reader.fieldnames}")
        existing_rows = list(reader)

    # Fresh rows go first so a re-scraped event replaces its previous version.
    fresh_keys = {event_key(r) for r in records}
    all_rows = records + [r for r in existing_rows if event_key(r) not in fresh_keys]

    segment_earthquake_data(all_rows)

    write_csv(EARTHQUAKE_HISTORICAL_CSV_FILE, headers, all_rows)

    # datetime_iso holds Philippine wall-clock time (mislabeled Z), so the month is taken in PH time.
    current_month = datetime.now(PH_TZ).strftime("%Y-%m")
    monthly_rows = [r for r in all_rows if r["datetime_iso"][:7] == current_month]
    write_csv(EARTHQUAKE_CSV_FILE, headers, monthly_rows)
    print(f"Saved {len(records)} scraped, {len(all_rows)} historical, {len(monthly_rows)} for {current_month}.")

def run():
    html = fetch_html()
    headers, records = parse_table(html)
    save_new_records(headers, records)

if __name__ == "__main__":
    run()


    
        
