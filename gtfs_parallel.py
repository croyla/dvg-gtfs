from datetime import datetime, timedelta

import requests
import pandas as pd
import os
import zipfile
import logging
import concurrent.futures
import threading
import argparse
import hashlib
import json
import time
import random

# CLI Args

parser = argparse.ArgumentParser(
    description='Generate GTFS dataset from Davangere KSRTC API',
    formatter_class=argparse.RawDescriptionHelpFormatter,
    epilog='''
Examples:
  python gtfs_parallel.py
  python gtfs_parallel.py --workers 20
  python gtfs_parallel.py --output custom_gtfs
    '''
)
parser.add_argument('--workers', type=int, default=10,
                    help='Parallel workers for route discovery and trip fetches (default: 10)')
parser.add_argument('--output', type=str, default='gtfs',
                    help='Output directory for GTFS files (default: gtfs)')
parser.add_argument('--log-level', type=str, default='INFO',
                    choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
                    help='Logging level (default: INFO)')

args = parser.parse_args()

# Logging

logging.basicConfig(
    level=getattr(logging, args.log_level),
    handlers=[
        logging.FileHandler("latest.log"),
        logging.StreamHandler()
    ],
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger()

# Constants

BASE_URL = "https://dsclitsapi.karnatakasmartcity.in/ITMSDavangereApi/"
SCHED_TOKEN = "jfkjd00xNHQ3R1pKWEVQU21ib0IyYk5QaENWbktSUFhoTVEvUURYa3BBST0kaXRtcyQxMi0wNC0yMDI0IDE0OjAhjfdf"
HEADERS = {"Accept": "*/*", "User-Agent": "dvg-gtfs-gen/1.0"}

OUTPUT_DIR = args.output
MAX_WORKERS = args.workers

os.makedirs(OUTPUT_DIR, exist_ok=True)

CACHE_DIR = os.path.join("tmp", "api_cache")
CACHE_TTL = 30 * 24 * 3600  # 1 month
os.makedirs(CACHE_DIR, exist_ok=True)
IGNORED = json.load(open("ignored.json"))

logger.info(f"Starting Davangere KSRTC GTFS generation")

# Cache API responses

def _cache_key(url: str, params: dict | None) -> str:
    raw = url + (json.dumps(params, sort_keys=True) if params else "")
    return hashlib.sha256(raw.encode()).hexdigest()


_RETRY_EXCEPTIONS = (
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
    requests.exceptions.ChunkedEncodingError,
)
_MAX_RETRIES = 4


def cached_get(url: str, params: dict | None = None, timeout: int = 15) -> requests.Response | None:
    key = _cache_key(url, params)
    cache_file = os.path.join(CACHE_DIR, f"{key}.json")

    if os.path.exists(cache_file):
        try:
            with open(cache_file) as f:
                entry = json.load(f)
            if time.time() < entry["expires_at"]:
                logger.debug(f"Cache hit: {url} params={params}")
                mock = requests.models.Response()
                mock.status_code = 200
                mock._content = json.dumps(entry["data"]).encode()
                return mock
        except Exception:
            pass

    for attempt in range(_MAX_RETRIES):
        try:
            resp = requests.get(url, params=params, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()

            # Empty body → treat as empty result list and cache it
            if not resp.content:
                data = []
            else:
                try:
                    data = resp.json()
                except Exception:
                    logger.debug(f"Non-JSON body from {url}; treating as empty")
                    data = []

            try:
                entry = {"expires_at": time.time() + CACHE_TTL, "data": data}
                with open(cache_file, "w") as f:
                    json.dump(entry, f)
            except Exception as e:
                logger.warning(f"Failed to write cache for {url}: {e}")

            mock = requests.models.Response()
            mock.status_code = 200
            mock._content = json.dumps(data).encode()
            return mock

        except _RETRY_EXCEPTIONS as e:
            if attempt < _MAX_RETRIES - 1:
                delay = (2 ** attempt) + random.uniform(0, 1)
                logger.debug(f"Retry {attempt + 1}/{_MAX_RETRIES} for {url} after {delay:.1f}s: {e}")
                time.sleep(delay)
            else:
                logger.debug(f"All retries exhausted for {url} params={params}: {e}")
                return None
        except Exception as e:
            logger.debug(f"Request failed {url} params={params}: {e}")
            return None

def fetch_all():
    stops_raw = {}
    schedules = {}
    trips = {}
    stop_times = {}
    routes = {}
    stops = {}
    def match_stop(stop_name: str, stop_lat: float, stop_lon: float): # Output is stop id
        if (f"{stop_lat}-{stop_lon}" in stops_raw) and stops_raw[f"{stop_lat}-{stop_lon}"][1] not in IGNORED["stops"]:
            stops[stops_raw[f"{stop_lat}-{stop_lon}"][1]] = {
                'lat': stop_lat,
                'lon': stop_lon,
                'name': stop_name,
            }
            return stops_raw[f"{stop_lat}-{stop_lon}"][1]
        else:
            return None
            # stops_raw[f"{stop_lat}-{stop_lon}"] = (stop_name, f'{stop_lat}_{stop_lon}')
            # stops[f'{stop_lat}_{stop_lon}'] = {
            #     'lat': stop_lat,
            #     'lon': stop_lon,
            #     'name': stop_name,
            # }
            # return f'{stop_lat}_{stop_lon}'

    def fetch_trip(trip_id: str, route_id: str = "") -> list[dict]: # Output is of stop times, stop coords, and stop names
        trip_request = cached_get(f"{BASE_URL}/GetBusTrackerDetails", params={"TripId": trip_id, "TripStatus": 0})
        if trip_request.status_code == 200:
            return [{'name': x['LocationName'], 'time': x['ETA'], 'lat': x['LocationLat'], 'lon': x['LocationLong']} for x in trip_request.json()]
        print(f'Error fetching trip details {trip_id}, {route_id}')
        return []

    schedules_request = cached_get(f"{BASE_URL}/GetAllscheduleData", params={'RequestToken': SCHED_TOKEN})
    if schedules_request.status_code == 200:
        response_json = schedules_request.json()
        x = None
        for schedule in response_json:
            y = datetime.strptime(schedule['sch_tripstarttime'][0:10], '%d-%m-%Y')
            if not x:
                x = y
            if x < y:
                x = y
        for schedule in response_json:
            y = datetime.strptime(schedule['sch_tripstarttime'][0:10], '%d-%m-%Y')
            if x != y:
                continue
            if schedule["routeid"] not in schedules:
                schedules[schedule["routeid"]] = {"name": schedule["routename"], "trips": []}
            schedules[schedule["routeid"]]["trips"].append(schedule["tripid"])


    stops_request = cached_get(f"{BASE_URL}/GetBusStopData_KSRTC")
    if stops_request.status_code == 200:
        stops_raw = {f"{x['lattitude']}-{x['longitude']}": (x['stationname'], x['stationid']) for x in stops_request.json()}

    for routeid, val in schedules.items():
        routes[routeid] = val['name']

    lock = threading.Lock()

    def process_trip(routeid: str, tripid: str):
        trip_stops = fetch_trip(tripid, routeid)
        # trip_stops.sort(key=lambda z: datetime.strptime(z['time'], '%I:%M:%S %p').strftime('%H:%M:%S'))
        with lock:
            for stop in trip_stops:
                matched = match_stop(stop['name'], stop['lat'], stop['lon'])
                if not matched: # skip match fails
                    continue
                stop_times.setdefault(tripid, []).append((matched, datetime.strptime(stop['time'], '%I:%M:%S %p').strftime('%H:%M:%S')))
            if tripid in stop_times:
                trips.setdefault(routeid, set()).add(tripid)

    all_tasks = [
        (routeid, tripid)
        for routeid, val in schedules.items()
        for tripid in val["trips"]
    ]

    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(process_trip, routeid, tripid): (routeid, tripid) for routeid, tripid in all_tasks}
        for future in concurrent.futures.as_completed(futures):
            routeid, tripid = futures[future]
            try:
                future.result()
            except Exception as e:
                logger.warning(f"Trip {tripid} (route {routeid}) failed: {e}")

    return routes, stops, trips, stop_times

# Create rows

def create_rows(routes, stops, trips, stop_times):
    routes_rows = [["route_id", "agency_id", "route_short_name", "route_long_name", "route_type"]]
    for route_id, route_name in routes.items():
        routes_rows.append([route_id, "KSRTC", route_id, route_name, 3])

    stops_rows = [["stop_id", "stop_name", "stop_lat", "stop_lon"]]
    for stop_id, info in stops.items():
        stops_rows.append([stop_id, info["name"], info["lat"], info["lon"]])

    trips_rows = [["route_id", "service_id", "trip_id"]]
    for route_id, trip_set in trips.items():
        for trip_id in trip_set:
            trips_rows.append([route_id, "WEEKDAY", trip_id])

    stop_times_rows = [["trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence"]]
    for trip_id, stop_list in stop_times.items():
        for seq, (stop_id, t) in enumerate(stop_list, start=1):
            stop_times_rows.append([trip_id, t, t, stop_id, seq])

    return routes_rows, trips_rows, stop_times_rows, stops_rows


routes, stops, trips, stop_times = fetch_all()
routes_rows, trips_rows, stop_times_rows, stops_rows = create_rows(routes, stops, trips, stop_times)

# Write GTFS Files

logger.info("Writing GTFS files...")

def write_csv(rows: list[list], path: str):
    df = pd.DataFrame(rows[1:], columns=rows[0]).drop_duplicates()
    df.to_csv(path, index=False)

write_csv(routes_rows, f"{OUTPUT_DIR}/routes.txt")
write_csv(trips_rows, f"{OUTPUT_DIR}/trips.txt")
write_csv(stop_times_rows, f"{OUTPUT_DIR}/stop_times.txt")
write_csv(stops_rows, f"{OUTPUT_DIR}/stops.txt")

start_date = f"{datetime.now().strftime('%Y%m%d')}"
end_date = f"{(datetime.now()+timedelta(days=180)).strftime('%Y%m%d')}"

with open(f"{OUTPUT_DIR}/agency.txt", "w") as f:
    f.write(
        "agency_id,agency_name,agency_url,agency_timezone,agency_phone\n"
        "KSRTC,Karnataka State Road Transport Corporation,https://www.ksrtc.in,Asia/Kolkata,+91 8022483700\n"
    )

with open(f"{OUTPUT_DIR}/calendar.txt", "w") as f:
    f.write(
        "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
        f"WEEKDAY,1,1,1,1,1,1,1,{start_date},{end_date}\n"
    )

with open(f"{OUTPUT_DIR}/feed_info.txt", "w") as f:
    f.write(
        "feed_publisher_name,feed_publisher_url,feed_lang,feed_start_date,feed_end_date,feed_contact_url\n"
        f"BLRTransit,https://blrtransit.com,en,{start_date},{end_date},https://blrtransit.com\n"
    )

# Zip output

logger.info("Compressing GTFS archive...")
gtfs_zip_path = "gtfs.zip"
with zipfile.ZipFile(gtfs_zip_path, "w", zipfile.ZIP_DEFLATED) as zipf:
    for fname in os.listdir(OUTPUT_DIR):
        if fname == ".DS_Store":
            continue
        zipf.write(os.path.join(OUTPUT_DIR, fname), arcname=fname)

uncompressed = sum(os.path.getsize(os.path.join(OUTPUT_DIR, f)) for f in os.listdir(OUTPUT_DIR))
compressed = os.path.getsize(gtfs_zip_path)
ratio = (1 - compressed / uncompressed) * 100 if uncompressed else 0

logger.info(f"GTFS written to {gtfs_zip_path}")
logger.info(f"Uncompressed: {uncompressed/1024:.1f} KB | Compressed: {compressed/1024:.1f} KB | Ratio: {ratio:.1f}%")