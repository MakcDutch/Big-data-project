"""Stage immutable daily files from the public OpenAQ archive."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import date, timedelta
from pathlib import Path
import re
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen
from xml.etree import ElementTree


BUCKET = "https://openaq-data-archive.s3.amazonaws.com"
S3_ROOT = "s3://openaq-data-archive"
FILE = re.compile(r"(?:location|loc)-(\d+)-(\d{8})\.csv\.gz$")


def months(start, end):
    """Include an adjacent day for source files organized by local date."""
    current = (start - timedelta(days=1)).replace(day=1)
    while current <= end:
        yield current
        current = (current.replace(day=28) + timedelta(days=4)).replace(day=1)


def read_url(url):
    for attempt in range(3):
        try:
            with urlopen(url, timeout=25) as response:
                return response.read()
        except URLError as error:
            if attempt == 2 or (isinstance(error, HTTPError) and error.code < 429):
                raise
            sleep(2 ** attempt)


def object_keys(prefix):
    query = {"list-type": 2, "prefix": prefix}
    while True:
        page = ElementTree.fromstring(read_url(f"{BUCKET}/?{urlencode(query)}"))
        yield from (key.text for key in page.findall("{*}Contents/{*}Key"))
        token = page.findtext("{*}NextContinuationToken")
        if not token:
            return
        query["continuation-token"] = token


def archive_objects(ids, start, end, list_keys=object_keys):
    def for_prefix(task):
        location_id, month = task
        prefix = f"records/csv.gz/locationid={location_id}/year={month:%Y}/month={month:%m}/"
        keys = []
        for key in list_keys(prefix):
            match = FILE.fullmatch(key.rsplit("/", 1)[-1])
            if match and int(match[1]) == location_id:
                file_day = date.fromisoformat(match[2])
                if start - timedelta(days=1) <= file_day <= end:
                    keys.append(key)
        return keys

    tasks = [(location_id, month) for location_id in ids for month in months(start, end)]
    with ThreadPoolExecutor(max_workers=12) as pool:
        keys = {key for group in pool.map(for_prefix, tasks) for key in group}
    return sorted(keys)


def stage_https(ids, start, end, target):
    keys = archive_objects(ids, start, end)
    if not keys:
        raise RuntimeError("No OpenAQ objects found for the configured station IDs and dates")
    target = Path(target)
    target.mkdir(parents=True, exist_ok=True)

    def download(key):
        dest = target / key.rsplit("/", 1)[-1]
        if not dest.is_file():
            contents = read_url(f"{BUCKET}/{key}")
            if not contents.startswith(b"\x1f\x8b"):
                raise ValueError(f"OpenAQ object is not gzip: {key}")
            partial = dest.with_suffix(".partial")
            partial.write_bytes(contents)
            partial.replace(dest)
        return dest

    with ThreadPoolExecutor(max_workers=16) as pool:
        return list(pool.map(download, keys))


def load_stations(path, countries):
    with Path(path).open(encoding="utf-8", newline="") as source:
        stations = [
            {**row, "location_id": int(row["location_id"])}
            for row in csv.DictReader(source)
            if row["country"] in countries
        ]
    if not stations or len({row["location_id"] for row in stations}) != len(stations):
        raise ValueError("Station metadata must contain one row per ID and cover the requested countries")
    if {row["country"] for row in stations} != set(countries):
        raise ValueError("At least one requested country has no verified metadata")
    return stations


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date-from", type=date.fromisoformat, required=True)
    parser.add_argument("--date-to", type=date.fromisoformat, required=True)
    parser.add_argument("--countries", default="PL,CZ")
    parser.add_argument("--metadata", default="data/stations.csv")
    parser.add_argument("--target", required=True)
    args = parser.parse_args()
    stations = load_stations(args.metadata, args.countries.split(","))
    paths = stage_https([row["location_id"] for row in stations], args.date_from, args.date_to, args.target)
    print(f"Staged {len(paths)} OpenAQ gzip files in {args.target}")


if __name__ == "__main__":
    main()
