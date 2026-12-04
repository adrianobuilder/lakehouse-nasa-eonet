"""Collect monthly NASA EONET responses and preserve their original JSON bytes."""

import argparse
import json
from calendar import monthrange
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API = "https://eonet.gsfc.nasa.gov/api/v3/events"
CATEGORIES = ("wildfires", "severeStorms")
RETRYABLE = {429, 500, 502, 503, 504}


def monthly_windows(start: date, end: date):
    """Yield inclusive, non-overlapping UTC date windows."""
    if start > end:
        raise ValueError("A data inicial deve ser anterior ou igual à data final.")
    cursor = start
    while cursor <= end:
        last = cursor.replace(day=monthrange(cursor.year, cursor.month)[1])
        upper = min(last, end)
        yield cursor, upper
        if upper == end:
            break
        cursor = upper + timedelta(days=1)


def count_events(body: bytes) -> int:
    payload = json.loads(body)
    events = payload.get("events") if isinstance(payload, dict) else None
    if not isinstance(events, list) or any(not isinstance(event, dict) for event in events):
        raise ValueError("A resposta EONET deve conter uma lista de objetos em events.")
    return len(events)


def fetch_window(category: str, start: date, end: date) -> bytes:
    if category not in CATEGORIES:
        raise ValueError(f"Categoria fora do escopo: {category}")
    if start > end:
        raise ValueError("Janela de coleta invertida.")
    query = urlencode({"category": category, "start": start, "end": end, "status": "all"})
    request = Request(f"{API}?{query}", headers={"Accept": "application/json"})
    for attempt in range(3):
        try:
            with urlopen(request, timeout=30) as response:
                return response.read()
        except HTTPError as error:
            if error.code not in RETRYABLE or attempt == 2:
                raise
            retry_after = error.headers.get("Retry-After", "")
            if retry_after.isdigit():
                delay = int(retry_after)
                if delay > 30:
                    raise
                sleep(delay)
                continue
            if retry_after:
                raise
        except (URLError, TimeoutError):
            if attempt == 2:
                raise
        sleep(2 ** attempt)


def collect_window(landing: Path, category: str, start: date, end: date):
    body = fetch_window(category, start, end)
    expected = count_events(body)
    collected_at = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    folder = landing / category / f"janela={start}_{end}"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{collected_at}.json"
    temporary = None
    try:
        with NamedTemporaryFile(dir=folder, prefix=".", suffix=".part", delete=False) as staging:
            temporary = Path(staging.name)
            staging.write(body)
        saved = temporary.read_bytes()
        if count_events(saved) != expected or saved != body:
            raise ValueError("O arquivo gravado diverge da resposta original.")
        temporary.replace(target)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return target, expected


def main():
    parser = argparse.ArgumentParser(description="Colete respostas mensais do catálogo NASA EONET.")
    parser.add_argument("--categoria", choices=CATEGORIES, required=True)
    parser.add_argument("--inicio", type=date.fromisoformat, required=True)
    parser.add_argument("--fim", type=date.fromisoformat, required=True)
    parser.add_argument("--landing", type=Path, default=Path("data/landing"))
    args = parser.parse_args()
    for start, end in monthly_windows(args.inicio, args.fim):
        path, events = collect_window(args.landing, args.categoria, start, end)
        print(f"{args.categoria} {start} a {end} | {events} eventos | {path}", flush=True)


if __name__ == "__main__":
    main()
