"""Fill hours where public.instantaneous_load has no rows - live polling outages.

The producer only looks back 2 hours, so any longer outage leaves a hole. PJM keeps inst_load
for ~30 days, so only holes inside that window can be filled. The days come from the table:
every UTC day in the window containing an hour with zero rows. Pulled with the producer's own
poll function and written with the consumer's upsert, so rows match the live flow.
"""

from datetime import UTC, datetime, timedelta
import os
from pathlib import Path
import sys
import time

from dotenv import load_dotenv
import gridstatus as gs
from loguru import logger
import pandas as pd
import psycopg2.extras

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "producers"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "consumers"))
from inst_load_consumer import UPSERT
from inst_load_producer import poll_pjm_inst_load

from gridcast.config import PROCESSED_DATA_DIR, get_connection, setup_logging

load_dotenv()
setup_logging()

RETENTION_DAYS = 29
REQUEST_SPACING_S = 10.5


def main():
    zones = pd.read_csv(PROCESSED_DATA_DIR / "pjm_weather_zones.csv")
    zone_ids = ["RTO"] + zones["zone_id"].unique().tolist()
    pjm = gs.PJM(api_key=os.environ["PJM_API_KEY"], retries=6)

    conn = get_connection()
    cur = conn.cursor()
    cur.execute("""
        select distinct (h at time zone 'UTC')::date
        from generate_series(date_trunc('hour', now() - %s * interval '1 day'), date_trunc('hour', now()) - interval '1 hour', interval '1 hour') h
        where not exists (select 1 from instantaneous_load x where date_trunc('hour', x.time) = h)
        order by 1
    """, (RETENTION_DAYS,))
    days = [r[0] for r in cur.fetchall()]
    logger.info(f"days with empty hours: {[str(d) for d in days]}")

    written = 0
    for day in days:
        start = datetime(day.year, day.month, day.day, tzinfo=UTC)
        end = min(start + timedelta(days=1), datetime.now(UTC))
        records = poll_pjm_inst_load(pjm, start, end, zone_ids).to_dict(orient="records")
        psycopg2.extras.execute_batch(cur, UPSERT, records, page_size=5000)
        written += len(records)
        logger.info(f"{day}: upserted {len(records)} rows")
        time.sleep(REQUEST_SPACING_S)
    conn.close()
    logger.success(f"Backfilled {written} instantaneous_load rows across {len(days)} day(s)")


if __name__ == "__main__":
    main()
