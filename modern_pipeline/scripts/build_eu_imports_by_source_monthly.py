"""Build monthly EU27 gas imports by source (Figure 5) from gas_import_daily.

Same shape as build_bloomberg_lng_monthly (Figure 4): one MongoDB document per
completed month, which the beach page sums to quarters in the browser.

Inputs
  * gas_import_daily: pipeline source/route groups (legacy_excel_v5) and the ALSI LNG total
    (gie_alsi_lng_terminals_v3), in valueMcm as Figure 1 does.
  * eu27_monthly_by_origin.csv from build_bloomberg_lng_monthly: monthly LNG origin shares.

Method
  * LNG by origin = monthly ALSI send-out x that month's Bloomberg origin share.
  * Russia = Nord Stream + Yamal + Ukraine Gas Transit + Turkstream + Russia LNG.
  * Norway and Algeria = pipeline + LNG. Other LNG = total LNG minus Russia, US, Norway, Algeria.
  * UK = gross imports. Azerbaijan and Libya are pipeline only.
  * A month is written only if every pipeline source group and UK has all its days and the LNG month
    is complete with an origin split. An ended route group counts as 0.

Examples
    python3 -m modern_pipeline.scripts.build_eu_imports_by_source_monthly --dry-run
    python3 -m modern_pipeline.scripts.build_eu_imports_by_source_monthly --write
"""

from __future__ import annotations

import argparse
import calendar
import datetime as dt
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
from pymongo import UpdateOne

from modern_pipeline.db import get_database
from modern_pipeline.scripts.build_bloomberg_lng_monthly import DEFAULT_OUTPUT_DIR as BLOOMBERG_OUTPUT_DIR

DEFAULT_ORIGIN_CSV = BLOOMBERG_OUTPUT_DIR / "eu27_monthly_by_origin.csv"
DEFAULT_OUTPUT_DIR = Path("modern_pipeline/output/eu_imports_by_source")
DEFAULT_SNAPSHOT_DIR = Path("modern_pipeline/snapshots")
DEFAULT_DAILY_COLLECTION = "gas_import_daily"
DEFAULT_COLLECTION = "eu_imports_by_source_monthly"
DEFAULT_PIPELINE_MANIFEST = "legacy_excel_v5"
DEFAULT_LNG_MANIFEST = "gie_alsi_lng_terminals_v3"
DEFAULT_SERIES_START = dt.date(2021, 1, 1)  # Figure 5 starts in Q1 2021

# Pipeline source groups that decide whether a month is complete (UK is added separately).
SOURCE_GROUPS = ["Russia", "Norway", "Algeria", "Azerbaijan", "Libya"]
ROUTE_GROUPS = ["Nord Stream", "Yamal (BY,PL)", "Ukraine Gas Transit", "Turkstream"]
# Bloomberg origin -> the buckets Figure 5 needs; every other origin is "Other".
ORIGIN_TO_BUCKET = {"Russia": "Russia", "United States": "US", "Norway": "Norway", "Algeria": "Algeria"}

# Published series, in the stacking order of the chart (bottom first).
TOTAL_SERIES = ["Russia", "Norway", "Algeria", "Other LNG", "US LNG", "UK", "Azerbaijan", "Libya"]
# Document key -> column in the monthly table ("Russian routes" tab, bottom first).
ROUTE_SERIES = {
    "Nord Stream": "Nord Stream",
    "Yamal (BY,PL)": "Yamal (BY,PL)",
    "Ukraine Transit": "Ukraine Gas Transit",
    "Turkstream": "Turkstream",
    "Russia LNG": "Russia LNG",
}

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build monthly EU27 gas imports by source (Figure 5) from gas_import_daily."
    )
    parser.add_argument("--origin-csv", type=Path, default=DEFAULT_ORIGIN_CSV,
                        help=f"Bloomberg origin CSV. Default: {DEFAULT_ORIGIN_CSV}.")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR,
                        help=f"Directory for CSV outputs. Default: {DEFAULT_OUTPUT_DIR}.")
    parser.add_argument("--snapshot-dir", type=Path, default=DEFAULT_SNAPSHOT_DIR,
                        help=f"Directory for the build metadata JSON. Default: {DEFAULT_SNAPSHOT_DIR}.")
    parser.add_argument("--daily-collection", default=DEFAULT_DAILY_COLLECTION,
                        help=f"Curated daily collection to read. Default: {DEFAULT_DAILY_COLLECTION}.")
    parser.add_argument("--manifest-version", default=DEFAULT_PIPELINE_MANIFEST,
                        help=f"Pipeline manifest version. Default: {DEFAULT_PIPELINE_MANIFEST}.")
    parser.add_argument("--lng-manifest-version", default=DEFAULT_LNG_MANIFEST,
                        help=f"ALSI LNG manifest version. Default: {DEFAULT_LNG_MANIFEST}.")
    parser.add_argument("--series-start", default=DEFAULT_SERIES_START.isoformat(),
                        help=f"Drop months before this date. Default: {DEFAULT_SERIES_START.isoformat()}.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Build and summarize without writing files or MongoDB.")
    parser.add_argument("--write", action="store_true",
                        help="Upsert the monthly documents into MongoDB.")
    parser.add_argument("--collection", default=DEFAULT_COLLECTION,
                        help=f"MongoDB collection in GAS_IMPORTS_DB. Default: {DEFAULT_COLLECTION}.")
    return parser.parse_args()


# ---------- loading ----------
def load_daily(args: argparse.Namespace, series_start: dt.date) -> pd.DataFrame:
    """Daily rows for the pipeline source/route groups and the ALSI LNG total."""
    start = dt.datetime(series_start.year, series_start.month, series_start.day)
    query: Dict[str, Any] = {
        "date": {"$gte": start},
        "$or": [
            {"manifestVersion": args.manifest_version,
             "aggregationLevel": {"$in": ["source_group", "route_group"]}},
            {"manifestVersion": args.lng_manifest_version,
             "aggregationLevel": "source_group", "seriesKey": "LNG"},
        ],
    }
    projection = {"_id": 0, "date": 1, "seriesKey": 1, "aggregationLevel": 1,
                  "manifestVersion": 1, "flowConcept": 1, "valueMcm": 1}
    rows = list(get_database()[args.daily_collection].find(query, projection))
    if not rows:
        raise RuntimeError(f"No rows found in {args.daily_collection} for the requested manifests")
    return pd.DataFrame(rows)


def load_origin_shares(path: Path) -> pd.DataFrame:
    """Monthly share of EU27 LNG by origin bucket (Russia, US, Norway, Algeria, Other); rows sum to 1.

    Isolated here so the source can later move from the local CSV to MongoDB.
    """
    if not path.exists():
        raise FileNotFoundError(f"{path} not found. Run build_bloomberg_lng_monthly first.")
    origins = pd.read_csv(path, parse_dates=["month"])
    origins["period"] = origins["month"].dt.to_period("M")
    origins["bucket"] = origins["origin"].map(ORIGIN_TO_BUCKET).fillna("Other")
    wide = origins.pivot_table(index="period", columns="bucket", values="valueMcm", aggfunc="sum").fillna(0.0)
    for bucket in ["Russia", "US", "Norway", "Algeria", "Other"]:
        if bucket not in wide:
            wide[bucket] = 0.0
    return wide.div(wide.sum(axis=1), axis=0)


# ---------- assembly (pure pandas, no MongoDB) ----------
def _to_months(rows: pd.DataFrame) -> pd.DataFrame:
    """Sum daily mcm to months and flag months that have every calendar day."""
    grouped = rows.groupby(rows["date"].dt.to_period("M"))
    out = pd.DataFrame({"value": grouped["valueMcm"].sum(), "days": grouped["date"].nunique()})
    out["complete"] = [days == period.days_in_month for period, days in zip(out.index, out["days"])]
    return out


def build_monthly_table(daily: pd.DataFrame, shares: pd.DataFrame, series_start: dt.date) -> pd.DataFrame:
    """One row per month (PeriodIndex) with the published series, route series and a `complete` flag."""
    d = daily.copy()
    d["date"] = pd.to_datetime(d["date"])
    d["valueMcm"] = pd.to_numeric(d["valueMcm"], errors="coerce").fillna(0.0)
    pipe = d[d["seriesKey"] != "LNG"]
    lng = d[d["seriesKey"] == "LNG"]

    def months(key: str, level: str, flow: str = "gross_import") -> pd.DataFrame:
        rows = pipe[(pipe["seriesKey"] == key) & (pipe["aggregationLevel"] == level)
                    & (pipe["flowConcept"] == flow)]
        return _to_months(rows)

    values: Dict[str, pd.Series] = {}
    complete: Dict[str, pd.Series] = {}
    for key in SOURCE_GROUPS:
        result = months(key, "source_group")
        values[f"{key} pipe"], complete[key] = result["value"], result["complete"]
    uk = months("UK", "source_group", "gross_import")  # gross, not net: matches the published chart
    values["UK"], complete["UK"] = uk["value"], uk["complete"]
    for key in ROUTE_GROUPS:  # an ended route has no rows: that is 0, not a gap
        values[key] = months(key, "route_group")["value"]

    # LNG by origin = ALSI monthly send-out x Bloomberg monthly origin share
    lng_month = _to_months(lng)
    lng_total = lng_month.loc[lng_month["complete"], "value"]
    by_origin = shares.mul(lng_total, axis=0).dropna()  # only months with both sources
    values["LNG total"] = by_origin.sum(axis=1)
    for bucket in ["Russia", "US", "Norway", "Algeria"]:
        values[f"{bucket} LNG"] = by_origin[bucket]
    values["Other LNG"] = values["LNG total"] - by_origin[["Russia", "US", "Norway", "Algeria"]].sum(axis=1)

    table = pd.DataFrame(values).sort_index()
    table[ROUTE_GROUPS] = table[ROUTE_GROUPS].fillna(0.0)
    table["Russia"] = table[ROUTE_GROUPS].sum(axis=1) + table["Russia LNG"]
    table["Norway"] = table["Norway pipe"] + table["Norway LNG"]
    table["Algeria"] = table["Algeria pipe"] + table["Algeria LNG"]
    table["Azerbaijan"] = table["Azerbaijan pipe"]
    table["Libya"] = table["Libya pipe"]

    pipe_complete = pd.DataFrame(complete).reindex(table.index).eq(True).all(axis=1)
    lng_complete = table["LNG total"].notna()
    table["complete"] = pipe_complete & lng_complete
    return table.loc[table.index >= pd.Period(series_start, "M")]


def month_end_datetime(period: pd.Period) -> dt.datetime:
    """Month-end date, like the Bloomberg `month` field in bloomberg_lng_monthly."""
    return dt.datetime(period.year, period.month, calendar.monthrange(period.year, period.month)[1])


def monthly_documents(table: pd.DataFrame) -> List[Dict[str, Any]]:
    updated_at = dt.datetime.now(dt.timezone.utc)
    docs: List[Dict[str, Any]] = []
    for period, row in table[table["complete"]].iterrows():
        month = month_end_datetime(period)
        values = {name: float(row[name]) for name in TOTAL_SERIES}
        docs.append({
            "month": month,
            "year": month.year,
            "monthNumber": month.month,
            "reporter": "EU27",
            "unit": "mcm",
            "granularity": "month",
            "values": values,
            "russianRoutes": {key: float(row[column]) for key, column in ROUTE_SERIES.items()},
            "totalMcm": float(sum(values.values())),
            "source": "gas_import_daily+bloomberg_origin_shares",
            "updatedAt": updated_at,
        })
    return docs


def quarterly_review(table: pd.DataFrame) -> pd.DataFrame:
    """Sum complete months to quarters, exactly as the beach page does. Review only, not stored."""
    months = table[table["complete"]]
    grouped = months[TOTAL_SERIES].groupby(months.index.asfreq("Q"))
    quarters = grouped.sum()
    quarters["complete"] = grouped.size() == 3
    return quarters


# ---------- MongoDB ----------
def ensure_indexes(collection_name: str) -> None:
    collection = get_database()[collection_name]
    collection.create_index("month", unique=True)
    collection.create_index([("year", 1), ("monthNumber", 1)])


def upsert_months(collection_name: str, docs: List[Dict[str, Any]]) -> Dict[str, int]:
    if not docs:
        return {"matched": 0, "modified": 0, "upserted": 0, "deleted": 0}

    ensure_indexes(collection_name)
    collection = get_database()[collection_name]
    months = [doc["month"] for doc in docs]
    deleted = collection.delete_many({"month": {"$nin": months}}).deleted_count
    operations = [UpdateOne({"month": doc["month"]}, {"$set": doc}, upsert=True) for doc in docs]
    result = collection.bulk_write(operations, ordered=False)
    return {
        "matched": result.matched_count,
        "modified": result.modified_count,
        "upserted": len(result.upserted_ids),
        "deleted": deleted,
    }


# ---------- reporting and files ----------
def summarize(table: pd.DataFrame, docs: List[Dict[str, Any]]) -> None:
    pd.set_option("display.width", 220)
    pd.set_option("display.max_columns", 30)
    complete = table[table["complete"]]
    print(f"Months built: {len(table)} ({table.index.min()} to {table.index.max()})")
    print(f"Complete months written: {len(docs)} ({complete.index.min()} to {complete.index.max()})")
    skipped = [str(p) for p in table.index[~table["complete"]]]
    if skipped:
        print(f"Incomplete months skipped (shown as gaps): {', '.join(skipped)}")
    quarters = quarterly_review(table)
    print("\nQuarters summed from complete months, mcm (complete=False is not shown by the page):")
    print(quarters.tail(8).round(0).to_string())


def write_outputs(table: pd.DataFrame, docs: List[Dict[str, Any]], args: argparse.Namespace,
                  series_start: dt.date) -> None:
    args.output_dir.mkdir(parents=True, exist_ok=True)
    args.snapshot_dir.mkdir(parents=True, exist_ok=True)
    monthly_csv = args.output_dir / "eu27_monthly_by_source.csv"
    quarterly_csv = args.output_dir / "eu27_quarterly_by_source.csv"
    metadata_json = args.snapshot_dir / "eu_imports_by_source_build.json"

    columns = TOTAL_SERIES + [c for c in ROUTE_SERIES.values() if c not in TOTAL_SERIES] + ["complete"]
    monthly = table[columns].copy()
    monthly.insert(0, "month", [month_end_datetime(p).date().isoformat() for p in monthly.index])
    monthly.round(3).to_csv(monthly_csv, index=False)
    quarterly_review(table).round(3).rename_axis("quarter").to_csv(quarterly_csv)

    metadata = {
        "source": "gas_import_daily + Bloomberg origin shares",
        "dailyCollection": args.daily_collection,
        "pipelineManifestVersion": args.manifest_version,
        "lngManifestVersion": args.lng_manifest_version,
        "originCsv": str(args.origin_csv),
        "seriesStart": series_start.isoformat(),
        "totalSeries": TOTAL_SERIES,
        "routeSeries": list(ROUTE_SERIES),
        "monthsWritten": len(docs),
        "notes": [
            "Volumes use valueMcm from the manifests (Figure 1 conversions), not 10.3 kWh/m3 everywhere.",
            "UK is gross imports. Russia is the sum of the four route groups plus Russian LNG.",
            "LNG by origin is monthly ALSI send-out times the monthly Bloomberg origin share.",
            "Only months with every day (pipelines) and a full LNG month are written.",
        ],
        "builtAt": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    metadata_json.write_text(json.dumps(metadata, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"\nMonthly CSV: {monthly_csv}")
    print(f"Quarterly review CSV: {quarterly_csv}")
    print(f"Build metadata: {metadata_json}")


def main() -> None:
    args = parse_args()
    series_start = dt.date.fromisoformat(args.series_start)
    daily = load_daily(args, series_start)
    shares = load_origin_shares(args.origin_csv)
    table = build_monthly_table(daily, shares, series_start)
    docs = monthly_documents(table)
    summarize(table, docs)

    if args.dry_run:
        print("\nDry run: no files written.")
        return

    write_outputs(table, docs, args, series_start)

    if args.write:
        result = upsert_months(args.collection, docs)
        print(
            f"\nMongoDB {args.collection}: "
            f"upserted={result['upserted']}, matched={result['matched']}, "
            f"modified={result['modified']}, deleted={result['deleted']}"
        )


if __name__ == "__main__":
    main()
