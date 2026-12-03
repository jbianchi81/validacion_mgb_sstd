import pandas as pd
from app.accessor import get_efficiency_by_forecast_date
from datetime import datetime, timezone, timedelta
import argparse
from pathlib import Path

# genera indicadores de eficiencia agrupados por forecast date y guarda en .csv (1 archivo por fila de --mapping-file (default: static/mgb_map.csv))  

SENTINEL = datetime(1900, 1, 1, tzinfo=timezone.utc)

def parse_date(value: str):
    # Accept YYYY-MM-DD
    return datetime.strptime(value, "%Y-%m-%d")


def parse_datetime_utc(value: str):
    # Accept YYYY-MM-DDTHH:MM
    try:
        dt = datetime.strptime(value, "%Y-%m-%dT%H:%M")
    except Exception:
        dt = datetime.strptime(value, "%Y-%m-%d")
    return dt

## default forecast date
fd = (datetime.now() - timedelta(hours=13)).replace(hour=0, minute=0, second=0, microsecond=0)

## default output_dir root
output_dir_root = "data/scores/by_forecast_date"

### DEFAULT PARAMS
default_params = {
    "mapping_file": "static/mgb_map.csv",
    "output_dir": None,
    "start_forecast_date": SENTINEL,
    "end_forecast_date": datetime.now(),
    "timestart": SENTINEL,
    "timeend": datetime(2100,1,1),
    "min_count": 30,
    "sim_tail": 180,
    "forecast_head": 0
}
###

def run(args):

    df = pd.read_csv(open(args.mapping_file))

    for i, row in df.iterrows():
        print("Estación %s" % row["obs"])
        
        try:
            df_scores = get_efficiency_by_forecast_date(
                row["obs"],
                row["sim"],
                "Q.obs",
                "Q.sim",
                args.start_forecast_date,
                args.end_forecast_date,
                args.timestart,
                args.timeend,
                args.min_count,
                args.sim_tail,
                args.forecast_head
            )

            Path(args.output_dir).mkdir(parents=True, exist_ok=True)
            scores_filename = "%s/%s-%s-%s-scores-by-fd.csv" % (args.output_dir, row["obs"], row["name"].replace(" ","")[0:12], str(row["sim"]))
            df_scores.to_csv(open(scores_filename, "w"), index=False)
        except Exception as e:
            print(str(e))
            continue

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="genera indicadores de eficiencia agrupados por lead time y guarda en .csv (1 archivo por fila de --mapping-file (default: static/mgb_map.csv))")

    # --- DATETIME PARAMS ---

    parser.add_argument(
        "--start-forecast-date",
        type=parse_datetime_utc,
        default=default_params["start_forecast_date"],
        help="Start forecast datetime in UTC (format: YYYY-MM-DDTHH:MM)",
    )

    parser.add_argument(
        "--end-forecast-date",
        type=parse_datetime_utc,
        default=default_params["end_forecast_date"],
        help="End forecast datetime in UTC (format: YYYY-MM-DDTHH:MM)",
    )

    parser.add_argument(
        "--timestart",
        type=parse_date,
        default=default_params["timestart"],
        help="Start date (format: YYYY-MM-DD)",
    )

    parser.add_argument(
        "--timeend",
        type=parse_date,
        default=default_params["timeend"],
        help="End date (format: YYYY-MM-DD)",
    )

    parser.add_argument(
        "--min-count",
        type=int,
        default=default_params["min_count"],
        help="Min count",
    )

    parser.add_argument(
        "--sim-tail",
        type=int,
        default=default_params["sim_tail"],
        help="Número de días previos a la fecha de emisión",
    )

    parser.add_argument(
        "--forecast-head",
        type=int,
        default=default_params["forecast_head"],
        help="Número de días posteriores a la fecha de emisión",
    )

    # --- FILES / FILTERS ---

    parser.add_argument(
        "--mapping-file",
        default=default_params["mapping_file"],
    )

    # --- OUTPUT ---

    parser.add_argument(
        "--output-dir",
        default=default_params["output_dir"],
    )

    args = parser.parse_args()

    args.output_dir = args.output_dir if args.output_dir is not None else output_dir_root

    run(args)