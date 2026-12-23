import pandas as pd
import argparse
from app.accessor import Timeseries, download_timeseries
import traceback

### DEFAULT PARAMS
default_params = {
    "mapping_file": "static/mgb_map.csv",
    "obs_filterId":  "Tablero_Hydro",
    "output_file": "static/thresholds.csv",
}
###


def run(args):
    df = pd.read_csv(open(args.mapping_file))
    thresholds : pd.DataFrame = pd.DataFrame(columns=["estacion","nivel","caudal_m3s"])
    for i, row in df.iterrows():
        print("Estación %s" % row["obs"])
        try:
            data = download_timeseries(filterId=args.obs_filterId, locationIds = [row["obs"]], parameterIds=["Q.obs"], showThresholds=True)
            ts_list = Timeseries.from_api_response(data, save=False)
            for ts in ts_list:
                if ts.thresholds is not None:
                    print("Umbrales encontrados: %s" % len(ts.thresholds))
                    for th in ts.thresholds:
                        thresholds = pd.concat(
                            [
                                thresholds, 
                                pd.DataFrame([{"estacion": row["obs"], "nivel": th.name, "caudal_m3s": th.value}])
                            ], 
                            ignore_index=True)
        except Exception as e:
            # traceback.print_exc()
            print("Error al descargar datos de la estación %s: %s" % (row["obs"], str(e)))

    thresholds.to_csv(args.output_file, index=False)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Descargar umbrales de caudal de estaciones de SSTD FEWS")

    parser.add_argument(
        "--mapping-file",
        default=default_params["mapping_file"],
    )

    parser.add_argument(
        "--obs-filterId",
        default=default_params["obs_filterId"],
    )
    
    parser.add_argument(
        "--output-file",
        default=default_params["output_file"],
    )
    
    args = parser.parse_args()

    run(args)
    