"""
app/efficiency.py
Extiende app/accessor.py: calcula, directamente desde la base de datos, los
indicadores KGE, PBIAS, RMSE, MAE, NSE_log y las métricas de eventos (POD, FAR, CSI)
por plazo de pronóstico (lead time) y por estación.

Complementa a get_efficiency_by_lead_time() (que solo entrega NSE, RMSE y MAE).
Usa todas las corridas del MGB guardadas en la base (las que importa
scripts/pair_up_obs_sim.py con save=True), sin pasar por los CSV.

Uso (desde la raíz del repositorio):
  # una estación
  python -m app.efficiency --obs-location AR_INA_19_INA_24_Q --sim-location 1002 \
      --levels-file static/niveles_oficiales.csv --max-lead 7 --tol 1 --output data/metrics_1002.csv
  # todas las estaciones de static/mgb_map.csv (columnas obs, sim, name)
  python -m app.efficiency --mapping-file static/mgb_map.csv \
      --levels-file static/niveles_oficiales.csv --max-lead 7 --output data/metrics.csv

Umbrales de eventos: se toman SOLO de los niveles oficiales (archivo --levels-file, columnas
estacion, nivel, caudal_m3s; ver static/niveles_oficiales.csv). Las métricas POD, FAR y CSI
se calculan por cada nivel oficial de la estación. Si una estación no tiene niveles, se
calculan solo las métricas continuas.
"""
import argparse
import os
from datetime import datetime
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

from .accessor import SENTINEL, config
from .utils import execStmtFetchAll
from .metrics import evaluate, cargar_niveles

SQL_PARES = """
    SELECT
        s.time,
        t_s.forecast_date,
        EXTRACT(EPOCH FROM (s.time - t_s.forecast_date)) AS lead_seconds,
        s.value AS sim,
        o.value AS obs
    FROM timeseries_values s
    JOIN timeseries t_s ON s.series_id = t_s.id
    JOIN timeseries t_o
        ON t_o.location_id = %s
        AND t_o.parameter_id = %s
        AND t_o.forecast_date = %s
    JOIN timeseries_values o
        ON o.series_id = t_o.id
        AND o.time = s.time
    WHERE t_s.location_id = %s
        AND t_s.parameter_id = %s
        AND t_s.forecast_date >= %s
        AND t_s.forecast_date <= %s
        AND s.time >= t_s.forecast_date
        AND s.time >= %s
        AND s.time <= %s
    ORDER BY t_s.forecast_date, s.time
"""


def metricas_por_plazo(
    pares: pd.DataFrame,
    max_lead: int = 7,
    freq: str = "1D",
    umbrales: Optional[Dict[str, float]] = None,
    tol: int = 0,
    min_n: int = 10,
) -> pd.DataFrame:
    """
    pares: DataFrame con columnas time, forecast_date, lead_seconds, obs, sim
    (una fila por valor pronosticado). Agrupa por plazo en días
    (lead 1 = primer día completo posterior a la fecha de pronóstico).
    umbrales: {nombre_nivel: caudal_m3s} con los niveles oficiales de la estación.
    """
    if pares.empty:
        return pd.DataFrame()
    df = pares.copy()
    df["time"] = pd.to_datetime(df["time"], utc=True, cache=False)
    df["obs"] = pd.to_numeric(df["obs"], errors="coerce")
    df["sim"] = pd.to_numeric(df["sim"], errors="coerce")
    df["lead_dias"] = np.floor(df["lead_seconds"].astype(float) / 86400).astype(int) + 1

    u = umbrales or {}
    filas = []
    for lead in range(1, max_lead + 1):
        g = df[df["lead_dias"] == lead]
        if g.empty:
            continue
        # grilla regular: los huecos quedan como NaN para que la tolerancia mida tiempo real
        serie = g.set_index("time")[["obs", "sim"]].resample(freq).mean()
        if serie.dropna().shape[0] < min_n:
            continue
        res = evaluate(serie["obs"].values, serie["sim"].values, u, tol)
        filas.append({"plazo_dias": lead,
                      "n_corridas": g["forecast_date"].nunique(),
                      **res})
    return pd.DataFrame(filas)


def get_metrics_by_lead_time(
    obs_location_id: str,
    sim_location_id: str,
    obs_parameter_id: str = "Q.obs",
    sim_parameter_id: str = "Q.sim",
    start_forecast_date: Optional[datetime] = None,
    end_forecast_date: Optional[datetime] = None,
    timestart: Optional[datetime] = None,
    timeend: Optional[datetime] = None,
    **kwargs,
) -> pd.DataFrame:
    """
    Igual espíritu que get_efficiency_by_lead_time(), con más métricas.
    kwargs: max_lead, freq, umbrales, tol, min_n
    (ver metricas_por_plazo).
    """
    params = (
        str(obs_location_id), obs_parameter_id, SENTINEL,
        str(sim_location_id), sim_parameter_id,
        start_forecast_date or SENTINEL,
        end_forecast_date or datetime.now(),
        timestart or SENTINEL,
        timeend or datetime(2100, 1, 1),
    )
    datos = execStmtFetchAll(config["user_dsn"], SQL_PARES, params)
    return metricas_por_plazo(pd.DataFrame(datos), **kwargs)


def main():
    ap = argparse.ArgumentParser(description="Métricas de validación por estación y plazo (desde la base de datos)")
    ap.add_argument("--obs-location", help="locationId observado (ej. AR_INA_19_INA_24_Q)")
    ap.add_argument("--sim-location", help="locationId simulado (ej. 1002)")
    ap.add_argument("--mapping-file", help="CSV con columnas obs, sim, name (ej. static/mgb_map.csv)")
    ap.add_argument("--obs-parameter", default="Q.obs")
    ap.add_argument("--sim-parameter", default="Q.sim")
    ap.add_argument("--start-forecast-date", type=lambda v: datetime.strptime(v, "%Y-%m-%d"))
    ap.add_argument("--end-forecast-date", type=lambda v: datetime.strptime(v, "%Y-%m-%d"))
    ap.add_argument("--max-lead", type=int, default=7)
    ap.add_argument("--freq", default="1D")
    ap.add_argument("--levels-file", default="static/niveles_oficiales.csv",
                    help="CSV con los niveles oficiales (estacion, nivel, caudal_m3s)")
    ap.add_argument("--tol", type=int, default=0)
    ap.add_argument("--min-n", type=int, default=10)
    ap.add_argument("--output", default="data/metrics.csv")
    a = ap.parse_args()

    if a.mapping_file:
        estaciones = pd.read_csv(a.mapping_file).to_dict("records")
    elif a.obs_location and a.sim_location:
        estaciones = [{"obs": a.obs_location, "sim": a.sim_location, "name": ""}]
    else:
        raise SystemExit("Indique --mapping-file o bien --obs-location y --sim-location")

    niveles = cargar_niveles(a.levels_file) if os.path.exists(a.levels_file) else {}
    if not niveles:
        print(f"Aviso: sin niveles oficiales en {a.levels_file}; solo se calcularán métricas continuas.")

    resultados = []
    for e in estaciones:
        u = niveles.get(str(e["obs"]), {})
        if niveles and not u:
            print(f"[{e['obs']}] sin niveles oficiales: solo métricas continuas")
        try:
            r = get_metrics_by_lead_time(
                str(e["obs"]), str(e["sim"]), a.obs_parameter, a.sim_parameter,
                a.start_forecast_date, a.end_forecast_date,
                max_lead=a.max_lead, freq=a.freq, umbrales=u,
                tol=a.tol, min_n=a.min_n)
        except Exception as ex:
            print(f"[{e['obs']}] error: {ex}")
            continue
        if r.empty:
            print(f"[{e['obs']}] sin datos suficientes")
            continue
        r.insert(0, "sim_id", str(e["sim"]))
        r.insert(0, "nombre", e.get("name", ""))
        r.insert(0, "estacion", str(e["obs"]))
        resultados.append(r)

    if not resultados:
        raise SystemExit("No se obtuvieron resultados.")
    res = pd.concat(resultados, ignore_index=True)
    os.makedirs(os.path.dirname(a.output) or ".", exist_ok=True)
    res.to_csv(a.output, index=False)
    print(res.round(3).iloc[:, :15].to_string(index=False))
    print(f"\nResultados completos en {a.output}")


if __name__ == "__main__":
    main()
