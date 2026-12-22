"""
scripts/compute_metrics.py
Calcula indicadores de desempeño (KGE, PBIAS, RMSE, MAE, NSE_log, POD, FAR, CSI)
sobre los CSV que genera scripts/pair_up_obs_sim.py.

Columnas de cada CSV (confirmadas en app/accessor.py): time, obs, sim.
Cada CSV emparejado es UNA corrida (una fecha de pronóstico) de UNA estación y se
llama  <obs>-<nombre>-<sim>-<AAAA-MM-DDTHH>.csv  dentro de data/paired/AAAA-MM-DD/.
Este script lee todas las carpetas, junta las corridas de cada estación y evalúa
por plazo de pronóstico (lead = fecha del valor - fecha de pronóstico, en días):
el plazo 1 reúne el valor de "mañana" de cada corrida, el 2 el de "pasado mañana", etc.
Solo se usan valores con fecha >= fecha de pronóstico y con observación disponible.

Uso (desde la raíz del repositorio):
  python -m scripts.compute_metrics --input-dir data/paired --max-lead 7 \
      --levels-file static/niveles_oficiales.csv --tol 1 --output data/metrics.csv

Umbrales de eventos: solo los niveles oficiales del archivo --levels-file
(columnas estacion, nivel, caudal_m3s). Sin niveles para una estación, se calculan
solo las métricas continuas.
"""
import argparse
import glob
import os
import re

import numpy as np
import pandas as pd

from app.metrics import cargar_niveles, evaluate

PATRON = re.compile(r"^(?P<obs>[^-]+)-(?P<name>.*)-(?P<sim>[^-]+)-(?P<fd>\d{4}-\d{2}-\d{2}T\d{2})$")


def detectar_columnas(df, obs_col, sim_col, time_col, ruta):
    """Usa las columnas indicadas o las deduce por nombre (obs / sim / time)."""
    cols = list(df.columns)
    low = {c: str(c).lower() for c in cols}

    def buscar(indicada, claves, descripcion):
        if indicada:
            if indicada not in cols:
                raise SystemExit(f"{ruta}: no existe la columna '{indicada}'. Columnas: {cols}")
            return indicada
        for c in cols:
            if any(k in low[c] for k in claves):
                return c
        raise SystemExit(f"{ruta}: no pude deducir la columna de {descripcion}. "
                         f"Indícala con el argumento correspondiente. Columnas: {cols}")

    t = buscar(time_col, ["time", "fecha", "date"], "tiempo")
    o = buscar(obs_col, ["obs"], "caudal observado")
    s = buscar(sim_col, ["sim"], "caudal simulado")
    return t, o, s


def leer_corrida(ruta, args):
    base = os.path.splitext(os.path.basename(ruta))[0]
    m = PATRON.match(base)
    if not m:
        print(f"[omitido] nombre no reconocido: {ruta}")
        return None
    df = pd.read_csv(ruta)
    t, o, s = detectar_columnas(df, args.obs_col, args.sim_col, args.time_col, ruta)
    fd = pd.to_datetime(m["fd"], format="%Y-%m-%dT%H", utc=True)
    out = pd.DataFrame({
        "time": pd.to_datetime(df[t], utc=True),
        "obs": pd.to_numeric(df[o], errors="coerce"),
        "sim": pd.to_numeric(df[s], errors="coerce"),
    })
    out["estacion"] = m["obs"]
    out["nombre"] = m["name"]
    out["sim_id"] = m["sim"]
    out["forecast_date"] = fd
    out["lead_dias"] = np.floor((out["time"] - fd).dt.total_seconds() / 86400).astype(int) + 1
    # lead 1 = primer día completo posterior a la fecha de pronóstico
    return out[out["lead_dias"] >= 1]


def serie_diaria(g, freq):
    """Una fila por paso de tiempo (huecos = NaN) para que la tolerancia mida tiempo real."""
    g = g.set_index("time")[["obs", "sim"]].resample(freq).mean()
    return g


def main():
    ap = argparse.ArgumentParser(description="Métricas de validación por estación y plazo")
    ap.add_argument("--input-dir", default="data/paired", help="Raíz con las carpetas AAAA-MM-DD")
    ap.add_argument("--obs-col", default=None, help="Columna de observado (si no, se deduce)")
    ap.add_argument("--sim-col", default=None, help="Columna de simulado (si no, se deduce)")
    ap.add_argument("--time-col", default=None, help="Columna de tiempo (si no, se deduce)")
    ap.add_argument("--max-lead", type=int, default=7, help="Plazo máximo a evaluar, en días")
    ap.add_argument("--freq", default="1D", help="Paso de tiempo de la grilla (default 1D)")
    ap.add_argument("--levels-file", default="static/niveles_oficiales.csv",
                    help="CSV con los niveles oficiales (estacion, nivel, caudal_m3s)")
    ap.add_argument("--tol", type=int, default=0, help="Tolerancia en pasos (default 0)")
    ap.add_argument("--min-n", type=int, default=10, help="Mínimo de pares por evaluación")
    ap.add_argument("--output", default="data/metrics.csv")
    ap.add_argument("--start-forecast-date", type=pd.to_datetime, default=None,
                    help="Si se indica, solo se usan corridas a partir de esa fecha de pronóstico")
    ap.add_argument("--end-forecast-date", type=pd.to_datetime, default=None,
                    help="Si se indica, solo se usan corridas hasta esa fecha de pronóstico")
    ap.add_argument("--estacion", default=None, help="Si se indica, solo se usan corridas de esa estación")
    args = ap.parse_args()

    rutas = sorted(glob.glob(os.path.join(args.input_dir, "**", "*.csv"), recursive=True))
    corridas = [c for c in (leer_corrida(r, args) for r in rutas) if c is not None]
    if not corridas:
        raise SystemExit(f"No encontré CSV emparejados en {args.input_dir}")
    todo = pd.concat(corridas, ignore_index=True)

    if args.start_forecast_date:
        todo = todo[todo["forecast_date"] >= args.start_forecast_date.tz_localize('UTC')]
    if args.end_forecast_date:
        todo = todo[todo["forecast_date"] <= args.end_forecast_date.tz_localize('UTC')]
    if args.estacion:
        todo = todo[todo["estacion"] == args.estacion]

    niveles = cargar_niveles(args.levels_file) if os.path.exists(args.levels_file) else {}
    if not niveles:
        print(f"Aviso: sin niveles oficiales en {args.levels_file}; solo métricas continuas.")

    filas = []
    for (est, nom, sim_id), de in todo.groupby(["estacion", "nombre", "sim_id"]):
        u = niveles.get(str(est), {})
        for lead in range(1, args.max_lead + 1):
            g = de[de["lead_dias"] == lead]
            if g.empty:
                continue
            serie = serie_diaria(g, args.freq)
            if serie.dropna().shape[0] < args.min_n:
                continue
            res = evaluate(serie["obs"].values, serie["sim"].values, u, args.tol)
            filas.append({"estacion": est, "nombre": nom, "sim_id": sim_id,
                          "plazo_dias": lead, "n_corridas": g["forecast_date"].nunique(), **res})

    if not filas:
        raise SystemExit("Ninguna estación/plazo alcanzó el mínimo de pares (--min-n). "
                         "Se necesitan varias fechas de pronóstico con observaciones disponibles.")
    res = pd.DataFrame(filas)
    os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)
    res.to_csv(args.output, index=False)
    print(res.round(3).iloc[:, :14].to_string(index=False))
    print(f"\nResultados completos en {args.output}")


if __name__ == "__main__":
    main()
