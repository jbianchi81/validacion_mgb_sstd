"""
app/metrics.py
Indicadores de desempeño para comparar caudal observado (O) y simulado/pronosticado (P).

Continuos : KGE (con r, alpha, beta), PBIAS, RMSE, MAE, NSE_log
Eventos   : A, B, C, D, POD, FAR, CSI frente a un umbral de alerta

PBIAS usa la convención de Gupta: positivo = el modelo subestima.
"""
import numpy as np
import pandas as pd
from typing import Dict, Optional


def clean(obs, sim):
    """Arreglos float sin pares con datos faltantes."""
    o = np.asarray(obs, dtype=float)
    s = np.asarray(sim, dtype=float)
    if o.shape != s.shape:
        raise ValueError("obs y sim deben tener la misma longitud")
    m = ~(np.isnan(o) | np.isnan(s))
    return o[m], s[m]


def kge(obs, sim):
    """KGE = 1 - sqrt((r-1)^2 + (alpha-1)^2 + (beta-1)^2). Devuelve (kge, r, alpha, beta)."""
    o, s = clean(obs, sim)
    r = np.corrcoef(o, s)[0, 1]
    alpha = np.std(s) / np.std(o)
    beta = np.mean(s) / np.mean(o)
    return 1 - np.sqrt((r - 1) ** 2 + (alpha - 1) ** 2 + (beta - 1) ** 2), r, alpha, beta


def pbias(obs, sim):
    """PBIAS (%) = 100 * sum(O - P) / sum(O)."""
    o, s = clean(obs, sim)
    return 100.0 * np.sum(o - s) / np.sum(o)


def rmse(obs, sim):
    o, s = clean(obs, sim)
    return float(np.sqrt(np.mean((s - o) ** 2)))


def mae(obs, sim):
    o, s = clean(obs, sim)
    return float(np.mean(np.abs(s - o)))


def nse_log(obs, sim, epsilon=None):
    """NSE sobre ln(Q + epsilon). epsilon por defecto = 1 % de la media observada."""
    o, s = clean(obs, sim)
    if epsilon is None:
        epsilon = 0.01 * np.mean(o)
    # caudales negativos no tienen sentido físico: se acotan a 0 antes del log
    o, s = np.clip(o, 0, None), np.clip(s, 0, None)
    lo, ls = np.log(o + epsilon), np.log(s + epsilon)
    return float(1 - np.sum((lo - ls) ** 2) / np.sum((lo - lo.mean()) ** 2))


def contingency(obs, sim, threshold, tol=0):
    """
    Cuenta A (aciertos), B (falsas alarmas), C (fallos), D (negativos correctos).
    Las series deben estar en una grilla temporal regular (una posición = un paso);
    los pasos sin dato se dejan como NaN y NO se cuentan, pero conservan su posición,
    de modo que la ventana de tolerancia (+-tol pasos) mide tiempo real.
    """
    o = np.asarray(obs, dtype=float)
    s = np.asarray(sim, dtype=float)
    if o.shape != s.shape:
        raise ValueError("obs y sim deben tener la misma longitud")
    valido = ~(np.isnan(o) | np.isnan(s))
    ev_o = (o > threshold) & valido
    ev_s = (s > threshold) & valido
    k = np.ones(2 * tol + 1, dtype=int)
    s_cerca = np.convolve(ev_s.astype(int), k, mode="same") > 0
    o_cerca = np.convolve(ev_o.astype(int), k, mode="same") > 0
    A = int(np.sum(ev_o & s_cerca))
    C = int(np.sum(ev_o & ~s_cerca))
    B = int(np.sum(ev_s & ~o_cerca))
    D = int(np.sum(valido & ~ev_o & ~ev_s))
    return A, B, C, D


def pod(A, C):
    return A / (A + C) if (A + C) else np.nan


def far(A, B):
    return B / (A + B) if (A + B) else np.nan


def csi(A, B, C):
    return A / (A + B + C) if (A + B + C) else np.nan


def evaluate(obs, sim, thresholds=None, tol=0):
    """
    Devuelve un dict con las métricas continuas y, por cada umbral
    (dict {nombre: valor}), las métricas de eventos.
    """
    o_raw, s_raw = np.asarray(obs, dtype=float), np.asarray(sim, dtype=float)
    o, s = clean(o_raw, s_raw)
    k, r, alpha, beta = kge(o, s)
    out = {"n": len(o), "KGE": k, "r": r, "alpha": alpha, "beta": beta,
           "PBIAS_%": pbias(o, s), "RMSE": rmse(o, s), "MAE": mae(o, s),
           "NSE_log": nse_log(o, s)}
    for name, u in (thresholds or {}).items():
        A, B, C, D = contingency(o_raw, s_raw, u, tol)
        out.update({f"{name}_umbral": u, f"{name}_A": A, f"{name}_B": B,
                    f"{name}_C": C, f"{name}_D": D,
                    f"{name}_POD": pod(A, C), f"{name}_FAR": far(A, B),
                    f"{name}_CSI": csi(A, B, C)})
    return out


def cargar_niveles(ruta: Optional[str]) -> Dict[str, Dict[str, float]]:
    """
    Lee los niveles oficiales de alerta desde un CSV con columnas:
      estacion   : mismo id que la columna 'obs' de static/mgb_map.csv
      nivel      : nombre del nivel oficial (Alerta, Evacuacion, ...)
      caudal_m3s : caudal en m3/s equivalente a ese nivel
    Devuelve {estacion: {nivel: caudal}}. Las filas con caudal vacio se ignoran.
    """
    if not ruta:
        return {}
    df = pd.read_csv(ruta, dtype={"estacion": str})
    faltan = {"estacion", "nivel", "caudal_m3s"} - set(df.columns)
    if faltan:
        raise ValueError(f"{ruta}: faltan las columnas {sorted(faltan)}")
    niveles: Dict[str, Dict[str, float]] = {}
    for _, f in df.iterrows():
        if pd.isna(f["caudal_m3s"]):
            continue
        nombre = "".join(c if c.isalnum() else "_" for c in str(f["nivel"]).strip())
        niveles.setdefault(str(f["estacion"]).strip(), {})[nombre] = float(f["caudal_m3s"])
    return niveles
