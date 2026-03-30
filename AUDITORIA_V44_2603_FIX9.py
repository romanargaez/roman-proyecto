import os
import hashlib
import time
import pandas as pd
import numpy as np
from lxml import etree
from concurrent.futures import ThreadPoolExecutor as PoolExecutor, as_completed
import multiprocessing

# ─────────────────────────────────────────────────────────────────────────────
# MÓDULO DUCKDB — Base de datos única de auditoría
# Archivo: auditoria.duckdb  (junto al script)
# Tablas:
#   cfdi_cache        → mtime por ruta (índice para skip; resultado en RAM)
#   uuids_cancelados  → UUIDs de CFDIs cancelados/baja/anulados
#   resultados        → DataFrames procesados como columnas reales (no blobs)
#
# Arquitectura:
#   • cfdi_cache: solo persiste ruta+mtime. El resultado del parse vive en
#     _mem_cache (RAM) durante la sesión y se descarta al cerrar. El objetivo
#     es saber en O(1) si un XML cambió, sin guardar blobs de pickle.
#   • resultados: columnas reales → queries SQL directas, sin deserializar.
#   • uuids_cancelados: tabla pequeña, se carga completa al inicio.
# ─────────────────────────────────────────────────────────────────────────────

import sys as _sys_db
_DUCK_PATH = os.path.join(
    os.path.dirname(os.path.abspath(
        _sys_db.executable if getattr(_sys_db, 'frozen', False) else __file__
    )), 'auditoria.duckdb'
)

try:
    import duckdb as _duckdb
    _DUCK_OK = True
except ImportError:
    _duckdb = None
    _DUCK_OK = False
    print("  ✗ duckdb no instalado — ejecuta: pip install duckdb")

# ── Caché en RAM — resultados de parseo XML ───────────────────────────────────
# Formato: ruta → resultado parseado (dict/None)
# _mem_mtime_global: ruta → mtime (float) — para skip O(1) sin tocar DuckDB
import threading as _threading_cache
_mem_cache: dict        = {}
_mem_mtime_global: dict = {}
_mem_cache_lock         = _threading_cache.Lock()
_MEM_CACHE_MAX          = 20_000   # ~20k XMLs en RAM máximo

def _duck_connect():
    """Abre conexión DuckDB. Thread-safe — una conexión por llamada."""
    if not _DUCK_OK:
        raise RuntimeError("duckdb no instalado — ejecuta: pip install duckdb")
    return _duckdb.connect(_DUCK_PATH)


# Conexión persistente para escrituras secuenciales (post-procesamiento por RFC).
# Solo se usa fuera de threads paralelos — nunca dentro del PoolExecutor.
# Se abre lazy en _duck_write() y se reutiliza para evitar abrir/cerrar por RFC.
_duck_write_con = None
_duck_write_lock = _threading_cache.Lock()


def _duck_write():
    """Devuelve la conexión persistente de escritura (lazy init, thread-safe para uso serial)."""
    global _duck_write_con
    if not _DUCK_OK:
        raise RuntimeError("duckdb no instalado")
    if _duck_write_con is None:
        _duck_write_con = _duckdb.connect(_DUCK_PATH)
    return _duck_write_con


def _duck_write_close():
    """Cierra la conexión persistente al terminar el procesamiento."""
    global _duck_write_con
    if _duck_write_con is not None:
        try:
            _duck_write_con.close()
        except Exception:
            pass
        _duck_write_con = None


# Schema de columnas para la tabla resultados
_COLS_VARCHAR = [
    "MADRE_UUID", "MADRE_SERIE", "MADRE_FOLIO",
    "MADRE_RFC_E", "MADRE_NOM_E", "MADRE_REG_E",
    "MADRE_RFC_R", "MADRE_NOM_R", "MADRE_REG_R",
    "MADRE_USO_CFDI", "MADRE_EMISION", "MADRE_AÑO_MES", "MADRE_METODO", "MADRE_AÑO",
    "TIPO_FLUJO", "DESCRIPCION", "CODIGO_SAT", "OBJETO_IMP_MADRE",
    "ESTADO_SAT_MADRE", "ESTADO_SAT_REP",
    "REP_UUID", "REP_FECHA_PAGO", "REP_SERIE", "REP_FOLIO",
    "REP_RFC_E", "REP_NOM_E", "REP_REG_E",
    "REP_RFC_R", "REP_NOM_R", "REP_REG_R", "REP_USO_CFDI",
    "METODO_COBRO", "AÑO_MES_COBRO", "FORMA_PAGO",
    "ESTADO_FLUJO", "ESTADO_DEDUCIBILIDAD", "MOTIVO_ESTADO",
    "ESTADO_PAGO_MADRE", "DESC_REGIMEN_E", "DESC_REGIMEN_R", "DESC_USO_CFDI",
    "CONCENTRACION_RFC", "MATERIALIDAD_SAT", "ALERTAS_SAT", "DUPLICADO_SAT",
    "ALERTAS_CONCEPTOS_M", "ALERTA_REP",
    "_MES_KEY", "_ES_NC",
]

_COLS_DOUBLE = [
    "BASE_16_M", "IVA_16_M",
    "BASE_08_M", "IVA_08_M", "BASE_00_M", "IVA_00_M",
    "BASE_IEPS_M", "IEPS_PRODUCTO_M", "BASE_NO_OBJETO_M", "BASE_EXENTA_M",
    "IVA_RET_MADRE", "ISR_RET_MADRE", "IEPS_RET_MADRE",
    "TOTAL_FACTURA_MADRE", "BASE_ISR_M", "DESCUENTO_M",
    "IEPS_COBRADO", "BASE_IEPS_COBRADO",
    "B16_P", "I16_P", "B08_P", "I08_P", "B00_P", "I00_P",
    "B_NO_OBJ_P", "B_EXENTO_P", "IVA_RET_P", "ISR_RET_P",
    "MONTO_TOTAL_PAGADO", "BASE_ISR",
    "BASE_16", "IVA_16", "BASE_08", "IVA_08", "BASE_00", "IVA_00",
    "_idx_concepto",
]


def _duck_init():
    """Crea las tres tablas DuckDB si no existen."""
    if not _DUCK_OK:
        return
    try:
        cols_varchar = "\n".join(f"    {c}  VARCHAR," for c in _COLS_VARCHAR)
        cols_double  = "\n".join(f"    {c}  DOUBLE," for c in _COLS_DOUBLE)
        with _duck_connect() as con:
            con.execute("""
                CREATE TABLE IF NOT EXISTS cfdi_cache (
                    ruta   VARCHAR NOT NULL PRIMARY KEY,
                    mtime  DOUBLE  NOT NULL,
                    ts     BIGINT  NOT NULL DEFAULT epoch_ms(now())
                )
            """)
            con.execute("""
                CREATE TABLE IF NOT EXISTS uuids_cancelados (
                    uuid     VARCHAR NOT NULL,
                    rfc      VARCHAR NOT NULL,
                    sub_tipo VARCHAR NOT NULL,
                    ts       BIGINT  NOT NULL DEFAULT epoch_ms(now()),
                    PRIMARY KEY (uuid, rfc)
                )
            """)
            con.execute(f"""
                CREATE TABLE IF NOT EXISTS resultados (
                    rfc      VARCHAR NOT NULL,
                    anio     VARCHAR NOT NULL,
                    sub_tipo VARCHAR NOT NULL,
                    huella   VARCHAR,
                    ts       BIGINT  NOT NULL DEFAULT epoch_ms(now()),
{cols_varchar}
{cols_double}
                    extra_json VARCHAR
                )
            """)
            try:
                con.execute("CREATE INDEX IF NOT EXISTS idx_res_rfc_anio ON resultados(rfc, anio, sub_tipo)")
                con.execute("CREATE INDEX IF NOT EXISTS idx_cancel_rfc ON uuids_cancelados(rfc)")
            except Exception:
                pass
            # Migración silenciosa: agregar columnas nuevas si no existen
            for _col in _COLS_VARCHAR + _COLS_DOUBLE:
                try:
                    if _col in _COLS_DOUBLE:
                        con.execute(f'ALTER TABLE resultados ADD COLUMN IF NOT EXISTS "{_col}" DOUBLE')
                    else:
                        con.execute(f'ALTER TABLE resultados ADD COLUMN IF NOT EXISTS "{_col}" VARCHAR')
                except Exception:
                    pass
    except Exception as e:
        print(f"  ✗ DuckDB init error: {e}")


def _duck_diagnostico() -> dict:
    """Devuelve estadísticas del estado de DuckDB e imprime resumen en consola."""
    info = {
        'ok': False,
        'instalado': _DUCK_OK,
        'ruta': _DUCK_PATH,
        'existe': os.path.isfile(_DUCK_PATH),
        'tam_mb': 0.0,
        'n_cache': 0,
        'n_resultados': 0,
        'n_cancelados': 0,
        'rfcs': [],
        'anios': [],
        'escritura_ok': False,
        'error': '',
    }
    if not _DUCK_OK:
        info['error'] = 'duckdb no instalado — ejecuta: pip install duckdb'
        print(f"  ✗ {info['error']}")
        return info
    if info['existe']:
        try:
            info['tam_mb'] = os.path.getsize(_DUCK_PATH) / 1_048_576
        except OSError:
            pass
    try:
        with _duck_connect() as con:
            info['n_cache']      = con.execute("SELECT COUNT(*) FROM cfdi_cache").fetchone()[0]
            info['n_resultados'] = con.execute("SELECT COUNT(*) FROM resultados").fetchone()[0]
            info['n_cancelados'] = con.execute("SELECT COUNT(*) FROM uuids_cancelados").fetchone()[0]
            info['rfcs']  = [r[0] for r in con.execute(
                "SELECT DISTINCT rfc FROM resultados ORDER BY rfc").fetchall()]
            info['anios'] = [r[0] for r in con.execute(
                "SELECT DISTINCT anio FROM resultados ORDER BY anio").fetchall()]
            con.execute("INSERT OR REPLACE INTO cfdi_cache(ruta, mtime) VALUES('__diag__', 0.0)")
            con.execute("DELETE FROM cfdi_cache WHERE ruta='__diag__'")
            info['escritura_ok'] = True
        info['ok'] = True
    except Exception as e:
        info['error'] = str(e)
        print(f"  ✗ DuckDB error: {e}")
        return info

    estado = "✅ OK" if info['escritura_ok'] else "⚠️  SOLO LECTURA"
    print(
        f"  DuckDB {estado} | {info['tam_mb']:.1f} MB | "
        f"caché XMLs: {info['n_cache']:,} | "
        f"resultados: {info['n_resultados']:,} | "
        f"cancelados: {info['n_cancelados']:,}"
    )
    print(f"  Ruta DB: {info['ruta']}")
    return info

# ── Caché TXT por RFC — esquema v3: carpetas por sub_tipo y mes ───────────────
#
# Estructura en disco (VERSION 3):
#   cache_huellas/
#     {RFC}/
#       {AÑO}/                        ← ej: 2026  o  2025_2026
#         meta.txt                    ← resumen global del año: huella + totales
#         Emitidos/
#           {AÑO}-{MM}/               ← ej: 2026-03
#             meta_mes.txt            ← stats del mes: xmls, vigentes, cancelados
#             uuids_vigentes.txt      ← 1 UUID por línea
#             uuids_cancelados.txt    ← 1 UUID por línea (solo si existen)
#         Recibidos/
#           {AÑO}-{MM}/
#             meta_mes.txt
#             uuids_vigentes.txt
#             uuids_cancelados.txt
#
# meta.txt (resumen del año):
#   version=3
#   rfc=AEEF810822H71
#   anio=2026
#   huella=<n_xmls_total>:<suma_mtimes_total>
#   xmls=<n_total>
#   n_vigentes=<n_total>
#   n_cancelados=<n_total>
#   meses_emitidos=01,02,03          ← meses con datos
#   meses_recibidos=01,02,03
#   fecha=2026-03-23 14:05:00
#
# meta_mes.txt (por cada sub_tipo/mes):
#   version=3
#   rfc=AEEF810822H71
#   anio_mes=2026-03
#   sub_tipo=Emitidos
#   huella=<n_xmls_mes>:<suma_mtimes_mes>
#   xmls=12
#   n_vigentes=10
#   n_cancelados=2
#   carpeta_origen=03 MAR            ← nombre real de la carpeta en disco
#   carpeta_cancelados=03 MAR CANCELADOS
#   fecha=2026-03-23 14:05:00
#
# Ventajas sobre v2 (archivos planos en {RFC}/{AÑO}/):
#   • Skip granular por mes: si solo cambia "03 MAR", solo se reprocesa ese mes
#   • Regenerar 2025 no toca el caché de 2026 y viceversa
#   • UUIDs separados por sub_tipo y mes → grep/diff exacto
#   • carpeta_origen registrada → trazabilidad del nombre real en disco
#   • Migración automática desde v2 y v1 (legacy .txt plano)
# ─────────────────────────────────────────────────────────────────────────────

_SUBTIPO_DIRS = ('Emitidos', 'Recibidos')
_EXCL_CANCEL  = ('cancel', 'baja', 'anula')   # palabras que marcan cancelados


# ── Helpers de ruta ───────────────────────────────────────────────────────────

def _txt_cache_base() -> str:
    """Directorio raíz del cache TXT (junto al script/exe)."""
    import sys as _sys
    base = os.path.dirname(os.path.abspath(
        _sys.executable if getattr(_sys, 'frozen', False) else __file__
    ))
    return os.path.join(base, 'cache_huellas')


def _txt_cache_dir() -> str:
    """Devuelve (y crea) el directorio raíz del cache TXT.
    Mantenido por compatibilidad con código externo que lo llame directamente."""
    d = _txt_cache_base()
    os.makedirs(d, exist_ok=True)
    return d


def _txt_cache_carpeta(rfc: str, anio: str) -> str:
    """Devuelve (y crea)  cache_huellas/{RFC}/{AÑO}/"""
    ruta = os.path.join(_txt_cache_base(), rfc.upper(), anio)
    os.makedirs(ruta, exist_ok=True)
    return ruta


def _txt_cache_carpeta_mes(rfc: str, anio: str, sub_tipo: str, anio_mes: str) -> str:
    """
    Devuelve (y crea)  cache_huellas/{RFC}/{AÑO}/{sub_tipo}/{AÑO}-{MM}/
    anio_mes debe venir como '2026-03'
    """
    ruta = os.path.join(_txt_cache_base(), rfc.upper(), anio, sub_tipo, anio_mes)
    os.makedirs(ruta, exist_ok=True)
    return ruta


# ── Rutas legacy (v1: archivo plano) ─────────────────────────────────────────
def _txt_cache_path_legacy(rfc: str, anio: str) -> str:
    return os.path.join(_txt_cache_base(), f"{rfc.upper()}_{anio}.txt")


# ── Rutas de archivos dentro de cada carpeta mes ─────────────────────────────
def _txt_meta_path(rfc: str, anio: str) -> str:
    """meta.txt del año (resumen global)."""
    return os.path.join(_txt_cache_carpeta(rfc, anio), 'meta.txt')


def _txt_meta_mes_path(rfc: str, anio: str, sub_tipo: str, anio_mes: str) -> str:
    return os.path.join(_txt_cache_carpeta_mes(rfc, anio, sub_tipo, anio_mes),
                        'meta_mes.txt')


def _txt_vigentes_path(rfc: str, anio: str, sub_tipo: str, anio_mes: str) -> str:
    return os.path.join(_txt_cache_carpeta_mes(rfc, anio, sub_tipo, anio_mes),
                        'uuids_vigentes.txt')


def _txt_cancelados_path(rfc: str, anio: str, sub_tipo: str, anio_mes: str) -> str:
    return os.path.join(_txt_cache_carpeta_mes(rfc, anio, sub_tipo, anio_mes),
                        'uuids_cancelados.txt')


# ── Leer / escribir UUIDs ─────────────────────────────────────────────────────

def _leer_uuids_txt(ruta: str) -> frozenset:
    """Lee un archivo de UUIDs (1 por línea). Devuelve frozenset vacío si no existe."""
    try:
        if not os.path.isfile(ruta):
            return frozenset()
        with open(ruta, 'r', encoding='utf-8') as fh:
            return frozenset(u.strip() for u in fh if u.strip())
    except Exception:
        return frozenset()


def _escribir_uuids_txt(ruta: str, uuids) -> bool:
    """Escribe un conjunto de UUIDs, 1 por línea, ordenados alfabéticamente."""
    try:
        with open(ruta, 'w', encoding='utf-8') as fh:
            for u in sorted(uuids):
                fh.write(u + '\n')
        return True
    except Exception:
        return False


# ── Leer meta.txt / meta_mes.txt ──────────────────────────────────────────────

def _leer_meta_txt(ruta: str) -> dict:
    """Parsea meta.txt clave=valor. Devuelve dict vacío si falla."""
    try:
        data = {}
        with open(ruta, 'r', encoding='utf-8') as fh:
            for linea in fh:
                linea = linea.strip()
                if '=' not in linea or linea.startswith('#'):
                    continue
                k, v = linea.split('=', 1)
                data[k.strip()] = v.strip()
        return data
    except Exception:
        return {}


# ── Helper: detectar nombre de carpeta mes a partir del nombre real en disco ──

def _nombre_a_anio_mes(nombre_carpeta: str, anio_str: str) -> str:
    """
    Convierte el nombre real de una carpeta de mes al formato 'AAAA-MM'.
    Ejemplos:
      '01 ENE'  → '2026-01'
      '03 MAR'  → '2026-03'
      '2026-03' → '2026-03'   (ya normalizado)
    Devuelve '' si no se puede extraer el número de mes.
    """
    nombre = nombre_carpeta.strip()
    # Ya está normalizado
    if len(nombre) == 7 and nombre[4] == '-' and nombre[:4].isdigit():
        return nombre
    # Intentar extraer los primeros 2 dígitos
    partes = nombre.split()
    if partes and len(partes[0]) <= 2 and partes[0].isdigit():
        return f"{anio_str}-{int(partes[0]):02d}"
    return ''


# ── Calcular huella de un conjunto de archivos XML de una carpeta mes ─────────

def _calcular_huella_mes(rutas_mes: list) -> str:
    """
    Huella rápida (sin leer XML) de un subconjunto de archivos.
    rutas_mes: lista de rutas de XMLs pertenecientes a un mes/sub_tipo.
    """
    n = len(rutas_mes)
    mtime_sum = 0.0
    for ruta in rutas_mes:
        try:
            mtime_sum += round(os.path.getmtime(ruta), 1)
        except OSError:
            pass
    return f"{n}:{mtime_sum:.1f}"


# ═══════════════════════════════════════════════════════════════════════════════
# API PÚBLICA
# ═══════════════════════════════════════════════════════════════════════════════

def _txt_cache_leer(rfc: str, anio: str) -> dict:
    """
    Lee el caché TXT de un RFC/año completo.
    Devuelve dict vacío si no existe o es inválido.

    Campos devueltos (compatibles con versiones anteriores + nuevos):
      huella           str   — huella global del año
      xmls             str   — total XMLs
      n_vigentes       str   — total vigentes
      n_cancelados     str   — total cancelados
      fecha            str   — timestamp último guardado
      uuids_vigentes   frozenset  — unión de todos los meses/sub_tipos
      uuids_cancelados frozenset  — unión de todos los meses/sub_tipos
      meses            dict  — {sub_tipo: {anio_mes: {huella, uuids_vigentes,
                                                       uuids_cancelados, ...}}}

    Migración automática:
      v3 → subcarpetas {AÑO}/{sub_tipo}/{AÑO}-{MM}/
      v2 → uuids_vigentes.txt / uuids_cancelados.txt planos en {AÑO}/
      v1 → archivo plano RFC_AÑO.txt
    """
    rfc_u     = rfc.upper()
    base      = _txt_cache_base()
    meta_ruta = os.path.join(base, rfc_u, anio, 'meta.txt')

    # ── v3: carpetas por sub_tipo y mes ──────────────────────────────────────
    if os.path.isfile(meta_ruta):
        data = _leer_meta_txt(meta_ruta)
        if not data.get('huella'):
            return {}

        try:
            version = int(data.get('version', '2'))
        except (ValueError, TypeError):
            version = 2
        data['meses'] = {}

        if version >= 3:
            # Recorrer subcarpetas sub_tipo → mes
            for st in _SUBTIPO_DIRS:
                st_path = os.path.join(base, rfc_u, anio, st)
                if not os.path.isdir(st_path):
                    continue
                data['meses'][st] = {}
                for mes_dir in sorted(os.listdir(st_path)):
                    mes_path = os.path.join(st_path, mes_dir)
                    if not os.path.isdir(mes_path):
                        continue
                    meta_mes = _leer_meta_txt(os.path.join(mes_path, 'meta_mes.txt'))
                    if not meta_mes.get('huella'):
                        continue
                    meta_mes['uuids_vigentes']   = _leer_uuids_txt(
                        os.path.join(mes_path, 'uuids_vigentes.txt'))
                    meta_mes['uuids_cancelados'] = _leer_uuids_txt(
                        os.path.join(mes_path, 'uuids_cancelados.txt'))
                    data['meses'][st][mes_dir] = meta_mes

            # Unión global para compatibilidad con código que use los campos planos
            all_vig = frozenset()
            all_can = frozenset()
            for st_data in data['meses'].values():
                for mes_data in st_data.values():
                    all_vig |= mes_data.get('uuids_vigentes',   frozenset())
                    all_can |= mes_data.get('uuids_cancelados', frozenset())
            data['uuids_vigentes']   = all_vig
            data['uuids_cancelados'] = all_can

        else:
            # v2: archivos planos — leer y exponer como campo genérico
            vig_ruta = os.path.join(base, rfc_u, anio, 'uuids_vigentes.txt')
            can_ruta = os.path.join(base, rfc_u, anio, 'uuids_cancelados.txt')
            data['uuids_vigentes']   = _leer_uuids_txt(vig_ruta)
            data['uuids_cancelados'] = _leer_uuids_txt(can_ruta)

        return data

    # ── v1: archivo plano legacy RFC_AÑO.txt ─────────────────────────────────
    legacy = _txt_cache_path_legacy(rfc_u, anio)
    if not os.path.isfile(legacy):
        return {}
    try:
        data = {}
        with open(legacy, 'r', encoding='utf-8') as fh:
            for linea in fh:
                linea = linea.strip()
                if '=' not in linea:
                    continue
                k, v = linea.split('=', 1)
                k = k.strip(); v = v.strip()
                if k in ('uuids_vigentes', 'uuids_cancelados'):
                    data[k] = frozenset(u for u in v.split(',') if u)
                else:
                    data[k] = v
        if not data.get('huella'):
            return {}
        data.setdefault('uuids_vigentes',   frozenset())
        data.setdefault('uuids_cancelados', frozenset())
        data['meses'] = {}
        return data
    except Exception:
        return {}


def _txt_cache_leer_mes(rfc: str, anio: str, sub_tipo: str, anio_mes: str) -> dict:
    """
    Lee el caché TXT de un mes/sub_tipo específico.
    anio_mes: '2026-03'
    Devuelve dict vacío si no existe.
    Campos: huella, xmls, n_vigentes, n_cancelados, carpeta_origen,
            carpeta_cancelados, fecha, uuids_vigentes, uuids_cancelados
    """
    rfc_u    = rfc.upper()
    mes_path = os.path.join(_txt_cache_base(), rfc_u, anio, sub_tipo, anio_mes)
    meta_mes = os.path.join(mes_path, 'meta_mes.txt')
    if not os.path.isfile(meta_mes):
        return {}
    data = _leer_meta_txt(meta_mes)
    if not data.get('huella'):
        return {}
    data['uuids_vigentes']   = _leer_uuids_txt(os.path.join(mes_path, 'uuids_vigentes.txt'))
    data['uuids_cancelados'] = _leer_uuids_txt(os.path.join(mes_path, 'uuids_cancelados.txt'))
    return data


def _txt_cache_escribir_mes(rfc: str, anio: str, sub_tipo: str, anio_mes: str,
                             huella_mes: str, n_xmls: int,
                             uuids_vigentes: set   = None,
                             uuids_cancelados: set = None,
                             carpeta_origen: str   = '',
                             carpeta_cancelados: str = '') -> bool:
    """
    Escribe el caché TXT de un mes/sub_tipo individual.

    Genera:
      cache_huellas/{RFC}/{AÑO}/{sub_tipo}/{AÑO}-{MM}/meta_mes.txt
      cache_huellas/{RFC}/{AÑO}/{sub_tipo}/{AÑO}-{MM}/uuids_vigentes.txt
      cache_huellas/{RFC}/{AÑO}/{sub_tipo}/{AÑO}-{MM}/uuids_cancelados.txt

    Parámetros:
      rfc              — RFC del contribuyente
      anio             — año del ejercicio ('2026' o '2025_2026')
      sub_tipo         — 'Emitidos' o 'Recibidos'
      anio_mes         — '2026-03'
      huella_mes       — huella calculada para los XMLs de ese mes
      n_xmls           — total de XMLs en ese mes (vigentes + cancelados)
      uuids_vigentes   — set de UUIDs vigentes del mes
      uuids_cancelados — set de UUIDs cancelados del mes
      carpeta_origen   — nombre real de la carpeta del mes ('03 MAR')
      carpeta_cancelados — nombre de la carpeta de cancelados ('03 MAR CANCELADOS')

    Devuelve True si meta_mes.txt se escribió correctamente.
    """
    try:
        from datetime import datetime as _dt
        rfc_u    = rfc.upper()
        carpeta  = _txt_cache_carpeta_mes(rfc_u, anio, sub_tipo, anio_mes)
        n_vig    = len(uuids_vigentes)   if uuids_vigentes   is not None else 0
        n_can    = len(uuids_cancelados) if uuids_cancelados else 0

        # ── meta_mes.txt (escritura atómica: tmp → rename) ──────────────────
        _tmp_mes = os.path.join(carpeta, 'meta_mes.tmp')
        with open(_tmp_mes, 'w', encoding='utf-8') as fh:
            fh.write(f"version=3\n")
            fh.write(f"rfc={rfc_u}\n")
            fh.write(f"anio_mes={anio_mes}\n")
            fh.write(f"sub_tipo={sub_tipo}\n")
            fh.write(f"huella={huella_mes}\n")
            fh.write(f"xmls={n_xmls}\n")
            fh.write(f"n_vigentes={n_vig}\n")
            fh.write(f"n_cancelados={n_can}\n")
            fh.write(f"carpeta_origen={carpeta_origen}\n")
            fh.write(f"carpeta_cancelados={carpeta_cancelados}\n")
            fh.write(f"fecha={_dt.now():%Y-%m-%d %H:%M:%S}\n")

        # ── uuids_vigentes.txt ────────────────────────────────────────────────
        if uuids_vigentes is not None:
            _escribir_uuids_txt(os.path.join(carpeta, 'uuids_vigentes.txt'),
                                uuids_vigentes)

        # ── uuids_cancelados.txt (solo si hay, borra si ya no hay) ────────────
        can_ruta = os.path.join(carpeta, 'uuids_cancelados.txt')
        if uuids_cancelados:
            _escribir_uuids_txt(can_ruta, uuids_cancelados)
        elif os.path.isfile(can_ruta):
            try:
                os.remove(can_ruta)
            except Exception:
                pass

        os.replace(_tmp_mes, os.path.join(carpeta, 'meta_mes.txt'))
        return True
    except Exception:
        return False


def _txt_cache_escribir(rfc: str, anio: str, huella: str, n_xmls: int,
                        uuids_vigentes:   set = None,
                        uuids_cancelados: set = None,
                        meses_data: dict      = None) -> bool:
    """
    Escribe el meta.txt global del año y delega en _txt_cache_escribir_mes
    para cada mes si se proporciona meses_data.

    meses_data (opcional):
      {
        'Emitidos': {
          '2026-01': {
            'huella': '5:123.4',
            'n_xmls': 5,
            'uuids_vigentes': {...},
            'uuids_cancelados': {...},
            'carpeta_origen': '01 ENE',
            'carpeta_cancelados': '',
          },
          '2026-03': { ... },
        },
        'Recibidos': { ... }
      }

    Si meses_data es None, solo escribe el meta.txt global (comportamiento
    equivalente a v2, útil para skip por DB o mtime donde no hay desglose mes).

    Devuelve True si meta.txt se escribió correctamente.
    """
    try:
        from datetime import datetime as _dt
        rfc_u   = rfc.upper()

        # Si anio es compuesto (ej '2025_2026'), escribir una carpeta por año individual
        # Esto evita acumular carpetas compuestas legacy en cache_huellas
        _anios_escribir = [a for a in anio.split('_') if a.isdigit() and len(a) == 4]
        if not _anios_escribir:
            _anios_escribir = [anio]

        # Si hay múltiples años, separar meses_data por año y llamar recursivamente
        if len(_anios_escribir) > 1:
            _ok_total = True
            for _anio_ind in _anios_escribir:
                # Filtrar meses_data solo con meses de este año
                _md_ind = None
                if meses_data:
                    _md_ind = {}
                    for _st, _meses in meses_data.items():
                        _meses_anio = {am: md for am, md in _meses.items()
                                       if am.startswith(_anio_ind)}
                        if _meses_anio:
                            _md_ind[_st] = _meses_anio
                    if not _md_ind:
                        _md_ind = None
                # Extraer sub-huella del año individual desde la huella global
                # Formato global: '2024:n:s|2025:n:s' — para cada año, guardar solo su parte
                _huella_ind = huella  # fallback: huella global completa
                if huella and '|' in huella:
                    for _parte in huella.split('|'):
                        _bits = _parte.split(':', 1)
                        if len(_bits) == 2 and _bits[0] == _anio_ind:
                            _huella_ind = _parte  # 'YYYY:n:suma' — solo este año
                            break
                _ok_total = _txt_cache_escribir(
                    rfc, _anio_ind, _huella_ind, n_xmls,
                    uuids_vigentes=uuids_vigentes,
                    uuids_cancelados=uuids_cancelados,
                    meses_data=_md_ind,
                ) and _ok_total
            return _ok_total

        # Año individual — escribir normalmente
        anio = _anios_escribir[0]
        carpeta = _txt_cache_carpeta(rfc_u, anio)

        n_vig = len(uuids_vigentes)   if uuids_vigentes   is not None else 0
        n_can = len(uuids_cancelados) if uuids_cancelados else 0

        # Recopilar qué meses hay por sub_tipo para el meta global
        meses_emit = sorted(meses_data.get('Emitidos', {}).keys()) if meses_data else []
        meses_rec  = sorted(meses_data.get('Recibidos', {}).keys()) if meses_data else []

        # ── meta.txt global del año ───────────────────────────────────────────
        _tmp_meta = os.path.join(carpeta, 'meta.tmp')
        with open(_tmp_meta, 'w', encoding='utf-8') as fh:
            fh.write(f"version=3\n")
            fh.write(f"rfc={rfc_u}\n")
            fh.write(f"anio={anio}\n")
            fh.write(f"huella={huella}\n")
            fh.write(f"xmls={n_xmls}\n")
            fh.write(f"n_vigentes={n_vig}\n")
            fh.write(f"n_cancelados={n_can}\n")
            fh.write(f"meses_emitidos={','.join(meses_emit)}\n")
            fh.write(f"meses_recibidos={','.join(meses_rec)}\n")
            fh.write(f"fecha={_dt.now():%Y-%m-%d %H:%M:%S}\n")

        # ── Escribir cada mes si se proporcionaron datos ──────────────────────
        if meses_data:
            for st, meses in meses_data.items():
                for anio_mes, md in meses.items():
                    _txt_cache_escribir_mes(
                        rfc_u, anio, st, anio_mes,
                        huella_mes         = md.get('huella', '0:0.0'),
                        n_xmls             = md.get('n_xmls', 0),
                        uuids_vigentes     = md.get('uuids_vigentes'),
                        uuids_cancelados   = md.get('uuids_cancelados'),
                        carpeta_origen     = md.get('carpeta_origen', ''),
                        carpeta_cancelados = md.get('carpeta_cancelados', ''),
                    )

        os.replace(_tmp_meta, os.path.join(carpeta, 'meta.txt'))
        print(f"  💾 TXT escrito: {os.path.join(carpeta, 'meta.txt')}")
        return True
    except Exception as _e_txt:
        print(f"  ❌ TXT ERROR {rfc}/{anio}: {_e_txt}")
        import traceback as _tb_txt; _tb_txt.print_exc()
        return False


def _txt_cache_migrar_compuestos():
    """
    Migra carpetas compuestas legacy (ej: cache_huellas/RFC/2025_2026/)
    a carpetas individuales (cache_huellas/RFC/2025/ + cache_huellas/RFC/2026/).
    Se llama una vez al iniciar ejecutar_auditoria_ejercicio.
    """
    import shutil
    base = _txt_cache_base()
    if not os.path.isdir(base):
        return
    try:
        for rfc_dir in os.listdir(base):
            rfc_path = os.path.join(base, rfc_dir)
            if not os.path.isdir(rfc_path):
                continue
            for carpeta_anio in list(os.listdir(rfc_path)):
                # Solo carpetas compuestas con '_': 2025_2026, 2020_2021_2022...
                if '_' not in carpeta_anio:
                    continue
                partes = carpeta_anio.split('_')
                if not all(p.isdigit() and len(p) == 4 for p in partes):
                    continue
                ruta_compuesta = os.path.join(rfc_path, carpeta_anio)
                meta_global = os.path.join(ruta_compuesta, 'meta.txt')
                if not os.path.isfile(meta_global):
                    continue
                # Para cada año individual, crear/actualizar su carpeta
                for anio_ind in partes:
                    ruta_ind = os.path.join(rfc_path, anio_ind)
                    os.makedirs(ruta_ind, exist_ok=True)
                    meta_ind = os.path.join(ruta_ind, 'meta.txt')
                    # Solo copiar si no existe ya una versión individual más reciente
                    if not os.path.isfile(meta_ind):
                        try:
                            shutil.copy2(meta_global, meta_ind)
                        except Exception:
                            pass
                    # Copiar subcarpetas de meses (Emitidos/2025-01/, etc.)
                    for sub in ('Emitidos', 'Recibidos'):
                        ruta_sub_comp = os.path.join(ruta_compuesta, sub)
                        if not os.path.isdir(ruta_sub_comp):
                            continue
                        ruta_sub_ind = os.path.join(ruta_ind, sub)
                        os.makedirs(ruta_sub_ind, exist_ok=True)
                        for mes_dir in os.listdir(ruta_sub_comp):
                            if not mes_dir.startswith(anio_ind):
                                continue
                            src_mes = os.path.join(ruta_sub_comp, mes_dir)
                            dst_mes = os.path.join(ruta_sub_ind, mes_dir)
                            if os.path.isdir(src_mes) and not os.path.isdir(dst_mes):
                                try:
                                    shutil.copytree(src_mes, dst_mes)
                                except Exception:
                                    pass
                # Eliminar la carpeta compuesta
                try:
                    shutil.rmtree(ruta_compuesta)
                    print(f"  🔄 Migrado TXT: {rfc_dir}/{carpeta_anio} → años individuales")
                except Exception:
                    pass
    except Exception:
        pass


def _txt_cache_cargar_todos(anio: str) -> dict:
    """
    Carga todos los cachés disponibles para un año (o rango de años).
    Devuelve: rfc_upper → dict completo (igual que _txt_cache_leer).

    Busca en este orden:
      1. v3: cache_huellas/{RFC}/{anio}/meta.txt  (clave exacta)
      2. Años individuales si anio es compuesto ('2024_2025_2026')
      3. TODOS los años disponibles en disco para cada RFC
         (permite cargar 2024+2025 aunque el último proceso fue solo 2026)
      4. v1 legacy: RFC_AÑO.txt en la raíz
    """
    resultado = {}
    base = _txt_cache_base()
    if not os.path.isdir(base):
        return resultado

    _anios_individuales = anio.split('_') if '_' in anio else []

    try:
        for rfc_dir in os.listdir(base):
            rfc_path = os.path.join(base, rfc_dir)
            if not os.path.isdir(rfc_path):
                continue
            rfc_u = rfc_dir.upper()

            # Intentar clave exacta
            if os.path.isfile(os.path.join(rfc_path, anio, 'meta.txt')):
                data = _txt_cache_leer(rfc_u, anio)
                if data.get('huella'):
                    resultado[rfc_u] = data
                    continue

            # Buscar si el año está contenido en alguna carpeta compuesta (2022_2023_2024_2025_2026)
            if rfc_u not in resultado:
                try:
                    for carpeta_anio in sorted(os.listdir(rfc_path), reverse=True):
                        meta_path = os.path.join(rfc_path, carpeta_anio, 'meta.txt')
                        if not os.path.isfile(meta_path):
                            continue
                        partes = carpeta_anio.split('_')
                        if not all(p.isdigit() and len(p) == 4 for p in partes):
                            continue
                        # Verificar si alguno de los años pedidos está en esta carpeta
                        anios_pedidos = set(_anios_individuales or [anio])
                        if any(a in partes for a in anios_pedidos):
                            d = _txt_cache_leer(rfc_u, carpeta_anio)
                            if d.get('huella'):
                                resultado[rfc_u] = d
                                break
                except Exception:
                    pass
                if rfc_u in resultado:
                    continue

            # Fallback años individuales (clave compuesta como '2024_2025_2026')
            # IMPORTANTE: fusionar los datos de TODOS los años, no solo el más reciente.
            # Si tomamos solo el más reciente (ej 2026), perdemos los meses de 2024/2025
            # y el skip granular por mes los reprocesa innecesariamente.
            if _anios_individuales and rfc_u not in resultado:
                fusionado = None
                _huellas_ind = {}   # anio → huella individual (para reconstruir compuesta)
                for a_ind in _anios_individuales:
                    if not os.path.isfile(os.path.join(rfc_path, a_ind, 'meta.txt')):
                        continue
                    d = _txt_cache_leer(rfc_u, a_ind)
                    if not d.get('huella'):
                        continue
                    # Extraer partes por año de la huella guardada
                    for _hpart in d['huella'].split('|'):
                        _hbits = _hpart.split(':', 1)
                        if len(_hbits) == 2 and _hbits[0].isdigit() and len(_hbits[0]) == 4:
                            _huellas_ind[_hbits[0]] = _hpart
                    # Formato viejo sin prefijo año → mapear al año de la carpeta
                    if a_ind not in _huellas_ind:
                        _huellas_ind[a_ind] = f"{a_ind}:{d['huella']}"
                    if fusionado is None:
                        fusionado = d.copy()
                        fusionado.setdefault('meses', {})
                    else:
                        # Fusionar meses de este año en el dict acumulado
                        for _st, _meses in (d.get('meses') or {}).items():
                            if _st not in fusionado.setdefault('meses', {}):
                                fusionado['meses'][_st] = {}
                            fusionado['meses'][_st].update(_meses)
                        # Actualizar UUIDs globales
                        fusionado['uuids_vigentes']   = (
                            fusionado.get('uuids_vigentes', frozenset()) |
                            d.get('uuids_vigentes', frozenset())
                        )
                        fusionado['uuids_cancelados'] = (
                            fusionado.get('uuids_cancelados', frozenset()) |
                            d.get('uuids_cancelados', frozenset())
                        )
                        # Tomar la fecha más reciente
                        if d.get('fecha', '') > fusionado.get('fecha', ''):
                            fusionado['fecha'] = d['fecha']
                # Reconstruir huella compuesta "2025:h1|2026:h2" para que
                # _huella_compatible la compare correctamente con _huella_actual.
                # Sin esto, la huella fusionada queda como la del primer año leído
                # y _huella_compatible puede generar un falso-positivo de skip
                # omitiendo años nuevos del rango.
                if fusionado and len(_huellas_ind) > 1:
                    fusionado['huella'] = '|'.join(
                        f"{a}:{_huellas_ind[a]}"
                        for a in sorted(_huellas_ind)
                    )
                if fusionado:
                    resultado[rfc_u] = fusionado
                    continue

            # Fallback: buscar TODOS los años disponibles en disco para este RFC
            # Fusionar meses de todos los años para que el skip granular funcione
            # correctamente cuando se amplía el rango (ej: 2024+2025 → 2024+2025+2026)
            if rfc_u not in resultado:
                fusionado2 = None
                _huellas_all = {}   # anio → huella individual (para reconstruir compuesta)
                try:
                    for carpeta_anio in sorted(os.listdir(rfc_path)):
                        meta_path = os.path.join(rfc_path, carpeta_anio, 'meta.txt')
                        if not os.path.isfile(meta_path):
                            continue
                        partes = carpeta_anio.split('_')
                        es_valida = all(p.isdigit() and len(p) == 4 for p in partes)
                        if not es_valida:
                            continue
                        d = _txt_cache_leer(rfc_u, carpeta_anio)
                        if not d.get('huella'):
                            continue
                        # Extraer partes por año de la huella guardada
                        for _hpart in d['huella'].split('|'):
                            _hbits = _hpart.split(':', 1)
                            if len(_hbits) == 2 and _hbits[0].isdigit() and len(_hbits[0]) == 4:
                                _huellas_all[_hbits[0]] = _hpart
                        # Formato viejo sin prefijo año → mapear a cada año de la carpeta
                        for _p in partes:
                            if _p not in _huellas_all:
                                _huellas_all[_p] = f"{_p}:{d['huella']}"
                        if fusionado2 is None:
                            fusionado2 = d.copy()
                            fusionado2.setdefault('meses', {})
                        else:
                            for _st, _meses in (d.get('meses') or {}).items():
                                if _st not in fusionado2.setdefault('meses', {}):
                                    fusionado2['meses'][_st] = {}
                                fusionado2['meses'][_st].update(_meses)
                            fusionado2['uuids_vigentes']   = (
                                fusionado2.get('uuids_vigentes', frozenset()) |
                                d.get('uuids_vigentes', frozenset())
                            )
                            fusionado2['uuids_cancelados'] = (
                                fusionado2.get('uuids_cancelados', frozenset()) |
                                d.get('uuids_cancelados', frozenset())
                            )
                            if d.get('fecha', '') > fusionado2.get('fecha', ''):
                                fusionado2['fecha'] = d['fecha']
                except Exception:
                    pass
                # Reconstruir huella compuesta si hay múltiples años
                if fusionado2 and len(_huellas_all) > 1:
                    fusionado2['huella'] = '|'.join(
                        _huellas_all[a] for a in sorted(_huellas_all)
                    )
                if fusionado2:
                    resultado[rfc_u] = fusionado2
    except Exception:
        pass

    # ── v1 legacy: archivos RFC_AÑO.txt en la raíz ───────────────────────────
    try:
        sufijos = ([f"_{anio}.txt"] +
                   [f"_{a}.txt" for a in _anios_individuales])
        for sufijo in sufijos:
            for nombre in os.listdir(base):
                if not nombre.endswith(sufijo):
                    continue
                rfc_u = nombre[:-len(sufijo)].upper()
                if rfc_u in resultado:
                    continue
                data = _txt_cache_leer(rfc_u, sufijo[1:-4])
                if data.get('huella'):
                    resultado[rfc_u] = data
    except Exception:
        pass

    return resultado


def _txt_cache_borrar(rfc: str, anio: str, sub_tipo: str = None,
                      anio_mes: str = None):
    """
    Borra el caché TXT con granularidad variable:

      borrar(rfc, anio)                    → borra todo el año (carpeta completa)
      borrar(rfc, anio, 'Emitidos')        → borra todos los meses de Emitidos
      borrar(rfc, anio, 'Emitidos','2026-03') → borra solo marzo de Emitidos

    También limpia el meta.txt global si se borra un mes para que el skip
    no use una huella desactualizada.
    """
    import shutil
    rfc_u = rfc.upper()
    base  = _txt_cache_base()

    if anio_mes and sub_tipo:
        # Borrar solo una carpeta de mes
        mes_path = os.path.join(base, rfc_u, anio, sub_tipo, anio_mes)
        if os.path.isdir(mes_path):
            try:
                shutil.rmtree(mes_path)
            except Exception:
                pass
        # Invalidar meta.txt global para forzar recalculo de huella
        meta_global = os.path.join(base, rfc_u, anio, 'meta.txt')
        if os.path.isfile(meta_global):
            try:
                os.remove(meta_global)
            except Exception:
                pass

    elif sub_tipo:
        # Borrar todas las carpetas de ese sub_tipo
        st_path = os.path.join(base, rfc_u, anio, sub_tipo)
        if os.path.isdir(st_path):
            try:
                shutil.rmtree(st_path)
            except Exception:
                pass
        # Invalidar meta global
        meta_global = os.path.join(base, rfc_u, anio, 'meta.txt')
        if os.path.isfile(meta_global):
            try:
                os.remove(meta_global)
            except Exception:
                pass

    else:
        # Borrar el año completo (carpeta RFC/AÑO)
        carpeta = os.path.join(base, rfc_u, anio)
        if os.path.isdir(carpeta):
            try:
                shutil.rmtree(carpeta)
            except Exception:
                try:
                    meta = os.path.join(carpeta, 'meta.txt')
                    if os.path.isfile(meta):
                        os.remove(meta)
                except Exception:
                    pass

        # Legacy v1
        legacy = _txt_cache_path_legacy(rfc_u, anio)
        if os.path.isfile(legacy):
            try:
                os.remove(legacy)
            except Exception:
                pass


# ── Helper para construir meses_data desde args_list ─────────────────────────

def _construir_meses_data(args_list: list, anios_lista: list,
                          uuids_por_ruta: dict,
                          cancelados_por_ruta: dict) -> dict:
    """
    Agrupa los XMLs de args_list por sub_tipo y mes para construir meses_data.

    args_list: lista de tuplas (ruta, rfc, sub_tipo, anios_lista, mem_mtime, ...)
               igual al formato que usa el script principal.

    uuids_por_ruta:      {ruta → uuid_str}   — UUIDs ya extraídos después de parsear
    cancelados_por_ruta: {ruta → uuid_str}   — UUIDs detectados como cancelados

    Devuelve meses_data listo para pasar a _txt_cache_escribir().
    """
    from collections import defaultdict

    # {sub_tipo: {anio_mes: {rutas:[], vig:set, can:set, carpeta_origen, carpeta_can}}}
    agrupado = defaultdict(lambda: defaultdict(lambda: {
        'rutas': [], 'vig': set(), 'can': set(),
        'carpeta_origen': '', 'carpeta_cancelados': '',
    }))

    for item in args_list:
        ruta, _rfc, sub_tipo = item[0], item[1], item[2]
        # Extraer año y carpeta del mes desde la ruta real
        # Estructura esperada: .../emitidos/2026/03 MAR/archivo.xml
        partes = ruta.replace('\\', '/').split('/')
        anio_mes = ''
        carpeta_mes_nombre = ''
        carpeta_can_nombre = ''

        for i, p in enumerate(partes):
            if p.lower() in ('emitidos', 'recibidos') and i + 2 < len(partes):
                anio_str     = partes[i + 1]   # '2026'
                carpeta_mes  = partes[i + 2]   # '03 MAR' o '03 MAR CANCELADOS'
                if anio_str in anios_lista:
                    es_cancel = any(w in carpeta_mes.lower() for w in _EXCL_CANCEL)
                    if es_cancel:
                        # Es XML de cancelados — deducir carpeta mes limpia
                        carpeta_can_nombre = carpeta_mes
                        # Intentar encontrar la carpeta vigente correspondiente
                        # asumiendo que el nombre del mes está al inicio (ej: '03 MAR')
                        partes_c = carpeta_mes.split()
                        if partes_c and partes_c[0].isdigit():
                            # El nombre base del mes son las primeras 2 partes
                            carpeta_mes_nombre = ' '.join(partes_c[:2])
                        anio_mes = _nombre_a_anio_mes(carpeta_mes, anio_str)
                    else:
                        carpeta_mes_nombre = carpeta_mes
                        anio_mes = _nombre_a_anio_mes(carpeta_mes, anio_str)
                break

        if not anio_mes:
            continue

        slot = agrupado[sub_tipo][anio_mes]
        slot['rutas'].append(ruta)
        if carpeta_mes_nombre and not slot['carpeta_origen']:
            slot['carpeta_origen'] = carpeta_mes_nombre
        if carpeta_can_nombre and not slot['carpeta_cancelados']:
            slot['carpeta_cancelados'] = carpeta_can_nombre

        uuid = uuids_por_ruta.get(ruta, '')
        if uuid:
            if ruta in cancelados_por_ruta:
                slot['can'].add(uuid)
            else:
                slot['vig'].add(uuid)

    # Convertir al formato que espera _txt_cache_escribir
    meses_data = {}
    for st, meses in agrupado.items():
        meses_data[st] = {}
        for anio_mes, slot in meses.items():
            meses_data[st][anio_mes] = {
                'huella':            _calcular_huella_mes(slot['rutas']),
                'n_xmls':            len(slot['rutas']),
                'uuids_vigentes':    slot['vig'],
                'uuids_cancelados':  slot['can'],
                'carpeta_origen':    slot['carpeta_origen'],
                'carpeta_cancelados': slot['carpeta_cancelados'],
            }

    return meses_data


# ── Helper de skip granular por mes ──────────────────────────────────────────

def _txt_cache_mes_sin_cambios(rfc: str, anio: str, sub_tipo: str,
                                anio_mes: str, huella_actual: str,
                                uuids_cancelados_actual: set) -> bool:
    """
    Devuelve True si el caché del mes/sub_tipo sigue vigente:
      • huella del mes coincide
      • conjunto de cancelados no cambió

    Útil para hacer skip granular: si solo cambió '04 ABR', los demás meses
    no se reprocesarán.
    """
    data = _txt_cache_leer_mes(rfc, anio, sub_tipo, anio_mes)
    if not data.get('huella'):
        return False
    if data['huella'] != huella_actual:
        return False
    can_guardados = data.get('uuids_cancelados', frozenset())
    can_actuales  = frozenset(uuids_cancelados_actual)
    return can_guardados == can_actuales

# ── Caché de XMLs ─────────────────────────────────────────────────────────────

_CACHE_MISS = object()   # sentinel — distingue "no en caché" de "resultado=None"


def _cache_get(ruta: str):
    """
    Devuelve el resultado guardado si el archivo no cambió (mismo mtime).
    Solo usa RAM (_mem_cache). El resultado nunca se persiste en disco —
    DuckDB cfdi_cache solo guarda ruta+mtime para el índice de skip.
    Retorna _CACHE_MISS si no hay caché válido.
    """
    try:
        mtime = os.path.getmtime(ruta)
    except OSError:
        return _CACHE_MISS
    with _mem_cache_lock:
        if ruta in _mem_cache:
            mtime_cached = _mem_mtime_global.get(ruta)
            if mtime_cached is not None and abs(mtime_cached - mtime) < 0.01:
                return _mem_cache[ruta]
            # mtime cambió — invalidar
            _mem_cache.pop(ruta, None)
            _mem_mtime_global.pop(ruta, None)
    return _CACHE_MISS


def _cache_set(ruta: str, resultado) -> bool:
    """Guarda el resultado en RAM. El mtime se persiste en DuckDB en batch
    al terminar cada RFC mediante _flush_cache_mtime(), no por XML individual.
    Esto elimina 11,000+ conexiones DuckDB durante el procesamiento paralelo."""
    try:
        mtime = os.path.getmtime(ruta)
        with _mem_cache_lock:
            if len(_mem_cache) < _MEM_CACHE_MAX:
                _mem_cache[ruta]        = resultado
                _mem_mtime_global[ruta] = mtime
            # Acumular mtime pendiente para flush en batch
            _pending_mtime[ruta] = mtime
        return True
    except Exception as e:
        print(f"\n  ⚠️  [caché escritura] {e}")
        return False


# Buffer de mtimes pendientes de flush a DuckDB
# Se acumulan durante parsear_xml() y se flushean al terminar cada RFC
_pending_mtime: dict = {}


def _flush_cache_mtime():
    """Escribe todos los mtimes pendientes a DuckDB en un solo batch.
    Llamar al terminar el procesamiento de cada RFC."""
    global _pending_mtime
    if not _pending_mtime or not _DUCK_OK:
        _pending_mtime = {}
        return
    with _mem_cache_lock:
        lote = dict(_pending_mtime)
        _pending_mtime = {}
    try:
        rows = list(lote.items())
        con = _duck_write()
        con.executemany(
            "INSERT OR REPLACE INTO cfdi_cache(ruta, mtime) VALUES(?, ?)",
            rows
        )
    except Exception as e:
        print(f"  ⚠️  [flush caché] {e}")


def _precargar_cache_rfc(rutas: list):
    """
    Precarga el índice mtime de DuckDB en _mem_mtime_global para las rutas dadas.
    No carga resultados (no existen en disco) — solo el índice para skip O(1).
    Los resultados se regeneran en RAM al parsear los XMLs no cambiados...
    espera: si no están en RAM, habrá que re-parsear. Eso es correcto:
    la primera sesión tras reiniciar siempre re-parsea; las sesiones dentro
    de la misma ejecución reutilizan _mem_cache.
    """
    if not rutas or not _DUCK_OK:
        return
    # Filtrar rutas ya en memoria
    rutas_faltantes = [r for r in rutas if r not in _mem_mtime_global]
    if not rutas_faltantes:
        return
    try:
        BATCH = 500
        cargados = 0
        for i in range(0, len(rutas_faltantes), BATCH):
            lote = rutas_faltantes[i:i+BATCH]
            placeholders = ', '.join(['?' for _ in lote])
            with _duck_connect() as con:
                rows = con.execute(
                    f"SELECT ruta, mtime FROM cfdi_cache WHERE ruta IN ({placeholders})",
                    lote
                ).fetchall()
            for ruta, mtime_db in rows:
                try:
                    mtime_real = os.path.getmtime(ruta)
                except OSError:
                    continue
                if abs(mtime_db - mtime_real) < 0.01:
                    with _mem_cache_lock:
                        _mem_mtime_global[ruta] = mtime_real
                    cargados += 1
        print(f"  💡 Índice caché: {cargados:,}/{len(rutas_faltantes):,} XMLs sin cambios detectados")
    except Exception as _e:
        print(f"  ⚠️  Error precargando índice caché: {_e}")


# ── Índice de rutas por RFC (.pkl) — Opción 2 ────────────────────────────────
# Guarda {rfc: [lista de rutas]} en disco para skip pre-escaneo sin os.walk.
# Índice de rutas por RFC — guardado en DuckDB como tabla simple
# rfc → lista de rutas de XMLs (para skip pre-escaneo sin os.walk)

_pkl_index_cache: dict = {}   # RFC → [rutas] en memoria

def _pkl_index_load():
    """Carga el índice de rutas desde DuckDB a memoria."""
    global _pkl_index_cache
    if not _DUCK_OK:
        return
    try:
        with _duck_connect() as con:
            # Crear tabla si no existe
            con.execute("""
                CREATE TABLE IF NOT EXISTS ruta_index (
                    rfc   VARCHAR NOT NULL,
                    ruta  VARCHAR NOT NULL,
                    PRIMARY KEY (rfc, ruta)
                )
            """)
            rows = con.execute("SELECT rfc, ruta FROM ruta_index").fetchall()
        _pkl_index_cache = {}
        for rfc, ruta in rows:
            _pkl_index_cache.setdefault(rfc, []).append(ruta)
        if _pkl_index_cache:
            print(f"  📦 Índice rutas: {len(_pkl_index_cache)} RFCs cargados desde DuckDB")
    except Exception as _e:
        print(f"  ⚠️  Error cargando índice rutas: {_e}")
        _pkl_index_cache = {}

def _pkl_index_save(rfc: str, rutas: list):
    """Guarda/actualiza las rutas de un RFC en DuckDB."""
    global _pkl_index_cache
    rfc_u = rfc.upper()
    _pkl_index_cache[rfc_u] = rutas
    if not _DUCK_OK:
        return
    try:
        con = _duck_write()
        con.execute("DELETE FROM ruta_index WHERE rfc=?", [rfc_u])
        if rutas:
            con.executemany(
                "INSERT OR IGNORE INTO ruta_index(rfc, ruta) VALUES(?, ?)",
                [(rfc_u, r) for r in rutas]
            )
    except Exception as _e:
        print(f"  ⚠️  Error guardando índice rutas: {_e}")

def _pkl_index_get_rutas(rfc: str) -> list:
    """Devuelve lista de rutas de un RFC desde el índice en memoria."""
    return _pkl_index_cache.get(rfc.upper(), [])


# ── UUIDs cancelados ──────────────────────────────────────────────────────────

def _cancelados_cargar(rfc: str) -> set:
    """Recupera todos los UUIDs cancelados de un RFC desde DuckDB."""
    if not _DUCK_OK:
        return set()
    try:
        with _duck_connect() as con:
            rows = con.execute(
                "SELECT uuid FROM uuids_cancelados WHERE rfc=?", [rfc]
            ).fetchall()
        return {r[0] for r in rows}
    except Exception:
        return set()


def _cancelados_guardar(rfc: str, sub_tipo: str, uuids: set):
    """Persiste UUIDs cancelados en DuckDB (INSERT OR IGNORE para no duplicar).
    Usa conexión persistente para evitar abrir/cerrar por RFC."""
    if not uuids or not _DUCK_OK:
        return
    try:
        con = _duck_write()
        con.executemany(
            "INSERT OR IGNORE INTO uuids_cancelados(uuid, rfc, sub_tipo) VALUES(?,?,?)",
            [(u, rfc, sub_tipo) for u in uuids]
        )
    except Exception:
        pass


def _cancelados_limpiar(rfc: str):
    """Borra todos los cancelados de un RFC para refrescarlos desde disco."""
    if not _DUCK_OK:
        return
    try:
        with _duck_connect() as con:
            con.execute("DELETE FROM uuids_cancelados WHERE rfc=?", [rfc])
    except Exception:
        pass


# ── Resultados finales ────────────────────────────────────────────────────────

def _calcular_huella_rfc(args_list: list) -> str:
    """
    Calcula una huella ligera del estado actual de los XMLs de un RFC.
    Combina: cantidad de XMLs + suma de mtimes redondeados.
    Muy rápido — solo llama os.path.getmtime, sin leer archivos.
    """
    n = len(args_list)
    mtime_sum = 0.0
    for ruta, *_ in args_list:
        try:
            if ruta in _mem_mtime_global:
                mtime_sum += round(_mem_mtime_global[ruta], 1)
            else:
                mtime_sum += round(os.path.getmtime(ruta), 1)
        except OSError:
            pass
    return f"{n}:{mtime_sum:.1f}"


def _resultados_huella_get(rfc: str, anio: str) -> str | None:
    """Recupera la huella guardada de un RFC/año desde DuckDB."""
    if not _DUCK_OK:
        return None
    try:
        with _duck_connect() as con:
            row = con.execute(
                "SELECT huella FROM resultados WHERE rfc=? AND anio=? LIMIT 1",
                [rfc, anio]
            ).fetchone()
        return row[0] if row else None
    except Exception:
        return None


def _preparar_df_para_duck(df, rfc: str, anio: str, sub_tipo: str, huella) -> 'pd.DataFrame':
    """
    Prepara el DataFrame para inserción directa en DuckDB via register().
    - Agrega columnas de metadatos (rfc, anio, sub_tipo, huella)
    - Normaliza tipos: DOUBLE → float64, VARCHAR → str
    - Columnas desconocidas → extra_json
    Retorna un DataFrame listo para con.register() + INSERT INTO ... SELECT *
    """
    import json as _json
    known_set   = set(_COLS_VARCHAR + _COLS_DOUBLE)
    meta_cols   = ['rfc', 'anio', 'sub_tipo', 'huella']

    df = df.copy()

    # Columnas conocidas: normalizar tipos
    for col in _COLS_DOUBLE:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce').astype('float64')
        else:
            df[col] = float('nan')

    for col in _COLS_VARCHAR:
        if col in df.columns:
            df[col] = (df[col].where(df[col].notna(), other=None)
                               .astype(str)
                               .replace({'nan': None, 'None': None}))
        else:
            df[col] = None

    # Columnas desconocidas → extra_json
    extra_cols = [c for c in df.columns if c not in known_set and c not in meta_cols]
    if extra_cols:
        def _to_extra(row):
            d = {}
            for c in extra_cols:
                v = row[c]
                d[c] = None if (isinstance(v, float) and v != v) else v
            return _json.dumps(d, ensure_ascii=False, default=str)
        df['extra_json'] = df[extra_cols].apply(_to_extra, axis=1)
    else:
        df['extra_json'] = None

    # Agregar metadatos
    df['rfc']      = rfc
    df['anio']     = anio
    df['sub_tipo'] = sub_tipo
    df['huella']   = huella

    # Retornar solo columnas de la tabla (en orden)
    final_cols = meta_cols + _COLS_VARCHAR + _COLS_DOUBLE + ['extra_json']
    return df[[c for c in final_cols if c in df.columns]]


def _resultados_guardar(rfc: str, anio: str, sub_tipo: str, df,
                         huella: str = None) -> bool:
    """Guarda un DataFrame en DuckDB via register() + INSERT INTO SELECT.
    Sin loops Python — DuckDB hace el trabajo directamente sobre el DataFrame."""
    if df is None or df.empty or not _DUCK_OK:
        return False
    try:
        # Deduplicar
        if 'MADRE_UUID' in df.columns and 'REP_FECHA_PAGO' in df.columns:
            dedup_cols = (
                ['MADRE_UUID', 'REP_FECHA_PAGO', '_idx_concepto']
                if '_idx_concepto' in df.columns
                else ['MADRE_UUID', 'REP_FECHA_PAGO']
            )
            df = df.drop_duplicates(subset=dedup_cols, keep='first')

        df_duck = _preparar_df_para_duck(df, rfc, anio, sub_tipo, huella)
        if df_duck.empty:
            return False

        con = _duck_write()
        # Registrar el DataFrame como vista temporal
        con.register('_df_tmp', df_duck)
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute(
                "DELETE FROM resultados WHERE rfc=? AND anio=? AND sub_tipo=?",
                [rfc, anio, sub_tipo]
            )
            # INSERT directo desde la vista — sin loops Python
            cols_str = ', '.join(f'"{c}"' for c in df_duck.columns)
            con.execute(f"INSERT INTO resultados({cols_str}) SELECT {cols_str} FROM _df_tmp")
            con.execute("COMMIT")
        except Exception as _ei:
            try: con.execute("ROLLBACK")
            except Exception: pass
            raise _ei
        finally:
            try: con.unregister('_df_tmp')
            except Exception: pass
        return True
    except Exception as e:
        print(f"  ✗ ERROR guardando resultados {rfc}/{anio}/{sub_tipo}: {e}")
        return False


def _duck_rows_to_df(rows, col_names: list):
    """Convierte filas DuckDB + nombres de columna a DataFrame, expandiendo extra_json."""
    import json as _json
    if not rows:
        return None
    df = pd.DataFrame(rows, columns=col_names)
    if 'extra_json' in df.columns:
        extra_mask = df['extra_json'].notna() & (df['extra_json'] != '')
        if extra_mask.any():
            extra_df = df.loc[extra_mask, 'extra_json'].apply(
                lambda s: _json.loads(s) if s else {}
            ).apply(pd.Series)
            for col in extra_df.columns:
                if col not in df.columns:
                    df[col] = None
                df.loc[extra_mask, col] = extra_df[col].values
        df = df.drop(columns=['extra_json'], errors='ignore')
    df = df.drop(columns=['rfc', 'anio', 'sub_tipo', 'huella', 'ts'], errors='ignore')
    for col in ('AÑO_MES_COBRO', 'MADRE_AÑO_MES', 'MADRE_EMISION',
                'ESTADO_DEDUCIBILIDAD', 'ESTADO_PAGO_MADRE', 'FORMA_PAGO',
                'METODO_COBRO', 'ESTADO_FLUJO', 'DESC_REGIMEN_E',
                'MADRE_RFC_E', 'MADRE_RFC_R', 'MATERIALIDAD_SAT',
                'MADRE_NOM_E', 'MADRE_NOM_R', 'CONCENTRACION_RFC',
                'ALERTAS_SAT', 'DUPLICADO_SAT'):
        if col in df.columns:
            df[col] = df[col].fillna('').astype(str)
    if 'MADRE_UUID' in df.columns and 'REP_FECHA_PAGO' in df.columns:
        dedup_cols = (
            ['MADRE_UUID', 'REP_FECHA_PAGO', '_idx_concepto']
            if '_idx_concepto' in df.columns
            else ['MADRE_UUID', 'REP_FECHA_PAGO']
        )
        df = df.drop_duplicates(subset=dedup_cols, keep='first')
    return df if not df.empty else None


def _resultados_cargar(rfc: str = None, anio: str = None,
                        sub_tipo: str = None):
    """
    Carga resultados desde DuckDB directamente como DataFrame via fetchdf().
    Sin conversión manual de filas — DuckDB hace el trabajo.
    """
    if not _DUCK_OK:
        return None
    conds, params = [], []
    if rfc:
        conds.append("rfc=?");      params.append(rfc)
    if anio:
        conds.append("anio=?");     params.append(anio)
    if sub_tipo:
        conds.append("sub_tipo=?"); params.append(sub_tipo)
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    try:
        with _duck_connect() as con:
            df = con.execute(f"SELECT * FROM resultados {where}", params).df()
        if df is None or df.empty:
            return None
        # Expandir extra_json
        import json as _json
        if 'extra_json' in df.columns:
            extra_mask = df['extra_json'].notna() & (df['extra_json'] != '')
            if extra_mask.any():
                extra_df = df.loc[extra_mask, 'extra_json'].apply(
                    lambda s: _json.loads(s) if s else {}
                ).apply(pd.Series)
                for col in extra_df.columns:
                    if col not in df.columns:
                        df[col] = None
                    df.loc[extra_mask, col] = extra_df[col].values
            df = df.drop(columns=['extra_json'], errors='ignore')
        # Quitar metadatos internos
        df = df.drop(columns=['rfc', 'anio', 'sub_tipo', 'huella', 'ts'], errors='ignore')
        # Normalizar columnas de texto
        for col in ('AÑO_MES_COBRO', 'MADRE_AÑO_MES', 'MADRE_EMISION',
                    'ESTADO_DEDUCIBILIDAD', 'ESTADO_PAGO_MADRE', 'FORMA_PAGO',
                    'METODO_COBRO', 'ESTADO_FLUJO', 'DESC_REGIMEN_E',
                    'MADRE_RFC_E', 'MADRE_RFC_R', 'MATERIALIDAD_SAT',
                    'MADRE_NOM_E', 'MADRE_NOM_R', 'CONCENTRACION_RFC',
                    'ALERTAS_SAT', 'DUPLICADO_SAT'):
            if col in df.columns:
                df[col] = df[col].fillna('').astype(str)
        # Deduplicar
        if 'MADRE_UUID' in df.columns and 'REP_FECHA_PAGO' in df.columns:
            dedup_cols = (
                ['MADRE_UUID', 'REP_FECHA_PAGO', '_idx_concepto']
                if '_idx_concepto' in df.columns
                else ['MADRE_UUID', 'REP_FECHA_PAGO']
            )
            df = df.drop_duplicates(subset=dedup_cols, keep='first')
        return df if not df.empty else None
    except Exception as e:
        print(f"  ✗ Error cargando resultados: {e}")
        import traceback; traceback.print_exc()
        return None


def _resultados_limpiar(rfc: str = None, anio: str = None):
    """Borra resultados de un RFC/año o todos desde DuckDB.
    Si anio contiene '_' (ej: '2024_2025') expande a años individuales."""
    if not _DUCK_OK:
        return
    anios_exp = []
    if anio and '_' in anio:
        anios_exp = [a for a in anio.split('_') if a.strip().isdigit() and len(a.strip()) == 4]
    elif anio:
        anios_exp = [anio]
    try:
        with _duck_connect() as con:
            con.execute("BEGIN TRANSACTION")
            try:
                if rfc and anios_exp:
                    for a in anios_exp:
                        con.execute("DELETE FROM resultados WHERE rfc=? AND anio=?", [rfc, a])
                    if anio and '_' in anio:
                        con.execute("DELETE FROM resultados WHERE rfc=? AND anio=?", [rfc, anio])
                elif rfc and anio:
                    con.execute("DELETE FROM resultados WHERE rfc=? AND anio=?", [rfc, anio])
                elif rfc:
                    con.execute("DELETE FROM resultados WHERE rfc=?", [rfc])
                else:
                    con.execute("DELETE FROM resultados")
                con.execute("COMMIT")
            except Exception as _ei:
                try: con.execute("ROLLBACK")
                except Exception: pass
                raise _ei
    except Exception as e:
        print(f"  \u26a0\ufe0f  Error limpiando resultados: {e}")


# Inicializar DuckDB al importar el módulo
_duck_init()
# Diagnóstico inmediato — imprime estado en stdout/consola
_duck_diagnostico()

# ─────────────────────────────────────────────────────────────────────────────
# CONSTANTES GLOBALES
# ─────────────────────────────────────────────────────────────────────────────
FORMAS_PAGO_MAP = {
    '01': '01-Efectivo', '02': '02-Cheque', '03': '03-Transf',
    '04': '04-T.Crédito', '99': '99-Por definir'
}
OBJETO_IMP_MAP = {
    '01': '01-No objeto', '02': '02-Sí objeto',
    '03': '03-Sí obj/no obligado', '04': '04-Exportación'
}
TASAS_ORDENADAS = [('16', '0.160000'), ('08', '0.080000'), ('00', '0.000000')]

# Mapa de tasa → etiqueta — pre-compilado a nivel módulo (se usaba dentro del loop XML)
_TASA_MAP = {
    # Formato canónico SAT (6 decimales)
    '0.160000': '16', '0.080000': '08', '0.000000': '00',
    # Variantes reales encontradas en XMLs de distintos emisores
    '0.16': '16', '0.08': '08', '0.00': '00',
    '0.1600': '16', '0.0800': '08', '0.0000': '00',
    '16.00': '16', '8.00': '08', '0': '00',
    '.16': '16', '.08': '08',
}

# ─────────────────────────────────────────────────────────────────────────────
# CONSTANTES FISCALES 2026 — Valores oficiales y referencias normativas
# ─────────────────────────────────────────────────────────────────────────────
# UMA 2026 (INEGI, DOF publicado 8-ene-2026, vigente desde 1-feb-2026)
UMA_DIARIA_2026    = 117.31
UMA_MENSUAL_2026   = 3_566.22
UMA_ANUAL_2026     = 42_794.64

# Tope deducciones personales Art. 151 LISR (5 UMAs anuales)
TOPE_DEDUCCION_PERSONAL_2026 = UMA_ANUAL_2026 * 5   # $213,973.20

# Límite efectivo deducible Art. 27 Fr. III LISR (sin cambios 2026)
LIMITE_EFECTIVO_DEDUCIBLE   = 2_000.00

# Art. 28 Fr. V LISR — Viáticos y gastos de viaje (sin cambios 2026)
# Deducibles SOLO si se erogan FUERA de una faja de 50 km del establecimiento
# y a favor de empleados o prestadores de servicios profesionales.
LIMITE_VIATICO_AUTO_DIA     = 850.00    # uso/goce temporal de auto en viaje (nac o ext)
LIMITE_HOSPEDAJE_EXT_DIA    = 3_850.00  # hospedaje en el extranjero

# Art. 28 Fr. II / Art. 36 Fr. II LISR — Límites deducibles para automóviles (sin cambios 2026)
# Arrendamiento de automóviles (Art. 28):
LIMITE_RENTA_AUTO_CONV_DIA  = 200.00    # auto convencional (combustión interna)
LIMITE_RENTA_AUTO_ELEC_DIA  = 285.00    # auto eléctrico / híbrido / hidrógeno
# MOI (monto original de inversión) máximo deducible en activo fijo (Art. 36 Fr. II):
TOPE_MOI_AUTO_CONV          = 175_000.00  # auto convencional — Art. 36 Fr. II LISR
TOPE_MOI_AUTO_ELEC          = 250_000.00  # auto eléctrico, híbrido o hidrógeno

# LIF 2026 Art. 25 Fr. VI — Retención plataformas digitales a personas morales (NEW 2026)
# Vigente 1-ene-2026; plataformas deben retener a PM que vendan bienes/servicios en línea:
#   ISR: 2.5% s/ingreso bruto sin deducción (20% si no se proporciona RFC válido)
#   IVA: 8% (equivale a 50% del IVA al 16%); 100% si no se proporciona RFC
# Aplica a régimen 625 (Plataformas Tecnológicas) como receptor o emisor.
TASA_RETENCION_ISR_PLATAFORMA_2026 = 0.025   # 2.5% ISR
TASA_RETENCION_IVA_PLATAFORMA_2026 = 0.08    # 8% IVA (50% del IVA 16%)

# Factor actualización ISR 2026 (Anexo 8 RMF, DOF 28/12/2025)
# Inflación acumulada nov-2022 a nov-2025 = 13.21% → factor 1.13213
FACTOR_ACT_ISR_2026 = 1.13213

# Retención ISR intereses bancarios 2026: 0.90% (antes 0.50%, LIF 2026 Art. 24)
TASA_RETENCION_INTERESES_2026 = 0.0090

# Reforma CFF 2026 — Referencias normativas clave (DOF 07/11/2025, vigente 01/01/2026)
# Art. 49 Bis CFF  → Visita domiciliaria digital; SAT suspende CSD desde notificación
# Art. 17-H Bis    → Restricción temporal CSD: receptores CFDI falsos, 30 días para corregir
# Art. 113 Bis     → CFDI falsos: pena 2-9 años + prisión preventiva oficiosa
# Art. 29-A Fr. IX → NEW 2026: CFDI debe amparar operaciones "existentes, verdaderas
#                    o actos jurídicos reales"; el comprobante ya no basta por sí solo
# Art. 29-A Bis    → NEW 2026: SAT puede declarar falso un CFDI sin agotar Art. 49-Bis
# Art. 29-A        → Plazo cancelación CFDI hasta declaración anual ISR
# RMF 2026 R.2.9.15-2.9.20 → Reglas materialidad / EFOS / EDOS
#   R.2.9.19 — cinco ejes de materialidad que el SAT revisará:
#              (1) Activos  (2) Personal  (3) Infraestructura
#              (4) Capacidad material  (5) Trazabilidad de la operación
# Art. 49-Bis plazo exprés: 5 días hábiles para responder → 15 días hábiles resolución
#              Total máx: 24 días hábiles desde notificación hasta resolución

# Constante global: evita recrear el dict en cada llamada a validar_deducibilidad
DEDUCCIONES_PERSONALES = {
    'D01': 'Honorarios médicos, dentales y gastos hospitalarios',
    'D02': 'Gastos médicos por incapacidad o discapacidad',
    'D03': 'Gastos funerales',
    'D04': 'Donativos',
    'D05': 'Intereses reales por créditos hipotecarios',
    'D06': 'Aportaciones voluntarias al SAR',
    'D07': 'Primas por seguros de gastos médicos',
    'D08': 'Gastos de transportación escolar obligatoria',
    'D09': 'Depósitos en cuentas para el ahorro / planes de pensiones',
    'D10': 'Pagos por servicios educativos (colegiaturas)',
}

# Regímenes que NO pueden tener gastos/deducciones (solo ingresos/emisión)
REGIMENES_SIN_GASTOS = {
    '606': 'Arrendamiento',
    '608': 'Demás ingresos',
    '611': 'Ingresos por dividendos',
    '614': 'Ingresos por intereses',
    '616': 'Sin obligaciones fiscales',
    '621': 'Incorporación Fiscal',
    '629': 'De los Regímenes Fiscales Preferentes',
    '630': 'Enajenación de acciones en bolsa',
}

# Regímenes que SOLO deben tener INGRESOS (Emitidos), no gastos (Recibidos)
REGIMENES_SOLO_INGRESOS = {
    '605': 'Sueldos y Salarios e Ingresos Asimilados',
}

# Regímenes que SÍ pueden tener gastos
REGIMENES_CON_GASTOS = {
    '601': 'General de Ley Personas Morales',
    '603': 'Personas Morales con Fines no Lucrativos',
    '605': 'Sueldos y Salarios e Ingresos Asimilados',
    '607': 'Régimen de Enajenación o Adquisición de Bienes',
    '609': 'Consolidación',
    '610': 'Residentes en el Extranjero',
    '612': 'Personas Físicas con Actividades Empresariales y Profesionales',
    '615': 'Régimen de los ingresos por obtención de premios',
    '620': 'Sociedades Cooperativas de Producción',
    '622': 'Actividades Agrícolas, Ganaderas, Silvícolas y Pesqueras',
    '623': 'Opcional para Grupos de Sociedades',
    '624': 'Coordinados',
    '625': 'Régimen de las Actividades Empresariales con ingresos a través de Plataformas Tecnológicas',
    '626': 'Régimen Simplificado de Confianza (RESICO)',
}

# ─────────────────────────────────────────────────────────────────────────────
# CATÁLOGO COMPLETO DE REGÍMENES FISCALES SAT (c_RegimenFiscal)
# ─────────────────────────────────────────────────────────────────────────────
REGIMENES_DESC = {
    '601': 'General de Ley Personas Morales',
    '603': 'Personas Morales con Fines no Lucrativos',
    '605': 'Sueldos y Salarios e Ingresos Asimilados',
    '606': 'Arrendamiento',
    '607': 'Régimen de Enajenación o Adquisición de Bienes',
    '608': 'Demás ingresos',
    '609': 'Consolidación',
    '610': 'Residentes en el Extranjero sin Establecimiento Permanente',
    '611': 'Ingresos por Dividendos (socios y accionistas)',
    '612': 'Personas Físicas con Actividades Empresariales y Profesionales',
    '614': 'Ingresos por intereses',
    '615': 'Régimen de los ingresos por obtención de premios',
    '616': 'Sin obligaciones fiscales',
    '620': 'Sociedades Cooperativas de Producción que optan por diferir sus ingresos',
    '621': 'Incorporación Fiscal',
    '622': 'Actividades Agrícolas, Ganaderas, Silvícolas y Pesqueras',
    '623': 'Opcional para Grupos de Sociedades',
    '624': 'Coordinados',
    '625': 'Régimen de las Actividades Empresariales con ingresos a través de Plataformas Tecnológicas',
    '626': 'Régimen Simplificado de Confianza (RESICO)',
    '628': 'Hidrocarburos',
    '629': 'De los Regímenes Fiscales Preferentes y de las Empresas Multinacionales',
    '630': 'Enajenación de acciones en bolsa de valores',
}

# ─────────────────────────────────────────────────────────────────────────────
# HELPERS DE VELOCIDAD
# ─────────────────────────────────────────────────────────────────────────────

def _calc_anchos(df, cols, max_ancho=45):
    """
    Calcula el ancho óptimo de cada columna de forma vectorizada (~10x más
    rápido que iterar celda a celda con openpyxl).
    Retorna lista de enteros (min=8, max=max_ancho).
    """
    import pandas as _pd
    anchos = []
    # Columnas de texto libre: muestrear para no perder tiempo
    _COLS_TEXTO_LIBRE = frozenset((
        'MOTIVO_ESTADO', 'ALERTAS_CONCEPTOS_M',
        'MATERIALIDAD_SAT', 'CONCENTRACION_RFC',
    ))
    for i, col in enumerate(cols):
        header_len = len(str(col))
        if len(df) > 0:
            serie = df.iloc[:, i]
            muestra = serie.head(300) if col in _COLS_TEXTO_LIBRE else serie
            data_len = int(muestra.astype(str).str.len().max() or 0)
            ancho = min(max(header_len, data_len) + 2, max_ancho)
        else:
            ancho = min(header_len + 2, max_ancho)
        anchos.append(max(8, ancho))
    return anchos


def fmt_regimen(codigo) -> str:
    """
    Formatea el régimen fiscal como 'CÓDIGO - Descripción'.
    Ejemplo: '601' → '601 - General de Ley Personas Morales'
    Si el código es None/vacío o no existe en el catálogo, lo devuelve tal cual.
    """
    if not codigo:
        return ''
    c = str(codigo).strip()
    desc = REGIMENES_DESC.get(c)
    return f"{c} - {desc}" if desc else c

def cod_regimen(valor) -> str:
    """
    Extrae solo el código numérico de un régimen, ya sea que venga como
    '601' o como '601 - General de Ley Personas Morales'.
    Usado internamente para comparaciones lógicas.
    """
    if not valor:
        return ''
    s = str(valor).strip()
    # Si ya viene formateado "NNN - ...", tomar solo los primeros 3 dígitos
    return s[:3] if s[:3].isdigit() else s

# ─────────────────────────────────────────────────────────────────────────────
# CATÁLOGO USO CFDI → REGÍMENES PERMITIDOS (SAT c_UsoCFDI vigente 2026)
# Fuente: Anexo 20, catálogo c_UsoCFDI del SAT
# ─────────────────────────────────────────────────────────────────────────────
# ─────────────────────────────────────────────────────────────────────────────
# CATÁLOGO COMPLETO USO CFDI (c_UsoCFDI SAT vigente)
# Campos:
#   desc        → descripción oficial SAT
#   grupo       → 'gasto' | 'inversion' | 'deduccion_personal' | 'nomina' | 'especial'
#   persona     → 'ambas' | 'fisica' | 'moral'
#   regimenes   → set de regímenes fiscales que PUEDEN usarlo (vacío = sin restricción de régimen)
#   nota        → texto de alerta predeterminada cuando aplica
# ─────────────────────────────────────────────────────────────────────────────
USO_CFDI_CATALOG = {

    # ── GASTOS ────────────────────────────────────────────────────────────────
    # Aplican tanto a PF como PM con actividad empresarial/profesional.
    # Son DEDUCIBLES directamente en el ejercicio (Art. 25, 27 LISR).
    # Alerta si el receptor tiene régimen que NO permite gastos.
    'G01': {
        'desc':    'Adquisición de mercancías',
        'grupo':   'gasto',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Compra de productos destinados a la venta o consumo del negocio',
    },
    'G02': {
        'desc':    'Devoluciones, descuentos o bonificaciones',
        'grupo':   'gasto',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Uso exclusivo para notas de crédito y ajustes — verificar que el CFDI sea tipo "E"',
    },
    'G03': {
        'desc':    'Gastos en general',
        'grupo':   'gasto',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Gastos operativos: papelería, luz, renta, servicios profesionales, etc.',
    },

    # ── INVERSIONES (ACTIVOS FIJOS) ───────────────────────────────────────────
    # NO son gasto directo — se deducen mediante DEPRECIACIÓN (Art. 31-38 LISR).
    # Siempre generar alerta: el importe no es deducible 100% en el ejercicio.
    'I01': {
        'desc':    'Construcciones',
        'grupo':   'inversion',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Activo fijo — deducible vía depreciación, NO como gasto directo (Art. 31 LISR)',
    },
    'I02': {
        'desc':    'Mobiliario y equipo de oficina por inversiones',
        'grupo':   'inversion',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Activo fijo — deducible vía depreciación, NO como gasto directo (Art. 31 LISR)',
    },
    'I03': {
        'desc':    'Equipo de transporte',
        'grupo':   'inversion',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': (
            'Activo fijo — deducible vía depreciación (Art. 31 LISR). '
            'TOPE MOI Art. 36 Fr. II LISR: automóviles convencionales máx $175,000; '
            'eléctricos / híbridos / hidrógeno máx $250,000. '
            'El excedente del MOI NO es deducible. '
            'Arrendamiento de autos: máx $200/día (conv.) o $285/día (eléc.) — Art. 28 LISR'
        ),
    },
    'I04': {
        'desc':    'Equipo de cómputo y accesorios',
        'grupo':   'inversion',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Activo fijo — deducible vía depreciación, NO como gasto directo (Art. 31 LISR)',
    },
    'I05': {
        'desc':    'Dados, troqueles, moldes, matrices y herramental',
        'grupo':   'inversion',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Activo fijo — deducible vía depreciación, NO como gasto directo (Art. 31 LISR)',
    },
    'I06': {
        'desc':    'Comunicaciones telefónicas',
        'grupo':   'inversion',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Activo fijo — deducible vía depreciación, NO como gasto directo (Art. 31 LISR)',
    },
    'I07': {
        'desc':    'Comunicaciones satelitales',
        'grupo':   'inversion',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Activo fijo — deducible vía depreciación, NO como gasto directo (Art. 31 LISR)',
    },
    'I08': {
        'desc':    'Otra maquinaria y equipo',
        'grupo':   'inversion',
        'persona': 'ambas',
        'regimenes': {'601','603','606','607','608','610','611','612','614',
                      '616','620','621','622','623','624','625','626'},
        'nota': 'Activo fijo — deducible vía depreciación, NO como gasto directo (Art. 31 LISR)',
    },

    # ── DEDUCCIONES PERSONALES (SOLO Personas Físicas) ────────────────────────
    # Art. 151 LISR — exclusivas de PF, aplican en declaración anual.
    # Tope anual: 15% del ingreso acumulable o 5 UMA anuales (lo que sea menor),
    # excepto D05 (hipoteca) y D09 (ahorro) que tienen topes propios.
    # NUNCA deben aparecer en facturas de Personas Morales como receptor.
    'D01': {
        'desc':    'Honorarios médicos, dentales y gastos hospitalarios',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Art. 151 Fr. I LISR',
    },
    'D02': {
        'desc':    'Gastos médicos por incapacidad o discapacidad',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Art. 151 Fr. I LISR',
    },
    'D03': {
        'desc':    'Gastos funerales',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Art. 151 Fr. II LISR',
    },
    'D04': {
        'desc':    'Donativos',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Art. 151 Fr. III LISR',
    },
    'D05': {
        'desc':    'Intereses reales por créditos hipotecarios (casa habitación)',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Art. 151 Fr. IV LISR',
    },
    'D06': {
        'desc':    'Aportaciones voluntarias al SAR',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Art. 151 Fr. V LISR',
    },
    'D07': {
        'desc':    'Primas por seguros de gastos médicos',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Art. 151 Fr. VI LISR',
    },
    'D08': {
        'desc':    'Gastos de transportación escolar obligatoria',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Art. 151 Fr. VII LISR',
    },
    'D09': {
        'desc':    'Depósitos en cuentas para el ahorro / planes de pensiones',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Art. 151 Fr. VIII LISR',
    },
    'D10': {
        'desc':    'Pagos por servicios educativos (colegiaturas)',
        'grupo':   'deduccion_personal',
        'persona': 'fisica',
        'regimenes': {'605','606','607','608','609','610','611','612','614',
                      '615','616','621','622','623','624','625','626'},
        'nota': 'Deducción personal PF — Decreto colegiaturas DOF 15/02/2011',
    },

    # ── NÓMINA ────────────────────────────────────────────────────────────────
    # USO EXCLUSIVO para CFDIs de nómina (TipoDeComprobante = "N").
    # Si aparece en una factura tipo I (ingreso), es un ERROR grave.
    'CN01': {
        'desc':    'Nómina',
        'grupo':   'nomina',
        'persona': 'fisica',      # el receptor de nómina siempre es PF trabajador
        'regimenes': {'605'},     # receptor debe ser régimen 605 (sueldos y salarios)
        'nota': 'Uso EXCLUSIVO para CFDI de Nómina (TipoDeComprobante="N") — NO válido en facturas de ingreso',
    },

    # ── ESPECIALES ────────────────────────────────────────────────────────────
    'CP01': {
        'desc':    'Pagos',
        'grupo':   'especial',
        'persona': 'ambas',
        'regimenes': set(),
        'nota': 'Uso EXCLUSIVO para complemento de recepción de pagos (REP) — NO genera deducción',
    },
    'S01': {
        'desc':    'Sin efectos fiscales',
        'grupo':   'especial',
        'persona': 'ambas',
        'regimenes': set(),
        'nota': 'La factura NO se utilizará para deducir — sin efectos fiscales para el receptor',
    },
    # P01 obsoleto desde CFDI 4.0, se mantiene para detectar CFDIs viejos
    'P01': {
        'desc':    'Por definir (uso obsoleto CFDI 3.3)',
        'grupo':   'especial',
        'persona': 'ambas',
        'regimenes': set(),
        'nota': 'Clave obsoleta desde CFDI 4.0 — no debería aparecer en CFDIs actuales',
    },
}

def tipo_persona_por_rfc(rfc: str) -> str:
    """
    Determina si un RFC corresponde a persona física o moral.
    Personas morales: 12 caracteres (3 letras + 6 dígitos fecha + 3 homoclave)
    Personas físicas: 13 caracteres (4 letras + 6 dígitos fecha + 3 homoclave)
    Retorna 'moral', 'fisica' o 'desconocido'
    """
    if not rfc:
        return 'desconocido'
    rfc = rfc.strip().upper()
    if len(rfc) == 12:
        return 'moral'
    if len(rfc) == 13:
        return 'fisica'
    return 'desconocido'

def validar_uso_cfdi_inteligente(uso_cfdi: str, regimen_receptor: str,
                                 rfc_receptor: str, tipo_comprobante: str = 'I') -> list:
    """
    Validación cruzada: UsoCFDI vs régimen fiscal, tipo de persona y tipo de comprobante.
    Retorna lista de alertas descriptivas.
    """
    alertas = []
    if not uso_cfdi:
        alertas.append("UsoCFDI vacío en la factura — el receptor no especificó el uso")
        return alertas

    info = USO_CFDI_CATALOG.get(uso_cfdi)
    if info is None:
        alertas.append(
            f"UsoCFDI '{uso_cfdi}' no existe en el catálogo SAT vigente — "
            f"posible error de captura o versión de CFDI incorrecta"
        )
        return alertas

    grupo   = info['grupo']
    persona = info['persona']
    reg     = cod_regimen(regimen_receptor)   # código puro para comparaciones
    tipo_p  = tipo_persona_por_rfc(rfc_receptor)

    # ── ESPECIALES: S01, CP01, P01 ────────────────────────────────────────────
    # Se manejan directo en validar_deducibilidad como NO DEDUCIBLE — aquí no agregar nada
    if grupo == 'especial':
        return alertas

    # ── NÓMINA: CN01 ──────────────────────────────────────────────────────────
    if grupo == 'nomina':
        if tipo_comprobante != 'N':
            alertas.append(
                f"UsoCFDI 'CN01' (Nómina) solo es válido en CFDIs de Nómina "
                f"(TipoDeComprobante='N') — en una factura tipo '{tipo_comprobante}' es un ERROR grave"
            )
        # Si sí es tipo N, está correcto — no agregar alerta
        if reg and reg != '605':
            alertas.append(
                f"UsoCFDI 'CN01' requiere que el receptor sea régimen 605 "
                f"(Sueldos y Salarios) — se detectó régimen {reg}"
            )
        return alertas

    # ── INVERSIONES: I01–I08 ──────────────────────────────────────────────────
    # Son activos fijos. SIEMPRE alerta porque no son gasto directo del ejercicio.
    if grupo == 'inversion':
        alertas.append(
            f"UsoCFDI '{uso_cfdi}' ({info['desc']}) es ACTIVO FIJO/INVERSIÓN — "
            f"NO se deduce como gasto directo en el ejercicio; "
            f"se aplica mediante depreciación según tasas SAT (Art. 31-38 LISR). "
            f"Verificar que esté registrado en subcuenta de activos fijos"
        )
        # Alerta específica para I03 (Equipo de transporte) — tope MOI Art. 36 Fr. II
        if uso_cfdi == 'I03':
            alertas.append(
                "I03 (Equipo de transporte) — TOPE MOI Art. 36 Fr. II LISR: "
                "automóviles convencionales máx $175,000; eléctricos/híbridos/hidrógeno máx $250,000. "
                "El importe que exceda el MOI permitido NO es deducible. "
                "Arrendamiento de autos (si aplica): máx $200/día (conv.) o $285/día (eléc.) "
                "— Art. 28 Fr. II LISR"
            )
        # Adicionalmente: inversión en régimen sin actividad empresarial
        if reg in ('605', '611', '614', '616'):
            alertas.append(
                f"UsoCFDI '{uso_cfdi}' (activo fijo) es inusual para régimen {reg} "
                f"— ese régimen normalmente no registra inversiones deducibles"
            )
        return alertas

    # ── DEDUCCIONES PERSONALES: D01–D10 ──────────────────────────────────────
    if grupo == 'deduccion_personal':
        # Error principal: persona moral usando deducción personal
        if tipo_p == 'moral':
            alertas.append(
                f"UsoCFDI '{uso_cfdi}' ({info['desc']}) es EXCLUSIVO de "
                f"Personas Físicas (Art. 151 LISR) — "
                f"el receptor es Persona Moral (RFC {rfc_receptor}); "
                f"esta factura NO es deducible bajo ese uso"
            )
        # Régimen empresarial de PM usando D
        if reg in ('601', '603', '609', '620', '623', '624'):
            alertas.append(
                f"UsoCFDI '{uso_cfdi}' (deducción personal) incompatible con "
                f"régimen empresarial {reg} — las deducciones personales "
                f"aplican únicamente a Personas Físicas en su declaración anual"
            )
        # Régimen 605 puede tener D válidos (asalariados sí aplican art. 151)
        # pero hay que verificar régimen en catálogo
        if reg and info['regimenes'] and reg not in info['regimenes']:
            alertas.append(
                f"UsoCFDI '{uso_cfdi}' no contempla el régimen {reg} "
                f"en el catálogo SAT — verificar que el uso sea correcto"
            )
        return alertas

    # ── GASTOS: G01, G02, G03 ────────────────────────────────────────────────
    if grupo == 'gasto':
        # G02 en factura tipo I (ingreso) es sospechoso — debería ser tipo E (egreso/NC)
        if uso_cfdi == 'G02' and tipo_comprobante == 'I':
            alertas.append(
                f"UsoCFDI 'G02' (Devoluciones, descuentos o bonificaciones) "
                f"normalmente corresponde a Notas de Crédito (TipoDeComprobante='E') — "
                f"verificar si el CFDI debería ser tipo 'E'"
            )
        # Régimen 605 (sueldos): asalariados no deducen gastos empresariales
        if reg == '605':
            alertas.append(
                f"UsoCFDI '{uso_cfdi}' ({info['desc']}) no aplica para régimen 605 "
                f"(Sueldos y Salarios) — los asalariados no deducen "
                f"gastos empresariales bajo ese régimen"
            )
        # Régimen sin gastos
        if reg and info['regimenes'] and reg not in info['regimenes']:
            alertas.append(
                f"UsoCFDI '{uso_cfdi}' ({info['desc']}) no está permitido "
                f"para el régimen {reg} según catálogo SAT"
            )
        return alertas

    return alertas


MESES = {
    '01': 'Enero',    '02': 'Febrero',  '03': 'Marzo',
    '04': 'Abril',    '05': 'Mayo',     '06': 'Junio',
    '07': 'Julio',    '08': 'Agosto',   '09': 'Septiembre',
    '10': 'Octubre',  '11': 'Noviembre','12': 'Diciembre',
}

COLS_NUM = [
    "BASE_16_M", "IVA_16_M",
    "BASE_08_M", "IVA_08_M", "BASE_00_M", "IVA_00_M",
    "BASE_IEPS_M", "IEPS_PRODUCTO_M", "BASE_NO_OBJETO_M", "BASE_EXENTA_M",
    "IVA_RET_MADRE", "ISR_RET_MADRE", "TOTAL_FACTURA_MADRE", "BASE_ISR_M",
    "IEPS_COBRADO", "BASE_IEPS_COBRADO",
    "B16_P", "I16_P", "B08_P", "I08_P", "B00_P", "I00_P",
    "B_NO_OBJ_P", "IVA_RET_P", "ISR_RET_P", "MONTO_TOTAL_PAGADO", "BASE_ISR",
]

# ─────────────────────────────────────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def norm_imp(valor):
    if valor is None:
        return ''
    return valor.strip().zfill(3)

def anio_mes_cobro(fecha_pago_str):
    """
    Convierte una fecha ISO (YYYY-MM-DD...) al formato normalizado YYYY/MM.
    Siempre devuelve dos dígitos de mes para evitar duplicados en el combobox
    (ej: '2026/3' y '2026/03' son el mismo período pero rompen el filtro).
    """
    try:
        parte = str(fecha_pago_str or '').strip()[:10]
        anio, mes, _ = parte.split('-')
        if not anio.isdigit() or not mes.isdigit():
            return ''
        return f"{anio}/{int(mes):02d}"
    except Exception:
        return ''


def _normalizar_anio_mes(valor: str) -> str:
    """
    Normaliza cualquier representación de periodo a YYYY/MM.
    Acepta: '2026/03', '2026/3', '2026-03', '2026-3', '2026/03 '
    Devuelve '' si no se puede parsear.
    Usada al poblar combos y al filtrar para garantizar comparación exacta.
    """
    v = str(valor or '').strip()
    if not v or v in ('nan', 'None', 'N/A'):
        return ''
    # Reemplazar guión por barra
    v = v.replace('-', '/')
    partes = v.split('/')
    if len(partes) < 2:
        return ''
    anio, mes = partes[0].strip(), partes[1].strip()[:2]
    if not anio.isdigit() or not mes.isdigit():
        return ''
    return f"{anio}/{int(mes):02d}"

def safe_float(valor):
    if not valor:
        return 0.0
    try:
        result = float(valor)
        # float('nan') e float('inf') pueden contaminar columnas numéricas
        if result != result or result == float('inf') or result == float('-inf'):
            return 0.0
        return result
    except (ValueError, TypeError):
        return 0.0

def sanitizar_texto_excel(valor):
    """Evita que Excel interprete como fórmula textos que empiezan con =, +, -, @.
    Antepone un apostrofe invisible (prefijo de texto en OOXML) al valor."""
    if not isinstance(valor, str):
        return valor
    if valor and valor[0] in ('=', '+', '-', '@'):
        return "'" + valor
    return valor

def es_ieps(nodo, attr):
    return norm_imp(nodo.get(attr)) == '003'

def local_name(nodo):
    tag = nodo.tag
    return tag.split('}')[1] if '}' in tag else tag

def validar_deducibilidad(forma_pago, monto, clave, uso_cfdi,
                          metodo=None, anio_emision=None, anio_filtro=None,
                          regimen_receptor=None, sub_tipo=None, regimen_emisor=None,
                          rfc_receptor=None, tipo_comprobante='I'):
    """
    Valida si un CFDI es DEDUCIBLE, NO DEDUCIBLE o requiere REVISIÓN.

    Grupos de UsoCFDI:
      G01–G03  → Gastos directos deducibles en el ejercicio (Art. 25 LISR)
      I01–I08  → Inversiones/Activos fijos — deducción vía depreciación (Art. 31 LISR)
                 NUNCA son gasto directo del ejercicio → siempre genera REVISIÓN
      D01–D10  → Deducciones personales — exclusivas PF (Art. 151 LISR)
      CN01     → Nómina — solo válido en CFDI tipo 'N'
      CP01     → Pagos — uso exclusivo del REP, sin efecto de deducción
      S01      → Sin efectos fiscales — receptor no deducirá
      P01      → Obsoleto CFDI 3.3
    """
    alertas = []
    reg_cod = cod_regimen(regimen_receptor)  # código puro para comparaciones

    # ── 1. Régimen 605 (asalariados): solo bloquear gastos empresariales ──────
    # Los asalariados SÍ pueden usar D01-D10 (deducciones personales Art. 151 LISR)
    # pero NO pueden deducir G01-G03 (gastos operativos) ni I01-I08 (activos fijos)
    if sub_tipo == 'Recibidos' and reg_cod == '605':
        if uso_cfdi and (uso_cfdi.startswith('G') or uso_cfdi.startswith('I')):
            return "NO DEDUCIBLE", (
                f"Régimen 605 (Sueldos y Salarios) no puede deducir "
                f"gastos empresariales ni activos fijos (UsoCFDI '{uso_cfdi}') — "
                f"Art. 176 LISR. Solo aplican deducciones personales D01-D10"
            )
        # CN01 en recibidos con reg 605 sería desde perspectiva del trabajador — inusual
        # Solo alertar si es factura (no nómina)
        if uso_cfdi == 'CN01' and tipo_comprobante != 'N':
            alertas.append(
                "UsoCFDI 'CN01' (Nómina) en facturas Recibidas de régimen 605 — "
                "los CFDIs de nómina son emitidos por el patrón, no recibidos por el trabajador en este contexto"
            )

    if sub_tipo == 'Recibidos' and reg_cod and reg_cod in REGIMENES_SOLO_INGRESOS:
        # D01-D10: asalariados SÍ pueden deducirlos (Art. 151 LISR)
        # CN01 en tipo N: es la nómina real del patrón hacia el trabajador — correcto
        es_deduccion_personal = uso_cfdi and uso_cfdi.startswith('D')
        es_nomina_correcta    = uso_cfdi == 'CN01' and tipo_comprobante == 'N'
        if not es_deduccion_personal and not es_nomina_correcta:
            nombre_reg = REGIMENES_SOLO_INGRESOS.get(reg_cod, '')
            alertas.append(
                f"Régimen {reg_cod} ({nombre_reg}) no debería tener gastos — solo ingresos"
            )

    # ── 1c. NEW 2026 — Régimen 625 (Plataformas Tecnológicas) ─────────────────
    # LIF 2026 Art. 25 Fr. VI (DOF 07/11/2025, vigente 01/01/2026):
    # Las plataformas deben retener a personas morales (régimen 625 como receptor):
    #   ISR: 2.5% s/ingreso bruto sin deducción (20% si RFC no válido o no proporcionado)
    #   IVA: 8% (50% del IVA 16%); 100% si no se proporciona RFC
    # Aplica a ventas/servicios vía Amazon, Mercado Libre, Rappi, Uber, etc.
    # El ISR retenido es acreditable en pagos provisionales y declaración anual.
    reg_emisor_cod = cod_regimen(regimen_emisor)
    if sub_tipo == 'Recibidos' and reg_emisor_cod == '625':
        alertas.append(
            "Emisor en Régimen 625 (Plataformas Tecnológicas) — "
            "NEW 2026 LIF Art. 25 Fr. VI: la plataforma debe haber retenido "
            "ISR 2.5% + IVA 8% sobre el ingreso bruto. "
            "Verificar que exista CFDI de retención emitido por la plataforma; "
            "sin retención la deducción es cuestionable (Art. 27 Fr. V LISR — "
            "retenciones no efectuadas = gasto no deducible). "
            "Si el RFC del receptor no fue proporcionado a la plataforma, "
            "la retención asciende a ISR 20% + IVA 100%"
        )

    if sub_tipo == 'Emitidos' and reg_cod == '625':
        alertas.append(
            "Receptor en Régimen 625 (Plataformas Tecnológicas) — "
            "NEW 2026: la plataforma intermedia tiene obligación de retener "
            "ISR 2.5% e IVA 8% sobre cada operación (LIF 2026 Art. 25 Fr. VI). "
            "Verificar que el CFDI de retención esté disponible para acreditamiento"
        )

    # ── 2. UsoCFDI que NUNCA generan deducción ────────────────────────────────
    if uso_cfdi == 'S01':
        return "NO DEDUCIBLE", (
            "UsoCFDI 'S01' (Sin efectos fiscales) — "
            "el receptor declaró que no usará la factura para deducir"
        )
    if uso_cfdi == 'CP01':
        return "NO DEDUCIBLE", (
            "UsoCFDI 'CP01' es exclusivo del complemento de pago (REP) — "
            "no genera deducción en facturas de ingreso"
        )
    if uso_cfdi == 'P01':
        return "NO DEDUCIBLE", (
            "UsoCFDI 'P01' está obsoleto desde CFDI 4.0 — "
            "no genera efecto fiscal válido"
        )

    # ── 3. Validación inteligente por grupo (I/D/G/CN) ────────────────────────
    alertas_uso = validar_uso_cfdi_inteligente(
        uso_cfdi, regimen_receptor, rfc_receptor or '', tipo_comprobante
    )
    alertas.extend(alertas_uso)

    # ── 3b. Deducciones personales D01-D10 (Art. 151 LISR) ───────────────────
    if uso_cfdi in DEDUCCIONES_PERSONALES:
        desc_d = DEDUCCIONES_PERSONALES[uso_cfdi]
        tipo_p = tipo_persona_por_rfc(rfc_receptor or '')

        # a) Persona Moral — NUNCA puede deducir bajo D
        if tipo_p == 'moral':
            return "NO DEDUCIBLE", (
                f"UsoCFDI '{uso_cfdi}' ({desc_d}) es EXCLUSIVO de Personas Físicas "
                f"(Art. 151 LISR) — el receptor es Persona Moral; "
                f"esta factura NO es deducible bajo ese uso"
            )

        # b) Pago en efectivo — PROHIBIDO para todas las D (Art. 151 LISR)
        forma_cod = str(forma_pago or '').strip().split('-')[0].strip()
        if forma_cod == '01':
            return "NO DEDUCIBLE", (
                f"UsoCFDI '{uso_cfdi}' ({desc_d}) pagado en EFECTIVO — "
                f"Art. 151 LISR prohíbe expresamente el efectivo para deducciones personales; "
                f"se requiere cheque nominativo, transferencia electrónica o tarjeta"
            )

        # c) Válida — clasificar como DEDUCCIÓN PERSONAL con nota de tope anual
        #
        # Topes especiales por UsoCFDI:
        #   D05 → intereses reales (no capital) — Art. 151 Fr. IV LISR
        #   D06 → 10% ingreso acumulable o 5 UMAs anuales ($213,973.20), lo menor — Art. 151 Fr. V LISR
        #   D09 → $152,000 anuales fijos — Art. 185 LISR (estímulo fiscal independiente;
        #          NO sujeto al tope general del 15%/5 UMA del Art. 151)
        #   Resto → 15% ingreso total o 5 UMAs anuales ($213,973.20), lo menor — Art. 151 LISR
        if uso_cfdi == 'D05':
            tope_nota = (
                "D05: tope = intereses reales pagados al año (no el capital) — Art. 151 Fr. IV LISR"
            )
        elif uso_cfdi == 'D06':
            tope_nota = (
                "D06: tope = 10% del ingreso acumulable o 5 UMAs anuales ($213,973.20 en 2026), "
                "lo que sea menor — Art. 151 Fr. V LISR"
            )
        elif uso_cfdi == 'D09':
            tope_nota = (
                "D09: tope = $152,000 anuales — Art. 185 LISR "
                "(estímulo fiscal; NO computa dentro del tope del 15%/5 UMA del Art. 151)"
            )
        else:
            tope_nota = (
                "Tope anual: 15% del ingreso total o 5 UMAs anuales ($213,973.20 en 2026, "
                "UMA anual $42,794.64), lo que sea menor — Art. 151 LISR"
            )
        if alertas:
            return "REVISIÓN", f"DEDUCCIÓN PERSONAL ({desc_d}) | {tope_nota} | " + " | ".join(alertas)
        return "DEDUCCIÓN PERSONAL", f"{desc_d} — {tope_nota}"

    # ── 4. Efectivo: límites Art. 27 Fr. III LISR ─────────────────────────────
    if forma_pago == '01':
        if clave and str(clave).startswith('1510'):
            return "NO DEDUCIBLE", (
                "Combustible pagado en efectivo — Art. 27 Fr. III LISR"
            )
        if monto > 2000:
            return "NO DEDUCIBLE", (
                f"Pago en efectivo de ${monto:,.2f} excede el límite de $2,000 — "
                f"Art. 27 Fr. III LISR"
            )

    # ── 5. PUE con forma de pago 99 ───────────────────────────────────────────
    if metodo == 'PUE' and forma_pago in ('99', None, ''):
        alertas.append(
            "Método PUE con FormaPago '99-Por definir' — "
            "se debe especificar la forma de pago real"
        )

    # ── 6. Deducción extemporánea ─────────────────────────────────────────────
    if anio_emision and anio_filtro and anio_emision != anio_filtro:
        alertas.append(
            f"CFDI del ejercicio {anio_emision} aplicado en {anio_filtro} "
            f"— posible deducción extemporánea (Art. 27 Fr. IV LISR)"
        )

    # ── 7. Régimen sin gastos en factura Recibida ─────────────────────────────
    if sub_tipo == 'Recibidos' and reg_cod and reg_cod in REGIMENES_SIN_GASTOS:
        nombre_reg = REGIMENES_SIN_GASTOS[reg_cod]
        alertas.append(
            f"Régimen {reg_cod} ({nombre_reg}) no contempla deducción de gastos — revisar"
        )

    # ── Resultado final ───────────────────────────────────────────────────────
    if alertas:
        return "REVISIÓN", " | ".join(alertas)

    return "DEDUCIBLE", "Cumple con requisitos fiscales básicos"

# ─────────────────────────────────────────────────────────────────────────────
# ANÁLISIS DE CONCEPTOS DE LA FACTURA MADRE
# ─────────────────────────────────────────────────────────────────────────────
# Evalúa CADA concepto del XML en busca de señales de alerta fiscal:
#   • Descripción vaga o genérica (Art. 29-A Fr. V CFF)
#   • Unidad de medida incompatible con la clave SAT
#   • Cantidad cero o negativa
#   • Mezcla de tasas de IVA en la misma factura (16% y 0% juntos — revisar si es correcto)
#   • Conceptos de nómina en facturas de ingreso (CN01)
#   • Conceptos no deducibles mezclados con deducibles (S01/CP01 en facturas normales)
#   • Importe unitario sospechosamente redondo para servicios intangibles
#   • Número de identificación ausente en productos físicos
#   • IVA declarado en conceptos exentos
# ─────────────────────────────────────────────────────────────────────────────

# Palabras que indican descripción demasiado genérica o vaga
_DESCRIPCIONES_VAGAS = {
    'SERVICIOS', 'SERVICIO', 'VARIOS', 'DIVERSO', 'DIVERSOS', 'GENERAL',
    'HONORARIOS', 'HONORARIO', 'TRABAJO', 'TRABAJOS', 'GASTO', 'GASTOS',
    'COMPRA', 'COMPRAS', 'PRODUCTO', 'PRODUCTOS', 'MATERIAL', 'MATERIALES',
    'SUMINISTRO', 'SUMINISTROS', 'CONCEPTO', 'CONCEPTOS', 'OTROS', 'OTRO',
    'N/A', 'NA', 'NINGUNO', 'SIN DESCRIPCION', 'SIN DESCRIPCIÓN',
}
# Pre-computado una sola vez al cargar el módulo (evita reconstruirlo en cada concepto de cada XML)
_DESCRIPCIONES_VAGAS_NORM = {d.replace(' ', '') for d in _DESCRIPCIONES_VAGAS}

# Claves SAT de nómina que NO deben estar en facturas de ingreso (tipo I).
# CORRECCIÓN: 84111500–84111509 corresponden a "Servicios de personal /
# honorarios profesionales" en el catálogo c_ClaveProdServ del SAT, por lo que
# son perfectamente válidas en CFDIs de ingreso tipo 'I'.
# El set se deja vacío; si en el futuro el SAT publica claves exclusivas de
# nómina (distintas de la lógica UsoCFDI CN01 / TipoDeComprobante N), agregar aquí.
_CLAVES_NOMINA: set = set()

# Claves SAT asociadas a operaciones de alto riesgo (EFOS frecuentes según el SAT)
# Fuente: criterios normativos SAT Art. 69-B CFF y Anexo 24 Resolución Miscelánea Fiscal 2026
_CLAVES_ALTO_RIESGO = {
    # ── Servicios de gestión empresarial (intangibles sin entregable físico) ──
    '80101500', '80101501', '80101502', '80101503', '80101504',
    '80101505', '80101506', '80101507', '80101508', '80101509',
    # ── Consultoría en gestión empresarial ───────────────────────────────────
    '80111500', '80111501', '80111502', '80111503', '80111504',
    # ── Servicios de contabilidad y auditoría ────────────────────────────────
    # (frecuente en EFOS que emiten "servicios contables" ficticios)
    '80121500', '80121501', '80121502', '80121503',
    # ── Publicidad / marketing / relaciones públicas ─────────────────────────
    '80141500', '80141501', '80141502', '80141503',
    '80141600', '80141601', '80141602',
    '80161500', '80161501', '80161502',
    # ── Servicios de recursos humanos / reclutamiento ────────────────────────
    # (EFOS frecuentes en servicios de "outsourcing ficticio" pre-reforma 2021)
    '80101600', '80101601', '80101602',
    # ── Investigación y desarrollo ────────────────────────────────────────────
    '95121500', '95121501', '95121502', '95121503',
    # ── Servicios de capacitación / entrenamiento ────────────────────────────
    # (muy usados en EFOS por su naturaleza intangible)
    '86101500', '86101501', '86101502', '86101503',
    '86111500', '86111501',
    # ── Servicios de tecnología de la información ────────────────────────────
    # (EFOS en "desarrollo de software" y "licencias" sin entregable verificable)
    '81111500', '81111501', '81111502', '81111503',
    '81112000', '81112001', '81112002',
}

# Unidades de medida que aplican a servicios (no deberían usarse con productos físicos)
# Fuente: catálogo c_ClaveUnidad SAT vigente 2026
_UNIDADES_SERVICIO = {'E48', 'ACT', 'SER', 'A9', 'HR', 'DAY', 'WK', 'MON', 'ANN',
                      'HUR', 'MIN', 'SET', 'MTQ', 'LT'}
# Unidades de medida de pieza / unidad que aplican a productos físicos
_UNIDADES_PIEZA    = {'H87', 'EA', 'XBX', 'XPK', 'XUN', 'XST', 'KGM', 'GRM',
                      'LTR', 'MTR', 'CMT', 'MMT', 'MTK', 'PR'}


# ── Sets pre-compilados para alertas de conceptos ────────────────────────────
# Se construyen UNA sola vez al importar el módulo.
# Vivían dentro del loop de conceptos: se recreaban en cada concepto de cada XML.

# Gastos de representación — Art. 28 Fr. IV LISR (NUNCA deducibles)
_REPR_KEYWORDS = frozenset((
    'REPRESENTACION', 'REPRESENTACIÓN',
    'ATENCION A CLIENTES', 'ATENCIÓN A CLIENTES',
    'RELACIONES PUBLICAS', 'RELACIONES PÚBLICAS',
    'GASTOS DE REPRESENTACION', 'GASTOS DE REPRESENTACIÓN',
))

# Viáticos / gastos de viaje — Art. 28 Fr. V LISR
# Códigos SAT c_ClaveProdServ CORRECTOS:
#   90111500–90111503 → Hospedaje / hotel
#   90111600–90111603 → Alojamiento alternativo
#   78111500–78111503 → Transporte aéreo (vuelos)
#   78101500–78101502 → Transporte terrestre de pasajeros
#   78102200–78102202 → Renta de automóvil en viaje
#   11191500–11191503 → Combustibles en viaje
#   90101500–90101503 → Alimentos / restaurante en viaje
#   (72101500 = PLOMERÍA — NO es viático, ver _MTTO_INMUEBLE_CLAVES_SAT)
_VIATICO_CLAVES_SAT = frozenset((
    '90111500','90111501','90111502','90111503',
    '90111600','90111601','90111602','90111603',
    '78111500','78111501','78111502','78111503',
    '78101500','78101501','78101502',
    '78102200','78102201','78102202',
    '11191500','11191501','11191502','11191503',
    '90101500','90101501','90101502','90101503',
))
_VIATICO_DESC_KW = (
    'HOTEL','HOSPEDAJE','VIATICO','VIÁTICO','VIAJE',
    'BOLETO','VUELO','AEROLINEA','AEROLÍNEA','AÉREO',
    'RENTA DE AUTO','RENTA AUTO','ARRENDAMIENTO AUTO',
    'GASOLINA EN VIAJE','COMBUSTIBLE EN VIAJE',
)

# Mantenimiento y reparación de inmuebles — Art. 29 LISR
# Códigos SAT c_ClaveProdServ:
#   72101500–09 → Plomería | 72101600–09 → Electricidad
#   72101700–04 → Pintura  | 72101800–03 → Carpintería
#   72102100–03 → Albañilería | 72102200–03 → Impermeabilización
#   72151500–03 → Mantenimiento de edificios | 72151600–02 → Limpieza
#   72141500–02 → Jardinería
_MTTO_INMUEBLE_CLAVES_SAT = frozenset((
    '72101500','72101501','72101502','72101503','72101504',
    '72101505','72101506','72101507','72101508','72101509',
    '72101600','72101601','72101602','72101603','72101604',
    '72101605','72101606','72101607','72101608','72101609',
    '72101700','72101701','72101702','72101703','72101704',
    '72101800','72101801','72101802','72101803',
    '72102100','72102101','72102102','72102103',
    '72102200','72102201','72102202','72102203',
    '72151500','72151501','72151502','72151503',
    '72151600','72151601','72151602',
    '72141500','72141501','72141502',
))
_MTTO_DESC_KW = (
    'PLOMERIA','PLOMERÍA','PLOMERO','TUBERIA','TUBERÍA',
    'FUGA','DRENAJE','DESAZOLVE','MINGITORIO','SANITARIO',
    'LLAVE DE PASO','LLAVE DE LAVABO','EMPAQUES','SELLOS',
    'ELECTRICIDAD','INSTALACION ELECTRICA','INSTALACIÓN ELÉCTRICA',
    'PINTURA DE INMUEBLE','PINTURA DEL LOCAL','PINTURA DEL EDIFICIO',
    'IMPERMEABILIZACION','IMPERMEABILIZACIÓN','TECHADO',
    'ALBANILERIA','ALBAÑILERÍA','MAMPOSTERIA','MAMPOSTERÍA',
    'MANTENIMIENTO DE INMUEBLE','MANTENIMIENTO DEL LOCAL',
    'MANTENIMIENTO DE EDIFICIO','MANTENIMIENTO DEL EDIFICIO',
    'REPARACION DE INMUEBLE','REPARACIÓN DE INMUEBLE',
)


def analizar_conceptos_factura(conceptos_xml: list, uso_cfdi: str,
                                tipo_comprobante: str = 'I',
                                sub_tipo: str = 'Recibidos') -> str:
    """
    Analiza la lista de nodos Concepto de una factura madre y devuelve
    una cadena con todas las alertas encontradas, separadas por ' | '.
    Si no hay alertas devuelve cadena vacía.

    Parámetros
    ----------
    conceptos_xml   : lista de elementos lxml de los nodos <Concepto>
    uso_cfdi        : UsoCFDI del receptor (ej: 'G03', 'I01')
    tipo_comprobante: 'I' = ingreso, 'E' = egreso, 'N' = nómina
    sub_tipo        : 'Emitidos' | 'Recibidos'
    """
    if not conceptos_xml:
        return ''

    alertas = []
    total_conceptos = len(conceptos_xml)
    tasas_vistas = set()        # para detectar mezcla de tasas
    tiene_ieps   = False
    importes     = []
    tiene_desc_vaga = 0         # contador de conceptos con descripción vaga

    for i, c in enumerate(conceptos_xml, 1):
        desc        = (c.get('Descripcion') or '').strip()
        clave_ps    = (c.get('ClaveProdServ') or '').strip()
        clave_unidad= (c.get('ClaveUnidad') or '').strip().upper()
        unidad      = (c.get('Unidad') or '').strip().upper()
        no_id       = (c.get('NoIdentificacion') or '').strip()
        cantidad    = safe_float(c.get('Cantidad'))
        val_unit    = safe_float(c.get('ValorUnitario'))
        importe     = safe_float(c.get('Importe'))
        descuento   = safe_float(c.get('Descuento'))
        objeto_imp  = (c.get('ObjetoImp') or '').strip()
        importes.append(importe)

        prefijo = f"Concepto {i}" if total_conceptos > 1 else "Concepto"

        # ── 1. Descripción vacía ────────────────────────────────────────────
        if not desc:
            alertas.append(
                f"{prefijo}: descripción vacía — Art. 29-A Fr. V CFF. "
                f"NEW 2026 Art. 29-A Fr. IX: el CFDI debe amparar operaciones 'existentes, "
                f"verdaderas o actos jurídicos reales'; sin descripción el SAT puede "
                f"declararlo falso directamente vía Art. 29-A Bis CFF"
            )

        # ── 2. Descripción demasiado vaga (una sola palabra genérica) ────────
        elif desc.upper() in _DESCRIPCIONES_VAGAS:
            tiene_desc_vaga += 1
            alertas.append(
                f"{prefijo} '{desc}': descripción genérica — el SAT puede rechazar "
                f"la deducción por falta de detalle (Art. 29-A Fr. V CFF). "
                f"NEW 2026 Art. 29-A Fr. IX: el CFDI debe amparar operaciones 'existentes, "
                f"verdaderas o actos jurídicos reales' — descripción vaga es señal de "
                f"posible simulación; el SAT puede declarar el CFDI falso (Art. 29-A Bis CFF)"
            )
        elif len(desc) <= 8 and desc.upper().replace(' ', '') in _DESCRIPCIONES_VAGAS_NORM:
            tiene_desc_vaga += 1
            alertas.append(
                f"{prefijo} '{desc}': descripción muy corta/vaga — "
                f"ampliar para acreditar materialidad"
            )

        # ── 3. Cantidad cero o negativa en factura de ingreso ────────────────
        if tipo_comprobante == 'I' and cantidad <= 0:
            alertas.append(
                f"{prefijo}: cantidad {cantidad} — no válida en factura de ingreso; "
                f"verificar si debe ser nota de crédito (tipo 'E')"
            )

        # ── 4. Valor unitario cero con importe positivo ──────────────────────
        if val_unit == 0 and importe > 0:
            alertas.append(
                f"{prefijo}: ValorUnitario=0 pero Importe={importe:.2f} — "
                f"incongruencia; puede ser señal de captura manual incorrecta"
            )

        # ── 5. Clave SAT ausente o inválida ─────────────────────────────────
        if not clave_ps:
            alertas.append(f"{prefijo}: ClaveProdServ vacía — requerida por Art. 29-A CFF")
        elif len(clave_ps) < 6:
            alertas.append(
                f"{prefijo}: ClaveProdServ '{clave_ps}' muy corta — "
                f"verificar que sea del catálogo c_ClaveProdServ SAT"
            )

        # ── 6. Claves de nómina en facturas de ingreso ───────────────────────
        if clave_ps in _CLAVES_NOMINA and tipo_comprobante == 'I':
            alertas.append(
                f"{prefijo}: ClaveProd '{clave_ps}' es de nómina — "
                f"no debe usarse en facturas de ingreso (tipo 'I'); "
                f"si es pago de sueldos, usar CFDI de nómina tipo 'N'"
            )

        # ── 7. Claves de alto riesgo / EFOS ─────────────────────────────────
        if clave_ps in _CLAVES_ALTO_RIESGO and sub_tipo == 'Recibidos':
            alertas.append(
                f"{prefijo}: ClaveProd '{clave_ps}' aparece frecuentemente en "
                f"operaciones de EFOS (Art. 69-B CFF). "
                f"NEW 2026 Art. 29-A Fr. IX: el CFDI debe amparar operaciones reales y "
                f"verificables — documentar los 5 ejes R.2.9.19: "
                f"(1) activos, (2) personal, (3) infraestructura, "
                f"(4) capacidad material y (5) trazabilidad "
                f"(contrato, entregables, evidencia de ejecución). "
                f"Art. 29-A Bis CFF: el SAT puede declarar el CFDI falso directamente. "
                f"Art. 49 Bis CFF: plazo exprés de 24 días hábiles si inicia visita domiciliaria"
            )

        # ── 8. Número de identificación ausente en productos físicos ─────────
        if (not no_id or no_id in ('', '0', 'NA', 'N/A')) and clave_unidad in _UNIDADES_PIEZA:
            # Solo alertar si el valor unitario es alto (producto de alto valor sin serie)
            if val_unit > 5000:
                alertas.append(
                    f"{prefijo}: NoIdentificacion ausente en producto físico de "
                    f"${val_unit:,.2f} — para productos de alto valor se recomienda "
                    f"número de serie o lote para acreditar existencia"
                )

        # ── 9. Gastos de representación — Art. 28 Fr. IV LISR (NUNCA deducibles) ──
        if sub_tipo == 'Recibidos' and any(k in desc.upper() for k in _REPR_KEYWORDS):
            alertas.append(
                f"{prefijo} '{desc[:60]}': posible GASTO DE REPRESENTACIÓN — "
                f"Art. 28 Fr. IV LISR establece que los gastos de representación "
                f"NUNCA son deducibles. Revisar si corresponde a esta categoría; "
                f"si es obsequio a cliente general, podría amparo en Art. 28 Fr. III excepción"
            )

        # ── 9b. Viáticos y gastos de viaje — Art. 28 Fr. V LISR ──────────────
        es_viatico = (
            clave_ps in _VIATICO_CLAVES_SAT
            or any(k in desc.upper() for k in _VIATICO_DESC_KW)
        )
        if es_viatico and sub_tipo == 'Recibidos':
            alertas.append(
                f"{prefijo} '{desc[:60]}': posible VIÁTICO o GASTO DE VIAJE — "
                f"Art. 28 Fr. V LISR: deducible solo si se eroga FUERA de 50 km del "
                f"establecimiento y el beneficiario es empleado o prestador de servicios prof. "
                f"Límites 2026: renta auto en viaje $850/día; hospedaje extranjero $3,850/día. "
                f"Verificar que el CFDI ampare el desplazamiento y conservar comprobante de "
                f"hospedaje o transporte como soporte (Art. 28 Fr. V LISR)"
            )

        # ── 9c. Mantenimiento y reparación de inmuebles — Art. 29 LISR ──────
        es_mtto_inmueble = (
            clave_ps in _MTTO_INMUEBLE_CLAVES_SAT
            or any(k in desc.upper() for k in _MTTO_DESC_KW)
        )
        if es_mtto_inmueble and sub_tipo == 'Recibidos':
            alertas.append(
                f"{prefijo} '{desc[:60]}': MANTENIMIENTO Y REPARACIÓN DE INMUEBLE — "
                f"deducible como gasto del ejercicio (Art. 29 LISR) siempre que: "
                f"(1) el inmueble esté relacionado con la actividad empresarial, "
                f"(2) el gasto no constituya una mejora que incremente el valor del bien "
                f"(en ese caso sería activo fijo — Art. 36 Fr. II LISR); "
                f"conservar contrato o presupuesto como soporte de materialidad "
                f"(Art. 29-A Fr. IX CFF 2026)"
            )

        # ── 10. Importe redondo sospechoso en servicios intangibles ──────────
        # Servicios con importe exactamente redondo (sin centavos) y monto alto
        # pueden indicar que no hubo cálculo real (tarifas pactadas sin soporte)
        if (importe > 50000 and importe == int(importe)
                and clave_unidad in _UNIDADES_SERVICIO
                and sub_tipo == 'Recibidos'):
            alertas.append(
                f"{prefijo}: servicio por ${importe:,.0f} (monto exactamente redondo) — "
                f"conservar contrato con desglose de tarifas para acreditar el precio"
            )

        # ── 10. Acumular tasas de IVA vistas ─────────────────────────────────
        todos_tras = c.xpath('.//*[local-name()="Traslado"]')
        for t_nodo in todos_tras:
            if norm_imp(t_nodo.get('Impuesto')) == '002':
                tasa = t_nodo.get('TasaOCuota', '')
                if tasa:
                    tasas_vistas.add(tasa)
            if es_ieps(t_nodo, 'Impuesto'):
                tiene_ieps = True

        # ── 11. ObjetoImp = 01 (no objeto de impuesto) ───────────────────────
        if objeto_imp == '01':
            # Siempre marcar: el concepto está exento de impuestos (no traslada ni retiene)
            alertas.append(
                f"{prefijo}: ObjetoImp='01' — NO OBJETO DE IMPUESTO; "
                f"este concepto no genera IVA ni retenciones. "
                f"Verificar que el producto/servicio efectivamente esté exento de impuestos según LIVA/LISR"
            )
            if todos_tras:
                alertas.append(
                    f"{prefijo}: ObjetoImp='01' (no objeto) pero tiene "
                    f"nodos de traslado — INCONSISTENCIA en el XML; verificar con el emisor"
                )

        # ── 12. Descuento mayor al importe ───────────────────────────────────
        if descuento > importe:
            alertas.append(
                f"{prefijo}: Descuento ({descuento:.2f}) mayor al Importe ({importe:.2f}) — "
                f"error en el XML; el descuento no puede superar el valor del concepto"
            )

    # ── 13. Mezcla de tasas de IVA (16% y 0% en la misma factura) ────────────
    tasas_con_valor = {t for t in tasas_vistas if t not in ('0.000000', '0')}
    tasas_cero      = {t for t in tasas_vistas if t in ('0.000000', '0')}
    if tasas_con_valor and tasas_cero and total_conceptos > 1:
        alertas.append(
            "Mezcla de tasas IVA: la factura tiene conceptos al 16% y al 0%/exento — "
            "verificar que cada producto corresponda a la tasa correcta según LIVA; "
            "errores de tasa son causa frecuente de rechazo en auditorías"
        )

    # ── 14. IEPS presente — recordatorio de documentación ────────────────────
    if tiene_ieps and sub_tipo == 'Recibidos':
        alertas.append(
            "Factura incluye IEPS — verificar que el producto esté en el catálogo LIEPS "
            "y que la tasa corresponda; el IEPS acreditable requiere que sea trasladado "
            "expresamente en el CFDI (Art. 4 LIEPS)"
        )

    # ── 15. Todos los conceptos tienen descripción vaga ──────────────────────
    if tiene_desc_vaga == total_conceptos and total_conceptos > 0:
        # Escalar la alerta: si TODOS son vagos es más grave
        alertas.append(
            "TODOS los conceptos tienen descripción genérica/vaga — riesgo elevado "
            "de rechazo por parte del SAT; solicitar CFDI con descripciones detalladas"
        )

    return ' | '.join(alertas)


# ─────────────────────────────────────────────────────────────────────────────
# PARSEO XML
# ─────────────────────────────────────────────────────────────────────────────
import threading as _threading

# Contadores de caché compartidos entre threads del executor (protegidos con lock)
_cache_counter_lock = _threading.Lock()
_cache_hits_global  = [0]   # [0] para mutar dentro del lock
_cache_new_global   = [0]


def _reset_cache_counters():
    with _cache_counter_lock:
        _cache_hits_global[0] = 0
        _cache_new_global[0]  = 0


def _get_cache_counters():
    with _cache_counter_lock:
        return _cache_hits_global[0], _cache_new_global[0]


def parsear_xml(args):
    # args puede tener 4 o 5 elementos (con/sin mem_mtime)
    ruta        = args[0]
    rfc_cliente = args[1]
    sub_tipo    = args[2]
    anios_lista = args[3]
    _mem_mtime  = args[4] if len(args) > 4 else None

    if isinstance(anios_lista, str):
        anios_lista = [anios_lista]

    # ── Caché: verificar mtime en memoria, leer resultado de SQLite solo si hay hit ──
    # Con _mem_mtime: O(1) para saber si el XML está en caché.
    # Un solo SELECT adicional solo cuando hay hit — evita 177k conexiones.
    try:
        mtime_real = os.path.getmtime(ruta)
    except OSError:
        mtime_real = -1.0

    if _mem_mtime is not None:
        mtime_cached = _mem_mtime.get(ruta)
        if mtime_cached is not None and abs(mtime_cached - mtime_real) < 0.01:
            # mtime coincide → leer resultado de SQLite (1 SELECT)
            _cached = _cache_get(ruta)
            if _cached is not _CACHE_MISS:
                with _cache_counter_lock:
                    _cache_hits_global[0] += 1
                return _cached
    else:
        # Sin mem_mtime: fallback completo a SQLite
        _cached = _cache_get(ruta)
        if _cached is not _CACHE_MISS:
            with _cache_counter_lock:
                _cache_hits_global[0] += 1
            return _cached
    anios_set = set(anios_lista)
    try:
        tree = etree.parse(ruta)
        root = tree.getroot()
        tipo = root.get('TipoDeComprobante')

        emisores = root.xpath('//*[local-name()="Emisor"]')
        receptores = root.xpath('//*[local-name()="Receptor"]')
        if not emisores or not receptores:
            _cache_set(ruta, None)   # XML malformado — siempre None
            return None
        e_node = emisores[0]
        r_node = receptores[0]
        rfc_e = e_node.get('Rfc', '').upper()
        rfc_r = r_node.get('Rfc', '').upper()

        if sub_tipo == "Emitidos" and rfc_e != rfc_cliente:
            _cache_set(ruta, None)   # XML de otro RFC — siempre None para este cliente
            return None
        if sub_tipo == "Recibidos" and rfc_r != rfc_cliente:
            _cache_set(ruta, None)   # XML de otro RFC — siempre None para este cliente
            return None

        tfd_nodes = root.xpath('//*[local-name()="TimbreFiscalDigital"]')
        if not tfd_nodes:
            _cache_set(ruta, None)   # No es CFDI sellado — siempre None
            return None
        uuid = (tfd_nodes[0].get('UUID') or '').upper().strip()
        if not uuid:
            _cache_set(ruta, None)   # CFDI sin UUID — no procesable
            return None

        if tipo == 'P':
            f_emision_rep = root.get('Fecha', '')
            serie_rep = root.get('Serie', '')
            folio_rep = root.get('Folio', '')
            identidad_rep = {
                "REP_RFC_E": e_node.get('Rfc'),
                "REP_NOM_E": e_node.get('Nombre'),
                "REP_REG_E": e_node.get('RegimenFiscal'),
                "REP_RFC_R": r_node.get('Rfc'),
                "REP_NOM_R": r_node.get('Nombre'),
                "REP_REG_R": r_node.get('RegimenFiscalReceptor') or r_node.get('RegimenFiscal'),
                "REP_USO_CFDI": r_node.get('UsoCFDI'),
                "REP_SERIE": serie_rep,
                "REP_FOLIO": folio_rep,
                "ESTADO_SAT_REP": "VIGENTE",
            }
            pagos_resultado = []

            for p_nodo in root.xpath('//*[local-name()="Pago"]'):
                f_pago_raw = p_nodo.get('FechaPago', '')
                if 'T' in f_pago_raw:
                    f_pago = f_pago_raw.split('T')[0]
                else:
                    f_pago = f_pago_raw[:10]

                partes = f_pago.split('-')
                if len(partes) < 3:
                    continue
                anio_rep = partes[0]
                # Aceptar REPs de cualquier año en la lista O del año siguiente al máximo.
                # Caso típico: factura emitida en dic-2025, cobrada en ene-2026.
                # REPs de años anteriores al mínimo filtrado se descartan.
                anio_siguiente = str(int(max(anios_set)) + 1)
                if anio_rep not in anios_set and anio_rep != anio_siguiente:
                    continue

                mes_pago = partes[1]
                c_forma = p_nodo.get('FormaDePagoP')
                moneda_p = (p_nodo.get('MonedaP') or 'MXN').upper().strip()
                tipo_cambio_p = safe_float(p_nodo.get('TipoCambioP') or 1.0) or 1.0

                for d_rel in p_nodo.xpath('.//*[local-name()="DoctoRelacionado"]'):
                    u_madre = (d_rel.get('IdDocumento') or '').upper().strip()
                    if not u_madre:
                        u_madre = (d_rel.get('UUID') or '').upper().strip()
                    if not u_madre:
                        continue

                    monto_neto_dr = safe_float(d_rel.get('ImpPagado'))
                    todos_dr = d_rel.xpath('.//*[local-name()="TrasladoDR"]')

                    # ImpPagado en Pagos20 = neto transferido = base + IVA_trasladado − retenciones.
                    # Las retenciones YA fueron descontadas por el pagador antes de transferir.
                    # NOTA: cuando MonedaP ≠ MXN (p.ej. MXV, USD) el ImpPagado está en la moneda
                    # del pago; se convierte a MXN aplicando TipoCambioP.
                    _imp_pagado_raw = safe_float(d_rel.get('ImpPagado'))
                    if moneda_p not in ('MXN', 'XXX'):
                        monto_imp_pagado = round(_imp_pagado_raw * tipo_cambio_p, 6)
                    else:
                        monto_imp_pagado = _imp_pagado_raw

                    # Factor de conversión a MXN para BaseDR / ImporteDR
                    _tc = tipo_cambio_p if moneda_p not in ('MXN', 'XXX') else 1.0

                    imp_p = {}
                    tiene = False
                    for label, tasa in TASAS_ORDENADAS:
                        nodos_t = [x for x in todos_dr
                                   if norm_imp(x.get('ImpuestoDR')) == '002'
                                   and x.get('TasaOCuotaDR') in (tasa, str(float(tasa)))]
                        b = round(sum(safe_float(x.get('BaseDR')) for x in nodos_t) * _tc, 6)
                        i = round(sum(safe_float(x.get('ImporteDR')) for x in nodos_t) * _tc, 6)
                        imp_p[f'B{label}_P'] = b
                        imp_p[f'I{label}_P'] = i
                        # FIX tasa cero: activar 'tiene' cuando hay nodos IVA con base > 0,
                        # aunque el importe del impuesto sea 0 (tasa 0% es IVA válido, no fallback).
                        if b > 0 or nodos_t:
                            tiene = True

                    ieps_dr = [n for n in todos_dr if es_ieps(n, 'ImpuestoDR')]
                    imp_p['BIEPS_P'] = round(sum(safe_float(x.get('BaseDR')) for x in ieps_dr) * _tc, 6)
                    imp_p['IEPS_P'] = round(sum(safe_float(x.get('ImporteDR')) for x in ieps_dr) * _tc, 6)
                    if imp_p['BIEPS_P'] > 0:
                        tiene = True

                    # FIX exentos: calcular B_EXENTO_P ANTES del fallback y activar 'tiene'
                    # cuando hay base exenta (TipoFactorDR='Exento'). Sin este fix las
                    # facturas exentas caían al fallback que asumía IVA 16%.
                    imp_p['B_EXENTO_P'] = round(
                        sum(safe_float(x.get('BaseDR'))
                            for x in todos_dr if x.get('TipoFactorDR') == 'Exento') * _tc, 6
                    )
                    if imp_p['B_EXENTO_P'] > 0:
                        tiene = True

                    ret_nodes = d_rel.xpath('.//*[local-name()="RetencionDR"]')
                    i_ret_p = round(sum(safe_float(x.get('ImporteDR')) for x in ret_nodes
                                  if norm_imp(x.get('ImpuestoDR')) == '002') * _tc, 6)
                    r_ret_p = round(sum(safe_float(x.get('ImporteDR')) for x in ret_nodes
                                  if norm_imp(x.get('ImpuestoDR')) == '001') * _tc, 6)
                    imp_p['IVA_RET_P'] = i_ret_p
                    imp_p['ISR_RET_P'] = r_ret_p

                    # Fallback: si el REP no trae desglose de impuestos, determinar si es
                    # porque la factura es ObjetoImpDR='01' (no objeto de impuesto) o por
                    # XML mal formado que debería tener IVA al 16%.
                    #
                    # ObjetoImpDR='01' → el ImpPagado ES la base completa sin IVA.
                    #   NO se descompone al 16%; se registra como base 0% (sin impuesto).
                    # ObjetoImpDR ausente o '02'/'03' sin nodos DR → se asume IVA 16%
                    #   (XML mal formado pero factura sí tiene impuestos).
                    objeto_imp_dr = (d_rel.get('ObjetoImpDR') or '').strip()
                    _fallback_16 = False   # bandera: se usó estimación al 16% por XML sin desglose
                    if not tiene and imp_p['B_EXENTO_P'] == 0:
                        if objeto_imp_dr == '01':
                            # No objeto de impuesto: ImpPagado = base pura sin IVA
                            # Se registra en B_NO_OBJ_P (columna propia, no mezclar con tasa 0%)
                            imp_p['B_NO_OBJ_P'] = monto_imp_pagado
                        else:
                            # XML sin desglose pero la factura sí tiene IVA → estimar al 16%
                            bruto_estimado = monto_imp_pagado + i_ret_p + r_ret_p
                            base_c = bruto_estimado / 1.16
                            imp_p['B16_P'] = base_c
                            imp_p['I16_P'] = bruto_estimado - base_c
                            _fallback_16 = True   # marcar que los importes son estimados

                    # monto_bruto_dr = base + IVA trasladado (sin descontar retenciones)
                    # = lo que se facturó en este DoctoRelacionado antes de retenciones
                    # NOTA: cuando existe IEPS (impuesto 003) junto con IVA, la BaseDR del
                    # IVA ya incluye el importe IEPS. Sumar además BaseDR del IEPS sería
                    # doble conteo. Solo se usa la base IEPS cuando NO hay bases IVA.
                    # CASO ObjetoImpDR='01': no hay impuestos en absoluto; el monto_bruto_dr
                    # es directamente el ImpPagado (ya es el neto sin retenciones).
                    iva_bases_p = sum(imp_p.get(f'B{l}_P', 0) for l, _ in TASAS_ORDENADAS) + imp_p.get('B_EXENTO_P', 0)
                    iva_imp_p = sum(imp_p.get(f'I{l}_P', 0) for l, _ in TASAS_ORDENADAS)
                    b_no_obj_p = imp_p.get('B_NO_OBJ_P', 0)
                    if b_no_obj_p > 0 and iva_bases_p == 0 and imp_p.get('BIEPS_P', 0) == 0:
                        # No objeto de impuesto: ImpPagado ya es el monto bruto (sin IVA)
                        monto_bruto_dr = monto_imp_pagado
                    elif iva_bases_p > 0:
                        # IVA base ya contiene el IEPS; no se agrega BaseDR de IEPS por separado
                        monto_bruto_dr = iva_bases_p + iva_imp_p
                    else:
                        # Sin IVA: sólo IEPS
                        monto_bruto_dr = imp_p.get('BIEPS_P', 0) + imp_p.get('IEPS_P', 0)

                    # monto_total_pagado = ImpPagado oficial SAT (lo que se transfirió)
                    monto_neto_dr = monto_imp_pagado
                    cobrado_mes   = monto_neto_dr    # lo transferido = ImpPagado

                    # DIF_CUADRE_P = ImpPagado − (bases + impuestos − retenciones)
                    # Positivo: lo cobrado supera al desglose del REP
                    # Negativo: el desglose supera a ImpPagado (diferencia no explicada)
                    # Cero: cuadre correcto
                    imp_p['_DIF_INTERNO'] = round(
                        monto_imp_pagado - (monto_bruto_dr - i_ret_p - r_ret_p), 6
                    )

                    pagos_resultado.append({
                        'u_madre': u_madre,
                        'uuid_rep': uuid,
                        'f_emision_rep': f_emision_rep,
                        'fecha_pago': f_pago,
                        'mes_pago': mes_pago,
                        'monto_bruto_dr': monto_bruto_dr,
                        'monto_neto_dr': monto_neto_dr,
                        'iva_ret_p': i_ret_p,
                        'isr_ret_p': r_ret_p,
                        'forma_p_code': c_forma,
                        'forma_p': FORMAS_PAGO_MAP.get(c_forma, c_forma),
                        'objeto_p': OBJETO_IMP_MAP.get(d_rel.get('ObjetoImpDR'), d_rel.get('ObjetoImpDR')),
                        'cobrado_mes_calc': cobrado_mes,
                        # Datos de pago parcial (BUG 6: NumParcialidad e ImpSaldoInsoluto)
                        'num_parcialidad': safe_float(d_rel.get('NumParcialidad') or 0),
                        'imp_saldo_ant': safe_float(d_rel.get('ImpSaldoAnt') or 0),
                        'imp_saldo_insoluto': safe_float(d_rel.get('ImpSaldoInsoluto') or 0),
                        '_fallback_16': _fallback_16,
                        **imp_p,
                        **identidad_rep,
                    })
            _resultado_rep = ('REP', pagos_resultado) if pagos_resultado else None
            _cache_set(ruta, _resultado_rep)
            with _cache_counter_lock:
                _cache_new_global[0] += 1
            return _resultado_rep

        elif tipo in ('I', 'E'):
            f_emision = root.get('Fecha', '')
            anio_xml = f_emision[:4]
            es_anio_filtro = anio_xml in anios_set
            es_nota_credito_tmp = (tipo == 'E')
            if not es_anio_filtro and es_nota_credito_tmp:
                return None
            solo_referencia = not es_anio_filtro
            # Guardar el año real del XML para que la segunda pasada sepa a qué año pertenece
            anio_filtro = anio_xml if es_anio_filtro else anio_xml
            metodo = root.get('MetodoPago')
            total_f_raw = safe_float(root.get('Total'))
            moneda_m = (root.get('Moneda') or 'MXN').upper().strip()
            # TipoCambio en CFDI 4.0: presente cuando Moneda ≠ MXN y ≠ XXX.
            # Para moneda XXX (sin moneda específica, p.ej. REP) no aplica conversión.
            _tc_m = safe_float(root.get('TipoCambio') or 1.0) or 1.0
            if moneda_m in ('MXN', 'XXX'):
                _tc_m = 1.0
            total_f = round(total_f_raw * _tc_m, 6)
            forma_pago_m = root.get('FormaPago')
            uso_madre = r_node.get('UsoCFDI')
            mes_emision = f_emision[5:7]
            serie_madre = root.get('Serie', '')
            folio_madre = root.get('Folio', '')

            es_nota_credito = (tipo == 'E')
            uuids_relacionados = []
            if es_nota_credito:
                for rel_nodo in root.xpath('//*[local-name()="CfdiRelacionado"]'):
                    uid_rel = rel_nodo.get('UUID', '').upper()
                    if uid_rel:
                        uuids_relacionados.append(uid_rel)

            todos_traslados_doc = root.xpath('//*[local-name()="Traslado"]')

            # ── Impuestos globales del comprobante (nivel cfdi:Impuestos) ────────
            # Usamos estas bases para corregir discrepancias de redondeo en conceptos
            # (ej: Importe="559.482758" en concepto vs Base="559.48" en nivel global)
            _global_tras_nodos = [
                n for n in todos_traslados_doc
                if n.getparent() is not None
                and local_name(n.getparent()) == 'Traslados'
                and n.getparent().getparent() is not None
                and local_name(n.getparent().getparent()) == 'Impuestos'
                and n.getparent().getparent().getparent() is not None
                and local_name(n.getparent().getparent().getparent()) != 'Concepto'
            ]
            _global_bases = {}   # tasa_lbl → (base, importe) desde nivel comprobante
            for _gn in _global_tras_nodos:
                _imp_norm = (_gn.get('Impuesto') or '').strip().zfill(3)
                if _imp_norm == '002':
                    _lbl = _TASA_MAP.get(_gn.get('TasaOCuota', ''))
                    if _lbl:
                        _gb = round(safe_float(_gn.get('Base')) * _tc_m, 2)
                        _gi = round(safe_float(_gn.get('Importe')) * _tc_m, 2)
                        if _lbl not in _global_bases:
                            _global_bases[_lbl] = (_gb, _gi)
                        else:
                            _global_bases[_lbl] = (
                                _global_bases[_lbl][0] + _gb,
                                _global_bases[_lbl][1] + _gi,
                            )
            ieps_comp_nodos = [
                n for n in todos_traslados_doc
                if es_ieps(n, 'Impuesto')
                and n.getparent() is not None
                and local_name(n.getparent()) == 'Traslados'
                and n.getparent().getparent() is not None
                and local_name(n.getparent().getparent()) == 'Impuestos'
                and n.getparent().getparent().getparent() is not None
                and local_name(n.getparent().getparent().getparent()) != 'Concepto'
            ]
            ieps_comp_t = sum(safe_float(x.get('Importe')) for x in ieps_comp_nodos)
            ieps_comp_b = sum(safe_float(x.get('Base')) for x in ieps_comp_nodos)

            conceptos = root.xpath('//*[local-name()="Concepto"]')
            num_conc = len(conceptos) or 1

            # Si algún concepto ya declara IEPS a nivel de concepto, el ieps_comp_t
            # es sólo el resumen del comprobante (duplicado). No se usa el fallback.
            total_ieps_en_conceptos = sum(
                sum(safe_float(x.get('Importe'))
                    for x in c.xpath('.//*[local-name()="Traslado"]')
                    if es_ieps(x, 'Impuesto'))
                for c in conceptos
            )
            ieps_ya_cubierto_en_conceptos = total_ieps_en_conceptos > 0

            # ── Análisis de conceptos de la factura (alertas fiscales / materialidad) ──
            # Se ejecuta UNA vez por XML y se copia a todas las filas del mismo UUID.
            alertas_conceptos = analizar_conceptos_factura(
                conceptos_xml    = conceptos,
                uso_cfdi         = uso_madre,
                tipo_comprobante = tipo,
                sub_tipo         = sub_tipo,
            )

            # SubTotal y Descuento del comprobante — se leen UNA vez fuera del loop
            # Se multiplican por _tc_m para convertir a MXN si la factura es en otra moneda.
            _subtotal_xml  = round(safe_float(root.get('SubTotal')) * _tc_m, 6)
            _descuento_xml = round(safe_float(root.get('Descuento')) * _tc_m, 6)
            _base_xml = (_subtotal_xml - _descuento_xml) if _subtotal_xml > 0 else total_f

            filas = []
            for c in conceptos:
                subtotal_c = round(safe_float(c.get('Importe')) * _tc_m, 6)
                descuento_c = round(safe_float(c.get('Descuento')) * _tc_m, 6)
                clave_ps = c.get('ClaveProdServ') or ''

                # xpath directo a hijos inmediatos — sin recorrer árbol completo con iter()
                todos_tras = c.xpath('*[local-name()="Impuestos"]/*[local-name()="Traslados"]/*[local-name()="Traslado"]')
                ret_nodos  = c.xpath('*[local-name()="Impuestos"]/*[local-name()="Retenciones"]/*[local-name()="Retencion"]')

                tras_iva = 0.0; ieps_c = []
                imp_c = {'BASE_16': 0.0, 'IVA_16': 0.0, 'BASE_08': 0.0, 'IVA_08': 0.0,
                         'BASE_00': 0.0, 'IVA_00': 0.0, 'BASE_NO_OBJETO': 0.0, 'BASE_EXENTA': 0.0}

                for t in todos_tras:
                    imp_norm = (t.get('Impuesto') or '').strip().zfill(3)
                    if imp_norm == '002':
                        tras_iva += round(safe_float(t.get('Importe')) * _tc_m, 6)
                        lbl = _TASA_MAP.get(t.get('TasaOCuota', ''))
                        if lbl:
                            imp_c[f'BASE_{lbl}'] += round(safe_float(t.get('Base')) * _tc_m, 6)
                            imp_c[f'IVA_{lbl}']  += round(safe_float(t.get('Importe')) * _tc_m, 6)
                        if t.get('TipoFactor') == 'Exento':
                            imp_c['BASE_EXENTA'] += round(safe_float(t.get('Base')) * _tc_m, 6)
                    elif imp_norm == '003':
                        ieps_c.append(t)

                # ── Corrección de redondeo usando bases globales del comprobante ──
                # Cuando hay un solo concepto, las bases globales son autoritativas.
                if num_conc == 1 and _global_bases:
                    for _lbl, (_gb, _gi) in _global_bases.items():
                        if _lbl in ('16', '08', '00'):
                            imp_c[f'BASE_{_lbl}'] = _gb
                            imp_c[f'IVA_{_lbl}']  = _gi
                    # Recalcular tras_iva con los valores corregidos
                    tras_iva = sum(imp_c[f'IVA_{l}'] for l in ('16','08','00') if f'IVA_{l}' in imp_c)
                    # Corregir subtotal_c usando SubTotal del encabezado (evita decimales extendidos)
                    subtotal_c = _subtotal_xml - _descuento_xml if _subtotal_xml > 0 else subtotal_c

                # BASE_NO_OBJETO: importe neto del concepto cuando ObjetoImp='01'
                # subtotal_c y descuento_c ya están calculados arriba (líneas 1482-1483)
                # igual que para el resto de conceptos: Importe - Descuento del concepto
                objeto_imp_c = (c.get('ObjetoImp') or '').strip()
                if objeto_imp_c == '01':
                    imp_c['BASE_NO_OBJETO'] += subtotal_c - descuento_c

                iva_ret_m = round(sum(safe_float(r.get('Importe')) for r in ret_nodos if (r.get('Impuesto') or '').strip().zfill(3) == '002') * _tc_m, 6)
                isr_ret_m = round(sum(safe_float(r.get('Importe')) for r in ret_nodos if (r.get('Impuesto') or '').strip().zfill(3) == '001') * _tc_m, 6)

                tras_ieps = round(sum(safe_float(x.get('Importe')) for x in ieps_c) * _tc_m, 6)
                base_ieps_c = round(sum(safe_float(x.get('Base')) for x in ieps_c) * _tc_m, 6)
                if tras_ieps == 0 and ieps_comp_t > 0 and not ieps_ya_cubierto_en_conceptos:
                    tras_ieps = round(ieps_comp_t * _tc_m / num_conc, 6)
                    base_ieps_c = round(ieps_comp_b * _tc_m / num_conc, 6)

                total_ret_m = iva_ret_m + isr_ret_m
                bruto_concepto = (subtotal_c - descuento_c) + tras_iva + tras_ieps
                prop = (bruto_concepto - total_ret_m) / total_f if total_f > 0 else 0

                imp_c['BASE_IEPS'] = base_ieps_c
                imp_c['IEPS_PRODUCTO'] = tras_ieps
                imp_c['IVA_RET_MADRE'] = iva_ret_m
                imp_c['ISR_RET_MADRE'] = isr_ret_m

                # TOTAL_FACTURA_MADRE = bruto facturado (SubTotal + todos impuestos - retenciones)
                neto_concepto_m = bruto_concepto - total_ret_m
                # Corrección final: para un solo concepto, usar total_f oficial del encabezado
                # si la diferencia es solo por redondeo de decimales extendidos (< $0.10)
                if num_conc == 1 and total_f > 0 and abs(neto_concepto_m - total_f) < 0.10:
                    neto_concepto_m = total_f
                    bruto_concepto  = total_f + total_ret_m
                bases_m = (imp_c['BASE_16'] + imp_c['BASE_08'] + imp_c['BASE_00']
                           + imp_c['BASE_IEPS'] + imp_c['BASE_EXENTA'])
                iva_m = (imp_c['IVA_16'] + imp_c['IVA_08']
                         + imp_c['IVA_00'] + imp_c['IEPS_PRODUCTO'])
                # BASE_ISR_M = TOTAL_FACTURA_MADRE + RET_ISR + RET_IVA - IVA_08 - IVA_16
                # Base gravable ISR de la factura madre: misma logica que BASE_ISR en cobrado/REP
                imp_c['BASE_ISR_M'] = round(
                    neto_concepto_m + isr_ret_m + iva_ret_m
                    - imp_c['IVA_08'] - imp_c['IVA_16'], 6
                )

                filas.append({
                    'uuid': uuid,
                    'f_emision': f_emision,
                    'mes_emision': mes_emision,
                    'metodo': metodo,
                    'total_f': total_f,
                    'forma_pago_m': forma_pago_m,
                    'uso_madre': uso_madre,
                    'sub_tipo': sub_tipo,
                    'anio_filtro': anio_xml,
                    'clave_ps': clave_ps,
                    'bruto_c': bruto_concepto,
                    'total_concepto': bruto_concepto,
                    'total_factura': neto_concepto_m,
                    'prop': prop,
                    'tras_ieps': tras_ieps,
                    'base_ieps_c': base_ieps_c,
                    'descripcion': sanitizar_texto_excel(c.get('Descripcion')),
                    'objeto_imp': OBJETO_IMP_MAP.get(c.get('ObjetoImp'), c.get('ObjetoImp')),
                    'es_nota_credito': es_nota_credito,
                    'uuids_relacionados': ' | '.join(str(u) for u in uuids_relacionados) if isinstance(uuids_relacionados, list) else str(uuids_relacionados or ''),
                    'alertas_conceptos': alertas_conceptos,
                    # Índice posicional del concepto dentro del XML (0-based).
                    # Necesario para deduplicar correctamente: una factura puede tener
                    # N conceptos con la misma clave_ps+descripcion (ej: gasolineras
                    # con varios despachos del mismo combustible). Sin este índice la
                    # deduplicación los colapsa en uno solo perdiendo importes.
                    '_idx_concepto': len(filas),
                    'rfc_e': e_node.get('Rfc'), 'nom_e': e_node.get('Nombre'),
                    'reg_e': e_node.get('RegimenFiscal'),
                    'rfc_r': r_node.get('Rfc'), 'nom_r': r_node.get('Nombre'),
                    'reg_r': r_node.get('RegimenFiscalReceptor'),
                    'serie_madre': serie_madre,
                    'folio_madre': folio_madre,
                    **imp_c,
                })
            _resultado_fac = ('FACTURA', filas, solo_referencia) if filas else None
            _cache_set(ruta, _resultado_fac)
            with _cache_counter_lock:
                _cache_new_global[0] += 1
            return _resultado_fac

        else:
            # Tipo desconocido (N=nómina, T=traslado, S=egreso, None, etc.)
            # Cachear None para no reprocesar en cada corrida
            _cache_set(ruta, None)
            with _cache_counter_lock:
                _cache_new_global[0] += 1
            return None

    except Exception:
        # XML corrupto o error de parse — cachear None para no re-intentar en cada ejecución
        try:
            _cache_set(ruta, None)
        except Exception:
            pass
        return None

# ─────────────────────────────────────────────────────────────────────────────
# EXPORTAR
# ─────────────────────────────────────────────────────────────────────────────

def generar_dashboard(df_emit: 'pd.DataFrame | None',
                      df_rec:  'pd.DataFrame | None') -> dict:
    """
    Genera un resumen ejecutivo del ejercicio a partir de los DataFrames
    de Emitidos y Recibidos.  Devuelve un dict con métricas clave listas
    para mostrar en consola o en la GUI.

    Métricas incluidas:
      TOTAL_EMITIDOS / TOTAL_RECIBIDOS   — suma de MONTO_TOTAL_PAGADO
      N_FACTURAS_E / N_FACTURAS_R        — conteo de UUIDs únicos
      POR_MES_E / POR_MES_R              — {AÑO/MM: importe} para gráficas
      DUPLICADOS_E / DUPLICADOS_R        — UUIDs con DUPLICADO_SAT != ''
      CON_ALERTAS_E / CON_ALERTAS_R      — filas con ALERTAS_SAT != ''
      NO_DEDUCIBLES                      — facturas recibidas no deducibles
      PPD_SIN_REP                        — facturas PPD sin complemento de pago
      ALTO_RIESGO_MAT                    — facturas con materialidad ALTO RIESGO
    """
    res = {}

    def _procesar(df, sufijo):
        if df is None or df.empty:
            res[f'TOTAL_{sufijo}']     = 0.0
            res[f'N_FACTURAS_{sufijo}'] = 0
            res[f'POR_MES_{sufijo}']   = {}
            res[f'DUPLICADOS_{sufijo}'] = 0
            res[f'CON_ALERTAS_{sufijo}'] = 0
            return

        _monto = pd.to_numeric(df.get('MONTO_TOTAL_PAGADO', 0), errors='coerce').fillna(0)
        res[f'TOTAL_{sufijo}'] = round(float(_monto.sum()), 2)

        if 'MADRE_UUID' in df.columns:
            res[f'N_FACTURAS_{sufijo}'] = int(df['MADRE_UUID'].nunique())
        else:
            res[f'N_FACTURAS_{sufijo}'] = len(df)

        if 'AÑO_MES_COBRO' in df.columns:
            res[f'POR_MES_{sufijo}'] = (
                df.groupby('AÑO_MES_COBRO')['MONTO_TOTAL_PAGADO']
                .apply(lambda s: round(float(pd.to_numeric(s, errors='coerce').fillna(0).sum()), 2))
                .to_dict()
            )
        else:
            res[f'POR_MES_{sufijo}'] = {}

        if 'DUPLICADO_SAT' in df.columns:
            res[f'DUPLICADOS_{sufijo}'] = int((df['DUPLICADO_SAT'].fillna('') != '').sum())
        else:
            res[f'DUPLICADOS_{sufijo}'] = 0

        if 'ALERTAS_SAT' in df.columns:
            res[f'CON_ALERTAS_{sufijo}'] = int((df['ALERTAS_SAT'].fillna('') != '').sum())
        else:
            res[f'CON_ALERTAS_{sufijo}'] = 0

    _procesar(df_emit, 'E')
    _procesar(df_rec,  'R')

    # Métricas cruzadas (sobre Recibidos)
    if df_rec is not None and not df_rec.empty:
        if 'ESTADO_DEDUCIBILIDAD' in df_rec.columns:
            res['NO_DEDUCIBLES'] = int(
                (df_rec['ESTADO_DEDUCIBILIDAD'].fillna('') == 'NO DEDUCIBLE').sum()
            )
        if 'REP_UUID' in df_rec.columns and 'METODO_COBRO' in df_rec.columns:
            res['PPD_SIN_REP'] = int(
                ((df_rec['METODO_COBRO'].fillna('').str.upper() == 'PPD') &
                 (df_rec['REP_UUID'].fillna('').str.upper() == 'SIN PAGO')).sum()
            )
        if 'MATERIALIDAD_SAT' in df_rec.columns:
            res['ALTO_RIESGO_MAT'] = int(
                df_rec['MATERIALIDAD_SAT'].fillna('').str.contains('ALTO RIESGO', na=False).sum()
            )
    else:
        res.setdefault('NO_DEDUCIBLES', 0)
        res.setdefault('PPD_SIN_REP', 0)
        res.setdefault('ALTO_RIESGO_MAT', 0)

    return res


def imprimir_dashboard(dash: dict, rfc: str = '', anio: str = ''):
    """Imprime el dashboard en consola con formato legible."""
    sep = '─' * 60
    print(f"\n{sep}")
    titulo = f"  DASHBOARD AUDITORÍA"
    if rfc:
        titulo += f"  —  {rfc}"
    if anio:
        titulo += f"  /  {anio}"
    print(titulo)
    print(sep)
    print(f"  EMITIDOS   : ${dash.get('TOTAL_E', 0):>15,.2f}  "
          f"({dash.get('N_FACTURAS_E', 0):,} facturas)")
    print(f"  RECIBIDOS  : ${dash.get('TOTAL_R', 0):>15,.2f}  "
          f"({dash.get('N_FACTURAS_R', 0):,} facturas)")
    if dash.get('NO_DEDUCIBLES'):
        print(f"  ⚠  No deducibles     : {dash['NO_DEDUCIBLES']:,}")
    if dash.get('PPD_SIN_REP'):
        print(f"  ⚠  PPD sin REP       : {dash['PPD_SIN_REP']:,}")
    if dash.get('ALTO_RIESGO_MAT'):
        print(f"  ⚠  Alto riesgo mat.  : {dash['ALTO_RIESGO_MAT']:,}")
    if dash.get('DUPLICADOS_E') or dash.get('DUPLICADOS_R'):
        print(f"  ⚠  Duplicados E/R    : {dash.get('DUPLICADOS_E',0)} / {dash.get('DUPLICADOS_R',0)}")
    if dash.get('CON_ALERTAS_E') or dash.get('CON_ALERTAS_R'):
        print(f"  ℹ  Alertas SAT E/R   : {dash.get('CON_ALERTAS_E',0)} / {dash.get('CON_ALERTAS_R',0)}")
    print(sep)


def exportar_excel_por_mes(df: pd.DataFrame, archivo: str):
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter

    for col in COLS_NUM:
        if col not in df.columns:
            df[col] = 0.0
    df[COLS_NUM] = df[COLS_NUM].fillna(0.0)

    header_fill = PatternFill('solid', start_color='1F4E79')
    header_font = Font(bold=True, color='FFFFFF', name='Arial', size=9)
    cell_font = Font(name='Arial', size=9)
    nc_font = Font(name='Arial', size=9, color='C0392B')
    center_align = Alignment(horizontal='center', vertical='center')

    cols_excel = [c for c in df.columns if c not in ('_MES_KEY', '_ES_NC')]

    def _formatear_hoja(ws, df_hoja, cols_hoja, df_hoja_raw=None):
        for col_idx in range(1, len(cols_hoja) + 1):
            cell = ws.cell(row=1, column=col_idx)
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = center_align

        nc_flags = []
        if df_hoja_raw is not None and '_ES_NC' in df_hoja_raw.columns:
            nc_flags = list(df_hoja_raw['_ES_NC'])

        for row_idx, row in enumerate(
            ws.iter_rows(min_row=2, max_row=ws.max_row, max_col=len(cols_hoja)), start=0
        ):
            es_nc = nc_flags[row_idx] if row_idx < len(nc_flags) else False
            for cell in row:
                cell.font = nc_font if es_nc else cell_font

        anchos_hoja = _calc_anchos(df_hoja, cols_hoja)
        for col_idx, ancho in enumerate(anchos_hoja, 1):
            ws.column_dimensions[get_column_letter(col_idx)].width = ancho
        ws.row_dimensions[1].height = 22
        ws.freeze_panes = 'A2'

    def _insertar_totales_preview(ws, df_hoja, cols_hoja, fill_tot):
        """Inserta fila de totales en fila 2, debajo del encabezado (fila 1)."""
        ws.insert_rows(2)
        _font_t  = Font(bold=True, color='FFFFFF', name='Arial', size=9)
        _al_r    = Alignment(horizontal='right',  vertical='center')
        _al_c    = Alignment(horizontal='center', vertical='center')
        _al_l    = Alignment(horizontal='left',   vertical='center')
        n_filas  = len(df_hoja)
        for ci, col in enumerate(cols_hoja, 1):
            cell = ws.cell(row=2, column=ci)
            cell.fill = fill_tot
            cell.font = _font_t
            if ci == 1:
                cell.value     = f"▶ TOTAL — {n_filas:,} registros"
                cell.alignment = _al_l
            elif col in COLS_NUM:
                val = pd.to_numeric(df_hoja[col], errors='coerce').fillna(0).sum()
                if val != 0:
                    cell.value         = val
                    cell.number_format = '#,##0.00'
                    cell.alignment     = _al_r
                else:
                    cell.alignment = _al_c
            else:
                cell.alignment = _al_c
        ws.row_dimensions[2].height = 20
        ws.freeze_panes = 'A3'

    resumen = []
    df_completo = df.drop(columns=['_MES_KEY', '_ES_NC'], errors='ignore')
    df_completo_raw = df.copy()
    df_completo = df_completo[[c for c in cols_excel if c in df_completo.columns]]

    with pd.ExcelWriter(archivo, engine='openpyxl') as writer:
        df_completo.to_excel(writer, index=False, sheet_name='Año Completo')
        ws_total = writer.sheets['Año Completo']
        total_fill = PatternFill('solid', start_color='1A5276')
        cols_hoja_total = list(df_completo.columns)
        for col_idx in range(1, len(cols_hoja_total) + 1):
            cell = ws_total.cell(row=1, column=col_idx)
            cell.fill = total_fill
            cell.font = header_font
            cell.alignment = center_align

        nc_flags_total = list(df_completo_raw['_ES_NC']) if '_ES_NC' in df_completo_raw.columns else []
        for row_idx, row in enumerate(
            ws_total.iter_rows(min_row=2, max_row=ws_total.max_row, max_col=len(cols_hoja_total)), start=0
        ):
            es_nc = nc_flags_total[row_idx] if row_idx < len(nc_flags_total) else False
            for cell in row:
                cell.font = Font(name='Arial', size=9, color='C0392B') if es_nc else Font(name='Arial', size=9)

        anchos_total = _calc_anchos(df_completo, cols_hoja_total)
        for col_idx, ancho in enumerate(anchos_total, 1):
            ws_total.column_dimensions[get_column_letter(col_idx)].width = ancho
        ws_total.row_dimensions[1].height = 22
        # Insertar fila de totales preview sobre el encabezado
        _insertar_totales_preview(ws_total, df_completo, cols_hoja_total, total_fill)

        for mes_num, mes_nombre in MESES.items():
            df_mes_raw = df[df['_MES_KEY'] == mes_num]
            if df_mes_raw.empty:
                continue
            df_mes = df_mes_raw.drop(columns=['_MES_KEY', '_ES_NC'], errors='ignore')
            df_mes = df_mes[[c for c in cols_excel if c in df_mes.columns]]
            df_mes.to_excel(writer, index=False, sheet_name=mes_nombre)
            ws_mes = writer.sheets[mes_nombre]
            _formatear_hoja(ws_mes, df_mes, list(df_mes.columns), df_mes_raw)
            _insertar_totales_preview(ws_mes, df_mes, list(df_mes.columns),
                                      PatternFill('solid', start_color='1F4E79'))
            nc_count = int(df_mes_raw['_ES_NC'].sum()) if '_ES_NC' in df_mes_raw.columns else 0
            resumen.append(f"{mes_nombre}: {len(df_mes):,}" + (f" ({nc_count} NC)" if nc_count else ""))

    print(f"  ✅ {os.path.basename(archivo)}")
    print(f"     Total: {len(df_completo):,} filas  |  {' | '.join(resumen)}")


# ─────────────────────────────────────────────────────────────────────────────
# EXPORTACIÓN A PARQUET
# ─────────────────────────────────────────────────────────────────────────────

def exportar_parquet(df: pd.DataFrame, archivo: str) -> None:
    """Exporta un DataFrame a formato Parquet (columnar, comprimido con snappy).

    El archivo resultante puede cargarse directamente con:
        pd.read_parquet('archivo.parquet')
        duckdb.read_parquet('archivo.parquet')

    Se eliminan las columnas internas (_MES_KEY, _ES_NC) antes de escribir.
    Las columnas numéricas se castean a float64 para máxima compatibilidad.
    """
    _dir = os.path.dirname(archivo)
    if _dir and not os.path.isdir(_dir):
        os.makedirs(_dir, exist_ok=True)

    df_out = df.drop(columns=[c for c in ('_MES_KEY', '_ES_NC') if c in df.columns],
                     errors='ignore').copy()

    # Normalizar columnas numéricas
    for col in COLS_NUM:
        if col in df_out.columns:
            df_out[col] = pd.to_numeric(df_out[col], errors='coerce').astype('float64')

    # Convertir columnas object a str para evitar tipos mixtos en Parquet
    for col in df_out.select_dtypes(include='object').columns:
        df_out[col] = df_out[col].where(df_out[col].notna(), other=None).astype(str).replace('None', None)

    try:
        df_out.to_parquet(archivo, index=False, compression='snappy', engine='pyarrow')
    except ImportError:
        # Fallback a fastparquet si pyarrow no está instalado
        df_out.to_parquet(archivo, index=False, compression='snappy', engine='fastparquet')

    tam_kb = os.path.getsize(archivo) / 1024
    print(f"  ✅ {os.path.basename(archivo)}  ({len(df_out):,} filas · {tam_kb:,.0f} KB)")


def exportar_parquet_combinado(resultados_por_subtipo: dict, carpeta_dest: str,
                                prefijo: str = '') -> None:
    """Guarda un archivo .parquet por cada sub_tipo (Emitidos, Recibidos, …).

    Args:
        resultados_por_subtipo: {'Emitidos': df_emit, 'Recibidos': df_rec, …}
        carpeta_dest: directorio donde se guardarán los archivos.
        prefijo: texto que se antepone al nombre del archivo (ej. RFC o año).
    """
    if not resultados_por_subtipo:
        return
    os.makedirs(carpeta_dest, exist_ok=True)

    for sub_tipo, df in resultados_por_subtipo.items():
        if df is None or (hasattr(df, 'empty') and df.empty):
            continue
        nombre = f"{prefijo}_{sub_tipo}.parquet" if prefijo else f"{sub_tipo}.parquet"
        archivo = os.path.join(carpeta_dest, nombre)
        exportar_parquet(df, archivo)

    print(f"  📦 Parquet guardados en: {carpeta_dest}")


# ─────────────────────────────────────────────────────────────────────────────
def exportar_excel_combinado(resultados_por_subtipo: dict, archivo: str):
    """Genera UN solo Excel con hojas 'Emitidos' y 'Recibidos' (+ meses por sub_tipo).
    Si el directorio del archivo es vacío o no existe, solo captura datos sin escribir
    (usado en modo GUI donde el intercept monkey-patch captura los DataFrames).
    """
    # Modo caché/GUI: no hay directorio destino válido — retornar sin escribir.
    # Modo caché/GUI: no hay directorio destino válido — retornar sin escribir.
    _dir = os.path.dirname(archivo)
    if not _dir or not os.path.isdir(_dir):
        return

    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter

    # ── Colores de encabezado por grupo de columnas ──────────────────────────
    # REP (recibo electrónico de pago)  → morado
    # Factura Madre                      → naranja/ámbar
    # Genéricas / flujo                  → color base del sub_tipo
    FILL_HEADER_REP    = PatternFill('solid', start_color='000000')   # negro
    FILL_HEADER_MADRE  = PatternFill('solid', start_color='B8540A')   # naranja oscuro
    FILLS_BASE = {
        'Emitidos':  PatternFill('solid', start_color='1F4E79'),  # azul oscuro
        'Recibidos': PatternFill('solid', start_color='145A32'),  # verde oscuro
    }

    # Prefijos que identifican el grupo de cada columna
    PREFIJOS_REP   = ('REP_', 'AÑO_MES', 'FORMA_PAGO',
                      'IEPS_COBRADO', 'BASE_IEPS_COBRADO', 'B16_P', 'I16_P', 'B08_P', 'I08_P',
                      'B00_P', 'I00_P', 'B_NO_OBJ_P', 'IVA_RET_P', 'ISR_RET_P', 'MONTO_TOTAL_PAGADO',
                      'BASE_ISR', 'NC_UUID', 'ESTADO_FLUJO', 'B_EXENTO_P',
                      'MATERIALIDAD_SAT', 'ALERTA_REP')
    PREFIJOS_MADRE = ('MADRE_', 'CODIGO_SAT', 'DESCRIPCION', 'OBJETO_IMP_MADRE',
                      'ESTADO_SAT_MADRE', 'TIPO_FLUJO',
                      'BASE_16_M', 'IVA_16_M', 'BASE_08_M', 'IVA_08_M',
                      'BASE_00_M', 'IVA_00_M', 'BASE_IEPS_M', 'IEPS_PRODUCTO_M',
                      'BASE_NO_OBJETO_M', 'BASE_EXENTA_M', 'IVA_RET_MADRE', 'ISR_RET_MADRE',
                      'TOTAL_FACTURA_MADRE', 'BASE_ISR_M',
                      'ALERTAS_CONCEPTOS_M')

    # Color especial para encabezado ALERTAS_CONCEPTOS_M (morado oscuro)
    FILL_HEADER_ALERTAS = PatternFill('solid', start_color='6C3483')

    def _fill_header(col_name, fill_base):
        if col_name == 'ALERTAS_CONCEPTOS_M':
            return FILL_HEADER_ALERTAS
        if any(col_name.startswith(p) for p in PREFIJOS_REP):
            return FILL_HEADER_REP
        if any(col_name.startswith(p) for p in PREFIJOS_MADRE):
            return FILL_HEADER_MADRE
        return fill_base

    # ── Colores de fila según ESTADO_DEDUCIBILIDAD ────────────────────────────
    FILL_DEDUCIBLE    = PatternFill('solid', start_color='D5F5E3')  # verde claro
    FILL_NO_DEDUCIBLE = PatternFill('solid', start_color='FFD700')  # amarillo intenso
    FILL_REVISION     = PatternFill('solid', start_color='FEF9E7')  # amarillo claro
    FILL_POR_DEFINIR  = PatternFill('solid', start_color='EBF5FB')  # azul muy claro
    FILL_DED_PERSONAL = PatternFill('solid', start_color='E8DAEF')  # lila claro → deducción personal Art. 151

    # Colores para MATERIALIDAD_SAT (usados en col individual, no en fila entera)
    FILL_MAT_ALTO    = PatternFill('solid', start_color='F1948A')  # rojo claro
    FILL_MAT_MEDIO   = PatternFill('solid', start_color='FAD7A0')  # naranja claro
    FILL_MAT_BAJO    = PatternFill('solid', start_color='F9E79F')  # amarillo claro
    FILL_MAT_OK      = PatternFill('solid', start_color='D5F5E3')  # verde claro
    FILL_MAT_NEUTRO  = PatternFill('solid', start_color='F2F3F4')  # gris muy claro

    def _fill_materialidad(valor_str):
        v = str(valor_str or '').upper()
        if 'ALTO RIESGO' in v:
            return FILL_MAT_ALTO
        if 'RIESGO MEDIO' in v:
            return FILL_MAT_MEDIO
        if 'RIESGO BAJO' in v:
            return FILL_MAT_BAJO
        if 'SIN OBSERVACIONES' in v:
            return FILL_MAT_OK
        return FILL_MAT_NEUTRO

    # Colores para ESTADO_PAGO_MADRE
    FILL_EP_REP      = PatternFill('solid', start_color='AED6F1')  # azul claro  → MADRE+REP
    FILL_EP_PUE      = PatternFill('solid', start_color='D5F5E3')  # verde claro → SOLO MADRE (PUE)
    FILL_EP_PEND     = PatternFill('solid', start_color='FAD7A0')  # naranja      → PENDIENTE
    FILL_EP_NC       = PatternFill('solid', start_color='D7BDE2')  # lila         → NOTA CRÉDITO
    FILL_EP_HUER     = PatternFill('solid', start_color='F1948A')  # rojo         → HUÉRFANO
    FILL_EP_NEUTRO   = PatternFill('solid', start_color='F2F3F4')  # gris         → resto

    # Colores para OBJETO_IMP_MADRE
    FILL_OBJ_NO_OBJETO = PatternFill('solid', start_color='F9E79F')  # amarillo → no objeto impuesto
    FILL_OBJ_SI_OBJETO = PatternFill('solid', start_color='D5F5E3')  # verde claro → sí objeto
    FILL_OBJ_NEUTRO    = PatternFill('solid', start_color='F2F3F4')  # gris → otros

    def _fill_objeto_imp(valor_str):
        v = str(valor_str or '').strip()
        if v.startswith('01'):   # 01-No objeto
            return FILL_OBJ_NO_OBJETO
        if v.startswith('02') or v.startswith('03'):
            return FILL_OBJ_SI_OBJETO
        return FILL_OBJ_NEUTRO

    def _fill_estado_pago(valor_str):
        v = str(valor_str or '').upper()
        if 'MADRE + REP' in v:
            return FILL_EP_REP
        if 'SOLO MADRE' in v:
            return FILL_EP_PUE
        if 'MADRE PENDIENTE' in v:
            return FILL_EP_PEND
        if 'NOTA DE CRÉDITO' in v or 'NOTA DE CREDITO' in v:
            return FILL_EP_NC
        if 'HUÉRFANO' in v or 'HUERFANO' in v:
            return FILL_EP_HUER
        return FILL_EP_NEUTRO

    # ── Colores de fuente por grupo de régimen fiscal (DESC_REGIMEN_E) ────────
    # Cada grupo recibe un color de letra distinto para identificar visualmente
    # el tipo de contribuyente del emisor.
    #
    #  Empresarial PM      601,603,609,620,623,624       → Azul marino
    #  Empresarial PF      612,625,626,622               → Verde bosque
    #  Sueldos/Asalariados 605                           → Morado
    #  Arrendamiento/Otros 606,607,608,610,611,614,615   → Naranja
    #  Preferentes/Esp.    616,621,628,629,630           → Rojo
    #  Sin clasificar / vacío                            → gris oscuro
    _COLOR_REG = {
        '601': '1A3A6B', '603': '1A3A6B', '609': '1A3A6B',
        '620': '1A3A6B', '623': '1A3A6B', '624': '1A3A6B',   # Empresarial PM → azul marino
        '612': '145A32', '625': '145A32', '626': '145A32',
        '622': '145A32',                                        # Empresarial PF → verde bosque
        '605': '6C3483',                                        # Sueldos        → morado
        '606': 'B7440D', '607': 'B7440D', '608': 'B7440D',
        '610': 'B7440D', '611': 'B7440D', '614': 'B7440D',
        '615': 'B7440D',                                        # Arrendamiento/otros → naranja oscuro
        '616': 'C0392B', '621': 'C0392B', '628': 'C0392B',
        '629': 'C0392B', '630': 'C0392B',                      # Preferentes/esp → rojo
    }

    def _font_regimen(valor_str, base_font):
        """Devuelve un Font con color según el régimen del emisor, o el base_font si no aplica."""
        cod = str(valor_str or '').strip()[:3]
        color = _COLOR_REG.get(cod)
        if color:
            return Font(name=base_font.name, size=base_font.size,
                        bold=True, color=color)
        return base_font

    def _fill_fila(estado):
        e = str(estado or '').upper()
        if 'DEDUCCIÓN PERSONAL' in e or 'DEDUCCION PERSONAL' in e:
            return FILL_DED_PERSONAL
        if estado == 'DEDUCIBLE':
            return FILL_DEDUCIBLE
        if estado == 'NO DEDUCIBLE':
            return FILL_NO_DEDUCIBLE
        if estado == 'REVISIÓN':
            return FILL_REVISION
        if estado == 'POR DEFINIR':
            return FILL_POR_DEFINIR
        return None  # sin relleno especial

    header_font  = Font(bold=True, color='FFFFFF', name='Arial', size=9)
    cell_font    = Font(name='Arial', size=9)
    nc_font      = Font(name='Arial', size=9, color='C0392B')
    center_align = Alignment(horizontal='center', vertical='center')

    _borde_blanco = Border(
        left=Side(style='thin', color='FFFFFF'),
        right=Side(style='thin', color='FFFFFF')
    )

    def _formatear_hoja(ws, df_hoja, cols_hoja, fill_base, df_raw=None):
        # ── Encabezados con color por grupo ──────────────────────────────────
        for col_idx, col_name in enumerate(cols_hoja, 1):
            cell = ws.cell(row=1, column=col_idx)
            cell.fill   = _fill_header(col_name, fill_base)
            cell.font   = header_font
            cell.alignment = center_align
            cell.border = _borde_blanco

        # ── Cuerpo: formato optimizado ────────────────────────────────────────
        # Estrategia: en lugar de recorrer cada celda de cada fila (O(filas × cols)),
        # se recorre columna por columna solo para las ~6 cols que tienen color
        # individual, y fila por fila solo para fuente NC y color de deducibilidad.
        # Esto reduce ~10x las operaciones openpyxl para reportes grandes.
        def _col_list(src_df, col):
            if src_df is None or col not in src_df.columns:
                return []
            s = src_df[col]
            if isinstance(s, pd.DataFrame):
                s = s.iloc[:, 0]
            return list(s)

        nc_flags      = _col_list(df_raw,  '_ES_NC')
        estados       = _col_list(df_hoja, 'ESTADO_DEDUCIBILIDAD')
        alertas_rep_f = _col_list(df_hoja, 'ALERTA_REP')
        n_filas       = ws.max_row - 1  # filas de datos (sin encabezado)

        # Índices (1-based) de columnas con color individual
        def _idx(col): return cols_hoja.index(col) + 1 if col in cols_hoja else None
        idx_mat  = _idx('MATERIALIDAD_SAT')
        idx_conc = _idx('CONCENTRACION_RFC')
        idx_ep   = _idx('ESTADO_PAGO_MADRE')
        idx_reg  = _idx('DESC_REGIMEN_E')
        idx_alc  = _idx('ALERTAS_CONCEPTOS_M')
        idx_obj  = _idx('OBJETO_IMP_MADRE')

        FILL_ALC_ALERTA  = PatternFill('solid', start_color='FAD7A0')
        FILL_ALC_OK      = PatternFill('solid', start_color='D5F5E3')
        FILL_FILA_ALERTA = PatternFill('solid', start_color='FADBD8')  # rosa — fila con ALERTA_REP

        # ── PASO 1: Aplicar fuente base y color de fila (recorre filas, 1 iter) ──
        # Prioridad: NC > ALERTA_REP (fila rosa) > estado deducibilidad
        cols_idx_all = list(range(1, len(cols_hoja) + 1))
        for row_idx in range(n_filas):
            excel_row  = row_idx + 2
            es_nc      = nc_flags[row_idx]      if row_idx < len(nc_flags)      else False
            estado     = estados[row_idx]        if row_idx < len(estados)       else ''
            alerta_rep = alertas_rep_f[row_idx]  if row_idx < len(alertas_rep_f) else ''
            fuente     = nc_font if es_nc else cell_font

            if es_nc:
                for col_idx in cols_idx_all:
                    c = ws.cell(row=excel_row, column=col_idx)
                    c.font = fuente; c.border = _borde_blanco
            elif str(alerta_rep).strip():
                for col_idx in cols_idx_all:
                    c = ws.cell(row=excel_row, column=col_idx)
                    c.font = fuente; c.fill = FILL_FILA_ALERTA; c.border = _borde_blanco
            else:
                fondo = _fill_fila(estado)
                if fondo:
                    for col_idx in cols_idx_all:
                        c = ws.cell(row=excel_row, column=col_idx)
                        c.font = fuente; c.fill = fondo; c.border = _borde_blanco
                else:
                    for col_idx in cols_idx_all:
                        ws.cell(row=excel_row, column=col_idx).border = _borde_blanco

        # ── PASO 2: Color individual por columna (recorre 1 col a la vez) ──────
        # Es más rápido recorrer una columna entera que mezclar lógica en el loop de filas.
        if idx_mat:
            mats = _col_list(df_hoja, 'MATERIALIDAD_SAT')
            for i, val in enumerate(mats):
                ws.cell(row=i+2, column=idx_mat).fill = _fill_materialidad(val)

        if idx_conc:
            concs = _col_list(df_hoja, 'CONCENTRACION_RFC')
            for i, val in enumerate(concs):
                ws.cell(row=i+2, column=idx_conc).fill = _fill_materialidad(val)

        if idx_ep:
            eps = _col_list(df_hoja, 'ESTADO_PAGO_MADRE')
            for i, val in enumerate(eps):
                ws.cell(row=i+2, column=idx_ep).fill = _fill_estado_pago(val)

        if idx_obj:
            objs = _col_list(df_hoja, 'OBJETO_IMP_MADRE')
            for i, val in enumerate(objs):
                ws.cell(row=i+2, column=idx_obj).fill = _fill_objeto_imp(val)

        if idx_alc:
            alcs = _col_list(df_hoja, 'ALERTAS_CONCEPTOS_M')
            for i, val in enumerate(alcs):
                ws.cell(row=i+2, column=idx_alc).fill = (
                    FILL_ALC_ALERTA if str(val).strip() else FILL_ALC_OK
                )

        idx_alerta_rep = _idx('ALERTA_REP')
        if idx_alerta_rep:
            FILL_ALERTA_REP = PatternFill('solid', start_color='F1948A')  # rojo claro
            FILL_ALERTA_REP_OK = PatternFill('solid', start_color='F2F3F4')  # gris neutro
            alertas_rep = _col_list(df_hoja, 'ALERTA_REP')
            for i, val in enumerate(alertas_rep):
                ws.cell(row=i+2, column=idx_alerta_rep).fill = (
                    FILL_ALERTA_REP if str(val).strip() else FILL_ALERTA_REP_OK
                )

        idx_alerta_mult = _idx('ALERTA_PAGOS_MULTIPLES')
        if idx_alerta_mult:
            FILL_ALERTA_MULT    = PatternFill('solid', start_color='F0A500')  # naranja
            FILL_ALERTA_MULT_OK = PatternFill('solid', start_color='F2F3F4')  # gris neutro
            alertas_mult = _col_list(df_hoja, 'ALERTA_PAGOS_MULTIPLES')
            for i, val in enumerate(alertas_mult):
                ws.cell(row=i+2, column=idx_alerta_mult).fill = (
                    FILL_ALERTA_MULT if str(val).strip() else FILL_ALERTA_MULT_OK
                )

        if idx_reg:
            regs = _col_list(df_hoja, 'DESC_REGIMEN_E')
            nc_f = nc_flags  # referencia local
            for i, val in enumerate(regs):
                es_nc_r = nc_f[i] if i < len(nc_f) else False
                ws.cell(row=i+2, column=idx_reg).font = _font_regimen(
                    val, cell_font if not es_nc_r else nc_font
                )

        # ── Anchos de columna y freeze ────────────────────────────────────────
        anchos_comb = _calc_anchos(df_hoja, cols_hoja)
        for col_idx, ancho in enumerate(anchos_comb, 1):
            ws.column_dimensions[get_column_letter(col_idx)].width = ancho
        ws.row_dimensions[1].height = 22
        ws.freeze_panes = 'A2'

    # ── Columnas numéricas que se suman al agrupar por XML ───────────────────
    COLS_SUMA_XML = [
        'BASE_16_M', 'IVA_16_M', 'BASE_08_M', 'IVA_08_M',
        'BASE_00_M', 'IVA_00_M', 'BASE_IEPS_M', 'IEPS_PRODUCTO_M', 'BASE_NO_OBJETO_M', 'BASE_EXENTA_M',
        'IVA_RET_MADRE', 'ISR_RET_MADRE', 'TOTAL_FACTURA_MADRE', 'BASE_ISR_M',
        'B16_P', 'I16_P', 'B08_P', 'I08_P', 'B00_P', 'I00_P',
        'B_NO_OBJ_P', 'B_EXENTO_P', 'BIEPS_P', 'IEPS_P', 'IVA_RET_P', 'ISR_RET_P', 'MONTO_TOTAL_PAGADO',
        'BASE_ISR', 'IEPS_COBRADO', 'BASE_IEPS_COBRADO',
    ]

    def _agrupar_por_xml(df_raw: pd.DataFrame) -> pd.DataFrame:
        """
        Colapsa el DataFrame (que tiene una fila por concepto/pago) en una fila por UUID.
        - Columnas de identidad (RFC, nombre, régimen, fechas, etc.) → primer valor del grupo
        - Columnas numéricas → suma del grupo
        - ESTADO_DEDUCIBILIDAD → el peor estado del grupo (NO DEDUCIBLE > REVISIÓN > POR DEFINIR > DEDUCIBLE)
        - MATERIALIDAD_SAT → el de mayor riesgo del grupo
        - CONCENTRACION_RFC → el de mayor concentración del grupo
        - ESTADO_PAGO_MADRE → el más relevante del grupo (MADRE+REP > SOLO MADRE > MADRE PENDIENTE)
        - DESCRIPCION → concatenación única de descripciones del grupo (máx 200 chars)
        """
        df = df_raw.drop(columns=['_MES_KEY', '_ES_NC'], errors='ignore').copy()

        # Asegurar columnas numéricas existen
        for c in COLS_SUMA_XML:
            if c not in df.columns:
                df[c] = 0.0

        # Columnas de identidad: todo lo que NO es numérico de suma
        cols_num_presentes = [c for c in COLS_SUMA_XML if c in df.columns]
        cols_identidad = [c for c in df.columns if c not in cols_num_presentes
                          and c not in ('ESTADO_DEDUCIBILIDAD', 'MATERIALIDAD_SAT',
                                        'CONCENTRACION_RFC', 'ESTADO_PAGO_MADRE',
                                        'MOTIVO_ESTADO', 'DESCRIPCION', 'CODIGO_SAT')]

        # Orden de peor estado
        ORDEN_ESTADO = {'NO DEDUCIBLE': 0, 'REVISIÓN': 1, 'POR DEFINIR': 2,
                        'DEDUCCIÓN PERSONAL': 3, 'DEDUCIBLE': 4, 'N/A': 5}

        def peor_estado(series):
            return min(series.dropna().unique(),
                       key=lambda x: ORDEN_ESTADO.get(str(x), 99),
                       default='')

        def peor_materialidad(series):
            orden_mat = {'ALTO RIESGO': 0, 'RIESGO MEDIO': 1, 'RIESGO BAJO': 2,
                         'SIN OBSERVACIONES': 3}
            def _nivel(v):
                s = str(v or '').upper()
                for k, n in orden_mat.items():
                    if k in s:
                        return n
                return 99
            vals = list(series.dropna())
            if not vals:
                return ''
            return min(vals, key=_nivel)

        def concat_descrip(series):
            unicas = list(series.dropna().unique())
            resultado = ' | '.join(str(x) for x in unicas if x)
            return resultado[:250] if len(resultado) > 250 else resultado

        def concat_claves(series):
            unicas = list(series.dropna().unique())
            return ' | '.join(str(x) for x in unicas if x)

        agg_dict = {}
        for c in cols_identidad:
            agg_dict[c] = 'first'
        for c in cols_num_presentes:
            agg_dict[c] = 'sum'
        agg_dict['ESTADO_DEDUCIBILIDAD'] = peor_estado
        agg_dict['MATERIALIDAD_SAT']     = peor_materialidad
        if 'CONCENTRACION_RFC' in df.columns:
            agg_dict['CONCENTRACION_RFC'] = peor_materialidad
        if 'ESTADO_PAGO_MADRE' in df.columns:
            def peor_estado_pago(series):
                orden_ep = {'MADRE + REP': 0, 'SOLO MADRE': 1, 'MADRE PENDIENTE': 2,
                            'NOTA DE CRÉDITO': 3, 'HUÉRFANO': 4, 'INDETERMINADO': 99}
                vals = list(series.dropna())
                if not vals:
                    return ''
                return min(vals, key=lambda x: next(
                    (v for k, v in orden_ep.items() if k in str(x).upper()), 99))
            agg_dict['ESTADO_PAGO_MADRE'] = peor_estado_pago
        agg_dict['MOTIVO_ESTADO'] = 'first'
        agg_dict['DESCRIPCION']   = concat_descrip
        agg_dict['CODIGO_SAT']    = concat_claves

        # REP_FECHA_PAGO y REP_UUID: cuando una madre tiene >1 REP, mostrar todos los UUIDs
        # separados por " | " para que el usuario vea todos los REPs en la hoja XML.
        def concat_unicas(series):
            vals = [str(v) for v in series.dropna().unique() if str(v) not in ('', 'nan', 'SIN PAGO', 'N/A')]
            return ' | '.join(sorted(vals)) if vals else ''

        # FIX MULTI-REP: REP_UUID debe concatenar todos los UUIDs del grupo,
        # no solo el primero. Sin esto, cuando una madre tiene 2 REPs distintos
        # (ej: CFE con REP de cargo fijo y REP de energia), la hoja XML solo
        # mostraba el primer REP UUID. Se asigna concat_unicas antes de que
        # cols_identidad caiga en 'first' como fallback.
        if 'REP_UUID' in df.columns:
            agg_dict['REP_UUID'] = concat_unicas

        # Agrupar por UUID madre + fecha de pago:
        # - Factura con 1 pago  → 1 fila en la hoja XML
        # - Factura con 2 pagos en fechas distintas → 2 filas (una por mes cobrado)
        # Esto permite filtrar por mes en la hoja XML sin concatenar fechas.
        grupo_key  = 'MADRE_UUID'
        grupo_key2 = 'REP_FECHA_PAGO'
        if grupo_key not in df.columns:
            return df

        if grupo_key2 in df.columns:
            group_by_cols = [grupo_key, grupo_key2]
            # REP_FECHA_PAGO es parte de la clave — no necesita función de agregación
            agg_dict.pop(grupo_key2, None)
        else:
            group_by_cols = [grupo_key]

        df_xml = df.groupby(group_by_cols, sort=False, as_index=False).agg(agg_dict)

        # Reordenar columnas igual que el original (MADRE_UUID al frente)
        cols_orden = [grupo_key] + [c for c in df.columns if c != grupo_key and c in df_xml.columns]
        df_xml = df_xml[[c for c in cols_orden if c in df_xml.columns]]

        return df_xml

    # ── Columnas que NO se muestran en el Excel (existen internamente para cálculos) ──
    COLS_OCULTAR = [
        'IVA_00_M',          # IVA 0% factura madre
        'BASE_IEPS_M',       # Base IEPS factura madre
        'IEPS_PRODUCTO_M',   # IEPS producto factura madre
        'IEPS_COBRADO',      # IEPS cobrado en REP
        'BASE_IEPS_COBRADO', # Base IEPS cobrado en REP
        'I00_P',             # IVA 0% del REP
        'BIEPS_P',           # Base IEPS del REP
        'IEPS_P',            # IEPS del REP
    ]

    cols_excel_cache = {}  # sub_tipo → lista de columnas visibles

    with pd.ExcelWriter(archivo, engine='openpyxl') as writer:
        for sub_tipo in ("Emitidos", "Recibidos"):
            df = resultados_por_subtipo.get(sub_tipo)
            if df is None or df.empty:
                continue

            fill_base = FILLS_BASE[sub_tipo]
            df_raw    = df.reset_index(drop=True)  # conserva _ES_NC y _MES_KEY

            # Columnas visibles (sin internas ni ocultas)
            cols_excel = [c for c in df_raw.columns
                          if c not in ('_MES_KEY', '_ES_NC') and c not in COLS_OCULTAR]
            cols_excel_cache[sub_tipo] = cols_excel

            # ── Hoja XML (agrupada por UUID) ──────────────────────────────
            sheet_xml = f"{sub_tipo} XML"
            try:
                df_xml = _agrupar_por_xml(df_raw)
                df_xml = df_xml.drop(columns=COLS_OCULTAR, errors='ignore')
                # Limpiar NaN antes de escribir — openpyxl no puede convertir
                # float NaN a integer en columnas de tipo mixto
                for _c in df_xml.columns:
                    if df_xml[_c].dtype == object:
                        df_xml[_c] = df_xml[_c].fillna('')
                    elif pd.api.types.is_float_dtype(df_xml[_c]):
                        df_xml[_c] = df_xml[_c].fillna(0.0)
                    elif pd.api.types.is_integer_dtype(df_xml[_c]):
                        df_xml[_c] = df_xml[_c].fillna(0)
                df_xml.to_excel(writer, index=False, sheet_name=sheet_xml)
                ws_xml = writer.sheets[sheet_xml]
                _formatear_hoja(ws_xml, df_xml, list(df_xml.columns), fill_base, df_xml)

                # ── Fila de totales DEBAJO del encabezado ─────────────────
                # Insertar fila 2 empuja los datos a fila 3+; el encabezado
                # queda en fila 1 y los totales en fila 2.
                ws_xml.insert_rows(2)
                xml_cols   = list(df_xml.columns)
                n_xml      = len(df_xml)
                _fill_tot  = fill_base
                _font_tot  = Font(bold=True, color='FFFFFF', name='Arial', size=9)
                _fmt_money = '#,##0.00'
                _al_right  = Alignment(horizontal='right',  vertical='center')
                _al_cen    = Alignment(horizontal='center', vertical='center')
                _al_left   = Alignment(horizontal='left',   vertical='center')

                for ci, col in enumerate(xml_cols, 1):
                    cell = ws_xml.cell(row=2, column=ci)
                    cell.fill   = _fill_tot
                    cell.font   = _font_tot
                    cell.border = _borde_blanco
                    if ci == 1:
                        cell.value     = f"▶ TOTAL — {n_xml:,} XMLs"
                        cell.alignment = _al_left
                    elif col in COLS_SUMA_XML:
                        val = pd.to_numeric(df_xml[col], errors='coerce').fillna(0).sum()
                        if val != 0:
                            cell.value         = val
                            cell.number_format = _fmt_money
                            cell.alignment     = _al_right
                        else:
                            cell.alignment = _al_cen
                    else:
                        cell.alignment = _al_cen

                ws_xml.row_dimensions[2].height = 20
                ws_xml.freeze_panes = 'A3'   # congela encabezado + totales

            except Exception as e:
                print(f"  ⚠️  No se pudo generar hoja {sheet_xml}: {e}")

            # ── Hojas por mes (una hoja por mes con datos, vista por concepto) ──
            for mes_num, mes_nombre in MESES.items():
                df_mes_raw = df_raw[df_raw['_MES_KEY'] == mes_num] if '_MES_KEY' in df_raw.columns else pd.DataFrame()
                if df_mes_raw.empty:
                    continue
                df_mes = df_mes_raw.drop(columns=['_MES_KEY', '_ES_NC'], errors='ignore')
                df_mes = df_mes[[c for c in cols_excel if c in df_mes.columns]]
                # Limpiar NaN
                for _c in df_mes.columns:
                    if df_mes[_c].dtype == object:
                        df_mes[_c] = df_mes[_c].fillna('')
                    elif pd.api.types.is_float_dtype(df_mes[_c]):
                        df_mes[_c] = df_mes[_c].fillna(0.0)
                    elif pd.api.types.is_integer_dtype(df_mes[_c]):
                        df_mes[_c] = df_mes[_c].fillna(0)
                # Nombre de hoja: "Emit Enero" / "Rec Enero" para evitar superar 31 chars
                prefijo_mes = "Emit" if sub_tipo == "Emitidos" else "Rec"
                sheet_mes = f"{prefijo_mes} {mes_nombre}"[:31]
                try:
                    df_mes.to_excel(writer, index=False, sheet_name=sheet_mes)
                    ws_mes = writer.sheets[sheet_mes]
                    _formatear_hoja(ws_mes, df_mes, list(df_mes.columns), fill_base, df_mes_raw)

                    # Fila de totales en fila 2
                    ws_mes.insert_rows(2)
                    mes_cols   = list(df_mes.columns)
                    n_mes_xml  = len(df_mes_raw['MADRE_UUID'].dropna().unique()) if 'MADRE_UUID' in df_mes_raw.columns else len(df_mes)
                    n_mes_filas = len(df_mes)
                    _fill_t  = fill_base
                    _font_t  = Font(bold=True, color='FFFFFF', name='Arial', size=9)
                    _al_r    = Alignment(horizontal='right',  vertical='center')
                    _al_c    = Alignment(horizontal='center', vertical='center')
                    _al_l    = Alignment(horizontal='left',   vertical='center')
                    for ci, col in enumerate(mes_cols, 1):
                        cell = ws_mes.cell(row=2, column=ci)
                        cell.fill   = _fill_t
                        cell.font   = _font_t
                        cell.border = _borde_blanco
                        if ci == 1:
                            cell.value     = f"▶ TOTAL — {n_mes_xml:,} XMLs / {n_mes_filas:,} conceptos"
                            cell.alignment = _al_l
                        elif col in COLS_SUMA_XML:
                            val = pd.to_numeric(df_mes[col], errors='coerce').fillna(0).sum()
                            if val != 0:
                                cell.value         = val
                                cell.number_format = '#,##0.00'
                                cell.alignment     = _al_r
                            else:
                                cell.alignment = _al_c
                        else:
                            cell.alignment = _al_c
                    ws_mes.row_dimensions[2].height = 20
                    ws_mes.freeze_panes = 'A3'
                except Exception as e_mes:
                    print(f"  ⚠️  No se pudo generar hoja {sheet_mes}: {e_mes}")

    resumen_parts = []
    for sub_tipo, df in resultados_por_subtipo.items():
        df_xml_cnt = len(df['MADRE_UUID'].dropna().unique()) if 'MADRE_UUID' in df.columns else 0
        resumen_parts.append(f"{sub_tipo}: {df_xml_cnt:,} XMLs / {len(df):,} filas")
    print(f"  ✅ {os.path.basename(archivo)}  —  {' | '.join(resumen_parts)}")



# ─────────────────────────────────────────────────────────────────────────────
# FUNCIÓN PRINCIPAL
# ─────────────────────────────────────────────────────────────────────────────

def ejecutar_auditoria_ejercicio(directorio_raiz: str, anio_filtro, rfcs_filtro: list = None, carpeta_reportes: str = None):
    """
    Parámetros:
      directorio_raiz  -> carpeta raiz donde estan las subcarpetas RFC
      anio_filtro      -> año a procesar (ej: '2024') o lista de años (ej: ['2024','2025'])
      rfcs_filtro      -> lista de RFC a procesar; None o [] = todos
    """
    # Normalizar: si recibe un string, convertir a lista de un elemento
    if isinstance(anio_filtro, str):
        anios_lista = [anio_filtro]
    else:
        anios_lista = list(anio_filtro)
    # Solo crear carpeta de reportes si se indicó explícitamente
    # (dest=None en modo GUI = solo caché, sin escritura a disco)
    if carpeta_reportes:
        os.makedirs(carpeta_reportes, exist_ok=True)
    else:
        carpeta_reportes = None   # asegurar que no se escriba nada

    todos_rfcs = [
        d for d in os.listdir(directorio_raiz)
        if os.path.isdir(os.path.join(directorio_raiz, d))
        and d not in ("Excluidos", "Reportes_Auditoria")
    ]

    # RFCs excluidos permanentemente (sin facturas en el rango, no se necesitan)
    _RFCS_EXCLUIDOS = {'FIZL6905149RA', 'KOVF790613GC9', 'SACE920517J39', 'SBA2011277R3', 'FCA840601BX6'}

    # Filtrar por RFC seleccionados si se especificaron
    if rfcs_filtro:
        rfcs_upper = [r.upper().strip() for r in rfcs_filtro]
        carpetas_rfc = [d for d in todos_rfcs if d.upper().strip() in rfcs_upper
                        and d.upper().strip() not in _RFCS_EXCLUIDOS]
        no_encontrados = [r for r in rfcs_upper if r not in [d.upper().strip() for d in carpetas_rfc]
                          and r not in _RFCS_EXCLUIDOS]
        if no_encontrados:
            print(f"  RFC no encontrados en el directorio: {', '.join(no_encontrados)}")
    else:
        carpetas_rfc = [d for d in todos_rfcs if d.upper().strip() not in _RFCS_EXCLUIDOS]

    if _RFCS_EXCLUIDOS:
        print(f"  RFC excluidos: {', '.join(sorted(_RFCS_EXCLUIDOS))}")

    # Número de workers: todos los núcleos disponibles (sin reservar uno para el OS),
    # con un máximo de 8 para no saturar el I/O de disco en laptops/PCs con HDD.
    # En SSDs se puede subir el máximo a 16 sin problema.
    num_workers = min(8, max(2, multiprocessing.cpu_count()))
    anios_str = ', '.join(anios_lista)
    anios_str_file = '_'.join(anios_lista)
    print(f"Ejercicio(s): {anios_str} | Workers: {num_workers} (CPUs: {multiprocessing.cpu_count()})\n")

    # ── Precargar mtime del caché en memoria ─────────────────────────────────
    print("  Cargando índice de caché en memoria…", end='\r')
    _mem_mtime = {}
    try:
        with _duck_connect() as _con:
            for row in _con.execute("SELECT ruta, mtime FROM cfdi_cache").fetchall():
                _mem_mtime[row[0]] = row[1]
    except Exception as _e:
        print(f"\n  ⚠️  Error cargando índice de caché: {_e}")

    # Fusionar con el índice global de sesión
    _mem_mtime.update(_mem_mtime_global)
    _mem_mtime_global.update(_mem_mtime)

    # Cargar índice de rutas por RFC (.pkl) para skip pre-escaneo
    _pkl_index_load()

    # Migrar carpetas compuestas legacy en cache_huellas (ej: 2025_2026 → 2025 + 2026)
    _txt_cache_migrar_compuestos()

    # Cargar resultados guardados y huellas para el skip por RFC
    _resultados_en_db = {}   # rfc_upper → {'Emitidos': df, 'Recibidos': df}
    _huellas_en_db    = {}   # rfc_upper → huella guardada
    _rfc_blob_fallo   = set()

    try:
        def _cargar_fila(rfc_db, sub_db, df_row):
            """Acumula un DataFrame parcial en _resultados_en_db."""
            if df_row is None or df_row.empty:
                return
            existente = _resultados_en_db.get(rfc_db, {}).get(sub_db)
            if existente is not None and not existente.empty:
                _resultados_en_db.setdefault(rfc_db, {})[sub_db] = pd.concat(
                    [existente, df_row], ignore_index=True
                )
            else:
                _resultados_en_db.setdefault(rfc_db, {})[sub_db] = df_row

        def _db_datos_validos(rfc_norm, anios_req):
            """True si _resultados_en_db tiene datos reales y es seguro hacer skip."""
            if rfc_norm in _rfc_blob_fallo:
                return False
            datos_rfc = _resultados_en_db.get(rfc_norm)
            if not datos_rfc:
                return False
            return any(df is not None and not df.empty for df in datos_rfc.values())

        # Obtener años disponibles en DuckDB
        _anios_en_db = list(anios_lista)
        try:
            with _duck_connect() as _con_pre:
                _anios_en_db = sorted({
                    r[0] for r in _con_pre.execute(
                        "SELECT DISTINCT anio FROM resultados"
                    ).fetchall()
                    if r[0] and r[0].isdigit() and len(r[0]) == 4
                } | set(anios_lista))
        except Exception:
            pass

        if _DUCK_OK:
            try:
                placeholders = ','.join(['?' for _ in _anios_en_db])
                with _duck_connect() as _con:
                    df_all = _con.execute(
                        f"SELECT * FROM resultados WHERE anio IN ({placeholders})",
                        _anios_en_db
                    ).df()
                if df_all is not None and not df_all.empty:
                    # Extraer huellas: priorizar filas donde huella no es null
                    df_h = df_all[df_all['huella'].notna() & (df_all['huella'] != '')]
                    if not df_h.empty:
                        for _, row in df_h.drop_duplicates('rfc').iterrows():
                            rfc_u = str(row['rfc'] or '').upper().strip()
                            if rfc_u:
                                _huellas_en_db[rfc_u] = str(row['huella'])
                    # Agrupar y cargar por RFC + sub_tipo
                    df_all['_rfc_u'] = df_all['rfc'].str.upper().str.strip()
                    for (rfc_u, sub), grp in df_all.groupby(['_rfc_u', 'sub_tipo'], sort=False):
                        df_part = grp.drop(columns=['rfc', 'anio', 'sub_tipo', 'huella', 'ts',
                                                     '_rfc_u', 'extra_json'], errors='ignore').copy()
                        if not df_part.empty:
                            _cargar_fila(rfc_u, sub, df_part)
                    n_rfcs_db = len(df_all['_rfc_u'].unique())
                    n_huellas = len(_huellas_en_db)
                    print(f"  🦆 DB: {n_rfcs_db} RFCs | {n_huellas} con huella | {len(df_all):,} filas")
            except Exception as _e:
                print(f"  ⚠️  Error cargando resultados DuckDB: {_e}")
    except Exception:
        pass

# ═══════════════════════════════════════════════════════════════════════════════
# REEMPLAZA el bloque que va desde la línea 3114 hasta la línea 4471
# (desde "# ── Cargar huellas TXT" hasta el cierre del loop de consolidación)
# ═══════════════════════════════════════════════════════════════════════════════

    # ── Cargar huellas TXT (independientes de SQLite) ────────────────────────
    # Cargar huellas TXT de TODOS los años disponibles en la DB
    # (no solo del rango actual) para que el skip funcione correctamente
    _anios_para_txt = '_'.join(_anios_en_db) if '_anios_en_db' in dir() and _anios_en_db else anios_str_file
    _huellas_txt = _txt_cache_cargar_todos(_anios_para_txt)

    # Pre-cargar TODOS los cancelados en memoria — evita 1 query SQLite por RFC
    # en el pre-scan. Con 64 RFCs = 64 queries → 1 query con JOIN.
    _cancelados_en_memoria: dict = {}
    try:
        with _duck_connect() as _con_can:
            for _r_can, _u_can in _con_can.execute(
                "SELECT rfc, uuid FROM uuids_cancelados"
            ).fetchall():
                _cancelados_en_memoria.setdefault(_r_can, set()).add(_u_can)
    except Exception:
        pass

    print(f"  Índice caché: {len(_mem_mtime):,} XMLs | "
          f"{len(_resultados_en_db)} RFC(s) con resultados guardados | "
          f"{len(_huellas_txt)} RFC(s) con TXT cache\n")

    # {rfc: {'Emitidos': [df_anio1, ...], 'Recibidos': [...]}}
    _reporte_por_rfc   = {}
    _huellas_por_rfc   = {}   # rfc_upper → huella global del RFC
    _n_xmls_por_rfc    = {}   # rfc_upper → número total de XMLs vigentes
    _uuids_vig_por_rfc = {}   # rfc_upper → set de UUIDs vigentes procesados
    _rfcs_procesados   = set()  # RFCs que pasaron por el executor (necesitan guardarse)

    # ── Estructura para meses_data acumulado por RFC ──────────────────────────
    # Se construye durante el procesamiento y se pasa a _txt_cache_escribir al final
    # {rfc: {sub_tipo: {anio_mes: {huella, n_xmls, uuids_vigentes, uuids_cancelados,
    #                               carpeta_origen, carpeta_cancelados}}}}
    _meses_data_por_rfc = {}

    # ── Compatibilidad de huellas (definida aquí para evitar NameError en 1er RFC) ──
    def _huella_compatible(guardada, actual):
        """True si las huellas son compatibles para el skip.

        Lógica: si los XMLs del rango ACTUAL ya están registrados con la misma
        huella (en guardada), no hay cambios → skip válido, aunque guardada tenga
        más o menos años que actual.

        Casos soportados:
        1. Igual exacto → True
        2. Guardada tiene MÁS años que actual (ej g=2025:h1|2026:h2, a=2026:h2)
           → True si todos los años de actual están en guardada con misma huella
        3. Guardada tiene MENOS años que actual (ej g=2026:h2, a=2020:h0|...|2026:h2)
           → True si todos los años de guardada están en actual con misma huella
           (significa que lo guardado sigue vigente, los años extra son nuevos a procesar)
        4. Formato viejo (sin año como prefijo) → comparar directo
        """
        if guardada == actual:
            return True
        if not guardada or not actual:
            # actual vacío = RFC sin XMLs en el rango → skip seguro (nada que procesar)
            return not actual

        def _parse(h):
            """Parsea 'anio:sub_huella|anio:sub_huella' → dict o None."""
            partes = h.split('|')
            result = {}
            for p in partes:
                bits = p.split(':', 1)
                if len(bits) == 2 and bits[0].isdigit() and len(bits[0]) == 4:
                    result[bits[0]] = bits[1]
                else:
                    return None
            return result if result else None

        d_g = _parse(guardada)
        d_a = _parse(actual)

        if d_g and d_a:
            # Todos los años de actual deben estar en guardada con la misma huella.
            # Si actual tiene años que guardada NO tiene → hay años nuevos en el rango
            # → no es skip válido (esos años nuevos necesitan procesarse).
            # Caso contrario (guardada tiene MÁS años que actual) → sí es skip válido:
            # el rango pedido es subconjunto de lo ya procesado.
            comunes = set(d_g) & set(d_a)
            if not comunes:
                return False
            años_nuevos = set(d_a) - set(d_g)
            if años_nuevos:
                return False
            return all(d_g[anio] == d_a[anio] for anio in comunes)

        # Formato viejo: 'n:suma_mtimes' — comparar directo
        if not d_g and not d_a:
            return guardada == actual

        # Guardada vieja, actual nueva: buscar si guardada coincide con algún año de actual
        if not d_g and d_a and ':' in guardada:
            return any(sub_h == guardada for sub_h in d_a.values())

        # Actual vieja, guardada nueva: buscar si actual coincide con algún año de guardada
        if d_g and not d_a and ':' in actual:
            return any(sub_h == actual for sub_h in d_g.values())

        return False

    total_rfcs = len(carpetas_rfc)
    for idx_rfc, rfc_carpeta in enumerate(carpetas_rfc, 1):
            ruta_rfc    = os.path.join(directorio_raiz, rfc_carpeta)
            rfc_cliente = rfc_carpeta.strip().upper()
            _t0_rfc = time.time()
            print(f"[{idx_rfc}/{total_rfcs}] {rfc_cliente} — escaneando…", end='\r')
            # Limpiar caché en memoria del RFC anterior para liberar RAM
            with _mem_cache_lock:
                _mem_cache.clear()
                _mem_mtime_global.clear()

            # ── Opción 3: skip PRE-ESCANEO si TXT coincide ───────────────────
            # Si el TXT existe con huella válida → skip inmediato sin recorrer
            # carpetas ni calcular mtimes. El TXT es la garantía suficiente.
            # RFCs con solo nóminas (sin facturas) también pasan por aquí.
            _txt_pre = _huellas_txt.get(rfc_cliente, {})
            _huella_txt_pre = _txt_pre.get('huella')
            _cancelados_rfc_pre = _cancelados_en_memoria.get(rfc_cliente, set())
            if (_huella_txt_pre
                    and not _cancelados_rfc_pre - (_txt_pre.get('uuids_cancelados') or set())):
                # Pre-scan: si el TXT existe con huella válida, confiar en él
                # sin verificar DB (RFCs con solo nóminas no tienen datos en DB)
                # Recalcular huella rápida de disco para confirmar (solo mtimes, sin leer XMLs)
                # Construir lista de rutas desde el TXT sin os.walk
                _rutas_pre = _pkl_index_get_rutas(rfc_cliente)
                if _rutas_pre:
                    # Comparación rápida de conteo — si difiere, la huella no puede coincidir
                    # Ahorra calcular mtimes de todos los XMLs innecesariamente
                    _n_pre = len(_rutas_pre)
                    _huella_pre = _calcular_huella_rfc(
                        [(_r, rfc_cliente, '', anios_lista, None) for _r in _rutas_pre]
                    )
                    if _huella_compatible(_huella_txt_pre, _huella_pre):
                        _t_skip = time.time() - _t0_rfc
                        print(f"\n[{idx_rfc}/{total_rfcs}] {rfc_cliente} "
                              f"— sin cambios ✓ (skip/PRE-SCAN {_t_skip:.1f}s)")
                        for sub_t, df_g in _resultados_en_db.get(rfc_cliente, {}).items():
                            (_reporte_por_rfc
                             .setdefault(rfc_cliente, {})
                             .setdefault(sub_t, [])
                             .append(df_g))
                        _huellas_por_rfc[rfc_cliente] = _huella_pre
                        _n_xmls_por_rfc[rfc_cliente]  = _n_pre
                        continue

            info_reps_global              = {}
            facturas_raw_global           = []
            notas_credito_raw_global      = []
            uuids_madre_encontrados_global = set()
            uuids_madre_solo_ref_global   = set()
            facturas_otro_anio_global     = []

            # ── Paso 1: cargar UUIDs cancelados desde memoria (pre-cargados) ──
            _EXCL = ('cancel', 'baja', 'anula')
            _uuids_cancelados = _cancelados_en_memoria.get(rfc_cliente, set()).copy()

            # Detectar XMLs en carpetas de cancelados (ej: "03 MAR CANCELADOS")
            # Recorre el árbol completo podando ramas sin cancelados
            _uuids_disco = set()
            # También registramos qué carpeta de cancelados pertenece a qué mes
            # para construir meses_data correctamente.
            # {anio_mes_str: {'carpeta_can': nombre, 'uuids': set}}
            _cancelados_por_mes = {}

            for _r, _dirs, _files in os.walk(ruta_rfc):
                _nb = os.path.basename(_r).lower()
                if any(w in _nb for w in _EXCL):
                    # ── Carpeta de cancelados — extraer UUIDs y registrar mes ──
                    # Deducir el mes desde la ruta:
                    #   .../emitidos/2026/03 MAR CANCELADOS  → 2026-03
                    _partes_r = _r.replace('\\', '/').split('/')
                    _anio_mes_can = ''
                    _nombre_can   = os.path.basename(_r)
                    for _pi, _pp in enumerate(_partes_r):
                        if _pp.lower() in ('emitidos', 'recibidos') and _pi + 2 < len(_partes_r):
                            _anio_str_c = _partes_r[_pi + 1]
                            if _anio_str_c in anios_lista:
                                _anio_mes_can = _nombre_a_anio_mes(_nombre_can, _anio_str_c)
                            break
                    _uuids_esta_can = set()
                    for _f in _files:
                        if not _f.lower().endswith('.xml'):
                            continue
                        try:
                            _t   = etree.parse(os.path.join(_r, _f))
                            _tfd = _t.getroot().xpath('//*[local-name()="TimbreFiscalDigital"]')
                            if _tfd:
                                _uid = (_tfd[0].get('UUID') or '').upper().strip()
                                if _uid:
                                    _uuids_disco.add(_uid)
                                    _uuids_esta_can.add(_uid)
                        except Exception:
                            pass
                    if _anio_mes_can and _uuids_esta_can:
                        slot_can = _cancelados_por_mes.setdefault(_anio_mes_can, {
                            'carpeta_can': _nombre_can, 'uuids': set()
                        })
                        slot_can['uuids'] |= _uuids_esta_can
                else:
                    _dirs[:] = [
                        d for d in _dirs
                        if any(w in d.lower() for w in _EXCL)
                        or os.path.isdir(os.path.join(_r, d))
                    ]

            # Sincronizar cancelados nuevos en DB
            _nuevos_cancelados = _uuids_disco - _uuids_cancelados
            if _nuevos_cancelados:
                _cancelados_guardar(rfc_cliente, 'Cancelados', _nuevos_cancelados)
                _uuids_cancelados |= _nuevos_cancelados
                print(f"  → {len(_nuevos_cancelados)} UUID(s) cancelados nuevos — "
                      f"invalidando resultados de {rfc_cliente}")
                _resultados_limpiar(rfc=rfc_cliente)
                _hay_cancelados_nuevos = True
            else:
                _hay_cancelados_nuevos = False

            # ── Paso 2: recolectar XMLs vigentes agrupados por sub_tipo y mes ──
            # args_list global (para huella total y procesamiento paralelo)
            args_list = []
            # {sub_tipo: {anio_mes: {'rutas': [], 'carpeta_origen': str}}}
            _args_por_mes = {}

            for _st in ('Emitidos', 'Recibidos'):
                # Buscar la carpeta insensible al case (Windows ok, Linux safe)
                _ruta_base = None
                for _cand in (_st, _st.lower(), _st.upper()):
                    _ruta_cand = os.path.join(ruta_rfc, _cand)
                    if os.path.isdir(_ruta_cand):
                        _ruta_base = _ruta_cand
                        break
                if _ruta_base is None:
                    continue

                for _r, _dirs, _files in os.walk(_ruta_base):
                    _nb = os.path.basename(_r).lower()
                    if any(w in _nb for w in _EXCL):
                        _dirs[:] = []
                        continue
                    _dirs[:] = [d for d in _dirs
                                 if not any(w in d.lower() for w in _EXCL)]

                    # Deducir anio_mes de esta carpeta
                    _partes_r  = _r.replace('\\', '/').split('/')
                    _anio_mes  = ''
                    _nom_mes   = ''
                    for _pi, _pp in enumerate(_partes_r):
                        if _pp.lower() == _st.lower() and _pi + 2 < len(_partes_r):
                            _anio_str_v = _partes_r[_pi + 1]
                            _nom_mes    = _partes_r[_pi + 2] if _pi + 2 < len(_partes_r) else ''
                            if _anio_str_v in anios_lista and _nom_mes:
                                _anio_mes = _nombre_a_anio_mes(_nom_mes, _anio_str_v)
                            break

                    for _f in _files:
                        if _f.lower().endswith('.xml'):
                            _ruta_xml = os.path.join(_r, _f)
                            args_list.append((_ruta_xml, rfc_cliente, _st,
                                              anios_lista, _mem_mtime))
                            # Acumular por mes
                            if _anio_mes:
                                _slot = (_args_por_mes
                                         .setdefault(_st, {})
                                         .setdefault(_anio_mes, {
                                             'rutas': [], 'carpeta_origen': _nom_mes
                                         }))
                                _slot['rutas'].append(_ruta_xml)

            if not args_list:
                continue

            total = len(args_list)
            _n_xmls_por_rfc[rfc_cliente] = total

            # Guardar índice de rutas para este RFC (Opción 2 — skip pre-escaneo futuro)
            _pkl_index_save(rfc_cliente, [a[0] for a in args_list])

            # ── Huellas por año individual ────────────────────────────────────
            # La huella GLOBAL cambia cuando se agrega un año nuevo aunque los
            # otros no hayan cambiado. Por eso calculamos huella por año y
            # comparamos año a año para el skip.
            _args_por_anio = {}   # anio → [args]
            for _arg in args_list:
                _ruta = _arg[0]
                for _anio_ind in anios_lista:
                    if (os.sep + _anio_ind + os.sep in _ruta or
                            '/' + _anio_ind + '/' in _ruta):
                        _args_por_anio.setdefault(_anio_ind, []).append(_arg)
                        break

            _huellas_por_anio = {
                a: _calcular_huella_rfc(args)
                for a, args in _args_por_anio.items()
            }

            # Huella global = concatenación de huellas por año ordenadas
            # Esto es estable: cambiar el rango no altera la huella de los años ya procesados
            _huella_actual = '|'.join(
                f"{a}:{_huellas_por_anio[a]}"
                for a in sorted(_huellas_por_anio)
            )
            _huellas_por_rfc[rfc_cliente] = _huella_actual

            # ── Huellas por mes (sin leer XML — solo mtime) ───────────────────
            _huellas_mes_actual = {}
            for _st, _meses in _args_por_mes.items():
                _huellas_mes_actual[_st] = {}
                for _am, _slot in _meses.items():
                    _huellas_mes_actual[_st][_am] = _calcular_huella_mes(_slot['rutas'])

            # ══════════════════════════════════════════════════════════════════
            # SKIP TRIPLE (igual que antes) + SKIP GRANULAR POR MES (nuevo)
            # ══════════════════════════════════════════════════════════════════
            _txt_data      = _huellas_txt.get(rfc_cliente, {})
            _huella_txt    = _txt_data.get('huella')
            _uuids_can_txt = _txt_data.get('uuids_cancelados')
            _uuids_can_actual = _uuids_cancelados

            _uuids_can_ok = (
                _uuids_can_txt is None
                or _uuids_can_txt == frozenset(_uuids_can_actual)
            )

            # _huella_compatible: definida fuera del loop (ver arriba)

            # Vía 1: skip completo por TXT
            # El TXT ya es la garantía de que se procesó correctamente.
            # No necesitamos verificar DB aquí — si el TXT existe y la huella
            # coincide, los datos son válidos (incluso si el RFC solo tiene nóminas
            # y resultados_en_db está vacío para ese RFC).
            _skip_txt = (
                _huella_txt is not None
                and _huella_compatible(_huella_txt, _huella_actual)
                and _uuids_can_ok
                and not _hay_cancelados_nuevos
            )

            # Vía 2: skip completo por DB (solo si no hay TXT válido)
            _huella_guardada = _huellas_en_db.get(rfc_cliente)
            _skip_db = (
                not _skip_txt
                and _huella_guardada is not None
                and _huella_compatible(_huella_guardada, _huella_actual)
                and _db_datos_validos(rfc_cliente, anios_lista)
                and not _hay_cancelados_nuevos
            )

            # ── Diagnóstico detallado cuando NO hay skip ──────────────────────
            if not _skip_txt and not _skip_db:
                _motivos = []
                # Razón TXT
                if _huella_txt is None:
                    _motivos.append("TXT:sin_huella")
                elif not _huella_compatible(_huella_txt, _huella_actual):
                    _motivos.append(f"TXT:huella_diff(g={str(_huella_txt)[:30]} a={str(_huella_actual)[:30]})")
                elif not _uuids_can_ok:
                    _motivos.append("TXT:cancelados_distintos")
                elif rfc_cliente not in _resultados_en_db:
                    _motivos.append("TXT:sin_datos_en_db")
                elif _hay_cancelados_nuevos:
                    _motivos.append("TXT:cancelados_nuevos")
                # Razón DB
                if _huella_guardada is None:
                    _motivos.append("DB:sin_huella")
                elif not _huella_compatible(_huella_guardada, _huella_actual):
                    _motivos.append(f"DB:huella_diff(g={str(_huella_guardada)[:30]} a={str(_huella_actual)[:30]})")
                elif rfc_cliente not in _resultados_en_db:
                    _motivos.append("DB:sin_datos_en_db")
                print(f"\n[{idx_rfc}/{total_rfcs}] {rfc_cliente} — reprocesando: {' | '.join(_motivos)}")

            # Vía 3: skip por mtime 100%
            # Verifica que todos los XMLs en disco tienen su mtime en cfdi_cache.
            # Si hay XMLs nuevos (de años nuevos), su mtime no estará en _mem_mtime
            # y la cobertura será < 100% — esos años se procesarán normalmente.
            if not _skip_txt and not _skip_db and _db_datos_validos(rfc_cliente, anios_lista) and not _hay_cancelados_nuevos:
                _rutas_rfc = [a[0] for a in args_list]
                # Pre-cargar mtimes actuales del disco para este RFC en un dict
                # (evita llamar getmtime dentro del generator, que abre/cierra
                #  el inode N veces; aquí se hace una sola pasada secuencial)
                _mtime_disco = {}
                for _r in _rutas_rfc:
                    try:
                        _mtime_disco[_r] = os.path.getmtime(_r)
                    except OSError:
                        pass
                _cobertura = sum(
                    1 for r in _rutas_rfc
                    if r in _mem_mtime
                    and r in _mtime_disco
                    and abs(_mem_mtime[r] - _mtime_disco[r]) < 0.01
                )
                _skip_mtime = (_cobertura == len(_rutas_rfc) and len(_rutas_rfc) > 0)
                if not _skip_mtime and _cobertura > 0:
                    # Reportar qué años ya están en caché vs cuáles son nuevos
                    _anios_ok, _anios_new = [], []
                    for _ai, _args_ai in _args_por_anio.items():
                        _rutas_ai = [a[0] for a in _args_ai]
                        _cob_ai = sum(
                            1 for r in _rutas_ai
                            if r in _mem_mtime
                            and r in _mtime_disco
                            and abs(_mem_mtime[r] - _mtime_disco[r]) < 0.01
                        )
                        if _cob_ai == len(_rutas_ai):
                            _anios_ok.append(_ai)
                        else:
                            _anios_new.append(_ai)
                    if _anios_ok and _anios_new:
                        print(f"\n[{idx_rfc}/{total_rfcs}] {rfc_cliente}  ({total:,} XMLs) "
                              f"— {sorted(_anios_ok)} en caché ✓ | procesando nuevos: {sorted(_anios_new)}")
            else:
                _skip_mtime = False

            # ── Skip completo del RFC ─────────────────────────────────────────
            if _skip_txt or _skip_db or _skip_mtime:
                _via = "TXT" if _skip_txt else ("DB" if _skip_db else "mtime 100%")
                print(f"\n[{idx_rfc}/{total_rfcs}] {rfc_cliente}  ({total:,} XMLs) "
                      f"— sin cambios ✓ (skip/{_via})")

                if not _skip_txt:
                    # Reconstruir TXT v3 desde los DFs guardados en DB
                    _uuids_vig_skip = set()
                    _uuids_por_subtipo_skip = {'Emitidos': set(), 'Recibidos': set()}
                    for _sub_t_skip, _df_skip in _resultados_en_db.get(rfc_cliente, {}).items():
                        if _df_skip is not None and 'MADRE_UUID' in _df_skip.columns:
                            _us = {u.strip().upper()
                                   for u in _df_skip['MADRE_UUID'].dropna()
                                   if str(u).strip()}
                            _uuids_vig_skip |= _us
                            _uuids_por_subtipo_skip[_sub_t_skip] |= _us

                    # Construir meses_data para el TXT v3
                    _md_skip = {}
                    for _st_s, _meses_s in _args_por_mes.items():
                        _md_skip[_st_s] = {}
                        _can_mes_st = {
                            am: slot['uuids']
                            for am, slot in _cancelados_por_mes.items()
                        }
                        for _am_s, _slot_s in _meses_s.items():
                            _can_este_mes = _can_mes_st.get(_am_s, set())
                            # UUIDs vigentes de este mes/subtipo desde el DF guardado
                            _vig_este_mes = {
                                u for u in _uuids_por_subtipo_skip.get(_st_s, set())
                            }  # aproximación — no tenemos desglose por mes en DB
                            _md_skip[_st_s][_am_s] = {
                                'huella':            _huellas_mes_actual[_st_s].get(_am_s, '0:0.0'),
                                'n_xmls':            len(_slot_s['rutas']),
                                'uuids_vigentes':    _vig_este_mes,
                                'uuids_cancelados':  _can_este_mes,
                                'carpeta_origen':    _slot_s['carpeta_origen'],
                                'carpeta_cancelados': _cancelados_por_mes.get(_am_s, {}).get('carpeta_can', ''),
                            }

                    _txt_cache_escribir(
                        rfc_cliente, anios_str_file,
                        _huella_actual, total,
                        uuids_vigentes=_uuids_vig_skip if _uuids_vig_skip else None,
                        uuids_cancelados=_uuids_cancelados,
                        meses_data=_md_skip,
                    )
                else:
                    # Skip por TXT: solo actualizar cancelados si cambiaron
                    _can_en_txt  = frozenset(_txt_data.get('uuids_cancelados') or set())
                    _can_actual_f = frozenset(_uuids_cancelados)
                    if _can_actual_f != _can_en_txt:
                        # Reescribir TXT preservando vigentes y meses ya guardados
                        _vig_en_txt = _txt_data.get('uuids_vigentes')
                        # Actualizar cancelados en cada mes afectado
                        _md_upd = {}
                        for _st_u, _meses_u in (_txt_data.get('meses') or {}).items():
                            _md_upd[_st_u] = {}
                            for _am_u, _mes_u in _meses_u.items():
                                _can_mes_now = _cancelados_por_mes.get(_am_u, {}).get('uuids', set())
                                _md_upd[_st_u][_am_u] = {
                                    'huella':            _mes_u.get('huella', '0:0.0'),
                                    'n_xmls':            int(_mes_u.get('xmls', 0)),
                                    'uuids_vigentes':    set(_mes_u.get('uuids_vigentes') or set()),
                                    'uuids_cancelados':  _can_mes_now,
                                    'carpeta_origen':    _mes_u.get('carpeta_origen', ''),
                                    'carpeta_cancelados': _mes_u.get('carpeta_cancelados', ''),
                                }
                        _txt_cache_escribir(
                            rfc_cliente, anios_str_file,
                            _huella_actual, total,
                            uuids_vigentes=set(_vig_en_txt) if _vig_en_txt else None,
                            uuids_cancelados=_uuids_cancelados,
                            meses_data=_md_upd if _md_upd else None,
                        )
                        print(f"  → TXT actualizado: {len(_can_actual_f)} cancelado(s) "
                              f"(antes: {len(_can_en_txt)})")

                # Acumular resultados ya guardados para la consolidación
                for sub_t, df_guardado in _resultados_en_db.get(rfc_cliente, {}).items():
                    (_reporte_por_rfc
                     .setdefault(rfc_cliente, {})
                     .setdefault(sub_t, [])
                     .append(df_guardado))
                continue

            # ══════════════════════════════════════════════════════════════════
            # SKIP GRANULAR POR AÑO
            #
            # Si la huella global cambió porque se añadieron años nuevos al rango,
            # pero ALGUNOS años ya tienen huella válida guardada:
            #   → excluir XMLs de esos años de args_list
            #   → recuperar sus filas del DF guardado en DB
            #   → procesar SOLO los años nuevos o modificados
            #
            # Caso típico: procesado 2026, ahora se pide 2020-2026.
            # 2026 ya tiene huella válida → skip de sus XMLs
            # 2020-2025 son nuevos → se procesan normalmente
            # ══════════════════════════════════════════════════════════════════
            _anios_sin_cambio = set()   # años cuya huella coincide con lo guardado
            _anios_con_cambio = set()   # años nuevos o modificados

            # Para skip granular, verificar solo que haya datos en DB (no necesariamente
            # todos los años del rango — los años nuevos se procesarán normalmente)
            if not _hay_cancelados_nuevos and _huellas_por_anio and _db_datos_validos(rfc_cliente, None):
                # Parsear huellas guardadas en TXT y DB por año individual
                _huellas_guard_por_anio = {}
                # Desde TXT
                _htext = _txt_data.get('huella', '')
                if _htext and '|' in _htext:
                    for _part in _htext.split('|'):
                        _bits = _part.split(':', 1)
                        if len(_bits) == 2 and _bits[0].isdigit() and len(_bits[0]) == 4:
                            _huellas_guard_por_anio[_bits[0]] = _part  # 'YYYY:n:suma'
                # Desde DB
                _hdb = _huellas_en_db.get(rfc_cliente, '')
                if _hdb and '|' in _hdb:
                    for _part in _hdb.split('|'):
                        _bits = _part.split(':', 1)
                        if len(_bits) == 2 and _bits[0].isdigit() and len(_bits[0]) == 4:
                            if _bits[0] not in _huellas_guard_por_anio:
                                _huellas_guard_por_anio[_bits[0]] = _part

                for _anio_g, _huella_anio_actual in _huellas_por_anio.items():
                    _huella_anio_guard = _huellas_guard_por_anio.get(_anio_g)
                    if (_huella_anio_guard is not None
                            and _huella_anio_guard == f"{_anio_g}:{_huella_anio_actual}"):
                        _anios_sin_cambio.add(_anio_g)
                    else:
                        _anios_con_cambio.add(_anio_g)

            # Si hay años sin cambio, excluir sus XMLs de args_list
            if _anios_sin_cambio and rfc_cliente in _resultados_en_db:
                _rutas_anio_skip = set()
                for _anio_sk in _anios_sin_cambio:
                    for _arg_sk in _args_por_anio.get(_anio_sk, []):
                        _rutas_anio_skip.add(_arg_sk[0])

                if _rutas_anio_skip:
                    _args_antes = len(args_list)
                    args_list = [a for a in args_list if a[0] not in _rutas_anio_skip]
                    _n_skip_anio = _args_antes - len(args_list)

                    # Recuperar filas de los años en caché desde el DF guardado
                    # FIX8: fallback MADRE_AÑO_MES y normalización de tipos antes de .isin()
                    _df_guardado_rfc = _resultados_en_db.get(rfc_cliente, {})
                    for _sub_sk, _df_sk in _df_guardado_rfc.items():
                        if _df_sk is None or _df_sk.empty:
                            continue
                        # Derivar MADRE_AÑO si no existe — tres fuentes en orden de prioridad
                        if 'MADRE_AÑO' not in _df_sk.columns:
                            _df_sk = _df_sk.copy()
                            if 'MADRE_AÑO_MES' in _df_sk.columns:
                                # '2024/03' o '2024-03' → '2024'
                                _año_serie = (_df_sk['MADRE_AÑO_MES']
                                              .astype(str).str[:4])
                                _df_sk['MADRE_AÑO'] = _año_serie.where(
                                    _año_serie.str.isdigit(), other=None)
                            elif 'MADRE_EMISION' in _df_sk.columns:
                                _df_sk['MADRE_AÑO'] = pd.to_datetime(
                                    _df_sk['MADRE_EMISION'], errors='coerce'
                                ).dt.year.astype('Int64').astype(str).replace('<NA>', None)
                        if 'MADRE_AÑO' in _df_sk.columns:
                            # Normalizar a str para comparación segura (puede venir int64/float/str)
                            _anio_str_serie = _df_sk['MADRE_AÑO'].apply(
                                lambda v: str(int(float(v))) if str(v).replace('.','').isdigit() else None
                            )
                            _df_anio_cache = _df_sk[_anio_str_serie.isin(_anios_sin_cambio)]
                            if not _df_anio_cache.empty:
                                (_reporte_por_rfc
                                 .setdefault(rfc_cliente, {})
                                 .setdefault(_sub_sk, [])
                                 .append(_df_anio_cache))

                    _anios_str_skip = ', '.join(sorted(_anios_sin_cambio))
                    _anios_str_proc = ', '.join(sorted(_anios_con_cambio)) if _anios_con_cambio else 'ninguno'
                    print(f"  ↻ Skip años: [{_anios_str_skip}] ({_n_skip_anio:,} XMLs) "
                          f"| Procesar: [{_anios_str_proc}] ({len(args_list):,} XMLs)")

                    # Si no quedan XMLs que procesar → skip completo por año
                    # PERO: los datos combinados (años en caché) ya se acumularon
                    # en _reporte_por_rfc arriba. Marcar como procesado para que
                    # el bloque de consolidación los guarde correctamente.
                    if not args_list:
                        print(f"  ✅ Skip completo por año — todos los años en caché")
                        _rfcs_procesados.add(rfc_cliente)
                        _huellas_por_rfc[rfc_cliente]  = _huella_actual
                        _n_xmls_por_rfc[rfc_cliente]   = total
                        # Construir meses_data desde los slots actuales para que
                        # el TXT quede con desglose de meses (v3) y la próxima
                        # corrida no lo trate como v2 legacy forzando reproceso.
                        _md_skip_anio = {}
                        for _st_sa, _meses_sa in _args_por_mes.items():
                            _md_skip_anio[_st_sa] = {}
                            for _am_sa, _slot_sa in _meses_sa.items():
                                _can_sa = _cancelados_por_mes.get(_am_sa, {}).get('uuids', set())
                                _md_skip_anio[_st_sa][_am_sa] = {
                                    'huella':            _huellas_mes_actual[_st_sa].get(_am_sa, '0:0.0'),
                                    'n_xmls':            len(_slot_sa['rutas']),
                                    'uuids_vigentes':    set(),
                                    'uuids_cancelados':  _can_sa,
                                    'carpeta_origen':    _slot_sa['carpeta_origen'],
                                    'carpeta_cancelados': _cancelados_por_mes.get(_am_sa, {}).get('carpeta_can', ''),
                                }
                        _txt_cache_escribir(
                            rfc_cliente, anios_str_file,
                            _huella_actual, total,
                            uuids_vigentes=None,
                            uuids_cancelados=_uuids_cancelados,
                            meses_data=_md_skip_anio if _md_skip_anio else None,
                        )
                        continue

            # ══════════════════════════════════════════════════════════════════
            # SKIP GRANULAR POR MES (v3 — completo)
            #
            # Si la huella global cambió pero ALGUNOS meses no cambiaron:
            #   1. Detectar qué meses cambiaron y cuáles no.
            #   2. Excluir de args_list los XMLs de los meses sin cambio.
            #   3. Recuperar el DF guardado de esos meses desde SQLite y
            #      filtrarlo por MADRE_AÑO_MES para extraer solo sus filas.
            #   4. Acumular esas filas como si hubieran sido reprocesadas.
            #   5. Procesar en paralelo SOLO los meses con cambio.
            #
            # Resultado: si de 12 meses solo cambió marzo, se parsean solo
            # los XMLs de marzo — los otros 11 meses se recuperan del caché.
            # ══════════════════════════════════════════════════════════════════
            _meses_sin_cambio = {}   # {sub_tipo: set de anio_mes que no cambiaron}
            _meses_con_cambio = {}   # {sub_tipo: set de anio_mes que SÍ cambiaron}

            # Si el TXT tiene huella pero NO tiene desglose de meses (formato v2 legacy),
            # marcar todos los meses como "con cambio" para forzar reproceso completo
            # una sola vez — después el TXT v3 quedará con meses y ya no entrará aquí.
            if _txt_data.get('huella') and not _txt_data.get('meses'):
                print(f"  ⚠️  TXT sin desglose de meses (v2 legacy) — forzando reproceso para generar v3")
                # _meses_sin_cambio y _meses_con_cambio quedan vacíos → proceso normal completo

            if not _hay_cancelados_nuevos and _txt_data.get('meses'):
                _meses_txt = _txt_data['meses']
                for _st_g, _huellas_st in _huellas_mes_actual.items():
                    _sin = set()
                    _con = set()
                    for _am_g, _hm_g in _huellas_st.items():
                        _data_mes_txt = (_meses_txt.get(_st_g) or {}).get(_am_g, {})
                        _can_mes_can  = _cancelados_por_mes.get(_am_g, {}).get('uuids', set())
                        _can_mes_txt  = _data_mes_txt.get('uuids_cancelados', frozenset())
                        _huella_ok    = _data_mes_txt.get('huella') == _hm_g
                        _can_ok       = frozenset(_can_mes_can) == frozenset(_can_mes_txt)
                        if _huella_ok and _can_ok:
                            _sin.add(_am_g)
                        else:
                            _con.add(_am_g)
                    _meses_sin_cambio[_st_g] = _sin
                    _meses_con_cambio[_st_g]  = _con

            _total_meses_cambio = sum(len(v) for v in _meses_con_cambio.values())
            _total_meses_skip   = sum(len(v) for v in _meses_sin_cambio.values())

            # ── Filtrar args_list: excluir XMLs de meses sin cambio ───────────
            # Solo si hay meses sin cambio Y resultados guardados en DB
            _filas_mes_skip  = {}   # {sub_tipo: [dfs recuperados del caché]}
            _args_list_real  = args_list

            # Para skip granular por mes, verificar solo que haya datos (no todos los años)
            if _total_meses_skip > 0 and _db_datos_validos(rfc_cliente, None):
                # Rutas a excluir: todos los XMLs de los meses sin cambio
                _rutas_skip = set()
                for _st_sk, _meses_sk in _meses_sin_cambio.items():
                    for _am_sk in _meses_sk:
                        _slot_sk = (_args_por_mes.get(_st_sk) or {}).get(_am_sk, {})
                        _rutas_skip.update(_slot_sk.get('rutas', []))

                _args_list_real = [a for a in args_list if a[0] not in _rutas_skip]

                # Recuperar filas del DF guardado para los meses sin cambio
                for _st_sk, _meses_sk in _meses_sin_cambio.items():
                    if not _meses_sk:
                        continue
                    _df_guard = _resultados_en_db.get(rfc_cliente, {}).get(_st_sk)
                    if _df_guard is None or _df_guard.empty:
                        continue
                    if 'MADRE_AÑO_MES' not in _df_guard.columns:
                        continue
                    # Normalizar MADRE_AÑO_MES a YYYY/MM para comparar
                    _am_norm = (_df_guard['MADRE_AÑO_MES']
                                .astype(str)
                                .str.replace('-', '/', regex=False)
                                .str[:7])
                    _df_mes = _df_guard[_am_norm.isin(_meses_sk)]
                    if not _df_mes.empty:
                        _filas_mes_skip.setdefault(_st_sk, []).append(_df_mes)

            # ── Consola: resumen skip por mes ─────────────────────────────────
            _n_xmls_skip = len(args_list) - len(_args_list_real)
            _n_xmls_proc = len(_args_list_real)
            print(f"\n[{idx_rfc}/{total_rfcs}] {rfc_carpeta}  ({total:,} XMLs)")
            if _total_meses_cambio or _total_meses_skip:
                for _st_g, _con in _meses_con_cambio.items():
                    if _con:
                        print(f"  ↻ {_st_g}: reprocesar → {', '.join(sorted(_con))}")
                for _st_g, _sin in _meses_sin_cambio.items():
                    if _sin:
                        print(f"  ✓ {_st_g}: caché OK  → {', '.join(sorted(_sin))}")
                if _n_xmls_skip > 0:
                    print(f"  → {_n_xmls_skip:,} XMLs en caché | {_n_xmls_proc:,} XMLs a parsear")

            # Si no quedan XMLs que parsear y hay filas recuperadas → skip completo
            if _n_xmls_proc == 0 and _filas_mes_skip:
                for _st_sk, _dfs_sk in _filas_mes_skip.items():
                    _df_recup = pd.concat(_dfs_sk, ignore_index=True) if len(_dfs_sk) > 1 else _dfs_sk[0]
                    (_reporte_por_rfc
                     .setdefault(rfc_cliente, {})
                     .setdefault(_st_sk, [])
                     .append(_df_recup))
                print(f"  ✅ Skip completo por mes — 0 XMLs nuevos")
                # Marcar como procesado para que el bloque de consolidación
                # guarde los datos combinados correctamente en DB.
                _rfcs_procesados.add(rfc_cliente)
                _huellas_por_rfc[rfc_cliente] = _huella_actual
                _n_xmls_por_rfc[rfc_cliente]  = total
                # Construir meses_data desde los slots actuales.
                # _meses_data_por_rfc solo se puebla tras procesamiento real,
                # por lo que en este path siempre estaría vacío → el TXT
                # quedaría sin desglose de meses y la próxima corrida lo
                # trataría como v2 legacy forzando un reproceso innecesario.
                _md_skip_mes_build = {}
                for _st_sm, _meses_sm in _args_por_mes.items():
                    _md_skip_mes_build[_st_sm] = {}
                    for _am_sm, _slot_sm in _meses_sm.items():
                        _can_sm = _cancelados_por_mes.get(_am_sm, {}).get('uuids', set())
                        _md_skip_mes_build[_st_sm][_am_sm] = {
                            'huella':            _huellas_mes_actual[_st_sm].get(_am_sm, '0:0.0'),
                            'n_xmls':            len(_slot_sm['rutas']),
                            'uuids_vigentes':    set(),
                            'uuids_cancelados':  _can_sm,
                            'carpeta_origen':    _slot_sm['carpeta_origen'],
                            'carpeta_cancelados': _cancelados_por_mes.get(_am_sm, {}).get('carpeta_can', ''),
                        }
                if _huella_actual:
                    _txt_cache_escribir(
                        rfc_cliente, anios_str_file,
                        _huella_actual, total,
                        uuids_vigentes=None,
                        uuids_cancelados=_uuids_cancelados,
                        meses_data=_md_skip_mes_build if _md_skip_mes_build else None,
                    )
                continue

            # Usar args_list filtrado para el procesamiento paralelo
            args_list = _args_list_real

            _rfcs_procesados.add(rfc_cliente)

            # ── Precargar caché en RAM para este RFC ──────────────────────────
            _t1_scan = time.time()
            _rutas_rfc_proc = [a[0] for a in args_list]
            _precargar_cache_rfc(_rutas_rfc_proc)
            _t2_precarga = time.time()
            print(f"  ⏱ Escaneo: {_t1_scan-_t0_rfc:.1f}s | Precarga: {_t2_precarga-_t1_scan:.1f}s")

            # ── Procesamiento paralelo ────────────────────────────────────────
            seen_uuid = set()
            _reset_cache_counters()
            with PoolExecutor(max_workers=num_workers) as executor:
                futures = {executor.submit(parsear_xml, a): a for a in args_list}
                for i, fut in enumerate(as_completed(futures), 1):
                    print(f"  Procesando... {i*100//total:>3}%",
                          end='\r' if i < total else '  ✓\n')
                    res = fut.result()
                    if res is None:
                        continue
                    tipo_res  = res[0]
                    filas_res = res[1]
                    if tipo_res == 'REP':
                        for pago in filas_res:
                            u_m = pago.pop('u_madre', '').upper().strip()
                            pago['_origen_rep'] = futures[fut][2]  # sub_tipo
                            if u_m:
                                info_reps_global.setdefault(u_m, []).append(pago)
                    elif tipo_res == 'FACTURA':
                        es_solo_ref = bool(res[2]) if len(res) >= 3 else False
                        for fila in filas_res:
                            if fila['uuid'].upper().strip() in _uuids_cancelados:
                                continue
                            _k = (fila['uuid'].upper().strip(),
                                  fila.get('sub_tipo', ''),
                                  fila.get('_idx_concepto', 0))
                            if _k in seen_uuid:
                                continue
                            seen_uuid.add(_k)
                            if es_solo_ref:
                                uuids_madre_solo_ref_global.add(fila['uuid'].upper().strip())
                                facturas_otro_anio_global.append(fila)
                            else:
                                uuids_madre_encontrados_global.add(fila['uuid'].upper().strip())
                                (notas_credito_raw_global
                                 if fila.get('es_nota_credito')
                                 else facturas_raw_global).append(fila)

            _hits, _new = _get_cache_counters()
            _pct_cache  = int(_hits * 100 / total) if total else 0
            print(f"  → Caché: {_hits:,} hits ({_pct_cache}%) | Nuevos: {_new:,} | "
                  f"Facturas: {len(facturas_raw_global):,} | "
                  f"NC: {len(notas_credito_raw_global):,} | "
                  f"REPs: {sum(len(v) for v in info_reps_global.values())}")

            # Flush batch de mtimes a DuckDB (un solo INSERT para todos los XMLs parseados)
            _flush_cache_mtime()

            # Sincronizar _mem_mtime con los nuevos mtimes del RFC recién procesado.
            # Necesario porque _mem_mtime_global se limpia al inicio de cada RFC
            # (liberar RAM) y _mem_mtime es el índice persistente de sesión.
            # Sin esto, el skip por mtime solo funciona para el primer RFC.
            _mem_mtime.update(_mem_mtime_global)

            # Guardar UUIDs vigentes (todos los sub_tipos)
            _uuids_vig_por_rfc[rfc_cliente] = {k[0] for k in seen_uuid}

            # ── Construir meses_data para este RFC (v3) ───────────────────────
            # UUIDs vigentes por sub_tipo (para desglosar por mes en el TXT)
            _uuids_por_subtipo = {'Emitidos': set(), 'Recibidos': set()}
            for _uuid_k, _st_k, _idx_k in seen_uuid:
                if _st_k in _uuids_por_subtipo:
                    _uuids_por_subtipo[_st_k].add(_uuid_k)

            _md_rfc = {}
            for _st_m, _meses_m in _args_por_mes.items():
                _md_rfc[_st_m] = {}
                for _am_m, _slot_m in _meses_m.items():
                    _can_este = _cancelados_por_mes.get(_am_m, {}).get('uuids', set())
                    # Para UUIDs vigentes por mes usamos intersección con el DF
                    # (se refinará después del procesamiento, aquí aproximamos con
                    # todos los del sub_tipo — el TXT sirve para skip, no para auditoría)
                    _vig_este = _uuids_por_subtipo.get(_st_m, set())
                    _md_rfc[_st_m][_am_m] = {
                        'huella':            _huellas_mes_actual[_st_m].get(_am_m, '0:0.0'),
                        'n_xmls':            len(_slot_m['rutas']),
                        'uuids_vigentes':    _vig_este,
                        'uuids_cancelados':  _can_este,
                        'carpeta_origen':    _slot_m['carpeta_origen'],
                        'carpeta_cancelados': _cancelados_por_mes.get(_am_m, {}).get('carpeta_can', ''),
                    }
            _meses_data_por_rfc[rfc_cliente] = _md_rfc

            # ── Segunda pasada en memoria (igual que antes) ───────────────────
            for anio_filtro in anios_lista:
                if len(anios_lista) > 1:
                    print(f"  → Año {anio_filtro}")

                resultados_por_subtipo = {}
                for sub_tipo in ('Emitidos', 'Recibidos'):
                    facturas_sub = [f for f in facturas_raw_global
                                    if f['sub_tipo'] == sub_tipo
                                    and f.get('anio_filtro') == anio_filtro]
                    notas_sub = [n for n in notas_credito_raw_global
                                 if n['sub_tipo'] == sub_tipo
                                 and n.get('anio_filtro') == anio_filtro]

                    info_reps_sub = {}
                    anio_siguiente = str(int(anio_filtro) + 1)
                    for uuid_m, pagos in info_reps_global.items():
                        vistos = set()
                        dedup  = []
                        for p in pagos:
                            if p.get('_origen_rep') != sub_tipo:
                                continue
                            f_pago    = p.get('fecha_pago', '')
                            anio_pago = f_pago[:4] if f_pago else ''
                            if anio_pago != anio_filtro and anio_pago != anio_siguiente:
                                continue
                            rep_key = (p.get('uuid_rep', ''), uuid_m, p.get('fecha_pago', ''))
                            if rep_key in vistos:
                                continue
                            vistos.add(rep_key)
                            dedup.append(p)
                        if dedup:
                            info_reps_sub[uuid_m] = dedup

                    otro_anio_idx = {}
                    for fila in facturas_otro_anio_global:
                        if fila.get('anio_filtro') == anio_filtro:
                            continue
                        _k = fila['uuid'].upper().strip()
                        otro_anio_idx.setdefault(_k, []).append(fila)

                    uuids_ya_en_sub = {f['uuid'].upper().strip() for f in facturas_sub}
                    for uuid_m in list(info_reps_sub.keys()):
                        if uuid_m not in uuids_ya_en_sub:
                            filas_otro = otro_anio_idx.get(uuid_m, [])
                            for fila_otro in filas_otro:
                                if fila_otro.get('sub_tipo') == sub_tipo:
                                    facturas_sub.append(fila_otro)
                            if filas_otro:
                                uuids_ya_en_sub.add(uuid_m)

                    if not facturas_sub and not notas_sub:
                        continue

                    # Evita usar un df_sub residual si el bloque de cálculo falta.
                    resultado = []
                    control_concepto = {}
                    ppd_sin_rep = []
                    rep_primera_uuid = set()   # (uuid_madre, uuid_rep) → ya se asignó cobrado en REP

                    # ── Pre-agrupación PUE: acumular totales por UUID ────────────────────
                    # Para facturas PUE con múltiples conceptos, las columnas del lado REP
                    # (COBRADO_MES, MONTO_TOTAL_PAGADO, B16_P, I16_P, etc.) deben reflejar el total
                    # de la factura completa, no solo el concepto de esa fila.
                    # Se acumulan en la primera fila del UUID y las demás van en cero.
                    pue_totales_uuid = {}   # uuid → dict con totales acumulados
                    pue_primera_uuid = {}   # uuid → True si ya se emitió la primera fila
                    for fila in facturas_sub:
                        if fila['metodo'] != 'PUE':
                            continue
                        uid = fila['uuid']
                        if uid not in pue_totales_uuid:
                            # FIX: el total de la factura lo tomamos del atributo Total del XML
                            # (total_f), que ya incluye SubTotal - Descuentos + Impuestos correctamente.
                            # Acumular brutos por concepto generaba errores de redondeo y descuentos
                            # mal aplicados cuando los conceptos mezclan tasas de IVA y descuentos.
                            pue_totales_uuid[uid] = {
                                'total_f_set': False,   # flag: solo asignamos total_f una vez
                                'cobrado': 0.0,          # = total_f - retenciones totales
                                'iva_ret': 0.0, 'isr_ret': 0.0,
                                'b16': 0.0, 'i16': 0.0, 'b08': 0.0, 'i08': 0.0,
                                'b00': 0.0, 'i00': 0.0, 'b_exento': 0.0,
                                'b_ieps': 0.0, 'ieps': 0.0,
                            }
                        t = pue_totales_uuid[uid]
                        i_ret = fila['IVA_RET_MADRE']
                        r_ret = fila['ISR_RET_MADRE']
                        # El Total del encabezado XML se asigna una sola vez (es el mismo para todos
                        # los conceptos de la misma factura). Las retenciones sí se acumulan concepto a concepto.
                        if not t['total_f_set']:
                            t['cobrado']    = fila['total_f']   # Total oficial del XML
                            t['total_f_set'] = True
                        t['iva_ret']  += i_ret
                        t['isr_ret']  += r_ret
                        t['b16']      += fila['BASE_16']
                        t['i16']      += fila['IVA_16']
                        t['b08']      += fila['BASE_08']
                        t['i08']      += fila['IVA_08']
                        t['b00']      += fila['BASE_00']
                        t['i00']      += fila['IVA_00']
                        t['b_no_objeto'] = t.get('b_no_objeto', 0) + fila['BASE_NO_OBJETO']
                        t['b_exento'] += fila['BASE_EXENTA']
                        t['b_ieps']   += fila['BASE_IEPS']
                        t['ieps']     += fila['IEPS_PRODUCTO']

                    # PROCESAR FACTURAS NORMALES
                    for fila in facturas_sub:
                        uuid = fila['uuid']
                        f_emision = fila['f_emision']
                        mes_emision = fila['mes_emision']
                        metodo = fila['metodo']
                        total_f = fila['total_f']
                        forma_pago_m = fila['forma_pago_m']
                        uso_madre = fila['uso_madre']
                        clave_ps = fila['clave_ps']
                        bruto_c = fila['bruto_c']
                        neto_c_m = fila['total_factura']
                        tras_ieps = fila['tras_ieps']
                        base_ieps_c = fila['base_ieps_c']
                
                        # Calcular proporción (solo para referencia)
                        if total_f > 0:
                            prop = (bruto_c - fila['IVA_RET_MADRE'] - fila['ISR_RET_MADRE']) / total_f
                        else:
                            prop = 0

                        datos_madre = {
                            "MADRE_RFC_E": fila['rfc_e'], "MADRE_NOM_E": fila['nom_e'],
                            "MADRE_REG_E": fila['reg_e'],
                            "MADRE_RFC_R": fila['rfc_r'], "MADRE_NOM_R": fila['nom_r'],
                            "MADRE_REG_R": fila['reg_r'],
                            "MADRE_USO_CFDI": uso_madre, "MADRE_UUID": uuid,
                            "MADRE_SERIE": fila.get('serie_madre', ''),
                            "MADRE_FOLIO": fila.get('folio_madre', ''),
                            "MADRE_EMISION": f_emision, "MADRE_AÑO_MES": f_emision[:7].replace('-', '/'), "MADRE_METODO": metodo,
                            "CODIGO_SAT": clave_ps,
                            "DESCRIPCION": fila['descripcion'],
                            "OBJETO_IMP_MADRE": fila['objeto_imp'],
                            "ESTADO_SAT_MADRE": "VIGENTE",
                            "TIPO_FLUJO": 'INGRESO' if sub_tipo == 'Emitidos' else 'GASTO',
                            "BASE_16_M": fila['BASE_16'], "IVA_16_M": fila['IVA_16'],
                            "BASE_08_M": fila['BASE_08'], "IVA_08_M": fila['IVA_08'],
                            "BASE_00_M": fila['BASE_00'], "IVA_00_M": fila['IVA_00'],
                            "BASE_IEPS_M": fila['BASE_IEPS'], "IEPS_PRODUCTO_M": fila['IEPS_PRODUCTO'],
                            "BASE_NO_OBJETO_M": fila['BASE_NO_OBJETO'],
                            "BASE_EXENTA_M": fila['BASE_EXENTA'],
                            "IVA_RET_MADRE": fila['IVA_RET_MADRE'],
                            "ISR_RET_MADRE": fila['ISR_RET_MADRE'],
                            "TOTAL_FACTURA_MADRE": neto_c_m,
                            "BASE_ISR_M": fila['BASE_ISR_M'],
                            "ALERTAS_CONCEPTOS_M": fila.get('alertas_conceptos', ''),  # ← nuevo
                        }

                        tiene_rep = uuid in info_reps_sub

                        # Caso 1: PUE sin REP
                        if metodo == "PUE" and not tiene_rep:
                            i_ret_m = fila['IVA_RET_MADRE']
                            r_ret_m = fila['ISR_RET_MADRE']
                            neto = bruto_c - i_ret_m - r_ret_m

                            ed, motivo = validar_deducibilidad(
                                forma_pago_m, neto, clave_ps, uso_madre,
                                metodo=metodo, anio_emision=f_emision[:4], anio_filtro=anio_filtro,
                                regimen_receptor=fila['reg_r'], sub_tipo=sub_tipo,
                                regimen_emisor=fila['reg_e'], rfc_receptor=fila['rfc_r']
                            )

                            # Primera fila del UUID → lleva los totales acumulados de toda la factura
                            # Filas siguientes del mismo UUID → cero en columnas REP (ya contabilizado)
                            es_primera = uuid not in pue_primera_uuid
                            pue_primera_uuid[uuid] = True
                            t = pue_totales_uuid.get(uuid, {})

                            # PUE: columnas _P = totales de TODA la factura (acumulados en t),
                            # solo en la PRIMERA fila del UUID. Las filas siguientes llevan cero
                            # para que el groupby no multiplique los importes por el nº de conceptos.
                            _b16_pue       = t.get('b16',   0.0) if es_primera else 0.0
                            _i16_pue       = t.get('i16',   0.0) if es_primera else 0.0
                            _b08_pue       = t.get('b08',   0.0) if es_primera else 0.0
                            _i08_pue       = t.get('i08',   0.0) if es_primera else 0.0
                            _b00_pue       = t.get('b00',   0.0) if es_primera else 0.0
                            _i00_pue       = t.get('i00',   0.0) if es_primera else 0.0
                            _bnoobj_pue    = t.get('b_no_objeto', 0.0) if es_primera else 0.0
                            _bexento_pue   = t.get('b_exento', 0.0) if es_primera else 0.0
                            _ivaret_pue    = t.get('iva_ret', 0.0) if es_primera else 0.0
                            _isrret_pue    = t.get('isr_ret', 0.0) if es_primera else 0.0
                            _ieps_pue      = t.get('ieps',  0.0) if es_primera else 0.0
                            _bieps_pue     = t.get('b_ieps', 0.0) if es_primera else 0.0
                            _cobrado_total = t.get('cobrado', neto_c_m) if es_primera else 0.0

                            # PUE: columnas _P = espejo exacto de _M (la factura ES el pago)
                            resultado.append({
                                **datos_madre,
                                '_MES_KEY': mes_emision,
                                '_ES_NC': False,
                                "REP_UUID": "PUE",
                                "REP_FECHA_PAGO": f_emision[:10],
                                "METODO_COBRO": metodo,
                                "AÑO_MES_COBRO": anio_mes_cobro(f_emision[:10]),
                                "FORMA_PAGO": FORMAS_PAGO_MAP.get(forma_pago_m, forma_pago_m),
                                "IEPS_COBRADO":      _ieps_pue,
                                "BASE_IEPS_COBRADO": _bieps_pue,
                                "B16_P":       _b16_pue,
                                "I16_P":       _i16_pue,
                                "B08_P":       _b08_pue,
                                "I08_P":       _i08_pue,
                                "B00_P":       _b00_pue,
                                "I00_P":       _i00_pue,
                                "B_NO_OBJ_P":  _bnoobj_pue,
                                "B_EXENTO_P":  _bexento_pue,
                                "IVA_RET_P":   _ivaret_pue,
                                "ISR_RET_P":   _isrret_pue,
                                "MONTO_TOTAL_PAGADO": _cobrado_total,
                                "BASE_ISR": round(_cobrado_total - _i16_pue - _i08_pue + _ivaret_pue + _isrret_pue, 6),
                                "ESTADO_FLUJO": "ACUMULABLE",
                                "ESTADO_DEDUCIBILIDAD": ed,
                                "MOTIVO_ESTADO": motivo,
                                "ALERTA_REP": "",
                            })

                        # Caso 2: PPD con REP — también cubre PUE con REP (error del emisor)
                        # Si una factura PUE tiene complemento de pago, se trata como PPD:
                        # el REP es la fuente oficial de montos cobrados.
                        elif tiene_rep:
                            # FIX: igual que PUE, el COBRADO_MES del REP no debe multiplicarse
                            # por el número de conceptos de la factura madre.
                            # Usamos un flag por (uuid_madre, uuid_rep, fecha_pago) para que solo
                            # la PRIMERA fila de cada par madre+pago lleve los montos del REP.
                            # Se incluye fecha_pago porque un mismo REP puede tener dos pagos
                            # distintos a la misma madre en fechas diferentes (parcialidades
                            # cruzadas entre meses). Sin fecha_pago el segundo pago quedaba en cero.
                            #
                            # FIX MULTI-REP: cuando una misma madre tiene N REPs (ej: gasolinera
                            # con dos REPs distintos en la misma fecha), los campos numéricos _M
                            # de la madre (BASE_16_M, IVA_16_M, TOTAL_FACTURA_MADRE, etc.) solo
                            # deben aparecer en la primera iteración del loop REP. En los REPs
                            # siguientes se ponen en cero para evitar que el groupby los sume N veces.
                            _CAMPOS_NUM_MADRE = frozenset((
                                "BASE_16_M", "IVA_16_M", "BASE_08_M", "IVA_08_M",
                                "BASE_00_M", "IVA_00_M", "BASE_IEPS_M", "IEPS_PRODUCTO_M",
                                "BASE_NO_OBJETO_M", "BASE_EXENTA_M",
                                "IVA_RET_MADRE", "ISR_RET_MADRE", "TOTAL_FACTURA_MADRE", "BASE_ISR_M",
                            ))
                            datos_madre_sin_num = {
                                k: (0.0 if k in _CAMPOS_NUM_MADRE else v)
                                for k, v in datos_madre.items()
                            }
                            for p_idx, p in enumerate(info_reps_sub[uuid]):
                                mes_hoja = p.get('mes_pago', mes_emision)
                                uuid_rep = p.get('uuid_rep', '')
                                rep_key  = (uuid, uuid_rep, p.get('fecha_pago', ''))

                                # ¿Es la primera vez que procesamos este par madre+REP+fecha?
                                es_primera_rep = rep_key not in rep_primera_uuid
                                if es_primera_rep:
                                    rep_primera_uuid.add(rep_key)

                                # FIX MULTI-REP: los campos numéricos de la madre solo van
                                # en el primer REP (p_idx == 0). Los REPs adicionales de la
                                # misma madre llevan ceros en esos campos para que el groupby
                                # no los sume N veces y duplique el valor de la factura madre.
                                dm = datos_madre if p_idx == 0 else datos_madre_sin_num

                                # Usar valores DIRECTOS del REP (sin multiplicar por prop)
                                b16_p = p.get('B16_P', 0)
                                i16_p = p.get('I16_P', 0)
                                b08_p = p.get('B08_P', 0)
                                i08_p = p.get('I08_P', 0)
                                b00_p = p.get('B00_P', 0)
                                i00_p = p.get('I00_P', 0)
                                bieps_p = p.get('BIEPS_P', 0)
                                iieps_p = p.get('IEPS_P', 0)
                                b_ex_p = p.get('B_EXENTO_P', 0)
                                i_ret_p = p.get('IVA_RET_P', 0)
                                r_ret_p = p.get('ISR_RET_P', 0)
                        
                                # MONTO_TOTAL_PAGADO = bases + impuestos - retenciones
                                # NOTA IEPS: cuando hay bases IVA, la base IVA ya incluye el
                                # importe IEPS → NO sumar BIEPS_P por separado (doble conteo).
                                b_no_obj_p2  = p.get('B_NO_OBJ_P', 0)
                                iva_bases_p2 = b16_p + b08_p + b00_p + b_ex_p + b_no_obj_p2
                                iva_imp_p2   = i16_p + i08_p + i00_p
                                if iva_bases_p2 > 0:
                                    neto_p = iva_bases_p2 + iva_imp_p2 - i_ret_p - r_ret_p
                                else:
                                    neto_p = bieps_p + iieps_p - i_ret_p - r_ret_p
                        
                                # COBRADO_MES solo en la primera fila del par madre+REP
                                cobrado_p = (p['monto_bruto_dr'] - i_ret_p - r_ret_p) if es_primera_rep else 0.0

                                # DIF_CUADRE_P = ImpPagado − (bases+impuestos-retenciones)
                                monto_imp_pagado_rep = p.get('monto_neto_dr', 0)
                        
                                ed, motivo = validar_deducibilidad(
                                    p['forma_p_code'], neto_p, clave_ps, uso_madre,
                                    metodo=metodo, anio_emision=f_emision[:4], anio_filtro=anio_filtro,
                                    regimen_receptor=fila['reg_r'], sub_tipo=sub_tipo,
                                    regimen_emisor=fila['reg_e'], rfc_receptor=fila['rfc_r']
                                )
                        
                                resultado.append({
                                    **dm,   # FIX MULTI-REP: dm lleva numéricos _M en cero para REPs adicionales
                                    '_MES_KEY': mes_hoja,
                                    '_ES_NC': False,
                                    "REP_UUID": p['uuid_rep'],
                                    "REP_FECHA_PAGO": p['fecha_pago'],
                                    "METODO_COBRO": "PUE-REP" if metodo == "PUE" else metodo,
                                    "AÑO_MES_COBRO": anio_mes_cobro(p['fecha_pago']),
                                    "FORMA_PAGO": p['forma_p'],
                                    # FIX: solo la primera fila del par (madre+REP) lleva los montos.
                                    # Las filas siguientes (otros conceptos de la misma madre)
                                    # van en cero para no duplicar el cobro.
                                    "IEPS_COBRADO":       iieps_p  if es_primera_rep else 0.0,
                                    "BASE_IEPS_COBRADO":  bieps_p  if es_primera_rep else 0.0,
                                    "B16_P":   b16_p   if es_primera_rep else 0.0,
                                    "I16_P":   i16_p   if es_primera_rep else 0.0,
                                    "B08_P":   b08_p   if es_primera_rep else 0.0,
                                    "I08_P":   i08_p   if es_primera_rep else 0.0,
                                    "B00_P":   b00_p   if es_primera_rep else 0.0,
                                    "I00_P":   i00_p   if es_primera_rep else 0.0,
                                    "B_NO_OBJ_P":  p.get('B_NO_OBJ_P', 0) if es_primera_rep else 0.0,
                                    "B_EXENTO_P":  b_ex_p  if es_primera_rep else 0.0,
                                    "IVA_RET_P":   i_ret_p if es_primera_rep else 0.0,
                                    "ISR_RET_P":   r_ret_p if es_primera_rep else 0.0,
                                    # FIX MONTO: usar ImpPagado oficial SAT como MONTO_TOTAL_PAGADO.
                                    # neto_p puede diferir cuando el REP trae IEPS embebido en
                                    # BaseDR del IVA sin desglosar TrasladoDR de IEPS por separado.
                                    "MONTO_TOTAL_PAGADO":  p.get('monto_neto_dr', neto_p) if es_primera_rep else 0.0,
                                    "BASE_ISR": round(p.get('monto_neto_dr', neto_p) - i16_p - i08_p + i_ret_p + r_ret_p, 6) if es_primera_rep else 0.0,
                                    **{k: v for k, v in p.items() if k.startswith('REP_') and k not in ('IVA_RET_P', 'ISR_RET_P', 'mes_pago')},
                                    "ESTADO_FLUJO": "ACUMULABLE",
                                    "ESTADO_DEDUCIBILIDAD": ed,
                                    "MOTIVO_ESTADO": motivo,
                                    "ALERTA_REP": (
                                        "⚠️ IVA estimado al 16%: el REP no incluye nodos TrasladoDR — "
                                        "verificar con el emisor y solicitar REP corregido"
                                        if p.get('_fallback_16')
                                        else (
                                            "⚠️ Factura PUE con complemento de pago: error del emisor — "
                                            "el pago ya estaba incluido en la factura; el REP es redundante. "
                                            "Solicitar cancelación del REP o aclaración al emisor."
                                            + (" | FechaPago anterior a emisión de factura: revisar fechas."
                                               if p.get('fecha_pago', '') < f_emision[:10] else "")
                                        ) if metodo == "PUE"
                                        else (
                                            "⚠️ FechaPago anterior a emisión de factura: revisar fechas con el emisor."
                                            if p.get('fecha_pago', '') < f_emision[:10] else ""
                                        )
                                    ),
                                })

                        # Caso 3: PPD sin REP
                        elif metodo == "PPD" and not tiene_rep:
                            ppd_sin_rep.append(uuid)
                            resultado.append({
                                **datos_madre,
                                '_MES_KEY': mes_emision,
                                '_ES_NC': False,
                                "REP_UUID": "SIN PAGO",
                                "REP_FECHA_PAGO": "N/A",
                                "METODO_COBRO": metodo,
                                "AÑO_MES_COBRO": "",
                                "FORMA_PAGO": "PENDIENTE",
                                "IEPS_COBRADO": 0,
                                "BASE_IEPS_COBRADO": 0,
                                "B16_P": 0, "I16_P": 0, "B08_P": 0, "I08_P": 0,
                                "B00_P": 0, "I00_P": 0, "B_NO_OBJ_P": 0, "B_EXENTO_P": 0,
                                "IVA_RET_P": 0, "ISR_RET_P": 0,
                                "MONTO_TOTAL_PAGADO": 0,
                                "BASE_ISR": 0,
                                "ESTADO_FLUJO": "PENDIENTE",
                                "ESTADO_DEDUCIBILIDAD": "N/A",
                                "MOTIVO_ESTADO": "PPD sin cobro en el ejercicio",
                                "ALERTA_REP": "",
                            })

                    # PROCESAR NOTAS DE CRÉDITO
                    for fila in notas_sub:
                        uuid_nc = fila['uuid']
                        f_emision = fila['f_emision']
                        mes_emision = fila['mes_emision']
                        total_f = fila['total_f']
                        uso_madre = fila['uso_madre']
                        clave_ps = fila['clave_ps']
                        bruto_c = fila['bruto_c']
                
                        # uuids_relacionados se guarda como string 'UUID1 | UUID2'
                        # no como lista — parsear correctamente antes de indexar
                        _uuids_rel_raw = fila.get('uuids_relacionados', '')
                        if isinstance(_uuids_rel_raw, list):
                            uuids_rel = _uuids_rel_raw
                        else:
                            uuids_rel = [u.strip() for u in str(_uuids_rel_raw).split('|') if u.strip()]
                        uuid_madre = uuids_rel[0] if uuids_rel else "NO IDENTIFICADA"

                        signo = -1

                        i_ret_nc = fila['IVA_RET_MADRE']
                        r_ret_nc = fila['ISR_RET_MADRE']
                
                        b16 = fila['BASE_16'] * signo
                        i16 = fila['IVA_16'] * signo
                        b08 = fila['BASE_08'] * signo
                        i08 = fila['IVA_08'] * signo
                        b00 = fila['BASE_00'] * signo
                        i00 = fila['IVA_00'] * signo
                        b_ex = fila['BASE_EXENTA'] * signo
                        bieps = fila['BASE_IEPS'] * signo
                        iieps = fila['IEPS_PRODUCTO'] * signo
                        iva_ret_neg = i_ret_nc * signo
                        isr_ret_neg = r_ret_nc * signo
                
                        bases_total = b16 + b08 + b00 + bieps + b_ex
                        iva_total = i16 + i08 + i00 + iieps
                        neto_nc = bases_total + iva_total - iva_ret_neg - isr_ret_neg
                        cobrado_nc = bruto_c * signo - iva_ret_neg - isr_ret_neg

                        # ── FIX 1: Validar deducibilidad real de la NC ───────────────
                        # La NC hereda el UsoCFDI de la factura que cancela.
                        # Si esa factura era S01, I01-I08, CP01, etc., la NC tampoco
                        # es deducible. Se valida igual que una factura normal.
                        ed_nc, motivo_nc = validar_deducibilidad(
                            forma_pago       = fila.get('forma_pago_m', ''),
                            monto            = abs(neto_nc),
                            clave            = clave_ps,
                            uso_cfdi         = uso_madre,
                            metodo           = fila.get('metodo', ''),
                            anio_emision     = f_emision[:4],
                            anio_filtro      = anio_filtro,
                            regimen_receptor = fila['reg_r'],
                            sub_tipo         = sub_tipo,
                            regimen_emisor   = fila['reg_e'],
                            rfc_receptor     = fila['rfc_r'],
                            tipo_comprobante = 'E',   # nota de crédito = TipoDeComprobante E
                        )
                        # Prefijamos el motivo para que quede claro que es NC
                        motivo_nc = f"Nota de Crédito — cancela {uuid_madre} | {motivo_nc}"

                        # ── FIX 2: Alertas de conceptos + ObjetoImp ──────────────────
                        # Propagar las alertas del análisis de conceptos de la NC.
                        # Adicionalmente marcar si algún concepto es ObjetoImp=01
                        alertas_nc = fila.get('alertas_conceptos', '')
                        objeto_imp_val = str(fila.get('objeto_imp') or '').strip()
                        if objeto_imp_val.startswith('01'):
                            alerta_obj = (
                                "OBJETO IMP 01 — No objeto de impuesto: "
                                "este concepto no genera IVA ni retenciones; "
                                "verificar que la devolución/descuento corresponda "
                                "a un concepto efectivamente exento según LIVA"
                            )
                            alertas_nc = f"{alerta_obj} | {alertas_nc}" if alertas_nc else alerta_obj

                        resultado.append({
                            "MADRE_RFC_E": fila['rfc_e'], "MADRE_NOM_E": fila['nom_e'],
                            "MADRE_REG_E": fila['reg_e'],
                            "MADRE_RFC_R": fila['rfc_r'], "MADRE_NOM_R": fila['nom_r'],
                            "MADRE_REG_R": fila['reg_r'],
                            "MADRE_USO_CFDI": uso_madre,
                            "MADRE_UUID": uuid_nc,
                            "MADRE_SERIE": fila.get('serie_madre', ''),
                            "MADRE_FOLIO": fila.get('folio_madre', ''),
                            "MADRE_EMISION": f_emision,
                            "MADRE_AÑO_MES": f_emision[:7].replace('-', '/'),
                            "MADRE_METODO": fila['metodo'],
                            "CODIGO_SAT": clave_ps,
                            "DESCRIPCION": fila['descripcion'],
                            "OBJETO_IMP_MADRE": fila['objeto_imp'],
                            "ESTADO_SAT_MADRE": "VIGENTE",
                            "TIPO_FLUJO": 'NOTA_CREDITO_EMITIDA' if sub_tipo == 'Emitidos' else 'NOTA_CREDITO_RECIBIDA',
                            "BASE_16_M": b16, "IVA_16_M": i16,
                            "BASE_08_M": b08, "IVA_08_M": i08,
                            "BASE_00_M": b00, "IVA_00_M": i00,
                            "BASE_IEPS_M": bieps, "IEPS_PRODUCTO_M": iieps,
                            "BASE_EXENTA_M": b_ex,
                            "IVA_RET_MADRE": iva_ret_neg,
                            "ISR_RET_MADRE": isr_ret_neg,
                            "TOTAL_FACTURA_MADRE": fila['total_factura'] * signo,
                            "BASE_ISR_M": fila['BASE_ISR_M'] * signo,
                            "ALERTAS_CONCEPTOS_M": alertas_nc,          # ← FIX 2
                            '_MES_KEY': mes_emision,
                            '_ES_NC': True,
                            "REP_UUID": "NOTA_CREDITO",
                            "NC_UUID_FACTURA_REL": uuid_madre,
                            "REP_FECHA_PAGO": f_emision[:10],
                            "METODO_COBRO": fila.get('metodo', ''),
                            "AÑO_MES_COBRO": anio_mes_cobro(f_emision[:10]),
                            "FORMA_PAGO": "NOTA DE CRÉDITO",
                            "IEPS_COBRADO": iieps,
                            "BASE_IEPS_COBRADO": bieps,
                            "B16_P": b16, "I16_P": i16,
                            "B08_P": b08, "I08_P": i08,
                            "B00_P": b00, "I00_P": i00,
                            "B_NO_OBJ_P": fila['BASE_NO_OBJETO'] * signo,
                            "B_EXENTO_P": b_ex,
                            "IVA_RET_P": iva_ret_neg,
                            "ISR_RET_P": isr_ret_neg,
                            "MONTO_TOTAL_PAGADO": neto_nc,
                            "BASE_ISR": round(neto_nc - i16 - i08 + iva_ret_neg + isr_ret_neg, 6),
                            "ESTADO_FLUJO": "NOTA DE CRÉDITO",
                            "ESTADO_DEDUCIBILIDAD": ed_nc,              # ← FIX 1
                            "MOTIVO_ESTADO": motivo_nc,                 # ← FIX 1
                            "ALERTA_REP": "",
                        })

                    # PROCESAR REPs HUÉRFANOS (madres no encontradas)
                    huerfanos_count = 0
                    for uuid_m, pagos_list in info_reps_sub.items():
                        if uuid_m in uuids_madre_encontrados_global or uuid_m in uuids_madre_solo_ref_global:
                            continue
                        huerfanos_count += 1
                        _madre_cancelada = uuid_m in _uuids_cancelados
                        for p in pagos_list:
                            i_ret_p = p.get('IVA_RET_P', 0)
                            r_ret_p = p.get('ISR_RET_P', 0)
                    
                            b16_p = p.get('B16_P', 0)
                            i16_p = p.get('I16_P', 0)
                            b08_p = p.get('B08_P', 0)
                            i08_p = p.get('I08_P', 0)
                            b00_p = p.get('B00_P', 0)
                            i00_p = p.get('I00_P', 0)
                            bieps_p = p.get('BIEPS_P', 0)
                            iieps_p = p.get('IEPS_P', 0)
                            b_ex_p = p.get('B_EXENTO_P', 0)
                    
                            bases_p = b16_p + b08_p + b00_p + bieps_p + b_ex_p
                            iva_p = i16_p + i08_p + i00_p + iieps_p
                            neto_p = bases_p + iva_p - i_ret_p - r_ret_p
                    
                            cobrado_p = p['monto_bruto_dr'] - i_ret_p - r_ret_p

                            # ── Validar deducibilidad del REP huérfano ──────────────────
                            _hue_fecha = p.get('fecha_pago', '')
                            # El UsoCFDI del REP siempre es CP01 (uso del complemento de pago)
                            # — no corresponde a la factura madre, NO se pasa a validar_deducibilidad
                            _uso_hue = p.get('REP_USO_CFDI', '')
                            if _uso_hue in ('CP01', 'P01', 'S01'):
                                _uso_hue = None   # evitar falso NO DEDUCIBLE por uso del REP
                            edo_ded_hue, motivo_hue = validar_deducibilidad(
                                forma_pago       = p.get('forma_p_code', p.get('forma_p', '')),
                                monto            = p.get('monto_bruto_dr', 0),
                                clave            = None,
                                uso_cfdi         = _uso_hue,
                                metodo           = 'PPD',
                                anio_emision     = _hue_fecha[:4] if _hue_fecha else None,
                                anio_filtro      = anio_filtro,
                                regimen_receptor = p.get('REP_REG_R', ''),
                                sub_tipo         = sub_tipo,
                                regimen_emisor   = p.get('REP_REG_E', ''),
                                rfc_receptor     = p.get('REP_RFC_R', ''),
                                tipo_comprobante = 'I',
                            )
                            if _madre_cancelada:
                                edo_ded_hue = 'REVISIÓN'
                                motivo_hue  = 'REVISIÓN — Factura madre cancelada: verificar si el REP fue aplicado correctamente y si procede aclaración ante el emisor'
                            elif edo_ded_hue == 'DEDUCIBLE':
                                motivo_hue = 'REP sin factura madre — cumple requisitos fiscales del pago'
                            elif edo_ded_hue == 'REVISIÓN':
                                motivo_hue = f'REP sin factura madre | {motivo_hue}'

                            resultado.append({
                                '_MES_KEY': p.get('mes_pago', '00'),
                                '_ES_NC': False,
                                "MADRE_UUID": uuid_m,
                                "MADRE_SERIE": '',
                                "MADRE_FOLIO": '',
                                "MADRE_RFC_E": p.get('REP_RFC_E', ''),
                                "MADRE_NOM_E": p.get('REP_NOM_E', ''),
                                "MADRE_REG_E": p.get('REP_REG_E', ''),
                                "MADRE_RFC_R": p.get('REP_RFC_R', ''),
                                "MADRE_NOM_R": p.get('REP_NOM_R', ''),
                                "MADRE_REG_R": p.get('REP_REG_R', ''),
                                "MADRE_USO_CFDI": p.get('REP_USO_CFDI', ''),
                                "MADRE_EMISION": '',
                                "MADRE_AÑO_MES": '',
                                "MADRE_METODO": 'PPD',
                                "TIPO_FLUJO": 'INGRESO' if sub_tipo == 'Emitidos' else 'GASTO',
                                "DESCRIPCION": 'FACTURA MADRE NO ENCONTRADA',
                                "ESTADO_SAT_MADRE": 'CANCELADO' if _madre_cancelada else 'DESCONOCIDO',
                                "TOTAL_FACTURA_MADRE": p.get('monto_neto_dr', 0),
                                "REP_UUID": p['uuid_rep'],
                                "REP_FECHA_PAGO": p['fecha_pago'],
                                "METODO_COBRO": "PPD",
                                "AÑO_MES_COBRO": anio_mes_cobro(p['fecha_pago']),
                                "FORMA_PAGO": p['forma_p'],
                                "IEPS_COBRADO": p.get('IEPS_P', 0),
                                "BASE_IEPS_COBRADO": p.get('BIEPS_P', 0),
                                "B16_P": b16_p, "I16_P": i16_p,
                                "B08_P": b08_p, "I08_P": i08_p,
                                "B00_P": b00_p, "I00_P": i00_p,
                                "B_NO_OBJ_P": p.get('B_NO_OBJ_P', 0),
                                "B_EXENTO_P": b_ex_p,
                                "IVA_RET_P": i_ret_p,
                                "ISR_RET_P": r_ret_p,
                                "MONTO_TOTAL_PAGADO": neto_p,
                                # Campos _M requeridos por Consolidado — se toman del REP
                                "BASE_16_M": b16_p, "IVA_16_M": i16_p,
                                "BASE_08_M": b08_p, "IVA_08_M": i08_p,
                                "BASE_00_M": b00_p, "IVA_00_M": i00_p,
                                "BASE_IEPS_M": bieps_p, "IEPS_PRODUCTO_M": iieps_p,
                                "BASE_NO_OBJETO_M": p.get('B_NO_OBJ_P', 0),
                                "BASE_EXENTA_M": b_ex_p,
                                "IVA_RET_MADRE": i_ret_p,
                                "ISR_RET_MADRE": r_ret_p,
                                "BASE_ISR_M": round(bases_p - i16_p - i08_p + i_ret_p + r_ret_p, 6),
                                "BASE_ISR": round(p.get('monto_neto_dr', 0) - p.get('I16_P', 0) - p.get('I08_P', 0) + p.get('IVA_RET_P', 0) + p.get('ISR_RET_P', 0), 6),
                                "OBJETO_IMP_MADRE": '',
                                "CODIGO_SAT": '',
                                "ALERTAS_CONCEPTOS_M": '',
                                "ESTADO_FLUJO": 'HUÉRFANO',
                                "ESTADO_DEDUCIBILIDAD": edo_ded_hue,
                                "MOTIVO_ESTADO": motivo_hue,
                                "ALERTA_REP": (
                                    "⚠️ IVA estimado al 16%: el REP no incluye nodos TrasladoDR — "
                                    "verificar con el emisor y solicitar REP corregido"
                                    if p.get('_fallback_16') else ""
                                ),
                                **{k: v for k, v in p.items() if k.startswith('REP_') and k not in ('IVA_RET_P', 'ISR_RET_P', 'mes_pago')},
                            })

                    if huerfanos_count:
                        print(f"  ⚠️  REPs huérfanos: {huerfanos_count}")
            
                    if ppd_sin_rep:
                        print(f"  ⚠️  PPD sin cobro: {len(ppd_sin_rep)}")

                    # Guardar resultado de este sub_tipo para exportar al final en un solo archivo
                    if resultado:
                        df_sub = pd.DataFrame(resultado)
                        for col in COLS_NUM:
                            if col not in df_sub.columns:
                                df_sub[col] = 0.0
                        df_sub[COLS_NUM] = df_sub[COLS_NUM].fillna(0.0)

                        # ── Columnas descriptivas de régimen y uso CFDI ───────────────────────
                        # DESC_REGIMEN: en Emitidos → régimen del EMISOR (tú)
                        #               en Recibidos → régimen del RECEPTOR (tú) para validar compatibilidad con UsoCFDI
                        col_reg = 'MADRE_REG_E' if sub_tipo == 'Emitidos' else 'MADRE_REG_R'
                        if col_reg in df_sub.columns:
                            df_sub['DESC_REGIMEN_E'] = df_sub[col_reg].fillna('').map(fmt_regimen)
                        else:
                            df_sub['DESC_REGIMEN_E'] = ''

                        if 'MADRE_USO_CFDI' in df_sub.columns:
                            df_sub['DESC_USO_CFDI'] = df_sub['MADRE_USO_CFDI'].fillna('').apply(
                                lambda u: f"{u} - {USO_CFDI_CATALOG[u]['desc']}" if u in USO_CFDI_CATALOG else u
                            )
                        else:
                            df_sub['DESC_USO_CFDI'] = ''

                        # ── ESTADO_PAGO_MADRE — vectorizado con numpy.select (~4x vs .apply()) ──
                        # MADRE+REP     → factura PPD con complemento de pago vinculado
                        # SOLO MADRE    → factura PUE pagada de contado (sin REP)
                        # MADRE PENDIENTE → factura PPD sin complemento de pago aún
                        # NOTA DE CRÉDITO → ajuste / devolución
                        # HUÉRFANO      → REP sin factura madre identificada
                        _rep_s    = df_sub['REP_UUID'].fillna('').astype(str).str.strip()
                        _metodo_s = df_sub['MADRE_METODO'].fillna('').astype(str).str.upper()
                        _flujo_s  = df_sub['TIPO_FLUJO'].fillna('').astype(str).str.upper()
                        _rep_real = (
                            _rep_s.ne('') &
                            ~_rep_s.isin(('SIN PAGO', 'PUE', 'NOTA_CREDITO', 'HUERFANO'))
                        )
                        df_sub['ESTADO_PAGO_MADRE'] = np.select(
                            [
                                _flujo_s.str.contains('NOTA_CREDITO', na=False),
                                _flujo_s.eq('HUÉRFANO') | _rep_s.eq('HUERFANO'),
                                _rep_real,
                                _rep_s.eq('PUE') | _metodo_s.eq('PUE'),
                                _rep_s.eq('SIN PAGO'),
                            ],
                            [
                                'NOTA DE CRÉDITO',
                                'HUÉRFANO',
                                'MADRE + REP — cobrado',
                                'SOLO MADRE — PUE (contado)',
                                'MADRE PENDIENTE — sin REP',
                            ],
                            default='INDETERMINADO'
                        )

                        # ── MATERIALIDAD_SAT — vectorizado con numpy.select (~15x vs .apply()) ──
                        # Basado en criterios SAT Art. 69-B CFF, RMF 2026 R.2.9.15-2.9.20
                        # y ACDO-SA1-HCT-101221/342.P.DIR. Misma lógica que la función row-by-row
                        # anterior, reescrita con operaciones pandas/numpy sobre columnas completas.
                        #
                        # Valores de referencia 2026 (sin cambios):
                        #   UMA anual $42,794.64 | 5 UMAs = $213,973.20 | límite efectivo $2,000
                        _uso_v   = df_sub['MADRE_USO_CFDI'].fillna('').astype(str)
                        _monto_v = pd.to_numeric(df_sub['TOTAL_FACTURA_MADRE'], errors='coerce').fillna(0)
                        _forma_v = df_sub['FORMA_PAGO'].fillna('').astype(str)
                        _edo_v   = df_sub['ESTADO_DEDUCIBILIDAD'].fillna('').astype(str)
                        _met_v   = df_sub['MADRE_METODO'].fillna('').astype(str)
                        _desc_v  = df_sub['DESCRIPCION'].fillna('').astype(str).str.upper()
                        _sat_v   = df_sub['ESTADO_SAT_MADRE'].fillna('').astype(str)
                        _cp_v    = df_sub['CODIGO_SAT'].fillna('').astype(str).str.strip()
                        _rep_v2  = df_sub['REP_UUID'].fillna('').astype(str)

                        # ── flags booleanos calculados vectorialmente ──────────────────
                        # Huérfanos tienen ESTADO_SAT_MADRE='DESCONOCIDO' pero NO son cancelados —
                        # su deducibilidad ya fue calculada por validar_deducibilidad(); excluirlos aquí
                        _es_huerfano  = _flujo_s.str.contains('HUÉRFANO', na=False) | _flujo_s.str.contains('HUERFANO', na=False)
                        _cancelado    = _sat_v.isin(('CANCELADO', 'DESCONOCIDO')) & ~_es_huerfano
                        _efos         = (_sat_v.str.upper().str.contains('EFOS|LISTA_NEGRA', na=False) |
                                         _sat_v.str.contains('69-B', na=False))
                        _no_deducible = _edo_v.eq('NO DEDUCIBLE')
                        _efectivo     = _forma_v.str.startswith('01') | _forma_v.eq('01')
                        _inversion    = _uso_v.str.startswith('I0')
                        _ded_pers     = _uso_v.str.startswith('D') & (_uso_v.str.len() == 3)
                        _ppd_sin_rep  = _met_v.eq('PPD') & _rep_v2.eq('SIN PAGO')
                        _compensacion = (_forma_v.str.endswith('17') |
                                         _forma_v.str.contains('17-Compensaci', na=False))
                        _novacion     = (_forma_v.str.endswith('23') |
                                         _forma_v.str.contains('23-Novaci', na=False))
                        _consignacion = (_forma_v.str.endswith('22') |
                                         _forma_v.str.contains('22-Consignaci', na=False))
                        _cheque       = _forma_v.str.contains('02-Cheque', na=False) | _forma_v.eq('02')
                        _tdc          = (_forma_v.str.contains('04-T.Cr', na=False) | _forma_v.eq('04'))
                        _generico_vago = (_uso_v.isin(('G01','G02','G03')) &
                                          (_desc_v.str.len() < 20) & (_monto_v > 50_000))

                        # Servicios por descripción (keywords)
                        _serv_kw = ('HONORARIOS','SERVICIO','ASESORIA','CONSULTORIA',
                                    'COMISION','CAPACITACION','PUBLICIDAD','MARKETING')
                        _servicio = pd.Series(
                            [any(k in d for k in _serv_kw) for d in _desc_v],
                            index=df_sub.index
                        )

                        # Sectores por prefijo de ClaveProdServ
                        _construccion = _cp_v.str.match(r'^72[1-9]')
                        _transporte   = _cp_v.str.match(r'^78[1-9]')
                        _prof_serv    = _cp_v.str.match(r'^80[1-9]')
                        _salud        = _cp_v.str.match(r'^(42[1-9]|85[1-9])')
                        _alimentos    = _cp_v.str.match(r'^50[1-9]')
                        _energia      = _cp_v.str.match(r'^(151|26[1-9])')
                        _tech         = _cp_v.str.startswith(('432','561'))
                        _agro         = _cp_v.str.match(
                            r'^(10[1-9]|11[01]|20[1-9]|21[01])'
                        )

                        # ── Mensajes con prefijo dinámico de ClaveProdServ ───────────
                        # np.select solo acepta strings estáticos, así que pre-calculamos
                        # los mensajes por sector que incluyen cp[:4] o cp[:3] con pandas,
                        # idénticos al f-string del original.
                        _cp4 = _cp_v.str[:4]
                        _cp3 = _cp_v.str[:3]
                        _msg_const_alto = ('ALTO RIESGO — Construcción >$200k: ClaveProd '
                                           + _cp4 + ' requiere bitácoras de obra, reportes fotográficos y contratos')
                        _msg_const_med  = 'RIESGO MEDIO — Construcción >$100k: conservar contratos y evidencia de obra'
                        _msg_trans      = ('RIESGO MEDIO — Transporte >$150k: ClaveProd '
                                           + _cp4 + ' requiere guías de envío, GPS y manifiestos')
                        _msg_prof_med   = 'RIESGO MEDIO — Servicios profesionales >$100k: conservar contratos y entregables'
                        _msg_prof_bajo  = 'RIESGO BAJO — Servicios profesionales >$50k: verificar descripción detallada'
                        _msg_salud_med  = ('RIESGO MEDIO — Sector salud >$80k: ClaveProd '
                                           + _cp4 + ' requiere registros de inventario y trazabilidad')
                        _msg_salud_bajo = 'RIESGO BAJO — Sector salud >$40k: conservar documentación sanitaria'
                        _msg_alim_med   = ('RIESGO MEDIO — Alimentos >$120k: ClaveProd '
                                           + _cp4 + ' requiere certificados de calidad')
                        _msg_alim_bajo  = 'RIESGO BAJO — Alimentos >$60k: conservar registros sanitarios'
                        _msg_ener_alto  = ('ALTO RIESGO — Sector energético >$300k: ClaveProd '
                                           + _cp3 + ' requiere documentación técnica y permisos CRE')
                        _msg_ener_med   = 'RIESGO MEDIO — Sector energético >$100k: conservar contratos de suministro'

                        # ── numpy.select: el PRIMERO que sea True gana ───────────────
                        # Orden: mayor prioridad arriba (igual que if/elif en el original)
                        _conds = [
                            # 1. Cancelado / desconocido (máxima prioridad)
                            _cancelado,
                            # 1b. EFOS / lista negra
                            _efos,
                            # 2. No deducible ya clasificado
                            _no_deducible,
                            # 3. Servicios (keywords) — mayor monto primero
                            _servicio & (_monto_v > 150_000),
                            _servicio & (_monto_v > 50_000),
                            # 4. Efectivo — mayor monto primero
                            _efectivo & (_monto_v > 50_000),
                            _efectivo & (_monto_v > 2_000),
                            # 5. Inversiones — mayor monto primero
                            _inversion & (_monto_v > 500_000),
                            _inversion & (_monto_v > 100_000),
                            # 6. Sectores económicos — mayor monto primero
                            _construccion & (_monto_v > 200_000),
                            _construccion & (_monto_v > 100_000),
                            _transporte   & (_monto_v > 150_000),
                            _prof_serv    & (_monto_v > 100_000),
                            _prof_serv    & (_monto_v > 50_000),
                            _salud        & (_monto_v > 80_000),
                            _salud        & (_monto_v > 40_000),
                            _alimentos    & (_monto_v > 120_000),
                            _alimentos    & (_monto_v > 60_000),
                            _energia      & (_monto_v > 300_000),
                            _energia      & (_monto_v > 100_000),
                            _tech         & (_monto_v > 150_000),
                            _agro         & (_monto_v > 200_000),
                            # 7. Formas de pago especiales
                            _compensacion & (_monto_v > 100_000),
                            _compensacion & (_monto_v > 0),
                            _novacion     & (_monto_v > 100_000),
                            _consignacion & (_monto_v > 200_000),
                            _cheque       & (_monto_v > 300_000),
                            _cheque       & (_monto_v > 100_000),
                            _tdc          & (_monto_v > 150_000),
                            # 8. Deducciones personales — mayor monto primero
                            _ded_pers & (_monto_v > 213_973),
                            _ded_pers & (_monto_v > 100_000),
                            # 9. Gasto genérico
                            _generico_vago,
                            # 10. Umbrales por monto — mayor primero
                            _monto_v > 2_000_000,
                            _monto_v > 1_000_000,
                            _monto_v > 500_000,
                            _monto_v > 300_000,
                            _monto_v > 150_000,
                            _monto_v > 100_000,
                            # 11. PPD sin cobro
                            _ppd_sin_rep,
                        ]
                        _choices = [
                            'ALTO RIESGO — CFDI cancelado o sin factura madre',
                            ('ALTO RIESGO — Emisor en lista Art. 69-B CFF: '
                             'NEW 2026: plazo 30 días naturales para reversar efectos (Art. 17-H Bis) '
                             'o se restringe CSD. Penal: 2-9 años (Art. 113 Bis). '
                             'Art. 29-A Bis: SAT puede declarar el CFDI falso directamente. '
                             'Documentar los 5 ejes R.2.9.19: activos, personal, infraestructura, '
                             'capacidad material y trazabilidad'),
                            'SIN EFECTO — ya clasificado como no deducible',
                            'ALTO RIESGO — Servicios >$150k requieren evidencia de materialidad (contratos, entregables, bitácoras)',
                            'RIESGO MEDIO — Servicios >$50k: conservar contrato, entregables y comprobantes de ejecución',
                            'ALTO RIESGO — Pago en efectivo >$50k: Art. 27 Fr. III LISR + posible Art. 69-B CFF',
                            'NO DEDUCIBLE — Efectivo >$2,000 Art. 27 Fr. III LISR',
                            'ALTO RIESGO — Inversión >$500k: verificar existencia física, pólizas de seguro y escrituras',
                            'RIESGO MEDIO — Activo fijo >$100k: conservar factura, número de serie y evidencia de uso',
                            _msg_const_alto,
                            _msg_const_med,
                            _msg_trans,
                            _msg_prof_med,
                            _msg_prof_bajo,
                            _msg_salud_med,
                            _msg_salud_bajo,
                            _msg_alim_med,
                            _msg_alim_bajo,
                            _msg_ener_alto,
                            _msg_ener_med,
                            'RIESGO MEDIO — Equipo tecnológico >$150k: verificar número de serie y factura del fabricante',
                            'RIESGO MEDIO — Sector agropecuario >$200k: conservar registros de producción y sanidad',
                            'ALTO RIESGO — Operación compensada >$100k: requiere contrato de compensación formal y acuse de CFDI',
                            'REVISAR — Operación compensada: verificar que exista contrato de compensación',
                            'ALTO RIESGO — Novación >$100k: requiere documento legal notariado',
                            'RIESGO MEDIO — Consignación >$200k: verificar contrato de consignación',
                            'RIESGO MEDIO — Pago con cheque >$300k: verificar endoso y cuenta bancaria',
                            'RIESGO BAJO — Pago con cheque >$100k: conservar copia del cheque',
                            'REVISAR — Pago con TDC >$150k: conservar estado de cuenta donde se refleje la operación',
                            'ALTO RIESGO — Deducción personal >$213,973.20 (excede tope de 5 UMAs 2026 = $42,794.64 × 5): verificar límite del 15% de ingresos (Art. 151 LISR)',
                            'RIESGO MEDIO — Deducción personal >$100k: asegurar que no exceda límites legales (5 UMAs = $213,973.20 en 2026, UMA anual $42,794.64)',
                            'REVISAR — Gasto genérico con descripción muy corta (>$50k): solicitar detalle de la operación',
                            'ALTO RIESGO — Monto >$2M: documentar con contratos formales, entregables detallados y flujo bancario completo',
                            'ALTO RIESGO — Monto >$1M: documentar con contratos, entregables y flujo bancario',
                            'RIESGO MEDIO — Monto >$500k: conservar evidencia robusta de la operación',
                            'RIESGO MEDIO — Monto >$300k: conservar evidencia de la operación (contratos, entregables, transferencias)',
                            'RIESGO BAJO — Monto >$150k: conservar soportes documentales básicos',
                            'RIESGO BAJO — Monto >$100k: conservar comprobantes y evidencia de pago',
                            'PENDIENTE — PPD sin REP: no acreditar hasta recibir complemento de pago',
                        ]
                        df_sub['MATERIALIDAD_SAT'] = np.select(_conds, _choices,
                                                                default='SIN OBSERVACIONES — Operación dentro de parámetros normales')

                        # ── CONCENTRACION_RFC: alerta por acumulado anual por proveedor ──────────
                        # No modifica ningún cálculo existente. Solo agrega una columna informativa
                        # que suma TOTAL_FACTURA_MADRE por RFC emisor (MADRE_RFC_E) en todo el dataset
                        # y etiqueta el nivel de concentración según umbrales SAT.
                        if 'MADRE_RFC_E' in df_sub.columns and 'TOTAL_FACTURA_MADRE' in df_sub.columns:
                            acum_por_rfc = (
                                df_sub.groupby('MADRE_RFC_E', sort=False)['TOTAL_FACTURA_MADRE']
                                .transform('sum')
                            )

                            # Vectorizado con numpy.select — misma lógica, sin .apply()
                            df_sub['CONCENTRACION_RFC'] = np.select(
                                [
                                    acum_por_rfc > 5_000_000,
                                    acum_por_rfc > 2_000_000,
                                    acum_por_rfc > 1_000_000,
                                ],
                                [
                                    'CONCENTRACIÓN ALTA — Acumulado anual >$5M con este proveedor: documentar contratos marco, flujo bancario completo y razón de negocios',
                                    'CONCENTRACIÓN MEDIA — Acumulado anual >$2M con este proveedor: verificar capacidad operativa y conservar evidencia de cada entrega',
                                    'CONCENTRACIÓN BAJA — Acumulado anual >$1M con este proveedor: conservar contratos y comprobantes de pago',
                                ],
                                default='SIN CONCENTRACIÓN — Acumulado anual dentro de parámetros normales'
                            )
                        else:
                            df_sub['CONCENTRACION_RFC'] = ''

                        # ── ALERTA_PAGOS_MULTIPLES ────────────────────────────────────────────────
                        # Marca filas cuya factura madre tiene MÁS DE UN pago en el REP
                        # (mismo MADRE_UUID con distintas fechas de pago).
                        # Implementación rápida: groupby una sola vez → dict → map (O(n) sin transform)
                        if 'MADRE_UUID' in df_sub.columns and 'REP_FECHA_PAGO' in df_sub.columns:
                            _cnt_map = (
                                df_sub.groupby('MADRE_UUID', sort=False)['REP_FECHA_PAGO']
                                .nunique()
                            )  # Serie uuid→n_fechas_distintas
                            _multi = _cnt_map[_cnt_map > 1]  # solo los que tienen >1 pago
                            if len(_multi):
                                _alerta_map = {
                                    uid: f'⚠️ Factura con {n} pagos en REP — verificar parcialidades'
                                    for uid, n in _multi.items()
                                }
                                df_sub['ALERTA_PAGOS_MULTIPLES'] = (
                                    df_sub['MADRE_UUID'].map(_alerta_map).fillna('')
                                )
                            else:
                                df_sub['ALERTA_PAGOS_MULTIPLES'] = ''
                        else:
                            df_sub['ALERTA_PAGOS_MULTIPLES'] = ''

                        # ── Reordenar columnas ────────────────────────────────────────────────────
                        # Orden final antes de ESTADO_FLUJO:
                        #   AÑO_MES_COBRO, ESTADO_PAGO_MADRE
                        # Después de ESTADO_DEDUCIBILIDAD:
                        #   DESC_REGIMEN_E (emisor), DESC_USO_CFDI, MATERIALIDAD_SAT, CONCENTRACION_RFC

                        # Garantizar que las columnas de Serie/Folio existen aunque no haya REP
                        for col_garantizada in ('MADRE_SERIE', 'MADRE_FOLIO', 'REP_SERIE', 'REP_FOLIO'):
                            if col_garantizada not in df_sub.columns:
                                df_sub[col_garantizada] = ''

                        cols = list(df_sub.columns)

                        # Quitar las columnas a reposicionar para reinsertarlas en el orden correcto
                        for nueva in ('DESC_USO_CFDI', 'DESC_REGIMEN_E',
                                      'MATERIALIDAD_SAT',
                                      'CONCENTRACION_RFC', 'AÑO_MES_COBRO', 'ESTADO_PAGO_MADRE',
                                      'OBJETO_IMP_MADRE', 'METODO_COBRO',
                                      'ALERTAS_CONCEPTOS_M', 'ALERTA_REP', 'ALERTA_PAGOS_MULTIPLES',
                                      'BASE_NO_OBJETO_M', 'B_NO_OBJ_P',
                                      'MADRE_SERIE', 'MADRE_FOLIO',
                                      'REP_SERIE', 'REP_FOLIO',
                                      'REP_RFC_E', 'REP_NOM_E', 'REP_REG_E',
                                      'REP_RFC_R', 'REP_NOM_R', 'REP_REG_R', 'REP_USO_CFDI'):
                            if nueva in cols:
                                cols.remove(nueva)

                        # Insertar MADRE_SERIE y MADRE_FOLIO justo después de MADRE_UUID
                        if 'MADRE_UUID' in cols:
                            idx_uuid = cols.index('MADRE_UUID') + 1
                            cols.insert(idx_uuid, 'MADRE_FOLIO')
                            cols.insert(idx_uuid, 'MADRE_SERIE')

                        # Insertar MADRE_AÑO_MES justo después de MADRE_EMISION
                        if 'MADRE_EMISION' in cols and 'MADRE_AÑO_MES' in cols:
                            cols.remove('MADRE_AÑO_MES')
                            cols.insert(cols.index('MADRE_EMISION') + 1, 'MADRE_AÑO_MES')

                        # Insertar REP_SERIE y REP_FOLIO justo después de REP_UUID
                        if 'REP_UUID' in cols:
                            idx_rep_uuid = cols.index('REP_UUID') + 1
                            cols.insert(idx_rep_uuid, 'REP_FOLIO')
                            cols.insert(idx_rep_uuid, 'REP_SERIE')

                        # Insertar OBJETO_IMP_MADRE, METODO_COBRO, AÑO_MES_COBRO, ESTADO_PAGO_MADRE antes de ESTADO_FLUJO
                        if 'ESTADO_FLUJO' in cols:
                            idx_flujo = cols.index('ESTADO_FLUJO')
                            # Insertar en orden inverso para que queden en el orden correcto
                            cols.insert(idx_flujo, 'ESTADO_PAGO_MADRE')
                            cols.insert(idx_flujo, 'AÑO_MES_COBRO')
                            cols.insert(idx_flujo, 'METODO_COBRO')
                            cols.insert(idx_flujo, 'OBJETO_IMP_MADRE')

                        # Insertar DESC_REGIMEN_E y DESC_USO_CFDI después de ESTADO_DEDUCIBILIDAD
                        if 'ESTADO_DEDUCIBILIDAD' in cols:
                            idx = cols.index('ESTADO_DEDUCIBILIDAD') + 1
                            cols.insert(idx, 'DESC_USO_CFDI')
                            cols.insert(idx, 'DESC_REGIMEN_E')

                        # Insertar MATERIALIDAD_SAT después de DESC_USO_CFDI
                        if 'DESC_USO_CFDI' in cols:
                            idx = cols.index('DESC_USO_CFDI') + 1
                            cols.insert(idx, 'MATERIALIDAD_SAT')
                        elif 'MOTIVO_ESTADO' in cols:
                            idx = cols.index('MOTIVO_ESTADO')
                            cols.insert(idx, 'MATERIALIDAD_SAT')

                        # Insertar CONCENTRACION_RFC después de MATERIALIDAD_SAT
                        if 'MATERIALIDAD_SAT' in cols:
                            idx = cols.index('MATERIALIDAD_SAT') + 1
                            cols.insert(idx, 'CONCENTRACION_RFC')
                        elif 'MOTIVO_ESTADO' in cols:
                            idx = cols.index('MOTIVO_ESTADO')
                            cols.insert(idx, 'CONCENTRACION_RFC')

                        # Insertar ALERTAS_CONCEPTOS_M después de CONCENTRACION_RFC
                        # (o al final de las columnas de análisis si no existe)
                        if 'CONCENTRACION_RFC' in cols:
                            idx = cols.index('CONCENTRACION_RFC') + 1
                            cols.insert(idx, 'ALERTAS_CONCEPTOS_M')
                        elif 'MOTIVO_ESTADO' in cols:
                            idx = cols.index('MOTIVO_ESTADO') + 1
                            cols.insert(idx, 'ALERTAS_CONCEPTOS_M')

                        # Insertar ALERTA_REP justo después de ALERTAS_CONCEPTOS_M
                        if 'ALERTAS_CONCEPTOS_M' in cols:
                            idx = cols.index('ALERTAS_CONCEPTOS_M') + 1
                            cols.insert(idx, 'ALERTA_REP')
                        elif 'MOTIVO_ESTADO' in cols:
                            idx = cols.index('MOTIVO_ESTADO') + 1
                            cols.insert(idx, 'ALERTA_REP')

                        # Insertar ALERTA_PAGOS_MULTIPLES justo después de ALERTA_REP
                        if 'ALERTA_REP' in cols:
                            idx = cols.index('ALERTA_REP') + 1
                            cols.insert(idx, 'ALERTA_PAGOS_MULTIPLES')
                        elif 'MOTIVO_ESTADO' in cols:
                            idx = cols.index('MOTIVO_ESTADO') + 1
                            cols.insert(idx, 'ALERTA_PAGOS_MULTIPLES')

                        # Insertar BASE_NO_OBJETO_M justo antes de BASE_EXENTA_M (lado madre)
                        if 'BASE_EXENTA_M' in cols and 'BASE_NO_OBJETO_M' not in cols:
                            cols.insert(cols.index('BASE_EXENTA_M'), 'BASE_NO_OBJETO_M')
                        elif 'BASE_NO_OBJETO_M' in cols and 'BASE_EXENTA_M' in cols:
                            # asegurar orden correcto si ya está
                            cols.remove('BASE_NO_OBJETO_M')
                            cols.insert(cols.index('BASE_EXENTA_M'), 'BASE_NO_OBJETO_M')

                        # Insertar B_NO_OBJ_P justo antes de B_EXENTO_P (lado REP)
                        if 'B_EXENTO_P' in cols and 'B_NO_OBJ_P' not in cols:
                            cols.insert(cols.index('B_EXENTO_P'), 'B_NO_OBJ_P')
                        elif 'B_NO_OBJ_P' in cols and 'B_EXENTO_P' in cols:
                            cols.remove('B_NO_OBJ_P')
                            cols.insert(cols.index('B_EXENTO_P'), 'B_NO_OBJ_P')

                        # Insertar datos de identidad del REP (emisor/receptor) al final
                        # para que no interrumpan las columnas de montos del REP
                        for rep_id_col in ('REP_RFC_E', 'REP_NOM_E', 'REP_REG_E',
                                           'REP_RFC_R', 'REP_NOM_R', 'REP_REG_R', 'REP_USO_CFDI'):
                            if rep_id_col in df_sub.columns:
                                cols.append(rep_id_col)

                        df_sub = df_sub[cols]

                        # ── Ordenamiento cronológico por fecha de emisión de la factura madre ──
                        # Garantiza coherencia temporal: las facturas se presentan en el Excel
                        # en el mismo orden en que fueron emitidas (y dentro de la misma madre,
                        # los pagos/conceptos en su propio orden natural).
                        # Columnas de sort en orden de prioridad:
                        #   1. MADRE_EMISION  → fecha-hora de la factura madre (ISO 8601)
                        #   2. AÑO_MES_COBRO  → mes en que se acumuló/cobró (secundario)
                        #   3. REP_UUID       → para agrupar visualmente los REP de la misma madre
                        sort_cols  = []
                        sort_asc   = []
                        for col, asc in [('MADRE_EMISION', True),
                                          ('AÑO_MES_COBRO', True),
                                          ('REP_UUID', True)]:
                            if col in df_sub.columns:
                                sort_cols.append(col)
                                sort_asc.append(asc)

                        if sort_cols:
                            if 'MADRE_EMISION' in sort_cols:
                                df_sub['_SORT_EMISION'] = pd.to_datetime(
                                    df_sub['MADRE_EMISION'], errors='coerce'
                                )
                                sort_cols[sort_cols.index('MADRE_EMISION')] = '_SORT_EMISION'
                            df_sub = df_sub.sort_values(
                                by=sort_cols, ascending=sort_asc, na_position='last'
                            ).drop(columns=['_SORT_EMISION'], errors='ignore').reset_index(drop=True)

                        # ── Validaciones SAT adicionales (v3) ────────────────────────────
                        # DUPLICADO_SAT: UUIDs que aparecen más de una vez en el dataset
                        # del mismo sub_tipo (señal de XML duplicado en carpetas distintas).
                        if 'MADRE_UUID' in df_sub.columns:
                            _conteo_uuid = df_sub['MADRE_UUID'].value_counts()
                            _dups = set(_conteo_uuid[_conteo_uuid > 1].index)
                            df_sub['DUPLICADO_SAT'] = df_sub['MADRE_UUID'].apply(
                                lambda x: 'DUPLICADO — UUID aparece más de una vez en este sub_tipo'
                                if x in _dups else ''
                            )

                        # ALERTAS_SAT: validaciones rápidas de integridad del CFDI
                        # (complementa MATERIALIDAD_SAT y ESTADO_DEDUCIBILIDAD ya calculados)
                        if 'MADRE_UUID' in df_sub.columns:
                            _alertas_sat = []
                            _rfc_e_s  = df_sub.get('MADRE_RFC_E', pd.Series([''] * len(df_sub))).fillna('').astype(str)
                            _rfc_r_s  = df_sub.get('MADRE_RFC_R', pd.Series([''] * len(df_sub))).fillna('').astype(str)
                            _metodo_s = df_sub.get('METODO_COBRO', pd.Series([''] * len(df_sub))).fillna('').astype(str).str.upper()
                            _monto_s  = pd.to_numeric(df_sub.get('MONTO_TOTAL_PAGADO', 0), errors='coerce').fillna(0)
                            _uuid_s   = df_sub['MADRE_UUID'].fillna('').astype(str)

                            for idx in range(len(df_sub)):
                                _a = []
                                if not _uuid_s.iloc[idx]:
                                    _a.append('CFDI sin UUID')
                                # RFC demasiado corto (inválido)
                                _rfc_e_v = _rfc_e_s.iloc[idx].strip()
                                _rfc_r_v = _rfc_r_s.iloc[idx].strip()
                                if _rfc_e_v and len(_rfc_e_v) < 12:
                                    _a.append(f'RFC emisor corto ({_rfc_e_v})')
                                if _rfc_r_v and len(_rfc_r_v) < 12:
                                    _a.append(f'RFC receptor corto ({_rfc_r_v})')
                                # PUE con monto cero
                                if _metodo_s.iloc[idx] == 'PUE' and _monto_s.iloc[idx] == 0:
                                    _a.append('PUE con monto cero')
                                # RFC genérico XAXX010101000 con uso CFDI de gasto
                                _uso_v = str(df_sub.get('MADRE_USO_CFDI', pd.Series([''] * len(df_sub))).fillna('').iloc[idx])
                                if _rfc_r_v == 'XAXX010101000' and _uso_v.startswith('G'):
                                    _a.append('RFC público con uso gasto — revisar receptor')
                                _alertas_sat.append(' | '.join(_a))
                            df_sub['ALERTAS_SAT'] = _alertas_sat

                        resultados_por_subtipo[sub_tipo] = df_sub

                # Acumular resultados de este año/RFC
                for sub_t, df_t in resultados_por_subtipo.items():
                    (_reporte_por_rfc
                     .setdefault(rfc_cliente, {})
                     .setdefault(sub_t, [])
                     .append(df_t))

    # ══════════════════════════════════════════════════════════════════════════
    # CONSOLIDAR Y GUARDAR — con TXT v3 (meses_data)
    # Reemplaza el bloque original desde la línea 4422 hasta 4471
    # ══════════════════════════════════════════════════════════════════════════
    for rfc_rep, subtipo_dfs in _reporte_por_rfc.items():
        rfc_rep_norm = rfc_rep.strip().upper()

        # Solo guardar RFCs que fueron re-procesados
        if rfc_rep_norm not in _rfcs_procesados:
            continue

        resultados_consolidados = {}
        for sub_t, lista_dfs in subtipo_dfs.items():
            if lista_dfs:
                df_concat = pd.concat(lista_dfs, ignore_index=True)
                if 'MADRE_EMISION' in df_concat.columns:
                    df_concat['_SORT_EMISION'] = pd.to_datetime(
                        df_concat['MADRE_EMISION'], errors='coerce'
                    )
                    sort_by = ['_SORT_EMISION']
                    if 'AÑO_MES_COBRO' in df_concat.columns:
                        sort_by.append('AÑO_MES_COBRO')
                    if 'REP_UUID' in df_concat.columns:
                        sort_by.append('REP_UUID')
                    df_concat = (df_concat
                                 .sort_values(by=sort_by, ascending=True, na_position='last')
                                 .drop(columns=['_SORT_EMISION'], errors='ignore')
                                 .reset_index(drop=True))
                resultados_consolidados[sub_t] = df_concat

        if not resultados_consolidados:
            # RFC sin facturas en el rango pedido (solo REPs, nóminas, o años fuera del rango).
            # Guardar TXT con huella para que el skip funcione en la próxima corrida.
            # Sin este bloque, el RFC siempre aparece como TXT:sin_huella y se reprocesa.
            _huella_empty = _huellas_por_rfc.get(rfc_rep_norm)
            if _huella_empty:
                _txt_cache_escribir(
                    rfc_rep_norm, anios_str_file,
                    _huella_empty, _n_xmls_por_rfc.get(rfc_rep_norm, 0),
                    uuids_vigentes=set(),
                    uuids_cancelados=_cancelados_cargar(rfc_rep_norm),
                    meses_data=_meses_data_por_rfc.get(rfc_rep_norm),
                )
                print(f"  📝 {rfc_rep_norm} — sin facturas en rango, TXT guardado para skip")
            continue

        # Solo limpiar de la DB los años que realmente se van a re-guardar.
        # Determinar qué años contienen los DFs acumulados para este RFC.
        # Esto evita que procesar un año nuevo borre los datos de años anteriores.
        _anios_a_limpiar = set()
        for _sub_lmp, _dfs_lmp in subtipo_dfs.items():
            for _df_lmp in _dfs_lmp:
                if _df_lmp is None or _df_lmp.empty:
                    continue
                if 'MADRE_AÑO' in _df_lmp.columns:
                    for _av in _df_lmp['MADRE_AÑO'].dropna().unique():
                        try:
                            _anios_a_limpiar.add(str(int(float(_av))))
                        except (ValueError, TypeError):
                            pass
                elif 'MADRE_AÑO_MES' in _df_lmp.columns:
                    for _av in _df_lmp['MADRE_AÑO_MES'].dropna().unique():
                        _anios_a_limpiar.add(str(_av)[:4])
        # Fallback: si no se pudo determinar, limpiar solo los del rango actual
        if not _anios_a_limpiar:
            _anios_a_limpiar = set(anios_lista)
        for _a_lmp in sorted(_anios_a_limpiar):
            _resultados_limpiar(rfc=rfc_rep_norm, anio=_a_lmp)
        _huella_rfc_final  = _huellas_por_rfc.get(rfc_rep_norm)
        _n_xmls_rfc        = _n_xmls_por_rfc.get(rfc_rep_norm, 0)
        _uuids_vig_final   = _uuids_vig_por_rfc.get(rfc_rep_norm)
        _uuids_can_final   = _cancelados_cargar(rfc_rep_norm)
        _md_final          = _meses_data_por_rfc.get(rfc_rep_norm)

        # ── Refinar UUIDs vigentes por mes usando el DF final ─────────────────
        # Ahora que tenemos el DF procesado, podemos asignar UUIDs exactos
        # por sub_tipo y mes usando MADRE_UUID + MADRE_AÑO_MES del DataFrame.
        if _md_final:
            for sub_t_f, df_final_f in resultados_consolidados.items():
                if sub_t_f not in _md_final:
                    continue
                if 'MADRE_UUID' not in df_final_f.columns:
                    continue
                # Agrupar UUIDs por mes usando MADRE_AÑO_MES ('2026/03' → '2026-03')
                if 'MADRE_AÑO_MES' in df_final_f.columns:
                    for _, grp in df_final_f.groupby(
                        df_final_f['MADRE_AÑO_MES'].str.replace('/', '-', regex=False)
                    ):
                        _am_df = grp['MADRE_AÑO_MES'].iloc[0].replace('/', '-')
                        if _am_df in _md_final[sub_t_f]:
                            _md_final[sub_t_f][_am_df]['uuids_vigentes'] = set(
                                grp['MADRE_UUID'].dropna().str.upper().str.strip()
                            )

        # ── Guardar resultados en SQLite — por año individual ────────────────
        # Separar el DataFrame por MADRE_AÑO para que cada año se guarde
        # independientemente. Así procesar 2026 no sobreescribe 2025.
        _todo_ok = True
        for sub_t, df_final in resultados_consolidados.items():
            if df_final is None or df_final.empty:
                continue

            # Derivar MADRE_AÑO si no existe
            if 'MADRE_AÑO' not in df_final.columns:
                if 'MADRE_AÑO_MES' in df_final.columns:
                    df_final = df_final.copy()
                    df_final['MADRE_AÑO'] = (
                        df_final['MADRE_AÑO_MES'].astype(str).str[:4]
                        .where(df_final['MADRE_AÑO_MES'].astype(str).str[:4].str.isdigit(), None)
                    )
                elif 'MADRE_EMISION' in df_final.columns:
                    df_final = df_final.copy()
                    df_final['MADRE_AÑO'] = pd.to_datetime(
                        df_final['MADRE_EMISION'], errors='coerce'
                    ).dt.year
                else:
                    df_final = df_final.copy()
                    df_final['MADRE_AÑO'] = anios_lista[0] if anios_lista else None

            # Agrupar por UUID antes de guardar — una fila por factura
            # Esto garantiza que el visor siempre muestre totales correctos
            # aunque _agrupar_para_visor falle al cargar.
            try:
                df_final = _agrupar_para_visor(df_final)
                # Restaurar MADRE_AÑO después de agrupar (puede perderse)
                if 'MADRE_AÑO' not in df_final.columns:
                    if 'MADRE_AÑO_MES' in df_final.columns:
                        df_final = df_final.copy()
                        df_final['MADRE_AÑO'] = (
                            df_final['MADRE_AÑO_MES'].astype(str).str[:4]
                            .where(df_final['MADRE_AÑO_MES'].astype(str).str[:4].str.isdigit(), None)
                        )
                    elif 'MADRE_EMISION' in df_final.columns:
                        df_final = df_final.copy()
                        df_final['MADRE_AÑO'] = pd.to_datetime(
                            df_final['MADRE_EMISION'], errors='coerce'
                        ).dt.year
            except Exception as _e_agr2:
                print(f"  ⚠️  Agrupación antes de guardar falló: {_e_agr2}")

            # Guardar por año individual
            # Normalizar MADRE_AÑO a string para comparación consistente
            # (puede venir como numpy int64, float o string según la fuente)
            if 'MADRE_AÑO' in df_final.columns:
                df_final = df_final.copy()
                df_final['MADRE_AÑO'] = df_final['MADRE_AÑO'].apply(
                    lambda a: str(int(float(a))) if str(a).replace('.','').isdigit() else str(a)
                )
            anios_en_df = df_final['MADRE_AÑO'].dropna().unique() if 'MADRE_AÑO' in df_final.columns else []
            for anio_val in anios_en_df:
                anio_str = str(anio_val)  # ya normalizado a string arriba
                df_anio = df_final[df_final['MADRE_AÑO'] == anio_str]
                # Extraer sub-huella del año individual desde la huella global
                # para que _huellas_en_db cargue la huella correcta al hacer skip
                _huella_anio_guardar = _huella_rfc_final
                if _huella_rfc_final and '|' in _huella_rfc_final:
                    for _p in _huella_rfc_final.split('|'):
                        _b = _p.split(':', 1)
                        if len(_b) == 2 and _b[0] == anio_str:
                            _huella_anio_guardar = _p
                            break
                ok = _resultados_guardar(rfc_rep_norm, anio_str, sub_t,
                                         df_anio, huella=_huella_anio_guardar)
                n  = len(df_anio)
                if ok:
                    print(f"  ✅ {rfc_rep_norm} / {sub_t} / {anio_str} "
                          f"→ {n:,} filas guardadas en DB")
                else:
                    print(f"  ✗  {rfc_rep_norm} / {sub_t} / {anio_str} "
                          f"→ FALLO al guardar {n:,} filas")
                    _todo_ok = False

        # ── Escribir TXT v3 con meses_data ────────────────────────────────────
        print(f"  🔍 TXT check: huella={bool(_huella_rfc_final)} todo_ok={_todo_ok} md={bool(_md_final)}")
        if _huella_rfc_final and _todo_ok:
            _txt_cache_escribir(
                rfc_rep_norm, anios_str_file,
                _huella_rfc_final, _n_xmls_rfc,
                uuids_vigentes=_uuids_vig_final,
                uuids_cancelados=_uuids_can_final,
                meses_data=_md_final,
            )
            # Imprimir resumen de meses guardados
            if _md_final:
                for _st_p, _meses_p in _md_final.items():
                    _meses_guardados = sorted(_meses_p.keys())
                    if _meses_guardados:
                        print(f"  📁 TXT v3: {rfc_rep_norm} / {_st_p} "
                              f"→ {len(_meses_guardados)} mes(es): "
                              f"{', '.join(_meses_guardados)}")

            # ── Dashboard por RFC ─────────────────────────────────────────────
            if _todo_ok:
                try:
                    _dash = generar_dashboard(
                        resultados_consolidados.get('Emitidos'),
                        resultados_consolidados.get('Recibidos'),
                    )
                    imprimir_dashboard(_dash, rfc=rfc_rep_norm, anio=anios_str_file)
                except Exception as _e_dash:
                    pass   # El dashboard es informativo — nunca bloquea el proceso

        elif not _todo_ok:
            # Si hubo error al guardar, borrar el TXT para evitar skip con datos incompletos
            _txt_cache_borrar(rfc_rep_norm, anios_str_file)

    # Cerrar conexión persistente de escritura al terminar todo el procesamiento
    _duck_write_close()


# ─────────────────────────────────────────────────────────────────────────────
# MENÚ INTERACTIVO
# ─────────────────────────────────────────────────────────────────────────────

def _detectar_rfcs(directorio_raiz: str):
    """Devuelve lista de carpetas RFC disponibles en el directorio raíz."""
    excluidos = {"Excluidos", "Reportes_Auditoria", "FIZL6905149RA", "KOVF790613GC9", "SACE920517J39", "SBA2011277R3", "FCA840601BX6"}
    rfcs = []
    try:
        for d in sorted(os.listdir(directorio_raiz)):
            ruta = os.path.join(directorio_raiz, d)
            if os.path.isdir(ruta) and d not in excluidos:
                # Validar que tenga al menos Emitidos o Recibidos
                tiene_xmls = (
                    os.path.isdir(os.path.join(ruta, "Emitidos")) or
                    os.path.isdir(os.path.join(ruta, "Recibidos"))
                )
                if tiene_xmls:
                    rfcs.append(d)
    except Exception:
        pass
    return rfcs


def _detectar_anios(directorio_raiz: str, rfcs: list):
    """Detecta los años disponibles buscando subcarpetas dentro de Emitidos/Recibidos."""
    anios = set()
    for rfc in rfcs:
        for sub in ("Emitidos", "Recibidos"):
            ruta_sub = os.path.join(directorio_raiz, rfc, sub)
            if not os.path.isdir(ruta_sub):
                continue
            for nombre in os.listdir(ruta_sub):
                if nombre.isdigit() and len(nombre) == 4:
                    anios.add(nombre)
    return sorted(anios, reverse=True)


# ─────────────────────────────────────────────────────────────────────────────
# VISOR CFDI — GUI integrada
# Paleta y helpers de visualización
# ─────────────────────────────────────────────────────────────────────────────

# ── Paleta ────────────────────────────────────────────────────────────────────
_BG    = "#0a0e1a"; _PANEL = "#0f1526"; _CARD  = "#151d2e"
_BDR   = "#1e2a3d"; _LINE  = "#253350"
_FG    = "#e2e8f4"; _FG2   = "#8896b0"; _FG3   = "#4a5568"
_TEAL  = "#38bdf8"; _BLUE  = "#3b82f6"; _TEAL2 = "#0ea5e9"
_C_EMI = "#38bdf8"; _C_REC = "#fb923c"
_C_OK  = "#22c55e"; _C_WRN = "#f59e0b"; _C_BAD = "#ef4444"
_SEL   = "#1e3a5f"


def _trunc(val, n=45):
    s = str(val or '')
    return s[:n] + "…" if len(s) > n else s


def _color_deducibilidad(estado):
    e = str(estado or '').upper()
    if 'NO DEDUCIBLE'       in e: return 'no_ded'
    if 'REVISIÓN'           in e: return 'revision'
    if 'POR DEFINIR'        in e: return 'por_def'
    if 'DEDUCCIÓN PERSONAL' in e: return 'ded_pers'
    if 'DEDUCIBLE'          in e: return 'deducible'
    return 'neutro'


def _ventana_detalle(parent, fila: dict):
    """Popup con todos los campos de auditoría de una fila."""
    import tkinter as tk
    from tkinter import ttk
    top = tk.Toplevel(parent)
    uuid_short = str(fila.get('MADRE_UUID', ''))[:8]
    top.title(f"Detalle — {uuid_short}…")
    top.configure(bg=_BG); top.resizable(True, True)
    sw, sh = top.winfo_screenwidth(), top.winfo_screenheight()
    W, H = min(780, int(sw * .52)), min(800, int(sh * .88))
    top.geometry(f"{W}x{H}+{(sw-W)//2}+{(sh-H)//2}")
    top.grab_set()

    edo = str(fila.get('ESTADO_DEDUCIBILIDAD', ''))
    ch = {'DEDUCIBLE': _C_OK, 'NO DEDUCIBLE': _C_BAD,
          'REVISIÓN': _C_WRN, 'POR DEFINIR': _BLUE}.get(edo, _TEAL)

    # Header — barra de acento izquierda + datos clave
    hdr = tk.Frame(top, bg=_PANEL); hdr.pack(fill='x')
    tk.Frame(hdr, bg=ch, width=4).pack(side='left', fill='y')
    hdr_inner = tk.Frame(hdr, bg=_PANEL, padx=14, pady=10)
    hdr_inner.pack(side='left', fill='both', expand=True)

    tk.Label(hdr_inner,
             text=f"{edo}  ·  {fila.get('MADRE_RFC_E', '')}  ·  {fila.get('MADRE_NOM_E', '')[:40]}",
             font=("Segoe UI", 10, "bold"), bg=_PANEL, fg=ch, anchor='w').pack(anchor='w')
    tk.Label(hdr_inner,
             text=f"UUID  {fila.get('MADRE_UUID', '')}",
             font=("Consolas", 7), bg=_PANEL, fg=_FG3, anchor='w').pack(anchor='w', pady=(2, 0))
    tk.Frame(top, bg=_LINE, height=1).pack(fill='x')

    frm = tk.Frame(top, bg=_BG); frm.pack(fill='both', expand=True)
    cv  = tk.Canvas(frm, bg=_BG, highlightthickness=0)
    sb  = ttk.Scrollbar(frm, orient='vertical', command=cv.yview)
    cv.configure(yscrollcommand=sb.set)
    sb.pack(side='right', fill='y'); cv.pack(side='left', fill='both', expand=True)
    inn = tk.Frame(cv, bg=_BG, padx=16, pady=8)
    wid = cv.create_window((0, 0), window=inn, anchor='nw')
    cv.bind('<Configure>', lambda e: cv.itemconfig(wid, width=e.width))
    inn.bind('<Configure>', lambda e: cv.configure(scrollregion=cv.bbox('all')))

    def _sec(t):
        frm_s = tk.Frame(inn, bg=_BG); frm_s.pack(fill='x', pady=(12, 2))
        tk.Frame(frm_s, bg=_TEAL, width=3).pack(side='left', fill='y')
        tk.Label(frm_s, text=f"  {t}", font=("Segoe UI", 7, "bold"),
                 bg=_BG, fg=_TEAL).pack(side='left', padx=4)

    def _row(lbl, val, mono=False, color=None):
        f = tk.Frame(inn, bg=_PANEL); f.pack(fill='x', pady=1)
        tk.Label(f, text=lbl, width=24, anchor='e',
                 font=("Segoe UI", 7, "bold"), bg=_PANEL, fg=_FG3
                 ).pack(side='left', padx=(10, 8))
        fg_c = color or _FG
        tk.Label(f, text=str(val or '—'), anchor='w',
                 font=("Consolas", 8) if mono else ("Segoe UI", 8),
                 bg=_PANEL, fg=fg_c, wraplength=460, justify='left'
                 ).pack(side='left', padx=(0, 10), pady=2)

    def _fmt(k): return f"${float(fila.get(k, 0) or 0):,.2f}"

    edo_color = {'DEDUCIBLE': _C_OK, 'NO DEDUCIBLE': _C_BAD,
                 'REVISIÓN': _C_WRN, 'POR DEFINIR': _BLUE,
                 'DEDUCCIÓN PERSONAL': '#a78bfa'}.get(edo, _FG)

    _sec("RESULTADO AUDITORÍA")
    _row("Estado Deducibilidad", fila.get('ESTADO_DEDUCIBILIDAD', ''), color=edo_color)
    _row("Motivo",               fila.get('MOTIVO_ESTADO', ''))
    _row("Estado Pago",          fila.get('ESTADO_PAGO_MADRE', ''))
    _row("Año-Mes Cobro",        fila.get('AÑO_MES_COBRO', ''))
    _row("Materialidad SAT",     fila.get('MATERIALIDAD_SAT', ''))
    _row("Concentración RFC",    fila.get('CONCENTRACION_RFC', ''))
    _row("Alertas Conceptos",    fila.get('ALERTAS_CONCEPTOS_M', ''))
    _row("Alerta REP",           fila.get('ALERTA_REP', ''))

    _sec("FACTURA MADRE")
    _row("UUID",          fila.get('MADRE_UUID', ''), mono=True)
    _row("Serie / Folio", f"{fila.get('MADRE_SERIE', '')} / {fila.get('MADRE_FOLIO', '')}")
    _row("Fecha emisión", fila.get('MADRE_EMISION', ''))
    _row("Tipo flujo",    fila.get('TIPO_FLUJO', ''))
    _row("Método pago",   fila.get('MADRE_METODO', ''))
    _row("Uso CFDI",      fila.get('MADRE_USO_CFDI', ''))
    _row("Obj. impuesto", fila.get('OBJETO_IMP_MADRE', ''))
    _row("Estado SAT",    fila.get('ESTADO_SAT_MADRE', ''))
    _row("Desc. régimen", fila.get('DESC_REGIMEN_E', ''))
    _row("Desc. Uso CFDI",fila.get('DESC_USO_CFDI', ''))

    _sec("EMISOR / RECEPTOR")
    _row("RFC Emisor",    fila.get('MADRE_RFC_E', ''), mono=True)
    _row("Nombre Emisor", fila.get('MADRE_NOM_E', ''))
    _row("Rég. Emisor",   fila.get('MADRE_REG_E', ''))
    _row("RFC Receptor",  fila.get('MADRE_RFC_R', ''), mono=True)
    _row("Nombre Recep.", fila.get('MADRE_NOM_R', ''))
    _row("Rég. Receptor", fila.get('MADRE_REG_R', ''))

    _sec("IMPORTES FACTURA MADRE")
    _row("Base IVA 16%",   _fmt('BASE_16_M'))
    _row("IVA 16%",        _fmt('IVA_16_M'))
    _row("Base IVA 8%",    _fmt('BASE_08_M'))
    _row("IVA 8%",         _fmt('IVA_08_M'))
    _row("Base IVA 0%",    _fmt('BASE_00_M'))
    _row("Base Exenta",    _fmt('BASE_EXENTA_M'))
    _row("IVA Ret. Madre", _fmt('IVA_RET_MADRE'))
    _row("ISR Ret. Madre", _fmt('ISR_RET_MADRE'))
    _row("TOTAL Factura",  _fmt('TOTAL_FACTURA_MADRE'))
    _row("Base ISR",       _fmt('BASE_ISR_M'))

    _sec("REP / PAGO")
    _row("UUID REP",       fila.get('REP_UUID', ''), mono=True)
    _row("Fecha Pago",     fila.get('REP_FECHA_PAGO', ''))
    _row("Forma Pago",     fila.get('FORMA_PAGO', ''))
    _row("Monto Pagado",   _fmt('MONTO_TOTAL_PAGADO'))
    _row("Base ISR Cobr.", _fmt('BASE_ISR'))
    _row("IVA Ret. REP",   _fmt('IVA_RET_P'))
    _row("ISR Ret. REP",   _fmt('ISR_RET_P'))

    _sec("CONCEPTO")
    _row("Código SAT",  fila.get('CODIGO_SAT', ''), mono=True)
    _row("Descripción", fila.get('DESCRIPCION', ''))

    tk.Frame(top, bg=_LINE, height=1).pack(fill='x')
    tk.Button(top, text="Cerrar", command=top.destroy,
              bg=_BDR, fg=_FG2, font=("Segoe UI", 8, "bold"), relief='flat',
              activebackground=_LINE, activeforeground=_TEAL,
              cursor='hand2', padx=20, pady=6).pack(pady=8)
    top.wait_window()


# ── Columnas del treeview ─────────────────────────────────────────────────────
# Columnas numéricas que aparecen en la fila de totales al pie
_COLS_TOTALES_VISOR = [
    'BASE_16_M', 'IVA_16_M', 'BASE_08_M', 'IVA_08_M', 'BASE_00_M',
    'BASE_NO_OBJETO_M', 'BASE_EXENTA_M', 'IVA_RET_MADRE', 'ISR_RET_MADRE',
    'TOTAL_FACTURA_MADRE', 'BASE_ISR_M',
    'B16_P', 'I16_P', 'B08_P', 'I08_P', 'B00_P',
    'B_NO_OBJ_P', 'B_EXENTO_P', 'IVA_RET_P', 'ISR_RET_P',
    'MONTO_TOTAL_PAGADO', 'BASE_ISR',
]

def _cols_visor():
    """Columnas del treeview en el mismo orden que el Excel de auditoría original."""
    return [
        # ── Factura madre ─────────────────────────────────────────────────────
        ('MADRE_RFC_E',            'RFC Emisor',        130),
        ('MADRE_NOM_E',            'Nombre Emisor',     200),
        ('MADRE_REG_E',            'Reg E',              55),
        ('MADRE_RFC_R',            'RFC Receptor',      130),
        ('MADRE_NOM_R',            'Nombre Receptor',   200),
        ('MADRE_REG_R',            'Reg R',              55),
        ('MADRE_USO_CFDI',         'Uso CFDI',           70),
        ('MADRE_UUID',             'UUID Madre',        300),
        ('MADRE_SERIE',            'Serie',              55),
        ('MADRE_FOLIO',            'Folio',              65),
        ('MADRE_EMISION',          'Fecha Emisión',     110),
        ('MADRE_AÑO_MES',          'Año/Mes',            72),
        ('MADRE_METODO',           'Método',             70),
        ('CODIGO_SAT',             'Cód SAT',            80),
        ('DESCRIPCION',            'Descripción',       220),
        ('OBJETO_IMP_MADRE',       'Obj Imp',            80),
        ('ESTADO_SAT_MADRE',       'Edo SAT',            72),
        ('TIPO_FLUJO',             'Tipo',               90),
        # ── Importes factura madre ────────────────────────────────────────────
        ('BASE_16_M',              'Base 16% M',         90),
        ('IVA_16_M',               'IVA 16% M',          85),
        ('BASE_08_M',              'Base 8% M',          85),
        ('IVA_08_M',               'IVA 8% M',           80),
        ('BASE_00_M',              'Base 0% M',          80),
        ('BASE_NO_OBJETO_M',       'No Obj M',           80),
        ('BASE_EXENTA_M',          'Exenta M',           80),
        ('IVA_RET_MADRE',          'IVA Ret M',          80),
        ('ISR_RET_MADRE',          'ISR Ret M',          80),
        ('TOTAL_FACTURA_MADRE',    'Total Factura',     105),
        ('BASE_ISR_M',             'Base ISR M',        100),
        ('ALERTAS_CONCEPTOS_M',    'Alertas Conc.',     160),
        # ── REP / Pago ────────────────────────────────────────────────────────
        ('REP_UUID',               'UUID REP',          300),
        ('REP_SERIE',              'REP Serie',          60),
        ('REP_FOLIO',              'REP Folio',          70),
        ('REP_FECHA_PAGO',         'Fecha Pago',        100),
        ('METODO_COBRO',           'Méto Cobro',         80),
        ('AÑO_MES_COBRO',          'Cobro',              72),
        ('FORMA_PAGO',             'Forma Pago',         90),
        ('B16_P',                  'B16 P',              80),
        ('I16_P',                  'I16 P',              75),
        ('B08_P',                  'B08 P',              75),
        ('I08_P',                  'I08 P',              75),
        ('B00_P',                  'B00 P',              75),
        ('B_NO_OBJ_P',             'No Obj P',           75),
        ('B_EXENTO_P',             'Exento P',           75),
        ('IVA_RET_P',              'IVA Ret P',          80),
        ('ISR_RET_P',              'ISR Ret P',          80),
        ('MONTO_TOTAL_PAGADO',     'Monto Pagado',      105),
        ('BASE_ISR',               'Base ISR P',        100),
        # ── Estado y flujo ────────────────────────────────────────────────────
        ('ESTADO_FLUJO',           'Edo Flujo',         110),
        ('ESTADO_DEDUCIBILIDAD',   'Deducibilidad',     115),
        ('MOTIVO_ESTADO',          'Motivo',            200),
        ('ALERTA_REP',             'Alerta REP',        140),
        ('ESTADO_PAGO_MADRE',      'Estado Pago',       150),
        ('CONCENTRACION_RFC',      'Concentración',     180),
        ('ALERTA_PAGOS_MULTIPLES', 'Pagos Múlt.',       110),
        ('MATERIALIDAD_SAT',       'Materialidad',      180),
        ('DESC_REGIMEN_E',         'Régimen E',         200),
        ('DESC_USO_CFDI',          'Desc Uso',          160),
    ]

_COL_EMIT = _cols_visor()
_COL_REC  = _cols_visor()

# ─────────────────────────────────────────────────────────────────────────────
# AGRUPACIÓN POR XML PARA EL VISOR
# El DataFrame raw tiene una fila por concepto/pago. El visor debe mostrar
# una fila por UUID+fecha_pago (igual que la hoja XML del Excel).
# ─────────────────────────────────────────────────────────────────────────────
_COLS_SUMA_VISOR = [
    'BASE_16_M', 'IVA_16_M', 'BASE_08_M', 'IVA_08_M',
    'BASE_00_M', 'IVA_00_M', 'BASE_IEPS_M', 'IEPS_PRODUCTO_M',
    'BASE_NO_OBJETO_M', 'BASE_EXENTA_M',
    'IVA_RET_MADRE', 'ISR_RET_MADRE', 'TOTAL_FACTURA_MADRE', 'BASE_ISR_M',
    'B16_P', 'I16_P', 'B08_P', 'I08_P', 'B00_P', 'I00_P',
    'B_NO_OBJ_P', 'B_EXENTO_P', 'BIEPS_P', 'IEPS_P', 'IVA_RET_P', 'ISR_RET_P',
    'MONTO_TOTAL_PAGADO', 'BASE_ISR', 'IEPS_COBRADO', 'BASE_IEPS_COBRADO',
]

def _agrupar_para_visor(df_raw: 'pd.DataFrame') -> 'pd.DataFrame':
    """Colapsa el DataFrame (una fila por concepto) en una fila por UUID+fecha_pago
    para que el visor muestre exactamente lo mismo que la hoja XML del Excel."""
    if df_raw is None or df_raw.empty:
        return df_raw
    try:
        df = df_raw.drop(columns=['_MES_KEY', '_ES_NC'], errors='ignore').copy()

        for c in _COLS_SUMA_VISOR:
            if c not in df.columns:
                df[c] = 0.0

        cols_num = [c for c in _COLS_SUMA_VISOR if c in df.columns]
        _ORDEN_ESTADO = {'NO DEDUCIBLE': 0, 'REVISIÓN': 1, 'POR DEFINIR': 2,
                         'DEDUCCIÓN PERSONAL': 3, 'DEDUCIBLE': 4, 'N/A': 5}

        def _peor_estado(s):
            return min(s.dropna().unique(),
                       key=lambda x: _ORDEN_ESTADO.get(str(x), 99), default='')

        def _peor_mat(s):
            orden = {'ALTO RIESGO': 0, 'RIESGO MEDIO': 1, 'RIESGO BAJO': 2, 'SIN OBSERVACIONES': 3}
            vals = list(s.dropna())
            if not vals: return ''
            return min(vals, key=lambda v: next((n for k,n in orden.items() if k in str(v).upper()), 99))

        def _concat_uniq(s):
            vals = [str(v) for v in s.dropna().unique() if str(v) not in ('','nan','SIN PAGO','N/A')]
            return ' | '.join(sorted(vals)) if vals else ''

        def _concat_desc(s):
            unicas = [str(x) for x in s.dropna().unique() if x]
            r = ' | '.join(unicas)
            return r[:250]

        def _peor_ep(s):
            orden = {'MADRE + REP': 0, 'SOLO MADRE': 1, 'MADRE PENDIENTE': 2,
                     'NOTA DE CRÉDITO': 3, 'HUÉRFANO': 4}
            vals = list(s.dropna())
            if not vals: return ''
            return min(vals, key=lambda x: next((v for k,v in orden.items() if k in str(x).upper()), 99))

        # Columnas que no son numéricas ni especiales → tomar primer valor
        cols_especiales = {'ESTADO_DEDUCIBILIDAD', 'MATERIALIDAD_SAT', 'CONCENTRACION_RFC',
                           'ESTADO_PAGO_MADRE', 'MOTIVO_ESTADO', 'DESCRIPCION',
                           'CODIGO_SAT', 'REP_UUID', 'REP_FECHA_PAGO', 'MADRE_UUID'}
        cols_id = [c for c in df.columns if c not in cols_num and c not in cols_especiales]

        agg = {c: 'first' for c in cols_id}
        for c in cols_num: agg[c] = 'sum'
        if 'ESTADO_DEDUCIBILIDAD' in df.columns: agg['ESTADO_DEDUCIBILIDAD'] = _peor_estado
        if 'MATERIALIDAD_SAT'     in df.columns: agg['MATERIALIDAD_SAT']     = _peor_mat
        if 'CONCENTRACION_RFC'    in df.columns: agg['CONCENTRACION_RFC']    = _peor_mat
        if 'ESTADO_PAGO_MADRE'    in df.columns: agg['ESTADO_PAGO_MADRE']    = _peor_ep
        if 'MOTIVO_ESTADO'        in df.columns: agg['MOTIVO_ESTADO']        = 'first'
        if 'DESCRIPCION'          in df.columns: agg['DESCRIPCION']          = _concat_desc
        if 'CODIGO_SAT'           in df.columns: agg['CODIGO_SAT']           = _concat_uniq
        if 'REP_UUID'             in df.columns: agg['REP_UUID']             = _concat_uniq

        group_cols = ['MADRE_UUID']
        if 'REP_FECHA_PAGO' in df.columns:
            group_cols.append('REP_FECHA_PAGO')
            agg.pop('REP_FECHA_PAGO', None)

        if 'MADRE_UUID' not in df.columns:
            return df_raw

        # Convertir columnas con listas/dicts a string antes del groupby
        # uuids_relacionados y similares pueden contener listas → falla el groupby
        for _c in list(df.columns):
            try:
                if df[_c].apply(lambda x: isinstance(x, (list, dict))).any():
                    df[_c] = df[_c].apply(
                        lambda x: ' | '.join(str(i) for i in x) if isinstance(x, list)
                        else str(x) if isinstance(x, dict) else x
                    )
            except Exception:
                pass

        df_agr = df.groupby(group_cols, sort=False, as_index=False).agg(agg)
        # Restaurar orden de columnas original
        cols_orig = [c for c in df.columns if c in df_agr.columns]
        return df_agr[[c for c in cols_orig if c in df_agr.columns]]
    except Exception as _e_agr:
        import traceback as _tb_agr
        print(f"  ⚠️  _agrupar_para_visor falló ({_e_agr}) — intentando groupby columna por columna")
        # Fallback robusto: agrupar columna por columna ignorando las que fallen
        # NOTA: `agg` puede no estar definida si la excepción ocurrió antes de construirla
        # En ese caso retornamos df_raw directamente
        if 'agg' not in dir() and 'agg' not in locals():
            return df_raw
        try:
            agg_safe = {}
            for _col, _fn in agg.items():
                if _col not in df.columns:
                    continue
                try:
                    df.groupby(group_cols, as_index=False).agg({_col: _fn})
                    agg_safe[_col] = _fn
                except Exception:
                    agg_safe[_col] = 'first'
            df_agr = df.groupby(group_cols, sort=False, as_index=False).agg(agg_safe)
            cols_orig = [c for c in df.columns if c in df_agr.columns]
            return df_agr[[c for c in cols_orig if c in df_agr.columns]]
        except Exception as _e2:
            print(f"  ✗ _agrupar_para_visor fallback también falló: {_e2}")
            return df_raw  # último recurso


_mostrar_gui_win = [None]   # guard global: solo una ventana principal a la vez

def mostrar_gui():
    import tkinter as tk
    from tkinter import ttk, messagebox, filedialog
    import threading, queue as _queue, sys, io, re as _re, math, json, pathlib

    # ── Guard: evitar duplicar la ventana principal ───────────────────────
    if _mostrar_gui_win[0] is not None:
        try:
            if _mostrar_gui_win[0].winfo_exists():
                _mostrar_gui_win[0].lift()
                _mostrar_gui_win[0].focus_force()
                return
        except Exception:
            pass
        _mostrar_gui_win[0] = None

    # ── rutas persistencia ────────────────────────────────────────────────
    _CFG_DIR    = pathlib.Path(os.path.expanduser('~')) / '.auditoria_cfdi'
    _CFG_FILE   = _CFG_DIR / 'config.json'
    _CACHE_EMIT = _CFG_DIR / 'cache_emit.parquet'
    _CACHE_REC  = _CFG_DIR / 'cache_rec.parquet'
    _CACHE_META = _CFG_DIR / 'cache_meta.json'
    _CFG_DIR.mkdir(exist_ok=True)

    def _cfg_load() -> dict:
        try:
            return json.loads(_CFG_FILE.read_text(encoding='utf-8'))
        except Exception:
            return {}

    def _cfg_save(data: dict):
        try:
            _CFG_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2),
                                 encoding='utf-8')
        except Exception:
            pass

    def _cache_meta_load() -> dict:
        """Carga metadatos del cache: rfcs, años, fecha proceso."""
        try:
            return json.loads(_CACHE_META.read_text(encoding='utf-8'))
        except Exception:
            return {}

    def _cache_meta_save(rfcs: list, anios: list):
        """Guarda metadatos del cache.
        IMPORTANTE: fusiona los años nuevos con los ya existentes en el JSON
        para que procesar solo 2026 no borre la referencia a 2025."""
        from datetime import datetime
        try:
            # Leer años existentes del meta anterior
            _meta_prev = _cache_meta_load()
            _anios_prev = _meta_prev.get('anios', [])
            # Fusionar: unión de años previos + nuevos, ordenados
            _anios_fusionados = sorted(set(_anios_prev) | set(anios))
            anios_str_file = '_'.join(_anios_fusionados)
            # Leer todos los años realmente disponibles en SQLite
            try:
                with _duck_connect() as _con:
                    _rows_db = _con.execute(
                        "SELECT DISTINCT anio FROM resultados ORDER BY anio"
                    ).fetchall()
                _anios_db = [r[0] for r in _rows_db
                             if r[0] and '_' not in r[0] and r[0].isdigit()]
                if _anios_db:
                    _anios_fusionados = sorted(set(_anios_fusionados) | set(_anios_db))
                    anios_str_file = '_'.join(_anios_fusionados)
            except Exception:
                pass
            meta = {
                'rfcs':           rfcs,
                'anios':          _anios_fusionados,
                'anios_str_file': anios_str_file,
                'fecha':          datetime.now().strftime('%d/%m/%Y %H:%M'),
                'n_emit':         len(_state.get('filas_emit', [])),
                'n_rec':          len(_state.get('filas_rec',  [])),
            }
            _CACHE_META.write_text(json.dumps(meta, ensure_ascii=False, indent=2),
                                   encoding='utf-8')
        except Exception:
            pass

    def _cache_load(rfc=None) -> dict:
        """Carga resultados desde DuckDB.
        Si rfc es None carga todos; si se especifica solo ese RFC."""
        result = {}
        try:
            df_e = _resultados_cargar(rfc=rfc, sub_tipo='Emitidos')
            df_r = _resultados_cargar(rfc=rfc, sub_tipo='Recibidos')

            if df_e is not None and not df_e.empty:
                if 'MATERIALIDAD_SAT' in df_e.columns:
                    df_e = df_e.copy()
                    df_e['_RIESGO'] = df_e['MATERIALIDAD_SAT'].apply(
                        lambda v: str(v or '').split('—')[0].strip()[:30])
                _df_e_agr = _agrupar_para_visor(df_e)
                for _c in list(_df_e_agr.columns):
                    try:
                        if _df_e_agr[_c].apply(lambda x: isinstance(x, (list, dict))).any():
                            _df_e_agr[_c] = _df_e_agr[_c].apply(
                                lambda x: ' | '.join(str(i) for i in x) if isinstance(x, list)
                                else str(x) if isinstance(x, dict) else x)
                    except Exception:
                        pass
                result['filas_emit'] = _df_e_agr.to_dict(orient='records')
                print(f"  ✅ Emitidos: {len(result['filas_emit']):,} filas desde DuckDB")
            if df_r is not None and not df_r.empty:
                if 'MATERIALIDAD_SAT' in df_r.columns:
                    df_r = df_r.copy()
                    df_r['_RIESGO'] = df_r['MATERIALIDAD_SAT'].apply(
                        lambda v: str(v or '').split('—')[0].strip()[:30])
                _df_r_agr = _agrupar_para_visor(df_r)
                for _c in list(_df_r_agr.columns):
                    try:
                        if _df_r_agr[_c].apply(lambda x: isinstance(x, (list, dict))).any():
                            _df_r_agr[_c] = _df_r_agr[_c].apply(
                                lambda x: ' | '.join(str(i) for i in x) if isinstance(x, list)
                                else str(x) if isinstance(x, dict) else x)
                    except Exception:
                        pass
                result['filas_rec'] = _df_r_agr.to_dict(orient='records')
                print(f"  ✅ Recibidos: {len(result['filas_rec']):,} filas desde SQLite")
            if not result:
                print("  ⚠️  No hay resultados en SQLite — procesa los XMLs primero")
        except Exception as e:
            print(f"  ✗ Error cargando desde SQLite: {e}")
        return result

    def _cache_save(emit: list, rec: list):
        """No-op: los resultados ya se guardaron en SQLite durante ejecutar_auditoria_ejercicio."""
        pass  # SQLite se encarga — tabla 'resultados'

    def _pyarrow_ok():
        try: import pyarrow; return True
        except ImportError: return False

    _cfg = _cfg_load()

    # ── estado compartido ────────────────────────────────────────────────────
    _state = {
        'raiz': '',
        'rfcs': [],
        'anios': [],
        'filas_emit':     [],
        'filas_rec':      [],
        'filas_vis_emit': [],   # filas actualmente visibles (post-filtro)
        'filas_vis_rec':  [],
        'excel_dir':  '',
    }
    _q = _queue.Queue()

    # ─────────────────────────────────────────────────────────────────────────
    # Tk root + estilos
    # ─────────────────────────────────────────────────────────────────────────
    root = tk.Tk()
    _mostrar_gui_win[0] = root   # registrar en guard para evitar duplicados
    root.title("Auditoría CFDI · SAT México 2026")
    root.configure(bg=_BG)
    root.resizable(True, True)
    sw, sh = root.winfo_screenwidth(), root.winfo_screenheight()
    W = min(1480, int(sw * .96)); H = min(920, int(sh * .94))
    root.geometry(f"{W}x{H}+{(sw-W)//2}+{(sh-H)//2}")
    root.minsize(980, 560)
    root.columnconfigure(0, weight=1)
    # filas: 0=hdr 1=tb_carpeta 2=tb_filtros 3=tb_totales 4=tb_acciones 5=tb_secundaria 6=main 7=foot
    root.rowconfigure(6, weight=1)

    s = ttk.Style(); s.theme_use("clam")
    s.configure(".",             background=_BG, foreground=_FG, font=("Segoe UI", 9))
    s.configure("TFrame",        background=_BG)
    s.configure("TLabel",        background=_BG, foreground=_FG)
    s.configure("TNotebook",     background=_PANEL, borderwidth=0, tabmargins=[0, 2, 0, 0])
    s.configure("TNotebook.Tab", background=_CARD, foreground=_FG2,
                padding=(22, 8), font=("Segoe UI", 9, "bold"), borderwidth=0)
    s.map("TNotebook.Tab",
          background=[("selected", _BG), ("active", _BDR)],
          foreground=[("selected", _TEAL), ("active", _FG)])
    s.configure("Treeview",      background=_PANEL, foreground=_FG,
                fieldbackground=_PANEL, borderwidth=0, rowheight=26,
                font=("Consolas", 9))
    s.configure("Treeview.Heading", background=_CARD, foreground=_TEAL,
                relief="flat", font=("Segoe UI", 8, "bold"),
                padding=(6, 5))
    s.map("Treeview",
          background=[("selected", _SEL)], foreground=[("selected", "#ffffff")])
    s.configure("TScrollbar", background=_BDR, troughcolor=_PANEL,
                arrowcolor=_FG3, borderwidth=0, relief="flat", width=6)
    s.map("TScrollbar", background=[("active", _TEAL), ("pressed", _TEAL2)])
    s.configure("TSpinbox", fieldbackground=_CARD, background=_CARD,
                foreground=_FG, arrowcolor=_TEAL, bordercolor=_LINE,
                lightcolor=_LINE, darkcolor=_LINE, padding=(4, 4))
    s.map("TSpinbox", fieldbackground=[("focus", _BDR)])
    s.configure("TCombobox", fieldbackground=_CARD, background=_CARD,
                foreground=_FG, arrowcolor=_TEAL, bordercolor=_LINE,
                lightcolor=_LINE, darkcolor=_LINE, padding=(4, 4))
    s.map("TCombobox", fieldbackground=[("readonly", _CARD)],
          foreground=[("readonly", _FG)])
    s.configure("TProgressbar", troughcolor=_CARD, background=_TEAL,
                borderwidth=0, thickness=4)
    # Botón primario — acción principal (teal-cyan)
    s.configure("A.TButton", background=_TEAL2, foreground="#000d14",
                font=("Segoe UI", 9, "bold"), borderwidth=0, padding=(14, 6))
    s.map("A.TButton", background=[("active", _TEAL), ("disabled", _BDR)])
    # Botón verde — procesar/analizar
    s.configure("G.TButton", background="#16a34a", foreground="#f0fdf4",
                font=("Segoe UI", 10, "bold"), borderwidth=0, padding=(16, 7))
    s.map("G.TButton", background=[("active", "#15803d"), ("disabled", _CARD)])
    # Botón azul — exportar
    s.configure("X.TButton", background="#3b82f6", foreground="#fff",
                font=("Segoe UI", 9, "bold"), borderwidth=0, padding=(14, 6))
    s.map("X.TButton", background=[("active", "#2563eb"), ("disabled", _CARD)])
    # Botón secundario — neutro
    s.configure("S.TButton", background=_CARD, foreground=_FG2,
                borderwidth=1, padding=(10, 5), relief="flat",
                font=("Segoe UI", 8))
    s.map("S.TButton", background=[("active", _BDR)], foreground=[("active", _TEAL)])

    # ── Variables Tk ─────────────────────────────────────────────────────────
    raiz_var    = tk.StringVar(value=_cfg.get('raiz', ''))
    destino_var = tk.StringVar(value=_cfg.get('destino', ''))
    anios_ini_v = tk.IntVar(value=_cfg.get('anio_ini', 2026))
    anios_fin_v = tk.IntVar(value=_cfg.get('anio_fin', 2026))
    busq_var    = tk.StringVar()
    rfc_var     = tk.StringVar(value=_cfg.get('rfc_sel', 'Todos'))
    # Filtros de resultado (actúan sobre los datos ya analizados)
    filtro_mes_m_v  = tk.StringVar(value='Todos')   # Año/Mes emisión madre
    filtro_mes_c_v  = tk.StringVar(value='Todos')   # Año/Mes cobro
    filtro_anio_emi_v = tk.StringVar(value='Todos') # Año emisión (solo año)
    filtro_anio_cob_v = tk.StringVar(value='Todos') # Año cobro (solo año)
    filtro_ded_v    = tk.StringVar(value='Todos')   # legacy — no usado en multi-select
    _ded_vars        = {}   # valor → BooleanVar
    _ded_btn_var     = tk.StringVar(value='Todos ▾')
    filtro_excl_v   = tk.StringVar(value='Ninguna') # Exclusión deducibilidad
    filtro_rfc_res_v= tk.StringVar(value='Todos')   # RFC inclusión
    filtro_reg_v    = tk.StringVar(value='Todos')   # legacy
    _reg_vars        = {}   # valor → BooleanVar
    _reg_btn_var     = tk.StringVar(value='Todos ▾')
    filtro_forma_v  = tk.StringVar(value='Todos')   # legacy
    _forma_inc_vars  = {}   # valor → BooleanVar
    _forma_inc_btn_var = tk.StringVar(value='Todos ▾')
    filtro_edo_flu_v = tk.StringVar(value='Todos')   # legacy
    _edo_flu_vars    = {}   # valor → BooleanVar
    _edo_flu_btn_var = tk.StringVar(value='Todos ▾')
    _excl_rfc_vars  = {}   # RFC exclusión — se puebla con _actualizar_combos_resultado

    # ── Header ───────────────────────────────────────────────────────────────
    # Línea de acento superior (4px cyan)
    tk.Frame(root, bg=_TEAL, height=4).grid(row=0, column=0, sticky='ew')

    hdr_frame = tk.Frame(root, bg=_PANEL)
    hdr_frame.grid(row=0, column=0, sticky='ew', pady=(4, 0))
    hdr_frame.columnconfigure(1, weight=1)

    # Bloque izquierdo: ícono hexagonal + título + versión
    hdr_left = tk.Frame(hdr_frame, bg=_PANEL)
    hdr_left.grid(row=0, column=0, sticky='w', padx=(18, 28), pady=(10, 10))

    # Ícono en canvas para mayor control visual
    ic = tk.Canvas(hdr_left, width=44, height=44, bg=_PANEL,
                   highlightthickness=0)
    ic.pack(side='left', padx=(0, 12))
    # Hexágono relleno con acento teal
    hx = 22; hy = 22; hr = 18
    import math as _math_hdr
    pts = []
    for i in range(6):
        ang = _math_hdr.radians(60 * i - 30)
        pts += [hx + hr * _math_hdr.cos(ang), hy + hr * _math_hdr.sin(ang)]
    ic.create_polygon(pts, fill=_TEAL2, outline=_TEAL, width=2)
    ic.create_text(hx, hy, text="⚙", font=("Segoe UI", 13, "bold"),
                   fill="#000d14")

    hdr_txt = tk.Frame(hdr_left, bg=_PANEL)
    hdr_txt.pack(side='left')
    tk.Label(hdr_txt, text="AUDITORÍA CFDI",
             font=("Segoe UI", 14, "bold"),
             bg=_PANEL, fg=_FG, anchor='w').pack(anchor='w')
    # Sub-línea con badge de versión
    badge_f = tk.Frame(hdr_txt, bg=_PANEL)
    badge_f.pack(anchor='w', pady=(1, 0))
    tk.Label(badge_f, text=" v29 ", font=("Segoe UI", 7, "bold"),
             bg=_TEAL2, fg="#000d14", padx=2, pady=0).pack(side='left')
    tk.Label(badge_f, text="  SAT México · Ejercicio Fiscal 2026",
             font=("Segoe UI", 8), bg=_PANEL, fg=_FG3).pack(side='left')

    # Centro: ruta actual con icono de carpeta
    hdr_mid = tk.Frame(hdr_frame, bg=_PANEL)
    hdr_mid.grid(row=0, column=1, sticky='ew', padx=8)
    hdr_mid.columnconfigure(0, weight=1)
    lbl_raiz = tk.Label(hdr_mid, text="  📂  Sin carpeta seleccionada",
                        font=("Consolas", 8), bg=_PANEL, fg=_FG3, anchor='w')
    lbl_raiz.grid(row=0, column=0, sticky='ew')

    # Derecho: indicadores de estado (XMLs procesados, última actualización)
    hdr_right = tk.Frame(hdr_frame, bg=_PANEL)
    hdr_right.grid(row=0, column=2, sticky='e', padx=(8, 18))
    lbl_hdr_emit = tk.Label(hdr_right, text="📤 —",
                            font=("Segoe UI", 8, "bold"), bg=_PANEL, fg=_C_EMI)
    lbl_hdr_emit.pack(anchor='e')
    lbl_hdr_rec  = tk.Label(hdr_right, text="📥 —",
                            font=("Segoe UI", 8, "bold"), bg=_PANEL, fg=_C_REC)
    lbl_hdr_rec.pack(anchor='e')

    # Borde inferior del header — doble línea (gruesa + delgada)
    tk.Frame(root, bg=_LINE, height=1).grid(row=0, column=0, sticky='sew')

    # ── Toolbar fila 1: carpeta + rango años + RFC proceso ────────────────────
    tb = tk.Frame(root, bg=_CARD, padx=14, pady=7)
    tb.grid(row=1, column=0, sticky='ew'); tb.columnconfigure(11, weight=1)
    tk.Frame(root, bg=_LINE, height=1).grid(row=1, column=0, sticky='sew')

    # Botón carpeta con estilo mejorado
    ttk.Button(tb, text="📁  Carpeta",  style="A.TButton",
               command=lambda: _abrir_carpeta()).grid(row=0, column=0, padx=(0, 12))

    # Separador visual
    sep1 = tk.Frame(tb, bg=_LINE, width=1, height=24)
    sep1.grid(row=0, column=1, sticky='ns', padx=(0, 12))

    def _lbl2(t, c, row=0):
        tk.Label(tb, text=t, bg=_CARD, fg=_FG3,
                 font=("Segoe UI", 7, "bold")).grid(row=row, column=c, padx=(0, 3), sticky='w')

    # Grupo años con etiqueta de sección
    años_f = tk.Frame(tb, bg=_CARD, relief='flat', bd=0)
    años_f.grid(row=0, column=2, padx=(0, 12))
    tk.Label(años_f, text="PERÍODO", bg=_CARD, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w', pady=(0, 1))
    años_row = tk.Frame(años_f, bg=_CARD)
    años_row.pack()
    tk.Label(años_row, text="De:", bg=_CARD, fg=_FG2,
             font=("Segoe UI", 8)).pack(side='left', padx=(0, 3))
    sp_ini = ttk.Spinbox(años_row, from_=2010, to=2099, textvariable=anios_ini_v, width=6)
    sp_ini.pack(side='left', padx=(0, 6))
    tk.Label(años_row, text="A:", bg=_CARD, fg=_FG2,
             font=("Segoe UI", 8)).pack(side='left', padx=(0, 3))
    sp_fin = ttk.Spinbox(años_row, from_=2010, to=2099, textvariable=anios_fin_v, width=6)
    sp_fin.pack(side='left')

    sep2 = tk.Frame(tb, bg=_LINE, width=1, height=24)
    sep2.grid(row=0, column=3, sticky='ns', padx=(0, 12))

    # Grupo RFC PROCESO — popup multi-select con búsqueda
    _rfc_proc_vars    = {}   # rfc → BooleanVar (RFCs seleccionados para procesar)
    _todos_rfcs_proc  = []   # lista completa de RFCs detectados
    _rfc_proc_btn_var = tk.StringVar(value="Todos ▾")

    def _actualizar_rfc_proc_label():
        sel = [r for r, v in _rfc_proc_vars.items() if v.get()]
        if not sel:         _rfc_proc_btn_var.set("Todos ▾")
        elif len(sel) == 1: _rfc_proc_btn_var.set(f"{sel[0][:18]} ▾")
        else:               _rfc_proc_btn_var.set(f"{len(sel)} RFC ▾")

    def _get_rfc_proc_set():
        """Devuelve set de RFCs seleccionados; vacío = Todos."""
        return {r for r, v in _rfc_proc_vars.items() if v.get()}

    def _abrir_popup_rfc_proc():
        pop = tk.Toplevel(root)
        pop.title("RFC a procesar"); pop.configure(bg=_BG)
        pop.resizable(False, False)
        bx = _rfc_proc_btn.winfo_rootx(); by = _rfc_proc_btn.winfo_rooty()
        pop.geometry(f"300x360+{bx}+{by+28}")
        pop.grab_set()

        tk.Label(pop, text="Buscar RFC:", bg=_BG, fg=_FG2,
                 font=("Segoe UI", 8)).pack(padx=8, pady=(8, 2), anchor='w')
        busq_e = tk.Entry(pop, font=("Consolas", 9), bg=_CARD, fg=_FG,
                          insertbackground=_FG, relief='flat', bd=4)
        busq_e.pack(fill='x', padx=8, pady=(0, 4))
        busq_e.focus_set()

        frm = tk.Frame(pop, bg=_BG); frm.pack(fill='both', expand=True, padx=8)
        frm.rowconfigure(0, weight=1); frm.columnconfigure(0, weight=1)
        lb = tk.Listbox(frm, selectmode='multiple', exportselection=False,
                        font=("Consolas", 9), bg=_CARD, fg=_FG,
                        selectbackground=_TEAL, selectforeground=_BG,
                        relief='flat', bd=0, activestyle='none', highlightthickness=0)
        sb2 = ttk.Scrollbar(frm, orient='vertical', command=lb.yview)
        lb.configure(yscrollcommand=sb2.set)
        lb.grid(row=0, column=0, sticky='nsew'); sb2.grid(row=0, column=1, sticky='ns')

        _vis_proc = []

        def _poblar_lb(filtro=''):
            lb.delete(0, 'end'); _vis_proc.clear()
            for rfc in sorted(_todos_rfcs_proc):
                if filtro.upper() in rfc.upper():
                    _vis_proc.append(rfc); lb.insert('end', rfc)
            for i, rfc in enumerate(_vis_proc):
                if _rfc_proc_vars.get(rfc) and _rfc_proc_vars[rfc].get():
                    lb.selection_set(i)

        busq_e.bind('<KeyRelease>', lambda *_: _poblar_lb(busq_e.get()))
        _poblar_lb()

        def _sel_todos():
            lb.selection_set(0, 'end')

        def _aplicar_proc():
            for v in _rfc_proc_vars.values(): v.set(False)
            for i in lb.curselection():
                rfc = _vis_proc[i]
                if rfc not in _rfc_proc_vars:
                    _rfc_proc_vars[rfc] = tk.BooleanVar(value=True)
                else:
                    _rfc_proc_vars[rfc].set(True)
            _actualizar_rfc_proc_label()
            pop.destroy()

        def _limpiar_proc():
            for v in _rfc_proc_vars.values(): v.set(False)
            lb.selection_clear(0, 'end')
            _actualizar_rfc_proc_label()

        bfr = tk.Frame(pop, bg=_BG); bfr.pack(fill='x', padx=8, pady=6)
        ttk.Button(bfr, text="✔ Aplicar",    style="G.TButton", command=_aplicar_proc).pack(side='left', padx=(0, 4))
        ttk.Button(bfr, text="☑ Todos",      style="S.TButton", command=_sel_todos).pack(side='left', padx=(0, 4))
        ttk.Button(bfr, text="✖ Limpiar",    style="S.TButton", command=_limpiar_proc).pack(side='left')
        ttk.Button(bfr, text="✕",            style="S.TButton", width=3, command=pop.destroy).pack(side='right')
        pop.bind('<Return>', lambda *_: _aplicar_proc())
        pop.bind('<Escape>', lambda *_: pop.destroy())

    rfc_f = tk.Frame(tb, bg=_CARD)
    rfc_f.grid(row=0, column=4, padx=(0, 12))
    tk.Label(rfc_f, text="RFC PROCESO", bg=_CARD, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w', pady=(0, 1))
    _rfc_proc_btn = tk.Button(rfc_f, textvariable=_rfc_proc_btn_var,
                               font=("Segoe UI", 9), bg=_CARD, fg=_FG,
                               activebackground=_BDR, activeforeground=_FG,
                               relief='flat', bd=1, width=22,
                               highlightthickness=0, cursor='hand2',
                               command=_abrir_popup_rfc_proc)
    _rfc_proc_btn.pack()

    # Compatibilidad: rfc_var se mantiene para guardar cfg (guarda primer RFC o 'Todos')
    rfc_var = tk.StringVar(value=_cfg.get('rfc_sel', 'Todos'))

    sep3 = tk.Frame(tb, bg=_LINE, width=1, height=24)
    sep3.grid(row=0, column=5, sticky='ns', padx=(0, 12))

    # Búsqueda con ícono integrado
    busq_f = tk.Frame(tb, bg=_CARD)
    busq_f.grid(row=0, column=6, sticky='ew', padx=(0, 4))
    tk.Label(busq_f, text="BÚSQUEDA", bg=_CARD, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w', pady=(0, 1))
    busq_row = tk.Frame(busq_f, bg=_BDR, pady=2, padx=4)
    busq_row.pack(fill='x')
    tk.Label(busq_row, text="⌕", font=("Segoe UI", 10), bg=_BDR,
             fg=_FG3).pack(side='left', padx=(0, 4))
    tk.Entry(busq_row, textvariable=busq_var,
             font=("Segoe UI", 9), bg=_BDR, fg=_FG,
             insertbackground=_TEAL, relief='flat', bd=0, width=26
             ).pack(side='left', fill='x', expand=True)
    tk.Label(busq_row, text="✕", font=("Segoe UI", 9), bg=_BDR,
             fg=_FG3, cursor='hand2').pack(side='right', padx=2)
    busq_var.trace_add('write', lambda *_: _refiltrar())
    ttk.Button(tb, text="✕", style="S.TButton", width=3,
               command=lambda: busq_var.set('')).grid(row=0, column=7, padx=(0, 6))

    # Estado / indicador derecho
    lbl_estado = tk.Label(tb, text="", font=("Segoe UI", 8), bg=_CARD, fg=_FG2)
    lbl_estado.grid(row=0, column=11, sticky='e', padx=(4, 4))

    # ── Toolbar fila 2: filtros de resultados (2 filas con pack) ────────────
    # ── Toolbar fila 2: filtros de resultados ─────────────────────────────────
    tb_f = tk.Frame(root, bg=_BG, padx=10, pady=4)
    tb_f.grid(row=2, column=0, sticky='ew')
    tk.Frame(root, bg=_LINE, height=1).grid(row=2, column=0, sticky='sew')

    def _ctrl(parent, label, widget_fn, **kw):
        """Crea un grupo label+control: título arriba, widget abajo."""
        grp = tk.Frame(parent, bg=_BG)
        grp.pack(side='left', padx=(0, 6))
        tk.Label(grp, text=label, bg=_BG, fg=_FG3,
                 font=("Segoe UI", 6, "bold")).pack(anchor='w')
        w = widget_fn(grp, **kw)
        w.pack(anchor='w')
        return w, grp

    def _sep_v(parent):
        tk.Frame(parent, bg=_LINE, width=1).pack(side='left', fill='y',
                                                  padx=(2, 6), pady=2)

    # ── Fila 1: deducibilidad + excl + RFC + régimen + forma pago + limpiar ──
    f1 = tk.Frame(tb_f, bg=_BG); f1.pack(fill='x')

    # DEDUCIB. — multi-select
    _DED_OPTS = ['DEDUCIBLE', 'NO DEDUCIBLE', 'REVISIÓN', 'DEDUCCIÓN PERSONAL', 'POR DEFINIR', 'N/A']
    _ded_vars = {o: tk.BooleanVar(value=False) for o in _DED_OPTS}

    def _actualizar_ded_label():
        sel = [o for o in _DED_OPTS if _ded_vars[o].get()]
        if not sel:          _ded_btn_var.set('Todos ▾')
        elif len(sel) == 1:  _ded_btn_var.set(f'{sel[0][:14]} ▾')
        else:                _ded_btn_var.set(f'{len(sel)} sel. ▾')
        try: _refiltrar()
        except NameError: pass

    def _get_ded_set():
        return {o for o in _DED_OPTS if _ded_vars[o].get()}

    def _limpiar_ded():
        for v in _ded_vars.values(): v.set(False)
        _actualizar_ded_label()

    _ded_grp = tk.Frame(f1, bg=_BG); _ded_grp.pack(side='left', padx=(0, 4))
    tk.Label(_ded_grp, text='DEDUCIB.', bg=_BG, fg=_FG3,
             font=('Segoe UI', 6, 'bold')).pack(anchor='w')
    _ded_btn = tk.Menubutton(_ded_grp, textvariable=_ded_btn_var,
                              font=('Segoe UI', 8), bg=_CARD, fg=_FG,
                              activebackground=_BDR, activeforeground=_FG,
                              relief='flat', bd=1, width=14,
                              highlightthickness=0, cursor='hand2')
    _ded_btn.pack(anchor='w')
    _ded_menu = tk.Menu(_ded_btn, tearoff=0, bg=_CARD, fg=_FG,
                        activebackground=_TEAL, activeforeground=_BG,
                        selectcolor=_TEAL, font=('Segoe UI', 9))
    _ded_btn.configure(menu=_ded_menu)
    for _o in _DED_OPTS:
        _ded_menu.add_checkbutton(label=_o, variable=_ded_vars[_o],
                                   onvalue=True, offvalue=False,
                                   selectcolor=_TEAL,
                                   activebackground=_TEAL, activeforeground=_BG,
                                   command=_actualizar_ded_label)
    _ded_menu.add_separator()
    _ded_menu.add_command(label='✖ Limpiar', activebackground=_C_BAD,
                           activeforeground=_FG, command=_limpiar_ded)

    # EXCL. deducibilidad (Menubutton)
    _EXCL_OPTIONS = ['DEDUCIBLE', 'NO DEDUCIBLE', 'REVISIÓN', 'DEDUCCIÓN PERSONAL', 'POR DEFINIR', 'N/A']
    _excl_vars    = {opt: tk.BooleanVar(value=False) for opt in _EXCL_OPTIONS}
    _excl_btn_var = tk.StringVar(value="Ninguna ▾")

    def _actualizar_excl_label():
        sel = [o for o in _EXCL_OPTIONS if _excl_vars[o].get()]
        if not sel:                          _excl_btn_var.set("Ninguna ▾")
        elif len(sel) == len(_EXCL_OPTIONS): _excl_btn_var.set("Todas ▾")
        elif len(sel) == 1:                  _excl_btn_var.set(f"{sel[0][:12]} ▾")
        else:                                _excl_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _limpiar_excl_deduc():
        for v in _excl_vars.values(): v.set(False)
        _actualizar_excl_label()

    def _get_excl_set():
        return {opt for opt, var in _excl_vars.items() if var.get()}

    _excl_grp = tk.Frame(f1, bg=_BG); _excl_grp.pack(side='left', padx=(0, 6))
    tk.Label(_excl_grp, text="EXCL.", bg=_BG, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    _excl_btn = tk.Menubutton(_excl_grp, textvariable=_excl_btn_var,
                               font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                               activebackground=_BDR, activeforeground=_FG,
                               relief='flat', bd=1, width=10,
                               highlightthickness=0, cursor='hand2')
    _excl_btn.pack(anchor='w')
    _excl_menu = tk.Menu(_excl_btn, tearoff=0, bg=_CARD, fg=_FG,
                         activebackground=_TEAL, activeforeground=_BG,
                         selectcolor=_TEAL, font=("Segoe UI", 9))
    _excl_btn.configure(menu=_excl_menu)
    for _opt in _EXCL_OPTIONS:
        _excl_menu.add_checkbutton(label=_opt, variable=_excl_vars[_opt],
                                   onvalue=True, offvalue=False, selectcolor=_TEAL,
                                   activebackground=_TEAL, activeforeground=_BG,
                                   command=_actualizar_excl_label)
    _excl_menu.add_separator()
    _excl_menu.add_command(label="✖ Limpiar", activebackground=_C_BAD,
                           activeforeground=_FG, command=_limpiar_excl_deduc)
    _actualizar_excl_label()

    _sep_v(f1)

    # RFC+
    # RFC+ — popup con buscador (igual que RFC-)
    _rfc_inc_btn_var = tk.StringVar(value="Todos ▾")
    _rfc_inc_vars    = {}   # rfc → BooleanVar
    _todos_rfcs_inc  = []

    _rfc_inc_grp = tk.Frame(f1, bg=_BG); _rfc_inc_grp.pack(side='left', padx=(0, 6))
    tk.Label(_rfc_inc_grp, text="RFC+", bg=_BG, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    _rfc_inc_btn = tk.Button(_rfc_inc_grp, textvariable=_rfc_inc_btn_var,
                              font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                              activebackground=_BDR, activeforeground=_FG,
                              relief='flat', bd=1, width=14,
                              highlightthickness=0, cursor='hand2')
    _rfc_inc_btn.pack(anchor='w')

    def _actualizar_rfc_inc_label():
        sel = [r for r, v in _rfc_inc_vars.items() if v.get()]
        if not sel:         _rfc_inc_btn_var.set("Todos ▾")
        elif len(sel) == 1: _rfc_inc_btn_var.set(f"{sel[0][:14]} ▾")
        else:               _rfc_inc_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_rfc_inc_set():
        return {r for r, v in _rfc_inc_vars.items() if v.get()}

    def _abrir_popup_rfc_inc():
        pop = tk.Toplevel(root)
        pop.title("RFC Incluir"); pop.configure(bg=_BG)
        pop.resizable(False, False)
        bx = _rfc_inc_btn.winfo_rootx(); by = _rfc_inc_btn.winfo_rooty()
        pop.geometry(f"280x320+{bx}+{by+28}")
        pop.grab_set()
        tk.Label(pop, text="Buscar RFC:", bg=_BG, fg=_FG2,
                 font=("Segoe UI", 8)).pack(padx=8, pady=(8,2), anchor='w')
        busq_e = tk.Entry(pop, font=("Consolas", 9), bg=_CARD, fg=_FG,
                          insertbackground=_FG, relief='flat', bd=4)
        busq_e.pack(fill='x', padx=8, pady=(0,4))
        busq_e.focus_set()
        frm = tk.Frame(pop, bg=_BG); frm.pack(fill='both', expand=True, padx=8)
        frm.rowconfigure(0, weight=1); frm.columnconfigure(0, weight=1)
        lb = tk.Listbox(frm, selectmode='multiple', exportselection=False,
                        font=("Consolas", 9), bg=_CARD, fg=_FG,
                        selectbackground=_TEAL, selectforeground=_BG,
                        relief='flat', bd=0, activestyle='none', highlightthickness=0)
        sb2 = ttk.Scrollbar(frm, orient='vertical', command=lb.yview)
        lb.configure(yscrollcommand=sb2.set)
        lb.grid(row=0, column=0, sticky='nsew'); sb2.grid(row=0, column=1, sticky='ns')
        _vis = []
        def _poblar_lb_inc(filtro=''):
            lb.delete(0, 'end'); _vis.clear()
            for rfc in sorted(_todos_rfcs_inc):
                if filtro.upper() in rfc.upper():
                    _vis.append(rfc); lb.insert('end', rfc)
            for i, rfc in enumerate(_vis):
                if _rfc_inc_vars.get(rfc) and _rfc_inc_vars[rfc].get():
                    lb.selection_set(i)
        busq_e.bind('<KeyRelease>', lambda *_: _poblar_lb_inc(busq_e.get()))
        _poblar_lb_inc()
        def _aplicar_inc():
            for v in _rfc_inc_vars.values(): v.set(False)
            for i in lb.curselection():
                rfc = _vis[i]
                if rfc not in _rfc_inc_vars: _rfc_inc_vars[rfc] = tk.BooleanVar(value=True)
                else: _rfc_inc_vars[rfc].set(True)
            _actualizar_rfc_inc_label(); pop.destroy()
        def _limpiar_inc():
            for v in _rfc_inc_vars.values(): v.set(False)
            lb.selection_clear(0, 'end'); _actualizar_rfc_inc_label()
        bfr = tk.Frame(pop, bg=_BG); bfr.pack(fill='x', padx=8, pady=6)
        ttk.Button(bfr, text="✔ Aplicar", style="G.TButton", command=_aplicar_inc).pack(side='left', padx=(0,4))
        ttk.Button(bfr, text="✖ Limpiar", style="S.TButton", command=_limpiar_inc).pack(side='left')
        ttk.Button(bfr, text="✕", style="S.TButton", width=3, command=pop.destroy).pack(side='right')
        pop.bind('<Return>', lambda *_: _aplicar_inc()); pop.bind('<Escape>', lambda *_: pop.destroy())

    _rfc_inc_btn.configure(command=_abrir_popup_rfc_inc)

    def _rebuild_rfc_inc_menu(rfcs):
        rfcs_upper = [r.upper() for r in rfcs]
        _todos_rfcs_inc.clear(); _todos_rfcs_inc.extend(sorted(rfcs_upper))
        # Purgar RFCs que ya no pertenecen a la lista actual (evita RFC fantasmas)
        for r in list(_rfc_inc_vars.keys()):
            if r not in rfcs_upper:
                del _rfc_inc_vars[r]
        for rfc in rfcs_upper:
            if rfc not in _rfc_inc_vars:
                _rfc_inc_vars[rfc] = tk.BooleanVar(value=False)

    # RFC- (excluir, popup listbox)
    _excl_rfc_btn_var = tk.StringVar(value="RFC- ▾")
    _excl_rfc_grp = tk.Frame(f1, bg=_BG); _excl_rfc_grp.pack(side='left', padx=(0, 6))
    tk.Label(_excl_rfc_grp, text="RFC-", bg=_BG, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    _excl_rfc_btn = tk.Button(_excl_rfc_grp, textvariable=_excl_rfc_btn_var,
                               font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                               activebackground=_BDR, activeforeground=_FG,
                               relief='flat', bd=1, width=12,
                               highlightthickness=0, cursor='hand2')
    _excl_rfc_btn.pack(anchor='w')

    _todos_rfcs_excl = []

    def _actualizar_excl_rfc_label():
        sel = [rfc for rfc, v in _excl_rfc_vars.items() if v.get()]
        if not sel:         _excl_rfc_btn_var.set("RFC- ▾")
        elif len(sel) == 1: _excl_rfc_btn_var.set(f"{sel[0][:12]} ▾")
        else:               _excl_rfc_btn_var.set(f"{len(sel)} excl. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_excl_rfc_set():
        return {rfc for rfc, v in _excl_rfc_vars.items() if v.get()}

    def _abrir_popup_excl_rfc():
        pop = tk.Toplevel(root)
        pop.title("RFC Excluir"); pop.configure(bg=_BG)
        pop.resizable(False, False)
        bx = _excl_rfc_btn.winfo_rootx(); by = _excl_rfc_btn.winfo_rooty()
        pop.geometry(f"280x320+{bx}+{by+28}")
        pop.grab_set()
        tk.Label(pop, text="Buscar RFC:", bg=_BG, fg=_FG2,
                 font=("Segoe UI", 8)).pack(padx=8, pady=(8,2), anchor='w')
        busq_e = tk.Entry(pop, font=("Consolas", 9), bg=_CARD, fg=_FG,
                          insertbackground=_FG, relief='flat', bd=4)
        busq_e.pack(fill='x', padx=8, pady=(0,4))
        busq_e.focus_set()
        frm = tk.Frame(pop, bg=_BG); frm.pack(fill='both', expand=True, padx=8)
        frm.rowconfigure(0, weight=1); frm.columnconfigure(0, weight=1)
        lb = tk.Listbox(frm, selectmode='multiple', exportselection=False,
                        font=("Consolas", 9), bg=_CARD, fg=_FG,
                        selectbackground=_TEAL, selectforeground=_BG,
                        relief='flat', bd=0, activestyle='none', highlightthickness=0)
        sb2 = ttk.Scrollbar(frm, orient='vertical', command=lb.yview)
        lb.configure(yscrollcommand=sb2.set)
        lb.grid(row=0, column=0, sticky='nsew'); sb2.grid(row=0, column=1, sticky='ns')
        _visible_rfcs = []
        def _poblar_lb(filtro=''):
            lb.delete(0, 'end'); _visible_rfcs.clear()
            for rfc in sorted(_todos_rfcs_excl):
                if filtro.upper() in rfc.upper():
                    _visible_rfcs.append(rfc); lb.insert('end', rfc)
            for i, rfc in enumerate(_visible_rfcs):
                if _excl_rfc_vars.get(rfc) and _excl_rfc_vars[rfc].get():
                    lb.selection_set(i)
        busq_e.bind('<KeyRelease>', lambda *_: _poblar_lb(busq_e.get()))
        _poblar_lb()
        def _aplicar():
            for v in _excl_rfc_vars.values(): v.set(False)
            for i in lb.curselection():
                rfc = _visible_rfcs[i]
                if rfc not in _excl_rfc_vars: _excl_rfc_vars[rfc] = tk.BooleanVar(value=True)
                else: _excl_rfc_vars[rfc].set(True)
            _actualizar_excl_rfc_label(); pop.destroy()
        def _limpiar_p():
            for v in _excl_rfc_vars.values(): v.set(False)
            lb.selection_clear(0, 'end'); _actualizar_excl_rfc_label()
        bfr = tk.Frame(pop, bg=_BG); bfr.pack(fill='x', padx=8, pady=6)
        ttk.Button(bfr, text="✔ Aplicar", style="G.TButton", command=_aplicar).pack(side='left', padx=(0,4))
        ttk.Button(bfr, text="✖ Limpiar", style="S.TButton", command=_limpiar_p).pack(side='left')
        ttk.Button(bfr, text="✕", style="S.TButton", width=3, command=pop.destroy).pack(side='right')
        pop.bind('<Return>', lambda *_: _aplicar()); pop.bind('<Escape>', lambda *_: pop.destroy())

    _excl_rfc_btn.configure(command=_abrir_popup_excl_rfc)

    def _rebuild_excl_rfc_menu(rfcs):
        rfcs_upper = [r.upper() for r in rfcs]
        _todos_rfcs_excl.clear(); _todos_rfcs_excl.extend(sorted(rfcs_upper))
        # Purgar RFCs que ya no pertenecen a la lista actual (evita RFC fantasmas)
        for r in list(_excl_rfc_vars.keys()):
            if r not in rfcs_upper:
                del _excl_rfc_vars[r]
        for rfc in rfcs_upper:
            if rfc not in _excl_rfc_vars:
                _excl_rfc_vars[rfc] = tk.BooleanVar(value=False)
        return {rfc for rfc, v in _excl_rfc_vars.items() if v.get()}

    _sep_v(f1)

    # RÉGIMEN — multi-select
    _reg_vars = {}

    def _actualizar_reg_label():
        sel = [v for v, bv in _reg_vars.items() if bv.get()]
        if not sel:          _reg_btn_var.set('Todos ▾')
        elif len(sel) == 1:  _reg_btn_var.set(f'{sel[0][:14]} ▾')
        else:                _reg_btn_var.set(f'{len(sel)} sel. ▾')
        try: _refiltrar()
        except NameError: pass

    def _get_reg_set():
        return {v for v, bv in _reg_vars.items() if bv.get()}

    def _limpiar_reg():
        for v in _reg_vars.values(): v.set(False)
        _actualizar_reg_label()

    def _rebuild_reg_menu(valores):
        _reg_menu.delete(0, 'end')
        for v in sorted(valores):
            if v not in _reg_vars: _reg_vars[v] = tk.BooleanVar(value=False)
            _reg_menu.add_checkbutton(label=v, variable=_reg_vars[v],
                                       onvalue=True, offvalue=False,
                                       selectcolor=_TEAL,
                                       activebackground=_TEAL, activeforeground=_BG,
                                       command=_actualizar_reg_label)
        _reg_menu.add_separator()
        _reg_menu.add_command(label='✖ Limpiar', activebackground=_C_BAD,
                               activeforeground=_FG, command=_limpiar_reg)

    _reg_grp = tk.Frame(f1, bg=_BG); _reg_grp.pack(side='left', padx=(0, 4))
    tk.Label(_reg_grp, text='RÉGIMEN', bg=_BG, fg=_FG3,
             font=('Segoe UI', 6, 'bold')).pack(anchor='w')
    _reg_btn = tk.Menubutton(_reg_grp, textvariable=_reg_btn_var,
                              font=('Segoe UI', 8), bg=_CARD, fg=_FG,
                              activebackground=_BDR, activeforeground=_FG,
                              relief='flat', bd=1, width=14,
                              highlightthickness=0, cursor='hand2')
    _reg_btn.pack(anchor='w')
    _reg_menu = tk.Menu(_reg_btn, tearoff=0, bg=_CARD, fg=_FG,
                        activebackground=_TEAL, activeforeground=_BG,
                        selectcolor=_TEAL, font=('Segoe UI', 9))
    _reg_btn.configure(menu=_reg_menu)

    _sep_v(f1)

    # F.PAGO — multi-select inclusión
    _forma_inc_vars = {}

    def _actualizar_forma_inc_label():
        sel = [v for v, bv in _forma_inc_vars.items() if bv.get()]
        if not sel:          _forma_inc_btn_var.set('Todos ▾')
        elif len(sel) == 1:  _forma_inc_btn_var.set(f'{sel[0][:11]} ▾')
        else:                _forma_inc_btn_var.set(f'{len(sel)} sel. ▾')
        try: _refiltrar()
        except NameError: pass

    def _get_forma_inc_set():
        return {v for v, bv in _forma_inc_vars.items() if bv.get()}

    def _limpiar_forma_inc():
        for v in _forma_inc_vars.values(): v.set(False)
        _actualizar_forma_inc_label()

    def _rebuild_forma_inc_menu(valores):
        _forma_inc_menu.delete(0, 'end')
        for v in sorted(valores):
            if v not in _forma_inc_vars: _forma_inc_vars[v] = tk.BooleanVar(value=False)
            _forma_inc_menu.add_checkbutton(label=v, variable=_forma_inc_vars[v],
                                             onvalue=True, offvalue=False,
                                             selectcolor=_TEAL,
                                             activebackground=_TEAL, activeforeground=_BG,
                                             command=_actualizar_forma_inc_label)
        _forma_inc_menu.add_separator()
        _forma_inc_menu.add_command(label='✖ Limpiar', activebackground=_C_BAD,
                                     activeforeground=_FG, command=_limpiar_forma_inc)

    _forma_inc_grp = tk.Frame(f1, bg=_BG); _forma_inc_grp.pack(side='left', padx=(0, 4))
    tk.Label(_forma_inc_grp, text='F.PAGO', bg=_BG, fg=_FG3,
             font=('Segoe UI', 6, 'bold')).pack(anchor='w')
    _forma_inc_btn = tk.Menubutton(_forma_inc_grp, textvariable=_forma_inc_btn_var,
                                    font=('Segoe UI', 8), bg=_CARD, fg=_FG,
                                    activebackground=_BDR, activeforeground=_FG,
                                    relief='flat', bd=1, width=11,
                                    highlightthickness=0, cursor='hand2')
    _forma_inc_btn.pack(anchor='w')
    _forma_inc_menu = tk.Menu(_forma_inc_btn, tearoff=0, bg=_CARD, fg=_FG,
                               activebackground=_TEAL, activeforeground=_BG,
                               selectcolor=_TEAL, font=('Segoe UI', 9))
    _forma_inc_btn.configure(menu=_forma_inc_menu)

    _excl_forma_vars   = {}
    _todos_formas_excl = []
    _excl_forma_btn_var = tk.StringVar(value="F- ▾")

    def _actualizar_excl_forma_label():
        sel = [f for f, v in _excl_forma_vars.items() if v.get()]
        if not sel:         _excl_forma_btn_var.set("F- ▾")
        elif len(sel) == 1: _excl_forma_btn_var.set(f"{sel[0][:10]} ▾")
        else:               _excl_forma_btn_var.set(f"{len(sel)} excl. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_excl_forma_set():
        return {f for f, v in _excl_forma_vars.items() if v.get()}

    _excl_forma_grp = tk.Frame(f1, bg=_BG); _excl_forma_grp.pack(side='left', padx=(0, 4))
    tk.Label(_excl_forma_grp, text="F.PAGO-", bg=_BG, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    _excl_forma_btn = tk.Menubutton(_excl_forma_grp, textvariable=_excl_forma_btn_var,
                                    font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                                    activebackground=_BDR, activeforeground=_FG,
                                    relief='flat', bd=1, width=10,
                                    highlightthickness=0, cursor='hand2')
    _excl_forma_btn.pack(anchor='w')
    _excl_forma_menu = tk.Menu(_excl_forma_btn, tearoff=0, bg=_CARD, fg=_FG,
                               activebackground=_TEAL, activeforeground=_BG,
                               selectcolor=_TEAL, font=("Segoe UI", 9))
    _excl_forma_btn.configure(menu=_excl_forma_menu)

    def _rebuild_excl_forma_menu(formas):
        _excl_forma_menu.delete(0, 'end')
        _todos_formas_excl.clear(); _todos_formas_excl.extend(sorted(formas))
        for f in sorted(formas):
            if f not in _excl_forma_vars:
                _excl_forma_vars[f] = tk.BooleanVar(value=False)
            _excl_forma_menu.add_checkbutton(
                label=f, variable=_excl_forma_vars[f],
                onvalue=True, offvalue=False, selectcolor=_TEAL,
                activebackground=_TEAL, activeforeground=_BG,
                command=_actualizar_excl_forma_label)
        _excl_forma_menu.add_separator()
        _excl_forma_menu.add_command(label="✖ Limpiar",
                                     activebackground=_C_BAD, activeforeground=_FG,
                                     command=_limpiar_excl_forma)

    def _limpiar_excl_forma():
        for v in _excl_forma_vars.values(): v.set(False)
        _actualizar_excl_forma_label()

    # Botón limpiar (extremo derecho fila 1)
    _limpiar_grp = tk.Frame(f1, bg=_BG); _limpiar_grp.pack(side='right', padx=(4, 0))
    tk.Label(_limpiar_grp, text="", bg=_BG, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')  # espacio vacío para alinear
    ttk.Button(_limpiar_grp, text="↺ Limpiar", style="S.TButton",
               command=lambda: [_limpiar_mes_m(), _limpiar_mes_c(),
                                filtro_anio_emi_v.set('Todos'), filtro_anio_cob_v.set('Todos'),
                                _limpiar_ded(), _limpiar_excl_deduc(),
                                [v.set(False) for v in _rfc_inc_vars.values()],
                                _actualizar_rfc_inc_label(),
                                [v.set(False) for v in _excl_rfc_vars.values()],
                                _actualizar_excl_rfc_label(),
                                _limpiar_reg(), _limpiar_forma_inc(),
                                _limpiar_excl_forma(), _limpiar_met_cob(),
                                _limpiar_edo_flu(), busq_var.set(''),
                                _refiltrar()]
               ).pack(anchor='w')

    # ── Fila 2: fechas + método cobro + estado flujo ──────────────────────────
    tk.Frame(tb_f, bg=_LINE, height=1).pack(fill='x', pady=(3, 0))
    f2 = tk.Frame(tb_f, bg=_BG); f2.pack(fill='x', pady=(3, 0))

    # ── A/M EMIT. — Menubutton multi-selección ──────────────────────────────
    _mes_m_vars    = {}   # mes → BooleanVar
    _mes_m_btn_var = tk.StringVar(value="Todos ▾")

    _mes_m_grp = tk.Frame(f2, bg=_BG); _mes_m_grp.pack(side='left', padx=(0, 6))
    tk.Label(_mes_m_grp, text="A/M EMIT.", bg=_BG, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    _mes_m_menu_btn = tk.Menubutton(_mes_m_grp, textvariable=_mes_m_btn_var,
                                     font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                                     activebackground=_BDR, activeforeground=_FG,
                                     relief='flat', bd=1, width=10,
                                     highlightthickness=0, cursor='hand2')
    _mes_m_menu_btn.pack(anchor='w')
    _mes_m_menu = tk.Menu(_mes_m_menu_btn, tearoff=0, bg=_CARD, fg=_FG,
                          activebackground=_TEAL, activeforeground=_BG,
                          selectcolor=_TEAL, font=("Segoe UI", 9))
    _mes_m_menu_btn.configure(menu=_mes_m_menu)

    def _actualizar_mes_m_label():
        sel = [m for m, v in _mes_m_vars.items() if v.get()]
        if not sel:         _mes_m_btn_var.set("Todos ▾")
        elif len(sel) == 1: _mes_m_btn_var.set(f"{sel[0]} ▾")
        else:               _mes_m_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_mes_m_set():
        s = {m for m, v in _mes_m_vars.items() if v.get()}
        return s  # vacío = Todos

    def _limpiar_mes_m():
        for v in _mes_m_vars.values(): v.set(False)
        _actualizar_mes_m_label()

    def _rebuild_mes_m_menu(meses):
        _mes_m_menu.delete(0, 'end')
        for m in meses:
            if m not in _mes_m_vars: _mes_m_vars[m] = tk.BooleanVar(value=False)
            _mes_m_menu.add_checkbutton(label=m, variable=_mes_m_vars[m],
                                         onvalue=True, offvalue=False, selectcolor=_TEAL,
                                         activebackground=_TEAL, activeforeground=_BG,
                                         command=_actualizar_mes_m_label)
        _mes_m_menu.add_separator()
        _mes_m_menu.add_command(label="✖ Limpiar", activebackground=_C_BAD,
                                 activeforeground=_FG, command=_limpiar_mes_m)

    # AÑO EMIT.
    cb_anio_emi, _ = _ctrl(f2, "AÑO EMIT.",
        lambda p, **k: ttk.Combobox(p, textvariable=filtro_anio_emi_v,
                                    width=6, state='readonly'))
    cb_anio_emi['values'] = ['Todos']
    cb_anio_emi.bind('<<ComboboxSelected>>', lambda *_: _refiltrar())

    _sep_v(f2)

    # ── A/M COB. — Menubutton multi-selección ───────────────────────────────
    _mes_c_vars    = {}   # mes → BooleanVar
    _mes_c_btn_var = tk.StringVar(value="Todos ▾")

    _mes_c_grp = tk.Frame(f2, bg=_BG); _mes_c_grp.pack(side='left', padx=(0, 6))
    tk.Label(_mes_c_grp, text="A/M COB.", bg=_BG, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    _mes_c_menu_btn = tk.Menubutton(_mes_c_grp, textvariable=_mes_c_btn_var,
                                     font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                                     activebackground=_BDR, activeforeground=_FG,
                                     relief='flat', bd=1, width=10,
                                     highlightthickness=0, cursor='hand2')
    _mes_c_menu_btn.pack(anchor='w')
    _mes_c_menu = tk.Menu(_mes_c_menu_btn, tearoff=0, bg=_CARD, fg=_FG,
                          activebackground=_TEAL, activeforeground=_BG,
                          selectcolor=_TEAL, font=("Segoe UI", 9))
    _mes_c_menu_btn.configure(menu=_mes_c_menu)

    def _actualizar_mes_c_label():
        sel = [m for m, v in _mes_c_vars.items() if v.get()]
        if not sel:         _mes_c_btn_var.set("Todos ▾")
        elif len(sel) == 1: _mes_c_btn_var.set(f"{sel[0]} ▾")
        else:               _mes_c_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_mes_c_set():
        return {m for m, v in _mes_c_vars.items() if v.get()}  # vacío = Todos

    def _limpiar_mes_c():
        for v in _mes_c_vars.values(): v.set(False)
        _actualizar_mes_c_label()

    def _rebuild_mes_c_menu(meses):
        _mes_c_menu.delete(0, 'end')
        for m in meses:
            if m not in _mes_c_vars: _mes_c_vars[m] = tk.BooleanVar(value=False)
            _mes_c_menu.add_checkbutton(label=m, variable=_mes_c_vars[m],
                                         onvalue=True, offvalue=False, selectcolor=_TEAL,
                                         activebackground=_TEAL, activeforeground=_BG,
                                         command=_actualizar_mes_c_label)
        _mes_c_menu.add_separator()
        _mes_c_menu.add_command(label="✖ Limpiar", activebackground=_C_BAD,
                                 activeforeground=_FG, command=_limpiar_mes_c)

    # AÑO COB.
    cb_anio_cob, _ = _ctrl(f2, "AÑO COB.",
        lambda p, **k: ttk.Combobox(p, textvariable=filtro_anio_cob_v,
                                    width=6, state='readonly'))
    cb_anio_cob['values'] = ['Todos']
    cb_anio_cob.bind('<<ComboboxSelected>>', lambda *_: _refiltrar())

    _sep_v(f2)

    # MÉT.COB. — multiselección
    _met_cob_vars    = {}
    _met_cob_btn_var = tk.StringVar(value="Todos ▾")

    def _actualizar_met_cob_label():
        sel = [v for v, bv in _met_cob_vars.items() if bv.get()]
        if not sel:          _met_cob_btn_var.set("Todos ▾")
        elif len(sel) == 1:  _met_cob_btn_var.set(f"{sel[0]} ▾")
        else:                _met_cob_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_met_cob_set():
        return {v for v, bv in _met_cob_vars.items() if bv.get()}

    _met_grp = tk.Frame(f2, bg=_BG); _met_grp.pack(side='left', padx=(0, 6))
    tk.Label(_met_grp, text="MÉT.COB.", bg=_BG, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    _met_cob_btn = tk.Menubutton(_met_grp, textvariable=_met_cob_btn_var,
                                  font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                                  activebackground=_BDR, activeforeground=_FG,
                                  relief='flat', bd=1, width=9,
                                  highlightthickness=0, cursor='hand2')
    _met_cob_btn.pack(anchor='w')
    _met_cob_menu = tk.Menu(_met_cob_btn, tearoff=0, bg=_CARD, fg=_FG,
                             activebackground=_TEAL, activeforeground=_BG,
                             selectcolor=_TEAL, font=("Segoe UI", 9))
    _met_cob_btn.configure(menu=_met_cob_menu)

    def _rebuild_met_cob_menu(valores):
        _met_cob_menu.delete(0, 'end')
        for v in sorted(valores):
            if v not in _met_cob_vars:
                _met_cob_vars[v] = tk.BooleanVar(value=False)
            _met_cob_menu.add_checkbutton(
                label=v, variable=_met_cob_vars[v],
                onvalue=True, offvalue=False, selectcolor=_TEAL,
                activebackground=_TEAL, activeforeground=_BG,
                command=_actualizar_met_cob_label)
        _met_cob_menu.add_separator()
        _met_cob_menu.add_command(label="✖ Limpiar",
                                   activebackground=_C_BAD, activeforeground=_FG,
                                   command=_limpiar_met_cob)

    def _limpiar_met_cob():
        for bv in _met_cob_vars.values(): bv.set(False)
        _actualizar_met_cob_label()

    # EDO.FLUJO — multi-select
    _edo_flu_vars = {}

    def _actualizar_edo_flu_label():
        sel = [v for v, bv in _edo_flu_vars.items() if bv.get()]
        if not sel:          _edo_flu_btn_var.set('Todos ▾')
        elif len(sel) == 1:  _edo_flu_btn_var.set(f'{sel[0][:12]} ▾')
        else:                _edo_flu_btn_var.set(f'{len(sel)} sel. ▾')
        try: _refiltrar()
        except NameError: pass

    def _get_edo_flu_set():
        return {v for v, bv in _edo_flu_vars.items() if bv.get()}

    def _limpiar_edo_flu():
        for v in _edo_flu_vars.values(): v.set(False)
        _actualizar_edo_flu_label()

    def _rebuild_edo_flu_menu(valores):
        _edo_flu_menu.delete(0, 'end')
        for v in sorted(valores):
            if v not in _edo_flu_vars: _edo_flu_vars[v] = tk.BooleanVar(value=False)
            _edo_flu_menu.add_checkbutton(label=v, variable=_edo_flu_vars[v],
                                           onvalue=True, offvalue=False,
                                           selectcolor=_TEAL,
                                           activebackground=_TEAL, activeforeground=_BG,
                                           command=_actualizar_edo_flu_label)
        _edo_flu_menu.add_separator()
        _edo_flu_menu.add_command(label='✖ Limpiar', activebackground=_C_BAD,
                                   activeforeground=_FG, command=_limpiar_edo_flu)

    _edo_flu_grp = tk.Frame(f2, bg=_BG); _edo_flu_grp.pack(side='left', padx=(0, 4))
    tk.Label(_edo_flu_grp, text='EDO.FLUJO', bg=_BG, fg=_FG3,
             font=('Segoe UI', 6, 'bold')).pack(anchor='w')
    _edo_flu_btn = tk.Menubutton(_edo_flu_grp, textvariable=_edo_flu_btn_var,
                                  font=('Segoe UI', 8), bg=_CARD, fg=_FG,
                                  activebackground=_BDR, activeforeground=_FG,
                                  relief='flat', bd=1, width=12,
                                  highlightthickness=0, cursor='hand2')
    _edo_flu_btn.pack(anchor='w')
    _edo_flu_menu = tk.Menu(_edo_flu_btn, tearoff=0, bg=_CARD, fg=_FG,
                             activebackground=_TEAL, activeforeground=_BG,
                             selectcolor=_TEAL, font=('Segoe UI', 9))
    _edo_flu_btn.configure(menu=_edo_flu_menu)

    _todos_meses_m = []
    _todos_meses_c = []

    def _sync_meses_anio(*_):
        ae = filtro_anio_emi_v.get()
        ac = filtro_anio_cob_v.get()
        fil_m = [m for m in _todos_meses_m if ae == 'Todos' or m[:4] == ae]
        fil_c = [m for m in _todos_meses_c if ac == 'Todos' or m[:4] == ac]
        _rebuild_mes_m_menu(fil_m)
        _rebuild_mes_c_menu(fil_c)
        # Quitar selecciones que ya no están disponibles
        for m, v in list(_mes_m_vars.items()):
            if v.get() and m not in fil_m: v.set(False)
        for m, v in list(_mes_c_vars.items()):
            if v.get() and m not in fil_c: v.set(False)
        _actualizar_mes_m_label(); _actualizar_mes_c_label()

    filtro_anio_emi_v.trace_add('write', _sync_meses_anio)
    filtro_anio_cob_v.trace_add('write', _sync_meses_anio)

    # ── Barra de tarjetas de totales (root row=3) ───────────────────────────
    tb_tot = tk.Frame(root, bg=_CARD, padx=8, pady=6)
    tb_tot.grid(row=3, column=0, sticky='ew'); tb_tot.columnconfigure(0, weight=1)
    tk.Frame(root, bg=_LINE, height=1).grid(row=3, column=0, sticky='sew')

    _CAMPOS_T = [('n','# Fact.'),('cobrado','Cobrado'),
                 ('b16','Base 16%'),('iva16','IVA 16%'),
                 ('b08','Base 8%'), ('iva08','IVA 8%'),
                 ('b00','Base 0%'),
                 ('noobj','No Obj'),('exento','Exento'),
                 ('ret_iva','Ret.IVA'),('ret_isr','Ret.ISR'),('bisisr','Base ISR')]

    _CARD_W = 118

    def _make_tarj_row(parent, label_txt, fg_val):
        # Etiqueta de sección con línea vertical de acento
        lbl_frm = tk.Frame(parent, bg=fg_val, width=4)
        lbl_frm.grid(row=0, column=0, sticky='ns', padx=(2, 0), pady=2)
        tk.Label(parent, text=label_txt, bg=_CARD, fg=fg_val,
                 font=('Segoe UI', 8, 'bold'), width=6, anchor='w'
                 ).grid(row=0, column=1, padx=(8, 10), pady=2, sticky='ns')
        tarj = {}
        for ci, (key, titulo) in enumerate(_CAMPOS_T, 2):
            card = tk.Frame(parent, bg=_BDR, highlightthickness=0)
            card.grid(row=0, column=ci, padx=(0, 5), pady=2, sticky='nsew')
            parent.columnconfigure(ci, minsize=_CARD_W, uniform='cards')
            # Borde superior de acento (3px)
            tk.Frame(card, bg=fg_val, height=3).pack(fill='x')
            inner = tk.Frame(card, bg=_BDR, padx=6, pady=4)
            inner.pack(fill='both', expand=True)
            tk.Label(inner, text=titulo, bg=_BDR, fg=_FG3,
                     font=('Segoe UI', 7, 'bold'), anchor='w'
                     ).pack(fill='x')
            lv = tk.Label(inner, text='—', bg=_BDR, fg=fg_val,
                          font=('Consolas', 10, 'bold'), anchor='w')
            lv.pack(fill='x', pady=(2, 0))
            tarj[key] = lv
        return tarj

    frm_e = tk.Frame(tb_tot, bg=_CARD)
    frm_e.pack(fill='x', pady=(0, 3))
    _tarj_e = _make_tarj_row(frm_e, '↑ EMIT', _C_EMI)

    frm_r = tk.Frame(tb_tot, bg=_CARD)
    frm_r.pack(fill='x')
    _tarj_r = _make_tarj_row(frm_r, '↓ REC', _C_REC)

    def _fmt_t(v): return f'${v:,.0f}' if v else '—'

    def _actualizar_barra_totales(emit, rec):
        """Suma exactamente los mismos campos que la fila de totales del treeview."""
        def _suma(lst):
            t = {c: 0.0 for c in _COLS_TOTALES_VISOR}
            for d in lst:
                for c in _COLS_TOTALES_VISOR:
                    try: t[c] += float(d.get(c) or 0)
                    except: pass
            return t
        se = _suma(emit); sr = _suma(rec)
        def _upd(tarj, s, n):
            tarj['n'].config(text=f'{n:,}')
            tarj['cobrado'].config(text=_fmt_t(s['MONTO_TOTAL_PAGADO']))
            tarj['b16'].config(text=_fmt_t(s['B16_P']))
            tarj['iva16'].config(text=_fmt_t(s['I16_P']))
            tarj['b08'].config(text=_fmt_t(s['B08_P']))
            tarj['iva08'].config(text=_fmt_t(s['I08_P']))
            tarj['b00'].config(text=_fmt_t(s['B00_P']))
            tarj['noobj'].config(text=_fmt_t(s['B_NO_OBJ_P']))
            tarj['exento'].config(text=_fmt_t(s['B_EXENTO_P']))
            tarj['ret_iva'].config(text=_fmt_t(s['IVA_RET_P']))
            tarj['ret_isr'].config(text=_fmt_t(s['ISR_RET_P']))
            tarj['bisisr'].config(text=_fmt_t(s['BASE_ISR']))
        _upd(_tarj_e, se, len(emit))
        _upd(_tarj_r, sr, len(rec))

    # ── Toolbar 4: acciones — modo cache o reprocesar ─────────────────────────
    tb2 = tk.Frame(root, bg=_CARD, padx=12, pady=7)
    tb2.grid(row=4, column=0, sticky='ew')
    tk.Frame(root, bg=_LINE, height=1).grid(row=4, column=0, sticky='new')

    # Usar pack para que no se desborde
    # Lado izquierdo: info cache
    lbl_cache_info = tk.Label(tb2, text="Sin reporte guardado",
                              font=("Segoe UI", 8), bg=_CARD, fg=_FG3, anchor='w')
    lbl_cache_info.pack(side='left', padx=(0, 12))

    tk.Frame(tb2, bg=_LINE, width=1).pack(side='left', fill='y', padx=(0, 12))

    # Botón Ver SQLite
    s.configure('Cache.TButton', background='#0d3d2e', foreground='#34d399',
                font=('Segoe UI', 9, 'bold'), borderwidth=0, padding=(12, 6))
    s.map('Cache.TButton', background=[('active', '#065f46'), ('disabled', _CARD)])
    btn_ver_cache = ttk.Button(tb2, text='🦆  Ver DuckDB',
                               style='Cache.TButton',
                               command=lambda: _cargar_cache_y_mostrar(),
                               state='disabled')
    btn_ver_cache.pack(side='left', padx=(0, 6))

    tk.Frame(tb2, bg=_LINE, width=1).pack(side='left', fill='y', padx=(0, 10))

    # Botón Re-procesar
    btn_analizar = ttk.Button(tb2, text='▶ Re-procesar XMLs',
                              style='G.TButton', command=lambda: _ejecutar(),
                              state='disabled')
    btn_analizar.pack(side='left', padx=(0, 6))

    # Botón Exportar Excel
    btn_excel = ttk.Button(tb2, text='↓ Exportar Excel',
                           style='X.TButton', command=lambda: _exportar_excel(),
                           state='disabled')
    btn_excel.pack(side='left', padx=(0, 6))

    # Botón Exportar Parquet
    btn_parquet = ttk.Button(tb2, text='↓ Exportar Parquet',
                             style='X.TButton', command=lambda: _exportar_parquet(),
                             state='disabled')
    btn_parquet.pack(side='left', padx=(0, 6))

    tk.Frame(tb2, bg=_LINE, width=1).pack(side='left', fill='y', padx=(0, 10))

    # Botón Limpiar DB — lado derecho para no confundir con acciones principales
    def _limpiar_cache_xml():
        """Borra el caché de XMLs (cfdi_cache), resultados y RAM.
        Necesario cuando se actualiza el programa para que vuelva a parsear los XMLs."""
        if not messagebox.askyesno(
            "Limpiar caché completo",
            "¿Borrar caché de XMLs Y resultados guardados?\n\n"
            "Esto obliga a re-procesar TODOS los archivos XML\n"
            "desde cero la próxima vez que proceses.\n\n"
            "Usa esto si actualizaste el programa y los valores\n"
            "siguen mostrando datos incorrectos.",
            icon='warning'
        ):
            return
        try:
            global _mem_cache
            with _mem_cache_lock:
                _mem_cache.clear()
                _mem_mtime_global.clear()
            # Limpiar todo en DuckDB
            if _DUCK_OK:
                try:
                    with _duck_connect() as _dc:
                        _dc.execute("DELETE FROM cfdi_cache")
                        _dc.execute("DELETE FROM resultados")
                        _dc.execute("DELETE FROM uuids_cancelados")
                        _dc.execute("DELETE FROM ruta_index")
                except Exception:
                    pass
            # Borrar archivo DuckDB para limpieza total
            if os.path.isfile(_DUCK_PATH):
                try:
                    os.remove(_DUCK_PATH)
                except Exception:
                    pass
            _state['filas_emit'] = []
            _state['filas_rec']  = []
            _state['filas_vis_emit'] = []
            _state['filas_vis_rec']  = []
            _refiltrar()
            lbl_estado.config(text="Caché completo limpiado — presiona Re-procesar XMLs", fg=_C_WRN)
        except Exception as ex:
            messagebox.showerror("Error", str(ex))

    def _limpiar_db():
        """Borra todos los resultados de DuckDB y fuerza reprocesamiento completo."""
        if not messagebox.askyesno(
            "Limpiar base de datos",
            "¿Borrar todos los resultados guardados en DuckDB?\n\n"
            "Esto obliga a reprocesar todos los XMLs desde cero.\n"
            "La caché de XMLs individuales se conserva.",
            icon='warning'
        ):
            return
        try:
            _resultados_limpiar()
            _state['filas_emit'] = []
            _state['filas_rec']  = []
            _state['filas_vis_emit'] = []
            _state['filas_vis_rec']  = []
            btn_ver_cache.configure(state='disabled')
            btn_excel.configure(state='disabled')
            btn_parquet.configure(state='disabled')
            lbl_estado.config(text="DB limpiada — presiona Re-procesar XMLs", fg=_C_WRN)
            _actualizar_info_cache()
            _refiltrar()
        except Exception as ex:
            messagebox.showerror("Error", str(ex))

    s.configure('Warn.TButton', background='#7f1d1d', foreground='#fca5a5',
                font=('Segoe UI', 8, 'bold'), borderwidth=0, padding=(8, 5))
    s.map('Warn.TButton', background=[('active', '#991b1b')])
    ttk.Button(tb2, text='🗑 Limpiar DB', style='Warn.TButton',
               command=_limpiar_db).pack(side='left', padx=(0, 4))
    s.configure('Cache.TButton', background='#78350f', foreground='#fcd34d',
                font=('Segoe UI', 8, 'bold'), borderwidth=0, padding=(8, 5))
    s.map('Cache.TButton', background=[('active', '#92400e')])
    ttk.Button(tb2, text='🧹 Limpiar Caché XML', style='Cache.TButton',
               command=_limpiar_cache_xml).pack(side='left', padx=(0, 4))

    tk.Frame(tb2, bg=_LINE, width=1).pack(side='left', fill='y', padx=(4, 8))

    # ── Botón diagnóstico DB ──────────────────────────────────────────────────
    def _mostrar_diag_db():
        """Muestra popup con estado de DuckDB."""
        info = _duck_diagnostico()

        top = tk.Toplevel(root)
        top.title("Estado de DuckDB")
        top.configure(bg=_BG)
        top.resizable(False, False)
        W2, H2 = 520, 340
        top.geometry(f"{W2}x{H2}+{(root.winfo_screenwidth()-W2)//2}+"
                     f"{(root.winfo_screenheight()-H2)//2}")
        top.grab_set()

        ok = info.get('ok') and info.get('escritura_ok')
        color_top = _C_OK if ok else _C_BAD
        tk.Frame(top, bg=color_top, height=4).pack(fill='x')

        tk.Label(top, text="Estado de DuckDB",
                 font=("Segoe UI", 12, "bold"),
                 bg=_BG, fg=_FG, pady=8).pack()

        def _seccion(titulo, color):
            f = tk.Frame(top, bg=_PANEL, padx=16, pady=10)
            f.pack(fill='x', padx=16, pady=(0, 8))
            tk.Label(f, text=titulo, font=("Segoe UI", 9, "bold"),
                     bg=_PANEL, fg=color).pack(anchor='w', pady=(0, 6))
            return f

        def _fila(parent, lbl, val, fg=None):
            r = tk.Frame(parent, bg=_PANEL); r.pack(fill='x', pady=1)
            tk.Label(r, text=lbl, width=22, anchor='e', bg=_PANEL,
                     fg=_FG2, font=("Segoe UI", 8)).pack(side='left', padx=(0, 8))
            tk.Label(r, text=str(val), anchor='w', bg=_PANEL,
                     fg=fg or _FG, font=("Consolas", 9)).pack(side='left')

        f_dk = _seccion("🦆  DuckDB — base de datos única", '#a78bfa')
        if not info.get('instalado'):
            _fila(f_dk, "Estado:", "No instalado — pip install duckdb", _C_WRN)
        else:
            _fila(f_dk, "Archivo:", info.get('ruta', '—'))
            _fila(f_dk, "Tamaño:", f"{info.get('tam_mb', 0):.2f} MB")
            _fila(f_dk, "XMLs en caché:", f"{info.get('n_cache', 0):,}",
                  _C_OK if info.get('n_cache', 0) > 0 else _C_WRN)
            _fila(f_dk, "Resultados:", f"{info.get('n_resultados', 0):,}",
                  _C_OK if info.get('n_resultados', 0) > 0 else _C_WRN)
            _fila(f_dk, "UUIDs cancelados:", f"{info.get('n_cancelados', 0):,}")
            rfcs_str = ', '.join(info.get('rfcs', [])[:4])
            if len(info.get('rfcs', [])) > 4:
                rfcs_str += f" +{len(info['rfcs'])-4} más"
            _fila(f_dk, "RFCs:", rfcs_str or '—')
            _fila(f_dk, "Años:", ', '.join(info.get('anios', [])) or '—')
            _fila(f_dk, "Escritura:",
                  "✅ OK" if ok else "❌ SIN PERMISOS",
                  _C_OK if ok else _C_BAD)
            if info.get('error'):
                _fila(f_dk, "Error:", info['error'], _C_BAD)

        ttk.Button(top, text="Cerrar", style="S.TButton",
                   command=top.destroy).pack(pady=10)

    s.configure('Diag.TButton', background='#1e3a5f', foreground='#93c5fd',
                font=('Segoe UI', 8, 'bold'), borderwidth=0, padding=(10, 5))
    s.map('Diag.TButton', background=[('active', '#1d4ed8')])
    ttk.Button(tb2, text='🔍 Estado DB', style='Diag.TButton',
               command=_mostrar_diag_db).pack(side='left', padx=(0, 4))

    def _autofit_tree(tree, col_defs):
        """Ajusta el ancho de cada columna al contenido visible (como Excel autofit)."""
        import tkinter.font as tkfont
        f_heading = tkfont.Font(font=("Segoe UI", 9, "bold"))
        f_cell    = tkfont.Font(font=("Consolas", 9))
        PAD = 20; MAX_W = 500
        for key, label, default_w in col_defs:
            w = f_heading.measure(label) + PAD
            for iid in tree.get_children():
                vals = tree.item(iid, "values")
                try:
                    col_idx = [k for k, _, _ in col_defs].index(key)
                    cell_text = str(vals[col_idx]) if col_idx < len(vals) else ""
                    cw = f_cell.measure(cell_text) + PAD
                    if cw > w: w = cw
                except Exception:
                    pass
            w = max(36, min(w, MAX_W))
            try: tree.column(key, width=w, minwidth=36, stretch=False)
            except: pass

    def _reset_cols_auditoria():
        for tree in (tree_emit, tree_rec):
            for key, _, width in _COL_EMIT:
                try: tree.column(key, width=width, minwidth=36, stretch=False)
                except: pass

    def _autofit_auditoria():
        for tree in (tree_emit, tree_rec):
            _autofit_tree(tree, _COL_EMIT)

    # ── Toolbar secundaria (tb3): Consolidado + controles de columnas ────────
    tk.Frame(root, bg=_LINE, height=1).grid(row=5, column=0, sticky='new')
    tb3 = tk.Frame(root, bg=_CARD, padx=12, pady=6)
    tb3.grid(row=5, column=0, sticky='ew')

    s.configure('C2.TButton', background='#4a235a', foreground='#fff',
                font=('Segoe UI', 9, 'bold'), borderwidth=0, padding=(12, 5))
    s.map('C2.TButton', background=[('active', '#311540'), ('disabled', _CARD)])
    btn_consolidado = ttk.Button(tb3, text='📊 Consolidado',
                                 style='C2.TButton',
                                 command=lambda: _abrir_consolidado())
    btn_consolidado.pack(side='left', padx=(0, 12))

    tk.Frame(tb3, bg=_LINE, width=1).pack(side='left', fill='y', padx=(0, 8))

    ttk.Button(tb3, text="↔ Autoajustar", style="S.TButton",
               command=_autofit_auditoria
               ).pack(side='left', padx=(0, 4))

    ttk.Button(tb3, text="↺ Reset cols", style="S.TButton",
               command=_reset_cols_auditoria
               ).pack(side='left', padx=(0, 8))

    def _actualizar_info_cache():
        """Revisa si hay resultados en DuckDB y actualiza el label y botones."""
        meta = _cache_meta_load()
        try:
            with _duck_connect() as _con:
                _n = _con.execute("SELECT COUNT(*) FROM resultados").fetchone()[0]
                _anios_reales = sorted({
                    r[0] for r in _con.execute(
                        "SELECT DISTINCT anio FROM resultados"
                    ).fetchall()
                    if r[0] and r[0].isdigit() and len(r[0]) == 4
                })
            tiene_cache = _n > 0
        except Exception:
            tiene_cache = False
            _anios_reales = []
        if tiene_cache and meta:
            rfcs_str = ', '.join(meta.get('rfcs', [])[:3])
            if len(meta.get('rfcs', [])) > 3:
                rfcs_str += f" +{len(meta['rfcs'])-3} más"
            anios_str = ', '.join(_anios_reales) if _anios_reales else ', '.join(meta.get('anios', []))
            n_e = meta.get('n_emit', 0)
            n_r = meta.get('n_rec', 0)
            fecha = meta.get('fecha', '')
            lbl_cache_info.config(
                text=f"🦆  DuckDB: {anios_str} | {rfcs_str} | "
                     f"{n_e:,} emit / {n_r:,} rec | Procesado: {fecha}",
                fg=_C_OK)
            btn_ver_cache.configure(state='normal')
        elif tiene_cache:
            lbl_cache_info.config(text="🦆  Hay resultados en DuckDB (sin metadatos)", fg=_C_WRN)
            btn_ver_cache.configure(state='normal')
        else:
            lbl_cache_info.config(text="Sin reporte guardado — abre una carpeta y presiona Re-procesar",
                                  fg=_FG3)
            btn_ver_cache.configure(state='disabled')

    # ── Layout principal ──────────────────────────────────────────────────────
    main = tk.Frame(root, bg=_BG)
    main.grid(row=6, column=0, sticky='nsew')
    main.rowconfigure(0, weight=1); main.columnconfigure(1, weight=1)

    # Panel izquierdo — RFCs + consola
    _left_visible = [True]
    _LEFT_W = 160

    left = tk.Frame(main, bg=_PANEL, width=_LEFT_W)
    left.grid(row=0, column=0, sticky='nsew'); left.grid_propagate(False)
    left.rowconfigure(2, weight=5); left.rowconfigure(4, weight=2)
    left.columnconfigure(0, weight=1)

    # Header con botón colapsar — borde izquierdo teal
    hdr_left = tk.Frame(left, bg=_PANEL)
    hdr_left.grid(row=0, column=0, columnspan=2, sticky='ew')
    hdr_left.columnconfigure(0, weight=1)
    # Acento teal izquierdo
    tk.Frame(hdr_left, bg=_TEAL, width=3).pack(side='left', fill='y')
    tk.Label(hdr_left, text=" RFC / CLIENTE", font=("Segoe UI", 7, "bold"),
             bg=_PANEL, fg=_FG2, anchor='w', pady=6, padx=4).pack(side='left')

    def _toggle_left():
        if _left_visible[0]:
            left.configure(width=18)
            btn_colapsar.configure(text='›')
            _left_visible[0] = False
        else:
            left.configure(width=_LEFT_W)
            btn_colapsar.configure(text='‹')
            _left_visible[0] = True

    btn_colapsar = tk.Button(hdr_left, text='‹', bg=_PANEL, fg=_FG3,
                             relief='flat', font=('Segoe UI', 10), padx=4, pady=2,
                             cursor='hand2', command=_toggle_left,
                             activebackground=_BDR, activeforeground=_TEAL)
    btn_colapsar.pack(side='right', padx=2)

    tk.Frame(left, bg=_LINE, height=1).grid(row=1, column=0, columnspan=2, sticky='ew')

    rfc_lb = tk.Listbox(left, font=("Consolas", 8), bg=_PANEL, fg=_FG2,
                        selectbackground=_SEL, selectforeground=_TEAL,
                        relief='flat', borderwidth=0, activestyle='none',
                        highlightthickness=0)
    sb_l = ttk.Scrollbar(left, orient='vertical', command=rfc_lb.yview)
    rfc_lb.configure(yscrollcommand=sb_l.set)
    sb_l.grid(row=2, column=1, sticky='ns')
    rfc_lb.grid(row=2, column=0, sticky='nsew', padx=(4, 0), pady=2)
    rfc_lb.bind('<<ListboxSelect>>', lambda e: _on_lb_rfc(e))

    # Consola en panel izquierdo (inferior)
    tk.Frame(left, bg=_LINE, height=1).grid(row=3, column=0, columnspan=2, sticky='ew')
    hdr_con = tk.Frame(left, bg=_PANEL)
    hdr_con.grid(row=3, column=0, columnspan=2, sticky='ew')
    tk.Frame(hdr_con, bg=_FG3, width=3).pack(side='left', fill='y')
    tk.Label(hdr_con, text=" PROCESO", font=("Segoe UI", 7, "bold"),
             bg=_PANEL, fg=_FG3, anchor='w', padx=4, pady=4
             ).pack(side='left')

    # gear canvas
    cv_gear = tk.Canvas(left, width=20, height=20, bg=_PANEL, highlightthickness=0)
    cv_gear.grid(row=3, column=1, sticky='e', padx=4)

    _gear_angle  = [0]
    _gear_active = [False]
    _gear_after  = [None]

    def _draw_gear(angle_deg):
        cv_gear.delete("all")
        cx, cy = 11, 11
        r_ext, r_int, r_hub = 9.0, 6.0, 2.8
        teeth = 8; pts = []
        for i in range(teeth * 2):
            a = math.radians(angle_deg + i * 180 / teeth)
            r = r_ext if i % 2 == 0 else r_int
            pts += [cx + r * math.cos(a), cy + r * math.sin(a)]
        cv_gear.create_polygon(pts, fill=_TEAL, outline=_TEAL2, width=1, smooth=False)
        cv_gear.create_oval(cx-r_hub, cy-r_hub, cx+r_hub, cy+r_hub,
                            fill=_PANEL, outline=_TEAL, width=1)

    def _gear_spin():
        if not _gear_active[0]: return
        _gear_angle[0] = (_gear_angle[0] + 6) % 360
        _draw_gear(_gear_angle[0])
        _gear_after[0] = root.after(40, _gear_spin)

    def _gear_start():
        if _gear_active[0]: return
        _gear_active[0] = True; _gear_spin()

    def _gear_stop(ok=True):
        _gear_active[0] = False
        if _gear_after[0]: root.after_cancel(_gear_after[0]); _gear_after[0] = None
        cv_gear.delete("all")
        cv_gear.create_text(11, 11, text="✓" if ok else "✗",
                            fill=_C_OK if ok else _C_BAD,
                            font=("Segoe UI", 12, "bold"))

    txt_console = tk.Text(left, font=("Consolas", 7), bg="#020509", fg="#4a7c9e",
                          relief="flat", bd=0, state="disabled", wrap="none",
                          highlightthickness=0, height=10,
                          selectbackground=_SEL, selectforeground=_FG)
    sc_con = ttk.Scrollbar(left, orient='vertical', command=txt_console.yview)
    txt_console.configure(yscrollcommand=sc_con.set)
    sc_con.grid(row=4, column=1, sticky='ns')
    txt_console.grid(row=4, column=0, sticky='nsew', padx=(2, 0))

    def _consola(linea):
        txt_console.configure(state="normal")
        txt_console.insert(tk.END, linea + "\n")
        txt_console.see(tk.END)
        txt_console.configure(state="disabled")

    tk.Frame(main, bg=_LINE, width=1).grid(row=0, column=0, sticky='nse')

    # Panel derecho — Notebook Emitidos / Recibidos
    right = tk.Frame(main, bg=_BG)
    right.grid(row=0, column=1, sticky='nsew')
    right.rowconfigure(0, weight=1); right.columnconfigure(0, weight=1)
    nb = ttk.Notebook(right); nb.grid(row=0, column=0, sticky='nsew')

    def _make_tree(parent, cols, which):
        f = tk.Frame(parent, bg=_BG); f.grid(row=0, column=0, sticky='nsew')
        f.rowconfigure(0, weight=1); f.columnconfigure(0, weight=1)
        vsb = ttk.Scrollbar(f, orient='vertical')
        hsb = ttk.Scrollbar(f, orient='horizontal')
        colnames = [c[0] for c in cols]
        tree = ttk.Treeview(f, columns=colnames, show='headings',
                            yscrollcommand=vsb.set, xscrollcommand=hsb.set,
                            selectmode='extended')
        vsb.config(command=tree.yview); hsb.config(command=tree.xview)
        tree.grid(row=0, column=0, sticky='nsew')
        vsb.grid(row=0, column=1, sticky='ns')

        # ── Fila de totales pinned sobre el scrollbar horizontal ───────────
        tot_cols = [c[0] for c in cols]
        tree_tot = ttk.Treeview(f, columns=tot_cols, show='headings',
                                height=1, selectmode='none',
                                xscrollcommand=hsb.set)
        # sincronizar scroll horizontal
        def _sync_xview(*args):
            tree.xview(*args)
            tree_tot.xview(*args)
        hsb.config(command=_sync_xview)
        def _on_tree_xscroll(first, last):
            hsb.set(first, last)
            tree_tot.xview_moveto(first)
        tree.configure(xscrollcommand=_on_tree_xscroll)

        for key, label, width in cols:
            tree_tot.heading(key, text='')
            tree_tot.column(key, width=width, minwidth=36,
                            anchor='e' if key in _COLS_TOTALES_VISOR else 'w')
        tree_tot.tag_configure('totrow', foreground='#e2e8f0',
                               background='#071120', font=('Consolas', 9, 'bold'))
        tree_tot.insert('', 'end', iid='_tot', values=['' for _ in cols], tags=('totrow',))
        tree_tot.grid(row=1, column=0, sticky='ew')

        hsb.grid(row=2, column=0, sticky='ew')

        for key, label, width in cols:
            anc = 'e' if key in _COLS_TOTALES_VISOR else 'w'
            tree.heading(key, text=label,
                         command=lambda k=key, w=which: _sort_by(k, w))
            tree.column(key, width=width, minwidth=36, anchor=anc)
        tree.tag_configure('deducible', foreground="#4ade80", background="#041a0d")
        tree.tag_configure('no_ded',    foreground="#fca5a5", background="#200808")
        tree.tag_configure('revision',  foreground="#fcd34d", background="#180f00")
        tree.tag_configure('por_def',   foreground="#93c5fd", background=_PANEL)
        tree.tag_configure('ded_pers',  foreground="#c4b5fd", background=_PANEL)
        tree.tag_configure('neutro',    foreground=_FG,       background=_PANEL)
        return tree, tree_tot

    tab_e = tk.Frame(nb, bg=_BG)
    tab_e.rowconfigure(0, weight=1); tab_e.columnconfigure(0, weight=1)
    nb.add(tab_e, text="  📤  Emitidos  ")
    tree_emit, tree_emit_tot = _make_tree(tab_e, _COL_EMIT, 'emit')

    tab_r = tk.Frame(nb, bg=_BG)
    tab_r.rowconfigure(0, weight=1); tab_r.columnconfigure(0, weight=1)
    nb.add(tab_r, text="  📥  Recibidos  ")
    tree_rec, tree_rec_tot = _make_tree(tab_r, _COL_REC, 'rec')

    # ── Footer ────────────────────────────────────────────────────────────────
    tk.Frame(root, bg=_LINE, height=1).grid(row=7, column=0, sticky='new')
    foot = tk.Frame(root, bg=_CARD, padx=12, pady=6)
    foot.grid(row=7, column=0, sticky='ew'); foot.columnconfigure(3, weight=1)

    # Mini-card emitidos
    fe_card = tk.Frame(foot, bg=_BDR, padx=10, pady=4)
    fe_card.grid(row=0, column=0, sticky='w', padx=(0, 10))
    tk.Frame(fe_card, bg=_C_EMI, width=3).pack(side='left', fill='y')
    fe_inner = tk.Frame(fe_card, bg=_BDR); fe_inner.pack(side='left', padx=(6, 0))
    tk.Label(fe_inner, text="EMITIDOS", bg=_BDR, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    lbl_e = tk.Label(fe_inner, text="—", bg=_BDR, fg=_C_EMI,
                     font=("Segoe UI", 9, "bold"))
    lbl_e.pack(anchor='w')

    # Mini-card recibidos
    fr_card = tk.Frame(foot, bg=_BDR, padx=10, pady=4)
    fr_card.grid(row=0, column=1, sticky='w', padx=(0, 16))
    tk.Frame(fr_card, bg=_C_REC, width=3).pack(side='left', fill='y')
    fr_inner = tk.Frame(fr_card, bg=_BDR); fr_inner.pack(side='left', padx=(6, 0))
    tk.Label(fr_inner, text="RECIBIDOS", bg=_BDR, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    lbl_r_foot = tk.Label(fr_inner, text="—", bg=_BDR, fg=_C_REC,
                          font=("Segoe UI", 9, "bold"))
    lbl_r_foot.pack(anchor='w')

    lbl_sel = tk.Label(foot, text="", font=("Segoe UI", 8), bg=_CARD, fg=_FG2)
    lbl_sel.grid(row=0, column=2, sticky='w')
    tk.Label(foot, text="⌨ Doble clic → detalle completo de auditoría",
             font=("Segoe UI", 7), bg=_CARD, fg=_FG3, anchor='e'
             ).grid(row=0, column=3, sticky='e')

    # ── Barra progreso ────────────────────────────────────────────────────────
    pb_frame = tk.Frame(root, bg=_CARD)
    pb_frame.grid(row=8, column=0, sticky='ew')
    tk.Frame(pb_frame, bg=_LINE, height=1).pack(fill='x')
    pb_inner = tk.Frame(pb_frame, bg=_CARD, pady=4)
    pb_inner.pack(fill='x')
    pb_lbl = tk.Label(pb_inner, text="", font=("Segoe UI", 7, "bold"),
                      bg=_CARD, fg=_TEAL, padx=12, anchor='w')
    pb_lbl.pack(side='left')
    pb = ttk.Progressbar(pb_inner, mode='determinate')
    pb.pack(fill='x', side='left', expand=True, padx=(4, 12), ipady=1)
    pb_frame.grid_remove()

    # ─────────────────────────────────────────────────────────────────────────
    # Lógica de datos
    # ─────────────────────────────────────────────────────────────────────────

    _sort_state = {}
    _sort_rev   = {}
    _tree_filas = {}   # tree_widget → lista actualmente mostrada (filtrada + ordenada)

    _VISOR_MAX = 5_000  # visor muestra máx 5k filas; Excel exporta todo

    def _poblar_tree(tree, filas, cols, tree_tot=None):
        _tree_filas[tree] = filas   # guardar referencia completa para filtros / export
        tree.delete(*tree.get_children())
        keys = [c[0] for c in cols]
        # Sumas sobre TODAS las filas (no solo las visibles)
        sumas = {k: 0.0 for k in _COLS_TOTALES_VISOR}
        for d in filas:
            for k in _COLS_TOTALES_VISOR:
                try: sumas[k] += float(d.get(k) or 0)
                except: pass
        # Renderizar solo las primeras _VISOR_MAX filas
        filas_vis = filas[:_VISOR_MAX]
        for i, d in enumerate(filas_vis):
            vals = []
            for k in keys:
                v = d.get(k, '')
                if k in _COLS_TOTALES_VISOR:
                    try: v = f"${float(v or 0):>12,.2f}"
                    except: v = str(v)
                else:
                    v = _trunc(str(v or ''), 55)
                vals.append(v)
            tag = _color_deducibilidad(str(d.get('ESTADO_DEDUCIBILIDAD', '')))
            tree.insert('', 'end', iid=str(i), values=vals, tags=(tag,))
        if len(filas) > _VISOR_MAX:
            resto = len(filas) - _VISOR_MAX
            tree.insert('', 'end', iid='__mas', tags=('alt',),
                        values=[f'… {resto:,} filas más — exporta a Excel para ver todo'] + ['']*(len(keys)-1))
        # Actualizar fila de totales (siempre sobre el total real)
        # Nota: 'filas' ya viene agrupada por UUID (_agrupar_para_visor), por lo que
        # cada fila = 1 XML. El contador refleja XMLs únicos, no conceptos.
        if tree_tot:
            tot_vals = []
            for k in keys:
                if k in _COLS_TOTALES_VISOR:
                    tot_vals.append(f"${sumas.get(k, 0):>12,.2f}")
                elif k == keys[0]:
                    tot_vals.append(f"▶ TOTALES ({len(filas):,} XMLs)")
                else:
                    tot_vals.append('')
            tree_tot.item('_tot', values=tot_vals)

    def _refiltrar(*_):
        busq  = busq_var.get().upper().strip()
        f_mm_set = _get_mes_m_set()   # set vacío = Todos
        f_mc_set = _get_mes_c_set()   # set vacío = Todos
        f_ae  = filtro_anio_emi_v.get()
        f_ac  = filtro_anio_cob_v.get()
        f_ded_set     = _get_ded_set()       # set vacío = Todos
        f_rfc_set     = _get_rfc_inc_set()   # set vacío = Todos
        f_reg_set     = _get_reg_set()        # set vacío = Todos
        f_forma_set   = _get_forma_inc_set()  # set vacío = Todos
        f_met_cob_set = _get_met_cob_set()    # set vacío = Todos
        f_edo_flu_set = _get_edo_flu_set()    # set vacío = Todos
        excl_set      = _get_excl_set()
        excl_rfc_set  = {r.upper() for r in _get_excl_rfc_set()}
        excl_forma_set = _get_excl_forma_set()

        def _filt(filas, lado):
            """lado: 'emit' o 'rec' — determina qué columna es la contraparte."""
            out = []
            for d in filas:
                es_huerfano = str(d.get('ESTADO_FLUJO', '')).upper() in ('HUÉRFANO', 'HUERFANO')

                if f_mm_set:
                    mm = _normalizar_anio_mes(str(d.get('MADRE_AÑO_MES') or d.get('MADRE_EMISION') or ''))
                    # FIX: huérfanos no tienen MADRE_AÑO_MES — usar fecha de cobro como proxy
                    if not mm and es_huerfano:
                        mm = _normalizar_anio_mes(d.get('AÑO_MES_COBRO') or '')
                    if not mm or mm not in f_mm_set:
                        continue
                if f_mc_set:
                    mc = _normalizar_anio_mes(d.get('AÑO_MES_COBRO') or '')
                    if not mc or mc not in f_mc_set:
                        continue
                if f_ae != 'Todos':
                    ae = _normalizar_anio_mes(str(d.get('MADRE_AÑO_MES') or d.get('MADRE_EMISION') or ''))[:4]
                    # FIX: huérfanos no tienen MADRE_AÑO_MES — usar año de cobro como proxy
                    if not ae and es_huerfano:
                        ae = _normalizar_anio_mes(d.get('AÑO_MES_COBRO') or '')[:4]
                    if ae != f_ae:
                        continue
                if f_ac != 'Todos':
                    ac = _normalizar_anio_mes(d.get('AÑO_MES_COBRO') or '')[:4]
                    if not ac or ac != f_ac:
                        continue
                if f_ded_set:
                    ed = str(d.get('ESTADO_DEDUCIBILIDAD', '')).strip().upper()
                    if not any(opt.strip().upper() == ed for opt in f_ded_set):
                        continue
                if excl_set:
                    ed = str(d.get('ESTADO_DEDUCIBILIDAD', '')).strip().upper()
                    if any(ex.strip().upper() == ed for ex in excl_set):
                        continue
                if f_rfc_set:
                    rfc_propio = str(d.get('MADRE_RFC_E' if lado == 'emit' else 'MADRE_RFC_R', '')).upper()
                    if rfc_propio not in f_rfc_set:
                        continue
                if excl_rfc_set:
                    rfc_contra = str(d.get('MADRE_RFC_R' if lado == 'emit' else 'MADRE_RFC_E', '')).upper()
                    if rfc_contra in excl_rfc_set:
                        continue
                if f_reg_set:
                    if lado == 'emit':
                        reg_val = str(d.get('DESC_REGIMEN_E', '') or d.get('MADRE_REG_E', '')).upper()
                    else:
                        reg_val = str(d.get('DESC_REGIMEN_E', '') or d.get('MADRE_REG_R', '') or d.get('MADRE_REG_E', '')).upper()
                    if not any(r.upper() in reg_val for r in f_reg_set):
                        continue
                # Filtro forma de pago (inclusión multi-select)
                if f_forma_set:
                    forma_val = str(d.get('FORMA_PAGO', '') or '').strip()
                    if forma_val not in f_forma_set:
                        continue
                # Filtro exclusión forma de pago
                if excl_forma_set:
                    forma_val = str(d.get('FORMA_PAGO', '') or '').strip()
                    if forma_val in excl_forma_set:
                        continue
                if f_met_cob_set:
                    mc_val = str(d.get('METODO_COBRO', '') or '').strip().upper()
                    if not any(mc_val == s.strip().upper() for s in f_met_cob_set):
                        continue
                if f_edo_flu_set:
                    edo_val = str(d.get('ESTADO_FLUJO', '') or '').strip().upper()
                    if not any(e.strip().upper() == edo_val for e in f_edo_flu_set):
                        continue
                if busq:
                    haystack = ' '.join(str(d.get(k, '')) for k in (
                        'MADRE_RFC_E', 'MADRE_NOM_E', 'MADRE_RFC_R', 'MADRE_NOM_R',
                        'MADRE_UUID', 'DESCRIPCION', 'ESTADO_DEDUCIBILIDAD',
                        'MATERIALIDAD_SAT', 'MADRE_SERIE', 'MADRE_FOLIO',
                        'MADRE_EMISION', 'FORMA_PAGO', 'METODO_COBRO')
                    ).upper()
                    if busq not in haystack:
                        continue
                out.append(d)
            return out

        fe = _filt(_state['filas_emit'], 'emit')
        fr = _filt(_state['filas_rec'],  'rec')
        # Guardar las filas visibles para que Consolidado use exactamente lo que se ve
        _state['filas_vis_emit'] = fe
        _state['filas_vis_rec']  = fr
        _poblar_tree(tree_emit, fe, _COL_EMIT, tree_emit_tot)
        _poblar_tree(tree_rec,  fr, _COL_REC,  tree_rec_tot)
        _actualizar_totales(fe, fr)
        _actualizar_barra_totales(fe, fr)

    _todos_meses_m = []
    _todos_meses_c = []

    def _actualizar_combos_resultado(emit, rec):
        """Rellena los combos de filtro con los valores presentes en los datos."""
        todas = emit + rec
        meses_m = sorted({
            _normalizar_anio_mes(str(d.get('MADRE_AÑO_MES') or d.get('MADRE_EMISION') or ''))
            for d in todas
            if _normalizar_anio_mes(str(d.get('MADRE_AÑO_MES') or d.get('MADRE_EMISION') or ''))
        })
        meses_c = sorted({
            _normalizar_anio_mes(d.get('AÑO_MES_COBRO', ''))
            for d in todas
            if _normalizar_anio_mes(d.get('AÑO_MES_COBRO', ''))
        })

        # RFC propios: preferir la lista de carpetas procesadas (_state['rfcs'])
        # En emitidos el RFC propio es MADRE_RFC_E; en recibidos es MADRE_RFC_R
        rfcs_propios = _state.get('rfcs', [])
        if rfcs_propios:
            rfcs = sorted(r.upper() for r in rfcs_propios)
        else:
            rfcs_e = {str(d.get('MADRE_RFC_E', '')).upper() for d in emit if d.get('MADRE_RFC_E')}
            rfcs_r = {str(d.get('MADRE_RFC_R', '')).upper() for d in rec  if d.get('MADRE_RFC_R')}
            rfcs   = sorted(rfcs_e | rfcs_r)

        regs = set()
        for d in todas:
            for col in ('DESC_REGIMEN_E', 'MADRE_REG_E', 'MADRE_REG_R'):
                v = str(d.get(col, '') or '').strip()
                if v and v not in ('nan', 'None', ''):
                    regs.add(v)
                    break

        # Formas de pago presentes en los datos
        formas = sorted({str(d.get('FORMA_PAGO', '') or '').strip()
                         for d in todas if d.get('FORMA_PAGO')
                         and str(d.get('FORMA_PAGO','')).strip() not in ('nan','None','')})

        anios_e = sorted({m[:4] for m in meses_m if m and len(m) >= 4})
        anios_c = sorted({m[:4] for m in meses_c if m and len(m) >= 4})
        _todos_meses_m[:] = [m for m in meses_m if m]
        _todos_meses_c[:] = [m for m in meses_c if m]
        _rebuild_mes_m_menu(_todos_meses_m)
        _rebuild_mes_c_menu(_todos_meses_c)
        cb_anio_emi['values'] = ['Todos'] + anios_e
        cb_anio_cob['values'] = ['Todos'] + anios_c
        _rebuild_rfc_inc_menu(rfcs)
        _rebuild_reg_menu(sorted(regs))
        _rebuild_forma_inc_menu(formas)
        met_cobs = sorted({str(d.get('METODO_COBRO', '') or '').strip()
                             for d in todas if d.get('METODO_COBRO')
                             and str(d.get('METODO_COBRO','')).strip() not in ('nan','None','')})
        edo_flus = sorted({str(d.get('ESTADO_FLUJO', '') or '').strip()
                           for d in todas if d.get('ESTADO_FLUJO')
                           and str(d.get('ESTADO_FLUJO','')).strip() not in ('nan','None','')})
        _rebuild_met_cob_menu(met_cobs)
        _rebuild_edo_flu_menu(edo_flus)
        _rebuild_excl_rfc_menu(rfcs)
        _rebuild_excl_forma_menu(formas)

    def _reset_todos_filtros():
        """Resetea TODOS los filtros al cargar nuevos datos para evitar 0 resultados."""
        _limpiar_mes_m(); _limpiar_mes_c()
        filtro_anio_emi_v.set('Todos'); filtro_anio_cob_v.set('Todos')
        _limpiar_ded()
        for v in _rfc_inc_vars.values(): v.set(False)
        _actualizar_rfc_inc_label()
        _limpiar_reg()
        _limpiar_forma_inc()
        _limpiar_edo_flu()
        busq_var.set('')
        _limpiar_excl_deduc()
        for v in _excl_rfc_vars.values(): v.set(False)
        _actualizar_excl_rfc_label()
        _limpiar_excl_forma()
        _limpiar_met_cob()

    def _actualizar_totales(emit, rec):
        _NUM_COLS_SUM = [
            'TOTAL_FACTURA_MADRE', 'BASE_ISR_M', 'IVA_16_M', 'MONTO_TOTAL_PAGADO',
        ]
        def _s(lst, col):
            t = 0.0
            for d in lst:
                try: t += float(d.get(col, 0) or 0)
                except: pass
            return t
        cobrado_e  = _s(emit, 'MONTO_TOTAL_PAGADO')   # lo efectivamente cobrado (PPD=REP, PUE=factura)
        factura_e  = _s(emit, 'TOTAL_FACTURA_MADRE')   # total emitido
        cobrado_r  = _s(rec,  'MONTO_TOTAL_PAGADO')    # lo efectivamente pagado
        factura_r  = _s(rec,  'TOTAL_FACTURA_MADRE')   # total recibido
        isr_e      = _s(emit, 'BASE_ISR_M')
        isr_r      = _s(rec,  'BASE_ISR_M')
        lbl_e.config(text=f"📤 {len(emit):,}  |  Fact: ${factura_e:,.0f}  |  Cobrado: ${cobrado_e:,.0f}")
        lbl_r_foot.config(text=f"📥 {len(rec):,}  |  Fact: ${factura_r:,.0f}  |  Pagado: ${cobrado_r:,.0f}")
        # Actualizar también los indicadores del header
        try:
            lbl_hdr_emit.config(text=f"📤  {len(emit):,} emitidos")
            lbl_hdr_rec.config(text=f"📥  {len(rec):,} recibidos")
        except Exception: pass

    def _sort_by(col, which):
        # Ordenar la lista ACTUALMENTE VISIBLE (filtrada), no la lista completa original.
        # De lo contrario, ordenar borra los filtros activos.
        filas = (_state.get('filas_vis_emit') or _state['filas_emit']) if which == 'emit' \
                else (_state.get('filas_vis_rec') or _state['filas_rec'])
        tree  = tree_emit if which == 'emit' else tree_rec
        cols  = _COL_EMIT if which == 'emit' else _COL_REC
        rev   = not _sort_rev.get(which, False) if _sort_state.get(which) == col else False
        _sort_state[which] = col; _sort_rev[which] = rev
        def _k(d):
            v = d.get(col, '')
            if col in _COLS_TOTALES_VISOR:
                try: return float(v or 0)
                except: return 0.0
            return str(v or '').lower()
        tree_tot_ref = tree_emit_tot if tree is tree_emit else tree_rec_tot
        _poblar_tree(tree, sorted(filas, key=_k, reverse=rev), cols, tree_tot_ref)

    def _on_dbl(event):
        tree = event.widget; sel = tree.selection()
        if not sel: return
        # Usar la lista actualmente mostrada (filtrada/ordenada) registrada en _tree_filas.
        # Antes se buscaba en _state['filas_emit'] (lista completa), causando que el iid
        # apuntara a la fila equivocada cuando había filtros o el usuario había ordenado.
        filas = _tree_filas.get(tree, [])
        try: _ventana_detalle(root, filas[int(sel[0])])
        except (IndexError, ValueError): pass

    def _on_sel(event):
        tree = event.widget; sel = tree.selection()
        if not sel: lbl_sel.config(text=''); return
        filas = _state['filas_emit'] if tree is tree_emit else _state['filas_rec']
        tot = 0.0
        for i in sel:
            if i.isdigit() and int(i) < len(filas):
                try: tot += float(filas[int(i)].get('TOTAL_FACTURA_MADRE', 0) or 0)
                except: pass
        lbl_sel.config(text=f"Selec.: {len(sel)}  |  ${tot:,.2f}")

    tree_emit.bind('<Double-1>', _on_dbl)
    tree_rec.bind('<Double-1>',  _on_dbl)
    tree_emit.bind('<<TreeviewSelect>>', _on_sel)
    tree_rec.bind('<<TreeviewSelect>>',  _on_sel)

    def _on_lb_rfc(event):
        sel = rfc_lb.curselection()
        if not sel: return
        rfcs_sel = [_state['rfcs'][i] for i in sel if i < len(_state['rfcs'])]
        if not rfcs_sel: return

        # Sincronizar con el popup RFC PROCESO
        for v in _rfc_proc_vars.values(): v.set(False)
        for rfc in rfcs_sel:
            if rfc in _rfc_proc_vars:
                _rfc_proc_vars[rfc].set(True)
        _actualizar_rfc_proc_label()

        # Si ya hay datos en memoria, aplicar filtro RFC sin reemplazar el dataset.
        # Esto aplica igual para 1 RFC o varios: preserva el dataset completo y
        # permite cambiar filtros sin perder datos de otros RFCs.
        if _state.get('filas_emit') or _state.get('filas_rec'):
            for r2, v2 in _rfc_inc_vars.items(): v2.set(False)
            for rfc in rfcs_sel:
                rfc_u = rfc.upper().strip()
                if rfc_u not in _rfc_inc_vars:
                    _rfc_inc_vars[rfc_u] = tk.BooleanVar(value=True)
                else:
                    _rfc_inc_vars[rfc_u].set(True)
            _actualizar_rfc_inc_label()
            _refiltrar()
        elif len(rfcs_sel) == 1:
            # No hay datos en memoria aún — cargar desde cache para este RFC inicial
            rfc_upper = rfcs_sel[0].upper().strip()
            try:
                with _duck_connect() as _con:
                    _n = _con.execute(
                        "SELECT COUNT(*) FROM resultados WHERE rfc=?",
                        (rfc_upper,)
                    ).fetchone()[0]
                if _n > 0:
                    _cargar_cache_y_mostrar(solo_rfc=rfc_upper)
            except Exception:
                pass

    def _abrir_carpeta():
        d = filedialog.askdirectory(title="Selecciona carpeta raíz de XMLs")
        if not d: return
        _state['raiz'] = d; lbl_raiz.config(text=f"  {d}")
        _cargar_estructura()
        _guardar_cfg()

    def _cargar_estructura():
        raiz = _state['raiz']
        rfcs = _detectar_rfcs(raiz)
        if not rfcs:
            messagebox.showwarning("Sin RFCs",
                "No se encontraron carpetas con Emitidos/Recibidos.\n"
                "Estructura esperada: Raíz / RFC / Emitidos / *.xml"); return
        _state['rfcs'] = rfcs
        anios = _detectar_anios(raiz, rfcs)
        _state['anios'] = anios
        if anios:
            anios_ini_v.set(int(min(anios)))
            anios_fin_v.set(int(max(anios)))
        # Poblar popup RFC PROCESO
        _todos_rfcs_proc.clear(); _todos_rfcs_proc.extend(sorted(rfcs))
        for rfc in rfcs:
            if rfc not in _rfc_proc_vars:
                _rfc_proc_vars[rfc] = tk.BooleanVar(value=False)
        # Restaurar selección guardada si existe
        saved_rfc = _cfg.get('rfc_sel', 'Todos')
        if saved_rfc != 'Todos' and saved_rfc in _rfc_proc_vars:
            _rfc_proc_vars[saved_rfc].set(True)
        _actualizar_rfc_proc_label()
        rfc_lb.delete(0, 'end')
        for rfc in rfcs: rfc_lb.insert('end', f"  {rfc}")
        _update_btn()
        lbl_estado.config(
            text=f"{len(rfcs)} RFC(s) detectados — haz clic en ▶ Iniciar",
            fg=_TEAL)

    def _update_btn():
        ok = bool(_state['raiz'] and _state['rfcs'])
        btn_analizar.configure(state='normal' if ok else 'disabled')

    def _guardar_cfg():
        sel_rfcs = sorted(_get_rfc_proc_set())
        _cfg_save({
            'raiz':     _state['raiz'],
            'destino':  destino_var.get().strip(),
            'anio_ini': anios_ini_v.get(),
            'anio_fin': anios_fin_v.get(),
            'rfc_sel':  sel_rfcs[0] if len(sel_rfcs) == 1 else 'Todos',
            'rfc_sel_multi': sel_rfcs,
        })

    def _aplicar_cache_resultado(data, ok):
        """Aplica el resultado de cargar cache en el hilo principal de Tkinter."""
        pb.stop(); pb_frame.grid_remove()
        btn_ver_cache.configure(state='normal')
        if not ok:
            lbl_estado.config(text="✗ Error cargando reporte guardado", fg=_C_BAD)
            messagebox.showerror("Error", f"No se pudo cargar el reporte:\n\n{str(data)[:800]}")
            return
        fe = data.get('filas_emit', [])
        fr = data.get('filas_rec',  [])
        if not fe and not fr:
            lbl_estado.config(text="Cache vacío — usa Re-procesar XMLs", fg=_C_WRN)
            return
        _state['filas_emit'] = fe
        _state['filas_rec']  = fr
        # Restaurar lista de RFCs propios desde metadatos del cache
        meta = _cache_meta_load()
        if meta.get('rfcs') and not _state.get('rfcs'):
            _state['rfcs'] = meta['rfcs']
        btn_excel.configure(state='normal')
        btn_parquet.configure(state='normal')
        n = len(fe) + len(fr)
        fecha = meta.get('fecha', '')
        lbl_estado.config(
            text=f"✓ Reporte cargado: {n:,} registros"
                 + (f" — procesado {fecha}" if fecha else ""),
            fg=_C_OK)
        _actualizar_combos_resultado(fe, fr)
        _reset_todos_filtros()
        _refiltrar()   # ya llama _actualizar_barra_totales internamente con filas filtradas

    def _cargar_cache_y_mostrar(solo_rfc=None):
        """Carga resultados desde SQLite y muestra los datos."""
        msg = f"Cargando {solo_rfc}…" if solo_rfc else "Cargando desde SQLite…"
        lbl_estado.config(text=msg, fg=_C_WRN)
        pb_frame.grid()
        pb.configure(mode='indeterminate'); pb.start(12)
        btn_ver_cache.configure(state='disabled')

        def _run():
            try:
                cache = _cache_load(rfc=solo_rfc)
                root.after(0, lambda c=cache: _aplicar_cache_resultado(c, ok=True))
            except Exception:
                import traceback as _tb
                err = _tb.format_exc()
                root.after(0, lambda e=err: _aplicar_cache_resultado(e, ok=False))

        threading.Thread(target=_run, daemon=True).start()

    def _arrancar_si_hay_raiz():
        """Al iniciar: actualiza info cache, carga estructura y restaura datos automáticamente."""
        # 1. Revisar si hay cache
        _actualizar_info_cache()

        # 2. Cargar estructura de carpeta si hay raíz guardada
        raiz = _cfg.get('raiz', '')
        if raiz and os.path.isdir(raiz):
            _state['raiz'] = raiz
            lbl_raiz.config(text=f'  {raiz}')
            raiz_var.set(raiz)
            try:
                _cargar_estructura()
                anios_ini_v.set(_cfg.get('anio_ini', anios_ini_v.get()))
                anios_fin_v.set(_cfg.get('anio_fin', anios_fin_v.get()))
                # Restaurar selección multi-RFC guardada
                saved_multi = _cfg.get('rfc_sel_multi', [])
                if saved_multi:
                    for v in _rfc_proc_vars.values(): v.set(False)
                    for rfc in saved_multi:
                        if rfc in _rfc_proc_vars:
                            _rfc_proc_vars[rfc].set(True)
                    _actualizar_rfc_proc_label()
            except Exception:
                pass

        # 3. Si hay datos en DuckDB o SQLite, cargar automáticamente en hilo
        #    (no bloquea el arranque aunque haya 60+ RFCs)
        try:
            n_duck = 0
            if _DUCK_OK:
                try:
                    with _duck_connect() as _con:
                        n_duck = _con.execute("SELECT COUNT(*) FROM resultados").fetchone()[0]
                except Exception:
                    pass
            n_sq = 0
            with _duck_connect() as _con:
                n_sq = _con.execute("SELECT COUNT(*) FROM resultados").fetchone()[0]
            tiene_cache = (n_duck > 0) or (n_sq > 0)
            fuente = "DuckDB" if n_duck > 0 else "SQLite"
        except Exception:
            tiene_cache = False
            fuente = "DB"

        if tiene_cache:
            _actualizar_info_cache()
            lbl_estado.config(
                text=f"⏳ Cargando datos desde {fuente}…", fg=_C_WRN)
            # Pequeño delay para que la ventana termine de dibujarse
            root.after(400, _cargar_cache_y_mostrar)


    def _abrir_excel_dir():
        import subprocess
        d = _state.get('excel_dir', '')
        if not d:
            messagebox.showinfo("Sin directorio", "Primero ejecuta la auditoría."); return
        try:
            if sys.platform == 'win32': os.startfile(d)
            elif sys.platform == 'darwin': subprocess.Popen(['open', d])
            else: subprocess.Popen(['xdg-open', d])
        except Exception as ex:
            messagebox.showinfo("Carpeta reportes", f"Los reportes están en:\n{d}\n\n{ex}")



    def _exportar_excel():
        """Exporta a Excel los datos VISIBLES (filtrados).
        Si no hay filtro activo exporta todo lo cargado.
        Siempre respeta exactamente lo que se muestra en pantalla."""
        fe = _state.get('filas_vis_emit') or []
        fr = _state.get('filas_vis_rec')  or []
        # Fallback: si filtros aún no se han aplicado, usar datos completos
        if not fe and not fr:
            fe = _state.get('filas_emit', [])
            fr = _state.get('filas_rec',  [])
        if not fe and not fr:
            messagebox.showwarning('Sin datos',
                'No hay datos cargados.\n'
                'Usa "Ver reporte DuckDB" o "Re-procesar XMLs" primero.')
            return
        dest = filedialog.askdirectory(title='Carpeta donde guardar los Excel')
        if not dest: return
        import pandas as _pd
        n_vis = len(fe) + len(fr)
        lbl_estado.config(text=f'Exportando Excel ({n_vis:,} registros visibles)…', fg=_C_WRN)

        # Capturar snapshot de las listas filtradas antes de lanzar el hilo
        fe_snap = list(fe)
        fr_snap = list(fr)

        def _run():
            try:
                anios_lista_exp = [str(a) for a in range(
                    anios_ini_v.get(), anios_fin_v.get() + 1)]
                anios_str = '-'.join(anios_lista_exp)

                df_emit = _pd.DataFrame(fe_snap) if fe_snap else _pd.DataFrame()
                df_rec  = _pd.DataFrame(fr_snap) if fr_snap else _pd.DataFrame()

                # Agrupar por RFC y generar un Excel por RFC
                rfcs = set()
                if not df_emit.empty and 'MADRE_RFC_E' in df_emit.columns:
                    rfcs |= set(df_emit['MADRE_RFC_E'].dropna().unique())
                if not df_rec.empty and 'MADRE_RFC_R' in df_rec.columns:
                    rfcs |= set(df_rec['MADRE_RFC_R'].dropna().unique())
                if not rfcs:
                    rfcs = {'REPORTE'}

                for rfc in sorted(rfcs):
                    sub = {}
                    if not df_emit.empty:
                        mask = df_emit.get('MADRE_RFC_E', _pd.Series(dtype=str)) == rfc
                        if mask.any():
                            sub['Emitidos'] = df_emit[mask].copy()
                    if not df_rec.empty:
                        mask = df_rec.get('MADRE_RFC_R', _pd.Series(dtype=str)) == rfc
                        if mask.any():
                            sub['Recibidos'] = df_rec[mask].copy()
                    if sub:
                        archivo = os.path.join(dest, f'{rfc}_{anios_str}.xlsx')
                        exportar_excel_combinado(sub, archivo)

                prog_q.put(('excel_ok', dest))
            except Exception:
                import traceback as _tb
                prog_q.put(('excel_err', _tb.format_exc()))

        threading.Thread(target=_run, daemon=True).start()

    def _exportar_parquet():
        """Exporta a Parquet los datos VISIBLES (filtrados).
        Genera un archivo .parquet por RFC y sub_tipo en la carpeta elegida.
        """
        fe = _state.get('filas_vis_emit') or []
        fr = _state.get('filas_vis_rec')  or []
        if not fe and not fr:
            fe = _state.get('filas_emit', [])
            fr = _state.get('filas_rec',  [])
        if not fe and not fr:
            messagebox.showwarning('Sin datos',
                'No hay datos cargados.\n'
                'Usa "Ver reporte DuckDB" o "Re-procesar XMLs" primero.')
            return
        dest = filedialog.askdirectory(title='Carpeta donde guardar los Parquet')
        if not dest:
            return

        import pandas as _pd
        n_vis = len(fe) + len(fr)
        lbl_estado.config(text=f'Exportando Parquet ({n_vis:,} registros)…', fg=_C_WRN)

        fe_snap = list(fe)
        fr_snap = list(fr)

        def _run():
            try:
                anios_lista_exp = [str(a) for a in range(
                    anios_ini_v.get(), anios_fin_v.get() + 1)]
                anios_str = '-'.join(anios_lista_exp)

                df_emit = _pd.DataFrame(fe_snap) if fe_snap else _pd.DataFrame()
                df_rec  = _pd.DataFrame(fr_snap) if fr_snap else _pd.DataFrame()

                rfcs = set()
                if not df_emit.empty and 'MADRE_RFC_E' in df_emit.columns:
                    rfcs |= set(df_emit['MADRE_RFC_E'].dropna().unique())
                if not df_rec.empty and 'MADRE_RFC_R' in df_rec.columns:
                    rfcs |= set(df_rec['MADRE_RFC_R'].dropna().unique())
                if not rfcs:
                    rfcs = {'REPORTE'}

                for rfc in sorted(rfcs):
                    sub = {}
                    if not df_emit.empty:
                        mask = df_emit.get('MADRE_RFC_E', _pd.Series(dtype=str)) == rfc
                        if mask.any():
                            sub['Emitidos'] = df_emit[mask].copy()
                    if not df_rec.empty:
                        mask = df_rec.get('MADRE_RFC_R', _pd.Series(dtype=str)) == rfc
                        if mask.any():
                            sub['Recibidos'] = df_rec[mask].copy()
                    if sub:
                        prefijo = f'{rfc}_{anios_str}'
                        exportar_parquet_combinado(sub, dest, prefijo=prefijo)

                prog_q.put(('parquet_ok', dest))
            except Exception:
                import traceback as _tb
                prog_q.put(('parquet_err', _tb.format_exc()))

        threading.Thread(target=_run, daemon=True).start()

    _consolidado_win = [None]   # guard: solo una ventana consolidado a la vez
    _consolidado_abriendo = [False]  # flag anti-race: True mientras se está creando

    def _abrir_consolidado():
        """Abre el visor Consolidado con los datos VISIBLES (filtros aplicados)."""
        # Evitar ventanas duplicadas — verificar si ya existe
        if _consolidado_win[0] is not None:
            try:
                if _consolidado_win[0].winfo_exists():
                    _consolidado_win[0].lift()
                    _consolidado_win[0].focus_force()
                    return
            except Exception:
                pass
            _consolidado_win[0] = None

        # Anti-race: evitar doble apertura por doble clic rápido
        if _consolidado_abriendo[0]:
            return
        _consolidado_abriendo[0] = True

        # Deshabilitar botón mientras se abre
        try: btn_consolidado.configure(state='disabled')
        except Exception: pass

        # Usar filas visibles (post-filtro) — si no hay aún, usar todas las filas
        fe = _state.get('filas_vis_emit') or _state.get('filas_emit', [])
        fr = _state.get('filas_vis_rec')  or _state.get('filas_rec',  [])

        if not fe and not fr:
            _consolidado_abriendo[0] = False
            try: btn_consolidado.configure(state='normal')
            except Exception: pass
            messagebox.showinfo('Sin datos',
                'Carga primero un reporte.\n'
                'Usa "Ver reporte guardado" o "Re-procesar XMLs".'); return

        try:
            import pandas as _pd
            datos = {}
            if fe: datos['Emitidos']  = _pd.DataFrame(fe)
            if fr: datos['Recibidos'] = _pd.DataFrame(fr)
        except Exception as ex:
            _consolidado_abriendo[0] = False
            try: btn_consolidado.configure(state='normal')
            except Exception: pass
            messagebox.showerror('Error preparando datos', str(ex)); return

        root.after(0, lambda: _abrir_consolidado_toplevel(root, datos))

    def _abrir_consolidado_toplevel(parent, datos):
        """Crea la ventana consolidado como Toplevel del root principal."""
        def _on_consolidado_close(win):
            """Callback que llama el Toplevel cuando se cierra — resetea el guard."""
            # Liberar grab ANTES de destruir para evitar ventana bloqueada
            try:
                if win.winfo_exists():
                    win.grab_release()
                    win.destroy()
            except Exception:
                pass
            # Resetear guards DESPUÉS de destruir
            _consolidado_win[0] = None
            _consolidado_abriendo[0] = False
            try: btn_consolidado.configure(state='normal')
            except Exception: pass

        win = mostrar_gui_consolidado(datos_externos=datos, parent=parent,
                                      on_close=_on_consolidado_close)
        if win is not None:
            _consolidado_win[0] = win
            # Resetear flag de apertura — la ventana ya está viva, el guard es _consolidado_win
            _consolidado_abriendo[0] = False
        else:
            # Si no se pudo crear, resetear guard y rehabilitar botón
            _consolidado_abriendo[0] = False
            try: btn_consolidado.configure(state='normal')
            except Exception: pass

    # ─────────────────────────────────────────────────────────────────────────
    # Lógica de ejecución principal + poll de resultados
    # ─────────────────────────────────────────────────────────────────────────

    _poll_running = [True]  # token compartido con el hilo poll
    prog_q = _queue.Queue()

    def _df_a_filas(dfs_por_rfc: dict, sub_tipo: str):
        try:
            import pandas as pd
            frames = []
            for rfc, sub_dict in dfs_por_rfc.items():
                df = sub_dict.get(sub_tipo)
                if df is not None and not df.empty:
                    frames.append(df)
            if not frames: return []
            merged = pd.concat(frames, ignore_index=True)
            merged = _agrupar_para_visor(merged)
            if 'MATERIALIDAD_SAT' in merged.columns:
                merged['_RIESGO'] = merged['MATERIALIDAD_SAT'].apply(
                    lambda v: str(v or '').split('—')[0].strip()[:30])
            else:
                merged['_RIESGO'] = ''
            return merged.to_dict(orient='records')
        except Exception:
            return []

    def _aplicar(msg):
        if msg[0] == "pct":
            pct, rfc_label, xml_label = msg[1], msg[2], msg[3]
            pb.configure(mode='determinate')
            pb['value'] = pct
            pb_lbl.configure(text=f"RFC {rfc_label}  |  {xml_label}  |  {pct:.0f}%")
            lbl_estado.configure(text=f"Procesando… RFC {rfc_label}", fg=_C_WRN)
        elif msg[0] == "log":
            _consola(msg[1])
        elif msg[0] == "checkpoint":
            # RFC terminado — actualizar label y log
            _, rfc_done, n_done, n_total = msg
            pct_done = n_done / max(n_total, 1) * 100
            pb.configure(mode='determinate')
            pb['value'] = pct_done
            pb_lbl.configure(text=f"✓ {rfc_done}  |  {n_done}/{n_total} RFCs  |  {pct_done:.0f}%")
            lbl_estado.configure(
                text=f"✓ {n_done}/{n_total} RFCs completados", fg=_C_WRN)
        elif msg[0] == "audit_ok":
            _poll_running[0] = False
            _, anios_proc, anios_str_file, excel_dir = msg
            _state['excel_dir'] = excel_dir

            lbl_estado.config(text="Cargando resultados…", fg=_C_WRN)
            pb.configure(mode='indeterminate'); pb.start(12)
            pb_frame.grid()

            def _cargar_bg():
                import pandas as _pd
                try:
                    # Cargar TODOS los años disponibles en la DB, no solo los del último proceso
                    try:
                        with _duck_connect() as _con_bg:
                            _anios_bg = sorted({
                                r[0] for r in _con_bg.execute(
                                    "SELECT DISTINCT anio FROM resultados"
                                ).fetchall()
                                if r[0] and r[0].isdigit() and len(r[0]) == 4
                            })
                    except Exception:
                        _anios_bg = [a for a in anios_str_file.split('_') if a.strip()]
                    _partes_e_bg, _partes_r_bg = [], []
                    for _a_bg in _anios_bg:
                        _pe_bg = _resultados_cargar(anio=_a_bg, sub_tipo='Emitidos')
                        _pr_bg = _resultados_cargar(anio=_a_bg, sub_tipo='Recibidos')
                        if _pe_bg is not None and not _pe_bg.empty: _partes_e_bg.append(_pe_bg)
                        if _pr_bg is not None and not _pr_bg.empty: _partes_r_bg.append(_pr_bg)
                    _df_e = _pd.concat(_partes_e_bg, ignore_index=True) if _partes_e_bg else None
                    _df_r = _pd.concat(_partes_r_bg, ignore_index=True) if _partes_r_bg else None
                    if (_df_e is None or _df_e.empty) and (_df_r is None or _df_r.empty):
                        _df_e = _resultados_cargar(sub_tipo='Emitidos')
                        _df_r = _resultados_cargar(sub_tipo='Recibidos')
                    _df_emit = _df_e if _df_e is not None else _pd.DataFrame()
                    _df_rec  = _df_r if _df_r is not None else _pd.DataFrame()

                    def _df_to_filas(df):
                        if df is None or df.empty: return []
                        df = _agrupar_para_visor(df)
                        if 'MATERIALIDAD_SAT' in df.columns:
                            df = df.copy()
                            df['_RIESGO'] = df['MATERIALIDAD_SAT'].apply(
                                lambda v: str(v or '').split('—')[0].strip()[:30])
                        return df.to_dict(orient='records')

                    fe = _df_to_filas(_df_emit)
                    fr = _df_to_filas(_df_rec)
                    root.after(0, lambda: _aplicar_filas(fe, fr, anios_proc))
                except Exception:
                    import traceback as _tb
                    root.after(0, lambda err=_tb.format_exc(): _aplicar_error_carga(err))

            def _aplicar_filas(fe, fr, anios_proc):
                _state['filas_emit'] = fe
                _state['filas_rec']  = fr
                _gear_stop(ok=True)
                pb.stop(); pb['value'] = 100; pb_frame.grid_remove()
                btn_analizar.configure(state='normal')
                btn_excel.configure(state='normal')
                btn_parquet.configure(state='normal')
                btn_consolidado.configure(state='normal')
                n = len(fe) + len(fr)
                lbl_estado.config(
                    text=f"✓ {n:,} registros — listo",
                    fg=_C_OK)
                _actualizar_combos_resultado(fe, fr)
                _reset_todos_filtros()
                _refiltrar()
                _cache_save(fe, fr)
                rfcs_proc_keys = list({f.get('MADRE_RFC_E') or f.get('MADRE_RFC_R','')
                                       for f in fe + fr})
                _cache_meta_save(rfcs_proc_keys, anios_proc)
                _actualizar_info_cache()
                _guardar_cfg()
                # ── Notificación sonora y popup al terminar ───────────────────
                try:
                    import winsound
                    winsound.MessageBeep(winsound.MB_ICONASTERISK)
                except Exception:
                    pass
                messagebox.showinfo("✅ Auditoría completada",
                    f"Procesamiento terminado.\n\n"
                    f"  📤 Emitidos:  {len(fe):,} registros\n"
                    f"  📥 Recibidos: {len(fr):,} registros\n\n"
                    f"Revisa el log en: auditoria_progreso.log")

            def _aplicar_error_carga(err):
                _gear_stop(ok=False)
                pb.stop(); pb_frame.grid_remove()
                btn_analizar.configure(state='normal')
                lbl_estado.config(text="✗ Error cargando resultados", fg=_C_BAD)
                messagebox.showerror("Error cargando resultados", err[:1400])

            import threading as _thr
            _thr.Thread(target=_cargar_bg, daemon=True).start()

        elif msg[0] == "audit_err":
            _poll_running[0] = False
            _, err = msg
            _gear_stop(ok=False)
            pb_frame.grid_remove()
            btn_analizar.configure(state='normal')
            lbl_estado.config(text="✗ Error en análisis", fg=_C_BAD)
            messagebox.showerror("Error en análisis",
                "Ocurrió un error al ejecutar la auditoría:\n\n" + err[:1400])

        elif msg[0] == 'excel_ok':
            _, d = msg
            lbl_estado.config(text=f'✓ Excel exportado en: {d}', fg=_C_OK)
            try:
                import subprocess
                if sys.platform == 'win32': os.startfile(d)
                elif sys.platform == 'darwin': subprocess.Popen(['open', d])
                else: subprocess.Popen(['xdg-open', d])
            except: pass

        elif msg[0] == 'excel_err':
            _, err2 = msg
            lbl_estado.config(text='✗ Error exportando Excel', fg=_C_BAD)
            messagebox.showerror('Error exportando Excel', err2[:1400])

        elif msg[0] == 'parquet_ok':
            _, d = msg
            lbl_estado.config(text=f'✓ Parquet exportado en: {d}', fg=_C_OK)
            try:
                import subprocess
                if sys.platform == 'win32': os.startfile(d)
                elif sys.platform == 'darwin': subprocess.Popen(['open', d])
                else: subprocess.Popen(['xdg-open', d])
            except: pass

        elif msg[0] == 'parquet_err':
            _, err2 = msg
            lbl_estado.config(text='✗ Error exportando Parquet', fg=_C_BAD)
            messagebox.showerror('Error exportando Parquet', err2[:1400])

    def _poll_thread():
        while _poll_running[0]:
            try:
                msg = prog_q.get(timeout=0.5)
                root.after(0, lambda m=msg: _aplicar(m))
            except _queue.Empty:
                continue

    # _poll_thread se arranca dinámicamente en cada _ejecutar()

    def _ejecutar():
        raiz = _state['raiz']
        if not raiz or not os.path.isdir(raiz):
            messagebox.showerror("Carpeta inválida", "Abre primero la carpeta raíz."); return
        ini = anios_ini_v.get(); fin = anios_fin_v.get()
        if ini > fin:
            messagebox.showerror("Rango inválido", f"Año ini ({ini}) > año fin ({fin})"); return
        anios_sel   = [str(a) for a in range(ini, fin + 1)]
        rfc_proc_set = _get_rfc_proc_set()
        rfcs_filtro  = sorted(rfc_proc_set) if rfc_proc_set else None  # None = Todos
        dest = None  # sin Excel hasta que el usuario lo solicite
        total_n = len(rfcs_filtro or _state['rfcs'])

        btn_analizar.configure(state='disabled')
        btn_excel.configure(state='disabled')
        btn_parquet.configure(state='disabled')
        lbl_estado.config(text="Iniciando análisis…", fg=_C_WRN)
        # Limpiar cola y detener barra anterior
        try:
            while True: prog_q.get_nowait()
        except _queue.Empty: pass
        try: pb.stop()
        except: pass
        pb_frame.grid()
        pb.configure(mode='indeterminate'); pb.start(12)
        pb_lbl.config(text="Cargando XMLs…")
        txt_console.configure(state="normal"); txt_console.delete("1.0", tk.END)
        txt_console.configure(state="disabled")
        _gear_start()
        # Señalar al hilo anterior que pare y arrancar uno nuevo
        _poll_running[0] = False
        # Pequeño delay sin bloquear el hilo principal: _poll_running[0] = True
        # se activará en el próximo ciclo tras el time.sleep interno del hilo anterior
        _poll_running[0] = True
        threading.Thread(target=_poll_thread, daemon=True).start()

        def run():
            _idx = [0]
            _orig = sys.stdout

            # ── Log en archivo — respaldo en tiempo real ──────────────────────
            _log_path = os.path.join(
                os.path.dirname(os.path.abspath(
                    sys.executable if getattr(sys, 'frozen', False) else __file__)),
                'auditoria_progreso.log')
            try:
                _log_f = open(_log_path, 'a', encoding='utf-8', buffering=1)
                from datetime import datetime as _dt
                _log_f.write(f"\n{'='*60}\n{_dt.now():%Y-%m-%d %H:%M:%S} — Inicio\n{'='*60}\n")
            except Exception:
                _log_f = None

            class _W(io.TextIOBase):
                _b = ""
                def write(self, t):
                    if not t: return 0
                    # Escribir al log en tiempo real
                    if _log_f:
                        try: _log_f.write(t)
                        except Exception: pass
                    self._b += t
                    while "\n" in self._b or "\r" in self._b:
                        for sep in ("\n", "\r"):
                            i = self._b.find(sep)
                            if i == -1: continue
                            ln = self._b[:i]; self._b = self._b[i+1:]
                            prog_q.put(("log", ln))
                            m = _re.search(r'(\d+)%\s+(\d+)[,/](\d+)', ln)
                            if m:
                                px = int(m.group(1)); dn = int(m.group(2)); tn = int(m.group(3))
                                pb_val = (_idx[0]-1)/max(total_n,1)*100
                                pf = (px/100)/max(total_n,1)*100
                                prog_q.put(("pct", min(99, pb_val+pf),
                                            f"{_idx[0]}/{total_n}",
                                            f"{dn:,}/{tn:,} XMLs"))
                            m2 = _re.search(r'\[(\d+)/\d+\]\s+(\S+)', ln)
                            if m2: _idx[0] = int(m2.group(1))
                            # Checkpoint: RFC guardado en DB
                            m3 = _re.search(r'✅\s+(\S+)\s*/\s*(Emitidos|Recibidos).*filas guardadas', ln)
                            if m3:
                                prog_q.put(("checkpoint", m3.group(1), _idx[0], total_n))
                            break
                    return len(t)
                def flush(self): pass

            sys.stdout = _W()
            try:
                ejecutar_auditoria_ejercicio(
                    directorio_raiz=raiz,
                    anio_filtro=anios_sel,
                    rfcs_filtro=rfcs_filtro,
                    carpeta_reportes=dest)
                # Expandir anios_str_file con TODOS los años en la DB
                # para que _cargar_bg y _cache_meta_save vean 2025+2026, no solo 2026
                try:
                    with _duck_connect() as _con_a:
                        _anios_db_a = sorted({
                            r[0] for r in _con_a.execute(
                                "SELECT DISTINCT anio FROM resultados"
                            ).fetchall()
                            if r[0] and r[0].isdigit() and len(r[0]) == 4
                        })
                    anios_str_file = '_'.join(_anios_db_a) if _anios_db_a else '_'.join(anios_sel)
                except Exception:
                    anios_str_file = '_'.join(anios_sel)
                if _log_f:
                    try:
                        from datetime import datetime as _dt
                        _log_f.write(f"\n{'='*60}\n{_dt.now():%Y-%m-%d %H:%M:%S} — COMPLETADO\n{'='*60}\n")
                        _log_f.close()
                    except Exception: pass
                prog_q.put(("audit_ok", anios_sel, anios_str_file, dest))
            except Exception:
                import traceback as _tb
                err_txt = _tb.format_exc()
                if _log_f:
                    try: _log_f.write(f"\nERROR:\n{err_txt}\n"); _log_f.close()
                    except Exception: pass
                prog_q.put(("audit_err", err_txt))
            finally:
                sys.stdout = _orig

        threading.Thread(target=run, daemon=True).start()

    def _cerrar_principal():
        _guardar_cfg()
        _mostrar_gui_win[0] = None
        root.destroy()

    root.protocol('WM_DELETE_WINDOW', _cerrar_principal)
    root.after(300, _arrancar_si_hay_raiz)
    root.lift()
    root.focus_force()
    root.mainloop()
    _mostrar_gui_win[0] = None   # limpiar guard al salir del mainloop


# ─────────────────────────────────────────────────────────────────────────────

# ═════════════════════════════════════════════════════════════════════════════
# MÓDULO CONSOLIDADO — integrado
# ═════════════════════════════════════════════════════════════════════════════
import glob as _glob
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter

FONT_HEADER  = Font(bold=True, color="FFFFFF", name="Arial", size=9)
FONT_CELL    = Font(name="Arial", size=9)
FONT_TOTAL   = Font(bold=True, name="Arial", size=9)
ALIGN_CENTER = Alignment(horizontal="center", vertical="center", wrap_text=True)
ALIGN_LEFT   = Alignment(horizontal="left",   vertical="center")
ALIGN_RIGHT  = Alignment(horizontal="right",  vertical="center")
NUM_PESO     = '#,##0.00'
# Borde vertical blanco para delimitar columnas
_SIDE_COL    = Side(style="thin", color="FFFFFF")
_BORDER_COL  = Border(left=_SIDE_COL, right=_SIDE_COL)

FILL_EMIT  = PatternFill("solid", start_color="1F4E79")  # azul oscuro
FILL_REC   = PatternFill("solid", start_color="145A32")  # verde oscuro
FILL_SUB   = PatternFill("solid", start_color="D6E4F0")  # azul claro subtotal
FILL_TOTE  = PatternFill("solid", start_color="AED6F1")
FILL_TOTR  = PatternFill("solid", start_color="A9DFBF")
FILL_DED   = PatternFill("solid", start_color="D5F5E3")  # verde claro
FILL_REV   = PatternFill("solid", start_color="FEF9E7")  # amarillo claro
FILL_NDED  = PatternFill("solid", start_color="FDEBD0")  # naranja claro
FILL_ALT   = PatternFill("solid", start_color="F4F6F7")  # gris muy claro
FILL_HURF  = PatternFill("solid", start_color="F9EBEA")  # rojo muy claro — huérfanos

# Encabezados de grupo de columnas monetarias
FILL_GRP_BASE = PatternFill("solid", start_color="2E4053")
FILL_GRP_IVA  = PatternFill("solid", start_color="1A5276")
FILL_GRP_IEPS = PatternFill("solid", start_color="4A235A")
FILL_GRP_RET  = PatternFill("solid", start_color="6E2F0A")
FILL_GRP_TOT  = PatternFill("solid", start_color="1D6A39")

FILL_MAP = {
    "base": FILL_GRP_BASE,
    "iva":  FILL_GRP_IVA,
    "ieps": FILL_GRP_IEPS,
    "ret":  FILL_GRP_RET,
    "tot":  FILL_GRP_TOT,
}

MESES = {
    "01": "Enero",   "02": "Febrero",  "03": "Marzo",
    "04": "Abril",   "05": "Mayo",     "06": "Junio",
    "07": "Julio",   "08": "Agosto",   "09": "Septiembre",
    "10": "Octubre", "11": "Noviembre","12": "Diciembre",
}

NUM_COLS = [
    "TOTAL_FACTURA_MADRE", "MONTO_TOTAL_PAGADO",
    "BASE_16_M", "IVA_16_M", "BASE_08_M", "IVA_08_M",
    "BASE_00_M", "IVA_00_M", "BASE_NO_OBJETO_M", "BASE_EXENTA_M", "BASE_IEPS_M", "IEPS_PRODUCTO_M",
    "IVA_RET_MADRE", "ISR_RET_MADRE",
    "BASE_ISR_M", "BASE_ISR",   # BASE_ISR_M = nombre actual; BASE_ISR = fallback anterior
    "B16_P", "I16_P", "B08_P", "I08_P", "B00_P", "I00_P",
    "B_NO_OBJ_P", "B_EXENTO_P", "IEPS_COBRADO", "BASE_IEPS_COBRADO",
    "IVA_RET_P", "ISR_RET_P",
]

# Etiquetas y claves internas para el desglose de montos
HEADERS_MONTOS = [
    ("BASE 16%",       "base16"),
    ("IVA 16%",        "iva16"),
    ("BASE 8%",        "base08"),
    ("IVA 8%",         "iva08"),
    ("BASE 0%",        "base00"),
    ("BASE NO OBJETO", "no_obj"),
    ("BASE EXENTA",    "base_ex"),
    ("RET. IVA",       "ret_iva"),
    ("RET. ISR",       "ret_isr"),
    ("BASE ISR",       "base_isr"),
    ("COBRADO/PAGADO", "cobrado"),
]

# Grupos de sub-encabezado (texto, n_columnas, clave fill)
SUBGRUPOS_MONTOS = [
    ("BASES",           5, "base"),   # base16, base08, base00, no_obj, base_ex
    ("IVA TRASLADADO",  2, "iva"),    # iva16, iva08
    ("RETENCIONES / BASE ISR", 3, "ret"),    # ret_iva, ret_isr, base_isr
    ("TOTAL",           1, "tot"),    # cobrado
]


# ─── HELPERS GENERALES ───────────────────────────────────────────────────────

def c(df, col, default=""):
    return df[col] if col in df.columns else pd.Series([default] * len(df))


def prep(df):
    df = df.copy()
    for col in NUM_COLS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)
    return df


# Estados que representan cobro/pago real confirmado
_ESTADOS_COBRADO = {
    "MADRE + REP — COBRADO",
    "SOLO MADRE — PUE (CONTADO)",
}

def filtrar_cobrado(df):
    """
    Retiene solo filas con cobro/pago real:
      - MONTO_TOTAL_PAGADO != 0  → cobrado, pagado o nota de crédito con monto
      - O es NOTA DE CRÉDITO con TOTAL_FACTURA_MADRE != 0 (NC cuyo MTP quedó en 0)
    Excluye filas donde todo es cero: pendientes sin REP y PUE canceladas.
    Si las columnas no existen, devuelve el df sin filtrar (compatibilidad).
    """
    col_mtp = "MONTO_TOTAL_PAGADO"
    col_tfm = "TOTAL_FACTURA_MADRE"
    col_ep  = "ESTADO_PAGO_MADRE"

    if col_mtp not in df.columns:
        return df   # compatibilidad con reportes anteriores

    mtp = pd.to_numeric(df[col_mtp], errors="coerce").fillna(0.0)
    tfm = pd.to_numeric(df.get(col_tfm, pd.Series([0.0]*len(df))), errors="coerce").fillna(0.0)

    # Notas de crédito que tienen TFM != 0 aunque MTP sea 0
    es_nc = pd.Series([False]*len(df), index=df.index)
    if col_ep in df.columns:
        es_nc = df[col_ep].fillna("").astype(str).str.upper().str.contains("NOTA", na=False)

    mask = (mtp != 0) | (es_nc & (tfm != 0))

    excluidas = (~mask).sum()
    if excluidas > 0:
        print(f"      ⚠️  Filtro cobrado: {excluidas:,} filas sin monto excluidas (pendientes/canceladas)")
    return df[mask].copy()


def get_montos(df):
    """Devuelve dict de Series numéricas para cada concepto monetario."""
    def pick(rep, mad):
        if rep in df.columns:
            return pd.to_numeric(df[rep], errors="coerce").fillna(0.0)
        if mad in df.columns:
            return pd.to_numeric(df[mad], errors="coerce").fillna(0.0)
        return pd.Series([0.0] * len(df))

    return {
        "base16":   pick("B16_P",            "BASE_16_M"),
        "iva16":    pick("I16_P",            "IVA_16_M"),
        "base08":   pick("B08_P",            "BASE_08_M"),
        "iva08":    pick("I08_P",            "IVA_08_M"),
        "base00":   pick("B00_P",            "BASE_00_M"),
        "no_obj":   pick("B_NO_OBJ_P",       "BASE_NO_OBJETO_M"),
        "base_ex":  pick("B_EXENTO_P",       "BASE_EXENTA_M"),
        "ieps_base":pick("BASE_IEPS_COBRADO","BASE_IEPS_M"),
        "ieps_imp": pick("IEPS_COBRADO",     "IEPS_PRODUCTO_M"),
        "ret_iva":  pick("IVA_RET_P",        "IVA_RET_MADRE"),
        "ret_isr":  pick("ISR_RET_P",        "ISR_RET_MADRE"),
        "base_isr": pick("BASE_ISR",         "BASE_ISR_M"),  # BASE_ISR = proporcional cobrado (equiv. a _P); BASE_ISR_M = fallback madre
        "cobrado":  pick("MONTO_TOTAL_PAGADO","TOTAL_FACTURA_MADRE"),
    }


def propio(df, sub_tipo):
    """RFC y nombre del dueño del XML (el cliente cuya carpeta se procesó)."""
    if sub_tipo == "Emitidos":
        return c(df, "MADRE_RFC_E").fillna(""), c(df, "MADRE_NOM_E").fillna("")
    return c(df, "MADRE_RFC_R").fillna(""), c(df, "MADRE_NOM_R").fillna("")

def contraparte(df, sub_tipo):
    """RFC y nombre de la contraparte (a quien le factura o de quien recibe)."""
    if sub_tipo == "Emitidos":
        return c(df, "MADRE_RFC_R").fillna(""), c(df, "MADRE_NOM_R").fillna("")
    return c(df, "MADRE_RFC_E").fillna(""), c(df, "MADRE_NOM_E").fillna("")


# ─── HELPERS DE FORMATO ──────────────────────────────────────────────────────

def titulo_hoja(ws, texto, fill, ncols):
    ws.append([texto])
    ws["A1"].font      = Font(bold=True, size=11, name="Arial", color="FFFFFF")
    ws["A1"].fill      = fill
    ws["A1"].alignment = ALIGN_LEFT
    ws.row_dimensions[1].height = 22
    if ncols > 1:
        ws.merge_cells(f"A1:{get_column_letter(ncols)}1")


def titulo_seccion(ws, texto, fill, ncols):
    """Título de sección dentro de una hoja compartida (sin merge global ni freeze)."""
    ws.append([texto])
    r = ws.max_row
    cell = ws.cell(row=r, column=1, value=texto)
    cell.font      = Font(bold=True, size=11, name="Arial", color="FFFFFF")
    cell.fill      = fill
    cell.alignment = ALIGN_LEFT
    ws.row_dimensions[r].height = 22


def subheader_row(ws, id_label, n_id, fill_header):
    """Fila de grupos de columnas: ID block + bloques monetarios."""
    grupos = [(id_label, n_id, "base")] + SUBGRUPOS_MONTOS
    fila_vals = []
    for texto, n, _ in grupos:
        fila_vals.extend([texto] + [""] * (n - 1))
    ws.append(fila_vals)
    r = ws.max_row
    ws.row_dimensions[r].height = 18
    col_idx = 1
    for texto, n, fk in grupos:
        fill = FILL_MAP[fk]
        if n > 1:
            ws.merge_cells(start_row=r, start_column=col_idx,
                           end_row=r,   end_column=col_idx + n - 1)
        cell = ws.cell(row=r, column=col_idx, value=texto)
        cell.font      = FONT_HEADER
        cell.fill      = fill
        cell.alignment = ALIGN_CENTER
        col_idx += n


def header_row(ws, headers, fill):
    ws.append(headers)
    r = ws.max_row
    ws.row_dimensions[r].height = 30
    for cell in ws[r]:
        cell.font      = FONT_HEADER
        cell.fill      = fill
        cell.alignment = ALIGN_CENTER


def data_row(ws, vals, fill=None, bold=False):
    ws.append(vals)
    r = ws.max_row
    for cell in ws[r]:
        cell.font      = FONT_TOTAL if bold else FONT_CELL
        cell.alignment = ALIGN_LEFT
        if fill:
            cell.fill = fill


def totals_preview_row(ws, fila_vals, fill, n_id):
    """Fila de totales que aparece DEBAJO de los encabezados de columna."""
    ws.append(fila_vals)
    r = ws.max_row
    ws.row_dimensions[r].height = 18
    for ci, cell in enumerate(ws[r], 1):
        cell.font   = FONT_TOTAL
        cell.fill   = fill
        if ci > n_id:
            cell.number_format = NUM_PESO
            cell.alignment     = ALIGN_RIGHT
        else:
            cell.alignment = ALIGN_LEFT


def fmt_money(ws, col_indices, row_start=5):
    for row in ws.iter_rows(min_row=row_start, max_row=ws.max_row):
        for ci in col_indices:
            cell = row[ci - 1]
            cell.number_format = NUM_PESO
            cell.alignment     = ALIGN_RIGHT


def set_widths(ws, widths, freeze=False):
    for i, w in enumerate(widths, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    if freeze:
        ws.freeze_panes = "A5"  # fila 1=título, 2=subgrupos, 3=columnas, 4=totales, 5=datos


def money_idx(n_id):
    return list(range(n_id + 1, n_id + len(HEADERS_MONTOS) + 1))


# ─── CARGA DE DATOS ──────────────────────────────────────────────────────────

def _buscar_carpeta_reportes(carpeta_indicada):
    """
    Intenta ubicar la carpeta de reportes probando varias rutas comunes.
    Devuelve la ruta absoluta que existe, o None si no se encuentra.
    """
    candidatos = [
        carpeta_indicada,
        os.path.join(os.path.dirname(os.path.abspath(__file__)), carpeta_indicada),
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "Reportes_Auditoria"),
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "reportes_auditoria"),
        os.path.dirname(os.path.abspath(__file__)),   # misma carpeta del script
    ]
    for c in candidatos:
        if os.path.isdir(c):
            return os.path.abspath(c)
    return None


def cargar(carpeta, anios=None):
    """
    Carga los Excel de auditoría desde `carpeta`.

    anios : list[str] | None
        Lista de años a conservar (ej. ['2024', '2025']).
        Si es None o vacío, se cargan todos los datos sin filtrar.
        El filtro se aplica sobre AÑO_MES_COBRO (fecha de cobro real),
        con fallback a MADRE_AÑO_MES (emisión) o MADRE_EMISION.
    """
    carpeta_real = _buscar_carpeta_reportes(carpeta)

    if carpeta_real is None:
        print(f"\n❌ No se encontró la carpeta: {carpeta}")
        print("   Asegúrate de que la carpeta 'Reportes_Auditoria' existe junto al script.")
        print(f"   Directorio actual: {os.getcwd()}")
        print(f"   Ubicación del script: {os.path.dirname(os.path.abspath(__file__))}")
        raise FileNotFoundError(f"No se encontró la carpeta: {carpeta}")

    print(f"   📁 Carpeta encontrada: {carpeta_real}")

    # Tomar TODOS los xlsx — un reporte puede cubrir múltiples años
    archivos = _glob.glob(os.path.join(carpeta_real, "*.xlsx"))
    archivos = [a for a in archivos if "CONSOLIDADO" not in os.path.basename(a).upper()]

    if not archivos:
        contenido = os.listdir(carpeta_real)
        print(f"\n❌ No se encontraron archivos Excel en: {carpeta_real}")
        print(f"   Contenido de la carpeta ({len(contenido)} elementos):")
        for item in contenido[:20]:
            print(f"     • {item}")
        if len(contenido) > 20:
            print(f"     ... y {len(contenido)-20} más")
        raise FileNotFoundError(f"No se encontraron Excel en: {carpeta_real}")

    # Mapeo: clave interna → nombre exacto de hoja que genera auditoria_08032026.py
    # auditoria escribe: f"{sub_tipo} XML"  →  "Emitidos XML" / "Recibidos XML"
    HOJA_MAP = {
        "Emitidos":  "Emitidos XML",
        "Recibidos": "Recibidos XML",
    }

    anios_set = set(anios) if anios else set()

    dfs = {"Emitidos": [], "Recibidos": []}
    columnas_impresas = False
    for archivo in archivos:
        rfc = os.path.basename(archivo).split("_")[0]
        try:
            xls = pd.ExcelFile(archivo)
            hojas_lower = {h.lower(): h for h in xls.sheet_names}
            for sub, nombre_hoja in HOJA_MAP.items():
                hoja_real = hojas_lower.get(nombre_hoja.lower())
                if not hoja_real:
                    print(f"    ⚠️  {os.path.basename(archivo)}: no tiene hoja '{nombre_hoja}'")
                    print(f"         Hojas disponibles: {xls.sheet_names}")
                    continue

                df = pd.read_excel(xls, sheet_name=hoja_real, dtype=str)
                df["_RFC_OWN"] = rfc

                # ── Filtro multi-año por contenido, no por nombre de archivo ──
                if anios_set:
                    if "AÑO_MES_COBRO" in df.columns:
                        # AÑO_MES_COBRO = "YYYY/MM" → año = primeros 4 caracteres
                        anio_serie = df["AÑO_MES_COBRO"].astype(str).str[:4]
                    elif "MADRE_AÑO_MES" in df.columns:
                        anio_serie = df["MADRE_AÑO_MES"].astype(str).str[:4]
                    elif "MADRE_EMISION" in df.columns:
                        anio_serie = df["MADRE_EMISION"].astype(str).str[:4]
                    else:
                        anio_serie = pd.Series([""] * len(df))
                    df = df[anio_serie.isin(anios_set)].copy()
                    if df.empty:
                        print(f"    ⏭  {os.path.basename(archivo)} → '{hoja_real}': sin filas para {sorted(anios_set)}")
                        continue

                dfs[sub].append(df)
                print(f"    📄 {os.path.basename(archivo)} → '{hoja_real}' ({sub}): {len(df):,} filas")

                if not columnas_impresas:
                    cols_pago = [col for col in df.columns if any(k in col.upper() for k in
                                 ["PAGO", "MET", "PUE", "REP", "FORMA", "CFDI"])]
                    print(f"\n   🔍 Columnas relacionadas con pago encontradas en '{hoja_real}':")
                    for cp in cols_pago:
                        print(f"      → {cp}")
                    if not cols_pago:
                        print(f"   ⚠️  Ninguna columna de pago detectada. Columnas disponibles:")
                        for col in df.columns:
                            print(f"      · {col}")
                    columnas_impresas = True
        except Exception as e:
            print(f"  ⚠️  Error leyendo {archivo}: {e}")

    return {k: pd.concat(v, ignore_index=True) for k, v in dfs.items() if v}


# ─── HOJA 1: POR MES / CLIENTE ───────────────────────────────────────────────

def hoja_mes_cliente(ws, df, sub_tipo, fill):
    df = filtrar_cobrado(prep(df))
    m  = get_montos(df)
    for k, v in m.items():
        df[f"__m_{k}"] = v

    # Mes de cobro
    # Priorizar AÑO_MES_COBRO (fecha real de cobro/pago).
    # Fallback: MADRE_AÑO_MES (emisión) o MADRE_EMISION.
    if "AÑO_MES_COBRO" in df.columns:
        df["__anio_mes"] = df["AÑO_MES_COBRO"].astype(str).str.strip()
        df["__mes"]      = df["__anio_mes"].str[-2:].str.zfill(2)
    elif "MADRE_AÑO_MES" in df.columns:
        df["__anio_mes"] = df["MADRE_AÑO_MES"].astype(str).str.strip()
        df["__mes"]      = df["__anio_mes"].str[-2:].str.zfill(2)
    elif "MADRE_EMISION" in df.columns:
        df["__anio_mes"] = df["MADRE_EMISION"].astype(str).str[:7].str.replace("-", "/")
        df["__mes"]      = df["MADRE_EMISION"].astype(str).str[5:7]
    else:
        df["__anio_mes"] = "Sin fecha"
        df["__mes"]      = "00"

    rfc_p, nom_p = propio(df, sub_tipo)
    rfc_c, nom_c = contraparte(df, sub_tipo)
    df["__rfc_p"] = rfc_p.values
    df["__nom_p"] = nom_p.values
    df["__rfc_c"] = rfc_c.values
    df["__nom_c"] = nom_c.values

    # Columnas de clasificación
    col_reg = ("DESC_REGIMEN_E" if "DESC_REGIMEN_E" in df.columns else
               "MADRE_REG_E"   if sub_tipo == "Emitidos" else "MADRE_REG_R")
    df["__reg"] = c(df, col_reg).fillna("Sin régimen")
    df["__uso"] = c(df, "DESC_USO_CFDI").fillna(c(df, "MADRE_USO_CFDI").fillna(""))
    df["__ded"] = c(df, "ESTADO_DEDUCIBILIDAD").fillna("SIN DATO")
    df["__metpago"] = c(df, "FORMA_PAGO").fillna(c(df, "MADRE_METODO").fillna(""))
    # PUE / REP: viene en MADRE_METODO (valores como PUE o REP)
    metpago_raw = c(df, "MADRE_METODO").fillna(c(df, "FORMA_PAGO").fillna("")).astype(str).str.upper()
    df["__pue_rep"] = "otro"
    df.loc[metpago_raw.str.contains("PUE", na=False), "__pue_rep"] = "PUE"
    df.loc[~metpago_raw.str.contains("PUE", na=False) & metpago_raw.str.contains("REP", na=False), "__pue_rep"] = "REP"
    _mask_otro = df["__pue_rep"] == "otro"
    df.loc[_mask_otro, "__pue_rep"] = metpago_raw[_mask_otro].str.strip()

    etiq_contra = "RFC CLIENTE (RECEPTOR)" if sub_tipo == "Emitidos" else "RFC PROVEEDOR (EMISOR)"
    etiq_nom    = "NOMBRE CLIENTE"          if sub_tipo == "Emitidos" else "NOMBRE PROVEEDOR"

    COLS_ID = ["MES", "RFC PROPIO", "NOMBRE PROPIO",
               etiq_contra, etiq_nom,
               "RÉGIMEN FISCAL", "USO CFDI", "MÉTODO DE PAGO", "PUE / REP", "DEDUCIBILIDAD", "FACTURAS"]
    COLS_M  = [h for h, _ in HEADERS_MONTOS]
    ncols   = len(COLS_ID) + len(COLS_M)

    # ── Pre-computar agg y totales antes de escribir encabezados ─────────────
    grp_k = ["__anio_mes", "__mes", "__rfc_p", "__nom_p", "__rfc_c", "__nom_c",
             "__reg", "__uso", "__metpago", "__pue_rep", "__ded"]
    agg_d = {f"__m_{k}": "sum" for k in m}
    if "MADRE_UUID" in df.columns:
        agg_d["MADRE_UUID"] = "nunique"
    else:
        agg_d["__rfc_p"] = "count"
    agg = df.groupby(grp_k, sort=True).agg(agg_d).reset_index()
    nfact_col   = "MADRE_UUID" if "MADRE_UUID" in agg.columns else "__rfc_p"
    _tot_prev   = {k: float(agg[f"__m_{k}"].sum()) if f"__m_{k}" in agg.columns else 0.0
                   for k in m}
    _nf_prev    = int(agg[nfact_col].sum()) if nfact_col in agg.columns else 0
    _fill_prev  = FILL_TOTE if sub_tipo == "Emitidos" else FILL_TOTR

    # ── Encabezado: título → subgrupos → nombres de columna → TOTALES ─────────
    titulo_seccion(ws, f"POR MES / CLIENTE — {sub_tipo.upper()}", fill, ncols)
    subheader_row(ws, "IDENTIFICACIÓN Y CLASIFICACIÓN", len(COLS_ID), fill)
    header_row(ws, COLS_ID + COLS_M, fill)
    fila_prev = ["▶ TOTAL GENERAL"] + [""] * (len(COLS_ID) - 2) + [_nf_prev]
    for _, k in HEADERS_MONTOS:
        fila_prev.append(_tot_prev[k])
    totals_preview_row(ws, fila_prev, _fill_prev, len(COLS_ID))

    mes_act = None
    sub_acc = {k: 0.0 for k in list(m.keys()) + ["nf"]}
    tot_acc = {k: 0.0 for k in list(m.keys()) + ["nf"]}
    alt = False

    for _, row in agg.iterrows():
        anio_mes = str(row["__anio_mes"])
        mes      = str(row["__mes"]).zfill(2)
        estado   = str(row["__ded"])

        if mes_act is not None and anio_mes != mes_act:
            _sub_mes(ws, mes_act, sub_acc, len(COLS_ID))
            sub_acc = {k: 0.0 for k in sub_acc}
            alt = False
        mes_act = anio_mes

        nf = int(row.get(nfact_col, 0))

        ff = (FILL_DED  if "DEDUCIBLE" in estado and "NO" not in estado else
              FILL_REV  if "REVISIÓN"  in estado or "REVISION" in estado.upper() else
              FILL_NDED if "NO DEDUCIBLE" in estado else
              FILL_ALT  if alt else None)

        # Etiqueta de mes: si viene YYYY/MM mostrar "2025/01 — Enero", si solo MM mostrar "Enero"
        if "/" in anio_mes and len(anio_mes) == 7:
            mes_label = f"{anio_mes} — {MESES.get(mes, mes)}"
        else:
            mes_label = MESES.get(mes, mes)

        fila = [
            mes_label,
            str(row["__rfc_p"]),
            str(row["__nom_p"]),
            str(row["__rfc_c"]),
            str(row["__nom_c"]),
            str(row["__reg"]),
            str(row["__uso"]),
            str(row["__metpago"]),
            str(row["__pue_rep"]),
            estado,
            nf,
        ]
        for _, k in HEADERS_MONTOS:
            fila.append(float(row.get(f"__m_{k}", 0.0)))

        data_row(ws, fila, fill=ff)
        alt = not alt

        sub_acc["nf"] += nf; tot_acc["nf"] += nf
        for k in m:
            v = float(row.get(f"__m_{k}", 0.0))
            sub_acc[k] += v; tot_acc[k] += v

    if mes_act:
        _sub_mes(ws, mes_act, sub_acc, len(COLS_ID))

    fmt_money(ws, money_idx(len(COLS_ID)))
    set_widths(ws, [10, 18, 35, 18, 35, 30, 26, 18, 10, 16, 9] + [16] * len(COLS_M))


def _sub_mes(ws, anio_mes, acc, n_id=7):
    mes = str(anio_mes)[-2:].zfill(2)
    if "/" in str(anio_mes) and len(str(anio_mes)) == 7:
        etiq = f"{anio_mes} — {MESES.get(mes, mes).upper()}"
    else:
        etiq = MESES.get(mes, mes).upper()
    fila = [f"SUBTOTAL {etiq}"] + [""] * (n_id - 2) + [int(acc["nf"])]
    for _, k in HEADERS_MONTOS:
        fila.append(acc[k])
    data_row(ws, fila, fill=FILL_SUB, bold=True)


# ─── HOJA 2: POR DEDUCIBILIDAD ───────────────────────────────────────────────

def hoja_deducibilidad(ws, df, sub_tipo, fill):
    df = filtrar_cobrado(prep(df))
    m  = get_montos(df)
    for k, v in m.items():
        df[f"__m_{k}"] = v
    df["__est"] = c(df, "ESTADO_DEDUCIBILIDAD").fillna("SIN DATO")

    COLS_ID = ["ESTADO DEDUCIBILIDAD", "FACTURAS"]
    COLS_M  = [h for h, _ in HEADERS_MONTOS]
    ncols   = len(COLS_ID) + len(COLS_M)

    # ── Pre-computar totales ──────────────────────────────────────────────────
    _tot_prev  = {k: float(df[f"__m_{k}"].sum()) if f"__m_{k}" in df.columns else 0.0
                  for k in m}
    _nf_prev   = int(df["MADRE_UUID"].nunique()) if "MADRE_UUID" in df.columns else len(df)
    _fill_prev = FILL_TOTE if sub_tipo == "Emitidos" else FILL_TOTR

    titulo_hoja(ws, f"POR DEDUCIBILIDAD — {sub_tipo.upper()}", fill, ncols)
    subheader_row(ws, "CLASIFICACIÓN", len(COLS_ID), fill)
    header_row(ws, COLS_ID + COLS_M, fill)
    fila_prev = ["▶ TOTAL GENERAL", _nf_prev]
    for _, k in HEADERS_MONTOS:
        fila_prev.append(_tot_prev[k])
    totals_preview_row(ws, fila_prev, _fill_prev, len(COLS_ID))

    ORDEN = ["DEDUCIBLE", "DEDUCCIÓN PERSONAL", "REVISIÓN", "NO DEDUCIBLE", "N/A", "SIN DATO"]
    grp = df.groupby("__est", sort=False)
    tot_acc = {k: 0.0 for k in m}
    tot_nf  = 0

    for estado in ORDEN:
        if estado not in grp.groups:
            continue
        g  = grp.get_group(estado)
        nf = g["MADRE_UUID"].nunique() if "MADRE_UUID" in g.columns else len(g)

        ff = (FILL_DED  if "DEDUCIBLE" in estado and "NO" not in estado else
              FILL_REV  if "REVISIÓN"  in estado or "REVISION" in estado.upper() else
              FILL_NDED if "NO DEDUCIBLE" in estado else None)

        fila = [estado, int(nf)]
        for _, k in HEADERS_MONTOS:
            v = float(g[f"__m_{k}"].sum())
            fila.append(v); tot_acc[k] += v
        data_row(ws, fila, fill=ff)
        tot_nf += nf

    fmt_money(ws, money_idx(len(COLS_ID)))
    set_widths(ws, [28, 9] + [16] * len(COLS_M))


# ─── HOJA 3: EN REVISIÓN / NO DEDUCIBLE ─────────────────────────────────────

def hoja_revision(ws, df, sub_tipo, fill):
    df = filtrar_cobrado(prep(df))
    m  = get_montos(df)
    for k, v in m.items():
        df[f"__m_{k}"] = v

    mask = (c(df, "ESTADO_DEDUCIBILIDAD").astype(str).str.upper()
              .str.contains("REVISI|NO DEDUCIBLE", na=False))
    df_r = df[mask].copy()

    etiq_contra = "RFC CLIENTE" if sub_tipo == "Emitidos" else "RFC PROVEEDOR"
    COLS_ID = ["RFC PROPIO", "NOMBRE PROPIO", etiq_contra, "NOMBRE CONTRAPARTE",
               "UUID FACTURA", "FECHA EMISIÓN", "USO CFDI", "ESTADO", "MOTIVO"]
    COLS_M  = [h for h, _ in HEADERS_MONTOS]
    ncols   = len(COLS_ID) + len(COLS_M)

    # ── Pre-computar totales del subconjunto en revisión ─────────────────────
    _tot_prev  = {k: float(df_r[f"__m_{k}"].sum()) if f"__m_{k}" in df_r.columns else 0.0
                  for k in m}
    _nf_prev   = int(df_r["MADRE_UUID"].nunique()) if "MADRE_UUID" in df_r.columns else len(df_r)
    _fill_prev = FILL_TOTE if sub_tipo == "Emitidos" else FILL_TOTR

    titulo_hoja(ws, f"EN REVISIÓN / NO DEDUCIBLE — {sub_tipo.upper()}", fill, ncols)
    subheader_row(ws, "IDENTIFICACIÓN", len(COLS_ID), fill)
    header_row(ws, COLS_ID + COLS_M, fill)
    fila_prev = ["▶ TOTAL"] + [""] * (len(COLS_ID) - 1)
    for _, k in HEADERS_MONTOS:
        fila_prev.append(_tot_prev[k])
    totals_preview_row(ws, fila_prev, _fill_prev, len(COLS_ID))

    if df_r.empty:
        ws.append(["(Sin facturas en revisión para este período)"])
        set_widths(ws, [18, 35, 18, 35, 36, 16, 10, 22, 60] + [16] * len(COLS_M))
        return

    rfc_p, nom_p = propio(df_r, sub_tipo)
    rfc_c, nom_c = contraparte(df_r, sub_tipo)
    df_r = df_r.copy()
    df_r["__rfc"] = rfc_p.values   # RFC propio (dueño del XML)
    df_r["__nom"] = nom_p.values
    df_r["__rfc_c"] = rfc_c.values # contraparte
    df_r["__nom_c"] = nom_c.values

    sort_by = [x for x in ["__rfc", "MADRE_EMISION"] if x in df_r.columns]
    if sort_by:
        df_r = df_r.sort_values(sort_by)

    tot_acc = {k: 0.0 for k in m}
    alt = False

    for _, row in df_r.iterrows():
        estado = str(row.get("ESTADO_DEDUCIBILIDAD", ""))
        ff = (FILL_NDED if "NO DEDUCIBLE" in estado.upper() else
              FILL_REV  if "REVISI"       in estado.upper() else
              FILL_ALT  if alt else None)
        alt = not alt

        fila = [
            str(row.get("__rfc",   ""))[:20],
            str(row.get("__nom",   ""))[:50],
            str(row.get("__rfc_c", ""))[:20],
            str(row.get("__nom_c", ""))[:50],
            str(row.get("MADRE_UUID", ""))[:36],
            str(row.get("MADRE_EMISION", ""))[:16],
            str(row.get("MADRE_USO_CFDI", "")),
            estado[:25],
            str(row.get("MOTIVO_ESTADO", ""))[:200],
        ]
        for _, k in HEADERS_MONTOS:
            v = float(row.get(f"__m_{k}", 0.0))
            fila.append(v); tot_acc[k] += v
        data_row(ws, fila, fill=ff)

    fmt_money(ws, money_idx(len(COLS_ID)))
    set_widths(ws, [18, 35, 18, 35, 36, 16, 10, 22, 60] + [16] * len(COLS_M))


# ─── HOJA 4: POR RÉGIMEN FISCAL ──────────────────────────────────────────────

def hoja_regimen(ws, df, sub_tipo, fill):
    df = filtrar_cobrado(prep(df))
    m  = get_montos(df)
    for k, v in m.items():
        df[f"__m_{k}"] = v

    col_reg   = ("DESC_REGIMEN_E" if "DESC_REGIMEN_E" in df.columns else
                 "MADRE_REG_E"   if sub_tipo == "Emitidos" else "MADRE_REG_R")
    df["__reg"] = c(df, col_reg).fillna("Sin régimen")

    COLS_ID = ["RÉGIMEN FISCAL", "FACTURAS", "DEDUCIBLES", "EN REVISIÓN", "NO DEDUCIBLES"]
    COLS_M  = [h for h, _ in HEADERS_MONTOS]
    ncols   = len(COLS_ID) + len(COLS_M)

    # ── Pre-computar totales ──────────────────────────────────────────────────
    _tot_prev  = {k: float(df[f"__m_{k}"].sum()) if f"__m_{k}" in df.columns else 0.0
                  for k in m}
    _nf_prev   = int(df["MADRE_UUID"].nunique()) if "MADRE_UUID" in df.columns else len(df)
    est_all    = c(df, "ESTADO_DEDUCIBILIDAD").astype(str).str.upper()
    _ded_prev  = int((est_all.str.contains("DEDUCIBLE") & ~est_all.str.contains("NO")).sum())
    _rev_prev  = int(est_all.str.contains("REVISI").sum())
    _nd_prev   = int(est_all.str.contains("NO DEDUCIBLE").sum())
    _fill_prev = FILL_TOTE if sub_tipo == "Emitidos" else FILL_TOTR

    titulo_hoja(ws, f"POR RÉGIMEN FISCAL — {sub_tipo.upper()}", fill, ncols)
    subheader_row(ws, "IDENTIFICACIÓN", len(COLS_ID), fill)
    header_row(ws, COLS_ID + COLS_M, fill)
    fila_prev = ["▶ TOTAL GENERAL", _nf_prev, _ded_prev, _rev_prev, _nd_prev]
    for _, k in HEADERS_MONTOS:
        fila_prev.append(_tot_prev[k])
    totals_preview_row(ws, fila_prev, _fill_prev, len(COLS_ID))

    tot_acc  = {k: 0.0 for k in m}
    tot_nf = tot_ded = tot_rev = tot_nd = 0
    alt = False

    for reg, g in sorted(df.groupby("__reg", sort=True), key=lambda x: str(x[0])):
        nf  = g["MADRE_UUID"].nunique() if "MADRE_UUID" in g.columns else len(g)
        est = c(g, "ESTADO_DEDUCIBILIDAD").astype(str).str.upper()
        ded = int((est.str.contains("DEDUCIBLE") & ~est.str.contains("NO")).sum())
        rev = int(est.str.contains("REVISI").sum())
        nd  = int(est.str.contains("NO DEDUCIBLE").sum())

        fila = [str(reg), int(nf), ded, rev, nd]
        for _, k in HEADERS_MONTOS:
            v = float(g[f"__m_{k}"].sum())
            fila.append(v); tot_acc[k] += v
        data_row(ws, fila, fill=FILL_ALT if alt else None)
        alt = not alt
        tot_nf += nf; tot_ded += ded; tot_rev += rev; tot_nd += nd

    fmt_money(ws, money_idx(len(COLS_ID)))
    set_widths(ws, [55, 9, 11, 11, 13] + [16] * len(COLS_M))


# ─── HOJA 5: HUÉRFANOS ───────────────────────────────────────────────────────

def hoja_huerfanos(ws, df, sub_tipo, fill):
    """
    Detecta dos tipos de huérfanos:
      A) Facturas REP sin cobro registrado (MONTO_TOTAL_PAGADO = 0 o nulo)
         → Se emitió con REP pero aún no se ha vinculado ningún complemento de pago.
      B) Registros cuyo UUID_MADRE no existe como MADRE_UUID en el mismo dataset
         → Complementos de pago sin factura madre visible en el reporte.
    """
    df = prep(df)
    m  = get_montos(df)
    for k, v in m.items():
        df[f"__m_{k}"] = v

    # ── Detectar método de pago ──────────────────────────────────────────────
    metpago = c(df, "FORMA_PAGO").fillna(c(df, "MADRE_METODO").fillna("")).astype(str).str.upper()
    pue_rep = pd.Series("otro", index=metpago.index)
    pue_rep[metpago.str.contains("PUE", na=False)] = "PUE"
    pue_rep[~metpago.str.contains("PUE", na=False) & metpago.str.contains("REP", na=False)] = "REP"
    pue_rep[pue_rep == "otro"] = metpago[pue_rep == "otro"].str.strip()

    # ── Tipo A: REP sin cobro ────────────────────────────────────────────────
    es_rep      = pue_rep == "REP"
    sin_cobro   = df["__m_cobrado"] == 0.0
    tipo_a_mask = es_rep & sin_cobro

    # ── Tipo B: UUID_MADRE sin factura madre presente ────────────────────────
    uuids_madre = set()
    if "MADRE_UUID" in df.columns:
        uuids_madre = set(df["MADRE_UUID"].dropna().astype(str).str.strip().str.upper())

    tipo_b_mask = pd.Series([False] * len(df), index=df.index)
    for col_ref in ["UUID_MADRE_REF", "UUID_CFDI_RELACIONADO", "UUID_RELACIONADO"]:
        if col_ref in df.columns:
            refs = df[col_ref].astype(str).str.strip().str.upper()
            tipo_b_mask = tipo_b_mask | (refs.str.len() > 10) & (~refs.isin(uuids_madre))
            break

    huerfanos_mask = tipo_a_mask | tipo_b_mask
    df_h = df[huerfanos_mask].copy()

    # ── Columnas de la hoja ──────────────────────────────────────────────────
    etiq_contra = "RFC CLIENTE" if sub_tipo == "Emitidos" else "RFC PROVEEDOR"
    COLS_ID = [
        "TIPO HUÉRFANO", "RFC PROPIO", "NOMBRE PROPIO",
        etiq_contra, "NOMBRE CONTRAPARTE",
        "UUID FACTURA", "FECHA EMISIÓN",
        "MÉTODO DE PAGO", "PUE / REP",
        "ESTADO DEDUCIBILIDAD",
    ]
    COLS_M  = [h for h, _ in HEADERS_MONTOS]
    ncols   = len(COLS_ID) + len(COLS_M)

    FILL_HURF_HDR = PatternFill("solid", start_color="922B21")  # rojo oscuro encabezado

    # ── Pre-computar totales del subconjunto de huérfanos ────────────────────
    _tot_prev  = {k: float(df_h[f"__m_{k}"].sum()) if f"__m_{k}" in df_h.columns else 0.0
                  for k in m}
    _nf_prev   = len(df_h)
    _fill_prev = FILL_TOTE if sub_tipo == "Emitidos" else FILL_TOTR

    titulo_seccion(ws, f"HUÉRFANOS — {sub_tipo.upper()}", FILL_HURF_HDR, ncols)
    subheader_row(ws, "IDENTIFICACIÓN", len(COLS_ID), FILL_HURF_HDR)
    header_row(ws, COLS_ID + COLS_M, FILL_HURF_HDR)
    fila_prev = [f"▶ TOTAL HUÉRFANOS ({_nf_prev:,})"] + [""] * (len(COLS_ID) - 1)
    for _, k in HEADERS_MONTOS:
        fila_prev.append(_tot_prev[k])
    totals_preview_row(ws, fila_prev, _fill_prev, len(COLS_ID))

    if df_h.empty:
        ws.append(["✅ Sin huérfanos detectados para este período."])
        set_widths(ws, [22, 18, 35, 18, 35, 36, 16, 18, 10, 22] + [16] * len(COLS_M))
        return

    rfc_p, nom_p = propio(df_h, sub_tipo)
    rfc_c, nom_c = contraparte(df_h, sub_tipo)
    df_h = df_h.copy()
    df_h["__rfc_p"] = rfc_p.values
    df_h["__nom_p"] = nom_p.values
    df_h["__rfc_c"] = rfc_c.values
    df_h["__nom_c"] = nom_c.values

    metpago_h = c(df_h, "FORMA_PAGO").fillna(c(df_h, "MADRE_METODO").fillna("")).astype(str).str.upper()
    pue_rep_h = pd.Series("otro", index=metpago_h.index)
    pue_rep_h[metpago_h.str.contains("PUE", na=False)] = "PUE"
    pue_rep_h[~metpago_h.str.contains("PUE", na=False) & metpago_h.str.contains("REP", na=False)] = "REP"
    pue_rep_h[pue_rep_h == "otro"] = metpago_h[pue_rep_h == "otro"].str.strip()

    tot_acc = {k: 0.0 for k in m}
    alt = False

    for idx, row in df_h.iterrows():
        es_a = tipo_a_mask.loc[idx] if idx in tipo_a_mask.index else False
        es_b = tipo_b_mask.loc[idx] if idx in tipo_b_mask.index else False
        tipo_label = []
        if es_a:
            tipo_label.append("REP sin complemento")
        if es_b:
            tipo_label.append("Complemento sin madre")
        tipo_txt = " / ".join(tipo_label) if tipo_label else "Huérfano"

        ff = FILL_HURF if alt else PatternFill("solid", start_color="FADBD8")
        alt = not alt

        fila = [
            tipo_txt,
            str(row.get("__rfc_p", ""))[:20],
            str(row.get("__nom_p", ""))[:50],
            str(row.get("__rfc_c", ""))[:20],
            str(row.get("__nom_c", ""))[:50],
            str(row.get("MADRE_UUID", ""))[:36],
            str(row.get("MADRE_EMISION", ""))[:16],
            str(metpago_h.loc[idx]) if idx in metpago_h.index else "",
            str(pue_rep_h.loc[idx]) if idx in pue_rep_h.index else "",
            str(row.get("ESTADO_DEDUCIBILIDAD", "")),
        ]
        for _, k in HEADERS_MONTOS:
            v = float(row.get(f"__m_{k}", 0.0))
            fila.append(v)
            tot_acc[k] += v
        data_row(ws, fila, fill=ff)

    fmt_money(ws, money_idx(len(COLS_ID)))
    set_widths(ws, [22, 18, 35, 18, 35, 36, 16, 18, 10, 22] + [16] * len(COLS_M))


# ─── HOJA RESUMEN FISCAL (NUEVA) ─────────────────────────────────────────────
#
# Una sola hoja con todos los RFC combinados.
# Filas agrupadas por:  RFC | Tipo (Emitidos/Recibidos) | Mes | Deducibilidad
#                       | Régimen | Método pago | Forma pago
# Columnas de importe:  BASE 16% | IVA 16% | BASE 8% | IVA 8% | BASE 0%
#                       | BASE EXENTA | RET.IVA | RET.ISR | COBRADO/PAGADO
# ─────────────────────────────────────────────────────────────────────────────

# ─────────────────────────────────────────────────────────────────────────────
#                       | BASE EXENTA | RET.IVA | RET.ISR | COBRADO/PAGADO
# ─────────────────────────────────────────────────────────────────────────────

# ─── HOJA PIVOT BASE ISR ──────────────────────────────────────────────────────
#
# Tabla pivote: filas = RFC | Nombre | Tipo | Deducibilidad | Régimen |
#                            Método/Forma | Forma Pago | Objeto | No.XMLs
#               columnas = meses ordenados (YYYY/MM)
#               valores  = BASE ISR sumada
# Emitidos y Recibidos juntos en una sola hoja.
# ─────────────────────────────────────────────────────────────────────────────

def hoja_base_isr_pivot(wb, datos, etiq_anio):
    """
    Agrega al workbook una hoja 'BASE ISR por Mes' con tabla pivote.
    Filas: conceptos de identificación (RFC, Nombre, Tipo, Deducibilidad,
           Régimen, Método/Forma, Forma Pago, Objeto Imp, No. XMLs)
    Columnas: meses YYYY/MM ordenados cronológicamente
    Valores: BASE_ISR sumada
    """
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter

    # ── Estilos ───────────────────────────────────────────────────────────────
    FILL_TITULO  = PatternFill("solid", start_color="1A252F")
    FILL_MES_HDR = PatternFill("solid", start_color="1A5276")   # azul — encabezado mes
    FILL_ID_HDR  = PatternFill("solid", start_color="2E4053")   # gris azul — encabezado ID
    FILL_TOTAL_C = PatternFill("solid", start_color="1D6A39")   # verde — columna total
    FILL_TOTAL_F = PatternFill("solid", start_color="AED6F1")   # azul claro — fila total
    FILL_EMIT    = PatternFill("solid", start_color="AED6F1")   # azul medio — Emitidos
    FILL_EMIT_EFE= PatternFill("solid", start_color="F9E79F")   # amarillo — Emitidos efectivo
    FILL_REC     = PatternFill("solid", start_color="A9DFBF")   # verde medio — Recibidos
    FILL_REC_EFE = PatternFill("solid", start_color="FADBD8")   # rosa — Recibidos efectivo
    FILL_ALT     = PatternFill("solid", start_color="F4F6F7")
    FILL_DED     = PatternFill("solid", start_color="D5F5E3")
    FILL_NDED    = PatternFill("solid", start_color="FDEBD0")
    FILL_REV     = PatternFill("solid", start_color="FEF9E7")

    F_HDR  = Font(bold=True, color="FFFFFF", name="Arial", size=9)
    F_CELL = Font(name="Arial", size=9)
    F_BOLD = Font(bold=True, name="Arial", size=9)
    AL_C   = Alignment(horizontal="center", vertical="center", wrap_text=True)
    AL_L   = Alignment(horizontal="left",   vertical="center")
    AL_R   = Alignment(horizontal="right",  vertical="center")
    NUM_FMT = "#,##0.00"

    # ── Columnas de identificación (filas del pivote) ─────────────────────────
    ID_COLS = [
        "RFC",
        "NOMBRE",
        "TIPO",
        "DEDUCIBILIDAD",
        "TIPO — DEDUCIBILIDAD",
        "RÉGIMEN",
        "MÉTODO / FORMA DE PAGO",
        "FORMA DE PAGO",
        "OBJETO IMP",
        "No. XMLs",
    ]
    N_ID = len(ID_COLS)

    # ── Construir DataFrame unificado ─────────────────────────────────────────
    frames = []
    for sub_tipo, df_raw in datos.items():
        if df_raw is None or df_raw.empty:
            continue
        df = filtrar_cobrado(prep(df_raw.copy()))
        m  = get_montos(df)

        # BASE ISR
        df["__base_isr"] = m["base_isr"]

        # No. XMLs por fila (se suma después en el pivot)
        df["__nxmls"] = 1  # placeholder; se deduplica con nunique en MADRE_UUID

        # RFC y Nombre propios
        rfc_p, nom_p = propio(df, sub_tipo)
        df["__rfc"]  = rfc_p.values
        df["__nom"]  = nom_p.values
        df["__tipo"] = sub_tipo

        # Mes de cobro (YYYY/MM)
        # Priorizar AÑO_MES_COBRO (fecha real de cobro/pago).
        if "AÑO_MES_COBRO" in df.columns:
            df["__anio_mes"] = df["AÑO_MES_COBRO"].astype(str).str.strip()
        elif "MADRE_AÑO_MES" in df.columns:
            df["__anio_mes"] = df["MADRE_AÑO_MES"].astype(str).str.strip().str[:7]
        elif "MADRE_EMISION" in df.columns:
            df["__anio_mes"] = df["MADRE_EMISION"].astype(str).str[:7].str.replace("-", "/")
        else:
            df["__anio_mes"] = "Sin fecha"

        # Deducibilidad
        df["__ded"] = c(df, "ESTADO_DEDUCIBILIDAD").fillna("SIN DATO")

        # Régimen
        col_reg = "DESC_REGIMEN_E" if "DESC_REGIMEN_E" in df.columns else (
            "MADRE_REG_E" if sub_tipo == "Emitidos" else "MADRE_REG_R"
        )
        df["__reg"] = c(df, col_reg).fillna("Sin régimen")

        # Método/Forma combinado
        forma_raw  = c(df, "FORMA_PAGO").fillna("").astype(str)
        metodo_raw = c(df, "MADRE_METODO").fillna("").astype(str).str.upper()

        def _comb(met, forma):
            met = str(met).strip().upper()
            forma = str(forma).strip()
            if forma in ("PENDIENTE", "NOTA DE CRÉDITO", "NOTA DE CREDITO", ""):
                return forma if forma else met
            if met and met not in forma.upper():
                return f"{met} — {forma}"
            return forma

        df["__forma"]      = [_comb(me, fo) for me, fo in zip(metodo_raw, forma_raw)]
        df["__forma_pago"] = forma_raw.str.strip()

        # Objeto imp
        df["__objeto"] = c(df, "OBJETO_IMP_MADRE").fillna("Sin dato").astype(str).str.strip()
        df["__objeto"] = df["__objeto"].replace({"": "Sin dato", "nan": "Sin dato", "None": "Sin dato"})

        frames.append(df)

    if not frames:
        return

    df_all = pd.concat(frames, ignore_index=True)

    # ── Agrupar: sumar BASE_ISR y contar UUIDs por clave de fila + mes ────────
    GRP_KEYS = ["__rfc", "__nom", "__tipo", "__ded", "__reg",
                "__forma", "__forma_pago", "__objeto", "__anio_mes"]

    agg_dict = {"__base_isr": "sum"}
    if "MADRE_UUID" in df_all.columns:
        agg_dict["MADRE_UUID"] = "nunique"
    else:
        agg_dict["__nxmls"] = "sum"

    agg = df_all.groupby(GRP_KEYS, sort=True).agg(agg_dict).reset_index()
    nxmls_col = "MADRE_UUID" if "MADRE_UUID" in agg.columns else "__nxmls"

    # ── Lista de meses únicos ordenados ───────────────────────────────────────
    meses = sorted(agg["__anio_mes"].dropna().unique().tolist())

    # ── Pivotear: filas = claves ID, columnas = meses, valores = __base_isr ──
    ID_KEYS = ["__rfc", "__nom", "__tipo", "__ded", "__reg",
               "__forma", "__forma_pago", "__objeto"]

    # Sumar XMLs por fila de ID (sin desagregar por mes)
    nxmls_df = agg.groupby(ID_KEYS, sort=True)[nxmls_col].sum().reset_index()
    nxmls_df = nxmls_df.rename(columns={nxmls_col: "__total_xmls"})

    pivot = agg.pivot_table(
        index=ID_KEYS,
        columns="__anio_mes",
        values="__base_isr",
        aggfunc="sum",
        fill_value=0.0,
    ).reset_index()

    # Asegurar que todos los meses estén presentes como columnas
    for mes in meses:
        if mes not in pivot.columns:
            pivot[mes] = 0.0

    # Reordenar columnas: ID_KEYS + meses ordenados
    pivot = pivot[ID_KEYS + meses]

    # Agregar total de XMLs
    pivot = pivot.merge(nxmls_df, on=ID_KEYS, how="left")

    # Total fila
    pivot["__total_isr"] = pivot[meses].sum(axis=1)

    # ── Crear hoja ────────────────────────────────────────────────────────────
    ws = wb.create_sheet(title="BASE ISR por Mes")
    NCOLS = N_ID + len(meses) + 1  # +1 por columna TOTAL

    # Fila 1: título
    ws.append([f"BASE ISR POR MES — {etiq_anio}"])
    ws.merge_cells(f"A1:{get_column_letter(NCOLS)}1")
    c1 = ws["A1"]
    c1.font = Font(bold=True, size=12, name="Arial", color="FFFFFF")
    c1.fill = FILL_TITULO
    c1.alignment = AL_C
    ws.row_dimensions[1].height = 22

    # Fila 2: sub-encabezados de bloque (ID | meses | TOTAL)
    grp_vals = (["IDENTIFICACIÓN Y CLASIFICACIÓN"] + [""] * (N_ID - 1) +
                ["MESES"] + [""] * (len(meses) - 1) +
                ["TOTAL"])
    ws.append(grp_vals)
    r2 = ws.max_row
    ws.row_dimensions[r2].height = 16

    # Merge ID block
    ws.merge_cells(start_row=r2, start_column=1, end_row=r2, end_column=N_ID)
    ws.cell(row=r2, column=1).font  = F_HDR
    ws.cell(row=r2, column=1).fill  = FILL_ID_HDR
    ws.cell(row=r2, column=1).alignment = AL_C

    # Merge meses block
    if len(meses) > 1:
        ws.merge_cells(start_row=r2, start_column=N_ID + 1,
                       end_row=r2, end_column=N_ID + len(meses))
    ws.cell(row=r2, column=N_ID + 1).font  = F_HDR
    ws.cell(row=r2, column=N_ID + 1).fill  = FILL_MES_HDR
    ws.cell(row=r2, column=N_ID + 1).alignment = AL_C

    # Celda TOTAL
    ct = ws.cell(row=r2, column=NCOLS, value="TOTAL")
    ct.font = F_HDR; ct.fill = FILL_TOTAL_C; ct.alignment = AL_C

    # Fila 3: encabezados de columna
    hdr = ID_COLS + meses + ["TOTAL BASE ISR"]
    ws.append(hdr)
    r3 = ws.max_row
    ws.row_dimensions[r3].height = 30
    for i, _ in enumerate(hdr, 1):
        cell = ws.cell(row=r3, column=i)
        cell.font = F_HDR
        cell.alignment = AL_C
        if i <= N_ID:
            cell.fill = FILL_ID_HDR
        elif i < NCOLS:
            cell.fill = FILL_MES_HDR
        else:
            cell.fill = FILL_TOTAL_C

    ws.freeze_panes = f"A{r3 + 1}"

    # ── Filas de datos ────────────────────────────────────────────────────────
    tot_meses  = {mes: 0.0 for mes in meses}
    gran_total = 0.0
    alt = False

    for _, row in pivot.iterrows():
        rfc    = str(row["__rfc"])
        nom    = str(row["__nom"])
        tipo   = str(row["__tipo"])
        ded    = str(row["__ded"])
        reg    = str(row["__reg"])
        forma  = str(row["__forma"])
        fp     = str(row["__forma_pago"])
        objeto = str(row["__objeto"])
        nxmls  = int(row.get("__total_xmls", 0))
        total  = float(row["__total_isr"])

        fill_fila = (
            FILL_EMIT_EFE if tipo == "Emitidos"  and any(x in fp.upper() for x in ("01-EF", "EFECTIVO")) else
            FILL_REC_EFE  if tipo == "Recibidos" and any(x in fp.upper() for x in ("01-EF", "EFECTIVO")) else
            FILL_EMIT     if tipo == "Emitidos"  else
            FILL_REC      if tipo == "Recibidos" else
            FILL_ALT      if alt else None
        )
        alt = not alt

        fila = [rfc, nom[:50], tipo, ded, f"{tipo} — {ded}", reg[:45],
                forma[:35], fp[:30], objeto[:30], nxmls]
        for mes in meses:
            v = float(row.get(mes, 0.0))
            fila.append(v)
            tot_meses[mes] += v
        fila.append(total)
        gran_total += total

        ws.append(fila)
        r = ws.max_row
        for ci, cell in enumerate(ws[r], 1):
            cell.font = F_CELL
            cell.alignment = AL_L if ci <= N_ID else AL_R
            if fill_fila:
                cell.fill = fill_fila
            if ci > N_ID:
                cell.number_format = NUM_FMT
            # Columna TOTAL en verde
            if ci == NCOLS:
                cell.fill = PatternFill("solid", start_color="D5F5E3")
                cell.font = F_BOLD

    # Fila de totales generales
    ws.append([])
    fila_tot = ["TOTAL GENERAL"] + [""] * (N_ID - 1)
    for mes in meses:
        fila_tot.append(tot_meses[mes])
    fila_tot.append(gran_total)

    ws.append(fila_tot)
    r_tot = ws.max_row
    for ci, cell in enumerate(ws[r_tot], 1):
        cell.font = F_BOLD
        cell.fill = FILL_TOTAL_F
        cell.alignment = AL_R if ci > N_ID else AL_L
        if ci > N_ID:
            cell.number_format = NUM_FMT
        if ci == NCOLS:
            cell.fill = FILL_TOTAL_C
            cell.font = Font(bold=True, color="FFFFFF", name="Arial", size=9)

    # ── Anchos de columna ─────────────────────────────────────────────────────
    anchos_id = [18, 40, 12, 22, 38, 28, 22, 20, 9]
    for i, w in enumerate(anchos_id, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    for i in range(N_ID + 1, NCOLS + 1):
        ws.column_dimensions[get_column_letter(i)].width = 14




# ─── HOJA PIVOT IVA / BASES / RETENCIONES ────────────────────────────────────
#
# Tabla pivote: filas = mismas claves ID que BASE ISR por Mes
#               columnas = concepto monetario × mes  (multi-nivel)
#               Conceptos: BASE16 | IVA16 | BASE8 | IVA8 | BASE0 |
#                          NO OBJETO | EXENTA | RET.IVA | RET.ISR | COBRADO
# ─────────────────────────────────────────────────────────────────────────────

def hoja_iva_pivot(wb, datos, etiq_anio):
    """
    Agrega al workbook una hoja 'IVA por Mes' con tabla pivote multi-columna.
    Por cada mes hay un bloque de columnas monetarias:
      BASE 16% | IVA 16% | BASE 8% | IVA 8% | BASE 0% | NO OBJETO |
      BASE EXENTA | RET. IVA | RET. ISR | COBRADO/PAGADO
    Filas: mismas claves de identificación que BASE ISR por Mes.
    """
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter

    # ── Estilos ───────────────────────────────────────────────────────────────
    FILL_TITULO   = PatternFill("solid", start_color="1A252F")
    FILL_ID_HDR   = PatternFill("solid", start_color="2E4053")
    FILL_MES_HDRS = [
        PatternFill("solid", start_color="1A5276"),  # azul
        PatternFill("solid", start_color="145A32"),  # verde
        PatternFill("solid", start_color="4A235A"),  # morado
        PatternFill("solid", start_color="6E2F0A"),  # café
        PatternFill("solid", start_color="1D5A6A"),  # teal
        PatternFill("solid", start_color="4D4D00"),  # olivo
        PatternFill("solid", start_color="5B2333"),  # vino
        PatternFill("solid", start_color="1A3A5C"),  # azul marino
        PatternFill("solid", start_color="2C5F2E"),  # verde oscuro
        PatternFill("solid", start_color="6B3A2A"),  # terracota
        PatternFill("solid", start_color="2A4858"),  # gris azulado
        PatternFill("solid", start_color="3D2B1F"),  # café oscuro
    ]
    FILL_TOTAL_C  = PatternFill("solid", start_color="1D6A39")
    FILL_TOTAL_F  = PatternFill("solid", start_color="AED6F1")
    FILL_EMIT     = PatternFill("solid", start_color="AED6F1")   # azul medio — Emitidos
    FILL_EMIT_EFE = PatternFill("solid", start_color="F9E79F")   # amarillo — Emitidos efectivo
    FILL_REC      = PatternFill("solid", start_color="A9DFBF")   # verde medio — Recibidos
    FILL_REC_EFE  = PatternFill("solid", start_color="FADBD8")   # rosa — Recibidos efectivo
    FILL_ALT      = PatternFill("solid", start_color="F4F6F7")

    F_HDR  = Font(bold=True, color="FFFFFF", name="Arial", size=9)
    F_CELL = Font(name="Arial", size=9)
    F_BOLD = Font(bold=True, name="Arial", size=9)
    AL_C   = Alignment(horizontal="center", vertical="center", wrap_text=True)
    AL_L   = Alignment(horizontal="left",   vertical="center")
    AL_R   = Alignment(horizontal="right",  vertical="center")
    NUM_FMT = "#,##0.00"

    # ── Columnas de identificación ────────────────────────────────────────────
    ID_COLS = [
        "RFC", "NOMBRE", "TIPO", "DEDUCIBILIDAD", "TIPO — DEDUCIBILIDAD",
        "RÉGIMEN", "MÉTODO / FORMA DE PAGO", "FORMA DE PAGO", "OBJETO IMP", "No. XMLs",
    ]
    N_ID = len(ID_COLS)

    # ── Conceptos monetarios por mes ──────────────────────────────────────────
    CONCEPTOS = [
        ("BASE 16%",  "base16"),
        ("IVA 16%",   "iva16"),
        ("BASE 8%",   "base08"),
        ("IVA 8%",    "iva08"),
        ("BASE 0%",   "base00"),
        ("NO OBJETO", "no_obj"),
        ("EXENTA",    "base_ex"),
        ("RET. IVA",  "ret_iva"),
        ("RET. ISR",  "ret_isr"),
        ("COBRADO",   "cobrado"),
    ]
    N_CONC = len(CONCEPTOS)
    CLAVES_C = [k for _, k in CONCEPTOS]

    # ── Construir DataFrame unificado ─────────────────────────────────────────
    frames = []
    for sub_tipo, df_raw in datos.items():
        if df_raw is None or df_raw.empty:
            continue
        df = filtrar_cobrado(prep(df_raw.copy()))
        m  = get_montos(df)
        for k, v in m.items():
            df[f"__m_{k}"] = v

        rfc_p, nom_p = propio(df, sub_tipo)
        df["__rfc"]  = rfc_p.values
        df["__nom"]  = nom_p.values
        df["__tipo"] = sub_tipo

        # Mes de cobro (YYYY/MM)
        # Priorizar AÑO_MES_COBRO (fecha real de cobro/pago).
        if "AÑO_MES_COBRO" in df.columns:
            df["__anio_mes"] = df["AÑO_MES_COBRO"].astype(str).str.strip()
        elif "MADRE_AÑO_MES" in df.columns:
            df["__anio_mes"] = df["MADRE_AÑO_MES"].astype(str).str.strip().str[:7]
        elif "MADRE_EMISION" in df.columns:
            df["__anio_mes"] = df["MADRE_EMISION"].astype(str).str[:7].str.replace("-", "/")
        else:
            df["__anio_mes"] = "Sin fecha"

        df["__ded"] = c(df, "ESTADO_DEDUCIBILIDAD").fillna("SIN DATO")

        col_reg = "DESC_REGIMEN_E" if "DESC_REGIMEN_E" in df.columns else (
            "MADRE_REG_E" if sub_tipo == "Emitidos" else "MADRE_REG_R"
        )
        df["__reg"] = c(df, col_reg).fillna("Sin régimen")

        forma_raw  = c(df, "FORMA_PAGO").fillna("").astype(str)
        metodo_raw = c(df, "MADRE_METODO").fillna("").astype(str).str.upper()

        def _comb(met, forma):
            met = str(met).strip().upper()
            forma = str(forma).strip()
            if forma in ("PENDIENTE", "NOTA DE CRÉDITO", "NOTA DE CREDITO", ""):
                return forma if forma else met
            if met and met not in forma.upper():
                return f"{met} — {forma}"
            return forma

        df["__forma"]      = [_comb(me, fo) for me, fo in zip(metodo_raw, forma_raw)]
        df["__forma_pago"] = forma_raw.str.strip()

        df["__objeto"] = c(df, "OBJETO_IMP_MADRE").fillna("Sin dato").astype(str).str.strip()
        df["__objeto"] = df["__objeto"].replace({"": "Sin dato", "nan": "Sin dato", "None": "Sin dato"})

        df["__nxmls"] = 1
        frames.append(df)

    if not frames:
        return

    df_all = pd.concat(frames, ignore_index=True)

    ID_KEYS = ["__rfc", "__nom", "__tipo", "__ded", "__reg",
               "__forma", "__forma_pago", "__objeto"]

    GRP_KEYS = ID_KEYS + ["__anio_mes"]
    agg_dict = {f"__m_{k}": "sum" for k in CLAVES_C}
    if "MADRE_UUID" in df_all.columns:
        agg_dict["MADRE_UUID"] = "nunique"
    else:
        agg_dict["__nxmls"] = "sum"
    nxmls_col = "MADRE_UUID" if "MADRE_UUID" in df_all.columns else "__nxmls"

    agg = df_all.groupby(GRP_KEYS, sort=True).agg(agg_dict).reset_index()

    meses = sorted(agg["__anio_mes"].dropna().unique().tolist())
    N_MES = len(meses)

    # XMLs por fila ID (sin mes)
    nxmls_df = agg.groupby(ID_KEYS, sort=True)[nxmls_col].sum().reset_index()
    nxmls_df = nxmls_df.rename(columns={nxmls_col: "__total_xmls"})

    # ── Crear hoja ────────────────────────────────────────────────────────────
    ws = wb.create_sheet(title="IVA por Mes")

    # Columnas totales: N_ID + (N_CONC * N_MES) + N_CONC (totales por concepto)
    NCOLS = N_ID + (N_CONC * N_MES) + N_CONC

    # Fila 1: título
    ws.append([f"BASES / IVA / RETENCIONES POR MES — {etiq_anio}"])
    ws.merge_cells(f"A1:{get_column_letter(NCOLS)}1")
    c1 = ws["A1"]
    c1.font = Font(bold=True, size=12, name="Arial", color="FFFFFF")
    c1.fill = FILL_TITULO
    c1.alignment = AL_C
    ws.row_dimensions[1].height = 22

    # Fila 2: bloques — ID | MES1 | MES2 | ... | TOTAL
    grp_vals = ["IDENTIFICACIÓN Y CLASIFICACIÓN"] + [""] * (N_ID - 1)
    for i, mes in enumerate(meses):
        grp_vals += [mes] + [""] * (N_CONC - 1)
    grp_vals += ["TOTAL"] + [""] * (N_CONC - 1)
    ws.append(grp_vals)
    r2 = ws.max_row
    ws.row_dimensions[r2].height = 18

    # Merge ID
    ws.merge_cells(start_row=r2, start_column=1, end_row=r2, end_column=N_ID)
    ws.cell(row=r2, column=1).font = F_HDR
    ws.cell(row=r2, column=1).fill = FILL_ID_HDR
    ws.cell(row=r2, column=1).alignment = AL_C

    # Merge por mes
    for i, mes in enumerate(meses):
        col_ini = N_ID + 1 + i * N_CONC
        col_fin = col_ini + N_CONC - 1
        if N_CONC > 1:
            ws.merge_cells(start_row=r2, start_column=col_ini, end_row=r2, end_column=col_fin)
        fill_mes = FILL_MES_HDRS[i % len(FILL_MES_HDRS)]
        cell = ws.cell(row=r2, column=col_ini, value=mes)
        cell.font = F_HDR; cell.fill = fill_mes; cell.alignment = AL_C

    # Merge total
    col_tot_ini = N_ID + N_CONC * N_MES + 1
    if N_CONC > 1:
        ws.merge_cells(start_row=r2, start_column=col_tot_ini,
                       end_row=r2, end_column=col_tot_ini + N_CONC - 1)
    ws.cell(row=r2, column=col_tot_ini, value="TOTAL").font = F_HDR
    ws.cell(row=r2, column=col_tot_ini).fill = FILL_TOTAL_C
    ws.cell(row=r2, column=col_tot_ini).alignment = AL_C

    # Fila 3: encabezados de columna — ID + (concepto × mes) + (concepto total)
    hdr = ID_COLS[:]
    for mes in meses:
        for etiq, _ in CONCEPTOS:
            hdr.append(etiq)
    for etiq, _ in CONCEPTOS:
        hdr.append(f"TOTAL {etiq}")
    ws.append(hdr)
    r3 = ws.max_row
    ws.row_dimensions[r3].height = 30
    for ci in range(1, NCOLS + 1):
        cell = ws.cell(row=r3, column=ci)
        cell.font = F_HDR
        cell.alignment = AL_C
        if ci <= N_ID:
            cell.fill = FILL_ID_HDR
        elif ci >= col_tot_ini:
            cell.fill = FILL_TOTAL_C
        else:
            idx_mes = (ci - N_ID - 1) // N_CONC
            cell.fill = FILL_MES_HDRS[idx_mes % len(FILL_MES_HDRS)]

    ws.freeze_panes = f"A{r3 + 1}"

    # ── Totales acumuladores ──────────────────────────────────────────────────
    # tot_mes[mes][clave] y tot_global[clave]
    tot_mes    = {mes: {k: 0.0 for k in CLAVES_C} for mes in meses}
    tot_global = {k: 0.0 for k in CLAVES_C}
    alt = False

    # ── Iterar por fila ID ────────────────────────────────────────────────────
    id_groups = agg.groupby(ID_KEYS, sort=True)

    for id_key, grp in id_groups:
        # Extraer valores de identificación
        row0       = grp.iloc[0]
        rfc        = str(row0["__rfc"])
        nom        = str(row0["__nom"])
        tipo       = str(row0["__tipo"])
        ded        = str(row0["__ded"])
        reg        = str(row0["__reg"])
        forma      = str(row0["__forma"])
        forma_pago = str(row0["__forma_pago"])
        objeto     = str(row0["__objeto"])

        # No. XMLs total para esta fila
        nxmls_row = nxmls_df[
            (nxmls_df["__rfc"] == row0["__rfc"]) &
            (nxmls_df["__nom"] == row0["__nom"]) &
            (nxmls_df["__tipo"] == row0["__tipo"]) &
            (nxmls_df["__ded"] == row0["__ded"]) &
            (nxmls_df["__reg"] == row0["__reg"]) &
            (nxmls_df["__forma"] == row0["__forma"]) &
            (nxmls_df["__forma_pago"] == row0["__forma_pago"]) &
            (nxmls_df["__objeto"] == row0["__objeto"])
        ]
        nxmls = int(nxmls_row["__total_xmls"].iloc[0]) if not nxmls_row.empty else 0

        # Diccionario mes → {clave: valor}
        mes_vals = {mes: {k: 0.0 for k in CLAVES_C} for mes in meses}
        for _, mrow in grp.iterrows():
            mes = str(mrow["__anio_mes"])
            if mes in mes_vals:
                for k in CLAVES_C:
                    mes_vals[mes][k] += float(mrow.get(f"__m_{k}", 0.0))

        # Totales por concepto para esta fila
        fila_tot = {k: sum(mes_vals[mes][k] for mes in meses) for k in CLAVES_C}

        # Color
        es_efectivo = any(x in forma_pago.upper() for x in ("01-EF", "EFECTIVO"))
        fill_fila = (
            FILL_EMIT_EFE if tipo == "Emitidos"  and es_efectivo else
            FILL_REC_EFE  if tipo == "Recibidos" and es_efectivo else
            FILL_EMIT     if tipo == "Emitidos"  else
            FILL_REC      if tipo == "Recibidos" else
            FILL_ALT      if alt else None
        )
        alt = not alt

        # Construir fila
        fila = [rfc, nom[:50], tipo, ded, f"{tipo} — {ded}", reg[:45],
                forma[:35], forma_pago[:30], objeto[:30], nxmls]
        for mes in meses:
            for k in CLAVES_C:
                v = mes_vals[mes][k]
                fila.append(v)
                tot_mes[mes][k] += v
        for k in CLAVES_C:
            fila.append(fila_tot[k])
            tot_global[k] += fila_tot[k]

        ws.append(fila)
        r = ws.max_row
        for ci, cell in enumerate(ws[r], 1):
            cell.font = F_CELL
            cell.alignment = AL_L if ci <= N_ID else AL_R
            if fill_fila:
                cell.fill = fill_fila
            if ci > N_ID:
                cell.number_format = NUM_FMT
            if ci >= col_tot_ini:
                cell.fill = FILL_TOTAL_C if fill_fila is None else PatternFill(
                    "solid", start_color="D5F5E3")
                cell.font = F_BOLD

    # ── Fila de totales generales ─────────────────────────────────────────────
    ws.append([])
    fila_tot_g = ["TOTAL GENERAL"] + [""] * (N_ID - 1)
    for mes in meses:
        for k in CLAVES_C:
            fila_tot_g.append(tot_mes[mes][k])
    for k in CLAVES_C:
        fila_tot_g.append(tot_global[k])

    ws.append(fila_tot_g)
    r_tot = ws.max_row
    for ci, cell in enumerate(ws[r_tot], 1):
        cell.font = F_BOLD
        cell.fill = FILL_TOTAL_F
        cell.alignment = AL_R if ci > N_ID else AL_L
        if ci > N_ID:
            cell.number_format = NUM_FMT
        if ci >= col_tot_ini:
            cell.fill = FILL_TOTAL_C
            cell.font = Font(bold=True, color="FFFFFF", name="Arial", size=9)

    # ── Anchos de columna ─────────────────────────────────────────────────────
    anchos_id = [18, 40, 12, 22, 38, 28, 22, 20, 9]
    for i, w in enumerate(anchos_id, 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    for i in range(N_ID + 1, NCOLS + 1):
        ws.column_dimensions[get_column_letter(i)].width = 13


# ─── HOJA VISOR SAT ──────────────────────────────────────────────────────────
#
# Resumen por período (mes de emisión) estilo visor SAT:
#   Filas   = mes  (una por cada mes presente en los datos)
#   Columnas = Canceladas | Vigentes | Subtotal | Descuento | Subtotal-Descuento
#              RET.ISR | RET.IVA | RET.IEPS
#              BASE 0% | BASE 8% | IVA 8% | BASE 16% | IVA 16%
#              BASE No Objeto | BASE Exenta | BASE IEPS | IEPS
#              BASE ISR
#
# Diferencias con otras hojas:
#   - NO aplica filtrar_cobrado: usa TODAS las facturas (vigentes + canceladas)
#   - Deduplica por MADRE_UUID para que cada factura cuente una sola vez
#   - Usa columnas MADRE (importe de la factura, sin ajuste de cobro parcial)
#   - Período = mes de emisión (MADRE_EMISION), igual que el SAT
#   - Una sección por RFC propio + una sección global
# ─────────────────────────────────────────────────────────────────────────────

def hoja_visor_sat(wb, datos, etiq_anio):
    """
    Agrega hoja 'Visor por Período' al workbook.
    Muestra por cada RFC y mes: conteo de facturas, subtotal, retenciones,
    bases de IVA por tasa, base ISR — estilo portal SAT.
    """
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter

    # ── Estilos ───────────────────────────────────────────────────────────────
    FILL_TITULO = PatternFill("solid", start_color="6E1423")   # vino — diferencia visual
    FILL_EMIT   = PatternFill("solid", start_color="1F4E79")   # azul oscuro — Emitidos
    FILL_REC    = PatternFill("solid", start_color="145A32")   # verde oscuro — Recibidos
    FILL_GLOBAL = PatternFill("solid", start_color="1A252F")   # negro — total global
    FILL_RFC    = PatternFill("solid", start_color="2E4053")   # gris — subtítulo RFC
    FILL_GRP_CNT= PatternFill("solid", start_color="4A235A")   # morado — grupo conteo
    FILL_GRP_IMP= PatternFill("solid", start_color="1A5276")   # azul — grupo importe
    FILL_GRP_RET= PatternFill("solid", start_color="6E2F0A")   # café — grupo retenciones
    FILL_GRP_IVA= PatternFill("solid", start_color="117A65")   # verde — grupo IVA bases
    FILL_GRP_ISR= PatternFill("solid", start_color="1D6A39")   # verde oscuro — BASE ISR
    FILL_SUB    = PatternFill("solid", start_color="D6E4F0")   # azul muy claro — subtotal mes
    FILL_TOT_E  = PatternFill("solid", start_color="AED6F1")   # azul claro — total emitidos
    FILL_TOT_R  = PatternFill("solid", start_color="A9DFBF")   # verde claro — total recibidos
    FILL_ALT    = PatternFill("solid", start_color="F4F6F7")   # gris muy claro

    F_HDR  = Font(bold=True, color="FFFFFF", name="Arial", size=9)
    F_CELL = Font(name="Arial", size=9)
    F_BOLD = Font(bold=True, name="Arial", size=9)
    AL_C   = Alignment(horizontal="center", vertical="center", wrap_text=True)
    AL_L   = Alignment(horizontal="left",   vertical="center")
    AL_R   = Alignment(horizontal="right",  vertical="center")
    NUM_FMT = "#,##0.00"
    INT_FMT = "#,##0"

    # ── Definición de columnas ────────────────────────────────────────────────
    # (etiqueta_encabezado, clave_interna, grupo, es_entero)
    COLS_DEF = [
        # Tipo
        ("TIPO",              "tipo",         "tipo", False),
        # Conteo
        ("CANCELADAS",        "canceladas",   "cnt",  True),
        ("VIGENTES",          "vigentes",     "cnt",  True),
        # Importe factura
        ("SUBTOTAL",          "subtotal",     "imp",  False),
        ("DESCUENTO",         "descuento",    "imp",  False),
        ("SUBTOTAL-DESC.",    "subtot_desc",  "imp",  False),
        # Retenciones
        ("RET. ISR",          "ret_isr",      "ret",  False),
        ("RET. IVA",          "ret_iva",      "ret",  False),
        ("RET. IEPS",         "ret_ieps",     "ret",  False),
        # Bases IVA
        ("BASE 0%",           "base00",       "iva",  False),
        ("BASE 8%",           "base08",       "iva",  False),
        ("IVA 8%",            "iva08",        "iva",  False),
        ("BASE 16%",          "base16",       "iva",  False),
        ("IVA 16%",           "iva16",        "iva",  False),
        ("BASE NO OBJETO",    "no_obj",       "iva",  False),
        ("BASE EXENTA",       "base_ex",      "iva",  False),
        # IEPS
        ("BASE IEPS",         "ieps_base",    "iva",  False),
        ("IEPS",              "ieps_imp",     "iva",  False),
        # ISR
        ("BASE ISR",          "base_isr",     "isr",  False),
    ]

    GRUPOS = {
        "tipo": ("TIPO",                      FILL_GRP_CNT),
        "cnt": ("NÚMERO DE FACTURAS",         FILL_GRP_CNT),
        "imp": ("IMPORTE FACTURA",           FILL_GRP_IMP),
        "ret": ("IMPUESTOS RETENIDOS",       FILL_GRP_RET),
        "iva": ("IMPUESTOS TRASLADADOS / BASES", FILL_GRP_IVA),
        "isr": ("BASE ISR",                  FILL_GRP_ISR),
    }

    ETIQ  = [lbl  for lbl, _, _, _ in COLS_DEF]
    CLAVES= [k    for _, k,  _, _ in COLS_DEF]
    GRPS  = [g    for _, _,  g, _ in COLS_DEF]
    IS_INT= [ei   for _, _,  _, ei in COLS_DEF]
    NCOLS = 1 + len(COLS_DEF)  # "PERÍODO" + columnas de datos

    # ── Helpers internos ──────────────────────────────────────────────────────
    def _zero_acc(tipo=""):
        acc = {k: 0.0 for k in CLAVES}
        acc["tipo"] = tipo
        return acc

    def _escribir_encabezado_grupo(ws, fill_titulo):
        """Fila de grupos: PERÍODO | grupo1 (n cols) | grupo2 … """
        orden_grupos = list(dict.fromkeys(GRPS))  # orden de aparición, sin duplicados
        fila = ["PERÍODO"]
        for gk in orden_grupos:
            n = GRPS.count(gk)
            fila += [GRUPOS[gk][0]] + [""] * (n - 1)
        ws.append(fila)
        r = ws.max_row
        ws.row_dimensions[r].height = 18
        # PERÍODO
        cell = ws.cell(row=r, column=1)
        cell.font = F_HDR; cell.fill = fill_titulo; cell.alignment = AL_C
        # Grupos
        col = 2
        for gk in orden_grupos:
            n = GRPS.count(gk)
            fill_g = GRUPOS[gk][1]
            if n > 1:
                ws.merge_cells(start_row=r, start_column=col,
                               end_row=r,   end_column=col + n - 1)
            cell = ws.cell(row=r, column=col)
            cell.value = GRUPOS[gk][0]; cell.font = F_HDR
            cell.fill = fill_g; cell.alignment = AL_C
            col += n

    def _escribir_encabezado_cols(ws, fill_titulo):
        """Fila de etiquetas de cada columna."""
        ws.append(["PERÍODO"] + ETIQ)
        r = ws.max_row
        ws.row_dimensions[r].height = 30
        col_grp_fill = {}
        orden_grupos = list(dict.fromkeys(GRPS))
        col = 2
        for gk in orden_grupos:
            n = GRPS.count(gk)
            for _ in range(n):
                col_grp_fill[col] = GRUPOS[gk][1]
                col += 1
        for ci, cell in enumerate(ws[r], 1):
            cell.font = F_HDR; cell.alignment = AL_C
            if ci == 1:
                cell.fill = fill_titulo
            else:
                cell.fill = col_grp_fill.get(ci, fill_titulo)
        return r

    def _escribir_fila(ws, periodo, acc, fill, bold=False, fmt_col1=None):
        fila = [periodo]
        for k, es_int in zip(CLAVES, IS_INT):
            fila.append(int(round(acc[k])) if es_int else acc[k])
        ws.append(fila)
        r = ws.max_row
        # Determinar fill de columna por grupo
        col_grp_fill = {}
        orden_grupos = list(dict.fromkeys(GRPS))
        col = 2
        for gk in orden_grupos:
            n = GRPS.count(gk)
            for _ in range(n):
                col_grp_fill[col] = GRUPOS[gk][1]
                col += 1

        for ci, cell in enumerate(ws[r], 1):
            cell.font = F_BOLD if bold else F_CELL
            cell.alignment = AL_L if ci == 1 else AL_R
            if fill:
                cell.fill = fill
            if ci > 1:
                idx = ci - 2
                if idx < len(IS_INT) and IS_INT[idx]:
                    cell.number_format = INT_FMT
                elif idx < len(CLAVES) and CLAVES[idx] not in ("tipo",):
                    cell.number_format = NUM_FMT

    # ── Extraer y preparar datos por sub_tipo ─────────────────────────────────
    def _construir_df_visor(df_raw, sub_tipo):
        """
        Retorna DataFrame con una fila por MADRE_UUID (deduplicado),
        columna __mes_emision (YYYY/MM) y todas las columnas MADRE.
        Las filas duplicadas por REP (un UUID con varias filas) se colapsan
        tomando la primera ocurrencia para los montos (ya son de la madre).
        """
        df = prep(df_raw.copy())

        # ── Filtrar solo facturas cobradas/pagadas en el ejercicio ──────────
        # Igual que el resto de hojas: usa AÑO_MES_COBRO (fecha real de cobro).
        # Esto hace que el visor muestre lo efectivamente pagado en el período,
        # no lo emitido (que podría corresponder a otro ejercicio).
        df = filtrar_cobrado(df)

        # ── Mes de cobro ──────────────────────────────────────────────────
        if "AÑO_MES_COBRO" in df.columns:
            df["__mes"] = df["AÑO_MES_COBRO"].astype(str).str.strip().str[:7]
        elif "MADRE_AÑO_MES" in df.columns:
            df["__mes"] = df["MADRE_AÑO_MES"].astype(str).str.strip().str[:7]
        elif "MADRE_EMISION" in df.columns:
            df["__mes"] = df["MADRE_EMISION"].astype(str).str[:7].str.replace("-", "/")
        else:
            df["__mes"] = "Sin fecha"
        # Limpiar NaN / "nan" que rompen el sorted() posterior
        df["__mes"] = df["__mes"].fillna("Sin fecha").astype(str)
        df["__mes"] = df["__mes"].replace({"nan": "Sin fecha", "NaT": "Sin fecha", "": "Sin fecha"})

        # ── Detectar canceladas ────────────────────────────────────────────
        # La auditoria puede incluir columnas ESTADO_SAT o similar
        col_cancel = None
        for cn in ["ESTADO_SAT", "ESTADO_CFDI", "CANCELADO", "ESTADO"]:
            if cn in df.columns:
                col_cancel = cn
                break
        if col_cancel:
            es_cancelada = df[col_cancel].astype(str).str.upper().str.contains(
                "CANCEL", na=False)
        else:
            es_cancelada = pd.Series([False] * len(df), index=df.index)
        df["__cancelada"] = es_cancelada

        # ── RFC propio ────────────────────────────────────────────────────
        rfc_p, nom_p = propio(df, sub_tipo)
        df["__rfc_p"] = rfc_p.values
        df["__nom_p"] = nom_p.values

        # ── Marcar grupo de deducibilidad ─────────────────────────────────
        # NO se eliminan: se separan en dos grupos que se muestran en bloques
        # distintos dentro de la hoja (Deducibles | No Deducibles/Ded.Personal).
        # El filtro opera ANTES de deduplicar para manejar correctamente RFCs
        # con varios regímenes: si el mismo UUID tiene una fila DEDUCIBLE y
        # otra NO DEDUCIBLE, cada una irá a su bloque correspondiente.
        if "ESTADO_DEDUCIBILIDAD" in df.columns:
            est = df["ESTADO_DEDUCIBILIDAD"].astype(str).str.upper().str.strip()
            df["__no_ded"] = (
                est.str.contains("NO DEDUCIBLE", na=False) |
                est.str.contains("DEDUCCI.*PERSONAL", na=False, regex=True)
            )
        else:
            df["__no_ded"] = False

        # ── Tipo (Emitidos / Recibidos) ──────────────────────────────────
        df["__tipo"] = sub_tipo

        # ── Columnas MADRE para montos (ANTES de deduplicar y separar) ─────
        def _m(col):
            return pd.to_numeric(df.get(col, pd.Series([0.0]*len(df))),
                                 errors="coerce").fillna(0.0)

        df["__subtotal"]   = _m("TOTAL_FACTURA_MADRE")
        df["__descuento"]  = _m("DESCUENTO_M") if "DESCUENTO_M" in df.columns else pd.Series([0.0]*len(df))
        df["__ret_isr"]    = _m("ISR_RET_MADRE")
        df["__ret_iva"]    = _m("IVA_RET_MADRE")
        df["__ret_ieps"]   = _m("IEPS_RET_MADRE") if "IEPS_RET_MADRE" in df.columns else pd.Series([0.0]*len(df))
        df["__base16"]     = _m("BASE_16_M")
        df["__iva16"]      = _m("IVA_16_M")
        df["__base08"]     = _m("BASE_08_M")
        df["__iva08"]      = _m("IVA_08_M")
        df["__base00"]     = _m("BASE_00_M")
        df["__no_obj"]     = _m("BASE_NO_OBJETO_M")
        df["__base_ex"]    = _m("BASE_EXENTA_M")
        df["__ieps_base"]  = _m("BASE_IEPS_M")
        df["__ieps_imp"]   = _m("IEPS_PRODUCTO_M")
        df["__base_isr"]   = _m("BASE_ISR_M") if "BASE_ISR_M" in df.columns else _m("BASE_ISR")

        # ── Deduplicar por UUID dentro de cada grupo ──────────────────────
        # Se deduplica POR SEPARADO en cada grupo para evitar que un UUID
        # con múltiples regímenes cuente doble entre bloques.
        if "MADRE_UUID" in df.columns:
            df_ded  = df[~df["__no_ded"]].drop_duplicates(subset=["MADRE_UUID"], keep="first")
            df_nded = df[ df["__no_ded"]].drop_duplicates(subset=["MADRE_UUID"], keep="first")
        else:
            df_ded  = df[~df["__no_ded"]].copy()
            df_nded = df[ df["__no_ded"]].copy()

        return df_ded, df_nded

    def _agrupar_por_mes(df):
        """Agrupa por RFC y mes de emisión. Retorna dict mes→acc y total_acc."""
        grp_cols = ["__rfc_p", "__nom_p", "__mes", "__cancelada"]
        # Sumar montos por RFC + mes + (cancelada o no)
        sumas = df.groupby(["__rfc_p", "__nom_p", "__tipo", "__mes", "__cancelada"]).agg(
            cnt=("__subtotal", "count"),
            subtotal=("__subtotal",  "sum"),
            descuento=("__descuento","sum"),
            ret_isr=("__ret_isr",    "sum"),
            ret_iva=("__ret_iva",    "sum"),
            ret_ieps=("__ret_ieps",  "sum"),
            base16=("__base16",      "sum"),
            iva16=("__iva16",        "sum"),
            base08=("__base08",      "sum"),
            iva08=("__iva08",        "sum"),
            base00=("__base00",      "sum"),
            no_obj=("__no_obj",      "sum"),
            base_ex=("__base_ex",    "sum"),
            ieps_base=("__ieps_base","sum"),
            ieps_imp=("__ieps_imp",  "sum"),
            base_isr=("__base_isr",  "sum"),
        ).reset_index()
        return sumas

    # ── Crear hoja ────────────────────────────────────────────────────────────
    ws = wb.create_sheet(title="Visor por Período")

    # Título global
    ws.append([f"VISOR DE FACTURAS POR PERÍODO — {etiq_anio}"])
    r1 = ws.max_row
    ws.merge_cells(f"A{r1}:{get_column_letter(NCOLS)}{r1}")
    c1 = ws.cell(row=r1, column=1)
    c1.value = f"VISOR DE FACTURAS POR PERÍODO — {etiq_anio}"
    c1.font = Font(bold=True, size=12, name="Arial", color="FFFFFF")
    c1.fill = FILL_TITULO; c1.alignment = AL_C
    ws.row_dimensions[r1].height = 24
    ws.freeze_panes = "A2"   # fija solo el título global; el resto es scrolleable

    # ── Helper: renderizar un bloque completo (título + encabezados + datos) ──
    def _render_bloque(ws, df, sub_tipo, titulo, fill_hdr, fill_tot,
                       meses_ref=None):
        """
        Una mini-tabla por RFC: encabezado RFC, una fila por mes, total RFC.
        Al final del bloque: gran total de todos los RFCs.
        """
        if df.empty:
            return

        sumas = _agrupar_por_mes(df)
        rfcs = sorted(sumas["__rfc_p"].unique().tolist())
        meses_todos = meses_ref if meses_ref else sorted(sumas["__mes"].unique().tolist())

        # ── Título del bloque (sección principal) ────────────────────────
        ws.append([])
        ws.append([titulo])
        r_sec = ws.max_row
        ws.merge_cells(f"A{r_sec}:{get_column_letter(NCOLS)}{r_sec}")
        csec = ws.cell(row=r_sec, column=1)
        csec.font = Font(bold=True, size=11, name="Arial", color="FFFFFF")
        csec.fill = fill_hdr; csec.alignment = AL_L
        ws.row_dimensions[r_sec].height = 20

        gran_acc = _zero_acc(sub_tipo)

        for rfc in rfcs:
            sub_rfc = sumas[sumas["__rfc_p"] == rfc]
            if sub_rfc.empty:
                continue
            nom_rfc = str(sub_rfc["__nom_p"].iloc[0])

            # ── Encabezado de la mini-tabla: RFC + nombre ─────────────────
            ws.append([])
            ws.append([f"{rfc}  —  {nom_rfc[:70]}"])
            r_rfc = ws.max_row
            ws.merge_cells(f"A{r_rfc}:{get_column_letter(NCOLS)}{r_rfc}")
            crfc = ws.cell(row=r_rfc, column=1)
            crfc.font = Font(bold=True, size=10, name="Arial", color="FFFFFF")
            crfc.fill = FILL_RFC; crfc.alignment = AL_L
            ws.row_dimensions[r_rfc].height = 18

            # Encabezados de columnas para esta mini-tabla
            _escribir_encabezado_grupo(ws, fill_hdr)
            _escribir_encabezado_cols(ws, fill_hdr)

            rfc_acc = _zero_acc(sub_tipo)
            alt = False

            for mes in meses_todos:
                sub_m = sub_rfc[sub_rfc["__mes"] == mes]
                if sub_m.empty:
                    continue

                acc_mes = _zero_acc(sub_tipo)
                for _, row in sub_m.iterrows():
                    es_cancel = bool(row["__cancelada"])
                    n = int(row["cnt"])
                    acc_mes["canceladas"] += n if es_cancel else 0
                    acc_mes["vigentes"]   += n if not es_cancel else 0
                    acc_mes["subtotal"]   += float(row["subtotal"])
                    acc_mes["descuento"]  += float(row["descuento"])
                    acc_mes["ret_isr"]    += float(row["ret_isr"])
                    acc_mes["ret_iva"]    += float(row["ret_iva"])
                    acc_mes["ret_ieps"]   += float(row["ret_ieps"])
                    acc_mes["base16"]     += float(row["base16"])
                    acc_mes["iva16"]      += float(row["iva16"])
                    acc_mes["base08"]     += float(row["base08"])
                    acc_mes["iva08"]      += float(row["iva08"])
                    acc_mes["base00"]     += float(row["base00"])
                    acc_mes["no_obj"]     += float(row["no_obj"])
                    acc_mes["base_ex"]    += float(row["base_ex"])
                    acc_mes["ieps_base"]  += float(row["ieps_base"])
                    acc_mes["ieps_imp"]   += float(row["ieps_imp"])
                    acc_mes["base_isr"]   += float(row["base_isr"])
                acc_mes["subtot_desc"] = acc_mes["subtotal"] - acc_mes["descuento"]

                mm = mes[-2:] if "/" in mes else mes.zfill(2)
                mes_lbl = f"{mes} — {MESES.get(mm, mes)}" if "/" in mes and len(mes) == 7 else MESES.get(mm, mes)

                _escribir_fila(ws, mes_lbl, acc_mes, FILL_ALT if alt else None)
                alt = not alt

                for k in CLAVES:
                    rfc_acc[k]  += acc_mes[k]
                    gran_acc[k] += acc_mes[k]

            # Total de la mini-tabla del RFC
            _escribir_fila(ws, f"TOTAL  {rfc}", rfc_acc, FILL_SUB, bold=True)

        # ── Gran total del bloque ─────────────────────────────────────────
        ws.append([])
        _escribir_fila(ws, f"TOTAL — {titulo}", gran_acc, fill_tot, bold=True)

    # ── Procesar cada sub_tipo (Emitidos y Recibidos) ─────────────────────────
    FILL_NDED_HDR = PatternFill("solid", start_color="922B21")   # rojo oscuro — No deducibles
    FILL_NDED_TOT = PatternFill("solid", start_color="F1948A")   # rojo claro — total no ded

    for sub_tipo in ("Emitidos", "Recibidos"):
        df_raw = datos.get(sub_tipo)
        if df_raw is None or df_raw.empty:
            continue

        fill_hdr = FILL_EMIT if sub_tipo == "Emitidos" else FILL_REC
        fill_tot = FILL_TOT_E if sub_tipo == "Emitidos" else FILL_TOT_R

        df_ded, df_nded = _construir_df_visor(df_raw, sub_tipo)

        # Meses de referencia: unión de ambos grupos para que el eje temporal
        # sea consistente entre el bloque deducible y el no-deducible
        meses_ded  = set(df_ded["__mes"].dropna().astype(str).unique()) if not df_ded.empty else set()
        meses_nded = set(df_nded["__mes"].dropna().astype(str).unique()) if not df_nded.empty else set()
        meses_ref  = sorted(m for m in (meses_ded | meses_nded) if m and m != 'nan')

        # Bloque 1: DEDUCIBLES (incluye DEDUCCIÓN PERSONAL en Emitidos si aplica)
        _render_bloque(
            ws, df_ded, sub_tipo,
            titulo=f"{sub_tipo.upper()} — DEDUCIBLES",
            fill_hdr=fill_hdr, fill_tot=fill_tot,
            meses_ref=meses_ref,
        )

        # Bloque 2: NO DEDUCIBLES / DEDUCCIONES PERSONALES
        if not df_nded.empty:
            ws.append([])
            _render_bloque(
                ws, df_nded, sub_tipo,
                titulo=f"{sub_tipo.upper()} — NO DEDUCIBLES / DEDUCCIONES PERSONALES",
                fill_hdr=FILL_NDED_HDR, fill_tot=FILL_NDED_TOT,
                meses_ref=meses_ref,
            )

        ws.append([])

    # ── Anchos de columna ─────────────────────────────────────────────────────
    ws.column_dimensions["A"].width = 32   # PERÍODO
    for i in range(2, NCOLS + 1):
        ws.column_dimensions[get_column_letter(i)].width = 15


# ─── HOJA RESUMEN FISCAL ──────────────────────────────────────────────────────
def hoja_resumen_fiscal(wb, datos, anio):
    """
    Agrega al workbook una hoja 'Resumen Fiscal' con el resumen multi-RFC.
    datos: dict {"Emitidos": df, "Recibidos": df}  (igual que en generar_consolidado)
    """
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter

    # ── Estilos ───────────────────────────────────────────────────────────────
    FILL_TITULO   = PatternFill("solid", start_color="1A252F")   # negro azulado
    FILL_GRP_ID   = PatternFill("solid", start_color="2E4053")   # gris azul — bloque ID
    FILL_GRP_BASE = PatternFill("solid", start_color="1A5276")   # azul — bases
    FILL_GRP_IVA  = PatternFill("solid", start_color="117A65")   # verde — IVA

    FILL_GRP_RET  = PatternFill("solid", start_color="6E2F0A")   # café — retenciones
    FILL_GRP_TOT  = PatternFill("solid", start_color="1D6A39")   # verde oscuro — total
    FILL_EMIT     = PatternFill("solid", start_color="D6EAF8")   # azul claro — Emitidos
    FILL_EMIT_EFE = PatternFill("solid", start_color="F9E79F")   # amarillo — Emitidos EFECTIVO ⚡
    FILL_REC      = PatternFill("solid", start_color="D5E8F5")   # azul-verde — Recibidos
    FILL_REC_EFE  = PatternFill("solid", start_color="FADBD8")   # rosa — Recibidos EFECTIVO ⚡
    FILL_SUB      = PatternFill("solid", start_color="EBF5FB")   # azul muy claro — subtotal RFC
    FILL_TOTAL    = PatternFill("solid", start_color="AED6F1")   # azul medio — gran total
    FILL_DED      = PatternFill("solid", start_color="D5F5E3")
    FILL_NDED     = PatternFill("solid", start_color="FDEBD0")
    FILL_REV      = PatternFill("solid", start_color="FEF9E7")
    FILL_NO_OBJ   = PatternFill("solid", start_color="F9E79F")   # amarillo — no objeto impuesto
    FILL_SI_OBJ   = PatternFill("solid", start_color="D5F5E3")   # verde claro — sí objeto
    FILL_ALT      = PatternFill("solid", start_color="F4F6F7")

    F_HDR  = Font(bold=True, color="FFFFFF", name="Arial", size=9)
    F_CELL = Font(name="Arial", size=9)
    F_BOLD = Font(bold=True, name="Arial", size=9)
    AL_C   = Alignment(horizontal="center", vertical="center", wrap_text=True)
    AL_L   = Alignment(horizontal="left",   vertical="center")
    AL_R   = Alignment(horizontal="right",  vertical="center")
    NUM_FMT = "#,##0.00"

    # ── Columnas de identificación ────────────────────────────────────────────
    COLS_ID = [
        "RFC",
        "NOMBRE",
        "TIPO",                    # Emitidos / Recibidos
        "MES",
        "DEDUCIBILIDAD",
        "TIPO — DEDUCIBILIDAD",    # ej: Emitidos — No Deducible
        "RÉGIMEN",
        "MÉTODO / FORMA DE PAGO",  # PUE — 03-Transf, PPD — 03-Transf, etc.
        "FORMA DE PAGO",           # Solo la forma: 03-Transferencia, 01-Efectivo, etc.
        "OBJETO IMP",              # 01-No objeto | 02-Sí objeto | etc.
        "No. XMLs",                # Cantidad de UUIDs únicos en el grupo
    ]
    N_ID = len(COLS_ID)

    # ── Columnas monetarias ───────────────────────────────────────────────────
    MONTOS = [
        # (encabezado, clave_interna, grupo_fill)
        ("BASE 16%",       "base16",  FILL_GRP_BASE),
        ("IVA 16%",        "iva16",   FILL_GRP_IVA),
        ("BASE 8%",        "base08",  FILL_GRP_BASE),
        ("IVA 8%",         "iva08",   FILL_GRP_IVA),
        ("BASE 0%",        "base00",  FILL_GRP_BASE),
        ("BASE NO OBJETO", "no_obj",  FILL_GRP_BASE),
        ("BASE EXENTA",    "base_ex", FILL_GRP_BASE),
        ("RET. IVA",       "ret_iva", FILL_GRP_RET),
        ("RET. ISR",       "ret_isr", FILL_GRP_RET),
        ("BASE ISR",       "base_isr",FILL_GRP_RET),
        ("COBRADO/PAGADO", "cobrado", FILL_GRP_TOT),
    ]
    CLAVES_M  = [k for _, k, _ in MONTOS]
    N_M       = len(MONTOS)
    NCOLS     = N_ID + N_M

    # ── Construir DataFrame unificado ─────────────────────────────────────────
    frames = []
    for sub_tipo, df_raw in datos.items():
        if df_raw is None or df_raw.empty:
            continue
        df = filtrar_cobrado(prep(df_raw.copy()))
        m  = get_montos(df)
        for k, v in m.items():
            df[f"__m_{k}"] = v

        # RFC y nombre propios
        rfc_p, nom_p = propio(df, sub_tipo)
        df["__rfc"]  = rfc_p.values
        df["__nom"]  = nom_p.values
        df["__tipo"] = sub_tipo

        # Mes de cobro
        # Priorizar AÑO_MES_COBRO (fecha real de cobro/pago).
        if "AÑO_MES_COBRO" in df.columns:
            df["__anio_mes"] = df["AÑO_MES_COBRO"].astype(str).str.strip()
            df["__mes"]      = df["__anio_mes"].str[-2:].str.zfill(2)
        elif "MADRE_AÑO_MES" in df.columns:
            df["__anio_mes"] = df["MADRE_AÑO_MES"].astype(str).str.strip()
            df["__mes"]      = df["__anio_mes"].str[-2:].str.zfill(2)
        elif "MADRE_EMISION" in df.columns:
            df["__anio_mes"] = df["MADRE_EMISION"].astype(str).str[:7].str.replace("-", "/")
            df["__mes"]      = df["MADRE_EMISION"].astype(str).str[5:7]
        else:
            df["__anio_mes"] = "Sin fecha"
            df["__mes"]      = "00"

        # Deducibilidad
        df["__ded"] = c(df, "ESTADO_DEDUCIBILIDAD").fillna("SIN DATO")

        # Régimen: en Emitidos = emisor, en Recibidos = receptor
        col_reg = "DESC_REGIMEN_E" if "DESC_REGIMEN_E" in df.columns else (
            "MADRE_REG_E" if sub_tipo == "Emitidos" else "MADRE_REG_R"
        )
        df["__reg"] = c(df, col_reg).fillna("Sin régimen")

        # Método de pago (PUE/PPD)
        df["__metodo"] = c(df, "MADRE_METODO").fillna("").astype(str).str.upper()

        # Forma de pago: combinar método + forma para máxima claridad
        # Ejemplos: "PUE — 03-Transf", "PPD — 03-Transf", "PUE — 01-Efectivo"
        forma_raw  = c(df, "FORMA_PAGO").fillna("").astype(str)
        metodo_raw = c(df, "MADRE_METODO").fillna("").astype(str).str.upper()

        def _combinar_forma(met, forma):
            met   = str(met).strip().upper()
            forma = str(forma).strip()
            if forma in ("PENDIENTE", "NOTA DE CRÉDITO", "NOTA DE CREDITO", ""):
                return forma if forma else met
            if met and met not in forma.upper():
                return f"{met} — {forma}"
            return forma

        df["__forma"] = [_combinar_forma(m, f)
                         for m, f in zip(metodo_raw, forma_raw)]

        # Forma de pago pura (sin método) — columna separada para el resumen
        df["__forma_pago"] = forma_raw.str.strip()

        # Objeto de impuesto: simplificar la clave para que sea legible
        # Valores posibles del catálogo SAT:
        #   01-No objeto  → no genera IVA ni retenciones
        #   02-Sí objeto  → sí genera impuestos
        #   03-Sí obj/no obligado → exento de retención pero sí de IVA
        #   04-Exportación
        def _limpiar_objeto(val):
            v = str(val or '').strip()
            if not v or v in ('nan', 'None', ''):
                return 'Sin dato'
            # Ya viene formateado como "01-No objeto", "02-Sí objeto", etc.
            return v

        df["__objeto"] = c(df, "OBJETO_IMP_MADRE").apply(_limpiar_objeto)

        frames.append(df)

    if not frames:
        return

    df_all = pd.concat(frames, ignore_index=True)

    # ── Agrupar ───────────────────────────────────────────────────────────────
    GRP_KEYS = ["__rfc", "__nom", "__tipo", "__anio_mes", "__mes",
                "__ded", "__reg", "__forma", "__forma_pago", "__objeto"]
    agg_dict = {f"__m_{k}": "sum" for k in CLAVES_M}
    if "MADRE_UUID" in df_all.columns:
        agg_dict["MADRE_UUID"] = "nunique"
    else:
        agg_dict["__rfc"] = "count"

    agg = df_all.groupby(GRP_KEYS, sort=True).agg(agg_dict).reset_index()
    nfact_col = "MADRE_UUID" if "MADRE_UUID" in agg.columns else "__rfc"

    # ── Crear hoja ────────────────────────────────────────────────────────────
    ws = wb.create_sheet(title="Resumen Fiscal")

    # ── Fila 1: título principal ──────────────────────────────────────────────
    ws.append([f"RESUMEN FISCAL {anio} — TODOS LOS RFC"])
    ws.merge_cells(f"A1:{get_column_letter(NCOLS)}1")
    cell = ws["A1"]
    cell.font      = Font(bold=True, size=12, name="Arial", color="FFFFFF")
    cell.fill      = FILL_TITULO
    cell.alignment = AL_C
    ws.row_dimensions[1].height = 22

    # ── Fila 2: sub-encabezados de grupo ─────────────────────────────────────
    # ID block + BASES(4) + IVA(2) + RETENCIONES(2) + TOTAL(1)
    GRUPOS_HDR = [
        ("IDENTIFICACIÓN Y CLASIFICACIÓN", N_ID,  FILL_GRP_ID),
        ("BASES",                           5,     FILL_GRP_BASE),
        ("IVA TRASLADADO",                  2,     FILL_GRP_IVA),
        ("RETENCIONES / BASE ISR",          3,     FILL_GRP_RET),
        ("TOTAL",                           1,     FILL_GRP_TOT),
    ]
    grp_vals = []
    for txt, n, _ in GRUPOS_HDR:
        grp_vals.extend([txt] + [""] * (n - 1))
    ws.append(grp_vals)
    r2 = ws.max_row
    ws.row_dimensions[r2].height = 18
    col_idx = 1
    for txt, n, fill in GRUPOS_HDR:
        if n > 1:
            ws.merge_cells(start_row=r2, start_column=col_idx,
                           end_row=r2,   end_column=col_idx + n - 1)
        cell = ws.cell(row=r2, column=col_idx, value=txt)
        cell.font = F_HDR; cell.fill = fill; cell.alignment = AL_C
        col_idx += n

    # ── Fila 3: encabezados de columna ───────────────────────────────────────
    hdr_vals = COLS_ID + [h for h, _, _ in MONTOS]
    ws.append(hdr_vals)
    r3 = ws.max_row
    ws.row_dimensions[r3].height = 30
    for i, (h, _, fill) in enumerate(
        [("", "", FILL_GRP_ID)] * N_ID + [(h, k, f) for h, k, f in MONTOS], 1
    ):
        cell = ws.cell(row=r3, column=i)
        if i <= N_ID:
            cell.fill = FILL_GRP_ID
        else:
            cell.fill = MONTOS[i - N_ID - 1][2]
        cell.font = F_HDR; cell.alignment = AL_C
    # Escribir los textos correctamente
    for i, txt in enumerate(hdr_vals, 1):
        ws.cell(row=r3, column=i).value = txt

    ws.freeze_panes = f"A{r3 + 1}"

    # ── Leyenda de colores ────────────────────────────────────────────────────
    leyenda = [
        ("🔵 Azul claro",  FILL_EMIT,     "Emitidos"),
        ("🟡 Amarillo",    FILL_EMIT_EFE, "Emitidos pagados en EFECTIVO"),
        ("🟢 Azul-verde",  FILL_REC,      "Recibidos"),
        ("🔴 Rosa",        FILL_REC_EFE,  "Recibidos pagados en EFECTIVO"),
    ]
    r_ley_start = ws.max_row + 1
    for icono, fill_l, desc in leyenda:
        ws.append([icono, desc])
        r_ley = ws.max_row
        ws.cell(row=r_ley, column=1).fill = fill_l
        ws.cell(row=r_ley, column=1).font = Font(name="Arial", size=8)
        ws.cell(row=r_ley, column=2).font = Font(name="Arial", size=8, italic=True)
        ws.row_dimensions[r_ley].height = 13
    ws.append([])   # línea en blanco después de leyenda

    # ── Datos ─────────────────────────────────────────────────────────────────
    rfc_act  = None
    sub_acc  = {k: 0.0 for k in CLAVES_M + ["nf"]}
    tot_acc  = {k: 0.0 for k in CLAVES_M + ["nf"]}
    alt      = False

    def _escribir_fila(fila_vals, fill=None, bold=False):
        ws.append(fila_vals)
        r = ws.max_row
        for cell in ws[r]:
            cell.font      = F_BOLD if bold else F_CELL
            cell.alignment = AL_L
            if fill:
                cell.fill = fill
        # Formato numérico en columnas monetarias
        for ci in range(N_ID + 1, NCOLS + 1):
            ws.cell(row=r, column=ci).number_format = NUM_FMT
            ws.cell(row=r, column=ci).alignment     = AL_R

    def _subtotal_rfc(rfc, acc):
        fila = [f"SUBTOTAL  {rfc}"] + [""] * (N_ID - 2) + [int(acc["nf"])]
        for k in CLAVES_M:
            fila.append(acc[k])
        _escribir_fila(fila, fill=FILL_SUB, bold=True)

    for _, row in agg.iterrows():
        rfc      = str(row["__rfc"])
        nom      = str(row["__nom"])
        tipo     = str(row["__tipo"])
        anio_mes = str(row["__anio_mes"])
        mes      = str(row["__mes"]).zfill(2)
        ded      = str(row["__ded"])
        reg      = str(row["__reg"])
        forma       = str(row["__forma"])
        forma_pago  = str(row["__forma_pago"])
        objeto      = str(row["__objeto"])
        # Etiqueta: "2025/01 — Enero" si viene YYYY/MM, si no solo "Enero"
        if "/" in anio_mes and len(anio_mes) == 7:
            mes_label = f"{anio_mes} — {MESES.get(mes, mes)}"
        else:
            mes_label = MESES.get(mes, mes)
        nf     = int(row.get(nfact_col, 0))

        # Subtotal cuando cambia el RFC
        if rfc_act is not None and rfc != rfc_act:
            _subtotal_rfc(rfc_act, sub_acc)
            sub_acc = {k: 0.0 for k in CLAVES_M + ["nf"]}
            ws.append([])   # línea en blanco entre RFC
            alt = False
        rfc_act = rfc

        # Color de fila — prioridad: efectivo > tipo
        es_efectivo = any(k in forma_pago.upper() for k in ("01-EF", "EFECTIVO"))
        fill_fila = (
            FILL_EMIT_EFE if tipo == "Emitidos"  and es_efectivo else
            FILL_REC_EFE  if tipo == "Recibidos" and es_efectivo else
            FILL_EMIT     if tipo == "Emitidos"  else
            FILL_REC      if tipo == "Recibidos" else
            FILL_ALT      if alt else None
        )
        alt = not alt

        fila = [
            rfc,
            nom[:50],
            tipo,
            mes_label,
            ded,
            f"{tipo} — {ded}",
            reg[:45],
            forma[:35],
            forma_pago[:30],
            objeto[:30],
            nf,
        ]
        for k in CLAVES_M:
            v = float(row.get(f"__m_{k}", 0.0))
            fila.append(v)
            sub_acc[k] += v
            tot_acc[k] += v
        sub_acc["nf"] += nf
        tot_acc["nf"] += nf

        _escribir_fila(fila, fill=fill_fila)

    # Subtotal del último RFC
    if rfc_act:
        _subtotal_rfc(rfc_act, sub_acc)

    # Gran total
    ws.append([])
    fila_tot = [f"GRAN TOTAL — {anio}"] + [""] * (N_ID - 2) + [int(tot_acc["nf"])]
    for k in CLAVES_M:
        fila_tot.append(tot_acc[k])
    _escribir_fila(fila_tot, fill=FILL_TOTAL, bold=True)

    # ── Anchos de columna ─────────────────────────────────────────────────────
    anchos = [18, 40, 12, 14, 22, 40, 28, 22, 20, 10] + [16] * N_M
    for i, w in enumerate(anchos, 1):
        ws.column_dimensions[get_column_letter(i)].width = w


# ─── GENERADOR PRINCIPAL ─────────────────────────────────────────────────────

def generar_consolidado(carpeta, anios=None, salida=None, datos=None):
    """
    anios : str | list[str] | None
        Un año ('2025'), lista de años (['2024','2025']), o None para todos.
    datos : dict | None
        Si se provee {'Emitidos': df, 'Recibidos': df}, se usa directamente
        y se omite la carga desde carpeta. Útil para exportar datos filtrados
        desde el visor.
    """
    if isinstance(anios, str) and anios:
        anios = [a.strip() for a in anios.split(",") if a.strip()]
    elif not anios:
        anios = None

    etiq_anio = ", ".join(sorted(anios)) if anios else "Todos"

    if datos is not None:
        print(f"\n📊 Generando consolidado desde datos en memoria  |  Año(s): {etiq_anio}")
        if not datos:
            print("❌ No se encontraron datos.")
            return None
    else:
        print(f"\n📊 Cargando datos  |  Año(s): {etiq_anio}")
        # Intentar carga rápida desde DuckDB antes de leer XMLs
        datos = {}
        if _DUCK_OK:
            try:
                for sub in ("Emitidos", "Recibidos"):
                    df_sub = _resultados_cargar(anio=anios[0] if anios and len(anios)==1 else None,
                                                sub_tipo=sub)
                    if anios and df_sub is not None and 'anio' not in df_sub.columns:
                        # filtrar por año si hay columna MADRE_AÑO_MES
                        pass
                    if df_sub is not None and not df_sub.empty:
                        datos[sub] = df_sub
                if datos:
                    print(f"  🦆 Datos cargados desde DuckDB "
                          f"(E:{len(datos.get('Emitidos', pd.DataFrame())):,} "
                          f"R:{len(datos.get('Recibidos', pd.DataFrame())):,})")
            except Exception as e:
                print(f"  ⚠️  DuckDB carga fallida, usando carpeta: {e}")
                datos = {}

        if not datos:
            datos = cargar(carpeta, anios)
        if not datos:
            print("❌ No se encontraron datos.")
            return None

    if salida is None:
        sufijo = "_".join(sorted(anios)) if anios else "Multi"
        salida = os.path.join(carpeta, f"Consolidado_Clientes_{sufijo}.xlsx")

    wb = Workbook()
    wb.remove(wb.active)

    SECCIONES = [
        hoja_mes_cliente,
        hoja_huerfanos,
    ]

    for sub in ("Emitidos", "Recibidos"):
        df = datos.get(sub)
        if df is None or df.empty:
            continue
        fill   = FILL_EMIT if sub == "Emitidos" else FILL_REC
        nombre = sub  # una sola hoja por tipo
        ws     = wb.create_sheet(title=nombre)

        for i, func in enumerate(SECCIONES):
            func(ws, df, sub, fill)
            # Separador visual entre secciones
            if i < len(SECCIONES) - 1:
                ws.append([])
                ws.append([])

        print(f"  ✅ {nombre}")

    # ── Hoja Resumen Fiscal ───────────────────────────────────────────────────

    # ── Hoja Visor por Período (estilo SAT) ──────────────────────────────────
    hoja_visor_sat(wb, datos, etiq_anio)
    print("  ✅ Visor por Período")

    hoja_resumen_fiscal(wb, datos, etiq_anio)
    print("  ✅ Resumen Fiscal")

    # ── Hoja BASE ISR por Mes (pivote) ────────────────────────────────────────
    hoja_base_isr_pivot(wb, datos, etiq_anio)
    print("  ✅ BASE ISR por Mes")

    # ── Hoja IVA / Bases / Retenciones por Mes (pivote) ───────────────────────
    hoja_iva_pivot(wb, datos, etiq_anio)
    print("  ✅ IVA por Mes")

    wb.save(salida)
    print(f"\n✅ Guardado en: {salida}\n")
    return salida


# ─── PUNTO DE ENTRADA ─────────────────────────────────────────────────────────


# ─────────────────────────────────────────────────────────────────────────────
# PALETA GUI v25 — tema oscuro profesional reforzado
# ─────────────────────────────────────────────────────────────────────────────
_BG    = "#090d13"; _PANEL = "#0f1420"; _CARD  = "#151d2e"
_BDR   = "#1c2540"; _LINE  = "#253152"
_FG    = "#dce8f5"; _FG2   = "#7a91b0"; _FG3   = "#3d5270"
_TEAL  = "#22d3ee"; _TEAL2 = "#06b6d4"; _BLUE  = "#3b82f6"
_C_OK  = "#22c55e"; _C_WRN = "#f59e0b"; _C_BAD = "#ef4444"
_SEL   = "#1e3a5f"
_C_EMI = "#22d3ee"; _C_REC = "#fb923c"
# Colores adicionales v25
_ACCENT = "#6366f1"   # indigo para acentos secundarios
_GOLD   = "#f59e0b"   # advertencias / WRN

# Columnas del treeview — bloques organizados
_COLS_EMIT = [
    # ── Identificación ──────────────────────────────────────────────────────
    ("MADRE_EMISION",         "Fecha Emisión",      110),
    ("MADRE_AÑO_MES",         "Año/Mes",             72),
    ("AÑO_MES_COBRO",         "Cobro",               72),
    ("TIPO_FLUJO",            "Tipo",                80),
    ("ESTADO_DEDUCIBILIDAD",  "Deducibilidad",      115),
    ("ESTADO_PAGO_MADRE",     "Estado Pago",        150),
    ("MOTIVO_ESTADO",         "Motivo",             180),
    # ── Emisor / Receptor ───────────────────────────────────────────────────
    ("MADRE_RFC_E",           "RFC Emisor",         130),
    ("MADRE_NOM_E",           "Nombre Emisor",      190),
    ("MADRE_RFC_R",           "RFC Receptor",       130),
    ("MADRE_NOM_R",           "Nombre Receptor",    190),
    ("DESC_REGIMEN_E",        "Régimen",            180),
    ("MADRE_USO_CFDI",        "Uso CFDI",            70),
    ("DESC_USO_CFDI",         "Desc Uso",           150),
    # ── Importes factura madre ───────────────────────────────────────────────
    ("TOTAL_FACTURA_MADRE",   "Total Factura",      105),
    ("BASE_16_M",             "Base 16%",            90),
    ("IVA_16_M",              "IVA 16%",             85),
    ("BASE_08_M",             "Base 8%",             85),
    ("IVA_08_M",              "IVA 8%",              80),
    ("BASE_00_M",             "Base 0%",             80),
    ("BASE_NO_OBJETO_M",      "No Objeto",           80),
    ("BASE_EXENTA_M",         "Exenta",              80),
    ("IVA_RET_MADRE",         "IVA Ret M",           80),
    ("ISR_RET_MADRE",         "ISR Ret M",           80),
    ("BASE_ISR_M",            "Base ISR",           100),
    # ── REP / Pago ───────────────────────────────────────────────────────────
    ("FORMA_PAGO",            "Forma Pago",          90),
    ("MADRE_METODO",          "Método",              70),
    ("MONTO_TOTAL_PAGADO",    "Monto Pagado",       105),
    ("IVA_RET_P",             "IVA Ret P",           80),
    ("ISR_RET_P",             "ISR Ret P",           80),
    ("B16_P",                 "B16 P",               75),
    ("I16_P",                 "I16 P",               75),
    # ── Auditoría ────────────────────────────────────────────────────────────
    ("MATERIALIDAD_SAT",      "Materialidad",       160),
    ("CONCENTRACION_RFC",     "Concentración",      160),
    ("ALERTAS_CONCEPTOS_M",   "Alertas",            120),
    ("OBJETO_IMP_MADRE",      "Obj Imp",             80),
    ("MADRE_UUID",            "UUID",               300),
]

_COLS_REC = [
    ("MADRE_EMISION",         "Fecha Emisión",      110),
    ("MADRE_AÑO_MES",         "Año/Mes",             72),
    ("AÑO_MES_COBRO",         "Cobro",               72),
    ("TIPO_FLUJO",            "Tipo",                80),
    ("ESTADO_DEDUCIBILIDAD",  "Deducibilidad",      115),
    ("ESTADO_PAGO_MADRE",     "Estado Pago",        150),
    ("MOTIVO_ESTADO",         "Motivo",             180),
    ("MADRE_RFC_E",           "RFC Emisor",         130),
    ("MADRE_NOM_E",           "Nombre Emisor",      190),
    ("MADRE_RFC_R",           "RFC Receptor",       130),
    ("MADRE_NOM_R",           "Nombre Receptor",    190),
    ("DESC_REGIMEN_E",        "Régimen",            180),
    ("MADRE_USO_CFDI",        "Uso CFDI",            70),
    ("DESC_USO_CFDI",         "Desc Uso",           150),
    ("TOTAL_FACTURA_MADRE",   "Total Factura",      105),
    ("BASE_16_M",             "Base 16%",            90),
    ("IVA_16_M",              "IVA 16%",             85),
    ("BASE_08_M",             "Base 8%",             85),
    ("IVA_08_M",              "IVA 8%",              80),
    ("BASE_00_M",             "Base 0%",             80),
    ("BASE_NO_OBJETO_M",      "No Objeto",           80),
    ("BASE_EXENTA_M",         "Exenta",              80),
    ("IVA_RET_MADRE",         "IVA Ret M",           80),
    ("ISR_RET_MADRE",         "ISR Ret M",           80),
    ("BASE_ISR_M",            "Base ISR",           100),
    ("FORMA_PAGO",            "Forma Pago",          90),
    ("MADRE_METODO",          "Método",              70),
    ("MONTO_TOTAL_PAGADO",    "Monto Pagado",       105),
    ("IVA_RET_P",             "IVA Ret P",           80),
    ("ISR_RET_P",             "ISR Ret P",           80),
    ("B16_P",                 "B16 P",               75),
    ("I16_P",                 "I16 P",               75),
    ("MATERIALIDAD_SAT",      "Materialidad",       160),
    ("CONCENTRACION_RFC",     "Concentración",      160),
    ("ALERTAS_CONCEPTOS_M",   "Alertas",            120),
    ("OBJETO_IMP_MADRE",      "Obj Imp",             80),
    ("MADRE_UUID",            "UUID",               300),
]

_COLS_MONETARIAS = {
    "TOTAL_FACTURA_MADRE", "BASE_16_M", "IVA_16_M", "BASE_08_M", "IVA_08_M",
    "BASE_00_M", "BASE_NO_OBJETO_M", "BASE_EXENTA_M", "IVA_RET_MADRE",
    "ISR_RET_MADRE", "BASE_ISR_M", "MONTO_TOTAL_PAGADO", "IVA_RET_P",
    "ISR_RET_P", "B16_P", "I16_P",
}


def _color_ded(estado):
    e = str(estado or "").upper()
    if "NO DEDUCIBLE"       in e: return "no_ded"
    if "REVISIÓN"           in e: return "revision"
    if "POR DEFINIR"        in e: return "por_def"
    if "DEDUCCIÓN PERSONAL" in e: return "ded_pers"
    if "DEDUCIBLE"          in e: return "deducible"
    return "neutro"


def mostrar_gui_consolidado(datos_externos=None, parent=None, on_close=None):
    import tkinter as tk
    from tkinter import ttk, messagebox, filedialog
    import threading, queue as _queue, sys, io, re as _re, math, json, pathlib

    # ── Persistencia config ──────────────────────────────────────────────────
    _CFG_DIR  = pathlib.Path(os.path.expanduser("~")) / ".auditoria_cfdi"
    _CFG_FILE = _CFG_DIR / "consolidado_config.json"
    _CFG_DIR.mkdir(exist_ok=True)

    def _cfg_load():
        try:    return json.loads(_CFG_FILE.read_text(encoding="utf-8"))
        except: return {}

    def _cfg_save(d):
        try:    _CFG_FILE.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
        except: pass

    _cfg = _cfg_load()

    # ── Estado ───────────────────────────────────────────────────────────────
    _state = {
        "carpeta":       "",
        "df_emit":       None,
        "df_rec":        None,
        "filas_emit":    [],
        "filas_rec":     [],
        "filas_vis_emit": [],   # filas visibles post-filtro (para exportar)
        "filas_vis_rec":  [],
        "excel_path":    "",
    }
    # Flags de lazy rendering: True = la tab necesita repoblarse al activarse
    _tab_dirty = {"isr": False, "iva": False}
    _q = _queue.Queue()
    _poll_running = [True]

    # ── Ventana: Toplevel si hay parent, Tk si se lanza solo ─────────────────
    if parent is not None:
        root = tk.Toplevel(parent)
        def _safe_grab_set():
            try:
                if root.winfo_exists():
                    root.grab_set()
            except Exception:
                pass
        root.after(100, _safe_grab_set)   # grab_set diferido y seguro
    else:
        root = tk.Tk()
    root.title("Consolidado CFDI · SAT México 2026")
    root.configure(bg=_BG)
    root.resizable(True, True)
    sw, sh = root.winfo_screenwidth(), root.winfo_screenheight()
    W = min(1500, int(sw * .97)); H = min(940, int(sh * .95))
    root.geometry(f"{W}x{H}+{(sw-W)//2}+{(sh-H)//2}")
    root.minsize(1000, 580)
    root.columnconfigure(0, weight=1)
    # filas: 0=hdr 1=tb_carpeta 2=tb_filtros 3=tb_acciones 4=main 5=foot 6=pb
    root.rowconfigure(5, weight=1)

    # ── Estilos ───────────────────────────────────────────────────────────────
    # Si se abre como Toplevel (parent != None), los estilos ya están configurados
    # por la ventana principal — misma paleta, no repetir para evitar parpadeo.
    s = ttk.Style()
    if parent is None:
        # Solo configurar si es ventana raíz (lanzada sin GUI principal)
        s.theme_use("clam")
        s.configure(".",             background=_BG, foreground=_FG, font=("Segoe UI", 9))
        s.configure("TFrame",        background=_BG)
        s.configure("TLabel",        background=_BG, foreground=_FG)
        s.configure("TNotebook",     background=_PANEL, borderwidth=0, tabmargins=[0, 2, 0, 0])
        s.configure("TNotebook.Tab", background=_CARD, foreground=_FG2,
                    padding=(20, 7), font=("Segoe UI", 9, "bold"), borderwidth=0)
        s.map("TNotebook.Tab",
              background=[("selected", _BG), ("active", _BDR)],
              foreground=[("selected", _TEAL), ("active", _FG)])
        s.configure("Treeview",      background=_PANEL, foreground=_FG,
                    fieldbackground=_PANEL, borderwidth=0, rowheight=26,
                    font=("Consolas", 9))
        s.configure("Treeview.Heading", background=_CARD, foreground=_TEAL,
                    relief="flat", font=("Segoe UI", 8, "bold"), padding=(6, 5))
        s.map("Treeview", background=[("selected", _SEL)], foreground=[("selected", "#ffffff")])
        s.configure("TScrollbar", background=_BDR, troughcolor=_PANEL,
                    arrowcolor=_FG3, borderwidth=0, relief="flat", width=6)
        s.map("TScrollbar", background=[("active", _TEAL), ("pressed", _TEAL2)])
        s.configure("TCombobox", fieldbackground=_CARD, background=_CARD,
                    foreground=_FG, arrowcolor=_TEAL, bordercolor=_LINE,
                    lightcolor=_LINE, darkcolor=_LINE, padding=(4, 4))
        s.map("TCombobox", fieldbackground=[("readonly", _CARD)], foreground=[("readonly", _FG)])
        s.configure("TProgressbar", troughcolor=_CARD, background=_TEAL,
                    borderwidth=0, thickness=4)
        s.configure("A.TButton", background=_TEAL2, foreground="#000d14",
                    font=("Segoe UI", 9, "bold"), borderwidth=0, padding=(14, 6))
        s.map("A.TButton", background=[("active", _TEAL), ("disabled", _BDR)])
        s.configure("G.TButton", background="#16a34a", foreground="#f0fdf4",
                    font=("Segoe UI", 10, "bold"), borderwidth=0, padding=(16, 7))
        s.map("G.TButton", background=[("active", "#15803d"), ("disabled", _CARD)])
        s.configure("X.TButton", background="#3b82f6", foreground="#fff",
                    font=("Segoe UI", 9, "bold"), borderwidth=0, padding=(14, 6))
        s.map("X.TButton", background=[("active", "#2563eb"), ("disabled", _CARD)])
        s.configure("S.TButton", background=_CARD, foreground=_FG2,
                    borderwidth=1, padding=(10, 5), relief="flat",
                    font=("Segoe UI", 8))
        s.map("S.TButton", background=[("active", _BDR)], foreground=[("active", _TEAL)])

    # ── Variables Tk ─────────────────────────────────────────────────────────
    carpeta_var   = tk.StringVar(value=_cfg.get("carpeta", ""))
    anio_ini_v    = tk.IntVar(value=_cfg.get("anio_ini", 2026))
    anio_fin_v    = tk.IntVar(value=_cfg.get("anio_fin", 2026))
    filtro_mes_m  = tk.StringVar(value="Todos")   # filtro Año/Mes MADRE
    filtro_mes_c  = tk.StringVar(value="Todos")   # filtro Año/Mes COBRO
    filtro_anio_emi_c = tk.StringVar(value="Todos") # Año emisión (solo año)
    filtro_anio_cob_c = tk.StringVar(value="Todos") # Año cobro (solo año)
    filtro_ded    = tk.StringVar(value="Todos")   # legacy
    _ded_c_vars   = {}   # valor → BooleanVar
    _ded_c_btn_var = tk.StringVar(value="Todos ▾")
    filtro_rfc_cv  = tk.StringVar(value="Todos")   # legacy
    _rfc_c_vars    = {}   # rfc → BooleanVar
    _rfc_c_btn_var = tk.StringVar(value="Todos ▾")
    filtro_reg_cv  = tk.StringVar(value="Todos")   # legacy
    _reg_c_vars    = {}   # valor → BooleanVar
    _reg_c_btn_var = tk.StringVar(value="Todos ▾")
    filtro_forma_cv= tk.StringVar(value="Todos")   # legacy
    _forma_c_vars  = {}   # valor → BooleanVar
    _forma_c_btn_var = tk.StringVar(value="Todos ▾")
    filtro_met_cob_cv = tk.StringVar(value="Todos")  # legacy
    _met_cob_c_vars   = {}   # valor → BooleanVar
    _met_cob_c_btn_var = tk.StringVar(value="Todos ▾")
    filtro_edo_flu_cv = tk.StringVar(value="Todos")  # legacy
    _edo_flu_c_vars   = {}   # valor → BooleanVar
    _edo_flu_c_btn_var = tk.StringVar(value="Todos ▾")
    _excl_rfc_vars_c = {}   # RFC exclusión consolidado — se puebla con _actualizar_combos
    busq_var      = tk.StringVar()

    # ── Header ────────────────────────────────────────────────────────────────
    # Línea de acento superior (4px teal)
    tk.Frame(root, bg=_TEAL, height=4).grid(row=0, column=0, sticky="ew")
    hdr = tk.Frame(root, bg=_PANEL)
    hdr.grid(row=0, column=0, sticky="ew", pady=(4, 0))
    hdr.columnconfigure(1, weight=1)
    # Bloque izquierdo: ícono + título + badge
    hdr_l = tk.Frame(hdr, bg=_PANEL)
    hdr_l.grid(row=0, column=0, sticky='w', padx=(18, 24), pady=(9, 9))
    ic2 = tk.Canvas(hdr_l, width=40, height=40, bg=_PANEL, highlightthickness=0)
    ic2.pack(side='left', padx=(0, 12))
    import math as _mh2
    pts2 = []
    for _i in range(6):
        _a = _mh2.radians(60 * _i - 30)
        pts2 += [20 + 16 * _mh2.cos(_a), 20 + 16 * _mh2.sin(_a)]
    ic2.create_polygon(pts2, fill=_ACCENT, outline=_TEAL, width=2)
    ic2.create_text(20, 20, text="⊞", font=("Segoe UI", 11, "bold"), fill="#ffffff")
    hdr_t2 = tk.Frame(hdr_l, bg=_PANEL)
    hdr_t2.pack(side='left')
    tk.Label(hdr_t2, text="CONSOLIDADO CFDI",
             font=("Segoe UI", 13, "bold"), bg=_PANEL, fg=_FG).pack(anchor='w')
    bg2_f = tk.Frame(hdr_t2, bg=_PANEL)
    bg2_f.pack(anchor='w', pady=(1, 0))
    tk.Label(bg2_f, text=" v29 ", font=("Segoe UI", 7, "bold"),
             bg=_ACCENT, fg="#ffffff", padx=2).pack(side='left')
    tk.Label(bg2_f, text="  SAT México · Ejercicio Fiscal 2026",
             font=("Segoe UI", 8), bg=_PANEL, fg=_FG3).pack(side='left')
    # Centro: ruta carpeta
    lbl_carpeta = tk.Label(hdr, text="  📂  Sin carpeta seleccionada",
                           font=("Consolas", 8), bg=_PANEL, fg=_FG3, anchor="w")
    lbl_carpeta.grid(row=0, column=1, sticky="ew", padx=8)
    tk.Frame(root, bg=_LINE, height=1).grid(row=0, column=0, sticky="sew")

    # ── Toolbar 1: carpeta + rango años + búsqueda ────────────────────────────
    tb = tk.Frame(root, bg=_CARD, padx=14, pady=7)
    tb.grid(row=1, column=0, sticky="ew"); tb.columnconfigure(10, weight=1)

    ttk.Button(tb, text="📁  Carpeta reportes", style="A.TButton",
               command=lambda: _abrir_carpeta()).grid(row=0, column=0, padx=(0, 12))
    tk.Frame(tb, bg=_LINE, width=1, height=24).grid(row=0, column=1, sticky="ns", padx=(0, 12))

    def _lbl(t, c):
        tk.Label(tb, text=t, bg=_CARD, fg=_FG3,
                 font=("Segoe UI", 7, "bold")).grid(row=0, column=c, padx=(0, 3))

    _lbl("AÑO INI:", 2)
    ttk.Spinbox(tb, from_=2010, to=2099, textvariable=anio_ini_v, width=7
                ).grid(row=0, column=3, padx=(0, 6))
    _lbl("AÑO FIN:", 4)
    ttk.Spinbox(tb, from_=2010, to=2099, textvariable=anio_fin_v, width=7
                ).grid(row=0, column=5, padx=(0, 12))
    tk.Frame(tb, bg=_LINE, width=1, height=24).grid(row=0, column=6, sticky="ns", padx=(0, 12))
    _lbl("BUSCAR:", 7)
    busq_row_c = tk.Frame(tb, bg=_BDR, pady=2, padx=4)
    busq_row_c.grid(row=0, column=8, padx=(0, 4), sticky="ew")
    tk.Label(busq_row_c, text="⌕", font=("Segoe UI", 10), bg=_BDR, fg=_FG3).pack(side='left')
    tk.Entry(busq_row_c, textvariable=busq_var, font=("Segoe UI", 9),
             bg=_BDR, fg=_FG, insertbackground=_TEAL, relief="flat", bd=0, width=22
             ).pack(side='left', fill='x', expand=True)
    busq_var.trace_add("write", lambda *_: _refiltrar())
    ttk.Button(tb, text="✖", style="S.TButton", width=3,
               command=lambda: busq_var.set("")
               ).grid(row=0, column=9, padx=(0, 4))
    lbl_estado = tk.Label(tb, text="", font=("Segoe UI", 8), bg=_CARD, fg=_FG2)
    lbl_estado.grid(row=0, column=10, sticky="e", padx=(8, 4))

    # ── Toolbar 2: filtros de resultado (igual que auditoría) ─────────────────
    tb_f = tk.Frame(root, bg=_BG, padx=12, pady=5)
    tb_f.grid(row=2, column=0, sticky="ew"); tb_f.columnconfigure(14, weight=1)

    def _lblf(t, c):
        tk.Label(tb_f, text=t, bg=_BG, fg=_FG3,
                 font=("Segoe UI", 7, "bold")).grid(row=0, column=c, padx=(0, 3))

    tk.Label(tb_f, text="  FILTROS:", bg=_BG, fg=_TEAL,
             font=("Segoe UI", 8, "bold")).grid(row=0, column=0, padx=(0, 10))

    _lblf("Deducibilidad:", 1)
    _DED_C_OPTS = ["DEDUCIBLE", "NO DEDUCIBLE", "REVISIÓN", "DEDUCCIÓN PERSONAL", "POR DEFINIR", "N/A"]
    _ded_c_vars = {o: tk.BooleanVar(value=False) for o in _DED_C_OPTS}

    def _actualizar_ded_c_label():
        sel = [o for o in _DED_C_OPTS if _ded_c_vars[o].get()]
        if not sel:          _ded_c_btn_var.set("Todos ▾")
        elif len(sel) == 1:  _ded_c_btn_var.set(f"{sel[0][:15]} ▾")
        else:                _ded_c_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_ded_c_set():
        return {o for o in _DED_C_OPTS if _ded_c_vars[o].get()}

    def _limpiar_ded_c():
        for v in _ded_c_vars.values(): v.set(False)
        _actualizar_ded_c_label()

    _ded_c_mbtn = tk.Menubutton(tb_f, textvariable=_ded_c_btn_var,
        font=("Segoe UI", 8), bg=_CARD, fg=_FG,
        activebackground=_BDR, activeforeground=_FG,
        relief="flat", bd=1, width=16, highlightthickness=0, cursor="hand2")
    _ded_c_mbtn.grid(row=0, column=2, padx=(0, 8))
    _ded_c_menu = tk.Menu(_ded_c_mbtn, tearoff=0, bg=_CARD, fg=_FG,
        activebackground=_TEAL, activeforeground=_BG,
        selectcolor=_TEAL, font=("Segoe UI", 9))
    _ded_c_mbtn.configure(menu=_ded_c_menu)
    for _o in _DED_C_OPTS:
        _ded_c_menu.add_checkbutton(label=_o, variable=_ded_c_vars[_o],
            onvalue=True, offvalue=False, selectcolor=_TEAL,
            activebackground=_TEAL, activeforeground=_BG,
            command=_actualizar_ded_c_label)
    _ded_c_menu.add_separator()
    _ded_c_menu.add_command(label="✖ Limpiar", activebackground=_C_BAD,
        activeforeground=_FG, command=_limpiar_ded_c)

    # Exclusión multi-valor: Menubutton desplegable con checkboxes
    _lblf("Excluir deduc.:", 3)
    _EXCL_OPT_C = ["DEDUCIBLE", "NO DEDUCIBLE", "REVISIÓN", "DEDUCCIÓN PERSONAL", "POR DEFINIR", "N/A"]
    _excl_vars_c = {opt: tk.BooleanVar(value=False) for opt in _EXCL_OPT_C}
    _excl_btn_c_var = tk.StringVar(value="Ninguna ▾")

    def _actualizar_excl_c_label():
        sel = [o for o in _EXCL_OPT_C if _excl_vars_c[o].get()]
        if not sel:
            _excl_btn_c_var.set("Ninguna ▾")
        elif len(sel) == len(_EXCL_OPT_C):
            _excl_btn_c_var.set("Todas ▾")
        elif len(sel) == 1:
            _excl_btn_c_var.set(f"{sel[0][:18]} ▾")
        else:
            _excl_btn_c_var.set(f"{len(sel)} selec. ▾")
        try:
            _refiltrar()
        except NameError:
            pass  # _refiltrar aún no definida en tiempo de inicialización del widget

    _excl_btn_c = tk.Menubutton(tb_f, textvariable=_excl_btn_c_var,
                                font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                                activebackground=_BDR, activeforeground=_FG,
                                relief="flat", bd=1, width=16,
                                highlightthickness=0, cursor="hand2")
    _excl_btn_c.grid(row=0, column=4, padx=(0, 8), sticky="w")
    _excl_menu_c = tk.Menu(_excl_btn_c, tearoff=0, bg=_CARD, fg=_FG,
                           activebackground=_TEAL, activeforeground=_BG,
                           selectcolor=_TEAL,
                           font=("Segoe UI", 9))
    _excl_btn_c.configure(menu=_excl_menu_c)
    for _opt in _EXCL_OPT_C:
        _excl_menu_c.add_checkbutton(
            label=_opt,
            variable=_excl_vars_c[_opt],
            onvalue=True, offvalue=False,
            selectcolor=_TEAL,
            activebackground=_TEAL, activeforeground=_BG,
            command=_actualizar_excl_c_label
        )
    _excl_menu_c.add_separator()
    _excl_menu_c.add_command(
        label="✖ Limpiar selección",
        activebackground=_C_BAD, activeforeground=_FG,
        command=lambda: _limpiar_excl_deduc_c()
    )

    def _limpiar_excl_deduc_c():
        for v in _excl_vars_c.values(): v.set(False)
        _actualizar_excl_c_label()

    _actualizar_excl_c_label()

    def _get_excl_c():
        return {opt for opt, var in _excl_vars_c.items() if var.get()}

    tk.Frame(tb_f, bg=_LINE, width=1).grid(row=0, column=5, sticky="ns", padx=(0, 8))

    _lblf("RFC incluir:", 6)
    _rfc_c_vars = {}

    def _actualizar_rfc_c_label():
        sel = [r for r, v in _rfc_c_vars.items() if v.get()]
        if not sel:          _rfc_c_btn_var.set("Todos ▾")
        elif len(sel) == 1:  _rfc_c_btn_var.set(f"{sel[0][:15]} ▾")
        else:                _rfc_c_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_rfc_c_set():
        return {r for r, v in _rfc_c_vars.items() if v.get()}

    def _limpiar_rfc_c():
        for v in _rfc_c_vars.values(): v.set(False)
        _actualizar_rfc_c_label()

    def _rebuild_rfc_c_menu(valores):
        _rfc_c_menu.delete(0, "end")
        for v in sorted(valores):
            if v not in _rfc_c_vars: _rfc_c_vars[v] = tk.BooleanVar(value=False)
            _rfc_c_menu.add_checkbutton(label=v, variable=_rfc_c_vars[v],
                onvalue=True, offvalue=False, selectcolor=_TEAL,
                activebackground=_TEAL, activeforeground=_BG,
                command=_actualizar_rfc_c_label)
        _rfc_c_menu.add_separator()
        _rfc_c_menu.add_command(label="✖ Limpiar", activebackground=_C_BAD,
            activeforeground=_FG, command=_limpiar_rfc_c)

    _rfc_c_mbtn = tk.Menubutton(tb_f, textvariable=_rfc_c_btn_var,
        font=("Segoe UI", 8), bg=_CARD, fg=_FG,
        activebackground=_BDR, activeforeground=_FG,
        relief="flat", bd=1, width=16, highlightthickness=0, cursor="hand2")
    _rfc_c_mbtn.grid(row=0, column=7, padx=(0, 6))
    _rfc_c_menu = tk.Menu(_rfc_c_mbtn, tearoff=0, bg=_CARD, fg=_FG,
        activebackground=_TEAL, activeforeground=_BG,
        selectcolor=_TEAL, font=("Segoe UI", 9))
    _rfc_c_mbtn.configure(menu=_rfc_c_menu)

    _lblf("RFC excluir:", 8)
    _excl_rfc_c_btn_var = tk.StringVar(value="Ninguno ▾")
    _excl_rfc_c_btn = tk.Button(tb_f, textvariable=_excl_rfc_c_btn_var,
                                font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                                activebackground=_BDR, activeforeground=_FG,
                                relief="flat", bd=1, width=16,
                                highlightthickness=0, cursor="hand2")
    _excl_rfc_c_btn.grid(row=0, column=9, padx=(0, 8))

    _todos_rfcs_excl_c = []

    def _actualizar_excl_rfc_c_label():
        sel = [rfc for rfc, v in _excl_rfc_vars_c.items() if v.get()]
        if not sel:
            _excl_rfc_c_btn_var.set("Ninguno ▾")
        elif len(sel) == 1:
            _excl_rfc_c_btn_var.set(f"{sel[0][:16]} ▾")
        else:
            _excl_rfc_c_btn_var.set(f"{len(sel)} excl. ▾")
        try:
            _refiltrar()
        except NameError:
            pass

    def _get_excl_rfc_c_set():
        return {rfc for rfc, v in _excl_rfc_vars_c.items() if v.get()}

    def _abrir_popup_excl_rfc_c():
        pop = tk.Toplevel(root)
        pop.title("RFC Excluir"); pop.configure(bg=_BG)
        pop.resizable(False, False)
        bx = _excl_rfc_c_btn.winfo_rootx(); by = _excl_rfc_c_btn.winfo_rooty()
        pop.geometry(f"280x320+{bx}+{by+28}")
        pop.grab_set()

        tk.Label(pop, text="Buscar RFC:", bg=_BG, fg=_FG2,
                 font=("Segoe UI", 8)).pack(padx=8, pady=(8,2), anchor='w')
        busq_e = tk.Entry(pop, font=("Consolas", 9), bg=_CARD, fg=_FG,
                          insertbackground=_FG, relief='flat', bd=4)
        busq_e.pack(fill='x', padx=8, pady=(0,4))
        busq_e.focus_set()

        frm = tk.Frame(pop, bg=_BG); frm.pack(fill='both', expand=True, padx=8)
        frm.rowconfigure(0, weight=1); frm.columnconfigure(0, weight=1)
        lb = tk.Listbox(frm, selectmode='multiple', exportselection=False,
                        font=("Consolas", 9), bg=_CARD, fg=_FG,
                        selectbackground=_TEAL, selectforeground=_BG,
                        relief='flat', bd=0, activestyle='none',
                        highlightthickness=0)
        sb = ttk.Scrollbar(frm, orient='vertical', command=lb.yview)
        lb.configure(yscrollcommand=sb.set)
        lb.grid(row=0, column=0, sticky='nsew')
        sb.grid(row=0, column=1, sticky='ns')

        _vis_rfcs_c = []

        def _poblar_lb(filtro=''):
            lb.delete(0, 'end'); _vis_rfcs_c.clear()
            for rfc in sorted(_todos_rfcs_excl_c):
                if filtro.upper() in rfc.upper():
                    _vis_rfcs_c.append(rfc)
                    lb.insert('end', rfc)
            for i, rfc in enumerate(_vis_rfcs_c):
                if _excl_rfc_vars_c.get(rfc) and _excl_rfc_vars_c[rfc].get():
                    lb.selection_set(i)

        busq_e.bind('<KeyRelease>', lambda *_: _poblar_lb(busq_e.get()))
        _poblar_lb()

        def _aplicar():
            for v in _excl_rfc_vars_c.values(): v.set(False)
            for i in lb.curselection():
                rfc = _vis_rfcs_c[i]
                if rfc not in _excl_rfc_vars_c:
                    _excl_rfc_vars_c[rfc] = tk.BooleanVar(value=True)
                else:
                    _excl_rfc_vars_c[rfc].set(True)
            _actualizar_excl_rfc_c_label()
            pop.destroy()

        def _limpiar():
            for v in _excl_rfc_vars_c.values(): v.set(False)
            lb.selection_clear(0, 'end')
            _actualizar_excl_rfc_c_label()

        btn_f = tk.Frame(pop, bg=_BG)
        btn_f.pack(fill='x', padx=8, pady=6)
        ttk.Button(btn_f, text="✔ Aplicar", style="G.TButton",
                   command=_aplicar).pack(side='left', padx=(0,4))
        ttk.Button(btn_f, text="✖ Limpiar", style="S.TButton",
                   command=_limpiar).pack(side='left')
        ttk.Button(btn_f, text="✕", style="S.TButton", width=3,
                   command=pop.destroy).pack(side='right')
        pop.bind('<Return>', lambda *_: _aplicar())
        pop.bind('<Escape>', lambda *_: pop.destroy())

    _excl_rfc_c_btn.configure(command=_abrir_popup_excl_rfc_c)

    def _rebuild_excl_rfc_c_menu(rfcs):
        _todos_rfcs_excl_c.clear()
        _todos_rfcs_excl_c.extend(sorted(rfcs))
        for rfc in rfcs:
            if rfc not in _excl_rfc_vars_c:
                _excl_rfc_vars_c[rfc] = tk.BooleanVar(value=False)

    tk.Frame(tb_f, bg=_LINE, width=1).grid(row=0, column=10, sticky="ns", padx=(0, 8))

    def _lblf2(t, c):
        tk.Label(tb_f, text=t, bg=_BG, fg=_FG3,
                 font=("Segoe UI", 7, "bold")).grid(row=0, column=c, padx=(0, 3))
    _lblf2("Régimen:", 11)
    _reg_c_vars = {}

    def _actualizar_reg_c_label():
        sel = [v for v, bv in _reg_c_vars.items() if bv.get()]
        if not sel:          _reg_c_btn_var.set("Todos ▾")
        elif len(sel) == 1:  _reg_c_btn_var.set(f"{sel[0][:17]} ▾")
        else:                _reg_c_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_reg_c_set():
        return {v for v, bv in _reg_c_vars.items() if bv.get()}

    def _limpiar_reg_c():
        for v in _reg_c_vars.values(): v.set(False)
        _actualizar_reg_c_label()

    def _rebuild_reg_c_menu(valores):
        _reg_c_menu.delete(0, "end")
        for v in sorted(valores):
            if v not in _reg_c_vars: _reg_c_vars[v] = tk.BooleanVar(value=False)
            _reg_c_menu.add_checkbutton(label=v, variable=_reg_c_vars[v],
                onvalue=True, offvalue=False, selectcolor=_TEAL,
                activebackground=_TEAL, activeforeground=_BG,
                command=_actualizar_reg_c_label)
        _reg_c_menu.add_separator()
        _reg_c_menu.add_command(label="✖ Limpiar", activebackground=_C_BAD,
            activeforeground=_FG, command=_limpiar_reg_c)

    _reg_c_mbtn = tk.Menubutton(tb_f, textvariable=_reg_c_btn_var,
        font=("Segoe UI", 8), bg=_CARD, fg=_FG,
        activebackground=_BDR, activeforeground=_FG,
        relief="flat", bd=1, width=18, highlightthickness=0, cursor="hand2")
    _reg_c_mbtn.grid(row=0, column=12, padx=(0, 6))
    _reg_c_menu = tk.Menu(_reg_c_mbtn, tearoff=0, bg=_CARD, fg=_FG,
        activebackground=_TEAL, activeforeground=_BG,
        selectcolor=_TEAL, font=("Segoe UI", 9))
    _reg_c_mbtn.configure(menu=_reg_c_menu)

    tk.Frame(tb_f, bg=_LINE, width=1).grid(row=0, column=13, sticky="ns", padx=(0, 8))

    _lblf2("Forma Pago:", 14)
    _forma_c_vars = {}

    def _actualizar_forma_c_label():
        sel = [v for v, bv in _forma_c_vars.items() if bv.get()]
        if not sel:          _forma_c_btn_var.set("Todos ▾")
        elif len(sel) == 1:  _forma_c_btn_var.set(f"{sel[0][:13]} ▾")
        else:                _forma_c_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_forma_c_set():
        return {v for v, bv in _forma_c_vars.items() if bv.get()}

    def _limpiar_forma_c():
        for v in _forma_c_vars.values(): v.set(False)
        _actualizar_forma_c_label()

    def _rebuild_forma_c_menu(valores):
        _forma_c_menu.delete(0, "end")
        for v in sorted(valores):
            if v not in _forma_c_vars: _forma_c_vars[v] = tk.BooleanVar(value=False)
            _forma_c_menu.add_checkbutton(label=v, variable=_forma_c_vars[v],
                onvalue=True, offvalue=False, selectcolor=_TEAL,
                activebackground=_TEAL, activeforeground=_BG,
                command=_actualizar_forma_c_label)
        _forma_c_menu.add_separator()
        _forma_c_menu.add_command(label="✖ Limpiar", activebackground=_C_BAD,
            activeforeground=_FG, command=_limpiar_forma_c)

    _forma_c_mbtn = tk.Menubutton(tb_f, textvariable=_forma_c_btn_var,
        font=("Segoe UI", 8), bg=_CARD, fg=_FG,
        activebackground=_BDR, activeforeground=_FG,
        relief="flat", bd=1, width=14, highlightthickness=0, cursor="hand2")
    _forma_c_mbtn.grid(row=0, column=15, padx=(0, 4))
    _forma_c_menu = tk.Menu(_forma_c_mbtn, tearoff=0, bg=_CARD, fg=_FG,
        activebackground=_TEAL, activeforeground=_BG,
        selectcolor=_TEAL, font=("Segoe UI", 9))
    _forma_c_mbtn.configure(menu=_forma_c_menu)

    _lblf2("Excluir F.P.:", 16)
    _excl_forma_vars_c  = {}
    _todos_formas_excl_c = []
    _excl_forma_c_btn_var = tk.StringVar(value="Ninguna ▾")

    def _actualizar_excl_forma_c_label():
        sel = [f for f, v in _excl_forma_vars_c.items() if v.get()]
        if not sel:       _excl_forma_c_btn_var.set("Ninguna ▾")
        elif len(sel)==1: _excl_forma_c_btn_var.set(f"{sel[0][:14]} ▾")
        else:             _excl_forma_c_btn_var.set(f"{len(sel)} excl. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_excl_forma_c_set():
        return {f for f, v in _excl_forma_vars_c.items() if v.get()}

    _excl_forma_c_btn = tk.Menubutton(tb_f, textvariable=_excl_forma_c_btn_var,
                                      font=("Segoe UI", 8), bg=_CARD, fg=_FG,
                                      activebackground=_BDR, activeforeground=_FG,
                                      relief="flat", bd=1, width=14,
                                      highlightthickness=0, cursor="hand2")
    _excl_forma_c_btn.grid(row=0, column=17, padx=(0, 8))
    _excl_forma_c_menu = tk.Menu(_excl_forma_c_btn, tearoff=0, bg=_CARD, fg=_FG,
                                 activebackground=_TEAL, activeforeground=_BG,
                                 selectcolor=_TEAL, font=("Segoe UI", 9))
    _excl_forma_c_btn.configure(menu=_excl_forma_c_menu)

    def _limpiar_excl_forma_c():
        for v in _excl_forma_vars_c.values(): v.set(False)
        _actualizar_excl_forma_c_label()

    def _rebuild_excl_forma_c_menu(formas):
        _excl_forma_c_menu.delete(0, "end")
        _todos_formas_excl_c.clear(); _todos_formas_excl_c.extend(sorted(formas))
        for f in sorted(formas):
            if f not in _excl_forma_vars_c:
                _excl_forma_vars_c[f] = tk.BooleanVar(value=False)
            _excl_forma_c_menu.add_checkbutton(
                label=f, variable=_excl_forma_vars_c[f],
                onvalue=True, offvalue=False,
                selectcolor=_TEAL,
                activebackground=_TEAL, activeforeground=_BG,
                command=_actualizar_excl_forma_c_label)
        _excl_forma_c_menu.add_separator()
        _excl_forma_c_menu.add_command(
            label="✖ Limpiar selección",
            activebackground=_C_BAD, activeforeground=_FG,
            command=_limpiar_excl_forma_c)

    ttk.Button(tb_f, text="↺ Limpiar", style="S.TButton",
               command=lambda: [filtro_mes_m.set("Todos"), filtro_mes_c.set("Todos"),
                                filtro_anio_emi_c.set("Todos"), filtro_anio_cob_c.set("Todos"),
                                _limpiar_ded_c(),
                                _limpiar_excl_deduc_c(),
                                _limpiar_rfc_c(),
                                [v.set(False) for v in _excl_rfc_vars_c.values()],
                                _actualizar_excl_rfc_c_label(),
                                _limpiar_reg_c(),
                                _limpiar_forma_c(),
                                _limpiar_excl_forma_c(),
                                _limpiar_met_cob_c(),
                                _limpiar_edo_flu_c(),
                                busq_var.set(""),
                                _refiltrar()]
               ).grid(row=0, column=18, padx=(8, 0))

    # ── Fila 2 interna: filtros de fecha ─────────────────────────────────────
    tk.Frame(tb_f, bg=_LINE, height=1).grid(row=1, column=0, columnspan=19,
                                             sticky="ew", padx=0, pady=(2, 0))
    tk.Label(tb_f, text="  FILTROS FECHA:", bg=_BG, fg=_TEAL,
             font=("Segoe UI", 8, "bold")).grid(row=2, column=0, padx=(0, 10), pady=(2, 3))

    tk.Label(tb_f, text="Año/Mes emitido:", bg=_BG, fg=_FG3,
             font=("Segoe UI", 8, "bold")).grid(row=2, column=1, padx=(0, 3), pady=(2, 3))
    cb_mes_m = ttk.Combobox(tb_f, textvariable=filtro_mes_m, width=12, state="readonly")
    cb_mes_m["values"] = ["Todos"]
    cb_mes_m.grid(row=2, column=2, padx=(0, 12), pady=(2, 3))
    cb_mes_m.bind("<<ComboboxSelected>>", lambda *_: _refiltrar())

    tk.Label(tb_f, text="Año emitido:", bg=_BG, fg=_FG3,
             font=("Segoe UI", 8, "bold")).grid(row=2, column=3, padx=(0, 3), pady=(2, 3))
    cb_anio_emi_c = ttk.Combobox(tb_f, textvariable=filtro_anio_emi_c, width=7, state="readonly")
    cb_anio_emi_c["values"] = ["Todos"]
    cb_anio_emi_c.grid(row=2, column=4, padx=(0, 20), pady=(2, 3))
    cb_anio_emi_c.bind("<<ComboboxSelected>>", lambda *_: _refiltrar())

    tk.Label(tb_f, text="Año/Mes cobrado:", bg=_BG, fg=_FG3,
             font=("Segoe UI", 8, "bold")).grid(row=2, column=5, padx=(0, 3), pady=(2, 3))
    cb_mes_c = ttk.Combobox(tb_f, textvariable=filtro_mes_c, width=12, state="readonly")
    cb_mes_c["values"] = ["Todos"]
    cb_mes_c.grid(row=2, column=6, padx=(0, 12), pady=(2, 3))
    cb_mes_c.bind("<<ComboboxSelected>>", lambda *_: _refiltrar())

    tk.Label(tb_f, text="Año cobrado:", bg=_BG, fg=_FG3,
             font=("Segoe UI", 8, "bold")).grid(row=2, column=7, padx=(0, 3), pady=(2, 3))
    cb_anio_cob_c = ttk.Combobox(tb_f, textvariable=filtro_anio_cob_c, width=7, state="readonly")
    cb_anio_cob_c["values"] = ["Todos"]
    cb_anio_cob_c.grid(row=2, column=8, padx=(0, 8), pady=(2, 3))
    cb_anio_cob_c.bind("<<ComboboxSelected>>", lambda *_: _refiltrar())

    tk.Frame(tb_f, bg=_LINE, width=1).grid(row=2, column=9, sticky="ns", padx=(8, 8), pady=(2, 3))

    tk.Label(tb_f, text="Método cobro:", bg=_BG, fg=_FG3,
             font=("Segoe UI", 8, "bold")).grid(row=2, column=10, padx=(0, 3), pady=(2, 3))
    _met_cob_c_vars = {}

    def _actualizar_met_cob_c_label():
        sel = [v for v, bv in _met_cob_c_vars.items() if bv.get()]
        if not sel:          _met_cob_c_btn_var.set("Todos ▾")
        elif len(sel) == 1:  _met_cob_c_btn_var.set(f"{sel[0][:9]} ▾")
        else:                _met_cob_c_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_met_cob_c_set():
        return {v for v, bv in _met_cob_c_vars.items() if bv.get()}

    def _limpiar_met_cob_c():
        for v in _met_cob_c_vars.values(): v.set(False)
        _actualizar_met_cob_c_label()

    def _rebuild_met_cob_c_menu(valores):
        _met_cob_c_menu.delete(0, "end")
        for v in sorted(valores):
            if v not in _met_cob_c_vars: _met_cob_c_vars[v] = tk.BooleanVar(value=False)
            _met_cob_c_menu.add_checkbutton(label=v, variable=_met_cob_c_vars[v],
                onvalue=True, offvalue=False, selectcolor=_TEAL,
                activebackground=_TEAL, activeforeground=_BG,
                command=_actualizar_met_cob_c_label)
        _met_cob_c_menu.add_separator()
        _met_cob_c_menu.add_command(label="✖ Limpiar", activebackground=_C_BAD,
            activeforeground=_FG, command=_limpiar_met_cob_c)

    _met_cob_c_mbtn = tk.Menubutton(tb_f, textvariable=_met_cob_c_btn_var,
        font=("Segoe UI", 8), bg=_CARD, fg=_FG,
        activebackground=_BDR, activeforeground=_FG,
        relief="flat", bd=1, width=10, highlightthickness=0, cursor="hand2")
    _met_cob_c_mbtn.grid(row=2, column=11, padx=(0, 12), pady=(2, 3))
    _met_cob_c_menu = tk.Menu(_met_cob_c_mbtn, tearoff=0, bg=_CARD, fg=_FG,
        activebackground=_TEAL, activeforeground=_BG,
        selectcolor=_TEAL, font=("Segoe UI", 9))
    _met_cob_c_mbtn.configure(menu=_met_cob_c_menu)

    tk.Label(tb_f, text="Edo Flujo:", bg=_BG, fg=_FG3,
             font=("Segoe UI", 8, "bold")).grid(row=2, column=12, padx=(0, 3), pady=(2, 3))
    _edo_flu_c_vars = {}

    def _actualizar_edo_flu_c_label():
        sel = [v for v, bv in _edo_flu_c_vars.items() if bv.get()]
        if not sel:          _edo_flu_c_btn_var.set("Todos ▾")
        elif len(sel) == 1:  _edo_flu_c_btn_var.set(f"{sel[0][:13]} ▾")
        else:                _edo_flu_c_btn_var.set(f"{len(sel)} sel. ▾")
        try: _refiltrar()
        except NameError: pass

    def _get_edo_flu_c_set():
        return {v for v, bv in _edo_flu_c_vars.items() if bv.get()}

    def _limpiar_edo_flu_c():
        for v in _edo_flu_c_vars.values(): v.set(False)
        _actualizar_edo_flu_c_label()

    def _rebuild_edo_flu_c_menu(valores):
        _edo_flu_c_menu.delete(0, "end")
        for v in sorted(valores):
            if v not in _edo_flu_c_vars: _edo_flu_c_vars[v] = tk.BooleanVar(value=False)
            _edo_flu_c_menu.add_checkbutton(label=v, variable=_edo_flu_c_vars[v],
                onvalue=True, offvalue=False, selectcolor=_TEAL,
                activebackground=_TEAL, activeforeground=_BG,
                command=_actualizar_edo_flu_c_label)
        _edo_flu_c_menu.add_separator()
        _edo_flu_c_menu.add_command(label="✖ Limpiar", activebackground=_C_BAD,
            activeforeground=_FG, command=_limpiar_edo_flu_c)

    _edo_flu_c_mbtn = tk.Menubutton(tb_f, textvariable=_edo_flu_c_btn_var,
        font=("Segoe UI", 8), bg=_CARD, fg=_FG,
        activebackground=_BDR, activeforeground=_FG,
        relief="flat", bd=1, width=14, highlightthickness=0, cursor="hand2")
    _edo_flu_c_mbtn.grid(row=2, column=13, padx=(0, 8), pady=(2, 3))
    _edo_flu_c_menu = tk.Menu(_edo_flu_c_mbtn, tearoff=0, bg=_CARD, fg=_FG,
        activebackground=_TEAL, activeforeground=_BG,
        selectcolor=_TEAL, font=("Segoe UI", 9))
    _edo_flu_c_mbtn.configure(menu=_edo_flu_c_menu)

    def _actualizar_barra_totales_c(emit, rec):
        def _suma(lst):
            # Campos _P: ya deduplicados → sumar directo
            # Campos _M: repetidos por concepto → deduplicar por UUID+REP
            t = {c: 0.0 for c in ["MONTO_TOTAL_PAGADO","TOTAL_FACTURA_MADRE",
                                   "B16_P","I16_P","BASE_16_M","IVA_16_M",
                                   "B08_P","I08_P","BASE_08_M","IVA_08_M",
                                   "B00_P","BASE_00_M",
                                   "B_NO_OBJ_P","BASE_NO_OBJETO_M",
                                   "B_EXENTO_P","BASE_EXENTA_M",
                                   "IVA_RET_P","IVA_RET_MADRE",
                                   "ISR_RET_P","ISR_RET_MADRE",
                                   "BASE_ISR","BASE_ISR_M"]}
            _COLS_P_BARRA = {"MONTO_TOTAL_PAGADO","B16_P","I16_P","B08_P","I08_P",
                             "B00_P","B_NO_OBJ_P","B_EXENTO_P","IVA_RET_P","ISR_RET_P","BASE_ISR"}
            uuids_vistos = set()
            for d in lst:
                # FIX V43: incluir _idx_concepto para que cada concepto aporte su
                # porción a los campos _M. Sin este índice una factura multi-concepto
                # solo sumaba el primer concepto y descartaba los demás.
                uuid_key = (str(d.get("MADRE_UUID","")), str(d.get("REP_UUID","")),
                            str(d.get("_idx_concepto", 0)))
                es_nueva = uuid_key not in uuids_vistos
                uuids_vistos.add(uuid_key)
                for c in t:
                    try:
                        v = float(d.get(c) or 0)
                        if c in _COLS_P_BARRA:
                            t[c] += v          # _P: siempre sumar (ya deduplicado en origen)
                        elif es_nueva:
                            t[c] += v          # _M: solo primera fila por concepto+UUID
                    except: pass
            def _p(cp, cm): return t[cp] if t[cp] else t[cm]
            # COBRADO: usar MONTO_TOTAL_PAGADO directo. Solo si es cero puro (sin ningún pago)
            # caer a TOTAL_FACTURA_MADRE deduplicado (ya está en t["TOTAL_FACTURA_MADRE"])
            t["_COBRADO"] = t["MONTO_TOTAL_PAGADO"] if t["MONTO_TOTAL_PAGADO"] else t["TOTAL_FACTURA_MADRE"]
            t["_B16"]     = _p("B16_P",      "BASE_16_M")
            t["_IVA16"]   = _p("I16_P",      "IVA_16_M")
            t["_B08"]     = _p("B08_P",      "BASE_08_M")
            t["_IVA08"]   = _p("I08_P",      "IVA_08_M")
            t["_B00"]     = _p("B00_P",      "BASE_00_M")
            t["_NOOBJ"]   = _p("B_NO_OBJ_P", "BASE_NO_OBJETO_M")
            t["_EXENTO"]  = _p("B_EXENTO_P", "BASE_EXENTA_M")
            t["_RETIVA"]  = _p("IVA_RET_P",  "IVA_RET_MADRE")
            t["_RETISR"]  = _p("ISR_RET_P",  "ISR_RET_MADRE")
            t["_BISR"]    = _p("BASE_ISR",   "BASE_ISR_M")
            return t
        se = _suma(emit); sr = _suma(rec)
        def _upd(tarj, s, n):
            tarj["n"].config(text=f"{n:,}")
            tarj["cobrado"].config(text=_fmt_tc(s["_COBRADO"]))
            tarj["b16"].config(text=_fmt_tc(s["_B16"]))
            tarj["iva16"].config(text=_fmt_tc(s["_IVA16"]))
            tarj["b08"].config(text=_fmt_tc(s["_B08"]))
            tarj["iva08"].config(text=_fmt_tc(s["_IVA08"]))
            tarj["b00"].config(text=_fmt_tc(s["_B00"]))
            tarj["noobj"].config(text=_fmt_tc(s["_NOOBJ"]))
            tarj["exento"].config(text=_fmt_tc(s["_EXENTO"]))
            tarj["ret_iva"].config(text=_fmt_tc(s["_RETIVA"]))
            tarj["ret_isr"].config(text=_fmt_tc(s["_RETISR"]))
            tarj["bisisr"].config(text=_fmt_tc(s["_BISR"]))
        _upd(_tarj_ec, se, len(emit))
        _upd(_tarj_rc, sr, len(rec))


    def _sync_meses_anio_c(*_):
        ae = filtro_anio_emi_c.get()
        ac = filtro_anio_cob_c.get()
        fil_m = ["Todos"] + [m for m in _todos_meses_mc if ae == "Todos" or m[:4] == ae]
        fil_c = ["Todos"] + [m for m in _todos_meses_cc if ac == "Todos" or m[:4] == ac]
        cb_mes_m["values"] = fil_m
        cb_mes_c["values"] = fil_c
        if filtro_mes_m.get() not in fil_m: filtro_mes_m.set("Todos")
        if filtro_mes_c.get() not in fil_c: filtro_mes_c.set("Todos")

    filtro_anio_emi_c.trace_add("write", _sync_meses_anio_c)
    filtro_anio_cob_c.trace_add("write", _sync_meses_anio_c)

    # ── Barra de tarjetas de totales (root row=3) ───────────────────────────
    tb_tot_c = tk.Frame(root, bg=_CARD, padx=8, pady=6)
    tb_tot_c.grid(row=3, column=0, sticky="ew"); tb_tot_c.columnconfigure(0, weight=1)

    _CAMPOS_TC = [("n","# Fact."),("cobrado","Cobrado"),("b16","Base 16%"),("iva16","IVA 16%"),
                  ("b08","Base 8%"),("iva08","IVA 8%"),("b00","Base 0%"),
                  ("noobj","No Objeto"),("exento","Exento"),
                  ("ret_iva","Ret.IVA"),("ret_isr","Ret.ISR"),("bisisr","Base ISR")]

    _CARD_W_C = 118

    def _make_tarj_row_c(parent, label_txt, fg_val):
        tk.Frame(parent, bg=fg_val, width=4).grid(row=0, column=0, sticky='ns', padx=(2,0), pady=2)
        tk.Label(parent, text=label_txt, bg=_CARD, fg=fg_val,
                 font=("Segoe UI", 8, "bold"), width=6, anchor="w"
                 ).grid(row=0, column=1, padx=(8, 10), pady=2, sticky="ns")
        tarj = {}
        for ci, (key, titulo) in enumerate(_CAMPOS_TC, 2):
            card = tk.Frame(parent, bg=_BDR, highlightthickness=0)
            card.grid(row=0, column=ci, padx=(0, 5), pady=2, sticky="nsew")
            parent.columnconfigure(ci, minsize=_CARD_W_C, uniform="cards")
            tk.Frame(card, bg=fg_val, height=3).pack(fill="x")
            inner = tk.Frame(card, bg=_BDR, padx=6, pady=4)
            inner.pack(fill="both", expand=True)
            tk.Label(inner, text=titulo, bg=_BDR, fg=_FG3,
                     font=("Segoe UI", 7, "bold"), anchor="w"
                     ).pack(fill="x")
            lv = tk.Label(inner, text="—", bg=_BDR, fg=fg_val,
                          font=("Consolas", 10, "bold"), anchor="w")
            lv.pack(fill="x", pady=(2, 0))
            tarj[key] = lv
        return tarj

    frm_ec = tk.Frame(tb_tot_c, bg=_CARD)
    frm_ec.pack(fill="x", pady=(0, 3))
    _tarj_ec = _make_tarj_row_c(frm_ec, "↑ EMIT", _C_EMI)

    frm_rc = tk.Frame(tb_tot_c, bg=_CARD)
    frm_rc.pack(fill="x")
    _tarj_rc = _make_tarj_row_c(frm_rc, "↓ REC", _C_REC)

    def _fmt_tc(v): return f"${v:,.0f}" if v else "—"

    # ── Toolbar 4: generar + abrir Excel ─────────────────────────────────────
    tb2 = tk.Frame(root, bg=_CARD, padx=12, pady=7)
    tb2.grid(row=4, column=0, sticky="ew"); tb2.columnconfigure(3, weight=1)

    btn_gen = ttk.Button(tb2, text="▶  Generar Consolidado Excel",
                         style="G.TButton", command=lambda: _generar(),
                         state="disabled")
    btn_gen.grid(row=0, column=0, padx=(0, 8))

    btn_excel = ttk.Button(tb2, text="📂  Ver Excel generado",
                           style="X.TButton", command=lambda: _abrir_excel(),
                           state="disabled")
    btn_excel.grid(row=0, column=1, padx=(0, 8))

    tk.Frame(tb2, bg=_LINE, width=1).grid(row=0, column=2, sticky="ns", padx=(0, 8))

    def _autofit_tree_c(tree, col_defs):
        """Ajusta columnas al contenido visible — como Excel autofit."""
        import tkinter.font as tkfont
        f_h = tkfont.Font(font=("Segoe UI", 9, "bold"))
        f_c = tkfont.Font(font=("Consolas", 9))
        PAD = 20; MAX_W = 500
        for key, label, default_w in col_defs:
            w = f_h.measure(label) + PAD
            for iid in tree.get_children():
                vals = tree.item(iid, "values")
                try:
                    idx = [k for k, _, _ in col_defs].index(key)
                    cw = f_c.measure(str(vals[idx]) if idx < len(vals) else "") + PAD
                    if cw > w: w = cw
                except: pass
            try: tree.column(key, width=max(36, min(w, MAX_W)), minwidth=36, stretch=False)
            except: pass

    def _reset_cols_consolidado():
        """Restaura anchos originales definidos en código."""
        for tree, cols in [
            (tree_emit, _COLS_EMIT), (tree_rec, _COLS_REC),
            (tree_isr_e, _ISR_COLS), (tree_isr_r, _ISR_COLS),
            (tree_iva_e, _IVA_COLS_SINGLE), (tree_iva_r, _IVA_COLS_SINGLE),
        ]:
            for key, _, width in cols:
                try: tree.column(key, width=width, minwidth=36, stretch=False)
                except: pass

    def _autofit_consolidado():
        """Autoajusta todas las tablas del consolidado al contenido."""
        for tree, cols in [
            (tree_emit, _COLS_EMIT), (tree_rec, _COLS_REC),
            (tree_isr_e, _ISR_COLS), (tree_isr_r, _ISR_COLS),
            (tree_iva_e, _IVA_COLS_SINGLE), (tree_iva_r, _IVA_COLS_SINGLE),
        ]:
            _autofit_tree_c(tree, cols)

    ttk.Button(tb2, text="↔ Autoajustar", style="S.TButton",
               command=_autofit_consolidado
               ).grid(row=0, column=3, padx=(0, 4), sticky="w")

    ttk.Button(tb2, text="↺ Reset cols", style="S.TButton",
               command=_reset_cols_consolidado
               ).grid(row=0, column=4, padx=(0, 8), sticky="w")

    lbl_prog_txt = tk.Label(tb2, text="", font=("Segoe UI", 8), bg=_CARD, fg=_FG2)
    lbl_prog_txt.grid(row=0, column=5, sticky="w")

    tk.Frame(root, bg=_LINE, height=1).grid(row=3, column=0, sticky="sew")

    # ── Layout principal ──────────────────────────────────────────────────────
    main = tk.Frame(root, bg=_BG)
    main.grid(row=5, column=0, sticky="nsew")
    main.rowconfigure(0, weight=1); main.columnconfigure(1, weight=1)

    # ── Panel izquierdo: consola ──────────────────────────────────────────────
    _left_vis_c = [True]
    _LEFT_W_C = 160

    left = tk.Frame(main, bg=_PANEL, width=_LEFT_W_C)
    left.grid(row=0, column=0, sticky="nsew"); left.grid_propagate(False)
    left.rowconfigure(2, weight=1); left.columnconfigure(0, weight=1)

    hdr_left_c = tk.Frame(left, bg=_PANEL)
    hdr_left_c.grid(row=0, column=0, columnspan=2, sticky="ew")
    hdr_left_c.columnconfigure(0, weight=1)
    tk.Label(hdr_left_c, text=" CONSOLA", font=("Segoe UI", 8, "bold"),
             bg=_PANEL, fg=_TEAL, anchor="w", pady=4, padx=6).pack(side="left")

    def _toggle_left_c():
        if _left_vis_c[0]:
            left.configure(width=18)
            btn_col_c.configure(text="▶")
            _left_vis_c[0] = False
        else:
            left.configure(width=_LEFT_W_C)
            btn_col_c.configure(text="◀")
            _left_vis_c[0] = True

    btn_col_c = tk.Button(hdr_left_c, text="◀", bg=_PANEL, fg=_FG2,
                          relief="flat", font=("Segoe UI", 8), padx=4, pady=2,
                          cursor="hand2", command=_toggle_left_c,
                          activebackground=_CARD, activeforeground=_TEAL)
    btn_col_c.pack(side="right", padx=2)

    tk.Frame(left, bg=_LINE, height=1).grid(row=1, column=0, columnspan=2, sticky="ew")

    txt_con = tk.Text(left, font=("Consolas", 7), bg="#020509", fg="#4a7c9e",
                      relief="flat", bd=0, state="disabled", wrap="none",
                      highlightthickness=0, height=5)
    sc_con = ttk.Scrollbar(left, orient="vertical", command=txt_con.yview)
    txt_con.configure(yscrollcommand=sc_con.set)
    sc_con.grid(row=2, column=1, sticky="ns")
    txt_con.grid(row=2, column=0, sticky="nsew", padx=(2, 0))

    def _consola(msg):
        txt_con.configure(state="normal")
        txt_con.insert(tk.END, msg + "\n")
        txt_con.see(tk.END)
        txt_con.configure(state="disabled")

    tk.Frame(main, bg=_LINE, width=1).grid(row=0, column=0, sticky="nse")

    # ── Panel derecho: Notebook ───────────────────────────────────────────────
    right = tk.Frame(main, bg=_BG)
    right.grid(row=0, column=1, sticky="nsew")
    right.rowconfigure(0, weight=1); right.columnconfigure(0, weight=1)
    nb = ttk.Notebook(right); nb.grid(row=0, column=0, sticky="nsew")

    def _make_tree(parent, cols, which):
        f = tk.Frame(parent, bg=_BG); f.grid(row=0, column=0, sticky="nsew")
        f.rowconfigure(0, weight=1); f.columnconfigure(0, weight=1)
        vsb = ttk.Scrollbar(f, orient="vertical")
        hsb = ttk.Scrollbar(f, orient="horizontal")
        colnames = [c[0] for c in cols]
        tree = ttk.Treeview(f, columns=colnames, show="headings",
                            yscrollcommand=vsb.set, xscrollcommand=hsb.set,
                            selectmode="extended")
        vsb.config(command=tree.yview)
        vsb.grid(row=0, column=1, sticky="ns")
        tree.grid(row=0, column=0, sticky="nsew")

        # Fila de totales pinned
        tree_tot = ttk.Treeview(f, columns=colnames, show="headings",
                                height=1, selectmode="none",
                                xscrollcommand=hsb.set)
        def _sync_x(*args):
            tree.xview(*args); tree_tot.xview(*args)
        hsb.config(command=_sync_x)
        def _on_xscroll(first, last):
            hsb.set(first, last); tree_tot.xview_moveto(first)
        tree.configure(xscrollcommand=_on_xscroll)

        for key, label, width in cols:
            tree_tot.heading(key, text="")
            tree_tot.column(key, width=width, minwidth=36,
                            anchor="e" if key in _COLS_MONETARIAS else "w")
        tree_tot.tag_configure("totrow", foreground="#e2e8f0",
                               background="#071120", font=("Consolas", 9, "bold"))
        tree_tot.insert("", "end", iid="_tot", values=["" for _ in cols], tags=("totrow",))
        tree_tot.grid(row=1, column=0, sticky="ew")
        hsb.grid(row=2, column=0, sticky="ew")

        for key, label, width in cols:
            anc = "e" if key in _COLS_MONETARIAS else "w"
            tree.heading(key, text=label,
                         command=lambda k=key, w=which: _sort_by(k, w))
            tree.column(key, width=width, minwidth=36, anchor=anc)
        tree.tag_configure("deducible", foreground="#4ade80", background="#041a0d")
        tree.tag_configure("no_ded",    foreground="#fca5a5", background="#200808")
        tree.tag_configure("revision",  foreground="#fcd34d", background="#180f00")
        tree.tag_configure("por_def",   foreground="#93c5fd", background=_PANEL)
        tree.tag_configure("ded_pers",  foreground="#c4b5fd", background=_PANEL)
        tree.tag_configure("neutro",    foreground=_FG,       background=_PANEL)
        return tree, tree_tot

    tab_e = tk.Frame(nb, bg=_BG)
    tab_e.rowconfigure(0, weight=1); tab_e.columnconfigure(0, weight=1)
    nb.add(tab_e, text="  📤  Emitidos  ")
    tree_emit, tree_emit_tot = _make_tree(tab_e, _COLS_EMIT, "emit")

    tab_r = tk.Frame(nb, bg=_BG)
    tab_r.rowconfigure(0, weight=1); tab_r.columnconfigure(0, weight=1)
    nb.add(tab_r, text="  📥  Recibidos  ")
    tree_rec, tree_rec_tot = _make_tree(tab_r, _COLS_REC, "rec")

    # ── Tab BASE ISR — columnas fijas (sin pivot de meses) ───────────────────
    _ISR_COLS = [
        ("RFC",           "RFC",                130),
        ("NOMBRE",        "Nombre",             200),
        ("DEDUCIBILIDAD", "Deducibilidad",       115),
        ("TIPO_DED",      "Tipo — Deducib.",     160),
        ("RÉGIMEN",       "Régimen",             160),
        ("MÉTODO",        "Método / F. Pago",   130),
        ("FORMA_PAGO",    "Forma de Pago",        90),
        ("XMLS",          "No. XMLs",             60),
        ("BASE_ISR",      "Base ISR",            110),
        ("COBRADO",       "Cobrado/Pagado",      110),
        ("RET_ISR",       "Ret. ISR",             90),
        ("RET_IVA",       "Ret. IVA",             90),
    ]
    _ISR_MON_SET = {"BASE_ISR", "COBRADO", "RET_ISR", "RET_IVA"}

    tab_isr = tk.Frame(nb, bg=_BG)
    tab_isr.rowconfigure(0, weight=1); tab_isr.columnconfigure(0, weight=1)
    nb.add(tab_isr, text="  📈  BASE ISR  ")
    nb_isr = ttk.Notebook(tab_isr); nb_isr.grid(row=0, column=0, sticky="nsew")

    tab_isr_e = tk.Frame(nb_isr, bg=_BG)
    tab_isr_e.rowconfigure(0, weight=1); tab_isr_e.columnconfigure(0, weight=1)
    nb_isr.add(tab_isr_e, text="  📤  Emitidos  ")
    tree_isr_e, tree_isr_e_tot = _make_tree(tab_isr_e, _ISR_COLS, "isr_e")

    tab_isr_r = tk.Frame(nb_isr, bg=_BG)
    tab_isr_r.rowconfigure(0, weight=1); tab_isr_r.columnconfigure(0, weight=1)
    nb_isr.add(tab_isr_r, text="  📥  Recibidos  ")
    tree_isr_r, tree_isr_r_tot = _make_tree(tab_isr_r, _ISR_COLS, "isr_r")

    # ── Tab IVA / Bases — sub-notebook Emitidos / Recibidos ──────────────────
    _IVA_MON_KEYS = ["BASE_16","IVA_16","BASE_08","IVA_08","BASE_00",
                     "NO_OBJ","EXENTA","RET_IVA","RET_ISR","COBRADO"]
    _IVA_MON_LABELS = ["Base 16%","IVA 16%","Base 8%","IVA 8%","Base 0%",
                       "No Objeto","Exenta","Ret. IVA","Ret. ISR","Cobrado/Pagado"]
    _IVA_ID_KEYS = [
        ("RFC",        "RFC",                130),
        ("NOMBRE",     "Nombre",             200),
        ("TIPO_DED",   "Tipo — Deducib.",    160),
        ("RÉGIMEN",    "Régimen",            160),
        ("MÉTODO",     "Método / Forma",     130),
        ("FORMA_PAGO", "Forma de Pago",       90),
        ("OBJ_IMP",    "Obj Imp",             70),
        ("XMLS",       "No. XMLs",            55),
    ]
    _IVA_COLS_SINGLE = list(_IVA_ID_KEYS) + [
        (k, lbl, 95) for k, lbl in zip(_IVA_MON_KEYS, _IVA_MON_LABELS)
    ]
    _IVA_MON_SET = set(_IVA_MON_KEYS)

    tab_iva = tk.Frame(nb, bg=_BG)
    tab_iva.rowconfigure(0, weight=1); tab_iva.columnconfigure(0, weight=1)
    nb.add(tab_iva, text="  📊  IVA / Bases  ")
    nb_iva = ttk.Notebook(tab_iva); nb_iva.grid(row=0, column=0, sticky="nsew")

    tab_iva_e = tk.Frame(nb_iva, bg=_BG)
    tab_iva_e.rowconfigure(0, weight=1); tab_iva_e.columnconfigure(0, weight=1)
    nb_iva.add(tab_iva_e, text="  📤  Emitidos  ")
    tree_iva_e, tree_iva_e_tot = _make_tree(tab_iva_e, _IVA_COLS_SINGLE, "iva_e")

    tab_iva_r = tk.Frame(nb_iva, bg=_BG)
    tab_iva_r.rowconfigure(0, weight=1); tab_iva_r.columnconfigure(0, weight=1)
    nb_iva.add(tab_iva_r, text="  📥  Recibidos  ")
    tree_iva_r, tree_iva_r_tot = _make_tree(tab_iva_r, _IVA_COLS_SINGLE, "iva_r")

    # ── Footer con sumas ──────────────────────────────────────────────────────
    # ── Footer ────────────────────────────────────────────────────────────────
    tk.Frame(root, bg=_LINE, height=1).grid(row=6, column=0, sticky='new')
    foot = tk.Frame(root, bg=_CARD, padx=14, pady=6)
    foot.grid(row=6, column=0, sticky="ew"); foot.columnconfigure(4, weight=1)
    # Mini-card emitidos
    _fec = tk.Frame(foot, bg=_BDR, padx=10, pady=3)
    _fec.grid(row=0, column=0, sticky="w", padx=(0, 10))
    tk.Frame(_fec, bg=_C_EMI, width=3).pack(side='left', fill='y')
    _fei = tk.Frame(_fec, bg=_BDR); _fei.pack(side='left', padx=(6, 0))
    tk.Label(_fei, text="EMITIDOS", bg=_BDR, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    lbl_e_cnt = tk.Label(_fei, text="—",
                         font=("Consolas", 9, "bold"), bg=_BDR, fg=_C_EMI)
    lbl_e_cnt.pack(anchor='w')
    lbl_e_sum = tk.Label(foot, text="",
                         font=("Segoe UI", 8), bg=_CARD, fg=_C_EMI)
    lbl_e_sum.grid(row=0, column=1, sticky="w", padx=(0, 18))
    # Mini-card recibidos
    _frc = tk.Frame(foot, bg=_BDR, padx=10, pady=3)
    _frc.grid(row=0, column=2, sticky="w", padx=(0, 10))
    tk.Frame(_frc, bg=_C_REC, width=3).pack(side='left', fill='y')
    _fri = tk.Frame(_frc, bg=_BDR); _fri.pack(side='left', padx=(6, 0))
    tk.Label(_fri, text="RECIBIDOS", bg=_BDR, fg=_FG3,
             font=("Segoe UI", 6, "bold")).pack(anchor='w')
    lbl_r_cnt = tk.Label(_fri, text="—",
                         font=("Consolas", 9, "bold"), bg=_BDR, fg=_C_REC)
    lbl_r_cnt.pack(anchor='w')
    lbl_r_sum = tk.Label(foot, text="",
                         font=("Segoe UI", 8), bg=_CARD, fg=_C_REC)
    lbl_r_sum.grid(row=0, column=3, sticky="w", padx=(0, 18))
    lbl_sel = tk.Label(foot, text="", font=("Segoe UI", 8), bg=_CARD, fg=_FG2)
    lbl_sel.grid(row=0, column=4, sticky="w")
    tk.Label(foot, text="⌨ Doble clic → detalle  |  Filtros en tiempo real",
             font=("Segoe UI", 7), bg=_CARD, fg=_FG3, anchor="e"
             ).grid(row=0, column=5, sticky="e")

    # ── Barra progreso ────────────────────────────────────────────────────────
    pb_frame = tk.Frame(root, bg=_CARD)
    pb_frame.grid(row=7, column=0, sticky="ew")
    tk.Frame(pb_frame, bg=_LINE, height=1).pack(fill='x')
    pb_inner = tk.Frame(pb_frame, bg=_CARD, pady=4)
    pb_inner.pack(fill='x')
    pb_lbl = tk.Label(pb_inner, text="", font=("Segoe UI", 7, "bold"),
                      bg=_CARD, fg=_TEAL, padx=12, anchor="w")
    pb_lbl.pack(side="left")
    pb = ttk.Progressbar(pb_inner, mode="indeterminate")
    pb.pack(fill="x", side="left", expand=True, padx=(4, 12), ipady=2)
    pb_frame.grid_remove()

    # ─────────────────────────────────────────────────────────────────────────
    # Lógica de datos
    # ─────────────────────────────────────────────────────────────────────────

    _sort_state = {}; _sort_rev = {}
    _tree_filas_c = {}   # tree_widget → lista actualmente mostrada en el consolidado
    import pandas as _pd

    def _on_tab_changed(event=None):
        """Poblar tabs ISR/IVA solo cuando el usuario las activa (lazy rendering).
        Evita congelar la UI al filtrar mientras se está en Emitidos/Recibidos."""
        try:
            tab_id   = nb.select()
            tab_name = nb.tab(tab_id, "text").strip() if tab_id else ""
            fe = _state.get("filas_vis_emit") or _state.get("filas_emit", [])
            fr = _state.get("filas_vis_rec")  or _state.get("filas_rec",  [])
            if "ISR" in tab_name and _tab_dirty.get("isr"):
                _poblar_isr(fe, fr)
                _tab_dirty["isr"] = False
            elif "IVA" in tab_name and _tab_dirty.get("iva"):
                _poblar_iva(fe, fr)
                _tab_dirty["iva"] = False
        except Exception:
            pass

    nb.bind("<<NotebookTabChanged>>", _on_tab_changed)

    def _df_a_filas(df):
        if df is None or df.empty: return []
        df2 = df.copy()
        for col in _COLS_MONETARIAS:
            if col in df2.columns:
                df2[col] = _pd.to_numeric(df2[col], errors="coerce").fillna(0.0)
        return df2.to_dict(orient="records")

    def _poblar(tree, filas, cols, tree_tot=None):
        _tree_filas_c[tree] = filas   # guardar lista completa para filtros / export
        tree.delete(*tree.get_children())
        keys = [c[0] for c in cols]

        # Las filas ya vienen agrupadas por UUID (_agrupar_para_visor), una fila = un XML.
        # No se necesita deduplicar por _idx_concepto: sumar directo todos los campos monetarios.
        sumas = {k: 0.0 for k in keys if k in _COLS_MONETARIAS}
        for d in filas:
            for k in sumas:
                try: sumas[k] += float(d.get(k) or 0)
                except: pass

        filas_vis_c = filas[:5_000]
        for i, d in enumerate(filas_vis_c):
            vals = []
            for k in keys:
                v = d.get(k, "")
                if k in _COLS_MONETARIAS:
                    try: v = f"${float(v or 0):>12,.2f}"
                    except: v = str(v)
                else:
                    s = str(v or "")
                    v = s[:55] + "…" if len(s) > 55 else s
                vals.append(v)
            tag = _color_ded(str(d.get("ESTADO_DEDUCIBILIDAD", "")))
            tree.insert("", "end", iid=str(i), values=vals, tags=(tag,))
        if len(filas) > 5_000:
            resto_c = len(filas) - 5_000
            tree.insert("", "end", iid="__mas", tags=("alt",),
                        values=[f"… {resto_c:,} filas más — exporta a Excel para ver todo"] + [""]*(len(keys)-1))
        if tree_tot:
            tot_vals = []
            for k in keys:
                if k in _COLS_MONETARIAS:
                    tot_vals.append(f"${sumas.get(k,0):>12,.2f}")
                elif k == keys[0]:
                    tot_vals.append(f"▶ TOTALES ({len(filas):,} XMLs)")
                else:
                    tot_vals.append("")
            tree_tot.item("_tot", values=tot_vals)

    _ISR_MON = {"BASE_ISR","COBRADO","RET_ISR","RET_IVA"}
    _IVA_MON_SET_LOCAL = {f"E_{k}" for k in _IVA_MON_KEYS} | {f"R_{k}" for k in _IVA_MON_KEYS}

    def _extraer_isr(d, tipo):
        """Extrae valores ISR de un registro; retorna dict clave→float.
        Usa campos _P (cobrado/REP) con fallback a _M (madre) para facturas PUE."""
        def _p(col_p, col_m): return float(d.get(col_p) or d.get(col_m) or 0)
        return {
            "BASE_ISR": _p("BASE_ISR",    "BASE_ISR_M"),
            "COBRADO":  float(d.get("MONTO_TOTAL_PAGADO") or d.get("TOTAL_FACTURA_MADRE") or 0),
            "RET_ISR":  _p("ISR_RET_P",   "ISR_RET_MADRE"),
            "RET_IVA":  _p("IVA_RET_P",   "IVA_RET_MADRE"),
        }

    def _extraer_iva(d, tipo):
        """Extrae valores IVA de un registro; retorna dict clave→float.
        Usa campos _P (cobrado/REP) con fallback a _M (madre) para facturas PUE."""
        def _p(col_p, col_m): return float(d.get(col_p) or d.get(col_m) or 0)
        return {
            "BASE_16": _p("B16_P",        "BASE_16_M"),
            "IVA_16":  _p("I16_P",        "IVA_16_M"),
            "BASE_08": _p("B08_P",        "BASE_08_M"),
            "IVA_08":  _p("I08_P",        "IVA_08_M"),
            "BASE_00": _p("B00_P",        "BASE_00_M"),
            "NO_OBJ":  _p("B_NO_OBJ_P",  "BASE_NO_OBJETO_M"),
            "EXENTA":  _p("B_EXENTO_P",   "BASE_EXENTA_M"),
            "RET_IVA": _p("IVA_RET_P",    "IVA_RET_MADRE"),
            "RET_ISR": _p("ISR_RET_P",    "ISR_RET_MADRE"),
            "COBRADO": float(d.get("MONTO_TOTAL_PAGADO") or d.get("TOTAL_FACTURA_MADRE") or 0),
        }

    def _id_isr(d, tipo):
        """Clave de agrupación para ISR (6 campos)."""
        rfc  = str(d.get("MADRE_RFC_E","") if tipo=="Emitidos" else d.get("MADRE_RFC_R",""))
        nom  = str(d.get("MADRE_NOM_E","") if tipo=="Emitidos" else d.get("MADRE_NOM_R",""))
        ded  = str(d.get("ESTADO_DEDUCIBILIDAD",""))
        reg  = str(d.get("DESC_REGIMEN_E","") or d.get("MADRE_REG_E","") or d.get("MADRE_REG_R",""))
        met  = str(d.get("MADRE_METODO","") or d.get("FORMA_PAGO",""))
        forma= str(d.get("FORMA_PAGO","") or "")
        return (rfc, nom[:50], ded, f"{tipo} — {ded}", reg[:40], met[:30], forma[:25])

    def _id_iva(d, tipo):
        """Clave de agrupación para IVA (6 campos)."""
        rfc  = str(d.get("MADRE_RFC_E","") if tipo=="Emitidos" else d.get("MADRE_RFC_R",""))
        nom  = str(d.get("MADRE_NOM_E","") if tipo=="Emitidos" else d.get("MADRE_NOM_R",""))
        ded  = str(d.get("ESTADO_DEDUCIBILIDAD",""))
        reg  = str(d.get("DESC_REGIMEN_E","") or d.get("MADRE_REG_E","") or d.get("MADRE_REG_R",""))
        met  = str(d.get("MADRE_METODO","") or d.get("FORMA_PAGO",""))
        forma= str(d.get("FORMA_PAGO","") or "")
        obj  = str(d.get("OBJETO_IMP_MADRE","") or "")
        return (rfc, nom[:50], f"{tipo} — {ded}", reg[:40], met[:30], forma[:25], obj[:20])

    def _poblar_isr_one(tree, tree_tot, filas, tipo):
        """ISR para UN tipo — tabla simple agrupada por RFC+Ded+Régimen+Método.
        Campos _P se suman directo (ya deduplicados). Campos _M se deduplicar por UUID+REP+concepto."""
        agg = {}
        uuids_m_vistos_isr = {}  # key_agg → set de (uuid_madre, uuid_rep, idx_concepto)
        for d in filas:
            key = _id_isr(d, tipo)
            if key not in agg:
                agg[key] = {"XMLS": 0, "BASE_ISR": 0.0, "COBRADO": 0.0,
                            "RET_ISR": 0.0, "RET_IVA": 0.0}
                uuids_m_vistos_isr[key] = set()
            agg[key]["XMLS"] += 1
            # FIX V43: incluir _idx_concepto para sumar todos los conceptos de la factura
            uuid_key = (str(d.get("MADRE_UUID","")), str(d.get("REP_UUID","")),
                        str(d.get("_idx_concepto", 0)))
            es_nueva = uuid_key not in uuids_m_vistos_isr[key]
            uuids_m_vistos_isr[key].add(uuid_key)
            # Todos los campos solo en la primera fila del par UUID+REP+concepto para evitar duplicar
            if es_nueva:
                def _p(cp, cm): return float(d.get(cp) or d.get(cm) or 0)
                agg[key]["COBRADO"]  += float(d.get("MONTO_TOTAL_PAGADO") or d.get("TOTAL_FACTURA_MADRE") or 0)
                agg[key]["BASE_ISR"] += _p("BASE_ISR", "BASE_ISR_M")
                agg[key]["RET_ISR"]  += _p("ISR_RET_P", "ISR_RET_MADRE")
                agg[key]["RET_IVA"]  += _p("IVA_RET_P", "IVA_RET_MADRE")

        tree.delete(*tree.get_children())
        sumas = {"BASE_ISR": 0.0, "COBRADO": 0.0, "RET_ISR": 0.0, "RET_IVA": 0.0}
        tot_xmls = 0
        for i, (key, vals) in enumerate(sorted(agg.items())):
            rfc, nom, ded, tipo_ded, reg, met, forma = key
            xmls = vals["XMLS"]
            row = [rfc, nom, ded, tipo_ded, reg, met, forma, xmls]
            for k in ("BASE_ISR", "COBRADO", "RET_ISR", "RET_IVA"):
                v = vals.get(k, 0.0); sumas[k] += v
                row.append(f"${v:>12,.2f}" if v else "")
            tree.insert("", "end", iid=str(i), values=row,
                        tags=(_color_ded(ded),))
            tot_xmls += xmls

        n_id = 8  # 7 campos ID + XMLS
        tot_row = ["▶ TOTALES"] + [""] * (n_id - 2) + [tot_xmls]
        for k in ("BASE_ISR", "COBRADO", "RET_ISR", "RET_IVA"):
            tot_row.append(f"${sumas[k]:>12,.2f}" if sumas[k] else "")
        tree_tot.item("_tot", values=tot_row)

    def _poblar_isr(fe, fr):
        _poblar_isr_one(tree_isr_e, tree_isr_e_tot, fe, "Emitidos")
        _poblar_isr_one(tree_isr_r, tree_isr_r_tot, fr, "Recibidos")

    def _poblar_iva_one(tree, tree_tot, filas, tipo):
        """IVA para UN tipo — agrupado por RFC+Ded+Régimen+Método+Obj.
        Campos _P se suman directo (ya deduplicados). Campos _M se deduplicar por UUID+REP+concepto."""
        agg = {}
        uuids_m_vistos_iva = {}  # key_agg → set de (uuid_madre, uuid_rep, idx_concepto)
        for d in filas:
            key = _id_iva(d, tipo)
            if key not in agg:
                agg[key] = {"XMLS": 0, **{k: 0.0 for k in _IVA_MON_KEYS}}
                uuids_m_vistos_iva[key] = set()
            agg[key]["XMLS"] += 1
            # FIX V43: incluir _idx_concepto para sumar todos los conceptos de la factura
            uuid_key = (str(d.get("MADRE_UUID","")), str(d.get("REP_UUID","")),
                        str(d.get("_idx_concepto", 0)))
            es_nueva = uuid_key not in uuids_m_vistos_iva[key]
            uuids_m_vistos_iva[key].add(uuid_key)
            def _p(cp, cm): return float(d.get(cp) or d.get(cm) or 0)
            # Todos los campos solo en la primera fila del par UUID+REP+concepto para evitar duplicar
            if es_nueva:
                agg[key]["COBRADO"] += float(d.get("MONTO_TOTAL_PAGADO") or d.get("TOTAL_FACTURA_MADRE") or 0)
                agg[key]["BASE_16"] += _p("B16_P",       "BASE_16_M")
                agg[key]["IVA_16"]  += _p("I16_P",       "IVA_16_M")
                agg[key]["BASE_08"] += _p("B08_P",       "BASE_08_M")
                agg[key]["IVA_08"]  += _p("I08_P",       "IVA_08_M")
                agg[key]["BASE_00"] += _p("B00_P",       "BASE_00_M")
                agg[key]["NO_OBJ"]  += _p("B_NO_OBJ_P", "BASE_NO_OBJETO_M")
                agg[key]["EXENTA"]  += _p("B_EXENTO_P",  "BASE_EXENTA_M")
                agg[key]["RET_IVA"] += _p("IVA_RET_P",   "IVA_RET_MADRE")
                agg[key]["RET_ISR"] += _p("ISR_RET_P",   "ISR_RET_MADRE")

        tree.delete(*tree.get_children())
        sumas = {k: 0.0 for k in _IVA_MON_KEYS}; tot_xmls = 0
        for i, (key, vals) in enumerate(sorted(agg.items())):
            rfc, nom, tipo_ded, reg, met, forma, obj = key
            xmls = vals["XMLS"]
            row = [rfc, nom, tipo_ded, reg, met, forma, obj, xmls]
            for k in _IVA_MON_KEYS:
                v = vals.get(k, 0.0); sumas[k] += v
                row.append(f"${v:>12,.2f}" if v else "")
            # Extraer deducibilidad de tipo_ded ("Tipo — DEDUCIBILIDAD")
            ded = tipo_ded.split(" — ")[-1] if " — " in tipo_ded else tipo_ded
            tree.insert("", "end", iid=str(i), values=row, tags=(_color_ded(ded),))
            tot_xmls += xmls

        n_id = len(_IVA_ID_KEYS)  # 8 columnas
        tot_row = ["▶ TOTALES"] + [""] * (n_id - 2) + [tot_xmls]
        for k in _IVA_MON_KEYS:
            tot_row.append(f"${sumas[k]:>12,.2f}" if sumas[k] else "")
        tree_tot.item("_tot", values=tot_row)

    def _poblar_iva(fe, fr):
        _poblar_iva_one(tree_iva_e, tree_iva_e_tot, fe, "Emitidos")
        _poblar_iva_one(tree_iva_r, tree_iva_r_tot, fr, "Recibidos")

    def _refiltrar(*_):
        busq     = busq_var.get().upper().strip()
        f_mm     = filtro_mes_m.get()
        f_mc     = filtro_mes_c.get()
        f_ae_c   = filtro_anio_emi_c.get()
        f_ac_c   = filtro_anio_cob_c.get()
        f_ded_c_set   = _get_ded_c_set()        # set vacío = Todos
        excl_set      = _get_excl_c()
        excl_rfc_set  = {r.upper() for r in _get_excl_rfc_c_set()}
        f_rfc_c_set   = _get_rfc_c_set()        # set vacío = Todos
        f_reg_c_set   = _get_reg_c_set()         # set vacío = Todos
        f_forma_c_set = _get_forma_c_set()       # set vacío = Todos
        f_met_cob_c_set = _get_met_cob_c_set()   # set vacío = Todos
        f_edo_flu_c_set = _get_edo_flu_c_set()   # set vacío = Todos
        excl_forma_set = _get_excl_forma_c_set()

        def _filt(filas, lado):
            out = []
            for d in filas:
                es_huerfano = str(d.get("ESTADO_FLUJO", "")).upper() in ("HUÉRFANO", "HUERFANO")
                if f_mm != "Todos":
                    mm = _normalizar_anio_mes(str(d.get("MADRE_AÑO_MES") or d.get("MADRE_EMISION") or ""))
                    # FIX: huérfanos no tienen MADRE_AÑO_MES — usar fecha de cobro como proxy
                    if not mm and es_huerfano:
                        mm = _normalizar_anio_mes(d.get("AÑO_MES_COBRO", "") or "")
                    if not mm or mm != f_mm: continue
                if f_mc != "Todos" and _normalizar_anio_mes(d.get("AÑO_MES_COBRO","")) != f_mc: continue
                if f_ae_c != "Todos":
                    ae = _normalizar_anio_mes(str(d.get("MADRE_AÑO_MES") or d.get("MADRE_EMISION") or ""))[:4]
                    # FIX: huérfanos no tienen MADRE_AÑO_MES — usar año de cobro como proxy
                    if not ae and es_huerfano:
                        ae = _normalizar_anio_mes(d.get("AÑO_MES_COBRO", "") or "")[:4]
                    if ae != f_ae_c: continue
                if f_ac_c != "Todos":
                    ac = _normalizar_anio_mes(d.get("AÑO_MES_COBRO",""))[:4]
                    if not ac or ac != f_ac_c: continue
                if f_ded_c_set:
                    ed = str(d.get("ESTADO_DEDUCIBILIDAD","")).strip().upper()
                    if not any(opt.strip().upper() == ed for opt in f_ded_c_set): continue
                if excl_set:
                    ed = str(d.get("ESTADO_DEDUCIBILIDAD","")).strip().upper()
                    if any(ex.strip().upper() == ed for ex in excl_set): continue
                # Inclusión RFC (propio)
                if f_rfc_c_set:
                    rfc_propio = str(d.get("MADRE_RFC_E" if lado=="emit" else "MADRE_RFC_R","")).upper()
                    if rfc_propio not in f_rfc_c_set: continue
                # Exclusión RFC (contraparte)
                if excl_rfc_set:
                    rfc_contra = str(d.get("MADRE_RFC_R" if lado=="emit" else "MADRE_RFC_E","")).upper()
                    if rfc_contra in excl_rfc_set: continue
                if f_reg_c_set:
                    if lado == "emit":
                        reg_val = str(d.get("DESC_REGIMEN_E","") or d.get("MADRE_REG_E","")).upper()
                    else:
                        reg_val = str(d.get("DESC_REGIMEN_E","") or d.get("MADRE_REG_R","") or d.get("MADRE_REG_E","")).upper()
                    if not any(r.strip().upper() in reg_val for r in f_reg_c_set): continue
                # Filtro forma de pago (inclusión multi-select)
                if f_forma_c_set:
                    forma_val = str(d.get("FORMA_PAGO","") or "").strip()
                    if forma_val not in f_forma_c_set: continue
                # Filtro exclusión forma de pago
                if excl_forma_set:
                    forma_val = str(d.get("FORMA_PAGO","") or "").strip()
                    if forma_val in excl_forma_set: continue
                if f_met_cob_c_set:
                    mc_val = str(d.get("METODO_COBRO","") or "").strip().upper()
                    if not any(m.strip().upper() == mc_val for m in f_met_cob_c_set): continue
                if f_edo_flu_c_set:
                    edo_val = str(d.get("ESTADO_FLUJO","") or "").strip().upper()
                    if not any(e.strip().upper() == edo_val for e in f_edo_flu_c_set): continue
                if busq:
                    h = " ".join(str(d.get(k,"")) for k in (
                        "MADRE_RFC_E","MADRE_NOM_E","MADRE_RFC_R","MADRE_NOM_R",
                        "MADRE_UUID","ESTADO_DEDUCIBILIDAD","MATERIALIDAD_SAT","DESCRIPCION"
                    )).upper()
                    if busq not in h: continue
                out.append(d)
            return out

        fe = _filt(_state["filas_emit"], "emit")
        fr = _filt(_state["filas_rec"],  "rec")
        # Guardar snapshot filtrado para que Exportar/Generar use exactamente lo visible
        _state["filas_vis_emit"] = fe
        _state["filas_vis_rec"]  = fr

        # ── Lazy rendering — solo poblar la tab actualmente visible ──────────
        # _poblar_isr y _poblar_iva son O(n) puro en Python sobre miles de filas;
        # ejecutarlos en cada filtro/teclado congela la UI si el usuario está en
        # Emitidos o Recibidos.  Se marcan como dirty y se renderizan solo al
        # navegar a esa tab (ver bind <<NotebookTabChanged>> más abajo).
        _tab_dirty["isr"] = True
        _tab_dirty["iva"] = True

        tab_id   = nb.select()
        tab_name = nb.tab(tab_id, "text").strip() if tab_id else ""

        _poblar(tree_emit, fe, _COLS_EMIT, tree_emit_tot)
        _poblar(tree_rec,  fr, _COLS_REC,  tree_rec_tot)

        # Poblar ISR/IVA inmediatamente solo si ya estamos en esa tab
        if "ISR" in tab_name:
            _poblar_isr(fe, fr)
            _tab_dirty["isr"] = False
        elif "IVA" in tab_name:
            _poblar_iva(fe, fr)
            _tab_dirty["iva"] = False

        _actualizar_footer(fe, fr)
        _actualizar_barra_totales_c(fe, fr)

    def _actualizar_footer(emit, rec):
        def _s(lst, col_p, col_m=None):
            """Suma col_p directo; col_m deduplicando por UUID+REP+concepto."""
            t = 0.0
            uuids = set()
            for d in lst:
                try:
                    vp = float(d.get(col_p) or 0)
                    if col_m:
                        # FIX V43: incluir _idx_concepto para que cada concepto aporte su
                        # porción a los campos _M (factura multi-concepto = total real).
                        uuid_key = (str(d.get("MADRE_UUID","")), str(d.get("REP_UUID","")),
                                    str(d.get("_idx_concepto", 0)))
                        if uuid_key not in uuids:
                            t += float(d.get(col_m) or 0)
                            uuids.add(uuid_key)
                    else:
                        t += vp
                except: pass
            return t
        cobrado_e  = _s(emit, "MONTO_TOTAL_PAGADO")
        base_isr_e = _s(emit, "BASE_ISR",  "BASE_ISR_M")
        cobrado_r  = _s(rec,  "MONTO_TOTAL_PAGADO")
        base_isr_r = _s(rec,  "BASE_ISR",  "BASE_ISR_M")
        lbl_e_cnt.config(text=f"📤 Emitidos: {len(emit):,}")
        lbl_e_sum.config(text=f"Total: ${cobrado_e:,.2f}  |  Base ISR: ${base_isr_e:,.2f}")
        lbl_r_cnt.config(text=f"📥 Recibidos: {len(rec):,}")
        lbl_r_sum.config(text=f"Total: ${cobrado_r:,.2f}  |  Base ISR: ${base_isr_r:,.2f}")

    def _sort_by(col, which):
        if which == "emit":
            # Ordenar la lista visible (filtrada), no la lista completa original
            filas = _tree_filas_c.get(tree_emit) or _state["filas_emit"]
            tree, cols, ttot = tree_emit, _COLS_EMIT, tree_emit_tot
        elif which == "rec":
            filas = _tree_filas_c.get(tree_rec) or _state["filas_rec"]
            tree, cols, ttot = tree_rec, _COLS_REC, tree_rec_tot
        else: return
        rev = not _sort_rev.get(which, False) if _sort_state.get(which) == col else False
        _sort_state[which] = col; _sort_rev[which] = rev
        def _k(d):
            v = d.get(col, "")
            if col in _COLS_MONETARIAS:
                try: return float(v or 0)
                except: return 0.0
            return str(v or "").lower()
        _poblar(tree, sorted(filas, key=_k, reverse=rev), cols, ttot)

    def _on_sel(event):
        tree = event.widget; sel = tree.selection()
        if not sel: lbl_sel.config(text=""); return
        filas = _tree_filas_c.get(tree, [])
        tot = 0.0
        for i in sel:
            if i.isdigit() and int(i) < len(filas):
                try: tot += float(filas[int(i)].get("TOTAL_FACTURA_MADRE", 0) or 0)
                except: pass
        lbl_sel.config(text=f"Selec.: {len(sel)}  |  ${tot:,.2f}")

    def _on_dbl(event):
        tree = event.widget; sel = tree.selection()
        if not sel: return
        filas = _tree_filas_c.get(tree, [])
        try:
            d = filas[int(sel[0])]
            top = tk.Toplevel(root)
            top.title(f"Detalle — {str(d.get('MADRE_UUID',''))[:8]}…")
            top.configure(bg=_BG); top.resizable(True, True)
            W2, H2 = 640, 680
            top.geometry(f"{W2}x{H2}+{(root.winfo_screenwidth()-W2)//2}+{(root.winfo_screenheight()-H2)//2}")
            top.grab_set()
            cv2 = tk.Canvas(top, bg=_BG, highlightthickness=0)
            sb2 = ttk.Scrollbar(top, orient="vertical", command=cv2.yview)
            cv2.configure(yscrollcommand=sb2.set)
            sb2.pack(side="right", fill="y"); cv2.pack(side="left", fill="both", expand=True)
            inn = tk.Frame(cv2, bg=_BG, padx=12, pady=6)
            wid2 = cv2.create_window((0,0), window=inn, anchor="nw")
            cv2.bind("<Configure>", lambda e: cv2.itemconfig(wid2, width=e.width))
            inn.bind("<Configure>", lambda e: cv2.configure(scrollregion=cv2.bbox("all")))
            for k, v in sorted(d.items()):
                if k.startswith("_"): continue
                f2 = tk.Frame(inn, bg=_PANEL); f2.pack(fill="x", pady=1)
                tk.Label(f2, text=str(k)[:28], width=28, anchor="e",
                         font=("Segoe UI", 8), bg=_PANEL, fg=_FG2).pack(side="left", padx=(6, 6))
                tk.Label(f2, text=str(v or "—"), anchor="w",
                         font=("Consolas", 8), bg=_PANEL, fg=_FG,
                         wraplength=360, justify="left").pack(side="left", padx=(0, 6), pady=2)
            tk.Button(top, text="✖  Cerrar", command=top.destroy,
                      bg=_CARD, fg=_FG, font=("Segoe UI", 9), relief="flat",
                      activebackground=_LINE, cursor="hand2",
                      padx=18, pady=6).pack(pady=8)
        except (IndexError, ValueError): pass

    tree_emit.bind("<Double-1>", _on_dbl)
    tree_rec.bind("<Double-1>",  _on_dbl)
    tree_emit.bind("<<TreeviewSelect>>", _on_sel)
    tree_rec.bind("<<TreeviewSelect>>",  _on_sel)

    # ─────────────────────────────────────────────────────────────────────────
    # Lógica de carpeta y carga de datos
    # ─────────────────────────────────────────────────────────────────────────

    def _abrir_carpeta():
        d = filedialog.askdirectory(title="Carpeta con los Excel de auditoría")
        if not d: return
        _state["carpeta"] = d
        carpeta_var.set(d)
        lbl_carpeta.config(text=f"  {d}")
        _cargar_datos_carpeta(d)
        _guardar_cfg()

    def _cargar_datos_carpeta(carpeta):
        ini = anio_ini_v.get(); fin = anio_fin_v.get()
        if ini > fin:
            messagebox.showerror("Rango inválido", f"Año ini ({ini}) > año fin ({fin})"); return
        anios = [str(a) for a in range(ini, fin + 1)]
        lbl_estado.config(text="Cargando Excel…", fg=_C_WRN)
        pb_frame.grid(); pb.configure(mode="indeterminate"); pb.start(12)
        btn_gen.configure(state="disabled")
        txt_con.configure(state="normal"); txt_con.delete("1.0", tk.END)
        txt_con.configure(state="disabled")

        def _run():
            _orig = sys.stdout
            class _W(io.TextIOBase):
                _b = ""
                def write(self, t):
                    if not t: return 0
                    self._b += t
                    while "\n" in self._b or "\r" in self._b:
                        for sep in ("\n", "\r"):
                            i = self._b.find(sep)
                            if i == -1: continue
                            _q.put(("log", self._b[:i])); self._b = self._b[i+1:]
                            break
                    return len(t)
                def flush(self): pass
            sys.stdout = _W()
            try:
                datos = cargar(carpeta, anios if anios else None)
                _q.put(("datos_ok", datos))
            except Exception:
                import traceback as _tb
                _q.put(("datos_err", _tb.format_exc()))
            finally:
                sys.stdout = _orig

        threading.Thread(target=_run, daemon=True).start()

    def _guardar_cfg():
        _cfg_save({
            "carpeta":  _state["carpeta"],
            "anio_ini": anio_ini_v.get(),
            "anio_fin": anio_fin_v.get(),
        })

    def _abrir_excel():
        p = _state.get("excel_path", "")
        if not p: return
        try:
            if sys.platform == "win32": os.startfile(p)
        except Exception as ex:
            messagebox.showinfo("Excel", f"Ruta:\n{p}\n\n{ex}")

    def _generar():
        carpeta = _state["carpeta"]
        ini = anio_ini_v.get(); fin = anio_fin_v.get()
        anios = [str(a) for a in range(ini, fin + 1)]

        # Usar datos VISIBLES (filtrados); si no hay filtro activo, usar todos los cargados
        fe = _state.get("filas_vis_emit") or _state.get("filas_emit", [])
        fr = _state.get("filas_vis_rec")  or _state.get("filas_rec",  [])

        if not fe and not fr:
            messagebox.showwarning("Sin datos",
                "No hay datos cargados para generar el consolidado.\n"
                "Carga primero una carpeta de reportes.")
            return

        import pandas as _pd
        datos_filtrados = {}
        if fe: datos_filtrados["Emitidos"]  = _pd.DataFrame(fe)
        if fr: datos_filtrados["Recibidos"] = _pd.DataFrame(fr)
        n_vis = len(fe) + len(fr)

        dest = filedialog.askdirectory(title="Carpeta donde guardar el Consolidado")
        if not dest: return
        btn_gen.configure(state="disabled"); btn_excel.configure(state="disabled")
        lbl_estado.config(text=f"Generando Excel ({n_vis:,} registros visibles)…", fg=_C_WRN)
        pb_frame.grid(); pb.configure(mode="indeterminate"); pb.start(12)
        _poll_running[0] = True

        # Snapshot de datos filtrados para el hilo
        datos_snap = datos_filtrados

        def _run():
            _orig = sys.stdout
            class _W(io.TextIOBase):
                _b = ""
                def write(self, t):
                    if not t: return 0
                    self._b += t
                    while "\n" in self._b or "\r" in self._b:
                        for sep in ("\n", "\r"):
                            i = self._b.find(sep)
                            if i == -1: continue
                            _q.put(("log", self._b[:i])); self._b = self._b[i+1:]
                            break
                    return len(t)
                def flush(self): pass
            sys.stdout = _W()
            try:
                salida = generar_consolidado(
                    carpeta or ".",
                    anios or None,
                    salida=os.path.join(
                        dest, f"Consolidado_{'+'.join(anios) if anios else 'Multi'}.xlsx"),
                    datos=datos_snap)
                _q.put(("gen_ok", salida))
            except Exception:
                import traceback as _tb
                _q.put(("gen_err", _tb.format_exc()))
            finally:
                sys.stdout = _orig

        threading.Thread(target=_run, daemon=True).start()

    # ─────────────────────────────────────────────────────────────────────────
    # Poll de mensajes del hilo worker
    # ─────────────────────────────────────────────────────────────────────────

    _todos_meses_mc = []
    _todos_meses_cc = []

    def _actualizar_combos(filas_emit, filas_rec):
        todas = filas_emit + filas_rec
        meses_m = sorted({
            _normalizar_anio_mes(str(d.get("MADRE_AÑO_MES") or d.get("MADRE_EMISION") or ""))
            for d in todas
            if _normalizar_anio_mes(str(d.get("MADRE_AÑO_MES") or d.get("MADRE_EMISION") or ""))
        })
        meses_c = sorted({
            _normalizar_anio_mes(d.get("AÑO_MES_COBRO", ""))
            for d in todas
            if _normalizar_anio_mes(d.get("AÑO_MES_COBRO", ""))
        })
        # RFC propios: en emitidos es RFC_E, en recibidos es RFC_R
        rfcs_propios = sorted(
            {str(d.get("MADRE_RFC_E","")) for d in filas_emit if d.get("MADRE_RFC_E")} |
            {str(d.get("MADRE_RFC_R","")) for d in filas_rec  if d.get("MADRE_RFC_R")}
        )
        regs = set()
        for d in todas:
            for col in ("DESC_REGIMEN_E", "MADRE_REG_E", "MADRE_REG_R"):
                v = str(d.get(col,"") or "").strip()
                if v and v not in ("nan","None",""):
                    regs.add(v); break
        formas_c = sorted({str(d.get("FORMA_PAGO","") or "").strip()
                           for d in todas if d.get("FORMA_PAGO")
                           and str(d.get("FORMA_PAGO","")).strip() not in ("nan","None","")})
        anios_e_c = sorted({m[:4] for m in meses_m if m and len(m) >= 4})
        anios_c_c = sorted({m[:4] for m in meses_c if m and len(m) >= 4})
        _todos_meses_mc[:] = [m for m in meses_m if m]
        _todos_meses_cc[:] = [m for m in meses_c if m]
        cb_mes_m["values"] = ["Todos"] + _todos_meses_mc
        cb_mes_c["values"] = ["Todos"] + _todos_meses_cc
        cb_anio_emi_c["values"] = ["Todos"] + anios_e_c
        cb_anio_cob_c["values"] = ["Todos"] + anios_c_c
        _rebuild_rfc_c_menu(rfcs_propios)
        _rebuild_reg_c_menu(sorted(regs))
        _rebuild_forma_c_menu(formas_c)
        met_cobs_c = sorted({str(d.get('METODO_COBRO','') or '').strip()
                              for d in (filas_emit+filas_rec) if d.get('METODO_COBRO')
                              and str(d.get('METODO_COBRO','')).strip() not in ('nan','None','')})
        edo_flus_c = sorted({str(d.get('ESTADO_FLUJO','') or '').strip()
                             for d in (filas_emit+filas_rec) if d.get('ESTADO_FLUJO')
                             and str(d.get('ESTADO_FLUJO','')).strip() not in ('nan','None','')})
        _rebuild_met_cob_c_menu(met_cobs_c)
        _rebuild_edo_flu_c_menu(edo_flus_c)
        filtro_mes_m.set("Todos"); filtro_mes_c.set("Todos")
        _limpiar_rfc_c(); _limpiar_reg_c()
        _limpiar_forma_c()
        _rebuild_excl_rfc_c_menu(rfcs_propios)
        _rebuild_excl_forma_c_menu(formas_c)

    def _poll():
        try:
            while True:
                msg = _q.get_nowait()
                if msg[0] == "log":
                    _consola(msg[1])
                elif msg[0] == "datos_ok":
                    _, datos = msg
                    df_e = datos.get("Emitidos")
                    df_r = datos.get("Recibidos")
                    _state["df_emit"] = df_e
                    _state["df_rec"]  = df_r
                    # Agrupar por UUID (1 fila por XML) igual que el visor principal y la hoja XML del Excel
                    _df_e_agr = _agrupar_para_visor(df_e) if df_e is not None and not df_e.empty else df_e
                    _df_r_agr = _agrupar_para_visor(df_r) if df_r is not None and not df_r.empty else df_r
                    _state["filas_emit"] = _df_a_filas(_df_e_agr)
                    _state["filas_rec"]  = _df_a_filas(_df_r_agr)
                    _actualizar_combos(_state["filas_emit"], _state["filas_rec"])
                    pb.stop(); pb["value"] = 100; pb_frame.grid_remove()
                    btn_gen.configure(state="normal")
                    n = len(_state["filas_emit"]) + len(_state["filas_rec"])
                    lbl_estado.config(text=f"✓ {n:,} registros cargados", fg=_C_OK)
                    _refiltrar()
                elif msg[0] == "datos_err":
                    pb.stop(); pb_frame.grid_remove()
                    btn_gen.configure(state="normal")
                    lbl_estado.config(text="✗ Error cargando datos", fg=_C_BAD)
                    messagebox.showerror("Error", msg[1][:1400])
                elif msg[0] == "gen_ok":
                    _, ruta = msg
                    _state["excel_path"] = ruta
                    pb.stop(); pb["value"] = 100; pb_frame.grid_remove()
                    btn_gen.configure(state="normal"); btn_excel.configure(state="normal")
                    lbl_estado.config(text=f"✓ Excel generado: {os.path.basename(ruta)}", fg=_C_OK)
                    messagebox.showinfo("Listo", f"Consolidado guardado en:\n{ruta}")
                elif msg[0] == "gen_err":
                    pb.stop(); pb_frame.grid_remove()
                    btn_gen.configure(state="normal")
                    lbl_estado.config(text="✗ Error generando consolidado", fg=_C_BAD)
                    messagebox.showerror("Error", msg[1][:1400])
        except _queue.Empty:
            pass
        root.after(80, _poll)

    # ── Arranque automático si hay carpeta guardada ───────────────────────────
    def _arrancar():
        """Arranca con datos_externos (desde AUDITORIA) o carga desde carpeta."""
        if datos_externos:
            import pandas as _pd
            df_e = datos_externos.get('Emitidos')
            df_r = datos_externos.get('Recibidos')
            _state['df_emit']    = df_e
            _state['df_rec']     = df_r
            # Agrupar por UUID antes de poblar (1 fila = 1 XML, igual que visor principal)
            _df_e_agr = _agrupar_para_visor(df_e) if df_e is not None and not df_e.empty else df_e
            _df_r_agr = _agrupar_para_visor(df_r) if df_r is not None and not df_r.empty else df_r
            _state['filas_emit'] = _df_a_filas(_df_e_agr)
            _state['filas_rec']  = _df_a_filas(_df_r_agr)
            _actualizar_combos(_state['filas_emit'], _state['filas_rec'])
            n = len(_state['filas_emit']) + len(_state['filas_rec'])
            lbl_estado.config(text=f'✓ {n:,} registros desde AUDITORIA', fg=_C_OK)
            lbl_carpeta.config(text='  Datos desde visor de Auditoría')
            btn_gen.configure(state='normal')
            _refiltrar()
            return
        c2 = _cfg.get('carpeta', '')
        if c2 and os.path.isdir(c2):
            _state['carpeta'] = c2
            lbl_carpeta.config(text=f'  {c2}')
            carpeta_var.set(c2)
            _cargar_datos_carpeta(c2)

    def _cerrar_ventana():
        _guardar_cfg()
        if on_close is not None:
            # on_close hace grab_release + destroy + resetea guards
            on_close(root)
        else:
            try:
                root.grab_release()
            except Exception:
                pass
            root.destroy()

    root.protocol("WM_DELETE_WINDOW", _cerrar_ventana)
    root.after(300, _arrancar)
    _poll()
    # Solo entrar al mainloop si somos ventana raíz (lanzado sin parent)
    if parent is None:
        root.mainloop()
    return root   # devolver referencia para el guard de ventana duplicada



# ─────────────────────────────────────────────────────────────────────────────
if __name__ == '__main__':
    import sys

    # ── Redirigir a pythonw ANTES de todo — evita ventana duplicada ──────────
    # Debe ser la primera cosa que ocurra. Si se lanza con python.exe en Windows,
    # relanzar con pythonw.exe (sin consola) y salir inmediatamente.
    # Si esto se hace tarde (después de Tkinter o DB), aparecen dos ventanas.
    if sys.platform == 'win32' and not getattr(sys, 'frozen', False):
        import subprocess as _sp_early, os as _os_early
        _exe_early = sys.executable
        if _exe_early.lower().endswith('python.exe'):
            _pw_early = _exe_early[:-10] + 'pythonw.exe'
            if _os_early.path.isfile(_pw_early):
                _sp_early.Popen([_pw_early] + sys.argv)
                sys.exit(0)

    _BASE_DIR = os.path.dirname(os.path.abspath(
        sys.executable if getattr(sys, 'frozen', False) else __file__))
    _LOG_PATH = os.path.join(_BASE_DIR, 'error_log.txt')

    def _escribir_log(texto: str):
        try:
            from datetime import datetime as _dt
            with open(_LOG_PATH, 'a', encoding='utf-8') as _f:
                _f.write(f"\n{'='*60}\n{_dt.now():%Y-%m-%d %H:%M:%S}\n{texto}\n")
        except Exception:
            pass

    def _mostrar_error_gui(texto: str):
        try:
            import tkinter as _tk, tkinter.messagebox as _mb
            _r = _tk.Tk(); _r.withdraw()
            _mb.showerror("Auditoria CFDI - Error al iniciar",
                f"El programa se cerro inesperadamente.\n\nRevisa:\n{_LOG_PATH}\n\nError:\n{texto[:400]}")
            _r.destroy()
        except Exception:
            pass

    # Estrategia 2: ocultar CMD solo si es .exe empaquetado (frozen)
    # — NO se oculta cuando se corre como .py para no afectar otras consolas abiertas
    if sys.platform == 'win32' and getattr(sys, 'frozen', False):
        try:
            import ctypes
            hwnd = ctypes.windll.kernel32.GetConsoleWindow()
            if hwnd:
                ctypes.windll.user32.ShowWindow(hwnd, 0)  # SW_HIDE
        except Exception:
            pass

    multiprocessing.freeze_support()
    try:
        if len(sys.argv) >= 2:
            anios_arg = [a.strip() for a in sys.argv[1].split(',') if a.strip()]
            invalidos = [a for a in anios_arg if len(a) != 4 or not a.isdigit()]
            if invalidos:
                print(f'Año(s) inválido(s): {chr(44).join(invalidos)}'); sys.exit(1)
            rfcs_arg = [r.strip().upper() for r in sys.argv[2].split(',') if r.strip()] if len(sys.argv) >= 3 else None
            print(f'Año(s): {chr(44).join(anios_arg)} | RFC(s): {rfcs_arg or "Todos"}')
            ejecutar_auditoria_ejercicio(_BASE_DIR, anios_arg, rfcs_filtro=rfcs_arg)
            print('Completado.')
            input('Presiona Enter para cerrar...')
        else:
            mostrar_gui()
    except KeyboardInterrupt:
        print('Interrumpido.')
    except Exception:
        import traceback as _tb
        _txt = _tb.format_exc()
        _escribir_log(_txt)
        _mostrar_error_gui(_txt)
        try:
            print(_txt)
            input('Presiona Enter para cerrar...')
        except Exception:
            pass
