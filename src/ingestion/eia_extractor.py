import argparse
import gzip
import json
import math
import os
import time

from calendar import monthrange
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from src.quality.eia_continuity import detectar_horas_faltantes_por_serie


# ==================================================
# 1. CONFIGURACIÓN
# ==================================================

BASE_DIR = Path(__file__).resolve().parents[2]

HISTORICAL_DIR = BASE_DIR / "data" / "raw" / "eia" / "historical"
INCREMENTAL_DIR = BASE_DIR / "data" / "raw" / "eia" / "incremental"

PAGE_SIZE = 5000
INDICADORES = {"D", "DF", "NG", "TI"}
FORMATO_HORA = "%Y-%m-%dT%H"


def cargar_configuracion() -> tuple[str, str]:
    """Cargar y comprobar la configuración de EIA."""

    load_dotenv(BASE_DIR / ".env")

    api_url = os.getenv("EIA_API_URL")
    api_key = os.getenv("EIA_API_KEY")

    if not api_url or not api_key:
        raise ValueError(
            "Falta EIA_API_URL o EIA_API_KEY en .env"
        )

    return api_url, api_key


# ==================================================
# 2. CONFIGURAR CONEXIÓN HTTP
# ==================================================

def crear_sesion() -> requests.Session:
    """Crear una sesión HTTP con reintentos automáticos."""

    retry = Retry(
        total=4,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )

    session = requests.Session()

    session.mount(
        "https://",
        HTTPAdapter(max_retries=retry),
    )

    return session


def construir_parametros(
    api_key: str,
    fecha_inicio: str,
    fecha_fin: str,
    page_size: int = PAGE_SIZE,
    offset: int = 0,
) -> dict[str, str | int]:
    """Construir los parámetros de consulta para la API EIA."""

    return {
        "api_key": api_key,
        "frequency": "hourly",
        "data[0]": "value",
        "start": fecha_inicio,
        "end": fecha_fin,
        "length": page_size,
        "offset": offset,
        "sort[0][column]": "period",
        "sort[0][direction]": "asc",
        "sort[1][column]": "respondent",
        "sort[1][direction]": "asc",
        "sort[2][column]": "type",
        "sort[2][direction]": "asc",
    }


# ==================================================
# 3. EXTRAER, VALIDAR Y GUARDAR UN PERÍODO
# ==================================================

def consultar_api(
    session: requests.Session,
    api_url: str,
    params: dict[str, str | int],
) -> requests.Response:
    """Consultar la API y comprobar el estado HTTP."""

    try:
        response = session.get(
            api_url,
            params=params,
            timeout=(10, 60),
        )

        response.raise_for_status()

        return response

    except requests.exceptions.Timeout:
        raise RuntimeError(
            "Se agotó el tiempo de espera de la API EIA."
        ) from None

    except requests.exceptions.HTTPError as error:
        codigo = error.response.status_code
        raise RuntimeError(
            f"Error HTTP {codigo} en la API EIA."
        ) from None

    except requests.exceptions.RequestException:
        raise RuntimeError(
            "Error de comunicación con la API EIA."
        ) from None


def verificar_archivo(
    ruta: Path,
    registros_esperados: int,
) -> None:
    """Verificar la integridad y cantidad de registros."""

    filas_guardadas = 0

    with gzip.open(ruta, "rt", encoding="utf-8") as archivo:
        for linea in archivo:
            json.loads(linea)
            filas_guardadas += 1

    if filas_guardadas != registros_esperados:
        raise RuntimeError(
            "El archivo guardado tiene una cantidad incorrecta."
        )


def generar_metadata(
    nombre: str,
    fecha_inicio: str,
    fecha_fin: str,
    total_descargados: int,
    paginas: int,
    regiones: set,
    horas_esperadas: int,
    horas: set,
    indicadores: Counter,
    unidades: Counter,
    valores_nulos: int,
    negativos: Counter,
    duracion: float,
) -> dict:
    """Generar los metadatos de una extracción."""

    return {
        "archivo": nombre,
        "fecha_inicio": fecha_inicio,
        "fecha_fin": fecha_fin,
        "registros": total_descargados,
        "paginas": paginas,
        "regiones": len(regiones),
        "horas_esperadas": horas_esperadas,
        "horas_encontradas": len(horas),
        "indicadores": dict(indicadores),
        "unidades": dict(unidades),
        "valores_nulos": valores_nulos,
        "valores_negativos": dict(negativos),
        "claves_duplicadas": 0,
        "duracion_segundos": round(duracion, 2),
    }



def validar_registro(
    registro: dict[str, str | None],
    clave: tuple[str, str, str],
    claves: set[tuple[str, str, str]],
    fecha_inicio: str,
    fecha_fin: str,
) -> float | None:

    """Validar un registro recibido de EIA."""

    if clave in claves:
        raise RuntimeError(f"Registro duplicado: {clave}")

    if registro["type"] not in INDICADORES:
        raise ValueError(f"Indicador inesperado: {clave}")

    if registro.get("value-units") != "megawatthours":
        raise ValueError(f"Unidad inesperada: {clave}")

    if not fecha_inicio <= registro["period"] <= fecha_fin:
        raise ValueError(f"Registro fuera del período: {clave}")

    if "value" not in registro:
        raise ValueError("Falta el campo value")

    valor_original = registro["value"]


    if valor_original is None:
        return None

    try:
        valor = float(valor_original)
    except (TypeError, ValueError) as error:
        raise ValueError(f"Valor no numérico: {clave}") from error

    if not math.isfinite(valor):
        raise ValueError(f"Valor no finito: {clave}")


    if registro["type"] == "D" and valor < 0:
        raise ValueError(f"Demanda negativa: {clave}")

    return valor



def extraer_datos(
    session,
    fecha_inicio: str,
    fecha_fin: str,
    destino: Path,
    nombre: str,
    omitir_existente: bool = False,
):
    """Descargar un período de EIA y conservar sus datos originales."""

    destino.mkdir(parents=True, exist_ok=True)

    archivo_final = destino / f"{nombre}.jsonl.gz"
    archivo_temporal = destino / f"{nombre}.jsonl.gz.part"

    archivo_metadata = destino / f"{nombre}.meta.json"
    metadata_temporal = destino / f"{nombre}.meta.json.part"

    # Omitir un histórico que ya tenga datos y metadatos
    if omitir_existente:
        if archivo_final.exists() and archivo_metadata.exists():
            print(f"{nombre}: ya descargado. Se omite.")
            return

        # Noviembre de 2024 fue validado con el extractor anterior
        if nombre == "eia_2024-11" and archivo_final.exists():
            print(f"{nombre}: histórico anterior conservado.")
            return

        if archivo_final.exists():
            raise RuntimeError(
                f"{nombre}: existe un archivo final sin metadatos."
            )

    inicio_dt = datetime.strptime(fecha_inicio, FORMATO_HORA)
    fin_dt = datetime.strptime(fecha_fin, FORMATO_HORA)

    if fin_dt < inicio_dt:
        raise ValueError("La fecha final es anterior a la inicial.")

    horas_esperadas = int(
        (fin_dt - inicio_dt).total_seconds() // 3600
    ) + 1

    api_url, api_key = cargar_configuracion()

    # Parámetros de consulta
    params = construir_parametros(
        api_key=api_key,
        fecha_inicio=fecha_inicio,
        fecha_fin=fecha_fin,
    )

    # Contadores y estructuras de validación
    total_descargados = 0
    total_esperado = None
    paginas = 0

    claves = set()
    horas = set()
    horas_por_serie = defaultdict(set)
    regiones = set()

    indicadores = Counter()
    negativos = Counter()
    unidades = Counter()

    valores_nulos = 0

    tiempo_inicio = time.perf_counter()

    print(f"\nIniciando descarga: {nombre}")

    try:

        # ==========================================
        # 4. DESCARGA PROGRESIVA EN JSONL.GZ
        # ==========================================

        with gzip.open(
            archivo_temporal,
            "wt",
            encoding="utf-8"
        ) as archivo:

            while True:

                response = consultar_api(
                    session,
                    api_url,
                    params,
                )

                respuesta = response.json()["response"]

                pagina = respuesta["data"]
                total = int(respuesta["total"])

                if total_esperado is None:
                    total_esperado = total

                if total != total_esperado:
                    raise RuntimeError(
                        "El total informado por EIA cambió durante la descarga."
                    )

                if not pagina and total_descargados < total_esperado:
                    raise RuntimeError(
                        "EIA devolvió una página vacía inesperada."
                    )

                if total_descargados + len(pagina) > total_esperado:
                    raise RuntimeError(
                        "Se recibieron más registros de los esperados."
                    )

                for registro in pagina:

                    # Clave de negocio
                    clave = (
                        registro["period"],
                        registro["respondent"],
                        registro["type"],
                    )

                    valor = validar_registro(
                        registro,
                        clave,
                        claves,
                        fecha_inicio,
                        fecha_fin,
                    )

                    unidad = registro.get("value-units")

                    if valor is None:
                        valores_nulos += 1
                    elif valor < 0:
                        negativos[registro["type"]] += 1

                    # ==================================
                    # ACTUALIZAR CONTADORES
                    # ==================================

                    claves.add(clave)
                    horas.add(registro["period"])
                    horas_por_serie[
                        (registro["respondent"], registro["type"])
                    ].add(registro["period"])
                    regiones.add(registro["respondent"])

                    indicadores[registro["type"]] += 1
                    unidades[unidad] += 1

                    # Guardar el registro original
                    archivo.write(
                        json.dumps(
                            registro,
                            ensure_ascii=False,
                        ) + "\n"
                    )

                total_descargados += len(pagina)
                paginas += 1

                print(
                    f"{nombre}: "
                    f"{total_descargados:,} / {total_esperado:,}"
                )

                if total_descargados >= total_esperado:
                    break

                params["offset"] = total_descargados

        # ==========================================
        # 5. VALIDAR ARCHIVO GUARDADO
        # ==========================================

        if total_descargados == 0:
            raise RuntimeError(
                "No se recibieron registros."
            )

        if total_descargados != total_esperado:
            raise RuntimeError(
                "La cantidad descargada no coincide con EIA."
            )

        verificar_archivo(
            archivo_temporal,
            total_descargados,
        )

        # ==========================================
        # 6. GENERAR METADATOS
        # ==========================================

        duracion = time.perf_counter() - tiempo_inicio

        metadata = generar_metadata(
            nombre,
            fecha_inicio,
            fecha_fin,
            total_descargados,
            paginas,
            regiones,
            horas_esperadas,
            horas,
            indicadores,
            unidades,
            valores_nulos,
            negativos,
            duracion,
        )
         # Calcular continuidad horaria
        faltantes = detectar_horas_faltantes_por_serie(
                        horas_por_serie,
            fecha_inicio,
            fecha_fin,
        )

        metadata["series_evaluadas"] = len(horas_por_serie)
        metadata["series_incompletas"] = len(faltantes)
        metadata["horas_faltantes_por_serie"] = sum(
            len(horas) for horas in faltantes.values()
        )

        metadata["detalle_series_incompletas"] = [
            {
                "region": region,
                "indicador": indicador,
                "horas_faltantes": horas_ausentes,
            }
            for (region, indicador), horas_ausentes
            in sorted(faltantes.items())
        ]
        metadata_temporal.write_text(
            json.dumps(
                metadata,
                indent=2,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        # ==========================================
        # 7. PUBLICAR ARCHIVOS VALIDADOS
        # ==========================================

        archivo_temporal.replace(archivo_final)
        metadata_temporal.replace(archivo_metadata)

        print(f"\n{nombre}: DESCARGA COMPLETADA")
        print("Registros:", f"{total_descargados:,}")
        print("Regiones:", len(regiones))
        print("Horas:", len(horas), "/", horas_esperadas)
        print("Valores nulos:", valores_nulos)
        print("Valores negativos:", dict(negativos))
        print("Duración:", f"{duracion:.2f} segundos")

        if len(horas) != horas_esperadas:
            print(
                "AVISO: hay horas globales sin registros."
            )

    except Exception:

        # No publicar una descarga incompleta
        archivo_temporal.unlink(missing_ok=True)
        metadata_temporal.unlink(missing_ok=True)

        raise


# ==================================================
# 8. MODO HISTÓRICO
# ==================================================

def descargar_historico(
    session: requests.Session,
    mes_inicio: str = "2024-11",
    mes_fin: str = "2026-10",
) -> None:
    """Descargar los meses históricos del período indicado."""

    inicio_dt = datetime.strptime(mes_inicio, "%Y-%m")
    fin_dt = datetime.strptime(mes_fin, "%Y-%m")

    if fin_dt < inicio_dt:
        raise ValueError("El mes final es anterior al inicial.")

    year, month = inicio_dt.year, inicio_dt.month

    while (year, month) <= (fin_dt.year, fin_dt.month):

        ultimo_dia = monthrange(year, month)[1]

        inicio = f"{year}-{month:02d}-01T00"
        fin = f"{year}-{month:02d}-{ultimo_dia:02d}T23"

        nombre = f"eia_{year}-{month:02d}"

        extraer_datos(
            session,
            inicio,
            fin,
            HISTORICAL_DIR,
            nombre,
            omitir_existente=True,
        )

        month += 1

        if month == 13:
            month = 1
            year += 1


# ==================================================
# 9. MODO INCREMENTAL
# ==================================================

def descargar_incremental(
    session: requests.Session,
    fin_texto: str | None = None,
    horas: int = 72,
) -> None:
    """Descargar una ventana configurable de horas UTC."""

    if horas <= 0:
        raise ValueError("La ventana debe ser mayor a cero.")

    if fin_texto:
        fin = datetime.strptime(
            fin_texto,
            FORMATO_HORA,
        )

    else:
        ahora = datetime.now(timezone.utc)

        fin = ahora.replace(
            minute=0,
            second=0,
            microsecond=0,
        ) - timedelta(hours=1)

    inicio = fin - timedelta(hours=horas - 1)

    inicio_texto = inicio.strftime(FORMATO_HORA)
    fin_texto = fin.strftime(FORMATO_HORA)

    nombre = (
        f"eia_incremental_{fin.strftime('%Y%m%dT%H')}"
    )

    extraer_datos(
        session,
        inicio_texto,
        fin_texto,
        INCREMENTAL_DIR,
        nombre,
        omitir_existente=False,
    )


# ==================================================
# 10. EJECUCIÓN PRINCIPAL
# ==================================================

def main() -> None:
    """Ejecutar el extractor según el modo solicitado."""

    parser = argparse.ArgumentParser(
        description="Extractor de datos eléctricos EIA"
    )

    parser.add_argument(
        "--mode",
        choices=["historical", "incremental"],
        required=True,
    )

    parser.add_argument(
        "--end",
        default=None,
        help="Hora final UTC: YYYY-MM-DDTHH",
    )

    parser.add_argument(
        "--start-month",
        default="2024-11",
        help="Mes inicial histórico: YYYY-MM",
    )

    parser.add_argument(
        "--end-month",
        default="2026-10",
        help="Mes final histórico: YYYY-MM",
    )

    parser.add_argument(
        "--hours",
        type=int,
        default=72,
        help="Cantidad de horas de extracción incremental",
    )

    args = parser.parse_args()

    cargar_configuracion()

    with crear_sesion() as session:

        if args.mode == "historical":
            descargar_historico(
                session,
                args.start_month,
                args.end_month,
            )
        else:
            descargar_incremental(
                session,
                args.end,
                args.hours,
            )

    print("\nProceso finalizado correctamente.")


if __name__ == "__main__":
    main()
