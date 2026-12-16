"""Extracción de mediciones eléctricas de la API EIA v2 (Form EIA-930).

Implementa las cargas históricas mensuales y las ventanas incrementales UTC.
Consulta la API por páginas, valida las mediciones y conserva cada registro
original en la capa Raw (JSONL comprimido con GZIP). Genera metadatos de
volumen, cobertura temporal y calidad para facilitar la auditoría y el
reprocesamiento. No transforma el esquema ni realiza cargas a bases de datos.

Puede ejecutarse desde la terminal o reutilizarse desde el DAG de Airflow.
"""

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
    """Cargar la URL y la clave de acceso a la API EIA.

    Lee el archivo .env del proyecto y consulta las variables de entorno.
    Los valores ya presentes en el entorno tienen prioridad.

    Returns:
        Tupla con la URL de la API y la clave de acceso.

    Raises:
        ValueError: Si falta alguna de las variables obligatorias.
    """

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
    """Crear una sesión HTTP reutilizable con reintentos automáticos.

    Configura HTTPS con hasta cuatro reintentos para errores recuperables,
    incluidos los estados HTTP 429, 500, 502, 503 y 504 en solicitudes GET.
    El backoff reduce la frecuencia de solicitudes ante fallos repetidos.

    Returns:
        Sesión de Requests que debe cerrar el código que la utiliza.
    """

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
    """Construir los parámetros de una página de la consulta EIA.

    Solicita valores horarios dentro de un intervalo inclusivo. Ordena por
    período, región e indicador para mantener un orden estable al paginar.
    Los indicadores admitidos se validan al recibir cada registro.

    Args:
        api_key: Clave de acceso a la API.
        fecha_inicio: Primera hora UTC (YYYY-MM-DDTHH).
        fecha_fin: Última hora UTC (YYYY-MM-DDTHH), inclusive.
        page_size: Cantidad solicitada por página (5.000 por defecto).
        offset: Cantidad de registros que se deben omitir al consultar.

    Returns:
        Diccionario de parámetros para la solicitud HTTP.
    """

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
    """Solicitar una página de datos y comprobar el estado HTTP.

    Reutiliza la sesión configurada y aplica tiempos de espera de conexión
    (10 s) y lectura (60 s). Convierte errores de comunicación en mensajes
    controlados sin incluir la URL completa ni la clave de acceso.

    Args:
        session: Sesión HTTP configurada.
        api_url: URL del endpoint EIA.
        params: Parámetros de consulta, incluidos length y offset.

    Returns:
        Respuesta HTTP exitosa, aún sin interpretar su contenido JSON.

    Raises:
        RuntimeError: Si ocurre un error HTTP, de conexión o de timeout.
    """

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
    """Verificar el archivo Raw comprimido antes de publicarlo.

    Reabre el archivo GZIP, interpreta cada línea como JSON y compara la
    cantidad de registros guardados con el total esperado. No modifica
    el archivo ni vuelve a validar las reglas de negocio de cada medición.

    Args:
        ruta: Ruta del archivo comprimido que se debe comprobar.
        registros_esperados: Cantidad de registros esperada.

    Raises:
        RuntimeError: Si la cantidad de registros no coincide.
        OSError, EOFError: Si no se puede leer correctamente el archivo.
        json.JSONDecodeError: Si alguna línea contiene JSON inválido.
    """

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
    """Construir el resumen de auditoría de una extracción.

    Consolida estadísticas de volumen, cobertura y calidad recopiladas
    mientras se descargan los datos. No escribe archivos ni calcula la
    continuidad por serie; esa tarea se completa en extraer_datos().

    Args:
        nombre: Nombre base del archivo Raw.
        fecha_inicio: Primera hora solicitada en UTC.
        fecha_fin: Última hora solicitada en UTC (inclusive).
        total_descargados: Cantidad de mediciones recibidas y validadas.
        paginas: Cantidad de páginas procesadas.
        regiones: Conjunto de códigos regionales observados.
        horas_esperadas: Cantidad de horas del intervalo solicitado.
        horas: Conjunto de horas observadas globalmente.
        indicadores: Conteos de registros por indicador.
        unidades: Conteos de registros por unidad de medida.
        valores_nulos: Cantidad de mediciones con valor nulo.
        negativos: Conteos de valores negativos por indicador.
        duracion: Tiempo transcurrido en segundos hasta esta etapa.

    Returns:
        Diccionario serializable a JSON con las estadísticas de extracción.
        El conteo de duplicados es cero porque se rechazan durante la carga.
    """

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
    """Validar una medición de EIA antes de almacenarla en Raw.

    Comprueba la unicidad de la clave (hora, región, indicador), el indicador,
    la unidad, el intervalo temporal y la validez numérica. Conserva nulos
    explícitos y admite valores negativos excepto para la demanda (D).
    No modifica el registro original ni agrega su clave al conjunto.

    Args:
        registro: Diccionario recibido de la API.
        clave: Tupla formada por period, respondent y type.
        claves: Claves de negocio ya procesadas en esta extracción.
        fecha_inicio: Primera hora permitida (inclusive).
        fecha_fin: Última hora permitida (inclusive).

    Returns:
        Valor convertido a float para validación y estadísticas, o None.

    Raises:
        RuntimeError: Si la clave de negocio ya fue procesada.
        ValueError: Si el indicador, la unidad, el período o el valor
            incumplen las validaciones implementadas.
        KeyError: Si falta un campo obligatorio accedido directamente.
    """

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
    session: requests.Session,
    fecha_inicio: str,
    fecha_fin: str,
    destino: Path,
    nombre: str,
    omitir_existente: bool = False,
) -> None:
    """Extraer y validar un intervalo de EIA hacia la capa Raw.

    Recupera páginas de hasta 5.000 registros mediante length y offset.
    Valida cada medición y la escribe sin transformar su contenido en un
    archivo JSONL.GZ temporal, sin acumular todos los registros en una lista.
    Mantiene claves y estadísticas en memoria para comprobar duplicados,
    volumen y cobertura horaria. Al finalizar, verifica el archivo, calcula
    la continuidad de las series observadas y genera un JSON de metadatos.
    Las ausencias horarias se registran, pero no provocan por sí solas un fallo.
    Los archivos temporales validados se publican mediante reemplazos
    independientes; si ocurre una excepción, se limpian los temporales.

    Args:
        session: Sesión HTTP configurada para consultar la API.
        fecha_inicio: Primera hora UTC (YYYY-MM-DDTHH), inclusive.
        fecha_fin: Última hora UTC (YYYY-MM-DDTHH), inclusive.
        destino: Directorio de salida de los archivos Raw y metadatos.
        nombre: Nombre base de los archivos, sin extensión.
        omitir_existente: Si es True, conserva un histórico que ya dispone
            de ambos archivos; admite la excepción histórica de noviembre
            de 2024. Si es False, permite reprocesar el intervalo.

    Returns:
        None. Produce los archivos .jsonl.gz y .meta.json, o conserva los
        archivos históricos cuando corresponde omitir su descarga.

    Raises:
        ValueError: Si las fechas, la configuración o los datos son inválidos.
        RuntimeError: Si falla la comunicación, la paginación o la
            reconciliación de registros, o se detectan claves duplicadas.
        OSError: Si falla una operación de lectura o escritura.
        Las excepciones se propagan para que el orquestador detecte el fallo.
    """

    destino.mkdir(parents=True, exist_ok=True)

    archivo_final = destino / f"{nombre}.jsonl.gz"
    archivo_temporal = destino / f"{nombre}.jsonl.gz.part"

    archivo_metadata = destino / f"{nombre}.meta.json"
    metadata_temporal = destino / f"{nombre}.meta.json.part"

    # Evitar descargas históricas repetidas cuando ambos archivos existen.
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

    # Mantener estadísticas y claves de negocio de toda la ventana.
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

                    # Identidad de la medición: hora UTC, región e indicador.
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

                    # Conservar cada registro original como una línea JSON en Raw.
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

                # Avanzar por la cantidad real de registros recuperados.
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
        # Evaluar la continuidad por cada serie región-indicador observada.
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

        # Los dos reemplazos son independientes; no son una transacción.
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

        # Limpiar archivos temporales y propagar el error a Airflow o al CLI.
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
    """Descargar el histórico mensual de EIA en un intervalo inclusivo.

    Construye un período desde la primera hasta la última hora UTC de cada
    mes, respetando su cantidad de días. Reutiliza extraer_datos() y omite
    los archivos históricos existentes según la política de esa función.
    La descarga por meses permite reanudar el histórico por período.

    Args:
        session: Sesión HTTP configurada.
        mes_inicio: Primer mes a descargar (YYYY-MM).
        mes_fin: Último mes a descargar (YYYY-MM), inclusive.

    Raises:
        ValueError: Si el formato mensual es inválido o el fin precede
            al inicio. También propaga los errores de extracción.
    """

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
    """Descargar una ventana horaria UTC para cargas incrementales.

    Calcula la primera hora a partir del fin inclusivo y la cantidad de
    horas solicitadas (72 por defecto). Si no se indica el fin, utiliza
    la última hora UTC completa. Airflow proporciona el fin derivado
    de su intervalo para permitir el reprocesamiento de la misma ventana.
    Vuelve a descargar el intervalo aunque ya exista un archivo Raw, de
    modo que puedan recuperarse correcciones recientes de la fuente.

    Args:
        session: Sesión HTTP configurada.
        fin_texto: Última hora UTC inclusiva (YYYY-MM-DDTHH), o None.
        horas: Cantidad positiva de horas de la ventana.

    Raises:
        ValueError: Si la cantidad de horas no es positiva o el formato
            del fin es inválido. También propaga los errores de extracción.
    """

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

    # Ambos extremos son inclusivos: restar horas - 1 evita una hora extra.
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
    """Ejecutar el extractor desde la línea de comandos.

    Interpreta los argumentos mediante argparse, valida la configuración,
    abre una sesión HTTP y delega en el modo histórico o incremental.
    Los argumentos --start-month y --end-month definen el histórico;
    --end y --hours definen la ventana incremental. La sesión se cierra
    al terminar, incluso si ocurre una excepción durante la extracción.
    """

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
