"""Controles de continuidad horaria para las mediciones de EIA.

Compara las horas recibidas de cada serie (región e indicador) con
el calendario esperado del período de extracción. El extractor utiliza
estos resultados para registrar discontinuidades en los metadatos Raw.
Los controles son diagnósticos: no completan horas faltantes ni rechazan
por sí mismos una extracción. Solo evalúan las series recibidas.
"""

from collections import defaultdict
from datetime import datetime, timedelta


FORMATO_HORA = "%Y-%m-%dT%H"


def detectar_horas_faltantes_por_serie(
    horas_por_serie: dict[tuple[str, str], set[str]],
    fecha_inicio: str,
    fecha_fin: str,
) -> dict[tuple[str, str], list[str]]:
    """Identificar las horas ausentes de cada serie recibida.

    Construye el conjunto de horas esperadas entre los extremos inclusivos
    del período y calcula la diferencia respecto de las horas recibidas
    de cada combinación de región e indicador. No evalúa combinaciones
    que no estén presentes en el diccionario de entrada.

    Args:
        horas_por_serie: Diccionario cuya clave es (región, indicador)
            y cuyo valor es el conjunto de horas recibidas por esa serie.
        fecha_inicio: Primera hora del período UTC (YYYY-MM-DDTHH).
        fecha_fin: Última hora del período UTC, inclusive (YYYY-MM-DDTHH).

    Returns:
        Diccionario de series incompletas con sus horas faltantes ordenadas.
        Si ninguna serie evaluada presenta faltantes, devuelve {}.

    Raises:
        ValueError: Si las fechas no tienen el formato esperado o si
            la fecha final es anterior a la inicial.
    """

    inicio = datetime.strptime(fecha_inicio, FORMATO_HORA)
    fin = datetime.strptime(fecha_fin, FORMATO_HORA)

    if fin < inicio:
        raise ValueError("El período final es anterior al inicial")

    # El calendario incluye ambas horas extremas de la extracción.
    horas_esperadas = set()
    hora_actual = inicio

    while hora_actual <= fin:
        horas_esperadas.add(hora_actual.strftime(FORMATO_HORA))
        hora_actual += timedelta(hours=1)

    faltantes = {}

    for serie, horas_recibidas in horas_por_serie.items():
        # La diferencia de conjuntos identifica las horas no observadas.
        horas_ausentes = sorted(horas_esperadas - horas_recibidas)

        if horas_ausentes:
            faltantes[serie] = horas_ausentes

    return faltantes


def detectar_horas_faltantes(
    registros: list[dict],
    fecha_inicio: str,
    fecha_fin: str,
) -> dict[tuple[str, str], list[str]]:
    """Agrupar registros Raw y delegar el control de continuidad.

    Organiza las horas de los registros originales de EIA por región e
    indicador, utilizando conjuntos para representar las horas observadas.
    Reutiliza el mismo control aplicado a las series ya agrupadas.
    No valida duplicados, valores energéticos ni combinaciones ausentes.

    Args:
        registros: Lista de registros EIA con los campos respondent,
            type y period.
        fecha_inicio: Primera hora del período UTC (YYYY-MM-DDTHH).
        fecha_fin: Última hora del período UTC, inclusive (YYYY-MM-DDTHH).

    Returns:
        Diccionario de series incompletas con sus horas faltantes ordenadas.

    Raises:
        KeyError: Si falta alguno de los campos requeridos de un registro.
        ValueError: Si el formato o el orden de las fechas es inválido.
    """

    horas_por_serie = defaultdict(set)

    for registro in registros:
        serie = (registro["respondent"], registro["type"])
        horas_por_serie[serie].add(registro["period"])

    return detectar_horas_faltantes_por_serie(
        horas_por_serie,
        fecha_inicio,
        fecha_fin,
    )
