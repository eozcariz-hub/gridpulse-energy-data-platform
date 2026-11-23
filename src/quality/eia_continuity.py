
from collections import defaultdict
from datetime import datetime, timedelta


FORMATO_HORA = "%Y-%m-%dT%H"


def detectar_horas_faltantes_por_serie(
    horas_por_serie: dict[tuple[str, str], set[str]],
    fecha_inicio: str,
    fecha_fin: str,
) -> dict[tuple[str, str], list[str]]:
    """Detectar horas faltantes a partir de las series agrupadas."""

    inicio = datetime.strptime(fecha_inicio, FORMATO_HORA)
    fin = datetime.strptime(fecha_fin, FORMATO_HORA)

    if fin < inicio:
        raise ValueError("El período final es anterior al inicial")

    horas_esperadas = set()
    hora_actual = inicio

    while hora_actual <= fin:
        horas_esperadas.add(hora_actual.strftime(FORMATO_HORA))
        hora_actual += timedelta(hours=1)

    faltantes = {}

    for serie, horas_recibidas in horas_por_serie.items():
        horas_ausentes = sorted(horas_esperadas - horas_recibidas)

        if horas_ausentes:
            faltantes[serie] = horas_ausentes

    return faltantes


def detectar_horas_faltantes(
    registros: list[dict],
    fecha_inicio: str,
    fecha_fin: str,
) -> dict[tuple[str, str], list[str]]:
    """Detectar horas faltantes a partir de registros individuales."""

    horas_por_serie = defaultdict(set)

    for registro in registros:
        serie = (registro["respondent"], registro["type"])
        horas_por_serie[serie].add(registro["period"])

    return detectar_horas_faltantes_por_serie(
        horas_por_serie,
        fecha_inicio,
        fecha_fin,
    )
