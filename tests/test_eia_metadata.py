
import pytest
import json
from unittest.mock import Mock

from src.ingestion import eia_extractor


def test_metadatos_continuidad(tmp_path, monkeypatch):
    """Comprobar que el extractor registra las horas faltantes."""

    registros = [
        {
            "period": "2026-11-10T00",
            "respondent": "ERCO",
            "type": "D",
            "value": "52503",
            "value-units": "megawatthours",
        },
        {
            "period": "2026-11-10T02",
            "respondent": "ERCO",
            "type": "D",
            "value": "53000",
            "value-units": "megawatthours",
        },
    ]

    respuesta = Mock()
    respuesta.json.return_value = {
        "response": {"data": registros, "total": 2}
    }

    monkeypatch.setattr(
        eia_extractor,
        "cargar_configuracion",
        lambda: ("https://example.invalid", "clave-prueba"),
    )

    monkeypatch.setattr(
        eia_extractor,
        "consultar_api",
        lambda sesion, url, parametros: respuesta,
    )

    eia_extractor.extraer_datos(
        session=None,
        fecha_inicio="2026-11-10T00",
        fecha_fin="2026-11-10T02",
        destino=tmp_path,
        nombre="prueba_continuidad",
    )

    ruta = tmp_path / "prueba_continuidad.meta.json"
    metadata = json.loads(ruta.read_text(encoding="utf-8"))

    assert metadata["series_evaluadas"] == 1
    assert metadata["series_incompletas"] == 1
    assert metadata["horas_faltantes_por_serie"] == 1

    assert metadata["detalle_series_incompletas"] == [
        {
            "region": "ERCO",
            "indicador": "D",
            "horas_faltantes": ["2026-11-10T01"],
        }
    ]



def test_dato_invalido_no_publica_archivos(tmp_path, monkeypatch):
    """Evitar publicar archivos cuando un registro es inválido."""

    registros = [
        {
            "period": "2026-11-10T00",
            "respondent": "ERCO",
            "type": "D",
            "value": "abc",
            "value-units": "megawatthours",
        }
    ]

    respuesta = Mock()
    respuesta.json.return_value = {
        "response": {"data": registros, "total": 1}
    }

    monkeypatch.setattr(
        eia_extractor,
        "cargar_configuracion",
        lambda: ("https://example.invalid", "clave-prueba"),
    )

    monkeypatch.setattr(
        eia_extractor,
        "consultar_api",
        lambda sesion, url, parametros: respuesta,
    )

    with pytest.raises(ValueError, match="Valor no numérico"):
        eia_extractor.extraer_datos(
            session=None,
            fecha_inicio="2026-11-10T00",
            fecha_fin="2026-11-10T00",
            destino=tmp_path,
            nombre="prueba_invalida",
        )

    assert list(tmp_path.iterdir()) == []
