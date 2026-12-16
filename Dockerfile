# Imagen base oficial de Apache Airflow.
FROM apache/airflow:3.4.0

# Incorporar las dependencias Python del proyecto.
COPY requirements.txt /requirements.txt

# Instalar las dependencias de GridPulse sin almacenar caché de pip.
# Mantener la versión de Airflow definida por la imagen base
# para evitar actualizaciones involuntarias durante la instalación.
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    -r /requirements.txt