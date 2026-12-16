-- GridPulse - PostgreSQL: esquema operacional (OLTP).
-- Propósito: separar las tablas de mediciones y auditoría de carga
-- de otros objetos de la base de datos.
-- Este script se ejecuta antes de crear las tablas operacionales.
-- IF NOT EXISTS permite repetir la creación sin eliminar objetos ni datos.

CREATE SCHEMA IF NOT EXISTS operational;
