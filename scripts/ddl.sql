-- scripts/ddl.sql

-- 1. Crear tablas de dimensiones
CREATE TABLE IF NOT EXISTS dim_productos (
    producto_key VARCHAR(50) PRIMARY KEY,
    descripcion VARCHAR(255) NOT NULL,
    categoria VARCHAR(100) DEFAULT 'Sin Categoría'
);

CREATE TABLE IF NOT EXISTS dim_clientes (
    cliente_key VARCHAR(50) PRIMARY KEY,
    tipo_cliente VARCHAR(50) NOT NULL -- 'IDENTIFICADO' o 'ANONIMO'
);

CREATE TABLE IF NOT EXISTS dim_geografia (
    pais_key VARCHAR(100) PRIMARY KEY
);

-- 2. Crear tabla de hechos: VENTAS
CREATE TABLE IF NOT EXISTS fct_ventas (
    transaccion_id SERIAL PRIMARY KEY,
    invoice_no VARCHAR(50) NOT NULL,
    producto_key VARCHAR(50) REFERENCES dim_productos(producto_key),
    cliente_key VARCHAR(50) REFERENCES dim_clientes(cliente_key),
    pais_key VARCHAR(100) REFERENCES dim_geografia(pais_key),
    fecha_utc TIMESTAMP NOT NULL,
    cantidad INTEGER NOT NULL CHECK (cantidad > 0),
    precio_unitario NUMERIC(12,4) NOT NULL CHECK (precio_unitario > 0),
    revenue_bruto NUMERIC(12,4) NOT NULL,
    periodo_mes VARCHAR(7) NOT NULL -- Formato 'YYYY-MM' para optimizar reportes
);

-- 3. Crear tabla de hechos: DEVOLUCIONES
CREATE TABLE IF NOT EXISTS fct_devoluciones (
    devolucion_id SERIAL PRIMARY KEY,
    invoice_no VARCHAR(50) NOT NULL,
    producto_key VARCHAR(50) REFERENCES dim_productos(producto_key),
    cliente_key VARCHAR(50) REFERENCES dim_clientes(cliente_key),
    pais_key VARCHAR(100) REFERENCES dim_geografia(pais_key),
    fecha_utc TIMESTAMP NOT NULL,
    cantidad_devuelta INTEGER NOT NULL, -- Se guardará como valor absoluto positivo para facilitar agregaciones
    precio_unitario NUMERIC(12,4) NOT NULL,
    revenue_devuelto NUMERIC(12,4) NOT NULL,
    periodo_mes VARCHAR(7) NOT NULL
);

-- 4. Crear tabla de LOG DE RECHAZOS (Gobernanza y Calidad de Datos)
CREATE TABLE IF NOT EXISTS log_rechazos (
    id SERIAL PRIMARY KEY,
    fuente_origen VARCHAR(100) NOT NULL,
    motivo_rechazo VARCHAR(255) NOT NULL,
    datos_crudos_json TEXT,
    fecha_registro TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 5. Insertar registros por defecto obligatorios para la integridad referencial
INSERT INTO dim_clientes (cliente_key, tipo_cliente) 
VALUES ('ANONYMOUS', 'ANONIMO')
ON CONFLICT (cliente_key) DO NOTHING;

INSERT INTO dim_productos (producto_key, descripcion, categoria) 
VALUES ('UNKNOWN', 'PRODUCTO DESCONOCIDO', 'Sin Categoría')
ON CONFLICT (producto_key) DO NOTHING;

INSERT INTO dim_geografia (pais_key) 
VALUES ('UNKNOWN')
ON CONFLICT (pais_key) DO NOTHING;