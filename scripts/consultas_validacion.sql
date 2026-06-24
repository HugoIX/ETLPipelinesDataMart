-- scripts/consultas_validacion.sql

-- ============================================================================
-- PREGUNTA 1: Evolución mensual de las ventas netas (Ventas - Devoluciones)
-- ============================================================================
WITH total_ventas AS (
    SELECT periodo_mes, COALESCE(SUM(revenue_bruto), 0) as bruto
    FROM fct_ventas
    GROUP BY periodo_mes
),
total_devoluciones AS (
    SELECT periodo_mes, COALESCE(SUM(revenue_devuelto), 0) as devuelto
    FROM fct_devoluciones
    GROUP BY periodo_mes
)
SELECT 
    v.periodo_mes,
    v.bruto AS revenue_bruto,
    COALESCE(d.devuelto, 0) AS revenue_devuelto,
    (v.bruto - COALESCE(d.devuelto, 0)) AS revenue_neto
FROM total_ventas v
LEFT JOIN total_devoluciones d ON v.periodo_mes = d.periodo_mes
ORDER BY v.periodo_mes ASC;


-- ============================================================================
-- PREGUNTA 2: Categorías con más revenue bruto y mayor proporción de devoluciones
-- ============================================================================
WITH cat_ventas AS (
    SELECT p.categoria, COALESCE(SUM(v.revenue_bruto), 0) AS bruto
    FROM fct_ventas v
    JOIN dim_productos p ON v.producto_key = p.producto_key
    GROUP BY p.categoria
),
cat_devoluciones AS (
    SELECT p.categoria, COALESCE(SUM(d.revenue_devuelto), 0) AS devuelto
    FROM fct_devoluciones d
    JOIN dim_productos p ON d.producto_key = p.producto_key
    GROUP BY p.categoria
)
SELECT 
    v.categoria,
    v.bruto AS revenue_bruto,
    COALESCE(d.devuelto, 0) AS revenue_devuelto,
    ROUND((COALESCE(d.devuelto, 0) / NULLIF(v.bruto, 0)) * 100, 2) AS tasa_devolucion_porcentaje
FROM cat_ventas v
LEFT JOIN cat_devoluciones d ON v.categoria = d.categoria
ORDER BY revenue_bruto DESC;


-- ============================================================================
-- PREGUNTA 3: Top 10 productos con mayor revenue neto y Top 10 con mayor tasa de devolución
-- ============================================================================
-- PARTE A: Top 10 Revenue Neto
WITH prod_neto AS (
    SELECT 
        v.producto_key,
        MAX(p.descripcion) AS descripcion,
        SUM(v.revenue_bruto) - COALESCE((SELECT SUM(d.revenue_devuelto) FROM fct_devoluciones d WHERE d.producto_key = v.producto_key), 0) AS revenue_neto
    FROM fct_ventas v
    JOIN dim_productos p ON v.producto_key = p.producto_key
    GROUP BY v.producto_key
)
SELECT * FROM prod_neto ORDER BY revenue_neto DESC LIMIT 10;

-- PARTE B: Top 10 Tasa de Devolución (Filtrando productos con un mínimo significativo de ventas)
SELECT 
    v.producto_key,
    MAX(p.descripcion) AS descripcion,
    SUM(v.revenue_bruto) AS revenue_bruto,
    COALESCE(SUM(d.revenue_devuelto), 0) AS revenue_devuelto,
    ROUND((COALESCE(SUM(d.revenue_devuelto), 0) / NULLIF(SUM(v.revenue_bruto), 0)) * 100, 2) AS tasa_devolucion_porcentaje
FROM fct_ventas v
JOIN dim_productos p ON v.producto_key = p.producto_key
LEFT JOIN fct_devoluciones d ON v.producto_key = d.producto_key AND v.invoice_no = d.invoice_no
GROUP BY v.producto_key
HAVING SUM(v.revenue_bruto) > 500
ORDER BY tasa_devolucion_porcentaje DESC
LIMIT 10;


-- ============================================================================
-- PREGUNTA 4: Países con mayor concentración de transacciones y variación de ticket promedio
-- ============================================================================
SELECT 
    pais_key AS pais,
    COUNT(DISTINCT invoice_no) AS total_ordenes_unicas,
    COUNT(*) AS total_lineas_transaccion,
    ROUND(SUM(revenue_bruto) / NULLIF(COUNT(DISTINCT invoice_no), 0), 2) AS ticket_promedio_compra
FROM fct_ventas
GROUP BY pais_key
ORDER BY total_ordenes_unicas DESC;


-- ============================================================================
-- PREGUNTA 5: Comportamiento de compra entre clientes identificados y anónimos
-- ============================================================================
SELECT 
    c.tipo_cliente,
    COUNT(DISTINCT v.invoice_no) AS total_compras,
    SUM(v.cantidad) AS total_unidades_compradas,
    SUM(v.revenue_bruto) AS total_revenue_bruto,
    ROUND(AVG(v.precio_unitario), 2) AS precio_promedio_articulo,
    ROUND(SUM(v.revenue_bruto) / NULLIF(COUNT(DISTINCT v.invoice_no), 0), 2) AS ticket_promedio
FROM fct_ventas v
JOIN dim_clientes c ON v.cliente_key = c.cliente_key
GROUP BY c.tipo_cliente;


-- ============================================================================
-- PREGUNTA 6: Códigos únicos de producto totales y auditoría de descripciones
-- ============================================================================
-- Total de códigos únicos en el DW
SELECT COUNT(*) AS total_productos_unicos_catalogo FROM dim_productos;

-- Productos con descripciones genéricas o sin inicializar
SELECT * FROM dim_productos WHERE descripcion = 'PRODUCTO DESCONOCIDO';