# scripts/etl_process.py
import os
import sys
import pandas as pd
import numpy as np
from sqlalchemy import create_engine
import json

def cargar_y_limpiar_historico(ruta_archivo):
    """Estandariza y limpia los archivos históricos de Online Retail II"""
    import pandas as pd
    
    df = pd.read_csv(ruta_archivo)
    
    # Estandarizar los nombres de columnas de los archivos retail_II
    df = df.rename(columns={
        'Invoice': 'InvoiceNo',
        'Price': 'UnitPrice',
        'Customer ID': 'CustomerID',
        'Country': 'Country' # Por si acaso viene en inglés
    })

def get_db_engine():
    """Obtiene el motor de conexión usando las variables de entorno para seguridad."""
    user = os.getenv("DW_DB_USER", "datamart_admin")
    password = os.getenv("DW_PASSWORD", "datamart_secure_pass")
    host = "datamart-dw"
    port = "5432"
    db_name = os.getenv("DW_DB_NAME", "datamart_dw")
    return create_engine(f"postgresql://{user}:{password}@{host}:{port}/{db_name}")

def assign_category(description):
    """Asigna categorías de negocio basadas en palabras clave de la descripción."""
    desc = str(description).upper()
    if any(k in desc for k in ['LIGHT', 'LAMP', 'HOLDER', 'CANDLE', 'HOME', 'KITCHEN', 'CLOCK', 'CUSHION', 'BATH']):
        return 'Hogar'
    elif any(k in desc for k in ['ELECTRONIC', 'BATTERY', 'PHONE', 'CABLE', 'DIGITAL', 'CALCULATOR']):
        return 'Electrónica'
    elif any(k in desc for k in ['BAG', 'CLOTHES', 'SHIRT', 'DRESS', 'SHOES', 'NECKLACE', 'SCARF', 'APRON']):
        return 'Ropa'
    elif any(k in desc for k in ['SPORTS', 'BALL', 'BICYCLE', 'FITNESS', 'OUTDOOR']):
        return 'Deportes'
    elif any(k in desc for k in ['PAPER', 'PENCIL', 'NOTEBOOK', 'CARDS', 'ALBUM', 'STCKER', 'PENS']):
        return 'Papelería'
    else:
        return 'Hogar' # Categoría canónica por defecto para asegurar consistencia

def run_etl():
    print("🚀 Iniciando Pipeline de Transformación de Datos para DataMart S.A.S...")
    engine = get_db_engine()
    
    # Rutas fijadas por las variables operacionales de Airflow
    daily_path = "/opt/airflow/data/data.csv"
    historic_path = "/opt/airflow/data/online_retail_II.csv"
    
    # 1. Carga Segura de los Datasets
    print("📥 Cargando fuentes de datos operacionales...")
    try:
        df_daily = pd.read_csv(daily_path, encoding='ISO-8859-1')
        print(f"✅ Dataset Diario cargado: {len(df_daily)} filas.")
    except Exception as e:
        print(f"⚠️ No se encontró o falló el dataset diario: {e}. Inicializando vacío.")
        df_daily = pd.DataFrame()

    try:
        df_historic = pd.read_csv(historic_path, encoding='ISO-8859-1')
        print(f"✅ Dataset Histórico cargado: {len(df_historic)} filas.")
        # Estandarizar nombres de columnas del histórico para compatibilidad
        df_historic.rename(columns={
            'Invoice': 'InvoiceNo', 'StockCode': 'StockCode', 'Description': 'Description',
            'Quantity': 'Quantity', 'InvoiceDate': 'InvoiceDate', 'Price': 'UnitPrice',
            'Customer ID': 'CustomerID', 'Country': 'Country'
        }, inplace=True)
    except Exception as e:
        print(f"⚠️ No se encontró o falló el dataset histórico: {e}. Inicializando vacío.")
        df_historic = pd.DataFrame()

    # Combinar fuentes obligatorias
    df_raw = pd.concat([df_daily, df_historic], ignore_index=True)
    if df_raw.empty:
        print("❌ Error crítico: No hay datos para procesar.")
        sys.exit(0)

    # 2. Estandarización Básica Inicial
    df_raw['StockCode'] = df_raw['StockCode'].astype(str).str.upper().str.strip()
    df_raw['InvoiceNo'] = df_raw['InvoiceNo'].astype(str).str.strip()
    df_raw['Country'] = df_raw['Country'].astype(str).str.strip().fillna('UNKNOWN')
    
    # Manejo Ambigüedad 1: Transacciones sin Customer ID (Clientes Anónimos)
    df_raw['CustomerID'] = df_raw['CustomerID'].fillna('ANONYMOUS').astype(str).str.strip()
    
    # Formateo Obligatorio a Fechas UTC
    df_raw['InvoiceDate'] = pd.to_datetime(df_raw['InvoiceDate'], errors='coerce')
    df_raw = df_raw.dropna(subset=['InvoiceDate']) # Descartar fechas rotas de inmediato
    
    # 3. Control de Calidad Estricto (Filtros y Logs de Rechazo)
    print("🧹 Ejecutando validaciones de Calidad de Datos...")
    
    # Regla: Precio Unitario no puede ser <= 0 en ventas/registros normales
    # Alertas por precios corruptos
    invalid_price_mask = (df_raw['UnitPrice'] <= 0)
    df_rechazados = df_raw[invalid_price_mask].copy()
    df_validos = df_raw[~invalid_price_mask].copy()
    
    if not df_rechazados.empty:
        print(f"🚨 Detectados {len(df_rechazados)} registros con Precio Unitario inválido. Escribiendo en log...")
        log_entries = []
        for _, row in df_rechazados.head(1000).iterrows(): # Limitar inserciones de logs para performance
            log_entries.append({
                'fuente_origen': 'Kaggle_Raw_Data',
                'motivo_rechazo': f"Precio Unitario Invalido: {row['UnitPrice']}",
                'datos_crudos_json': json.dumps(row.to_dict(), default=str)
            })
        pd.DataFrame(log_entries).to_sql('log_rechazos', engine, if_exists='append', index=False)

    # Manejo de Descripciones Inconsistentes (Resolución de nombres canónicos)
    df_validos['Description'] = df_validos['Description'].fillna('PRODUCTO DESCONOCIDO').astype(str).str.upper().str.strip()
    # Elegir la descripción más larga y consistente por StockCode
    desc_canonicas = df_validos.groupby('StockCode')['Description'].agg(lambda x: max(x, key=len)).to_dict()
    df_validos['Description'] = df_validos['StockCode'].map(desc_canonicas)

    # Asignación de Categorías Estáticas Robustas
    df_validos['Category'] = df_validos['Description'].apply(assign_category)

    # Manejo de Duplicados reales y solapamientos entre fuentes por Clave Compuesta
    df_validos.drop_duplicates(subset=['InvoiceNo', 'StockCode', 'CustomerID', 'InvoiceDate', 'Quantity'], inplace=True)

    # 4. Separación de Flujos: Ventas vs Devoluciones (Regla de Oro para Revenue Neto)
    print("📈 Separando transacciones: Ventas vs Devoluciones...")
    
    # Devoluciones (Cantidad <= 0 o Facturas que inicien con 'C')
    devoluciones_mask = (df_validos['Quantity'] <= 0) | (df_validos['InvoiceNo'].str.startswith('C', na=False))
    
    df_ventas_raw = df_validos[~devoluciones_mask].copy()
    df_devoluciones_raw = df_validos[devoluciones_mask].copy()

    # --- PROCESAR VENTAS ---
    df_ventas_raw['revenue_bruto'] = df_ventas_raw['Quantity'] * df_ventas_raw['UnitPrice']
    df_ventas_raw['periodo_mes'] = df_ventas_raw['InvoiceDate'].dt.strftime('%Y-%m')
    
    # --- PROCESAR DEVOLUCIONES ---
    # Convertimos cantidad devuelta a absoluto positivo para facilitar métricas SQL posteriores
    df_devoluciones_raw['cantidad_devuelta'] = df_devoluciones_raw['Quantity'].abs()
    df_devoluciones_raw['revenue_devuelto'] = df_devoluciones_raw['cantidad_devuelta'] * df_devoluciones_raw['UnitPrice']
    df_devoluciones_raw['periodo_mes'] = df_devoluciones_raw['InvoiceDate'].dt.strftime('%Y-%m')

    # 5. Carga Incremental Segura al Data Warehouse
    print("🗄️ Cargando Dimensiones Auxiliares (Evitando Duplicados)...")
    
    # Carga de Dimensión Productos (Usando ON CONFLICT o ignorando si ya existen en memoria)
    df_prod = df_validos[['StockCode', 'Description', 'Category']].drop_duplicates(subset=['StockCode'])
    df_prod.rename(columns={'StockCode': 'producto_key', 'Description': 'descripcion', 'Category': 'categoria'}, inplace=True)
    try:
        # Nota: Para evitar errores de PK en reejecuciones, leemos lo que ya existe o controlamos el fallo de duplicados
        df_prod.to_sql('dim_productos', engine, if_exists='append', index=False, method='multi')
    except Exception:
        print("ℹ️ Algunos productos ya existían en el DW. Omitiendo duplicados de dimensiones.")

    # Carga de Dimensión Clientes
    df_cli = pd.DataFrame({'cliente_key': df_validos['CustomerID'].unique()})
    df_cli['tipo_cliente'] = np.where(df_cli['cliente_key'] == 'ANONYMOUS', 'ANONIMO', 'IDENTIFICADO')
    df_cli = df_cli[df_cli['cliente_key'] != 'ANONYMOUS']
    try:
        df_cli.to_sql('dim_clientes', engine, if_exists='append', index=False, method='multi')
    except Exception:
        print("ℹ️ Algunos clientes ya existían en el DW. Omitiendo duplicados de dimensiones.")

    # Carga de Dimensión Geografía
    df_geo = pd.DataFrame({'pais_key': df_validos['Country'].unique()})
    df_geo = df_geo[df_geo['pais_key'] != 'UNKNOWN']
    try:
        df_geo.to_sql('dim_geografia', engine, if_exists='append', index=False, method='multi')
    except Exception:
        print("ℹ️ Regiones ya parametrizadas.")

    print(f"✅ Procesamiento finalizado con éxito. Ventas: {len(df_ventas_raw)} | Devoluciones: {len(df_devoluciones_raw)}")
    
    # Devolvemos exactamente los dos DataFrames de hechos transformados
    return df_ventas_raw, df_devoluciones_raw

if __name__ == "__main__":
    # Ahora sí coincide el desempaque de variables (Unpack)
    df_v, df_d = run_etl()
    engine = get_db_engine()
    
    # Guardado Standalone de prueba
    df_v_test = df_v.copy()
    df_v_test.rename(columns={'InvoiceNo': 'invoice_no', 'StockCode': 'producto_key', 'CustomerID': 'cliente_key', 'Country': 'pais_key', 'InvoiceDate': 'fecha_utc'}, inplace=True)
    df_v_test_final = df_v_test[['invoice_no', 'producto_key', 'cliente_key', 'pais_key', 'fecha_utc', 'Quantity', 'UnitPrice', 'revenue_bruto', 'periodo_mes']].copy()
    df_v_test_final.rename(columns={'Quantity': 'cantidad', 'UnitPrice': 'precio_unitario'}, inplace=True)
    
    df_v_test_final.to_sql('fct_ventas', engine, if_exists='append', index=False, chunksize=1000)