"""
Generador de Datos Sintéticos
=============================
Genera un archivo CSV con datos de ventas ficticios pero realistas.

Uso:
    python generate_synthetic_data.py
"""

import os
import random
from datetime import datetime, timedelta
from typing import List, Dict, Any

import numpy as np
import pandas as pd
from faker import Faker

from config import synthetic_config, etl_config


# Inicializar Faker para datos en español
fake = Faker('es_ES')
Faker.seed(synthetic_config.random_seed)
random.seed(synthetic_config.random_seed)
np.random.seed(synthetic_config.random_seed)


def generate_date_range(start_date: str, end_date: str, n: int) -> List[datetime]:
    """Genera fechas aleatorias en un rango"""
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    delta = end - start
    
    dates = []
    for _ in range(n):
        random_days = random.randint(0, delta.days)
        dates.append(start + timedelta(days=random_days))
    
    return dates


def get_price_by_product(producto: str) -> float:
    """Retorna un precio base según el producto"""
    price_ranges = {
        "Laptop": (2500, 8000),
        "Monitor": (800, 2500),
        "Teclado": (100, 500),
        "Mouse": (50, 300),
        "Auriculares": (200, 1500),
        "Webcam": (150, 600),
        "SSD": (200, 800),
        "RAM": (150, 600),
        "Impresora": (400, 2000)
    }
    
    for key, (min_price, max_price) in price_ranges.items():
        if key in producto:
            return round(random.uniform(min_price, max_price), 2)
    
    return round(random.uniform(100, 1000), 2)


def get_category_by_product(producto: str) -> str:
    """Asigna categoría basada en el nombre del producto"""
    category_map = {
        "Laptop": "Laptops",
        "Monitor": "Monitores",
        "Teclado": "Periféricos",
        "Mouse": "Periféricos",
        "Auriculares": "Periféricos",
        "Webcam": "Periféricos",
        "SSD": "Almacenamiento",
        "RAM": "Componentes",
        "Impresora": "Impresoras"
    }
    
    for key, category in category_map.items():
        if key in producto:
            return category
    
    return random.choice(synthetic_config.categorias)


def introduce_data_quality_issues(df: pd.DataFrame) -> pd.DataFrame:
    """
    Introduce problemas de calidad de datos intencionales
    para hacer el ETL más realista.
    """
    df = df.copy()
    n = len(df)
    
    # 1. Valores nulos aleatorios (2% de los datos)
    null_indices = random.sample(range(n), int(n * 0.02))
    columns_for_nulls = ['vendedor', 'cliente_id']
    for idx in null_indices:
        col = random.choice(columns_for_nulls)
        df.loc[idx, col] = None
    
    # 2. Espacios extra en algunos campos (1%)
    space_indices = random.sample(range(n), int(n * 0.01))
    for idx in space_indices:
        df.loc[idx, 'producto'] = f"  {df.loc[idx, 'producto']}  "
    
    # 3. Mayúsculas inconsistentes en región (1%)
    case_indices = random.sample(range(n), int(n * 0.01))
    for idx in case_indices:
        df.loc[idx, 'region'] = df.loc[idx, 'region'].upper()
    
    # 4. Cantidades negativas (errores de entrada) - 0.5%
    negative_indices = random.sample(range(n), int(n * 0.005))
    for idx in negative_indices:
        df.loc[idx, 'cantidad'] = -abs(df.loc[idx, 'cantidad'])
    
    # 5. Fechas con formato incorrecto (algunos como string)
    date_indices = random.sample(range(n), int(n * 0.01))
    for idx in date_indices:
        original_date = df.loc[idx, 'fecha']
        # Formato diferente
        df.loc[idx, 'fecha'] = original_date.strftime('%d/%m/%Y')
    
    # 6. Duplicados intencionales (0.5%)
    dup_indices = random.sample(range(n-10), int(n * 0.005))
    for idx in dup_indices:
        # Copiar la fila a otra posición
        df = pd.concat([df, df.iloc[[idx]]], ignore_index=True)
    
    return df


def generate_synthetic_sales_data(n_records: int) -> pd.DataFrame:
    """Genera el dataset completo de ventas sintéticas"""
    
    print(f"📊 Generando {n_records:,} registros sintéticos...")
    
    # Generar fechas (últimos 2 años)
    end_date = datetime.now()
    start_date = end_date - timedelta(days=730)
    fechas = generate_date_range(
        start_date.strftime("%Y-%m-%d"),
        end_date.strftime("%Y-%m-%d"),
        n_records
    )
    
    # Generar datos
    data = []
    vendedores = [fake.name() for _ in range(20)]  # Pool de 20 vendedores
    
    for i, fecha in enumerate(fechas):
        producto = random.choice(synthetic_config.productos)
        cantidad = random.randint(1, 10)
        precio_unitario = get_price_by_product(producto)
        
        record = {
            'fecha': fecha,
            'producto': producto,
            'categoria': get_category_by_product(producto),
            'cantidad': cantidad,
            'precio_unitario': precio_unitario,
            'total': round(cantidad * precio_unitario, 2),
            'cliente_id': f"CLI-{random.randint(10000, 99999)}",
            'region': random.choice(synthetic_config.regiones),
            'vendedor': random.choice(vendedores)
        }
        data.append(record)
        
        # Mostrar progreso cada 2000 registros
        if (i + 1) % 2000 == 0:
            print(f"   Generados: {i + 1:,} / {n_records:,}")
    
    df = pd.DataFrame(data)
    
    # Introducir problemas de calidad de datos
    print("🔧 Introduciendo problemas de calidad de datos...")
    df = introduce_data_quality_issues(df)
    
    return df


def save_to_csv(df: pd.DataFrame, filepath: str) -> None:
    """Guarda el DataFrame a CSV"""
    
    # Crear directorio si no existe
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    
    # Guardar CSV
    df.to_csv(filepath, index=False, encoding='utf-8')
    
    # Calcular tamaño del archivo
    file_size = os.path.getsize(filepath)
    file_size_mb = file_size / (1024 * 1024)
    
    print(f"\n✅ Archivo guardado: {filepath}")
    print(f"   Registros: {len(df):,}")
    print(f"   Tamaño: {file_size_mb:.2f} MB")
    print(f"   Columnas: {list(df.columns)}")


def main():
    """Función principal"""
    print("=" * 60)
    print("GENERADOR DE DATOS SINTÉTICOS")
    print("=" * 60)
    print()
    
    # Generar datos
    df = generate_synthetic_sales_data(synthetic_config.num_records)
    
    # Guardar a CSV
    save_to_csv(df, etl_config.csv_path)
    
    # Mostrar preview
    print("\n📋 Preview de los datos:")
    print("-" * 60)
    print(df.head(10).to_string(index=False))
    
    # Estadísticas
    print("\n📈 Estadísticas:")
    print("-" * 60)
    print(f"   Rango de fechas: {df['fecha'].min()} a {df['fecha'].max()}")
    print(f"   Total de ventas: S/. {df['total'].sum():,.2f}")
    print(f"   Ticket promedio: S/. {df['total'].mean():,.2f}")
    print(f"   Productos únicos: {df['producto'].nunique()}")
    print(f"   Clientes únicos: {df['cliente_id'].nunique()}")
    
    print("\n" + "=" * 60)
    print("✅ GENERACIÓN COMPLETADA")
    print("=" * 60)


if __name__ == "__main__":
    main()
