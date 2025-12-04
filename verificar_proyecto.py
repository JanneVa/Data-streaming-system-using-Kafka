#!/usr/bin/env python3
"""
Script de verificación del proyecto según el cotejo.
Verifica que todos los componentes estén correctamente implementados.
"""
import os
import json
import sys
from pathlib import Path

# Colores para output
GREEN = '\033[92m'
RED = '\033[91m'
YELLOW = '\033[93m'
BLUE = '\033[94m'
RESET = '\033[0m'
BOLD = '\033[1m'

def print_header(text):
    """Imprime un encabezado formateado."""
    print(f"\n{BOLD}{BLUE}{'='*80}{RESET}")
    print(f"{BOLD}{BLUE}{text}{RESET}")
    print(f"{BOLD}{BLUE}{'='*80}{RESET}\n")

def print_success(text):
    """Imprime un mensaje de éxito."""
    print(f"{GREEN}✓{RESET} {text}")

def print_error(text):
    """Imprime un mensaje de error."""
    print(f"{RED}✗{RESET} {text}")

def print_warning(text):
    """Imprime un mensaje de advertencia."""
    print(f"{YELLOW}⚠{RESET} {text}")

def check_file_exists(filepath, description):
    """Verifica que un archivo exista."""
    if Path(filepath).exists():
        print_success(f"{description}: {filepath}")
        return True
    else:
        print_error(f"{description}: {filepath} - NO ENCONTRADO")
        return False

def check_json_file(filepath, min_items=None, description=""):
    """Verifica que un archivo JSON exista y tenga el contenido esperado."""
    if not Path(filepath).exists():
        print_error(f"{description}: {filepath} - NO ENCONTRADO")
        return False
    
    try:
        with open(filepath, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        if min_items and len(data) < min_items:
            print_error(f"{description}: {filepath} - Solo tiene {len(data)} items, se requieren al menos {min_items}")
            return False
        
        print_success(f"{description}: {filepath} ({len(data)} items)")
        return True
    except json.JSONDecodeError as e:
        print_error(f"{description}: {filepath} - JSON inválido: {e}")
        return False
    except Exception as e:
        print_error(f"{description}: {filepath} - Error: {e}")
        return False

def check_python_imports():
    """Verifica que las dependencias de Python estén instaladas."""
    required_modules = [
        'kafka',
        'dotenv',
        'faker',
        'pandas',
        'tabulate'
    ]
    
    all_ok = True
    for module in required_modules:
        try:
            if module == 'dotenv':
                __import__('dotenv')
            elif module == 'kafka':
                from kafka import KafkaProducer, KafkaConsumer
            else:
                __import__(module)
            print_success(f"Módulo '{module}' instalado")
        except ImportError:
            print_error(f"Módulo '{module}' NO instalado")
            all_ok = False
    
    return all_ok

def check_code_structure():
    """Verifica la estructura del código."""
    required_files = [
        ('src/config.py', 'Configuración'),
        ('src/utils.py', 'Utilidades'),
        ('src/producer.py', 'Producer'),
        ('src/consumer.py', 'Consumer'),
        ('src/create_topics.py', 'Creación de topics'),
    ]
    
    all_ok = True
    for filepath, description in required_files:
        if not check_file_exists(filepath, description):
            all_ok = False
    
    return all_ok

def main():
    """Función principal de verificación."""
    print_header("VERIFICACIÓN DEL PROYECTO KAFKA - LISTA DE COTEJO")
    
    project_root = Path(__file__).parent
    os.chdir(project_root)
    
    scores = {
        'infraestructura': 0,
        'modelado': 0,
        'producers': 0,
        'consumers': 0,
        'visualizacion': 0,
        'calidad': 0
    }
    
    # 1. INFRAESTRUCTURA Y CONFIGURACIÓN (10 puntos)
    print_header("1. INFRAESTRUCTURA Y CONFIGURACIÓN (10 puntos)")
    
    infra_checks = [
        check_file_exists('docker-compose.yml', 'Docker Compose'),
        check_file_exists('venv/bin/activate', 'Entorno virtual (venv)') or check_file_exists('.venv/bin/activate', 'Entorno virtual (.venv)'),
        check_file_exists('.env', 'Archivo .env'),
        check_file_exists('requirements.txt', 'requirements.txt'),
        check_file_exists('README.md', 'README.md'),
    ]
    
    if all(infra_checks):
        scores['infraestructura'] = 10
        print_success("✓ Infraestructura completa (10/10 puntos)")
    else:
        print_warning("⚠ Infraestructura incompleta")
    
    # Verificar dependencias
    print("\nVerificando dependencias de Python:")
    check_python_imports()
    
    # 2. MODELADO DE DATOS Y ESTRUCTURA (10 puntos)
    print_header("2. MODELADO DE DATOS Y ESTRUCTURA (10 puntos)")
    
    modelado_checks = [
        check_json_file('data/products.json', min_items=8, description='products.json'),
        check_json_file('data/users.json', min_items=1, description='users.json'),
        check_file_exists('src/create_topics.py', 'Script de creación de topics'),
    ]
    
    # Verificar estructura de eventos en producer
    try:
        with open('src/producer.py', 'r', encoding='utf-8') as f:
            producer_code = f.read()
            required_fields = ['event_id', 'timestamp', 'event_type', 'user_id', 'product_id']
            has_all_fields = all(field in producer_code for field in required_fields)
            if has_all_fields:
                print_success("Estructura de eventos JSON bien definida")
                modelado_checks.append(True)
            else:
                print_error("Estructura de eventos incompleta")
                modelado_checks.append(False)
    except Exception as e:
        print_error(f"Error verificando estructura de eventos: {e}")
        modelado_checks.append(False)
    
    if all(modelado_checks):
        scores['modelado'] = 10
        print_success("✓ Modelado de datos completo (10/10 puntos)")
    else:
        print_warning("⚠ Modelado de datos incompleto")
    
    # 3. PRODUCERS - GENERACIÓN DE EVENTOS (10 puntos)
    print_header("3. PRODUCERS - GENERACIÓN DE EVENTOS (10 puntos)")
    
    producer_checks = [
        check_file_exists('src/producer.py', 'Producer individual'),
        check_file_exists('run_producers.py', 'Script para múltiples producers'),
    ]
    
    # Verificar tipos de eventos
    try:
        with open('src/utils.py', 'r', encoding='utf-8') as f:
            utils_code = f.read()
            event_types = ['view', 'add_to_cart', 'remove_from_cart']
            has_all_types = all(event_type in utils_code for event_type in event_types)
            if has_all_types:
                print_success("Múltiples tipos de eventos implementados (view, add_to_cart, remove_from_cart)")
                producer_checks.append(True)
            else:
                print_error("Faltan tipos de eventos")
                producer_checks.append(False)
    except Exception as e:
        print_error(f"Error verificando tipos de eventos: {e}")
        producer_checks.append(False)
    
    if all(producer_checks):
        scores['producers'] = 10
        print_success("✓ Producers completos (10/10 puntos)")
    else:
        print_warning("⚠ Producers incompletos")
    
    # 4. CONSUMERS - PROCESAMIENTO DE DATOS (10 puntos)
    print_header("4. CONSUMERS - PROCESAMIENTO DE DATOS (10 puntos)")
    
    consumer_checks = [
        check_file_exists('src/consumer.py', 'Consumer funcional'),
    ]
    
    # Verificar funcionalidades del consumer
    try:
        with open('src/consumer.py', 'r', encoding='utf-8') as f:
            consumer_code = f.read()
            checks = {
                'Lee topic product-events': 'product-events' in consumer_code or 'TOPIC_PRODUCT_EVENTS' in consumer_code,
                'Calcula métricas': 'event_counts' in consumer_code or 'metrics' in consumer_code.lower(),
                'Segmentación de usuarios': 'region' in consumer_code.lower() or 'customer_type' in consumer_code.lower(),
                'Visualización de resultados': 'tabulate' in consumer_code or 'display' in consumer_code.lower(),
            }
            
            for check_name, result in checks.items():
                if result:
                    print_success(f"{check_name}")
                    consumer_checks.append(True)
                else:
                    print_error(f"{check_name} - NO ENCONTRADO")
                    consumer_checks.append(False)
    except Exception as e:
        print_error(f"Error verificando consumer: {e}")
    
    if all(consumer_checks):
        scores['consumers'] = 10
        print_success("✓ Consumers completos (10/10 puntos)")
    else:
        print_warning("⚠ Consumers incompletos")
    
    # 5. VISUALIZACIÓN Y MONITOREO (5 puntos)
    print_header("5. VISUALIZACIÓN Y MONITOREO (5 puntos)")
    
    print_warning("Esta sección requiere verificación manual:")
    print("  - Kafka UI debe estar accesible en http://localhost:8080")
    print("  - Debe mostrar topics correctamente")
    print("  - Debe visualizar mensajes en tiempo real")
    print("  - Debe mostrar particiones y offsets")
    print("\nPara verificar:")
    print("  1. Ejecuta: docker-compose up -d")
    print("  2. Abre: http://localhost:8080")
    print("  3. Ejecuta producer y consumer para generar eventos")
    
    # 6. CALIDAD DE CÓDIGO Y DOCUMENTACIÓN (5 puntos)
    print_header("6. CALIDAD DE CÓDIGO Y DOCUMENTACIÓN (5 puntos)")
    
    calidad_checks = [
        check_file_exists('src/__init__.py', 'Paquete Python estructurado'),
        check_file_exists('README.md', 'Documentación README'),
    ]
    
    # Verificar docstrings
    try:
        files_to_check = ['src/producer.py', 'src/consumer.py', 'src/config.py', 'src/utils.py']
        has_docstrings = True
        for filepath in files_to_check:
            if Path(filepath).exists():
                with open(filepath, 'r', encoding='utf-8') as f:
                    content = f.read()
                    if '"""' in content or "'''" in content:
                        print_success(f"Docstrings en {Path(filepath).name}")
                    else:
                        print_warning(f"Faltan docstrings en {Path(filepath).name}")
                        has_docstrings = False
        
        if has_docstrings:
            calidad_checks.append(True)
    except Exception as e:
        print_error(f"Error verificando docstrings: {e}")
    
    if all(calidad_checks):
        scores['calidad'] = 5
        print_success("✓ Calidad de código completa (5/5 puntos)")
    else:
        print_warning("⚠ Calidad de código puede mejorarse")
    
    # RESUMEN
    print_header("RESUMEN DE VERIFICACIÓN")
    
    total_score = sum(scores.values())
    max_score = 50
    
    print(f"\n{BOLD}Puntuación estimada: {total_score}/{max_score} puntos{RESET}\n")
    
    print("Desglose:")
    print(f"  1. Infraestructura y Configuración: {scores['infraestructura']}/10")
    print(f"  2. Modelado de Datos y Estructura: {scores['modelado']}/10")
    print(f"  3. Producers - Generación de Eventos: {scores['producers']}/10")
    print(f"  4. Consumers - Procesamiento de Datos: {scores['consumers']}/10")
    print(f"  5. Visualización y Monitoreo: {scores['visualizacion']}/5 (requiere verificación manual)")
    print(f"  6. Calidad de Código y Documentación: {scores['calidad']}/5")
    
    print(f"\n{BOLD}Próximos pasos:{RESET}")
    print("  1. Verificar que Kafka UI esté funcionando (http://localhost:8080)")
    print("  2. Ejecutar producer: python src/producer.py")
    print("  3. Ejecutar consumer: python src/consumer.py")
    print("  4. Verificar visualización en tiempo real en Kafka UI")
    print("  5. Capturar evidencia de monitoreo de particiones y offsets")
    
    return 0 if total_score >= 45 else 1

if __name__ == '__main__':
    sys.exit(main())

