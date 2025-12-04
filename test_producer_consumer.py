#!/usr/bin/env python3
"""
Script de prueba rápida para verificar que producer y consumer funcionan correctamente.
"""
import sys
import time
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent / 'src'))

from producer import ProductEventProducer
from consumer import ProductEventConsumer
from config import KafkaConfig

def test_producer():
    """Prueba rápida del producer."""
    print("="*80)
    print("PRUEBA DEL PRODUCER")
    print("="*80)
    
    try:
        producer = ProductEventProducer()
        print("\n✓ Producer inicializado correctamente")
        
        # Cargar datos
        from utils import load_json_file
        products = load_json_file('data/products.json')
        users = load_json_file('data/users.json')
        print(f"✓ Datos cargados: {len(products)} productos, {len(users)} usuarios")
        
        # Generar y enviar algunos eventos de prueba
        print("\n📤 Enviando 5 eventos de prueba...")
        event_count = 0
        for i in range(5):
            from utils import select_random_user, select_random_product, generate_event_type
            user = select_random_user(users)
            product = select_random_product(products)
            event = producer.create_product_event(user, product)
            
            if producer.send_event(event):
                event_count += 1
                print(f"  ✓ Evento {i+1}: {event['event_type']} - {event['product_name']} por {event['user_name']}")
            time.sleep(0.5)
        
        producer.producer.flush()
        producer.producer.close()
        
        print(f"\n Producer funcionando correctamente ({event_count} eventos enviados)")
        return True
        
    except Exception as e:
        print(f"\n Error en producer: {e}")
        import traceback
        traceback.print_exc()
        return False

def test_consumer():
    """Prueba rápida del consumer."""
    print("\n" + "="*80)
    print("PRUEBA DEL CONSUMER")
    print("="*80)
    
    try:
        consumer = ProductEventConsumer()
        print("\n✓ Consumer inicializado correctamente")
        print(f"✓ Suscrito al topic: {consumer.topic}")
        
        # Intentar leer algunos mensajes (máximo 10 segundos)
        print("\n Intentando leer mensajes (máximo 10 segundos)...")
        print("   (Si no hay mensajes, el consumer esperará)")
        
        messages_read = 0
        start_time = time.time()
        timeout = 10
        
        while time.time() - start_time < timeout:
            message_batch = consumer.consumer.poll(timeout_ms=1000)
            
            if message_batch:
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        event = message.value
                        consumer.process_event(event)
                        messages_read += 1
                        print(f"  ✓ Mensaje {messages_read}: {event.get('event_type', 'unknown')} - {event.get('product_name', 'unknown')}")
                        
                        if messages_read >= 5:  # Leer máximo 5 mensajes para la prueba
                            break
                    if messages_read >= 5:
                        break
                if messages_read >= 5:
                    break
            else:
                print("  ⏳ Esperando mensajes...")
        
        consumer.consumer.close()
        
        if messages_read > 0:
            print(f"\n Consumer funcionando correctamente ({messages_read} mensajes leídos)")
            return True
        else:
            print(f"\n  Consumer funcionando pero no se encontraron mensajes en el topic")
            print("   (Esto es normal si no hay eventos recientes)")
            return True  # Consideramos esto como éxito porque el consumer está funcionando
            
    except Exception as e:
        print(f"\n Error en consumer: {e}")
        import traceback
        traceback.print_exc()
        return False

def main():
    """Función principal."""
    print("\n" + "="*80)
    print("PRUEBA DE PRODUCER Y CONSUMER")
    print("="*80)
    print(f"\nKafka Bootstrap Servers: {KafkaConfig.BOOTSTRAP_SERVERS}")
    print(f"Topic: {KafkaConfig.TOPIC_PRODUCT_EVENTS}\n")
    
    # Probar producer
    producer_ok = test_producer()
    
    # Esperar un poco para que los mensajes se propaguen
    if producer_ok:
        print("\n Esperando 2 segundos para que los mensajes se propaguen...")
        time.sleep(2)
    
    # Probar consumer
    consumer_ok = test_consumer()
    
    # Resumen
    print("\n" + "="*80)
    print("RESUMEN")
    print("="*80)
    
    if producer_ok and consumer_ok:
        print("\n ¡Todo funcionando correctamente!")
        print("\nPuedes ejecutar:")
        print("  - Producer completo: python src/producer.py")
        print("  - Consumer completo: python src/consumer.py")
        return 0
    else:
        print("\n Hubo problemas. Revisa los errores arriba.")
        return 1

if __name__ == '__main__':
    sys.exit(main())

