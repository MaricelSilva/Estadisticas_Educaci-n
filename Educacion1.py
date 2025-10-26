import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import logging

# Configurar logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("EducationDataGenerator")

class EducationDataGenerator:
    def __init__(self, max_retries=3):
        self.municipios = ["BOGOTA", "MEDELLIN", "CALI", "BARRANQUILLA", "CARTAGENA", 
                          "CUCUTA", "BUCARAMANGA", "VILLAVICENCIO", "IBAGUE", "MANIZALES"]
        self.sectores = ["OFICIAL", "NO OFICIAL"]
        self.niveles = ["PREESCOLAR", "BASICA_PRIMARIA"]
        self.max_retries = max_retries
        self.producer = None
        self.connect_to_kafka()
    
    def connect_to_kafka(self):
        """Intentar conectar a Kafka con reintentos"""
        for attempt in range(self.max_retries):
            try:
                logger.info(f"Intentando conectar a Kafka (intento {attempt + 1})...")
                self.producer = KafkaProducer(
                    bootstrap_servers=['localhost:9092'],
                    value_serializer=lambda x: json.dumps(x).encode('utf-8'),
                    request_timeout_ms=10000,
                    retries=3
                )
                logger.info("✅ Conectado a Kafka exitosamente")
                return
                
            except NoBrokersAvailable:
                logger.warning(f"❌ Kafka no disponible. Intento {attempt + 1}/{self.max_retries}")
                if attempt < self.max_retries - 1:
                    wait_time = (attempt + 1) * 5
                    logger.info(f"⏳ Esperando {wait_time} segundos antes de reintentar...")
                    time.sleep(wait_time)
                else:
                    logger.error("🚨 No se pudo conectar a Kafka después de varios intentos")
                    logger.info("💡 Ejecuta: ./iniciar_kafka.sh")
                    raise
    
    def generate_education_event(self):
        """Genera eventos simulados de datos educativos"""
        municipio = random.choice(self.municipios)
        sector = random.choice(self.sectores)
        nivel = random.choice(self.niveles)
        
        # Datos realistas basados en el sector y nivel
        if sector == "OFICIAL":
            matriculados = random.randint(100, 500)
            tasa_aprobacion = random.uniform(75, 95)
        else:
            matriculados = random.randint(50, 200)
            tasa_aprobacion = random.uniform(80, 98)
        
        aprobados = int(matriculados * (tasa_aprobacion / 100))
        docentes = max(1, matriculados // random.randint(20, 35))
        aulas = max(1, docentes + random.randint(-2, 3))
        
        return {
            "institucion_id": f"inst_{random.randint(1000, 9999)}",
            "municipio": municipio,
            "sector": sector,
            "nivel_educativo": nivel,
            "matriculados": matriculados,
            "aprobados": aprobados,
            "tasa_aprobacion": round(tasa_aprobacion, 2),
            "docentes": docentes,
            "aulas": aulas,
            "timestamp": datetime.now().isoformat(),
            "event_type": random.choice(["matricula", "evaluacion", "asignacion_docente"])
        }
    
    def start_streaming(self, interval=3):
        """Inicia el streaming de datos educativos"""
        if not self.producer:
            logger.error("No hay conexión a Kafka")
            return
        
        logger.info("Iniciando generación de datos educativos...")
        event_count = 0
        
        try:
            while True:
                event_data = self.generate_education_event()
                self.producer.send('educacion_colombia_events', value=event_data)
                event_count += 1
                
                logger.info(f"📚 Evento {event_count}: {event_data['municipio']} - {event_data['nivel_educativo']} - {event_data['matriculados']} estudiantes")
                
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info(f"🛑 Detenido. Total de eventos enviados: {event_count}")
        except Exception as e:
            logger.error(f"❌ Error durante el streaming: {e}")
        finally:
            if self.producer:
                self.producer.close()
                logger.info("🔌 Productor Kafka cerrado")

if __name__ == "__main__":
    print("🏫 GENERADOR DE DATOS EDUCATIVOS - COLOMBIA")
    print("=" * 50)
    
    try:
        generator = EducationDataGenerator()
        generator.start_streaming()
    except NoBrokersAvailable:
        print("\n🚨 ERROR: Kafka no está ejecutándose")
        print("💡 Solución:")
        print("   1. Ejecuta: ./iniciar_kafka.sh")
        print("   2. Espera 20 segundos")
        print("   3. Vuelve a ejecutar: python3 kafka_producer_educacion.py")
    except Exception as e:
        print(f"❌ Error inesperado: {e}")