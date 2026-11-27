# Librería para trabajar con datos JSON
import json

# Librería para consumir mensajes de Kafka
from kafka import KafkaConsumer

# Deserializar la clave de bytes UTF-8 a texto
def deserializar_clave(clave):
    return clave.decode("utf-8")


# Deserializar el valor JSON a un diccionario de Python
def deserializar_valor(valor):
    return json.loads(valor.decode("utf-8"))

# Activar temporalmente los registros de depuración
#logging.basicConfig(level=logging.DEBUG)

# Configuración del consumidor de Kafka
consumer = KafkaConsumer(
    "telemetria-frio",
    bootstrap_servers="127.0.0.1:9092",
    group_id="grupo-alertas-frio",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    key_deserializer=deserializar_clave,
    value_deserializer=deserializar_valor
)

# Comprobación temporal de la conexión
print("Consumidor conectado correctamente a Kafka")
#consumer.close()

# Recibir los mensajes almacenados en Kafka
try:
    for mensaje in consumer:

        # Recuperar la clave del mensaje
        vehiculo = mensaje.key

        # Recuperar el diccionario con los datos de telemetría
        evento = mensaje.value

        # Obtener la temperatura del evento
        temperatura = evento["temp_c"]

        # Obtener la partición y el offset del mensaje
        particion = mensaje.partition
        offset = mensaje.offset

        # Mostrar la información recibida
        print(
            f"Vehículo: {vehiculo} | "
            f"Temperatura: {temperatura} °C | "
            f"Partición: {particion} | "
            f"Offset: {offset}"
        )
                # Detectar una anomalía en la temperatura
        if temperatura > -18.0:
            print(f"!!! ALERTA: {vehiculo} supera el límite de temperatura !!!")

            # Crear una copia del evento original
            alerta = evento.copy()

            # Añadir la partición y el offset
            alerta["particion"] = particion
            alerta["offset"] = offset

            # Abrir el fichero en modo append
            with open("evidencias/alertas_detectadas.log", "a", encoding="utf-8") as fichero:

                # Escribir la alerta en formato JSON
                fichero.write(json.dumps(alerta) + "\n")

                # Volcar los datos del búfer al fichero
                fichero.flush()

        # Confirmar el offset después de procesar el mensaje
        consumer.commit()

# Capturar la interrupción mediante Ctrl + C
except KeyboardInterrupt:
    print("Consumidor detenido por el usuario")

# Cerrar la conexión con Kafka
finally:
    consumer.close()
    print("Conexión con Kafka cerrada correctamente")