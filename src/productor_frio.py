import json
from kafka import KafkaProducer
#librerias para generar los 60 eventos:
import random
import time
from datetime import datetime, timezone


# Serializar la clave en UTF-8
def serializar_clave(clave):
    return clave.encode("utf-8")


# Serializar el valor en JSON
def serializar_valor(valor):
    return json.dumps(valor).encode("utf-8")


# Configuración del productor de Kafka
producer = KafkaProducer(
    bootstrap_servers="127.0.0.1:9092",
    acks="all",

    # Convierte la clave de texto en bytes UTF-8
    key_serializer=serializar_clave,  # lambda k: k.encode("utf-8")

    # Convierte un diccionario de Python en JSON y después en bytes
    value_serializer=serializar_valor  # lambda v: json.dumps(v).encode("utf-8")
)

# Flota de camiones simulada
camiones = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"]

# Configuración de la simulación
total_eventos = 60
pausa = 0.5

#------------------------------
# Configuración de anomalías
total_anomalias = 7
contador_anomalias = 0

# Seleccionar las posiciones donde ocurrirán las anomalías

#posiciones_anomalas = random.sample(range(total_eventos), total_anomalias)

# Garantizar al menos una anomalía por cada vehículo
posiciones_anomalas = []

for indice in range(len(camiones)):

    # Obtener las posiciones de los eventos de cada camión
    posiciones_vehiculo = list(range(indice, total_eventos, len(camiones)))

    # random.choice(): selecciona una posición aleatoria
    # entre los eventos correspondientes al camión actual
    posicion = random.choice(posiciones_vehiculo)

    # append(): añade la posición seleccionada a la lista de anomalías
    posiciones_anomalas.append(posicion)


# Completar las anomalías restantes aleatoriamente

# while: repite el proceso hasta alcanzar las 7 anomalías
while len(posiciones_anomalas) < total_anomalias:

    # Genera una posición aleatoria entre 0 y 59
    posicion = random.randint(0, total_eventos - 1)

    # not in: comprueba que la posición no esté ya en la lista
    # para evitar generar anomalías en posiciones duplicadas
    if posicion not in posiciones_anomalas:

        # Añade la nueva posición a la lista
        posiciones_anomalas.append(posicion)

#------------------------------
# # Simulación y generación de los 60 eventos de telemetría (Prueba de selección de camiones)
for i in range(total_eventos):
    vehiculo = camiones[i % len(camiones)]

    # temperatura = round(random.uniform(-25.0, -18.0), 1)
    #---------aqui vamos a insertar las anomalias de temperatura -------
    # Generar temperaturas normales y anómalas
    if i in posiciones_anomalas:
        temperatura = round(random.uniform(-17.5, -14.0), 1)
        contador_anomalias += 1
    else:
        temperatura = round(random.uniform(-25.0, -18.0), 1)
    #-------------------------------------------------------------------
    latitud = round(random.uniform(37.30, 37.50), 4)
    longitud = round(random.uniform(-6.10, -5.90), 4)

    # Fecha y hora del evento en formato ISO 8601 (UTC)
    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    # Construcción del evento de telemetría
    evento = {
        "vehiculo": vehiculo,
        "temp_c": temperatura,
        "lat": latitud,
        "lon": longitud,
        "timestamp_iso": timestamp
    }
    #print(json.dumps(evento))

    # Enviar el evento al topic de Kafka
    resultado = producer.send(
        "telemetria-frio",
        key=vehiculo,
        value=evento
    )

    # Esperar la confirmación del broker
    metadatos = resultado.get(timeout=10)
    
    # Mostrar la información del evento confirmado por Kafka
    print(
        f"Vehículo: {vehiculo} | "
        f"Temperatura: {temperatura} °C | "
        f"Partición: {metadatos.partition} | "
        f"Offset: {metadatos.offset}"
    )
    # Pausa entre envíos de eventos
    time.sleep(pausa)

#resumen final: 
print("----------------------------------------")
print("Total de eventos enviados:", total_eventos)
print("Total de anomalías emitidas:", contador_anomalias)
print("Publicación finalizada correctamente")
producer.close()