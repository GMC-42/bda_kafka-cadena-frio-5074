# Migración de HDFS a Apache Kafka — FríoSur Logística

Gabriela Maria Celano Díaz
27/11/2026

## 1. Objetivo

Implementar una arquitectura de ingesta de datos en tiempo real mediante Apache Kafka 4.0 (KRaft), simulando la telemetría de cuatro vehículos frigoríficos y detectando alertas cuando la temperatura supera los -18 °C.

## 2. Instalación y ejecución

### Preparación del entorno

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d
```

### Creación del topic

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic telemetria-frio --partitions 3 --replication-factor 1
```

### Ejecución de la prueba

Activar el entorno virtual en tres terminales.

En las dos primeras, ejecutar:

```powershell
python src/consumidor_alertas.py
```

En la tercera, ejecutar:

```powershell
python src/productor_frio.py
```

Durante la emisión de los eventos, detener uno de los consumidores mediante `Ctrl+C` para comprobar el reequilibrio.

Consultar el estado del grupo antes y después del fallo:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group grupo-alertas-frio
```

## 3. Incidencias y adaptación del entorno

Comencé el laboratorio en el instituto utilizando la dependencia original `kafka-python-ng==2.2.3`.

Al continuar en mi ordenador personal, encontré errores durante la ejecución del consumidor (`Invalid file descriptor: -1`). Probé con diferentes versiones de Python, pero el problema persistía.

Finalmente, creé un entorno virtual independiente (`.venv_test`) con la librería `kafka-python==3.0.13`, con la que pude completar las pruebas.

He mantenido la dependencia original comentada en `requirements.txt` y dejado activa la utilizada en la ejecución final.

Nota sobre las evidencias: En algunas capturas aparece .venv_test en lugar de .venv, ya que fue el entorno virtual utilizado para completar las pruebas finales en mi ordenador personal.

## 4. Análisis arquitectónico

### 4.1. HDFS frente a Kafka: ¿Cómo soluciona esta arquitectura el Small Files Problem que sufría el NameNode de HDFS en FríoSur Logística?

En HDFS, independientemente del tamaño de cada archivo, el NameNode debe gestionar sus metadatos en memoria. La generación continua de pequeños archivos CSV termina sobrecargando estos recursos.

Kafka evita generar un archivo independiente por cada medición, almacenando los eventos en logs secuenciales divididos en particiones.

En mi caso, al realizar una prueba de solamente 60 eventos, no he podido apreciar una diferencia real de velocidad respecto a HDFS. Sin embargo, entiendo que esta arquitectura permite distribuir el trabajo y acceder a la información prácticamente en tiempo real [1], [2].

### 4.2. Claves y paralelismo: ¿Qué ocurriría con el orden cronológico de los camiones si elimináramos el parámetro key del productor? Y si conectáramos una cuarta instancia al grupo grupo-alertas-frio manteniendo tres particiones, ¿qué papel desempeñaría esa cuarta instancia?

Para comprender las particiones, las he comparado con los cajones de un archivador. Utilizar el identificador del vehículo como clave permite guardar sus mediciones en el mismo cajón, manteniendo su orden de publicación.

Si eliminamos la clave, los eventos de un mismo vehículo podrían distribuirse entre distintas particiones, perdiendo la garantía de orden.

Con tres particiones y cuatro consumidores del mismo grupo, uno permanecería sin trabajo asignado. Si uno de los consumidores activos falla, el cuarto podría asumir una partición mediante el reequilibrio.

Los offsets permiten retomar la lectura desde la última posición confirmada. Si un evento se procesa antes de un fallo, pero no se confirma su offset, podría procesarse nuevamente y generar una alerta duplicada. Esto corresponde a la garantía at-least-once [2].

### 4.3. Puente hacia Apache Spark: ¿Qué cambio habría que aplicar en KAFKA_ADVERTISED_LISTENERS para que coexistan el acceso local (localhost:9092) y el interno (kafka:9092)?

Cada contenedor Docker tiene su propio localhost. Por tanto, Spark no podría acceder a Kafka utilizando la misma dirección que empleamos desde PowerShell.

La propuesta sería anunciar dos direcciones:

```yaml
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:9092
```

Para ello, también habría que configurar los listeners internos y externos en puertos diferentes dentro del contenedor:

```yaml
KAFKA_LISTENERS: INTERNAL://:9092,EXTERNAL://:29092,CONTROLLER://:9093
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
```

Y publicar el puerto externo mediante:

```yaml
ports:
  - "9092:29092"
```

De esta manera, Spark podría consumir la telemetría desde la red interna de Docker y posteriormente almacenarla en formato Parquet sobre HDFS.

Esta integración se plantea de forma teórica, ya que todavía no hemos realizado la práctica con Spark [2], [3].

## 5. Resultados y evidencias

- E1: creación del topic con tres particiones.
- E2: publicación de 60 eventos.
- E3A: reparto de particiones entre dos consumidores.
- E3B: reequilibrio y LAG final de cero.
- E4: registro de siete alertas correspondientes a la última ejecución.

Para la evidencia E4 se extrajeron las siete alertas de la última prueba, identificadas mediante sus particiones y offsets, conservando el registro acumulado original como respaldo.

Este laboratorio me ha resultado más complejo que el de HDFS, principalmente por la dificultad de visualizar las particiones y los consumidores. La prueba de reequilibrio me ha ayudado a comprender mejor cómo se distribuye el trabajo y cómo se recupera la lectura después de un fallo.

## 6. Referencias bibliográficas

[1] Apache Software Foundation, “HDFS Architecture Guide”. [En línea]. Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html

[2] Apache Software Foundation, “Apache Kafka Documentation”. [En línea]. Disponible en: https://kafka.apache.org/documentation/

[3] Apache Software Foundation, “Structured Streaming + Kafka Integration Guide”. [En línea]. Disponible en: https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html

[4] W. Acosta Lugo, “De los datos en reposo a los flujos en movimiento: Transición desde Apache Hadoop hacia Apache Kafka y su proyección hacia Apache Spark”, material docente, Campus Cámara Sevilla, 2026.