# Streaming Coinbase

Prototipo de TFM desarrollado en Scala para analizar operaciones
de BTC-USD y ETH-USD de Coinbase Exchange.

Calcula indicadores por minuto y aplica dos métodos de detección:
umbrales fijos y referencia histórica móvil.

Las alertas indican que se han superado los criterios configurados.
No constituyen por sí mismas una prueba de fraude o manipulación.

## Componentes

| Archivo | Función |
|---|---|
| capture/CoinbaseCapture.scala | Recibe mensajes, guarda JSONL y coordina la publicación. |
| ingestion/TradePublisher.scala | Publica las operaciones en Kafka. |
| processing/CoinbasePipeline.scala | Lee Kafka, agrega operaciones, aplica detectores y exporta CSV. |
| processing/Detectors.scala | Implementa los dos métodos de detección. |
| validation/ValidateCapture.scala | Calcula recuentos, volúmenes e importes desde un JSONL. |
| validation/EvaluateDetectors.scala | Evalúa los detectores mediante indicadores sintéticos. |

## Entorno utilizado

- MacBook Air M1 con 8 GB de RAM.
- JDK 25.0.5.
- Scala 2.13.18.
- sbt 2.0.12.
- Spark y conector Spark-Kafka 4.3.0.
- Kafka y cliente Kafka 4.3.1.
- IntelliJ IDEA.
- Docker Compose.

La versión de sbt se define en project/build.properties.

Las pruebas anteriores se realizaron en este entorno.
La versión simplificada del capturador requiere una nueva comprobación.

## Configuración actual

- Topic: coinbase.trades.final.v1
- Particiones previstas: 2.
- Factor de replicación: 1.
- Duración configurada de captura: 1.200 segundos.
- Pares: BTC-USD y ETH-USD.
- Ventanas: un minuto, según la hora de la operación.
- Zona horaria de Spark: UTC.

El topic debe coincidir en TradePublisher y CoinbasePipeline.

## Arranque de Kafka

Desde la carpeta del proyecto, con Docker Desktop iniciado:

```bash
docker compose up -d kafka
docker compose ps
```

Para crear el topic si todavía no existe:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic coinbase.trades.final.v1 \
  --partitions 2 \
  --replication-factor 1
```

Para comprobar su configuración:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic coinbase.trades.final.v1
```

Crear un topic que ya existe produce un error.
No es necesario volver a crearlo para continuar utilizándolo.

## Compilación

En la consola de sbt:

```text
compile
```

## Captura

En la consola de sbt:

```text
runMain capture.CoinbaseCapture
```

El capturador:

1. Conecta con el WebSocket de Coinbase.
2. Se suscribe a matches y heartbeat.
3. Guarda mensajes completos extraídos de la cola en data/raw.
4. Publica únicamente los mensajes de tipo match.
5. Muestra los contadores al finalizar.

Cada captura genera un JSONL con un nombre diferente.

La duración se configura mediante captureSeconds
en CoinbaseCapture.scala.

## Procesamiento

Para procesar los datos disponibles en Kafka y terminar:

```text
runMain processing.CoinbasePipeline
```

Para mantener el procesamiento activo:

```text
runMain processing.CoinbasePipeline --live
```

El modo --live utiliza un intervalo de cinco segundos.
Este intervalo no garantiza que cada resultado esté listo en cinco segundos.

Para capturar y procesar simultáneamente se necesitan
dos procesos o consolas de ejecución independientes.

## Indicadores

Se calcula una fila por par y minuto:

- Número de operaciones.
- Volumen negociado, en BTC o ETH.
- Importe negociado, en USD.
- Precio inicial y final observado.
- Variación porcentual del precio.

Los precios y cantidades de entrada se convierten a Decimal(18, 8).

La primera y última operación se determinan mediante
la hora del evento y el identificador de operación.

Los minutos inicial y final de una captura pueden estar
parcialmente observados.

## Detectores

### Umbrales fijos

Se genera una alerta si se supera al menos un límite:

- Variación absoluta del precio: 1 %.
- Número de operaciones: 500 por minuto.
- Volumen BTC-USD: 5 BTC por minuto.
- Volumen ETH-USD: 100 ETH por minuto.

Son parámetros provisionales, no calibrados.

### Referencia histórica móvil

Utiliza hasta diez ventanas anteriores del mismo par,
excluyendo la ventana actual.

Compara cada indicador con:

media histórica + 3 × desviación típica poblacional

Requiere al menos cinco ventanas anteriores.

Si no existe suficiente historial:

- mobile_ready es false.
- mobile_alert es null.

Las ventanas disponibles no tienen por qué ser minutos consecutivos.

## Resultados y checkpoints

Resultados:

```text
data/results/coinbase-final-v1/batch-N/
```

Cada carpeta contiene una instantánea completa de las ventanas
conocidas en ese microlote.

Se utiliza el CSV de la última instantánea.
No se deben concatenar todos los lotes, porque repetirían ventanas.

La consola muestra como máximo 30 filas.
El CSV contiene el resultado completo.

Checkpoint:

```text
checkpoints/coinbase-final-v1/
```

Con el mismo checkpoint, Spark continúa desde el progreso guardado.

Con un checkpoint nuevo, startingOffsets=earliest permite empezar
desde los mensajes más antiguos todavía conservados en Kafka.

El checkpoint también conserva estado de la agregación.
No debe borrarse para hacer limpieza sin considerar el reprocesamiento.


## Evaluación sintética

```text
runMain validation.EvaluateDetectors
```

Genera 80 filas de indicadores: 40 por par.

Introduce seis eventos etiquetados y compara los métodos
sobre 70 filas, excluyendo el calentamiento.

Resultados:

```text
data/evaluation/metrics/
data/evaluation/predictions/
```

## Conservación de datos

Kafka tiene una retención configurada de 24 horas.
El volumen persistente no impide la eliminación por retención.

Conservar los JSONL y resultados necesarios para reproducir las pruebas.

El proyecto todavía no incluye una herramienta de republicación
de capturas JSONL en Kafka.

## Parada

Para detener Kafka conservando el contenedor y su volumen:

```bash
docker compose stop kafka
```