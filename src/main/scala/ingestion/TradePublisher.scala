package ingestion

import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.serialization.StringSerializer

import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit

final class TradePublisher extends AutoCloseable {

  // Configuración del productor.
  // https://kafka.apache.org/43/configuration/producer-configs/
  private val properties = new Properties()

  properties.setProperty(
    "bootstrap.servers",
    "localhost:9092"
  )

  properties.setProperty(
    "client.id",
    "coinbase-capture"
  )

  // La clave y el valor de cada registro son cadenas.
  properties.setProperty(
    "key.serializer",
    classOf[StringSerializer].getName
  )

  properties.setProperty(
    "value.serializer",
    classOf[StringSerializer].getName
  )

  // Espera la confirmación de las réplicas sincronizadas.
  // Con un único broker no proporciona redundancia.
  properties.setProperty("acks", "all")

  // Evita duplicados asociados a reintentos del productor.
  // No elimina duplicados ya presentes en los datos de entrada.
  properties.setProperty("enable.idempotence", "true")

  properties.setProperty("request.timeout.ms", "10000")
  properties.setProperty("delivery.timeout.ms", "30000")
  properties.setProperty("max.block.ms", "10000")
  properties.setProperty("linger.ms", "0")

  // Productor de registros con clave y valor String.
  // https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html
  private val producer =
    new KafkaProducer[String, String](properties)

  def publish(
      productId: String,
      json: String
  ): RecordMetadata = {

    // El par se utiliza como clave del registro.
    val record = new ProducerRecord[String, String](
      "coinbase.trades.simple.v1",
      productId,
      json
    )

    // Espera a que se confirme la publicación o se produzca un error.
    producer.send(record).get(35, TimeUnit.SECONDS)
  }

  override def close(): Unit = {
    producer.close(Duration.ofSeconds(10))
  }
}