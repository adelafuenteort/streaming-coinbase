package capture

import com.fasterxml.jackson.databind.ObjectMapper
import ingestion.TradePublisher

import java.net.URI
import java.net.http.{HttpClient, WebSocket}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths, StandardOpenOption}
import java.time.{Duration, Instant}
import java.util.UUID
import java.util.concurrent._
import scala.collection.mutable
import scala.util.Using

object CoinbaseCapture {

  def main(args: Array[String]): Unit = {

    // Duración de la captura y pares solicitados.
    val captureSeconds = 1200L

    // Para interpretar los mensajes JSON.
    // https://javadoc.io/doc/com.fasterxml.jackson.core/jackson-databind/latest/com/fasterxml/jackson/databind/ObjectMapper.html
    val mapper = new ObjectMapper()
    val products = Set("BTC-USD", "ETH-USD")

    // Contadores de operaciones publicadas y mensajes escritos.
    val counts = mutable.Map(
      "BTC-USD" -> 0L,
      "ETH-USD" -> 0L
    )
    var saved = 0L

    // Se escoge un ArrayBlockingQueue que ordena los mensajes con FIFO y se establece un límite de 10000 mensajes
    // Posteriormente, se usa offer() para añadir sin bloquear la cola y poll() para extraer un mensaje.
    // https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/util/concurrent/ArrayBlockingQueue.html
    val queue = new ArrayBlockingQueue[String](10000)

    // Define qué hacer cuando se abre la conexión y llega texto.
    // Los métodos sobrescritos pertenecen a WebSocket.Listener.
    // https://docs.oracle.com/en/java/javase/25/docs/api/java.net.http/java/net/http/WebSocket.Listener.html
    val listener = new WebSocket.Listener {

      // Acumula los fragmentos hasta completar un mensaje.
      private val message = new StringBuilder

      override def onOpen(ws: WebSocket): Unit = {
        ws.request(1)
      }
      // https://rottenwifi.com/java-11-http-client-and-websockets-a-practical-guide/
      override def onText(
          ws: WebSocket,
          data: CharSequence,
          last: Boolean
      ): CompletionStage[_] = {

        message.append(data)

        if (last) {
          val json =
            s"""{"received_at":"${Instant.now()}","message":${message.toString}}"""

          message.clear()

          if (!queue.offer(json)) {
            println("Cola llena: mensaje descartado")
          }
        }

        // Solicita la siguiente recepción.
        ws.request(1)

        CompletableFuture.completedFuture[Void](null)
      }

      override def onError(
          ws: WebSocket,
          error: Throwable
      ): Unit = {
        println(s"Error del WebSocket: $error")
      }
    }

    // Crea la carpeta y un nombre distinto para cada captura.
    // https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/nio/file/Files.html
    val directory = Paths.get("data", "raw").toAbsolutePath
    Files.createDirectories(directory)

    val output = directory.resolve(
      s"coinbase-${UUID.randomUUID()}.jsonl"
    )

    // Cierra automáticamente los recursos registrados.
    // HttpClient es AutoCloseable.
    // https://www.scala-lang.org/api/2.13.18/scala/util/Using$.html
    Using.Manager { use =>

      val client = use(
        HttpClient.newBuilder()
          .connectTimeout(Duration.ofSeconds(10))
          .build()
      )

      val publisher = use(new TradePublisher())

      // Guarda un JSON por línea sin sobrescribir otro archivo.
      val writer = use(
        Files.newBufferedWriter(
          output,
          UTF_8,
          StandardOpenOption.CREATE_NEW,
          StandardOpenOption.WRITE
        )
      )

      def process(json: String): Unit = {

        // Guarda los mensajes completos extraídos de la cola.
        writer.write(json)
        writer.newLine()
        saved += 1

        val message = mapper.readTree(json).path("message")

        message.path("type").asText() match {

          case "match" =>
            val product = message.path("product_id").asText()

            require(
              products.contains(product),
              s"Par no solicitado: $product"
            )

            // Comprobación de presencia de los campos.
            Seq("trade_id", "time", "price", "size").foreach { field =>
              require(
                message.path(field).asText("").nonEmpty,
                s"Campo ausente o vacío: $field"
              )
            }

            // publish espera la confirmación de Kafka.
            publisher.publish(product, json)
            counts(product) += 1

          case "subscriptions" =>
            println("Suscripción confirmada")

          case "error" =>
            println(s"Error comunicado por Coinbase: $message")

          case _ =>
            // Los demás mensajes solo se guardan en el JSONL.
            ()
        }
      }

      // Abre la conexión WebSocket.
      // https://docs.oracle.com/en/java/javase/25/docs/api/java.net.http/java/net/http/WebSocket.html
      val socket = client.newWebSocketBuilder()
        .connectTimeout(Duration.ofSeconds(10))
        .buildAsync(
          URI.create("wss://ws-feed.exchange.coinbase.com"),
          listener
        )
        // Se limita la espera a 15 segundos
        .get(15, TimeUnit.SECONDS)

      try {

        // Solicita operaciones y mensajes de seguimiento.
        // https://docs.cdp.coinbase.com/exchange/websocket-feed/channels
        val subscription =
          """{
            |  "type": "subscribe",
            |  "product_ids": ["BTC-USD", "ETH-USD"],
            |  "channels": ["matches", "heartbeat"]
            |}""".stripMargin

        socket.sendText(subscription, true)
          .get(10, TimeUnit.SECONDS)

        println(s"Captura de $captureSeconds segundos.")
        println(s"Archivo: $output")

        val deadline =
          System.nanoTime() +
            TimeUnit.SECONDS.toNanos(captureSeconds)

        // Extrae y procesa mensajes durante el tiempo configurado.
        while (System.nanoTime() < deadline) {

          val json = queue.poll(100, TimeUnit.MILLISECONDS)

          if (json != null) {
            process(json)
          }
        }

      } finally {
        // Cierra la conexión al salir del bloque.
        socket.abort()
      }

      // Procesa los mensajes que encuentre pendientes.
      // No espera a que termine un callback que ya estuviera ejecutándose.
      println(s"Mensajes pendientes: ${queue.size()}")

      var pending = queue.poll()

      while (pending != null) {
        process(pending)
        pending = queue.poll()
      }

    }.get

    println(s"Mensajes guardados: $saved")

    counts.toSeq.sorted.foreach { case (product, count) =>
      println(
        s"$product: $count operaciones confirmadas en Kafka"
      )
    }

    println(
      s"Mensajes en cola al consultar: ${queue.size()}"
    )
  }
}