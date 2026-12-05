package processing

import java.nio.file.Paths
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

object CoinbasePipeline {

  def main(args: Array[String]): Unit = {

    // Configuración local
    // https://spark.apache.org/docs/latest/configuration.html
    val spark = SparkSession.builder()
      .appName("TFM - Coinbase")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      // Campos del mensaje de Coinbase que utiliza el procesamiento.
      val messageSchema = new StructType()
        .add("type", StringType)
        .add("trade_id", LongType)
        .add("product_id", StringType)
        .add("time", StringType)
        .add("price", StringType)
        .add("size", StringType)

      // Envoltorio que añade CoinbaseCapture.
      val schema = new StructType()
        .add("received_at", StringType)
        .add("message", messageSchema)

      // Lee los mensajes publicados en Kafka.
      // earliest se utiliza al iniciar con un checkpoint nuevo.
      // https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html
      val trades = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "coinbase.trades.simple.v1")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "1000")
        .load()
        .select(
          from_json(
            col("value").cast("string"),
            schema,
            Map("mode" -> "FAILFAST")
          ).as("event")
        )
        .select("event.message.*")
        .filter(col("type") === "match")
        .select(
          col("trade_id"),
          col("product_id"),
          to_timestamp(col("time")).as("event_time"),
          col("price")
            .cast(DecimalType(18, 8))
            .as("price"),
          col("size")
            .cast(DecimalType(18, 8))
            .as("size")
        )

      // Agrupa por par y minuto utilizando la hora de la operación.
      // https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html
      val indicators = trades
        .groupBy(
          window(col("event_time"), "1 minute"),
          col("product_id")
        )
        .agg(
          count(lit(1)).as("trade_count"),

          sum(col("size")).as("volume"),

          sum(
            col("price") * col("size")
          )
            // Importe en dólares negociados.
            .as("notional_usd"),

          // La estructura se ordena por tiempo, identificador y precio.
          // El identificador desempata operaciones con igual tiempo.
          min(
            struct(
              col("event_time"),
              col("trade_id"),
              col("price")
            )
          ).as("first_trade"),

          max(
            struct(
              col("event_time"),
              col("trade_id"),
              col("price")
            )
          ).as("last_trade")
        )
        .select(
          col("window.start").as("window_start"),
          col("window.end").as("window_end"),
          col("product_id"),
          col("trade_count"),
          col("volume"),
          col("notional_usd"),
          col("first_trade.price").as("open_price"),
          col("last_trade.price").as("close_price")
        )
        .withColumn(
          "price_change_pct",
          when(
            col("open_price") > 0,
            (col("close_price") - col("open_price")) /
              col("open_price") * 100
          )
        )

      val checkpoint = Paths.get(
        "checkpoints",
        "coinbase-live-v1"
      ).toAbsolutePath.toString

      val output = Paths.get(
        "data",
        "results",
        "coinbase-live-v1"
      ).toAbsolutePath.toString

      // Sin argumentos procesa los datos disponibles y termina.
      // Con --live mantiene la consulta activa.
      val trigger =
        if (args.contains("--live")) {
          Trigger.ProcessingTime("5 seconds")
        } else {
          Trigger.AvailableNow()
        }

      // complete conserva todas las ventanas.
      // foreachBatch permite aplicar los detectores sobre cada instantánea.
      // Diseñado para sesiones cortas: el estado crece con el tiempo.
      // https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html
      val query = indicators.writeStream
        .outputMode("complete")
        .option("checkpointLocation", checkpoint)
        .trigger(trigger)
        .foreachBatch { (batch: DataFrame, batchId: Long) =>

          // Se reutiliza el resultado para mostrarlo y guardarlo.
          val results = Detectors(batch).persist()

          try {

            results
              .orderBy("window_start", "product_id")
              .select(
                "window_start",
                "product_id",
                "trade_count",
                "volume",
                "price_change_pct",
                "fixed_alert",
                "mobile_ready",
                "mobile_alert"
              )
              .show(30, truncate = false)

            // Guarda una instantánea completa en cada carpeta.
            // No concatenar los CSV de distintos microlotes.
            // coalesce(1) para generar un solo CSV.
            results.coalesce(1)
              .write
              .mode("overwrite")
              .option("header", "true")
              .csv(s"$output/batch-$batchId")

            println(
              s"Resultados: $output/batch-$batchId"
            )

          } finally {
            results.unpersist()
          }
        }
        .start()

      println(s"Checkpoint: $checkpoint")

      query.awaitTermination()

    } finally {
      spark.stop()
    }
  }
}