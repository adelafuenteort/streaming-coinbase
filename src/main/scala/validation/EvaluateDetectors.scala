package validation

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import processing.Detectors

import java.sql.Timestamp
import java.time.Instant

object EvaluateDetectors {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("TFM - evaluación de detectores")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      // Permite convertir las tuplas en un DataFrame con toDF.
      // https://spark.apache.org/docs/latest/sql-getting-started.html
      import spark.implicits._

      val start = Instant.parse("2026-11-04T00:00:00Z")

      // Genera 40 ventanas para cada uno de los dos pares.
      // Cada fila contiene indicadores, no operaciones individuales.
      // https://alvinalexander.com/scala/how-to-use-multiple-generators-scala-for-expressions-loops/
      val rows = for {
        product <- Seq("BTC-USD", "ETH-USD")
        minute <- 0 until 40
      } yield {

        // Tres escenarios anómalos por par.
        // La etiqueta se establece antes de aplicar el detector.
        // En el minuto 10 se simula un pico en variación de precio, en el 20 en el número de operaciones y en el 30 de volumen
        val scenario = minute match {
          case 10 => "price_spike"
          case 20 => "count_spike"
          case 30 => "volume_spike"
          case _  => "normal"
        }
        // 1 BTC 20 ETH para el intercambio
        val baseVolume =
          if (product == "BTC-USD") 1.0 else 20.0

        // Para el escenario de pico en volumen se multiplica por 10 y para el resto de minutos se mete un poco de variabilidad
        val volume =
          if (scenario == "volume_spike") {
            baseVolume * 10
          } else {
            baseVolume * (1.0 + 0.1 * (minute % 2))
          }

        val count =
          if (scenario == "count_spike") {
            1000L
          } else {
            100L + 10L * (minute % 2)
          }

        val change =
          if (scenario == "price_spike") {
            2.0
          } else {
            0.10 + 0.02 * (minute % 2)
          }

        (
          Timestamp.from(start.plusSeconds(minute * 60L)),
          product,
          count,
          volume,
          change,
          scenario,
          scenario != "normal"
        )
      }

      val input = rows.toDF(
        "window_start",
        "product_id",
        "trade_count",
        "volume",
        "price_change_pct",
        "scenario",
        "label"
      )

      val predictions = Detectors(input).cache()

      try {

        // Compara ambos métodos sobre las mismas ventanas.
        // Excluye las cinco primeras de cada par.
        // collect se utiliza aquí porque el conjunto es pequeño.
        val evaluated = predictions
          .filter(col("mobile_ready"))
          .select("label", "fixed_alert", "mobile_alert")
          .collect()

        val metrics = Seq(
          "fixed_alert",
          "mobile_alert"
        ).map { detector =>

          val tp = evaluated.count { row =>
            row.getAs[Boolean](detector) &&
              row.getAs[Boolean]("label")
          }.toLong

          val fp = evaluated.count { row =>
            row.getAs[Boolean](detector) &&
              !row.getAs[Boolean]("label")
          }.toLong

          val fn = evaluated.count { row =>
            !row.getAs[Boolean](detector) &&
              row.getAs[Boolean]("label")
          }.toLong

          val tn = evaluated.count { row =>
            !row.getAs[Boolean](detector) &&
              !row.getAs[Boolean]("label")
          }.toLong

          // https://spark.apache.org/docs/4.3.0/mllib-evaluation-metrics.html#binary-classification
          // Convención: se devuelve cero si el denominador es cero.
          val precision =
            if (tp + fp == 0) 0.0
            else tp.toDouble / (tp + fp)

          val recall =
            if (tp + fn == 0) 0.0
            else tp.toDouble / (tp + fn)

          val f1 =
            if (precision + recall == 0) 0.0
            else 2 * precision * recall / (precision + recall)

          (detector, tp, fp, fn, tn, precision, recall, f1)

        }.toDF(
          "detector",
          "tp",
          "fp",
          "fn",
          "tn",
          "precision",
          "recall",
          "f1"
        )

        metrics.show(truncate = false)

        // Guarda las métricas y las predicciones de esta ejecución.
        // overwrite sustituye los resultados de la evaluación anterior.
        // https://spark.apache.org/docs/latest/sql-data-sources-csv.html
        metrics.coalesce(1)
          .write
          .mode("overwrite")
          .option("header", "true")
          .csv("data/evaluation/metrics")

        predictions
          .orderBy("product_id", "window_start")
          .coalesce(1)
          .write
          .mode("overwrite")
          .option("header", "true")
          .csv("data/evaluation/predictions")

        println(
          s"Ventanas evaluadas por método: ${evaluated.length}"
        )

        println("Resultados guardados en data/evaluation")

      } finally {
        predictions.unpersist()
      }

    } finally {
      spark.stop()
    }
  }
}