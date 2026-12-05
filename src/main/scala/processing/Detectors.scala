package processing

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object Detectors {

  // Parámetros sin calibración.
  val PriceThreshold = 1.0
  val CountThreshold = 500L
  val BtcVolumeThreshold = 5.0
  val EthVolumeThreshold = 100.0

  val HistorySize = 10
  val MinimumHistory = 5
  val Deviations = 3.0

  def apply(indicators: DataFrame): DataFrame = {

    // Selecciona hasta diez filas anteriores del mismo par.
    // -1 excluye la fila actual.
    // Son filas disponibles, no necesariamente minutos consecutivos.
    // https://spark.apache.org/docs/latest/api/scala/org/apache/spark/sql/expressions/Window$.html
    val history = Window
      .partitionBy("product_id")
      .orderBy("window_start")
      .rowsBetween(-HistorySize.toLong, -1L)

    val base = indicators
      .withColumn(
        "abs_price_change",
        abs(col("price_change_pct"))
      )
      .withColumn(
        "volume_threshold",
        when(
          col("product_id") === "BTC-USD",
          lit(BtcVolumeThreshold)
        ).when(
          col("product_id") === "ETH-USD",
          lit(EthVolumeThreshold)
        )
      )
      .withColumn(
        "fixed_alert",
        (col("abs_price_change") > PriceThreshold) ||
          (col("trade_count") > CountThreshold) ||
          (col("volume") > col("volume_threshold"))
      )
      .withColumn(
        "history_count",
        count(lit(1)).over(history)
      )

    val metrics = Seq(
      "abs_price_change",
      "trade_count",
      "volume"
    )

    // Calcula media y desviación típica poblacional de cada indicador.
    // foldLeft va añadiendo las columnas al DataFrame.
    // https://spark.apache.org/docs/latest/api/scala/org/apache/spark/sql/functions$.html
    val enriched = metrics.foldLeft(base) { (df, metric) =>

      df.withColumn(
        s"${metric}_mean",
        avg(col(metric)).over(history)
      ).withColumn(
        s"${metric}_std",
        stddev_pop(col(metric)).over(history)
      )
    }

    // Compara cada indicador con su referencia histórica.
    // Basta con superar uno de los tres límites.
    val unusual = metrics.map { metric =>

      col(metric) >
        col(s"${metric}_mean") +
          lit(Deviations) * col(s"${metric}_std")

    }.reduce(_ || _)

    enriched
      .withColumn(
        "mobile_ready",
        col("history_count") >= MinimumHistory
      )
      .withColumn(
        "mobile_alert",
        when(
          col("mobile_ready"),
          unusual
        ).otherwise(
          lit(null).cast("boolean")
        )
      )
  }
}