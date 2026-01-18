package com.github.helkaroui.flinkdemo

import com.github.helkaroui.flinkdemo.binance.BinanceSource
import com.github.helkaroui.flinkdemo.questdb.QuestDbSink
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment

object BinanceJob {

  def main(args: Array[String]): Unit = {

    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    val questDbConf = "tcp::addr=questdb:9009;protocol_version=2;"


    val trades = env.fromSource(
      new BinanceSource("BTCUSDT"),
      WatermarkStrategy.noWatermarks(),
      "Binance Trades"
    )

    trades.sinkTo(
      new QuestDbSink(questDbConf)
    )

    env.execute("Binance → Flink 2.1 -> QuestDB")

  }

}

