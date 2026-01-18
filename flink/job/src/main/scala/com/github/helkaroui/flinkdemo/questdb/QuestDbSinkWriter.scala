package com.github.helkaroui.flinkdemo.questdb

import com.github.helkaroui.flinkdemo.Trade
import io.questdb.client.Sender
import org.apache.flink.api.connector.sink2.SinkWriter

class QuestDbSinkWriter(
                         conf: String
                       ) extends SinkWriter[Trade] {

  private val sender: Sender = Sender.fromConfig(conf)

  override def write(
                      element: Trade,
                      context: SinkWriter.Context
                    ): Unit = {

    sender
      .table("binance_trades")
      .symbol("symbol", element.symbol)
      .doubleColumn("price", element.price)
      .doubleColumn("quantity", element.quantity)
      .at(java.time.Instant.ofEpochMilli(element.tradeTime))
  }

  override def flush(endOfInput: Boolean): Unit =
    sender.flush()

  override def close(): Unit =
    sender.close()
}
