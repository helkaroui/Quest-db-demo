package com.github.helkaroui.flinkdemo.questdb

import com.github.helkaroui.flinkdemo.Trade
import org.apache.flink.api.connector.sink2.{Sink, SinkWriter, WriterInitContext}

class QuestDbSink(
                   conf: String
                 ) extends Sink[Trade] {

  override def createWriter(
                             context: WriterInitContext
                           ): SinkWriter[Trade] =
    new QuestDbSinkWriter(conf)

}
