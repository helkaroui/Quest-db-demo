package com.github.helkaroui.flinkdemo.binance

import org.apache.flink.api.connector.source._
import java.util

class BinanceEnumerator(
                         context: SplitEnumeratorContext[BinanceSplit],
                         symbol: String
                       ) extends SplitEnumerator[BinanceSplit, Void] {

  private var assigned = false

  override def start(): Unit = ()

  /** Called when a SourceReader registers */
  override def addReader(subtaskId: Int): Unit = {
    if (!assigned) {
      context.assignSplit(
        BinanceSplit(symbol),
        subtaskId
      )
      assigned = true
    }
  }

  override def handleSplitRequest(
                                   subtaskId: Int,
                                   requesterHostname: String
                                 ): Unit = ()

  override def addSplitsBack(
                              splits: util.List[BinanceSplit],
                              subtaskId: Int
                            ): Unit = ()

  override def snapshotState(checkpointId: Long): Void = null

  override def close(): Unit = ()
}
