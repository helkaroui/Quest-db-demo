package com.github.helkaroui.flinkdemo.binance

import com.github.helkaroui.flinkdemo.Trade
import org.apache.flink.api.connector.source._
import org.apache.flink.core.io.SimpleVersionedSerializer

class BinanceSource(symbol: String)
  extends Source[Trade, BinanceSplit, Void] {

  override def getBoundedness: Boundedness =
    Boundedness.CONTINUOUS_UNBOUNDED

  override def createReader(
                             context: SourceReaderContext
                           ): SourceReader[Trade, BinanceSplit] =
    new BinanceSourceReader(symbol)

  override def createEnumerator(
                                 context: SplitEnumeratorContext[BinanceSplit]
                               ): SplitEnumerator[BinanceSplit, Void] =
    new BinanceEnumerator(context, symbol)

  override def restoreEnumerator(
                                  context: SplitEnumeratorContext[BinanceSplit],
                                  checkpoint: Void
                                ): SplitEnumerator[BinanceSplit, Void] =
    new BinanceEnumerator(context, symbol)

  override def getSplitSerializer
  : SimpleVersionedSerializer[BinanceSplit] =
    new BinanceSplitSerializer

  override def getEnumeratorCheckpointSerializer
  : SimpleVersionedSerializer[Void] = new VoidSerializer
}
