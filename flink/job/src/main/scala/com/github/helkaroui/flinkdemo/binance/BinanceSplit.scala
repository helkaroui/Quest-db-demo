package com.github.helkaroui.flinkdemo.binance

import org.apache.flink.api.connector.source.SourceSplit

case class BinanceSplit(symbol: String) extends SourceSplit {
  override def splitId(): String = symbol
}