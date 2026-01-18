package com.github.helkaroui.flinkdemo.binance

import org.apache.flink.core.io.SimpleVersionedSerializer

class BinanceSplitSerializer
  extends SimpleVersionedSerializer[BinanceSplit] {

  override def getVersion: Int = 1

  override def serialize(split: BinanceSplit): Array[Byte] =
    split.symbol.getBytes("UTF-8")

  override def deserialize(
                            version: Int,
                            serialized: Array[Byte]
                          ): BinanceSplit =
    BinanceSplit(new String(serialized, "UTF-8"))
}