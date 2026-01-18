package com.github.helkaroui.flinkdemo.binance

import org.apache.flink.core.io.SimpleVersionedSerializer

class VoidSerializer extends SimpleVersionedSerializer[Void] {

  override def getVersion: Int = 1

  override def serialize(obj: Void): Array[Byte] =
    Array.emptyByteArray

  override def deserialize(version: Int, serialized: Array[Byte]): Void =
    null
}
