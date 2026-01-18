package com.github.helkaroui.flinkdemo.binance

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.helkaroui.flinkdemo.Trade
import org.apache.flink.core.io.InputStatus

import java.net.URI
import java.net.http.{HttpClient, WebSocket}
import java.util.concurrent.{CompletableFuture, LinkedBlockingQueue}

import org.apache.flink.api.connector.source.SourceReader
import org.apache.flink.api.connector.source.ReaderOutput

class BinanceSourceReader(symbol: String)
  extends SourceReader[Trade, BinanceSplit] {

  private val mapper = new ObjectMapper()
  private val queue = new LinkedBlockingQueue[String]()
  private var availability = new CompletableFuture[Void]()
  private var webSocket: WebSocket = _

  override def start(): Unit = {
    val uri = URI.create(
      s"wss://stream.binance.com:9443/ws/${symbol.toLowerCase}@trade"
    )

    webSocket = HttpClient.newHttpClient()
      .newWebSocketBuilder()
      .buildAsync(uri, new WebSocket.Listener {

        override def onText(
                             ws: WebSocket,
                             data: CharSequence,
                             last: Boolean
                           ): CompletableFuture[_] = {
          val text = data.toString
          if (text != null && text.trim.nonEmpty) {
            queue.put(text)
            availability.complete(null)
          }
          ws.request(1)
          CompletableFuture.completedFuture(null)
        }

      }).join()
  }

  override def pollNext(output: ReaderOutput[Trade]): InputStatus = {
    val msg = queue.poll()
    if (msg == null) {
      // Reset availability for Flink to wait
      availability = new CompletableFuture[Void]()
      InputStatus.NOTHING_AVAILABLE
    } else {
      try {
        val node = mapper.readTree(msg)

        // Ignore messages without required fields (heartbeats)
        if (node.has("s") && node.has("p") && node.has("q") && node.has("T")) {
          output.collect(
            Trade(
              symbol = node.get("s").asText(),
              price = node.get("p").asDouble(),
              quantity = node.get("q").asDouble(),
              tradeTime = node.get("T").asLong()
            )
          )
        } else {
          // Skip heartbeat / malformed message
        }

        InputStatus.MORE_AVAILABLE
      } catch {
        case e: Exception =>
          println(s"[BinanceSourceReader] Skipping invalid JSON: ${e.getMessage}")
          InputStatus.MORE_AVAILABLE
      }
    }
  }

  override def isAvailable: CompletableFuture[Void] = availability

  override def addSplits(splits: java.util.List[BinanceSplit]): Unit = {}

  override def notifyNoMoreSplits(): Unit = {}

  override def snapshotState(checkpointId: Long): java.util.List[BinanceSplit] =
    java.util.Collections.emptyList()

  override def close(): Unit = {
    if (webSocket != null) webSocket.abort()
  }
}