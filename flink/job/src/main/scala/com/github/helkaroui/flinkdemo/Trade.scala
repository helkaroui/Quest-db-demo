package com.github.helkaroui.flinkdemo

case class Trade(
                  symbol: String,
                  price: Double,
                  quantity: Double,
                  tradeTime: Long
                )