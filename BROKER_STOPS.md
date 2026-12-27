# Live broker stop-loss orders

For new live trades in ORB-1 and ORB-2, the broker worker buys the hedge and waits for its fill, then sells the short option. Once the short fill is confirmed, it submits a buy `STOPLOSS_LIMIT` order for the filled quantity. The trigger uses the actual average short fill price and the configured stop-loss percentage, rounded up to the exchange tick. The limit is 1% above the trigger, rounded up to a tick.

The dashboard shows the broker order phase. `Stop order accepted` means the order book reported a pending or open stop. A stop-limit order can remain unfilled if the price gaps beyond its limit. When the broker reports a triggered stop with quantity still open for 3 seconds, the worker requests cancellation and waits for the final order status. It then places a market order for any remaining short quantity. The same cancellation and cover sequence applies at the configured exit time. The hedge is sold after the short is fully covered.

An uncertain submission, cancellation or incomplete exit puts the trade in `Attention required`. Check the broker order book and positions before taking any action. Do not submit another buy until you know whether the existing stop or cover filled. The worker will not retry an ambiguous order automatically.

Paper trades retain the existing simulated stop behavior. Existing live trades created before this change have no tracked broker stop. Reconcile them at the broker before using the new workflow. The broker API and exchange must accept stop-limit orders for the selected instrument and account.

The trade history records submission and acknowledgement times, order status, average fill price and adverse slippage against the recorded reference when available. A separate worker retrieves individual fills and their broker reported times from the current day’s trade book. The dashboard shows these under execution details. Missing fill times remain pending until the next attempt, and become unavailable after the trading date changes.

ORB-2 seeds its candle cursor after login or a data gap. Only a newly completed one minute candle can trigger an entry. If the next expected candle is missing, the cursor is seeded again when data resumes.
