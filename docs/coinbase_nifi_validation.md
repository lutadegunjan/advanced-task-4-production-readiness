# Coinbase NiFi Production Validation Branch

## Status
Implementation specification. This document does not claim that the
live NiFi flow has been modified or deployed.

## Existing source
Coinbase Advanced Trade WebSocket:
wss://advanced-trade-ws.coinbase.com

Product: BTC-USD
Channel: ticker
Current documented destination: bronze.coinbase_ticker

## Required processor sequence

1. Parse incoming ticker JSON.
2. EvaluateJsonPath / record extraction:
   - product_id
   - event_timestamp
   - sequence_num
   - price
   - volume_24_h
3. ValidateRecord using the Coinbase contract:
   - required fields present
   - product_id is BTC-USD
   - event_timestamp is parseable
   - price is numeric and >= 0
   - volume_24_h is numeric and >= 0
4. RouteOnAttribute:
   - valid -> ClickHouse JSONEachRow ingestion
   - invalid -> quarantine path
5. Quarantine path:
   - PutFile or PutDatabaseRecord to a durable quarantine location
   - preserve original payload and validation failure reason
   - emit a failure metric / alert
6. Monitor:
   - received event count
   - valid event count
   - rejected event count
   - last successful event timestamp
   - ClickHouse write failures

## Failure handling

- Do not silently discard malformed events.
- Do not route invalid events to Bronze.
- Preserve the original payload.
- Surface processor failures and stale-event conditions.
- Use bounded retry and back-pressure for ClickHouse failures.

## Verification required before marking deployed

- Inspect the live NiFi process group.
- Confirm each processor and relationship is connected.
- Inject an invalid price and confirm quarantine routing.
- Confirm a valid BTC-USD event reaches Bronze.
- Confirm alert visibility.
- Record screenshots and test timestamps.

## Current limitation

The live Coinbase NiFi flow has not yet been inspected or changed for
this validation branch. The specification and Python contract tests are
not evidence of live NiFi enforcement.
