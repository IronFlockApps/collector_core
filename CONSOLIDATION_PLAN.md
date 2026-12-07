# Collector consolidation: collector_core's part

Status: draft for discussion. It comes from the session of 2026-12-03, where the
work was put off. Most of the work is in the Industrial Collector; its plan is
`plc_collector/CONSOLIDATION_PLAN.md`.

## What changes in the family

- The **Modbus Collector** and the **OPC UA Collector** retire in favour of the
  Industrial Collector (repository `plc_collector`). The Modbus Collector is
  still on core 2.9; retiring it means it never needs the upgrade to 3.x.
- The **MTConnect Collector** stays its own app for a while. It and the
  Industrial Collector are both on core 3.0.1.

## Work items

### 1. Collect everything

An asset with no tag list collects every datapoint the device offers, up to a
limit. The Industrial Collector needs it for OPC UA (a server's browse tree)
and the MTConnect Collector already works this way (the agent's probe). The
2026-12-03 discussion asked for it to be built once for both. With MTConnect
staying a separate app, the core is the place they share.

The core already has the seam: `ProtocolAdapter.prepare_datapoints` may
discover datapoints and persist them through the `DatapointStore`
(MTConnect probe, BACnet object list), and `DatapointsChanged` makes the core
discover again. What the core lacks:

- **A tag limit.** Nothing caps how many datapoints a discovery puts into the
  catalog or a collection task reads. A core limit would protect every
  discovering app, with a clear `assetstatus` detail when discovery is cut
  short.
- **A shared meaning for "no tag list".** Today each adapter decides what an
  empty spec means.

Put off on 2026-12-03, because the Industrial Collector's assistant can
already browse an OPC UA server and build the tag list.

### 2. Documentation

`ARCHITECTURE.md` still names Modbus as a family member and OPC UA as a future
one. Update the family list once the two apps are out of the store.

### Not a core change

The OPC UA polling fallback belongs to the Industrial Collector:
`ProtocolSession.stream` already falls back to a poll loop over `read_values`,
and the Industrial Collector's own session decides when to subscribe.

## Open questions

- Should the tag limit live in the core (one setting for every app, perhaps on
  `gateway_settings` or `assets`) or in each adapter?
- What does an empty tag list mean for apps that cannot discover (for example
  a Modbus register map): an error, or nothing to collect?
- If MTConnect later moves into the Industrial Collector, does the shared part
  still belong in the core, or in the Industrial Collector alone?
