# Benchmarks

Every measured number goes here, with its date, machine and command (spec 16.1). The targets are in spec section 13. A missed target is recorded with the real number and the reason.

## Phase 0

### Mock backend decode rate (T0-10)

**Setup:** 100 tokens at `decode_tps = 100`, no time to first token. That should be 99 gaps of 10 ms, so 990 ms from the first token to the last. The pass bound is ±10%.

**Command:**

```bash
go test -count=3 -run TestRealTimeRate -v ./internal/mockbackend
```

| Date | Machine | First to last | Gap p50 | Largest gap |
|---|---|---|---|---|
| 2026-10-22 | Windows 11, Go 1.26.2, native | 990.1 ms | 10.02 ms | 10.80 ms |
| 2026-10-22 | Windows 11, Go 1.26.2, native | 990.4 ms | 9.94 ms | 51.80 ms |
| 2026-10-22 | Windows 11, Go 1.26.2, native | 989.9 ms | 10.03 ms | 14.83 ms |
| 2026-10-22 | Windows 11, Go 1.26.2, native | 990.1 ms | 10.04 ms | 11.61 ms |
| 2026-10-22 | `golang:1.26.2` Linux container on Docker Desktop | 991.2 ms | 9.95 ms | 11.16 ms |

With 99 gaps, p99 is the largest gap.

**Single late tokens don't shift the stream.** One Windows run had one 51.8 ms stall, but the total stayed within 0.5 ms. The engine schedules tokens at absolute virtual times, so a late timer is followed by tokens that catch up.

### Client disconnect (T0-09)

**Result:** after the client cancels, the mock's handler ends and frees its decode slot within the asserted 100 ms (NFR-05 groundwork for Phase 1). The waiting request then takes the slot. This passed on every run, 4 of 4 on Windows and on Linux. The test asserts the bound but does not record the exact time; Phase 1 measures the gateway's cancellation time precisely.

**Command:**

```bash
go test -count=3 -run TestClientDisconnectFreesTheSlot -v ./internal/mockbackend
```
