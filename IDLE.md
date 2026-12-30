# Optional server session cleanup

The mihomo-core branch extends MetaCubeX/yamux at dd5f17c0be49.
The Go module retains its upstream import path. Consumers can use a
versioned Go module replacement as in aligoldenhat/remnawave-mcore.

A server connection wrapper can provide a shared policy per listener
through the method `YamuxIdlePolicy() *yamux.IdlePolicy`. Return a policy
created with `yamux.NewIdlePolicy(0)` for observation only. A positive
duration enables cleanup. Connections without a policy and client-side
sessions do not get timers.

The timer starts when the session is empty and stops when a stream
registers. Keepalives never count as streams. A silent but open stream
prevents cleanup. Registration and expiry are serialized under the
stream lock. An open request still in transit when expiry wins may
require a retry.

Call `policy.Stats()` to sample gauges, cumulative empty-age buckets
and total idle closes. Do not sum overlapping age buckets. Snapshots
can change during collection.

Run `go test ./...` and `go test -race -count=3 -run '^TestIdle' .`.
