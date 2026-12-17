# uc_sr_bw: selective repeat over UC (phase 1)

Benchmark for the UC-SR plan: can a host move data over **UC** queue pairs and
recover lost blocks with **selective retransmission in software**, at the rates
of the SC path (60–80 Gb/s, 146 ms RTT), with acceptable CPU?

RC recovers from loss with go-back-N: one lost packet resends everything in
flight. At SC26, with our traffic in the lowest-priority class, that collapsed a
transfer from 58.9 Gb/s to 2.2 Gb/s. UC has no retransmission at all, so loss
handling moves to software, where it can be selective.

## How it works

- **Data:** one UC QP, `RDMA WRITE with immediate`, one block per message
  (default 16 KiB). The immediate is the block number. A block that loses any
  packet is dropped whole by the receiving NIC and produces no completion.
  Block *b* lands in receiver slot *b* mod *slots*. The first 16 bytes carry
  *b* (so the receiver can check placement; `-n` turns the check off) and the
  **transmission number**, which grows by one with every write, first send or
  retransmission.
- **Control:** a second UC QP (SEND). The receiver sends a status every `-I` ms
  and as soon as a gap appears (at most once per ms): its lowest missing block,
  its highest received block, the highest transmission number it has seen,
  and a bitmap of the blocks in between. Statuses are cumulative, so a lost
  status is simply replaced by the next one. (The first version used RC here:
  when the loss also hit the control channel, RC stopped for its
  retransmission timeout, tens of ms, and then delivered old statuses in a
  burst, which caused a retransmission storm in the lab.) The end of the
  transfer is confirmed over the TCP connection; until then the receiver keeps
  sending statuses, and the sender gives up after 5 s without any.
- **Sender:** writes on one QP arrive in order, so a block the bitmap shows
  missing is lost **if its last transmission number is lower than the highest
  one the receiver has seen**: something sent after it arrived. No timer, not
  fooled by late statuses, and lost retransmissions are found the same way.
  Only writes sent after the last one that arrived (losses at the tail of the
  flow) need a timeout, 2 RTT + 4 intervals, used only when the receiver's
  transmission number stopped advancing while statuses still arrive. New
  blocks go out only while they fit in the receiver's window.
- **Simulated loss:** the lab does not drop packets, so `-l P` makes the sender
  skip a fraction P of its transmissions (first sends and retransmissions alike),
  in bursts of `-B` blocks. The receiver sees exactly what a real loss looks
  like: a missing completion.

- **Pacing (`-r`):** a token bucket that holds at most 64 blocks. (Before,
  the allowance grew with elapsed time and was never capped: after a second
  with the window full, the sender caught up by firing at line rate, which
  overran the 80G shaper in the lab and made the loss oscillate.)
- **Rate control (`-A`, phase 3):** AIMD on the sender's own loss rate, the
  only signal on a path whose low-priority class has no buffer and no ECN.
  Time is cut into epochs of a quarter of max(RTT, 4 status intervals),
  back to back and several in flight (at least 512 transmissions each). An
  epoch is the range of transmission numbers sent during it; once a later
  transmission has arrived, all of its losses are known and it is judged;
  epochs opened before the last cut are skipped. Loss above 2%: the rate
  drops to what got through in the epoch, (sent − lost) / duration, minus 2%
  (offering 90 into 80 loses 11% and lands at about 78 in one step), never
  by more than 30% per epoch. Loss below 0.5%: the rate grows by 1% of the
  ceiling per RTT, doubling every clean RTT up to 10% per RTT, so it comes
  back quickly after production traffic leaves. In between: hold. The
  ceiling is `-r` (100 Gb/s without it). Random loss that is not congestion
  also cuts the rate when it is above 2%. Epochs sent at less than half the
  rate (window full, end of the transfer) are not judged on loss.
- **Start-up and queue drain (after the 2026-12-17 loop A/B):** on the
  233 ms loop, starting at 100 Gb/s into the 78 Gb/s shaper cost 20% of the
  blocks and 40% of the throughput against starting at 80 (three alternated
  runs each); the measured delay reached 460-550 ms (a queue of 230-320 ms)
  and loss came in waves at the same points in every run. A first version
  (24d3a61: start at 70%, +25% per RTT) did no better on the loop (A/B,
  2+2 runs: 43.6 / 47.6 against 58.4 / 65.9 Gb/s): verdicts come one RTT
  late, so the ramp kept growing on epochs sent below the bottleneck and
  reached the ceiling before the first queue was seen (the simulator shows
  the same once traced). Now the rate starts at 70% of the ceiling (`-G`),
  grows 10% per RTT, never more than 10% over the rate the judged epoch was
  sent at, and the start-up ends at the first epoch during which the queue
  grew by more than 2% of its duration (the bottleneck compresses it), or
  with a queue above 10 ms, or more than 5% loss.
- **Receiver timestamps:** statuses carry the receiver's clock at the newest
  arrival; against the send time of that transmission it is the one-way
  delay plus a constant offset, so the queueing delay and how much the queue
  grew during an epoch are exact, instead of carrying up to one status
  interval (5 ms) of noise from the round trip. The status magic is now
  "UCS2": an older peer's statuses are refused.
  Queueing delay (the delay column above the lowest seen) above 30 ms
  drains the queue: the target is what got through, measured on the
  receiver's clock (the send duration stretched by how much the delay grew
  during the epoch), minus 2%; the rate goes to target x (1 - queue / RTT),
  at least half of it, for about one RTT, then back to target; the backlog
  counts what was sent above the bottleneck since the delay sample (one
  path delay). Increases stop while the queue grows, and within 2% of the
  highest rate that got through at a drain they are 1% of the ceiling per
  RTT (doubling took the loop from 77 to 87 in one RTT, and the next second
  lost 37%). (Before: 2%
  below what got through, at most 5% per RTT, which took ~5 s to empty a
  250 ms queue.) Above 10 ms it holds. On the SC circuit's class (no
  buffer) it stays at zero.
- **Tail probe:** a block lost among the last ones sent has no later arrival
  to reveal it, and the timeout waits 2 RTT + 4 intervals. Once the newest
  transmission is older than the current path delay plus 3 status intervals
  and arrivals have stopped for 3 intervals, everything sent after the
  newest arrival is resent. Simulated, 28 GiB on the loop with the last 8
  blocks lost: 3.45 s instead of 3.92 s.
- **Traces:** `-V FILE` (bench) or `RDMA_UCSR_TRACE=FILE` (rdsend) writes
  one CSV line per verdict: epoch sent / delivered / delivered on the
  receiver's clock, loss, RTT, queueing delay, rate before and after, action.
  `tools/nic_counters.sh snap|diff` shows which NIC counters moved during a
  run (receive buffer exhaustion, ECN / CNP, pause frames, discards).

The state machine and the rate control are in `uc_sr_core.h`, with no verbs,
so `uc_sr_test` can run them over a simulated path (rate, delay, loss, a
shaper with or without a queue, capacity that changes) on any machine.

## Build

```bash
make bench          # bench/uc_sr_bw and bench/uc_sr_test
make bench-test     # simulated-link scenarios; exits 1 if any block is lost or duplicated
```

`uc_sr_test GBPS RTT_MS BLOCK_KIB WINDOW_BDP LOSS BURST GIB` runs one scenario,
for example `./bench/uc_sr_test 60 146 16 3 0.01 1 100`.

## Run

Receiver first, then sender. The sender chooses block size, window, total size
and RTT; the receiver takes them from it.

```bash
# receiver
sudo numactl -N0 -m0 ./bench/uc_sr_bw -v
# sender
sudo numactl -N1 -m0 ./bench/uc_sr_bw -v -b 16K -s 50G -r 60 <receiver IPv4>
```

| Option | Default | Meaning |
|---|---|---|
| `-b SIZE` | 16K | block size (one UC message) |
| `-w SIZE` | 3 × BDP | window; default from `-r` (or 100 Gb/s) and the RTT, at least 256 MiB. Allocated and registered on both hosts |
| `-s SIZE` | 10G | total to transfer |
| `-r GBPS` | none | software rate limit; without it, use `dcb maxrate` on the sender's port |
| `-R MS` | measured | RTT; default from the TCP setup connection |
| `-I MS` | 5 | status interval |
| `-l P`, `-B N` | 0, 1 | simulated loss and burst length |
| `-T 1\|2` | 2 | RoCE version for the automatic GID; `-d DEV -x INDEX` to choose by hand |
| `-p PORT` | 18600 | TCP setup port |
| `-L FILE` | none | per-second log as CSV, on either side (below) |
| `-v` | off | the same per-second figures on the terminal |

Both sides print goodput, duplicates and CPU time (user + system, as % of one
core). The sender also prints offered rate, retransmissions (by NACK and by
timeout) and how many transmissions each block needed.

## Per-second loss log (`-L`)

The path's own monitoring samples every 1–3 minutes and the low-priority class
has no buffer and no ECN, so loss is the only signal and the tool measures it
itself. Each side writes one line per second:

| Side | Columns |
|---|---|
| sender | `t_s, goodput_gbps, offered_gbps, new_blocks, retx_blocks, nack_lost, timeout_lost, simulated_drops, loss_pct, in_flight, statuses, delay_min_ms, delay_max_ms, rate_gbps` |
| receiver | `t_s, goodput_gbps, blocks_received, blocks_missing, loss_seen_pct, duplicates, holes_span, base, statuses, rq_min, max_loop_ms, reordered` |

- **Sender `loss_pct`:** blocks found lost this second (by NACK or timeout) over
  blocks sent this second. Detection lags the send by about one RTT, so a burst
  shows up a fraction of a second late. It counts every loss, retransmissions
  included. `simulated_drops` says how much of it was `-l`.
- **Receiver `loss_seen_pct`:** blocks found missing when a later block arrived,
  over the blocks that should have arrived. It does not see a lost
  retransmission (it arrives below the receiver's highest block), so in the
  simulation it catches about 99% of the losses at 1% loss.
- **Sender `delay_min_ms`/`delay_max_ms`:** age of the newest write the
  receiver had when its status reached the sender: RTT plus queueing on the
  path plus up to one status interval. Taken only from statuses that report
  a newer write, so a pause in arrivals does not inflate it. Above RTT + interval it measures the
  queue in front of the receiver (a router shaper, for example).
- **Receiver `reordered`:** arrivals whose transmission number is lower than
  one already received. The loss rule assumes writes arrive in order (true on
  one QP over a path that does not reorder); a non-zero count means the path
  reorders, which also makes UC drop whole multi-packet blocks (the reason
  SDR-RDMA sends one write per packet). It must stay 0.
- `goodput_gbps` is acknowledged (sender) or unique received (receiver) data;
  `offered_gbps` includes retransmissions.

The final lines repeat the totals: retransmissions on the sender, blocks found
missing on the receiver.

## Phase 1 test plan

1. **Lab, no loss** (`-l 0`): goodput against `ib_write_bw` at the same rate,
   and CPU per side, for `-b 4K`, `16K` and `64K`. Question: does one core
   keep up with the message rate (about 2 M blocks/s at 70 Gb/s with 4 KiB)?
2. **Lab, simulated loss** (`-l 0.001`, `0.01`, `0.05`; `-B 1` and `16`): every
   block arrives (`duplicates`, `bad data` near 0), retransmissions ≈ drops.
   Use `-R 146` to make the window and timeouts as long as on the SC path.
3. **SC path:** UC with the port at 60, 70 and 80 Gb/s, against RC at 60
   (58.9 Gb/s at SC26).

## Simulated results (`uc_sr_test`, 60 Gb/s, 146 ms, window 3 × BDP)

| Block | Loss per block | Size | Goodput / ideal | Retransmissions | Duplicates |
|---|---|---|---|---|---|
| 16 KiB | 0 | 10 GiB | 100% | 0 | 0 |
| 16 KiB | 1e-3 | 10 GiB | 91.2% | 631 | 0 |
| 16 KiB | 1e-2 | 10 GiB | 77.7% | 6 714 | 0 |
| 16 KiB | 1e-2 | 100 GiB | 91.8% | 66 229 | 0 |
| 4 KiB | 1e-2 | 10 GiB | 77.1% | 26 651 | 0 |
| 16 KiB | 1e-2, bursts of 16 | 10 GiB | 90.5% | 6 560 | 0 |
| 16 KiB | 5e-2, bursts of 64, window 4 × BDP | 10 GiB | 77.3% | 32 128 | 0 |

Retransmissions equal drops exactly: no block is resent unless it was lost.
With a bad control channel (half the statuses lost, the rest held 70 ms out
of every 100 ms and delivered late) every block still arrives once, with no
extra retransmissions; goodput drops (61.6% at 146 ms with 1e-2 loss, 45.5% in
the lab-like case) because the window cannot advance while statuses are held.

Short transfers lose most to the last recoveries (about 1.5 RTT each at the
end). In long ones the cost is blocks lost twice, which hold the window for 3
RTT: a window of 4 × BDP or more absorbs them.

## Simulated rate control (`uc_sr_test`, 90 Gb/s offered into an 80 Gb/s shaper)

| Path | Fixed 90 | `-A` (start-up + drain + timestamps) |
|---|---|---|
| SC circuit: 146 ms, no buffer, 40 GiB | 54.4 Gb/s, 10.9% loss | **76.7 Gb/s** (97.4% of 80), 1.4% loss (starting at the ceiling: 78.0, 99.2%) |
| Same, capacity 80 → 50 for 3 s → 80, 80 GiB | — | 67.0 Gb/s (84.5%), 2.2% loss |
| No shaper, 1% random loss, 40 GiB | — | ramps to 90 and holds (loss between the thresholds) |
| Lab: 0.11 ms, 100 ms queue, 2 GiB window | 80.0 Gb/s, 2.3% loss | 79.8 Gb/s, no loss (7 drains) |
| Loop: 233 ms, 78 Gb/s shaper, 28 GiB, start at 100, 100 / 250 ms queue | — | 75.1 / 75.2 Gb/s (before the drain: 74.4 / 70.7, 3.6 / 5.6% loss); default start (70): 74.1, no loss |

The start-up costs about 0.1–0.2 s against starting at the bottleneck (the
circuit row); it is there because starting 28% above the loop's shaper cost
40% on the real path, which the simulator does not reproduce (it shows ~5%).

Quarter-RTT epochs against one epoch per RTT, with a
production-traffic model (the capacity left for us drops from 80 to 30-60
Gb/s for 0.3-1.5 s, on average every 3 s; 233 ms; 5 seeds): no buffer 81.9%
→ 87.6% of the capacity left, 100 ms queue 84.2% → 89.2% (with the start-up,
drain and timestamps: 86.6% and 84.5%; the deeper drains cost there, in a
model that does not reproduce what overshooting does on the real loop). An oracle that
knows the capacity one RTT late gets 95.4%; a fixed rate of 85 (no rate
control) 78.7%, losing 14.7% of what it sends.

With no buffer the controller holds slightly above the capacity, losing 1–2%
(the target band), which selective repeat recovers cheaply.

## Lab results (datolita → turquesa, 80G shaper on the router, 16 KiB blocks)

- Every block delivered once in every run; no duplicates, no bad data.
- `-r 20/60/75`: exactly the rate, zero loss, about one core per side.
- `-r 80/90` with the default 256 MiB window: 78.26 Gb/s (the shaper's
  80 Gb/s of frames), zero loss: the window bounds the router queue.
- `-r 90 -w 2G`, before the pacing fix: about 20% loss, 4.5 M retransmissions
  (all by NACK, none by timeout), 24.8 Gb/s, oscillating 45 ↔ 0 Gb/s. After
  it: 43.0 Gb/s, 12.6% loss, still oscillating with a 5 s period; path delay
  up to 0.84 s, far more than the window can fill at 80 Gb/s, so the shaper
  sometimes drains much slower (not reproduced in the simulation).
- `-r 90 -A` with the default window: 78.26 Gb/s, no loss, 22.9 ms of
  standing queue (before the delay guard).
- `-r 90 -A -w 2G` hung at the end: the last 556 new blocks were lost while
  only retransmissions of lower blocks still arrived. They were above the
  receiver's highest block, so outside the bitmap, and sent before the
  newest arrival, so outside the tail timeout. Fixed: the loss rule now also
  covers blocks above highest; `uc_sr_test` has a tail stress test (20
  seeds) that hangs without the fix and a stall detector.
- `reordered` stayed 0 in every lab run.

## Setup time

Both sides allocate and register the whole window before the first block.
With the 6-8 GiB windows of the 233 ms international loop this took a few
seconds (one thread touching every page); the window is now populated by 8
threads (`MADV_POPULATE_WRITE`) before `ibv_reg_mr`, and both sides print
`setup ...: populated in, registered in, QP handshake` (the sender's handshake
time includes waiting for the receiver's setup). The rate itself starts at the
ceiling (`-r`); the first second's goodput is lower only because
acknowledgements take one RTT to come back.

## Phase 2: rdsend / rdrecv

`RDMA_TRANSPORT=uc-sr` on the sender (see the main README). File data cannot
carry the 16-byte header the benchmark uses, so the receiver reports the
block that arrived last and the sender looks up that block's last
transmission number (same results in `uc_sr_test`, which runs every scenario
header-less too). The receiver also advertises how far its memory is ready:
direct-mode ring slots already written to disk, or chunks prefaulted for an
ODP destination.

## Not yet

- Several UC QPs or receive threads (if one core is not enough).
