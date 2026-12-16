/*
 * uc_sr_test.c - runs the uc_sr_core.h state machine over a simulated link
 * (fixed rate, fixed one-way delay, simulated loss) and checks that every
 * block arrives exactly once. No RDMA hardware needed.
 *
 *   ./uc_sr_test                      # built-in scenarios, exits 1 on failure
 *   ./uc_sr_test GBPS RTT_MS BLOCK_KIB WINDOW_BDP LOSS BURST GIB
 */
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include "uc_sr_core.h"

struct ev { uint64_t t, b, txseq; };
struct sv { uint64_t t; struct sr_status *st; };

struct result {
  double goodput_gbps, ideal_gbps, seconds;
  uint64_t retx, nack, rto, dropped, dups, stale, skipped;
  int ok;
};

/* Control channel impairments: statuses lost with probability ctrl_loss;
 * every stall_every_ms the channel stops for stall_ms and then delivers the
 * backlog late (what a retransmitting RC control QP did in the lab). */
static double ctrl_loss, stall_ms, stall_every_ms;

static struct result run(double gbps, double rtt_ms, uint32_t block, double window_bdp,
                         double loss, uint32_t burst, double gib, double status_ms, int verbose) {
  struct result res = {0};
  uint64_t nblocks = (uint64_t)(gib * (1ull << 30)) / block;
  double bdp_bytes = gbps * 1e9 / 8 * rtt_ms / 1e3;
  uint64_t nslots = sr_round_slots((uint64_t)(window_bdp * bdp_bytes / block));
  if (nslots < 64) nslots = 64;
  uint64_t dt = (uint64_t)(block * 8.0 / gbps);             /* ns on the wire per block */
  if (dt == 0) dt = 1;
  uint64_t d = (uint64_t)(rtt_ms * 1e6 / 2);                /* one-way delay, ns */
  uint64_t interval = (uint64_t)(status_ms * 1e6);

  struct sr_rx rx;
  struct sr_tx tx;
  struct sr_loss l;
  sr_rx_init(&rx, nblocks, nslots);
  uint64_t rtt_ns = (uint64_t)(rtt_ms * 1e6);
  sr_tx_init(&tx, nblocks, nslots, 2 * rtt_ns + 4 * interval);
  sr_loss_init(&l, loss, burst, 12345);
  struct sr_loss cl;
  sr_loss_init(&cl, ctrl_loss, 1, 777);
  uint64_t stall = (uint64_t)(stall_ms * 1e6), stall_every = (uint64_t)(stall_every_ms * 1e6);

  uint64_t qcap = 4 * nslots + 1024;
  struct ev *q = malloc(qcap * sizeof(*q));
  uint64_t qh = 0, qt = 0;
  /* statuses in flight: at most one per ms plus one per interval over an RTT */
  uint64_t scap = (uint64_t)(rtt_ms + 16 + stall_ms) * 2 + 64;
  struct sv *sq = malloc(scap * sizeof(*sq));
  size_t smax = sr_status_max(nslots);
  for (uint64_t i = 0; i < scap; i++) sq[i].st = malloc(smax);
  uint64_t sh = 0, st_ = 0;

  uint64_t t = 0, next_status = interval, last_gap_status = 0, next_rto = interval;
  uint64_t wire_free = 0;
  uint64_t limit = (uint64_t)(3600e9);
  while (rx.base < nblocks && t < limit) {
    /* 1. data arrivals */
    while (qh != qt && q[qh].t <= t) {
      sr_rx_on_block(&rx, q[qh].b, q[qh].txseq);
      qh = (qh + 1) % qcap;
    }
    /* 2. receiver status */
    int gap = rx.new_gap && t - last_gap_status >= 1000000;
    if (t >= next_status || gap) {
      if ((st_ + 1) % scap == sh) { fprintf(stderr, "status ring full\n"); exit(2); }
      sr_rx_status(&rx, sq[st_].st);
      uint64_t at = t + d;
      if (stall_every) {                       /* held until the stall ends */
        uint64_t phase = at % stall_every;
        if (phase < stall) at += stall - phase;
      }
      sq[st_].t = at;
      if (!sr_loss_drop(&cl)) st_ = (st_ + 1) % scap;
      if (gap) last_gap_status = t;
      if (t >= next_status) next_status = t + interval;
    }
    /* 3. status arrivals */
    while (sh != st_ && sq[sh].t <= t) {
      sr_tx_on_status(&tx, sq[sh].st, t);
      sh = (sh + 1) % scap;
    }
    /* 4. timeout scan */
    if (t >= next_rto) { sr_tx_rto_scan(&tx, t); next_rto = t + interval; }
    /* 5. sender */
    if (t >= wire_free) {
      uint64_t b = sr_tx_pick(&tx);
      if (b != UINT64_MAX) {
        uint64_t txseq = sr_tx_sent(&tx, b, t);
        if (!sr_loss_drop(&l)) {
          q[qt].t = t + d; q[qt].b = b; q[qt].txseq = txseq;
          qt = (qt + 1) % qcap;
        }
        wire_free = t + dt;
      }
    }
    /* advance to the next interesting time */
    uint64_t nt = UINT64_MAX;
    if (wire_free > t) nt = wire_free; else nt = t + dt;
    if (qh != qt && q[qh].t < nt) nt = q[qh].t;
    if (sh != st_ && sq[sh].t < nt) nt = sq[sh].t;
    if (next_status < nt) nt = next_status;
    if (next_rto < nt) nt = next_rto;
    t = nt > t ? nt : t + 1;
  }
  /* deliver the final status so the sender sees everything acked */
  sr_rx_status(&rx, sq[st_].st);
  sr_tx_on_status(&tx, sq[st_].st, t + d);

  res.seconds = t / 1e9;
  res.goodput_gbps = nblocks * (double)block * 8 / t;
  res.ideal_gbps = nblocks * (double)block * 8 / (nblocks * dt + d);
  res.retx = tx.tx_retx; res.nack = tx.nack_retx; res.rto = tx.rto_retx;
  res.dropped = l.dropped; res.dups = rx.dups; res.stale = rx.stale; res.skipped = rx.skipped;
  res.ok = rx.base == nblocks && rx.dups == 0 && rx.received == nblocks && tx.base == nblocks && rx.skipped <= l.dropped;
  if (verbose)
    printf("%5.1f Gb/s %4.0f ms blk %3u KiB win %.1fxBDP (%lu slots) loss %.0e burst %2u %5.1f GiB: "
           "goodput %5.2f Gb/s (%5.1f%% of ideal %.2f) retx %lu (nack %lu rto %lu) drops %lu seen %lu dups %lu %s\n",
           gbps, rtt_ms, block / 1024, window_bdp, (unsigned long)nslots, loss, burst, gib,
           res.goodput_gbps, 100 * res.goodput_gbps / res.ideal_gbps, res.ideal_gbps,
           (unsigned long)res.retx, (unsigned long)res.nack, (unsigned long)res.rto,
           (unsigned long)res.dropped, (unsigned long)res.skipped, (unsigned long)res.dups, res.ok ? "OK" : "FAIL");
  for (uint64_t i = 0; i < scap; i++) free(sq[i].st);
  sr_rx_free(&rx); sr_tx_free(&tx); free(q); free(sq);
  return res;
}

int main(int argc, char **argv) {
  if (argc == 8) {
    struct result r = run(atof(argv[1]), atof(argv[2]), atoi(argv[3]) * 1024, atof(argv[4]),
                          atof(argv[5]), atoi(argv[6]), atof(argv[7]), 5, 1);
    return r.ok ? 0 : 1;
  }
  int fail = 0;
  struct result r;
  /* no loss: no retransmissions, near ideal */
  r = run(60, 146, 16384, 3, 0, 1, 10, 5, 1);
  fail |= !r.ok || r.retx != 0;
  /* random loss */
  r = run(60, 146, 16384, 3, 1e-3, 1, 10, 5, 1); fail |= !r.ok;
  r = run(60, 146, 16384, 3, 1e-2, 1, 10, 5, 1); fail |= !r.ok;
  r = run(60, 146, 16384, 3, 1e-2, 1, 100, 5, 1); fail |= !r.ok;
  r = run(60, 146, 4096, 3, 1e-2, 1, 10, 5, 1);   fail |= !r.ok;
  /* bursts */
  r = run(60, 146, 16384, 3, 1e-2, 16, 10, 5, 1); fail |= !r.ok;
  r = run(60, 146, 16384, 4, 5e-2, 64, 10, 5, 1); fail |= !r.ok;
  /* small window: correctness when the window limits */
  r = run(60, 146, 16384, 0.5, 1e-2, 1, 2, 5, 1); fail |= !r.ok;
  /* lab-like: LAN RTT, window much longer than the status interval, slow statuses */
  r = run(90, 0.11, 16384, 200, 0, 1, 10, 20, 1);    fail |= !r.ok || r.retx != 0;
  r = run(90, 0.11, 16384, 200, 1e-3, 1, 10, 20, 1); fail |= !r.ok;
  /* heavy loss, tiny window, LAN RTT */
  r = run(100, 0.1, 16384, 2, 0.2, 4, 1, 1, 1);  fail |= !r.ok;
  /* lab run 3: data loss and a bad control channel (half the statuses lost,
   * the rest stalled 70 ms out of every 100 ms and delivered late) */
  ctrl_loss = 0.5; stall_ms = 70; stall_every_ms = 100;
  printf("control channel: 50%% of statuses lost, stalls of 70 ms every 100 ms\n");
  r = run(90, 0.11, 16384, 200, 1e-2, 8, 10, 5, 1);  fail |= !r.ok || r.dups != 0;
  r = run(60, 146, 16384, 3, 1e-2, 1, 10, 5, 1);     fail |= !r.ok || r.dups != 0;
  ctrl_loss = 0; stall_ms = 0; stall_every_ms = 0;
  printf(fail ? "FAILED\n" : "all scenarios delivered every block exactly once\n");
  return fail;
}
