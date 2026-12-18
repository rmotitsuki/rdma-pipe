/*
 * uc_sr_test.c - runs the uc_sr_core.h state machine over a simulated path
 * and checks that every block arrives exactly once. No RDMA hardware needed.
 *
 * The path: the sender paces blocks at its rate (fixed, or set by the rate
 * controller), random loss (optional), then an optional bottleneck (a shaper
 * of cap_gbps with a FIFO of queue_ms that drops when full; queue_ms 0 = no
 * buffer, like the low-priority class on the SC circuit), then a fixed
 * one-way delay. Statuses go back over a control channel that can lose and
 * stall them.
 *
 *   ./uc_sr_test                      # built-in scenarios, exits 1 on failure
 *   ./uc_sr_test GBPS RTT_MS BLOCK_KIB WINDOW_BDP LOSS BURST GIB
 */
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <math.h>
#include "../uc_sr_core.h"

struct cfg {
  const char *name;
  double gbps;            /* sender line rate (and rate-control ceiling) */
  double rtt_ms;
  uint32_t block;
  double window_bdp;      /* window in BDPs at gbps, unless window_mib */
  double window_mib;
  double loss;
  uint32_t burst;
  double gib;
  double status_ms;
  /* control channel */
  double ctrl_loss, stall_ms, stall_every_ms;
  /* bottleneck */
  double cap_gbps, queue_ms;
  double cap2_gbps, cap2_from_s, cap2_to_s;   /* capacity cap2 during [from, to) */
  int rc;                 /* rate control on */
  double start_gbps;      /* rate control: starting rate (0 = default ramp from half) */
  int no_probe;           /* no tail probe (timeout only) */
  uint32_t tail_drop;     /* the first transmission of the last tail_drop blocks is lost */
  FILE *trace;            /* rate-control verdicts (CSV) */
  uint64_t seed;
  int no_txseq;           /* writes carry no transmission number (rdsend) */
  uint64_t credit;        /* receiver takes at most base + credit blocks (0 = all) */
  double out_from_s, out_to_s; /* outage: every write in [from, to) is lost */
  uint32_t ring_chunk;    /* > 0: receiver ring of chunks of this many blocks, `credit`
                             blocks deep (direct mode); checks slot reuse order */
  int prod;               /* production traffic: the capacity left for us drops
                             from cap_gbps to 30-60 Gb/s for 0.3-1.5 s, on
                             average every 3 s (the international loop, morning) */
};

struct ev { uint64_t t, b, txseq; };
struct sv { uint64_t t; struct sr_status *st; };

struct result {
  double goodput_gbps, ideal_gbps, seconds, final_rate;
  uint64_t retx, nack, rto, probe, dropped, dups, stale, skipped, sent, decreases;
  int ok;
};

static struct result run(const struct cfg *c, int verbose) {
  struct result res = {0};
  uint32_t block = c->block;
  uint64_t nblocks = (uint64_t)(c->gib * (1ull << 30)) / block;
  double bdp_bytes = c->gbps * 1e9 / 8 * c->rtt_ms / 1e3;
  double wbytes = c->window_mib > 0 ? c->window_mib * (1 << 20) : c->window_bdp * bdp_bytes;
  uint64_t nslots = sr_round_slots((uint64_t)(wbytes / block));
  if (nslots < 64) nslots = 64;
  uint64_t d = (uint64_t)(c->rtt_ms * 1e6 / 2);             /* one-way delay, ns */
  uint64_t interval = (uint64_t)(c->status_ms * 1e6);
  uint64_t rtt_ns = (uint64_t)(c->rtt_ms * 1e6);

  struct sr_rx rx;
  struct sr_tx tx;
  struct sr_loss l, cl;
  struct sr_rc rc;
  sr_rx_init(&rx, nblocks, nslots);
  uint64_t rto = 2 * rtt_ns + 4 * interval;
  sr_tx_init(&tx, nblocks, nslots, rto);
  if (c->credit) { tx.rx_limit = c->credit; rx.limit = c->credit; }
  sr_loss_init(&l, c->loss, c->burst, c->seed ? c->seed * 7919 : 12345);
  sr_loss_init(&cl, c->ctrl_loss, 1, 777);
  uint64_t epoch = rtt_ns > 4 * interval ? rtt_ns : 4 * interval;
  sr_rc_init(&rc, c->gbps, 1, block, epoch, 1000000000ull + 4 * rtt_ns);
  sr_rc_start_at(&rc, c->start_gbps);
  rc.trace = c->trace;
  sr_rc_trace_header(&rc, 0);
  uint64_t stall = (uint64_t)(c->stall_ms * 1e6), stall_every = (uint64_t)(c->stall_every_ms * 1e6);
  uint64_t qns = (uint64_t)(c->queue_ms * 1e6);
  uint64_t c2from = (uint64_t)(c->cap2_from_s * 1e9), c2to = (uint64_t)(c->cap2_to_s * 1e9);
  /* production schedule: segments [end, capacity] */
  enum { NSEG = 4096 };
  static uint64_t seg_end[NSEG];
  static double seg_cap[NSEG];
  int nseg = 0, seg = 0;
  if (c->prod) {
    uint64_t ps = 0xC0FFEEull + c->seed, tt = 0;
    for (nseg = 0; nseg + 1 < NSEG; nseg += 2) {
      tt += (uint64_t)(-3e9 * log(1 - sr_rand01(&ps)));          /* free, mean 3 s */
      seg_end[nseg] = tt; seg_cap[nseg] = c->cap_gbps;
      tt += (uint64_t)((0.3 + 1.2 * sr_rand01(&ps)) * 1e9);       /* busy 0.3-1.5 s */
      seg_end[nseg + 1] = tt; seg_cap[nseg + 1] = 30 + 30 * sr_rand01(&ps);
    }
  }

  uint64_t qcap = 8 * nslots + (1u << 20);
  struct ev *q = malloc(qcap * sizeof(*q));
  uint64_t qh = 0, qt = 0;
  uint64_t scap = (uint64_t)(c->rtt_ms + 16 + c->stall_ms + c->queue_ms) * 2 + 64;
  struct sv *sq = malloc(scap * sizeof(*sq));
  size_t smax = sr_status_max(nslots);
  for (uint64_t i = 0; i < scap; i++) sq[i].st = malloc(smax);
  uint64_t sh = 0, st_ = 0;

  uint64_t t = 0, next_status = interval, last_gap_status = 0, next_rto = interval;
  uint64_t wire_free = 0, bfree = 0, bdrops = 0;
  uint64_t limit = (uint64_t)(3600e9), last_progress = 0, progress_base = 0;
  int stalled = 0;
  uint64_t bad_status = 0, ring_violations = 0;
  /* direct mode: chunk k lands in ring slot k % R; a write of an older chunk
   * must never follow one of a newer chunk into the same slot */
  uint64_t R = c->ring_chunk ? c->credit / c->ring_chunk : 0;
  uint64_t *slot_chunk = R ? calloc(R, sizeof(uint64_t)) : NULL;   /* 1 + newest chunk sent */
  if (R) { tx.rx_limit = rx.limit = R * c->ring_chunk; }
  while (rx.base < nblocks && t < limit) {
    /* no progress for 10 s of simulated time: a deadlock */
    if (rx.base != progress_base) { progress_base = rx.base; last_progress = t; }
    else if (t - last_progress > 10000000000ull) { stalled = 1; break; }
    /* 1. data arrivals */
    while (qh != qt && q[qh].t <= t) {
      rx.now_ns = q[qh].t + 7777777;   /* receiver clock: arrival time plus an offset */
      sr_rx_on_block(&rx, q[qh].b, c->no_txseq ? 0 : q[qh].txseq);
      if (R) rx.limit = (rx.base / c->ring_chunk + R) * c->ring_chunk;   /* whole chunks on disk */
      else if (c->credit) rx.limit = rx.base + c->credit;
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
      if (sr_status_check(sq[sh].st, sr_status_size(sq[sh].st), nslots, nblocks) != 0) bad_status++;
      sr_tx_on_status(&tx, sq[sh].st, t);
      sh = (sh + 1) % scap;
    }
    /* 4. timeout scan, rate control */
    if (t >= next_rto) {
      sr_tx_rto_scan(&tx, t);
      if (!c->no_probe) sr_tx_tail_probe(&tx, t, 3 * interval);
      next_rto = t + interval;
    }
    if (c->rc) sr_rc_tick(&rc, &tx, t);
    /* 5. sender */
    if (t >= wire_free) {
      uint64_t b = sr_tx_pick(&tx);
      double rate = c->rc ? rc.rate_gbps : c->gbps;
      if (c->rc == 2) {                  /* oracle: knows the capacity one RTT late */
        uint64_t tl = t > rtt_ns ? t - rtt_ns : 0; int k = 0;
        while (k + 1 < nseg && tl >= seg_end[k]) k++;
        rate = seg_cap[k] * 0.98;
      }
      uint64_t dt = (uint64_t)(block * 8.0 / rate);
      if (dt == 0) dt = 1;
      if (b != UINT64_MAX) {
        uint64_t txseq = sr_tx_sent(&tx, b, t);
        if (R) {
          uint64_t k = b / c->ring_chunk, s = k % R;
          if (k + 1 < slot_chunk[s]) ring_violations++;
          if (k + 1 > slot_chunk[s]) slot_chunk[s] = k + 1;
        }
        int lost = sr_loss_drop(&l);
        if (!lost && c->tail_drop && b + c->tail_drop >= nblocks && tx.tx_count[b % nslots] == 1) {
          lost = 1; bdrops++;
        }
        if (!lost && t >= (uint64_t)(c->out_from_s * 1e9) && t < (uint64_t)(c->out_to_s * 1e9)) { lost = 1; bdrops++; }
        uint64_t arrive = t + d;
        if (!lost && c->cap_gbps > 0) {
          double capg = (t >= c2from && t < c2to) ? c->cap2_gbps : c->cap_gbps;
          if (c->prod) {
            while (seg + 1 < nseg && t >= seg_end[seg]) seg++;
            capg = seg_cap[seg];
          }
          uint64_t svc = (uint64_t)(block * 8.0 / capg);
          /* queue full: tail drop. "No buffer" still holds a few blocks
           * (a shaper's burst), otherwise a rate just above the capacity
           * would lose every other block. */
          uint64_t qmax = qns > 4 * svc ? qns : 4 * svc;
          if (bfree > t + qmax) { lost = 1; bdrops++; }
          else {
            uint64_t dep = (bfree > t ? bfree : t) + svc;
            bfree = dep;
            arrive = dep + d;
          }
        }
        if (!lost) {
          if ((qt + 1) % qcap == qh) { fprintf(stderr, "data ring full\n"); exit(2); }
          q[qt].t = arrive; q[qt].b = b; q[qt].txseq = txseq;
          qt = (qt + 1) % qcap;
        }
        wire_free = t + dt;
      }
    }
    /* advance to the next interesting time */
    uint64_t nt = wire_free > t ? wire_free : t + 1000;
    if (qh != qt && q[qh].t < nt) nt = q[qh].t;
    if (sh != st_ && sq[sh].t < nt) nt = sq[sh].t;
    if (next_status < nt) nt = next_status;
    if (next_rto < nt) nt = next_rto;
    t = nt > t ? nt : t + 1;
  }
  /* deliver the final status so the sender sees everything acked */
  sr_rx_status(&rx, sq[st_].st);
  sr_tx_on_status(&tx, sq[st_].st, t + d);

  uint64_t drops = l.dropped + bdrops;
  res.seconds = t / 1e9;
  res.goodput_gbps = nblocks * (double)block * 8 / t;
  double ideal_rate = c->cap_gbps > 0 && c->cap_gbps < c->gbps ? c->cap_gbps : c->gbps;
  if (c->prod) {                       /* average capacity left for us over the run */
    double acc = 0; uint64_t prev = 0;
    for (int i = 0; i < nseg && prev < t; i++) {
      uint64_t e = seg_end[i] < t ? seg_end[i] : t;
      acc += seg_cap[i] * (double)(e - prev);
      prev = e;
    }
    ideal_rate = acc / t;
  }
  res.ideal_gbps = nblocks * (double)block * 8 / (nblocks * block * 8.0 / ideal_rate + d);
  res.retx = tx.tx_retx; res.nack = tx.nack_retx; res.rto = tx.rto_retx; res.probe = tx.probe_retx;
  res.dropped = drops; res.dups = rx.dups; res.stale = rx.stale; res.skipped = rx.skipped;
  res.sent = tx.tx_new + tx.tx_retx;
  res.final_rate = rc.rate_gbps; res.decreases = rc.decreases;
  res.ok = tx.next <= (c->credit ? (rx.limit > nblocks ? nblocks : rx.limit) : nblocks) && rx.base == nblocks && rx.dups == 0 && rx.reordered == 0 && rx.received == nblocks && tx.base == nblocks &&
           rx.skipped <= drops && !stalled && tx.rq_overflow == 0 &&
           bad_status == 0 && ring_violations == 0;
  if (verbose) {
    printf("%-34s goodput %6.2f Gb/s (%5.1f%% of %.0f) %5.1f s, loss %6.3f%%, retx %lu (nack %lu probe %lu rto %lu), dups %lu",
           c->name, res.goodput_gbps, 100 * res.goodput_gbps / res.ideal_gbps, ideal_rate, res.seconds,
           100.0 * drops / res.sent, (unsigned long)res.retx, (unsigned long)res.nack, (unsigned long)res.probe,
           (unsigned long)res.rto, (unsigned long)res.dups);
    if (c->rc) printf(", rate %.1f (%lu cuts, %lu drains, %lu epochs)", rc.rate_gbps, (unsigned long)rc.decreases,
                      (unsigned long)rc.drains, (unsigned long)rc.epochs);
    printf(" %s%s%s\n", res.ok ? "OK" : "FAIL", stalled ? " (stalled)" : "",
           tx.rq_overflow ? " (retransmit queue overflowed)" : "");
    if (bad_status || ring_violations)
      printf("  %lu statuses failed sr_status_check, %lu writes into a reused ring slot\n",
             (unsigned long)bad_status, (unsigned long)ring_violations);
  }
  for (uint64_t i = 0; i < scap; i++) free(sq[i].st);
  sr_rx_free(&rx); sr_tx_free(&tx); free(q); free(sq); free(slot_chunk);
  return res;
}

static struct cfg base(const char *name, double gbps, double rtt_ms, uint32_t block_kib, double window_bdp,
                       double loss, uint32_t burst, double gib) {
  struct cfg c = { .name = name, .gbps = gbps, .rtt_ms = rtt_ms, .block = block_kib * 1024,
                   .window_bdp = window_bdp, .loss = loss, .burst = burst, .gib = gib, .status_ms = 5 };
  return c;
}

int main(int argc, char **argv) {
  if (argc == 8) {
    struct cfg c = base("custom", atof(argv[1]), atof(argv[2]), atoi(argv[3]), atof(argv[4]),
                        atof(argv[5]), atoi(argv[6]), atof(argv[7]));
    return run(&c, 1).ok ? 0 : 1;
  }
  int fail = 0;
  struct result r;
  struct cfg c;

  printf("-- selective repeat, fixed rate (60 Gb/s, 146 ms, window 3 x BDP unless noted)\n");
  c = base("no loss", 60, 146, 16, 3, 0, 1, 10);              r = run(&c, 1); fail |= !r.ok || r.retx;
  c = base("1e-3", 60, 146, 16, 3, 1e-3, 1, 10);              r = run(&c, 1); fail |= !r.ok;
  c = base("1e-2", 60, 146, 16, 3, 1e-2, 1, 10);              r = run(&c, 1); fail |= !r.ok;
  c = base("1e-2, 100 GiB", 60, 146, 16, 3, 1e-2, 1, 100);    r = run(&c, 1); fail |= !r.ok;
  c = base("1e-2, 4 KiB blocks", 60, 146, 4, 3, 1e-2, 1, 10); r = run(&c, 1); fail |= !r.ok;
  c = base("1e-2, bursts of 16", 60, 146, 16, 3, 1e-2, 16, 10); r = run(&c, 1); fail |= !r.ok;
  c = base("5e-2, bursts of 64, 4 x BDP", 60, 146, 16, 4, 5e-2, 64, 10); r = run(&c, 1); fail |= !r.ok;
  c = base("1e-2, window 0.5 x BDP", 60, 146, 16, 0.5, 1e-2, 1, 2); r = run(&c, 1); fail |= !r.ok;
  c = base("lab: 90 Gb/s, 0.11 ms, no loss", 90, 0.11, 16, 200, 0, 1, 10); c.status_ms = 20;
  r = run(&c, 1); fail |= !r.ok || r.retx;
  c = base("lab: 90 Gb/s, 0.11 ms, 1e-3", 90, 0.11, 16, 200, 1e-3, 1, 10); c.status_ms = 20;
  r = run(&c, 1); fail |= !r.ok;
  c = base("100 Gb/s, 0.1 ms, 20%, window 2 x BDP", 100, 0.1, 16, 2, 0.2, 4, 1); c.status_ms = 1;
  r = run(&c, 1); fail |= !r.ok;

  printf("-- bad control channel: 50%% of statuses lost, the rest held 70 ms of every 100 ms\n");
  c = base("lab: 90 Gb/s, 0.11 ms, 1e-2 x 8", 90, 0.11, 16, 200, 1e-2, 8, 10);
  c.ctrl_loss = 0.5; c.stall_ms = 70; c.stall_every_ms = 100;  r = run(&c, 1); fail |= !r.ok;
  c = base("60 Gb/s, 146 ms, 1e-2", 60, 146, 16, 3, 1e-2, 1, 10);
  c.ctrl_loss = 0.5; c.stall_ms = 70; c.stall_every_ms = 100;  r = run(&c, 1); fail |= !r.ok;

  printf("-- bottleneck: 90 Gb/s offered into an 80 Gb/s shaper\n");
  /* SC circuit: no buffer, 146 ms */
  c = base("circuit, no buffer, fixed 90", 90, 146, 16, 3, 0, 1, 40); c.cap_gbps = 80;
  r = run(&c, 1); fail |= !r.ok;
  c.name = "circuit, no buffer, rate control"; c.rc = 1;
  r = run(&c, 1); fail |= !r.ok || r.goodput_gbps < 0.9 * 80;
  /* production takes capacity: 80 -> 50 for 3 s, then back */
  c = base("circuit, 80 -> 50 -> 80, rate ctl", 90, 146, 16, 3, 0, 1, 80); c.cap_gbps = 80;
  c.cap2_gbps = 50; c.cap2_from_s = 3; c.cap2_to_s = 6; c.rc = 1;
  /* ideal: 3 s at 80, 3 s at 50, the rest (about 3.7 s) at 80: 70.8 Gb/s on average */
  r = run(&c, 1); fail |= !r.ok || r.goodput_gbps < 0.85 * 70.8;
  /* random (non-congestion) loss of 1%: rate control should hold */
  c = base("no bottleneck, 1e-2 random, rate ctl", 90, 146, 16, 3, 1e-2, 1, 40); c.rc = 1;
  r = run(&c, 1); fail |= !r.ok || r.final_rate < 0.9 * 90;
  /* lab: 100 ms queue in the shaper, 2 GiB window */
  c = base("lab, 100 ms queue, fixed 90", 90, 0.11, 16, 0, 0, 1, 100); c.window_mib = 2048;
  c.cap_gbps = 80; c.queue_ms = 100;
  r = run(&c, 1); fail |= !r.ok;
  c.name = "lab, 100 ms queue, rate control"; c.rc = 1;
  r = run(&c, 1); fail |= !r.ok || r.goodput_gbps < 0.85 * 80;

  /* lab run that hung: the last new blocks lost while only retransmissions
   * of lower blocks still arrive (window full, deep queue, heavy loss) */
  /* international loop: 233 ms, the same 80G shaper with its 100 ms queue */
  c = base("loop 233 ms, 100 ms queue, -A 85", 85, 233, 16, 3.5, 0, 1, 200); c.cap_gbps = 80;
  c.queue_ms = 100; c.rc = 1;
  r = run(&c, 1); fail |= !r.ok;
  printf("-- production traffic: capacity 80 -> 30-60 Gb/s for 0.3-1.5 s, every ~3 s\n");
  {
    double sum = 0;
    for (int seed = 1; seed <= 5; seed++) {
      c = base("loop 233 ms, no buffer, -A 85", 85, 233, 16, 3.5, 0, 1, 200); c.cap_gbps = 80;
      c.rc = 1; c.prod = 1; c.seed = seed;
      r = run(&c, 1); fail |= !r.ok; sum += r.goodput_gbps / r.ideal_gbps;
    }
    printf("production, no buffer: %.1f%% of the capacity left on average\n", 100 * sum / 5);
    sum = 0;
    for (int seed = 1; seed <= 5; seed++) {
      c = base("oracle 1 RTT late, no buffer", 85, 233, 16, 3.5, 0, 1, 200); c.cap_gbps = 80;
      c.rc = 2; c.prod = 1; c.seed = seed;
      r = run(&c, 0); sum += r.goodput_gbps / r.ideal_gbps;
    }
    printf("production, no buffer, oracle knowing the capacity 1 RTT late: %.1f%%\n", 100 * sum / 5);
    sum = 0;
    double loss = 0;
    for (int seed = 1; seed <= 5; seed++) {
      c = base("fixed 85, no buffer", 85, 233, 16, 3.5, 0, 1, 200); c.cap_gbps = 80;
      c.prod = 1; c.seed = seed;
      r = run(&c, 0); sum += r.goodput_gbps / r.ideal_gbps; loss += (double)r.dropped / r.sent;
    }
    printf("production, no buffer, fixed rate 85 (no rate control): %.1f%%, %.1f%% of what it sends lost\n",
           100 * sum / 5, 100 * loss / 5);
    sum = 0;
    for (int seed = 1; seed <= 5; seed++) {
      c = base("loop 233 ms, 100 ms queue, -A 85", 85, 233, 16, 3.5, 0, 1, 200); c.cap_gbps = 80;
      c.queue_ms = 100; c.rc = 1; c.prod = 1; c.seed = seed;
      r = run(&c, 1); fail |= !r.ok; sum += r.goodput_gbps / r.ideal_gbps;
    }
    printf("production, 100 ms queue: %.1f%% of the capacity left on average\n", 100 * sum / 5);
  }
  printf("-- tail: heavy loss at the end of short transfers, 20 seeds\n");
  {
    int bad = 0;
    for (int seed = 1; seed <= 20; seed++) {
      c = base("tail stress", 90, 0.11, 16, 0, 0.2, 64, 0.5); c.window_mib = 64; c.status_ms = 5;
      c.seed = seed;
      r = run(&c, 0);
      if (!r.ok) { bad++; c.name = "tail stress (failed seed)"; run(&c, 1); }
    }
    printf("tail stress: %d of 20 seeds failed\n", bad);
    fail |= bad != 0;
  }

  /* rdsend cannot add a header to file data: the receiver reports the block
   * that arrived last and the sender looks up its transmission number */
  printf("-- no transmission number in the writes (rdsend / rdrecv)\n");
  c = base("1e-2, header-less", 60, 146, 16, 3, 1e-2, 1, 10); c.no_txseq = 1;
  r = run(&c, 1); fail |= !r.ok;
  c = base("5e-2 x 64, header-less", 60, 146, 16, 4, 5e-2, 64, 10); c.no_txseq = 1;
  r = run(&c, 1); fail |= !r.ok;
  c = base("circuit, rate control, header-less", 90, 146, 16, 3, 0, 1, 40); c.cap_gbps = 80;
  c.rc = 1; c.no_txseq = 1;
  r = run(&c, 1); fail |= !r.ok || r.goodput_gbps < 0.9 * 80;
  c = base("lab 100 ms queue, -A, header-less", 90, 0.11, 16, 0, 0, 1, 100); c.window_mib = 2048;
  c.cap_gbps = 80; c.queue_ms = 100; c.rc = 1; c.no_txseq = 1;
  r = run(&c, 1); fail |= !r.ok;
  /* receiver credit (ring being written to disk): 64 MiB beyond base */
  c = base("1e-2, credit 4096 blocks, header-less", 60, 146, 16, 3, 1e-2, 1, 10); c.no_txseq = 1;
  c.credit = 4096;
  r = run(&c, 1); fail |= !r.ok;
  {
    int bad = 0;
    for (int seed = 1; seed <= 20; seed++) {
      c = base("tail stress, header-less", 90, 0.11, 16, 0, 0.2, 64, 0.5); c.window_mib = 64;
      c.seed = seed; c.no_txseq = 1;
      r = run(&c, 0);
      if (!r.ok) { bad++; run(&c, 1); }
    }
    printf("tail stress, header-less: %d of 20 seeds failed\n", bad);
    fail |= bad != 0;
  }

  /* rdrecv direct mode: a ring of 32 MiB chunks written to disk; a slot
   * takes chunk k + R only once chunk k is on disk */
  printf("-- receiver ring (direct mode): slot reuse order\n");
  c = base("ring 16 x 2048 blocks, 1e-2 x 16, header-less", 60, 146, 16, 3, 1e-2, 16, 10); c.no_txseq = 1;
  c.ring_chunk = 2048; c.credit = 16 * 2048;
  r = run(&c, 1); fail |= !r.ok;
  /* window shrunk by the receiver for a slow disk (RDRECV_RING auto): 9
   * chunks of window, 17 ring slots, on the 233 ms loop */
  c = base("ring 17 x 2048, window 9 chunks, loop, 1e-4, header-less", 78, 233, 16, 0, 1e-4, 1, 16);
  c.window_mib = 288; c.no_txseq = 1; c.ring_chunk = 2048; c.credit = 17 * 2048;
  r = run(&c, 1); fail |= !r.ok;
  c = base("ring 4 x 64 blocks, 5e-2 x 64, outage", 90, 0.11, 16, 0, 5e-2, 64, 1); c.window_mib = 64;
  c.no_txseq = 1; c.ring_chunk = 64; c.credit = 4 * 64; c.out_from_s = 0.02; c.out_to_s = 0.05;
  r = run(&c, 1); fail |= !r.ok;
  {
    /* malformed statuses are refused */
    uint64_t ns = 128, nb = 1000;
    struct sr_status *st = calloc(1, sr_status_max(ns));
    st->magic = SR_STATUS_MAGIC; st->base = 10; st->highest = 75; st->nwords = 2;
    int ok = sr_status_check(st, sr_status_size(st), ns, nb) == 0;
    ok &= sr_status_check(st, sr_status_size(st) - 8, ns, nb) != 0;   /* truncated */
    st->nwords = 3; ok &= sr_status_check(st, sr_status_max(ns), ns, nb) != 0;
    st->nwords = 2; st->highest = 200; ok &= sr_status_check(st, sr_status_max(ns), ns, nb) != 0;
    st->highest = 5; ok &= sr_status_check(st, sr_status_max(ns), ns, nb) != 0;
    st->highest = 1001; st->base = 990; st->nwords = 1; ok &= sr_status_check(st, sr_status_max(ns), ns, nb) != 0;
    st->nwords = 1u << 30; ok &= sr_status_check(st, sr_status_max(ns), ns, nb) != 0;
    st->magic = 0; st->nwords = 0; st->base = st->highest = 0; ok &= sr_status_check(st, sr_status_max(ns), ns, nb) != 0;
    free(st);
    printf("malformed statuses: %s\n", ok ? "refused OK" : "FAIL");
    fail |= !ok;
  }

  /* start-up, drain and tail probe (28 GiB on the 233 ms loop, window 8 GiB) */
  printf("-- start-up ramp, queue drain, tail probe (loop 233 ms, 78 Gb/s shaper, 28 GiB)\n");
  {
    double qs[] = {100, 250};
    for (int i = 0; i < 2; i++) {
      char *nm = malloc(64);
      snprintf(nm, 64, "start at 100, %.0f ms queue", qs[i]);
      c = base(nm, 100, 233, 16, 0, 0, 1, 28); c.window_mib = 8192; c.cap_gbps = 78.3;
      c.queue_ms = qs[i]; c.rc = 1; c.no_txseq = 1; c.start_gbps = 100;
      r = run(&c, 1); fail |= !r.ok || r.goodput_gbps < 0.95 * 75.4;   /* drain: no lasting queue */
      c.name = qs[i] > 200 ? "default start (70), 250 ms queue" : "default start (70), 100 ms queue";
      c.start_gbps = 0;
      r = run(&c, 1); fail |= !r.ok || r.goodput_gbps < 0.93 * 75.4;
    }
    c = base("last 8 blocks lost, tail probe", 78, 233, 16, 0, 0, 1, 28); c.window_mib = 8192;
    c.rc = 1; c.no_txseq = 1; c.start_gbps = 78; c.tail_drop = 8;
    struct result rp = run(&c, 1);
    c.name = "last 8 blocks lost, timeout only"; c.no_probe = 1;
    struct result rt = run(&c, 1);
    printf("tail probe: %.3f s vs %.3f s with the timeout only\n", rp.seconds, rt.seconds);
    fail |= !rp.ok || !rt.ok || rp.probe != 8 || rp.dups || rp.seconds > rt.seconds - 0.3;
  }

  printf("-- outage: every write lost for 2 s (production traffic takes the whole class)\n");
  c = base("loop 233 ms, outage 2 s, rate ctl", 85, 233, 16, 3.5, 1e-3, 1, 60); c.cap_gbps = 80;
  c.rc = 1; c.out_from_s = 2; c.out_to_s = 4;
  r = run(&c, 1); fail |= !r.ok;
  c.name = "loop 233 ms, outage 2 s, header-less"; c.no_txseq = 1;
  r = run(&c, 1); fail |= !r.ok;
  c = base("lab, outage 1 s, 1e-2, header-less", 90, 0.11, 16, 0, 1e-2, 1, 20); c.window_mib = 256;
  c.status_ms = 5; c.out_from_s = 0.5; c.out_to_s = 1.5; c.no_txseq = 1;
  r = run(&c, 1); fail |= !r.ok;

  printf(fail ? "FAILED\n" : "all scenarios delivered every block exactly once\n");
  return fail;
}
