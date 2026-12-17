/*
 * uc_sr_core.h - selective-repeat state machine over UC (UC-SR).
 *
 * Transport-independent: no verbs here, so the same code runs in rdsend /
 * rdrecv (RDMA_TRANSPORT=uc-sr), in the benchmark (bench/uc_sr_bw.c) and in
 * the simulated-path test (bench/uc_sr_test.c).
 *
 * Model
 *   The transfer is nblocks fixed-size blocks. The receiver has nslots slots;
 *   block b lands in slot b % nslots. The sender may send block b only while
 *   b < base + nslots, where base is the receiver's lowest missing block, so a
 *   slot is never overwritten before its previous block was received.
 *
 *   The receiver keeps a bitmap of received slots and reports, at a fixed
 *   interval and whenever a new gap appears, a status:
 *     base       lowest block not yet received
 *     highest    1 + highest block received
 *     bits       one bit per block in [base, highest): 1 = received
 *     txseq      highest transmission number received, when writes carry
 *                one (the benchmark puts it in the block); 0 otherwise
 *     last_block 1 + block of the most recent arrival (when txseq is 0: the
 *                sender looks up that block's last transmission number;
 *                rdsend cannot add a header to file data)
 *     limit      1 + highest block the receiver can take now (0 = no
 *                limit): receive memory still being written to disk or not
 *                yet prefaulted
 *   Every transmission (first or repeated) carries a transmission number
 *   that grows by one per write. Writes of one queue pair arrive in the
 *   order they were sent, so a block whose last transmission has a lower
 *   number than txseq and that the status shows missing was lost: something
 *   sent after it has arrived. This needs no timer, is not fooled by a
 *   status that arrives late or by a slow control channel, and also finds
 *   lost retransmissions. Only the transmissions sent after the newest one
 *   that arrived (tail losses: nothing behind them reveals them) need a
 *   timeout, used only when txseq has stopped advancing for a whole timeout
 *   while statuses still arrive.
 */
#ifndef UC_SR_CORE_H
#define UC_SR_CORE_H

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define SR_STATUS_MAGIC 0x55435332u /* "UCS2": with arrival_ns (older peers are refused) */

struct sr_status {
  uint32_t magic;
  uint32_t nwords;    /* 64-bit words in bits[] */
  uint64_t seq;
  uint64_t base;
  uint64_t highest;
  uint64_t txseq;     /* highest transmission number received (0 = not carried) */
  uint64_t last_block;/* 1 + block of the most recent arrival (0 = none) */
  uint64_t limit;     /* 1 + highest block the receiver can take (0 = no limit) */
  uint64_t arrival_ns;/* receiver clock when the newest arrival was seen (0 = not carried).
                         Against the send time of that transmission it gives the one-way
                         delay plus a constant clock offset: its changes are the queue,
                         without the up-to-one-status-interval noise of the round trip */
  uint64_t bits[];    /* bit i of the bitmap = block base + i received */
};

static inline size_t sr_status_size_words(uint64_t nwords) {
  return offsetof(struct sr_status, bits) + nwords * sizeof(uint64_t);
}
static inline size_t sr_status_size(const struct sr_status *st) {
  return sr_status_size_words(st->nwords);
}
/* Largest status for a window of nslots blocks. */
static inline size_t sr_status_max(uint64_t nslots) {
  return sr_status_size_words(nslots / 64 + 1);
}

/* A status as received (len bytes) is well formed for a window of nslots
 * and a transfer of nblocks: 0, else -1 (ignore it). Statuses come from the
 * peer over the network; a malformed one (a peer of another version, with
 * another window) must not make the sender read past its buffer. */
static inline int sr_status_check(const struct sr_status *st, size_t len, uint64_t nslots, uint64_t nblocks) {
  if (len < offsetof(struct sr_status, bits) || st->magic != SR_STATUS_MAGIC) return -1;
  if (st->nwords > nslots / 64 + 1 || sr_status_size_words(st->nwords) > len) return -1;
  if (st->base > st->highest || st->highest > nblocks || st->highest - st->base > nslots) return -1;
  if (st->nwords != (st->highest - st->base + 63) / 64) return -1;
  return 0;
}

/* Round a slot count up to a multiple of 64 (the bitmaps rely on it). */
static inline uint64_t sr_round_slots(uint64_t n) { return (n + 63) & ~63ull; }

/* ------------------------------------------------------------------ */
/* Receiver                                                            */
/* ------------------------------------------------------------------ */

struct sr_rx {
  uint64_t nblocks, nslots;
  uint64_t base;      /* lowest block not received */
  uint64_t highest;   /* 1 + highest block received */
  uint64_t *bits;     /* received bit per slot */
  uint64_t received;  /* unique blocks */
  uint64_t dups;      /* duplicates (already received) */
  uint64_t stale;     /* immediates outside the window */
  uint64_t skipped;   /* blocks found missing when a later one arrived (losses seen) */
  uint64_t seq;
  uint64_t txseq;     /* highest transmission number received */
  uint64_t last_block;/* 1 + block of the most recent arrival */
  uint64_t limit;     /* set by the caller: advertised in statuses */
  uint64_t now_ns;    /* set by the caller before recording arrivals (its clock) */
  uint64_t arrival_ns;/* now_ns of the newest arrival */
  uint64_t reordered; /* arrivals older than one already received: the path
                         reordered (the loss rule assumes it does not) */
  int new_gap;        /* a gap opened since the last status */
};

static inline int sr_rx_init(struct sr_rx *rx, uint64_t nblocks, uint64_t nslots) {
  memset(rx, 0, sizeof(*rx));
  rx->nblocks = nblocks;
  rx->nslots = nslots;
  rx->bits = calloc(nslots / 64, sizeof(uint64_t));   /* nslots % 64 == 0 */
  return rx->bits ? 0 : -1;
}

static inline void sr_rx_free(struct sr_rx *rx) { free(rx->bits); rx->bits = NULL; }

static inline int sr_bit(const uint64_t *bits, uint64_t i) { return (bits[i >> 6] >> (i & 63)) & 1; }
static inline void sr_set(uint64_t *bits, uint64_t i) { bits[i >> 6] |= 1ull << (i & 63); }
static inline void sr_clr(uint64_t *bits, uint64_t i) { bits[i >> 6] &= ~(1ull << (i & 63)); }

/* Block number from a 32-bit immediate: blocks in flight are within
 * [base, base + nslots), and nslots < 2^31. Returns UINT64_MAX if outside. */
static inline uint64_t sr_rx_block_of(const struct sr_rx *rx, uint32_t imm) {
  uint32_t delta = imm - (uint32_t)rx->base;
  if (delta >= rx->nslots) return UINT64_MAX;
  uint64_t b = rx->base + delta;
  return b < rx->nblocks ? b : UINT64_MAX;
}

/* Record block b, carried by transmission number txseq. Returns 1 if new,
 * 0 if duplicate or stale. */
static inline int sr_rx_on_block(struct sr_rx *rx, uint64_t b, uint64_t txseq) {
  if (txseq > rx->txseq) rx->txseq = txseq;
  else if (txseq) rx->reordered++;
  if (b != UINT64_MAX) rx->last_block = b + 1;
  if (b != UINT64_MAX || txseq) rx->arrival_ns = rx->now_ns;
  if (b == UINT64_MAX || b < rx->base || b >= rx->base + rx->nslots || b >= rx->nblocks) {
    rx->stale++;
    return 0;
  }
  uint64_t s = b % rx->nslots;
  if (sr_bit(rx->bits, s)) {
    rx->dups++;
    return 0;
  }
  sr_set(rx->bits, s);
  rx->received++;
  if (b > rx->highest) {                  /* skipped at least one block */
    rx->new_gap = 1;
    rx->skipped += b - rx->highest;
  }
  if (b + 1 > rx->highest) rx->highest = b + 1;
  while (rx->base < rx->highest && sr_bit(rx->bits, rx->base % rx->nslots)) {
    sr_clr(rx->bits, rx->base % rx->nslots);  /* slot free for base + nslots */
    rx->base++;
  }
  return 1;
}

/* 64 slot bits starting at slot s (nslots is a multiple of 64). */
static inline uint64_t sr_get64(const uint64_t *bits, uint64_t nslots, uint64_t s) {
  uint64_t nw = nslots / 64, w = s >> 6, off = s & 63;
  uint64_t lo = bits[w] >> off;
  return off ? lo | (bits[(w + 1) % nw] << (64 - off)) : lo;
}

/* Fill a status: bitmap of [base, highest). st must hold sr_status_max(nslots). */
static inline void sr_rx_status(struct sr_rx *rx, struct sr_status *st) {
  st->magic = SR_STATUS_MAGIC;
  st->seq = ++rx->seq;
  st->base = rx->base;
  st->highest = rx->highest;
  st->txseq = rx->txseq;
  st->last_block = rx->last_block;
  st->limit = rx->limit;
  st->arrival_ns = rx->arrival_ns;
  uint64_t span = rx->highest - rx->base;
  st->nwords = (uint32_t)((span + 63) / 64);
  for (uint64_t i = 0; i < st->nwords; i++)
    st->bits[i] = sr_get64(rx->bits, rx->nslots, (rx->base + 64 * i) % rx->nslots);
  if (span & 63) st->bits[st->nwords - 1] &= (1ull << (span & 63)) - 1;
  rx->new_gap = 0;
}

/* ------------------------------------------------------------------ */
/* Sender                                                              */
/* ------------------------------------------------------------------ */

struct sr_tx {
  uint64_t nblocks, nslots;
  uint64_t next;        /* next new block */
  uint64_t base;        /* receiver's base from the latest status */
  uint64_t rx_limit;    /* receiver's limit from the latest status (0 = none) */
  uint64_t src_limit;   /* set by the caller: new blocks below this are ready */
  uint64_t highest;     /* receiver's highest from the latest status */
  uint64_t last_seq;
  uint64_t *last_send;  /* per slot, ns */
  uint64_t *last_txseq; /* per slot: number of its latest transmission */
  uint64_t txseq;       /* transmissions so far (the last one's number) */
  uint64_t seen_txseq;  /* receiver's txseq from the latest status */
  uint64_t seen_moved_ns; /* when seen_txseq last advanced */
  uint64_t *txsend;     /* send time by transmission number (ring) */
  uint64_t txmask;
  uint64_t delay_ns;    /* age of seen_txseq when its status arrived: RTT + queueing + up to one interval */
  uint64_t delay_min_ns, delay_max_ns;  /* since the caller last reset them */
  /* queueing delay of the newest arrival: one-way delay (from the receiver's
   * arrival timestamp) above the lowest seen, or, from a peer that does not
   * carry it, round-trip delay above the lowest seen */
  uint64_t qd_ns, rtt_floor_ns;
  int64_t owd_ns, owd_min_ns;
  int precise;            /* qd_ns comes from one-way delays */
  /* loss measurement for rate control: epochs of transmission numbers
   * [lo, hi), several in flight (the oldest is ep_first) */
#define SR_EPOCHS 32
  struct { uint64_t lo, hi, lost, t_open, t_close, d_lo, d_hi; } ep[SR_EPOCHS];
  /* d_lo, d_hi: 1 + queueing delay seen when the epoch's first / last
   * transmission (or a later one) arrived; their difference is how much the
   * queue grew while the epoch was sent (0 = not seen yet) */
  uint64_t ep_first, ep_next;   /* epochs ep_first .. ep_next-1 are open or awaiting a verdict */
  uint32_t *tx_count;   /* per slot */
  uint8_t *queued;      /* per slot: in the retransmit queue */
  uint64_t *rq;         /* retransmit queue (ring of block numbers) */
  uint64_t rq_cap, rq_head, rq_tail;
  uint64_t rto_ns;      /* timeout for blocks the receiver has not reported */
  uint64_t probe_txseq; /* newest transmission when the last tail probe fired */
  uint64_t last_status_ns; /* when the latest status arrived */
  /* stats */
  uint64_t tx_new, tx_retx, nack_retx, rto_retx, probe_retx, statuses;
  uint64_t retx_hist[4]; /* blocks acked after 1, 2, 3, 4+ transmissions */
  uint64_t rq_overflow;  /* retransmissions that found the queue full (must stay 0) */
};

static inline int sr_tx_init(struct sr_tx *tx, uint64_t nblocks, uint64_t nslots,
                             uint64_t rto_ns) {
  memset(tx, 0, sizeof(*tx));
  tx->nblocks = nblocks;
  tx->nslots = nslots;
  tx->rto_ns = rto_ns;
  tx->rq_cap = nslots + 1;
  tx->src_limit = nblocks;
  tx->last_send = calloc(nslots, sizeof(uint64_t));
  tx->last_txseq = calloc(nslots, sizeof(uint64_t));
  tx->txmask = (1ull << 22) - 1;   /* 4 M transmissions in flight at most */
  tx->txsend = calloc(tx->txmask + 1, sizeof(uint64_t));
  tx->delay_min_ns = UINT64_MAX;
  tx->rtt_floor_ns = UINT64_MAX;
  tx->owd_min_ns = INT64_MAX;
  tx->tx_count = calloc(nslots, sizeof(uint32_t));
  tx->queued = calloc(nslots, 1);
  tx->rq = calloc(tx->rq_cap, sizeof(uint64_t));
  return (tx->last_send && tx->last_txseq && tx->txsend && tx->tx_count && tx->queued && tx->rq) ? 0 : -1;
}

static inline void sr_tx_free(struct sr_tx *tx) {
  free(tx->last_send); free(tx->last_txseq); free(tx->txsend); free(tx->tx_count); free(tx->queued); free(tx->rq);
}

static inline void sr_tx_queue(struct sr_tx *tx, uint64_t b) {
  uint64_t s = b % tx->nslots;
  if (tx->queued[s]) return;
  if ((tx->rq_tail + 1) % tx->rq_cap == tx->rq_head) { tx->rq_overflow++; return; }
  tx->queued[s] = 1;
  tx->rq[tx->rq_tail] = b;
  tx->rq_tail = (tx->rq_tail + 1) % tx->rq_cap;
}

/* Next block to transmit (retransmissions first), or UINT64_MAX if the
 * window is closed or everything was sent. */
static inline uint64_t sr_tx_pick(struct sr_tx *tx) {
  while (tx->rq_head != tx->rq_tail) {
    uint64_t b = tx->rq[tx->rq_head];
    tx->rq_head = (tx->rq_head + 1) % tx->rq_cap;
    tx->queued[b % tx->nslots] = 0;
    if (b >= tx->base) return b;          /* still missing */
  }
  if (tx->next < tx->nblocks && tx->next < tx->base + tx->nslots &&
      tx->next < tx->src_limit && (tx->rx_limit == 0 || tx->next < tx->rx_limit)) {
    uint64_t b = tx->next++;
    uint64_t s = b % tx->nslots;
    tx->tx_count[s] = 0;
    tx->queued[s] = 0;
    return b;
  }
  return UINT64_MAX;
}

/* Record a transmission of b at time now (also for simulated drops).
 * Returns its transmission number, to be carried with the block. */
static inline uint64_t sr_tx_sent(struct sr_tx *tx, uint64_t b, uint64_t now) {
  uint64_t s = b % tx->nslots;
  if (tx->tx_count[s] == 0) tx->tx_new++; else tx->tx_retx++;
  tx->tx_count[s]++;
  tx->last_send[s] = now;
  tx->last_txseq[s] = ++tx->txseq;
  tx->txsend[tx->txseq & tx->txmask] = now;
  return tx->txseq;
}

/* A transmission found lost: count it for the rate-control measurement. */
static inline void sr_tx_note_loss(struct sr_tx *tx, uint64_t txseq) {
  for (uint64_t e = tx->ep_next; e-- > tx->ep_first;) {
    unsigned i = e % SR_EPOCHS;
    if (txseq >= tx->ep[i].lo) { if (txseq < tx->ep[i].hi) tx->ep[i].lost++; return; }
  }
}

static inline void sr_tx_count_acked(struct sr_tx *tx, uint64_t from, uint64_t to) {
  for (uint64_t b = from; b < to; b++) {
    uint32_t c = tx->tx_count[b % tx->nslots];
    tx->retx_hist[c >= 4 ? 3 : (c ? c - 1 : 0)]++;
  }
}

/* Apply a status from the receiver. */
static inline void sr_tx_on_status(struct sr_tx *tx, const struct sr_status *st, uint64_t now) {
  if (st->magic != SR_STATUS_MAGIC || st->seq <= tx->last_seq) return;
  if (st->highest > tx->next || st->base > st->highest) return;   /* reports blocks never sent */
  tx->last_seq = st->seq;
  tx->statuses++;
  tx->last_status_ns = now;
  /* Transmission number of the newest arrival: carried, or looked up from the
   * block that arrived last (valid while its slot is not reused: the sender
   * has not sent b + nslots before learning a base above b). */
  uint64_t txs = st->txseq;
  if (!txs && st->last_block) {
    uint64_t lb = st->last_block - 1;
    if (lb >= tx->base && lb < tx->next) txs = tx->last_txseq[lb % tx->nslots];
  }
  if (txs < tx->seen_txseq) txs = tx->seen_txseq;   /* never forget what arrived */
  if (st->limit > tx->rx_limit) tx->rx_limit = st->limit;
  if (st->base > tx->base) {
    sr_tx_count_acked(tx, tx->base, st->base);
    tx->base = st->base;
  }
  if (st->highest > tx->highest) tx->highest = st->highest;
  /* delay: only from a status that reports a newer write (an old one would
   * measure how long nothing arrived, not the path) */
  if (txs > tx->seen_txseq && tx->txseq - txs <= tx->txmask) {
    tx->delay_ns = now - tx->txsend[txs & tx->txmask];
    if (tx->delay_ns < tx->delay_min_ns) tx->delay_min_ns = tx->delay_ns;
    if (tx->delay_ns > tx->delay_max_ns) tx->delay_max_ns = tx->delay_ns;
    if (tx->delay_ns < tx->rtt_floor_ns) tx->rtt_floor_ns = tx->delay_ns;
    if (st->arrival_ns) {
      tx->owd_ns = (int64_t)(st->arrival_ns - tx->txsend[txs & tx->txmask]);
      if (tx->owd_ns < tx->owd_min_ns) tx->owd_min_ns = tx->owd_ns;
      tx->qd_ns = (uint64_t)(tx->owd_ns - tx->owd_min_ns);
      tx->precise = 1;
    } else {
      tx->qd_ns = tx->delay_ns - tx->rtt_floor_ns;
      tx->precise = 0;
    }
    for (uint64_t e = tx->ep_first; e < tx->ep_next; e++) {
      unsigned i = e % SR_EPOCHS;
      if (!tx->ep[i].d_lo && txs >= tx->ep[i].lo) tx->ep[i].d_lo = tx->qd_ns + 1;
      if (!tx->ep[i].d_hi && tx->ep[i].hi != UINT64_MAX && txs + 1 >= tx->ep[i].hi)
        tx->ep[i].d_hi = tx->qd_ns + 1;
    }
  }
  if (txs > tx->seen_txseq) { tx->seen_txseq = txs; tx->seen_moved_ns = now; }
  uint64_t span = st->highest > st->base ? st->highest - st->base : 0;
  for (uint64_t i = 0; i < st->nwords; i++) {
    uint64_t miss = ~st->bits[i];
    if (i == st->nwords - 1 && (span & 63)) miss &= (1ull << (span & 63)) - 1;
    while (miss) {
      uint64_t b = st->base + 64 * i + (uint64_t)__builtin_ctzll(miss);
      miss &= miss - 1;
      if (b < tx->base || b >= tx->next) continue;
      uint64_t s = b % tx->nslots;
      if (!tx->queued[s] && tx->last_txseq[s] < txs) {   /* a later write arrived */
        sr_tx_note_loss(tx, tx->last_txseq[s]);
        sr_tx_queue(tx, b);
        tx->nack_retx++;
      }
    }
  }
  /* Blocks at or above highest are not in the bitmap, but the same rule
   * holds: one sent before the newest arrival was lost. This happens when
   * the newest arrival is a retransmission of a lower block (window full,
   * end of the transfer) while the last new blocks were lost; without it
   * those blocks wait forever (the tail timeout only covers writes sent
   * after the newest arrival). First transmissions go out in block order, so
   * the scan stops at the first block sent once and after the arrival. */
  for (uint64_t b = st->highest > tx->base ? st->highest : tx->base; b < tx->next; b++) {
    uint64_t s = b % tx->nslots;
    if (tx->last_txseq[s] < txs) {
      if (!tx->queued[s]) {
        sr_tx_note_loss(tx, tx->last_txseq[s]);
        sr_tx_queue(tx, b);
        tx->nack_retx++;
      }
    } else if (tx->tx_count[s] <= 1) {
      break;
    }
  }
}

/* Tail timeout. While writes keep arriving, every loss shows up through a
 * later arrival (sr_tx_on_status). Only when the receiver's txseq has not
 * advanced for a whole timeout while statuses still arrive (writes stopped
 * arriving: the last ones were lost) are the transmissions sent after the
 * newest arrival and older than the timeout repeated. The scan covers the
 * whole window, so it is rate limited by restarting the stall clock. */
static inline void sr_tx_rto_scan(struct sr_tx *tx, uint64_t now) {
  if (tx->txseq == tx->seen_txseq) return;                     /* nothing outstanding */
  if (now - tx->seen_moved_ns < tx->rto_ns || now - tx->last_status_ns > tx->rto_ns) return;
  for (uint64_t b = tx->base; b < tx->next; b++) {
    uint64_t s = b % tx->nslots;
    if (tx->last_txseq[s] > tx->seen_txseq && now - tx->last_send[s] >= tx->rto_ns &&
        !tx->queued[s]) {
      sr_tx_note_loss(tx, tx->last_txseq[s]);
      sr_tx_queue(tx, b);
      tx->rto_retx++;
    }
  }
  tx->seen_moved_ns = now;
}

/* Tail probe. The timeout above waits 2 RTT + 4 intervals so that writes
 * still queued in the path are not resent; at the end of the transfer (or
 * with the window full) that wait is most of the cost of a lost last block
 * (0.7 s of a 4.5 s transfer on the 233 ms loop). Once the sender has sent
 * nothing for the current path delay plus `slack` (a few status intervals)
 * and arrivals have stopped for `slack`, the writes sent after the newest
 * arrival should have arrived: they are resent at once, one time per newest
 * transmission (a probe that is lost itself is probed again). */
static inline void sr_tx_tail_probe(struct sr_tx *tx, uint64_t now, uint64_t slack_ns) {
  if (tx->txseq == tx->seen_txseq || tx->probe_txseq == tx->txseq) return;
  if (tx->rq_head != tx->rq_tail) return;                      /* still resending */
  uint64_t wait = (tx->delay_ns ? tx->delay_ns : tx->rto_ns / 2) + slack_ns;
  if (now - tx->txsend[tx->txseq & tx->txmask] < wait || now - tx->seen_moved_ns < slack_ns) return;
  if (now - tx->last_status_ns > tx->rto_ns) return;           /* no statuses: not a tail loss */
  tx->probe_txseq = tx->txseq;
  for (uint64_t b = tx->base; b < tx->next; b++) {
    uint64_t s = b % tx->nslots;
    if (tx->last_txseq[s] > tx->seen_txseq && !tx->queued[s]) {
      sr_tx_note_loss(tx, tx->last_txseq[s]);
      sr_tx_queue(tx, b);
      tx->probe_retx++;
    }
  }
}

/* ------------------------------------------------------------------ */
/* Rate control                                                        */
/* ------------------------------------------------------------------ */
/*
 * AIMD on the sender's own loss rate, with a start-up ramp and a queue drain.
 * On the SC circuit the low-priority class has no buffer and no ECN: above
 * its share the router just drops our packets. On the lab / loop paths an
 * 80G shaper queues first (we measured up to ~300 ms of queue on the loop).
 *
 * Time is cut into epochs of a quarter of epoch_ns (epoch_ns is about one
 * RTT, at least a few status intervals), back to back, several in flight.
 * An epoch is the range of transmission numbers sent during it. Once the
 * receiver has seen a transmission sent after the epoch, every loss in it is
 * known (sr_tx_note_loss), and the epoch is judged.
 *
 * Start-up: the rate starts at start_frac of the ceiling (the ceiling is
 * usually the interface speed, not the bottleneck: starting there on the
 * loop, 100 into a 78 Gb/s shaper, filled a ~300 ms queue and cost 20% of
 * all blocks and 40% of the throughput against starting at 80) and grows by
 * 10% per RTT while epochs show no queue and at most 5% of loss (random
 * loss must not end it), never above 10% over the rate the judged epoch was
 * sent at (verdicts come one RTT late), so it overshoots the bottleneck by
 * at most ~10% for about one RTT. The first epoch with a queue or more loss
 * ends it.
 *
 * Then, per epoch:
 *   queue > q_hi (30 ms, delay above the lowest seen; with or without loss):
 *               drain. The bottleneck is saturated, so what got through is
 *               its rate; target = that, measured on the receiver's clock
 *               (the epoch's send duration stretched by how much the queue
 *               grew while it was sent, d_hi - d_lo), minus a 2% margin.
 *               The backlog is the queue sampled plus what was sent above
 *               target since that sample (one path delay). Send at
 *               target * (1 - backlog / epoch_ns), at least half of target,
 *               for as long as it takes to empty it (about one RTT), then
 *               return to target. Cutting 5% per RTT, as before, took ~5 s
 *               to empty a 250 ms queue.
 *   loss > hi   decrease to the rate that got through, (sent - lost) /
 *               duration, minus the margin: offering 90 into 80 loses 11% and
 *               lands at ~78 in one step; never by more than 30% per epoch (a
 *               short burst of production traffic, or an epoch where the
 *               window held the sender back, can make one epoch's delivered
 *               rate very low);
 *   loss < lo and queue <= q_lo (10 ms)
 *               increase by a quarter of step_gbps (1% of the ceiling per
 *               RTT), doubled every four clean epochs in a row up to 10% of
 *               the ceiling per RTT, so the rate comes back quickly after
 *               production traffic leaves; within 2% of the highest rate
 *               that got through at a drain (the plateau: the bottleneck,
 *               where there is a queue) only 1% of the ceiling per RTT, until
 *               10% above it; no increase while the queue grows;
 *   otherwise   hold.
 * Epochs sent at less than half the rate (window full, source not ready,
 * end of the transfer) only count for the drain. Epochs opened before the
 * last cut (or before the end of a drain) are skipped, so a decrease is
 * never judged on traffic sent before it. RDMA_UCSR_TRACE / bench -V log
 * every verdict. The
 * delay sample carries up to one status interval of noise. Losses not caused
 * by congestion (random loss above hi) also decrease the rate; min_gbps is
 * the floor.
 */
struct sr_rc {
  double rate_gbps, max_gbps, min_gbps, step_gbps;
  int clean;                  /* clean epochs in a row */
  int startup;                /* still ramping up from start_frac */
  double lo, hi, margin;
  uint64_t q_lo_ns, q_hi_ns;
  uint64_t epoch_ns, judge_timeout_ns;
  uint32_t block;
  uint64_t last_cut;          /* epochs opened before this are not judged */
  uint64_t drain_until_ns;    /* draining until then (0 = not draining) */
  double restore_gbps;        /* rate after the drain */
  double plateau_gbps;        /* highest rate that got through at a queue drain (0 = none):
                                 increases slow down near it */
  /* last verdict, for logs */
  double last_loss, last_delivered_gbps;
  uint64_t last_qdelay_ns;
  uint64_t epochs, decreases, increases, drains;
  FILE *trace;                /* one CSV line per verdict (RDMA_UCSR_TRACE, bench -V) */
  uint64_t trace_t0;
};

#define SR_RC_START_FRAC 0.7
#define SR_RC_STARTUP_RTT 1.10    /* start-up growth per RTT */
#define SR_RC_STARTUP_STEP 1.0241  /* per quarter-RTT epoch: 1.10^(1/4) */
#define SR_RC_STARTUP_LOSS 0.05   /* start-up: loss that ends it (random loss is below) */

static inline void sr_rc_init(struct sr_rc *rc, double max_gbps, double min_gbps, uint32_t block,
                              uint64_t epoch_ns, uint64_t judge_timeout_ns) {
  memset(rc, 0, sizeof(*rc));
  rc->max_gbps = max_gbps;
  rc->min_gbps = min_gbps;
  rc->rate_gbps = max_gbps * SR_RC_START_FRAC;
  if (rc->rate_gbps < min_gbps) rc->rate_gbps = min_gbps;
  rc->startup = 1;
  rc->step_gbps = max_gbps / 100;
  rc->lo = 0.005;
  rc->hi = 0.02;
  rc->margin = 0.02;
  rc->q_lo_ns = 10000000;
  rc->q_hi_ns = 30000000;
  rc->block = block;
  rc->epoch_ns = epoch_ns;
  rc->judge_timeout_ns = judge_timeout_ns;
}

/* Start at `gbps` instead of start_frac of the ceiling (1 = at the ceiling,
 * no start-up ramp). */
static inline void sr_rc_start_at(struct sr_rc *rc, double gbps) {
  if (gbps <= 0) return;
  if (gbps > rc->max_gbps) gbps = rc->max_gbps;
  if (gbps < rc->min_gbps) gbps = rc->min_gbps;
  rc->rate_gbps = gbps;
  rc->startup = gbps < rc->max_gbps;
}

/*
 * Epochs are a quarter of the round-trip epoch and overlap: a new one opens
 * as soon as the previous one closes, and each is judged as soon as a later
 * transmission has arrived. A loss that starts in the middle of a round trip
 * is therefore seen up to 3/4 RTT sooner than with one epoch per RTT
 * (simulated production traffic on the 233 ms loop: see bench/README.md).
 */
static inline void sr_rc_open(struct sr_rc *rc, struct sr_tx *tx, uint64_t now) {
  (void)rc;
  if (tx->ep_next - tx->ep_first >= SR_EPOCHS) return;     /* verdicts lag: wait */
  unsigned i = tx->ep_next % SR_EPOCHS;
  tx->ep[i].lo = tx->txseq + 1;
  tx->ep[i].hi = UINT64_MAX;
  tx->ep[i].lost = 0;
  tx->ep[i].t_open = now;
  tx->ep[i].d_lo = tx->ep[i].d_hi = 0;
  tx->ep_next++;
}

static inline void sr_rc_judge(struct sr_rc *rc, struct sr_tx *tx, unsigned i, uint64_t now);

/* Call often (every loop pass and after statuses). */
static inline void sr_rc_tick(struct sr_rc *rc, struct sr_tx *tx, uint64_t now) {
  uint64_t sub = rc->epoch_ns / 4;
  if (rc->drain_until_ns && now >= rc->drain_until_ns) {
    rc->rate_gbps = rc->restore_gbps;
    rc->drain_until_ns = 0;
  }
  if (tx->ep_next == tx->ep_first) { sr_rc_open(rc, tx, now); return; }
  /* close the newest epoch after a quarter RTT and 512 transmissions (fewer
   * make the loss fraction noisy: 1% random loss looked like 3%) */
  unsigned cur = (tx->ep_next - 1) % SR_EPOCHS;
  if (tx->ep[cur].hi == UINT64_MAX && now - tx->ep[cur].t_open >= sub &&
      tx->txseq + 1 - tx->ep[cur].lo >= 512) {
    tx->ep[cur].hi = tx->txseq + 1;
    tx->ep[cur].t_close = now;
    sr_rc_open(rc, tx, now);
  }
  /* verdicts, oldest first, once a later transmission arrived (or after a
   * timeout, when the window is full and nothing later was sent) */
  while (tx->ep_first < tx->ep_next) {
    unsigned i = tx->ep_first % SR_EPOCHS;
    if (tx->ep[i].hi == UINT64_MAX) break;
    if (tx->seen_txseq < tx->ep[i].hi && now - tx->ep[i].t_close < rc->judge_timeout_ns) break;
    sr_rc_judge(rc, tx, i, now);
    tx->ep_first++;
  }
  /* a closed newest epoch with no successor (32 were in flight): open one */
  cur = (tx->ep_next - 1) % SR_EPOCHS;
  if (tx->ep_next == tx->ep_first || tx->ep[cur].hi != UINT64_MAX) sr_rc_open(rc, tx, now);
}

static inline void sr_rc_cut(struct sr_rc *rc, double r) {
  if (r < rc->min_gbps) r = rc->min_gbps;
  if (r < rc->rate_gbps) rc->rate_gbps = r;
  rc->decreases++;
  rc->clean = 0;
  rc->startup = 0;
}

static inline const char *sr_rc_decide(struct sr_rc *rc, struct sr_tx *tx, unsigned i, uint64_t now);

/* Header of the verdict trace. */
static inline void sr_rc_trace_header(struct sr_rc *rc, uint64_t now) {
  rc->trace_t0 = now;
  if (rc->trace)
    fprintf(rc->trace, "t_ms,epoch_open_ms,sent,lost,loss_pct,sent_gbps,delivered_gbps,delivered_rx_gbps,"
            "rtt_ms,qdelay_ms,qdelay_from_owd,rate_before,rate_after,action\n");
}

static inline void sr_rc_judge(struct sr_rc *rc, struct sr_tx *tx, unsigned i, uint64_t now) {
  double before = rc->rate_gbps;
  const char *what = sr_rc_decide(rc, tx, i, now);
  if (!rc->trace) return;
  uint64_t n = tx->ep[i].hi - tx->ep[i].lo;
  double secs = (tx->ep[i].t_close - tx->ep[i].t_open) / 1e9;
  double got = (n - tx->ep[i].lost) * (double)rc->block * 8 / 1e9;
  double rx_secs = secs;
  if (tx->ep[i].d_lo && tx->ep[i].d_hi > tx->ep[i].d_lo) rx_secs += (tx->ep[i].d_hi - tx->ep[i].d_lo) / 1e9;
  fprintf(rc->trace, "%.1f,%.1f,%lu,%lu,%.3f,%.2f,%.2f,%.2f,%.1f,%.2f,%d,%.2f,%.2f,%s\n",
          (now - rc->trace_t0) / 1e6, (tx->ep[i].t_open - rc->trace_t0) / 1e6, (unsigned long)n,
          (unsigned long)tx->ep[i].lost, 100.0 * tx->ep[i].lost / n, n * (double)rc->block * 8 / secs / 1e9,
          got / secs, got / rx_secs, tx->delay_ns / 1e6, rc->last_qdelay_ns / 1e6, tx->precise, before,
          rc->rate_gbps, what);
}

static inline const char *sr_rc_decide(struct sr_rc *rc, struct sr_tx *tx, unsigned i, uint64_t now) {
  uint64_t n = tx->ep[i].hi - tx->ep[i].lo;
  double loss = (double)tx->ep[i].lost / n;
  double secs = (tx->ep[i].t_close - tx->ep[i].t_open) / 1e9;
  double got = (n - tx->ep[i].lost) * (double)rc->block * 8 / 1e9;   /* Gb that got through */
  double delivered = got / secs;
  /* queueing delay of the newest arrival */
  uint64_t qd = tx->delay_ns ? tx->qd_ns : 0;
  rc->last_qdelay_ns = qd;
  rc->last_loss = loss;
  rc->last_delivered_gbps = delivered;
  rc->epochs++;
  if (rc->drain_until_ns) return "skip-draining";
  if (tx->ep[i].t_open < rc->last_cut) return "skip-before-cut";   /* sent before the last cut */
  uint64_t newest_open = tx->ep[(tx->ep_next - 1) % SR_EPOCHS].t_open;
  /* sent well below the rate (window full, source not ready, end of the
   * transfer): its loss and delivered rate say little about the path (at
   * the end, 512 retransmissions with 2% random loss cut 90 to 63), and an
   * increase would raise a rate that is not being used */
  double sent_gbps = n * (double)rc->block * 8 / secs / 1e9;
  int app_limited = sent_gbps < 0.5 * rc->rate_gbps;
  /* what got through on the receiver's clock: the send duration stretched by
   * how much the queue grew meanwhile */
  double rx_secs = secs;
  if (tx->ep[i].d_lo && tx->ep[i].d_hi > tx->ep[i].d_lo) rx_secs += (tx->ep[i].d_hi - tx->ep[i].d_lo) / 1e9;
  double cap = got / rx_secs;
  /* the queue grew by more than 2% of the epoch while it was sent: the
   * bottleneck is saturated (needs the receiver's timestamps: from round-trip
   * samples, with up to a status interval of noise, 2% of a 58 ms epoch
   * would fire at random) */
  int compressed = tx->precise && cap < delivered * 0.98;
  if (app_limited && qd <= rc->q_hi_ns) return "skip-app-limited";
  if (qd > rc->q_hi_ns || (rc->startup && compressed)) {
    /* drain: target = what got through, on the receiver's clock */
    double target = cap * (1 - rc->margin);
    if (target > rc->rate_gbps) target = rc->rate_gbps;
    if (target < rc->rate_gbps * 0.7) target = rc->rate_gbps * 0.7;
    /* The sample is one path delay old: everything sent since then above
     * the bottleneck's rate is queued too (simulated loop, start at 100 into
     * 78: sample 35 ms, real queue ~100 ms). Backlog in seconds at cap: */
    double backlog = qd / 1e9;
    if (rc->rate_gbps > cap) backlog += (rc->rate_gbps - cap) / cap * (tx->delay_ns / 1e9);
    double f = backlog / (rc->epoch_ns / 1e9);  /* drain it in about one RTT */
    if (f > 0.5) f = 0.5;
    double drain_rate = target * (1 - f);
    double deficit = cap - drain_rate;
    if (deficit < cap * 0.05) deficit = cap * 0.05;
    uint64_t dur = (uint64_t)(backlog * cap / deficit * 1e9);
    sr_rc_cut(rc, drain_rate);
    rc->restore_gbps = target < rc->min_gbps ? rc->min_gbps : target;
    /* the highest such rate: a drain during a burst of production traffic
     * must not slow the climb back once it leaves */
    if (rc->restore_gbps > rc->plateau_gbps) rc->plateau_gbps = rc->restore_gbps;
    rc->drain_until_ns = now + dur;
    rc->last_cut = rc->drain_until_ns;       /* judge only what is sent after it */
    rc->drains++;
    return "drain";
  } else if (loss > rc->hi && !(rc->startup && loss <= SR_RC_STARTUP_LOSS)) {
    double r = delivered * (1 - rc->margin);
    if (r < rc->rate_gbps * 0.7) r = rc->rate_gbps * 0.7;
    sr_rc_cut(rc, r);
    rc->last_cut = newest_open;               /* epochs from now on see it */
    return "cut-loss";
  } else if (rc->startup && qd <= rc->q_lo_ns && loss <= SR_RC_STARTUP_LOSS) {
    /* 10% per RTT: 1.1^(1/4) per quarter-RTT epoch, so the rate is at most
     * ~10% above the bottleneck for the RTT it takes to see the queue (25%
     * per RTT reached the ceiling in the simulated loop, and every overshoot
     * on the real loop was punished far beyond a queue). A few % of loss does
     * not stop it: random loss is not a bottleneck (with 1% of it the ramp
     * would otherwise end at half the ceiling for good). */
    /* Verdicts come one RTT after the epoch was sent: grow from what this
     * epoch proved, not from the current rate (which already grew for a
     * whole RTT of epochs sent below it; simulated, the ramp from 70 reached
     * the ceiling of 100 before the first epoch sent above 78 was judged). */
    double r = rc->rate_gbps * SR_RC_STARTUP_STEP;
    if (r > sent_gbps * SR_RC_STARTUP_RTT) r = sent_gbps * SR_RC_STARTUP_RTT;
    if (r > rc->rate_gbps) rc->rate_gbps = r;
    if (rc->rate_gbps >= rc->max_gbps) { rc->rate_gbps = rc->max_gbps; rc->startup = 0; }
    rc->increases++;
    return "startup";
  } else if (loss < rc->lo && qd <= rc->q_lo_ns && !compressed) {
    /* per quarter epoch: a quarter of 1% of the ceiling, doubling every
     * four clean quarters (one round trip) up to 10% per round trip */
    int k = rc->clean / 4;
    double step = rc->step_gbps * (double)(1u << (k < 4 ? k : 4));
    if (step > rc->max_gbps / 10) step = rc->max_gbps / 10;
    /* near the rate that got through at the last drain / cut: 1% of the
     * ceiling per RTT, no doubling (on the loop, doubling took the rate from
     * 77 to 87 in about one RTT and the next second lost 37%); 10% above it
     * the plateau is forgotten */
    if (rc->plateau_gbps > 0) {
      if (rc->rate_gbps > rc->plateau_gbps * 1.1) rc->plateau_gbps = 0;
      else if (rc->rate_gbps >= rc->plateau_gbps * 0.98) step = rc->step_gbps;
    }
    rc->rate_gbps += step / 4;
    rc->clean++;
    if (rc->rate_gbps > rc->max_gbps) rc->rate_gbps = rc->max_gbps;
    rc->increases++;
    return "increase";
  }
  rc->clean = 0;
  rc->startup = 0;
  return "hold";
}

/* ------------------------------------------------------------------ */
/* Simulated loss (sender side, before posting)                        */
/* ------------------------------------------------------------------ */

struct sr_loss {
  double p;          /* target fraction of transmissions dropped */
  uint32_t burst;    /* blocks per loss event */
  uint32_t left;     /* blocks left in the current burst */
  uint64_t state;    /* xorshift64* */
  uint64_t dropped;
};

static inline void sr_loss_init(struct sr_loss *l, double p, uint32_t burst, uint64_t seed) {
  memset(l, 0, sizeof(*l));
  l->p = p;
  l->burst = burst ? burst : 1;
  l->state = seed ? seed : 0x9E3779B97F4A7C15ull;
}

static inline double sr_rand01(uint64_t *s) {
  uint64_t x = *s;
  x ^= x >> 12; x ^= x << 25; x ^= x >> 27;
  *s = x;
  return (double)((x * 0x2545F4914F6CDD1Dull) >> 11) / 9007199254740992.0;
}

/* Returns 1 if this transmission is dropped. */
static inline int sr_loss_drop(struct sr_loss *l) {
  if (l->p <= 0) return 0;
  if (l->left) { l->left--; l->dropped++; return 1; }
  if (sr_rand01(&l->state) < l->p / l->burst) {
    l->left = l->burst - 1;
    l->dropped++;
    return 1;
  }
  return 0;
}

#endif /* UC_SR_CORE_H */
