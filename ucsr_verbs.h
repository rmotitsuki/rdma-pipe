/*
 * ucsr_verbs.h - verbs plumbing for the UC-SR transport of rdsend / rdrecv
 * (RDMA_TRANSPORT=uc-sr). The state machine is in uc_sr_core.h.
 *
 * Besides the RC queue pair the RC transport uses (kept for the key, its
 * ACK, the end-of-stream sentinel and its ACK: all small and reliable),
 * UC-SR adds two UC queue pairs:
 *   data     RDMA WRITE with immediate, one block per write, straight to the
 *            block's place in the receiver's buffer; the immediate is the
 *            block number. A block that loses any packet produces no
 *            completion.
 *   control  SEND of the receiver's status (base, highest, last block that
 *            arrived, limit, bitmap). Statuses are cumulative, so a lost one
 *            is replaced by the next.
 */
#ifndef UCSR_VERBS_H
#define UCSR_VERBS_H

#include <errno.h>
#include <infiniband/verbs.h>
#include <poll.h>
#include <stdint.h>
#include <string.h>
#include <time.h>

#include "uc_sr_core.h"

#define TRANSPORT_RC    0u
#define TRANSPORT_UC_SR 1u

#define UCSR_SQ_DEPTH      2048
#define UCSR_RQ_DEPTH_MAX  32768
#define UCSR_POST_BATCH    32
#define UCSR_SIG_EVERY     16
#define UCSR_CTRL_SEND_BUFS 8
#define UCSR_CTRL_RECV_BUFS 64

/* Exchanged over the TCP setup connection after struct qp_info. */
struct ucsr_info {
  uint32_t data_qpn, ctl_qpn;
  uint32_t data_psn, ctl_psn;
  uint64_t addr;          /* receiver: base of the region blocks are written to */
  uint32_t rkey;          /* receiver: its rkey */
  uint32_t ring_slots;    /* receiver: 0 = the whole file is mapped (block b at
                             addr + b * block); else a ring of chunk slots
                             (chunk c at slot c % ring_slots) */
  uint64_t limit;         /* receiver: blocks it can take before its first
                             status (0 = no limit) */
};

static inline uint64_t ucsr_now_ns(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

/* One completion from a CQ armed on `chan`, waiting at most timeout_ms
 * (< 0: forever). -1 with errno ETIMEDOUT when nothing came: a peer that died
 * (or never answers) must not leave the other side blocked for good, which
 * the RC queue pair alone does not detect while it is only receiving. */
static inline int ucsr_wait_cq(struct ibv_cq *cq, struct ibv_comp_channel *chan, struct ibv_wc *wc,
                               uint32_t *event_count, int64_t timeout_ms) {
  uint64_t deadline = timeout_ms < 0 ? 0 : ucsr_now_ns() + (uint64_t)timeout_ms * 1000000ull;
  for (;;) {
    int n = ibv_poll_cq(cq, 1, wc);
    if (n == 1) return 0;
    if (n < 0) { errno = EIO; return -1; }
    if (timeout_ms >= 0) {
      uint64_t now = ucsr_now_ns();
      if (now >= deadline) { errno = ETIMEDOUT; return -1; }
      struct pollfd p = { .fd = chan->fd, .events = POLLIN };
      int left = (int)((deadline - now) / 1000000ull) + 1;
      int r = poll(&p, 1, left);
      if (r < 0 && errno != EINTR) return -1;
      if (r <= 0) continue;
    }
    struct ibv_cq *ecq = NULL;
    void *ectx = NULL;
    if (ibv_get_cq_event(chan, &ecq, &ectx)) return -1;
    if (event_count) (*event_count)++;
    if (ibv_req_notify_cq(cq, 0)) return -1;
  }
}

/* RESET -> INIT; receive buffers can be posted from INIT on. */
static inline int ucsr_to_init(struct ibv_qp *qp, uint8_t port, int remote_write) {
  struct ibv_qp_attr a;
  memset(&a, 0, sizeof(a));
  a.qp_state = IBV_QPS_INIT;
  a.pkey_index = 0;
  a.port_num = port;
  a.qp_access_flags = IBV_ACCESS_LOCAL_WRITE | (remote_write ? IBV_ACCESS_REMOTE_WRITE : 0);
  return ibv_modify_qp(qp, &a, IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
}

/* INIT -> RTR -> RTS for a UC queue pair. Returns 0 or an errno value. */
static inline int ucsr_to_rts(struct ibv_qp *qp, uint8_t port, int sgid_index, const union ibv_gid *dgid,
                              uint32_t remote_qpn, uint32_t remote_psn, uint32_t local_psn) {
  struct ibv_qp_attr a;
  memset(&a, 0, sizeof(a));
  a.qp_state = IBV_QPS_RTR;
  a.path_mtu = IBV_MTU_4096;
  a.dest_qp_num = remote_qpn;
  a.rq_psn = remote_psn;
  a.ah_attr.is_global = 1;
  a.ah_attr.grh.dgid = *dgid;
  a.ah_attr.grh.sgid_index = (uint8_t)sgid_index;
  a.ah_attr.grh.hop_limit = 64;
  a.ah_attr.port_num = port;
  int rc = ibv_modify_qp(qp, &a, IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN);
  if (rc) return rc;
  memset(&a, 0, sizeof(a));
  a.qp_state = IBV_QPS_RTS;
  a.sq_psn = local_psn;
  return ibv_modify_qp(qp, &a, IBV_QP_STATE | IBV_QP_SQ_PSN);
}

static inline struct ibv_qp *ucsr_create_uc_qp(struct ibv_pd *pd, struct ibv_cq *cq,
                                               uint32_t max_send, uint32_t max_recv) {
  struct ibv_qp_init_attr ia;
  memset(&ia, 0, sizeof(ia));
  ia.send_cq = cq;
  ia.recv_cq = cq;
  ia.qp_type = IBV_QPT_UC;
  ia.cap.max_send_wr = max_send;
  ia.cap.max_recv_wr = max_recv;
  ia.cap.max_send_sge = 1;
  ia.cap.max_recv_sge = 1;
  return ibv_create_qp(pd, &ia);
}

/* Window in blocks for a pipeline of `ring` chunks of `chunk` bytes. Both
 * sides compute it from the same parameters. */
static inline uint64_t ucsr_window_blocks(uint32_t ring, uint32_t chunk, uint32_t block) {
  return sr_round_slots((uint64_t)ring * (chunk / block));
}

/* Block size from RDMA_UCSR_BLOCK_KB (sender): power of two, 4 KiB .. 1 MiB,
 * dividing the chunk size. Default 16 KiB (4 packets of 4096). */
static inline int ucsr_block_ok(uint32_t block, uint32_t chunk) {
  return block >= 4096 && block <= (1u << 20) && (block & (block - 1)) == 0 && chunk % block == 0;
}

#endif /* UCSR_VERBS_H */
