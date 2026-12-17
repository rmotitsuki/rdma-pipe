/*
 * uc_sr_bw - selective-repeat over UC benchmark (phase 1 of the UC-SR plan).
 *
 * Data: one UC queue pair, RDMA WRITE with immediate, one block per message.
 * The immediate carries the block number; the first 16 bytes of each block
 * carry the block number and the transmission number. A block that loses any
 * packet is dropped whole by the receiving NIC and simply produces no
 * completion.
 * Control: a second UC queue pair, SEND. The receiver sends a status (base,
 * highest, highest transmission number, and a bitmap of the blocks received
 * in between) every interval and whenever a new gap appears; the sender
 * retransmits only the missing blocks. Statuses are cumulative, so a lost one
 * is simply replaced by the next: no retransmission, no stall (an RC control
 * channel stalled for its retransmission timeout whenever the loss hit it).
 * The end of the transfer is confirmed over the TCP connection. See
 * uc_sr_core.h for the state machine.
 *
 *   server (receiver):  uc_sr_bw [options]
 *   client (sender):    uc_sr_bw [options] <server IPv4>
 *
 * The client chooses block size, window, total size and RTT; the server takes
 * them from the client. Rate limiting is the port shaper (dcb maxrate) or -r.
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <getopt.h>
#include <infiniband/verbs.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "../uc_sr_core.h"

#define PARAMS_MAGIC 0x55435331u /* "UCS1" */
#define SIG_EVERY 16             /* signal one send in SIG_EVERY */
#define POST_BATCH 32
#define SQ_DEPTH 2048
#define RQ_DEPTH_MAX 32768   /* receive WRs on the data QP, capped by the device */
#define CTRL_SEND_BUFS 8
#define CTRL_RECV_BUFS 64

struct params {
  uint32_t magic;
  uint32_t block;
  uint64_t nslots;
  uint64_t nblocks;
  uint64_t rtt_us;
  uint64_t status_us;
  uint32_t verify;
  uint32_t pad;
};

struct qp_info {
  uint32_t uc_qpn, ctl_qpn, uc_psn, ctl_psn;
  uint8_t gid[16];
  uint64_t addr;
  uint32_t rkey;
  uint32_t pad;
};

struct opts {
  const char *server, *dev, *log_path;
  int ib_port, gid_index, roce_version, tcp_port, verbose, verify, adaptive;
  uint64_t block, window, total;
  double loss, rate_gbps, start_gbps, rtt_ms, status_ms;
  const char *trace_path;
  uint32_t burst;
  uint64_t seed;
};

static uint64_t now_ns(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000000000ull + ts.tv_nsec;
}

static uint64_t parse_size(const char *s) {
  char *end;
  double v = strtod(s, &end);
  switch (*end) {
    case 'k': case 'K': v *= 1024; break;
    case 'm': case 'M': v *= 1024 * 1024; break;
    case 'g': case 'G': v *= 1024.0 * 1024 * 1024; break;
    case 't': case 'T': v *= 1024.0 * 1024 * 1024 * 1024; break;
  }
  return (uint64_t)v;
}

static void die(const char *what) {
  fprintf(stderr, "uc_sr_bw: %s: %s\n", what, errno ? strerror(errno) : "failed");
  exit(1);
}

/* verbs post and modify calls return the error instead of setting errno */
static void die_rc(const char *what, int rc) {
  fprintf(stderr, "uc_sr_bw: %s: %s (%d)\n", what, strerror(rc), rc);
  exit(1);
}

static int write_full(int fd, const void *buf, size_t n) {
  const char *p = buf;
  while (n) {
    ssize_t r = write(fd, p, n);
    if (r <= 0) { if (r < 0 && errno == EINTR) continue; return -1; }
    p += r; n -= r;
  }
  return 0;
}

static int read_full(int fd, void *buf, size_t n) {
  char *p = buf;
  while (n) {
    ssize_t r = read(fd, p, n);
    if (r <= 0) { if (r < 0 && errno == EINTR) continue; return -1; }
    p += r; n -= r;
  }
  return 0;
}

/* ------------------------------------------------------------------ */
/* Device and GID                                                      */
/* ------------------------------------------------------------------ */

static int gid_type_matches(const char *dev, int port, int idx, int version) {
  char path[256], buf[32] = {0};
  snprintf(path, sizeof(path), "/sys/class/infiniband/%s/ports/%d/gid_attrs/types/%d", dev, port, idx);
  FILE *f = fopen(path, "r");
  if (!f) return 0;
  if (!fgets(buf, sizeof(buf), f)) { fclose(f); return 0; }
  fclose(f);
  buf[strcspn(buf, "\n")] = 0;
  return strcmp(buf, version == 1 ? "IB/RoCE v1" : "RoCE v2") == 0;
}

/* Open the device (by name, or the one owning a GID for local_ip) and pick the
 * GID index (given, or the IPv4-mapped one for local_ip of the RoCE version). */
static struct ibv_context *open_device(struct opts *o, uint32_t local_ip, int *gid_index) {
  int n;
  struct ibv_device **list = ibv_get_device_list(&n);
  if (!list || n == 0) die("no RDMA devices");
  for (int i = 0; i < n; i++) {
    const char *name = ibv_get_device_name(list[i]);
    if (o->dev && strcmp(o->dev, name)) continue;
    struct ibv_context *ctx = ibv_open_device(list[i]);
    if (!ctx) continue;
    struct ibv_port_attr pa;
    if (ibv_query_port(ctx, o->ib_port, &pa) || pa.state != IBV_PORT_ACTIVE) { ibv_close_device(ctx); continue; }
    if (o->gid_index >= 0) { *gid_index = o->gid_index; ibv_free_device_list(list); return ctx; }
    for (int g = 0; g < pa.gid_tbl_len; g++) {
      union ibv_gid gid;
      if (ibv_query_gid(ctx, o->ib_port, g, &gid)) continue;
      if (gid.raw[10] != 0xff || gid.raw[11] != 0xff) continue;
      uint32_t ip;
      memcpy(&ip, &gid.raw[12], 4);
      if (ip == local_ip && gid_type_matches(name, o->ib_port, g, o->roce_version)) {
        *gid_index = g;
        ibv_free_device_list(list);
        return ctx;
      }
    }
    ibv_close_device(ctx);
  }
  ibv_free_device_list(list);
  fprintf(stderr, "uc_sr_bw: no active device/GID found (use -d and -x, or check -T)\n");
  exit(1);
}

/* ------------------------------------------------------------------ */
/* Connection                                                          */
/* ------------------------------------------------------------------ */

struct conn {
  struct ibv_context *ctx;
  struct ibv_pd *pd;
  struct ibv_cq *dcq, *ccq;     /* data, control */
  struct ibv_qp *uc, *ctl;   /* data, control (both UC) */
  struct ibv_mr *data_mr, *ctrl_mr;
  char *data;                   /* nslots * block */
  char *ctrl;                   /* control buffers */
  size_t ctrl_buf;              /* size of one control buffer */
  int gid_index, port;
  enum ibv_mtu mtu;
  int rq_depth;                 /* receive WRs on the UC QP (receiver) */
  double populate_s, register_s; /* setup timing */
  union ibv_gid gid;
  int sock;
};

static void to_init(struct conn *c, struct ibv_qp *qp);

#ifndef MADV_POPULATE_WRITE
#define MADV_POPULATE_WRITE 23
#endif

/*
 * Buffers are populated by several threads before ibv_reg_mr, so that the
 * registration only pins pages that already exist. One thread (a memset, or
 * the page faults inside ibv_reg_mr) took seconds for the 6-8 GiB windows of
 * the 233 ms international loop; it is the bulk of the setup time.
 */
#define POPULATE_THREADS 8
struct populate_arg { char *p; size_t n; };

static void *populate_worker(void *arg) {
  struct populate_arg *a = arg;
  if (madvise(a->p, a->n, MADV_POPULATE_WRITE) != 0)   /* kernels before 5.14: touch */
    for (size_t off = 0; off < a->n; off += 4096) a->p[off] = 0;
  return NULL;
}

/* MemAvailable from /proc/meminfo, in bytes (0 if unknown). */
static uint64_t mem_available(void) {
  FILE *f = fopen("/proc/meminfo", "r");
  char line[256];
  uint64_t kb = 0;
  if (!f) return 0;
  while (fgets(line, sizeof(line), f))
    if (sscanf(line, "MemAvailable: %lu kB", &kb) == 1) break;
  fclose(f);
  return kb * 1024;
}

static void *alloc_huge(size_t n) {
  void *p = mmap(NULL, n, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (p == MAP_FAILED) die("mmap");
  madvise(p, n, MADV_HUGEPAGE);
  if (n < (64u << 20)) {                 /* small: not worth threads */
    memset(p, 0, n);
    return p;
  }
  pthread_t th[POPULATE_THREADS];
  struct populate_arg a[POPULATE_THREADS];
  size_t part = ((n / POPULATE_THREADS) + (2u << 20) - 1) & ~(size_t)((2u << 20) - 1);  /* 2 MiB aligned */
  int nt = 0;
  for (size_t off = 0; off < n && nt < POPULATE_THREADS; off += part, nt++) {
    a[nt].p = (char *)p + off;
    a[nt].n = n - off < part ? n - off : part;
    if (pthread_create(&th[nt], NULL, populate_worker, &a[nt])) { populate_worker(&a[nt]); th[nt] = 0; }
  }
  for (int i = 0; i < nt; i++) if (th[i]) pthread_join(th[i], NULL);
  return p;
}

static void setup(struct conn *c, struct opts *o, const struct params *p, int receiver) {
  struct sockaddr_in la;
  socklen_t ll = sizeof(la);
  getsockname(c->sock, (struct sockaddr *)&la, &ll);
  c->port = o->ib_port;
  c->ctx = open_device(o, la.sin_addr.s_addr, &c->gid_index);
  struct ibv_port_attr pa;
  if (ibv_query_port(c->ctx, c->port, &pa)) die("ibv_query_port");
  c->mtu = pa.active_mtu;
  if (ibv_query_gid(c->ctx, c->port, c->gid_index, &c->gid)) die("ibv_query_gid");
  c->pd = ibv_alloc_pd(c->ctx);
  if (!c->pd) die("ibv_alloc_pd");

  size_t dsize = p->nslots * p->block;
  /* A window larger than the free memory gets the process killed by the OOM
   * killer halfway through populating it; say so instead. With numactl -m
   * the limit is the free memory of that NUMA node, which can be less. */
  uint64_t avail = mem_available();
  if (avail && dsize > avail / 10 * 9) {
    fprintf(stderr, "uc_sr_bw: the window needs %.1f GiB but only %.1f GiB of memory is available "
            "(tmpfs files count as used: check /dev/shm); use a smaller -w on the sender\n",
            dsize / 1073741824.0, avail / 1073741824.0);
    exit(1);
  }
  uint64_t ta = now_ns();
  c->data = alloc_huge(dsize);
  uint64_t tb = now_ns();
  c->data_mr = ibv_reg_mr(c->pd, c->data, dsize,
                          IBV_ACCESS_LOCAL_WRITE | (receiver ? IBV_ACCESS_REMOTE_WRITE : 0));
  if (!c->data_mr) die("ibv_reg_mr data");
  c->populate_s = (tb - ta) / 1e9;
  c->register_s = (now_ns() - tb) / 1e9;

  c->ctrl_buf = (sr_status_max(p->nslots) + 63) & ~(size_t)63;
  int nbufs = receiver ? CTRL_SEND_BUFS : CTRL_RECV_BUFS;
  c->ctrl = alloc_huge(c->ctrl_buf * nbufs);
  c->ctrl_mr = ibv_reg_mr(c->pd, c->ctrl, c->ctrl_buf * nbufs, IBV_ACCESS_LOCAL_WRITE);
  if (!c->ctrl_mr) die("ibv_reg_mr ctrl");

  struct ibv_device_attr da;
  if (ibv_query_device(c->ctx, &da)) die("ibv_query_device");
  c->rq_depth = da.max_qp_wr < RQ_DEPTH_MAX ? da.max_qp_wr : RQ_DEPTH_MAX;
  c->dcq = ibv_create_cq(c->ctx, receiver ? c->rq_depth : SQ_DEPTH, NULL, NULL, 0);
  c->ccq = ibv_create_cq(c->ctx, 256, NULL, NULL, 0);
  if (!c->dcq || !c->ccq) die("ibv_create_cq");

  struct ibv_qp_init_attr ua = {
    .send_cq = c->dcq, .recv_cq = c->dcq, .qp_type = IBV_QPT_UC,
    .cap = { .max_send_wr = receiver ? 1 : SQ_DEPTH, .max_recv_wr = receiver ? (uint32_t)c->rq_depth : 1,
             .max_send_sge = 1, .max_recv_sge = 1 },
  };
  c->uc = ibv_create_qp(c->pd, &ua);
  if (!c->uc) die("ibv_create_qp UC");
  struct ibv_qp_init_attr ra = {
    .send_cq = c->ccq, .recv_cq = c->ccq, .qp_type = IBV_QPT_UC,
    .cap = { .max_send_wr = CTRL_SEND_BUFS * 2, .max_recv_wr = CTRL_RECV_BUFS,
             .max_send_sge = 1, .max_recv_sge = 1 },
  };
  c->ctl = ibv_create_qp(c->pd, &ra);
  if (!c->ctl) die("ibv_create_qp control");
  to_init(c, c->uc);
  to_init(c, c->ctl);
}

/* RESET -> INIT. Receive buffers can be posted only from INIT on. */
static void to_init(struct conn *c, struct ibv_qp *qp) {
  struct ibv_qp_attr a = { .qp_state = IBV_QPS_INIT, .pkey_index = 0, .port_num = c->port,
                           .qp_access_flags = IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_LOCAL_WRITE };
  int rc = ibv_modify_qp(qp, &a, IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
  if (rc) die_rc("modify INIT", rc);
}

/* INIT -> RTR -> RTS */
static void to_rts(struct conn *c, struct ibv_qp *qp, int rc, uint32_t rqpn, uint32_t rpsn,
                   uint32_t lpsn, const uint8_t *rgid, uint8_t timeout) {
  struct ibv_qp_attr a;
  int ret;
  memset(&a, 0, sizeof(a));
  a.qp_state = IBV_QPS_RTR;
  a.path_mtu = c->mtu;
  a.dest_qp_num = rqpn;
  a.rq_psn = rpsn;
  a.ah_attr.is_global = 1;
  memcpy(a.ah_attr.grh.dgid.raw, rgid, 16);
  a.ah_attr.grh.sgid_index = c->gid_index;
  a.ah_attr.grh.hop_limit = 64;
  a.ah_attr.port_num = c->port;
  int mask = IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN;
  if (rc) {
    a.max_dest_rd_atomic = 1;
    a.min_rnr_timer = 12;
    mask |= IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER;
  }
  if ((ret = ibv_modify_qp(qp, &a, mask))) die_rc("modify RTR", ret);
  memset(&a, 0, sizeof(a));
  a.qp_state = IBV_QPS_RTS;
  a.sq_psn = lpsn;
  mask = IBV_QP_STATE | IBV_QP_SQ_PSN;
  if (rc) {
    a.timeout = timeout;
    a.retry_cnt = 7;
    a.rnr_retry = 7;
    a.max_rd_atomic = 1;
    mask |= IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_MAX_QP_RD_ATOMIC;
  }
  if ((ret = ibv_modify_qp(qp, &a, mask))) die_rc("modify RTS", ret);
}

static void connect_qps(struct conn *c, const struct params *p, struct qp_info *remote) {
  struct qp_info l = {0};
  srand48(getpid() ^ time(NULL));
  l.uc_qpn = c->uc->qp_num;
  l.ctl_qpn = c->ctl->qp_num;
  l.uc_psn = lrand48() & 0xffffff;
  l.ctl_psn = lrand48() & 0xffffff;
  memcpy(l.gid, c->gid.raw, 16);
  l.addr = (uintptr_t)c->data;
  l.rkey = c->data_mr->rkey;
  if (write_full(c->sock, &l, sizeof(l)) || read_full(c->sock, remote, sizeof(*remote)))
    die("QP info exchange");
  (void)p;
  to_rts(c, c->uc, 0, remote->uc_qpn, remote->uc_psn, l.uc_psn, remote->gid, 0);
  to_rts(c, c->ctl, 0, remote->ctl_qpn, remote->ctl_psn, l.ctl_psn, remote->gid, 0);
  char b = 1;
  if (write_full(c->sock, &b, 1) || read_full(c->sock, &b, 1)) die("sync");
}

static double tcp_rtt_ms(int s) {
  struct tcp_info ti;
  socklen_t l = sizeof(ti);
  if (getsockopt(s, IPPROTO_TCP, TCP_INFO, &ti, &l)) return -1;
  return ti.tcpi_rtt / 1000.0;
}

static void print_cpu(const char *who, double secs) {
  struct rusage ru;
  getrusage(RUSAGE_SELF, &ru);
  double u = ru.ru_utime.tv_sec + ru.ru_utime.tv_usec / 1e6;
  double s = ru.ru_stime.tv_sec + ru.ru_stime.tv_usec / 1e6;
  printf("%s CPU: user %.2f s, system %.2f s, %.0f%% of one core\n", who, u, s,
         secs > 0 ? 100 * (u + s) / secs : 0);
}

static FILE *open_log(const struct opts *o, const char *header) {
  if (!o->log_path) return NULL;
  FILE *f = fopen(o->log_path, "w");
  if (!f) die(o->log_path);
  fprintf(f, "%s\n", header);
  return f;
}

/* ------------------------------------------------------------------ */
/* Receiver                                                            */
/* ------------------------------------------------------------------ */

static void post_recvs(struct conn *c, int n) {
  struct ibv_recv_wr wr[64], *bad;
  while (n > 0) {
    int k = n > 64 ? 64 : n;
    for (int i = 0; i < k; i++) {
      memset(&wr[i], 0, sizeof(wr[i]));
      wr[i].wr_id = 0;
      wr[i].num_sge = 0;
      wr[i].next = i + 1 < k ? &wr[i + 1] : NULL;
    }
    { int prc = ibv_post_recv(c->uc, wr, &bad); if (prc) die_rc("ibv_post_recv UC", prc); }
    n -= k;
  }
}

static int run_receiver(struct opts *o, int sock) {
  struct params p;
  if (read_full(sock, &p, sizeof(p)) || p.magic != PARAMS_MAGIC) die("bad parameters from client");
  struct conn c = { .sock = sock };
  uint64_t ts0 = now_ns();
  setup(&c, o, &p, 1);
  struct qp_info remote;
  post_recvs(&c, c.rq_depth);
  uint64_t ts1 = now_ns();
  connect_qps(&c, &p, &remote);
  printf("receiver: setup %.2f s: window %.0f MiB populated in %.2f s (%d threads), registered in %.2f s; "
         "QP handshake %.2f s\n", (now_ns() - ts0) / 1e9, (double)p.nslots * p.block / (1 << 20),
         c.populate_s, POPULATE_THREADS, c.register_s, (now_ns() - ts1) / 1e9);

  struct sr_rx rx;
  if (sr_rx_init(&rx, p.nblocks, p.nslots)) die("receiver state");
  uint64_t interval = p.status_us * 1000, gap_min = 1000000;
  uint64_t t0 = now_ns(), next_status = t0 + interval, last_gap = 0, next_report = t0 + 1000000000ull;
  uint64_t bad_data = 0, last_report = t0;
  struct sr_rx last = rx;   /* counters at the previous report */
  FILE *log = open_log(o, "t_s,goodput_gbps,blocks_received,blocks_missing,loss_seen_pct,duplicates,holes_span,base,statuses,rq_min,max_loop_ms,reordered");
  int ctrl_inflight = 0, ctrl_next = 0, consumed = 0;
  int rq_min = c.rq_depth;          /* fewest receive WRs left in the last second */
  uint64_t statuses = 0, last_statuses = 0, max_gap_ns = 0, last_loop = t0;
  struct ibv_wc wc[64];

  if (o->verbose)
    printf("receiver: %lu blocks of %u B, window %lu slots (%.0f MiB), status every %.1f ms\n",
           (unsigned long)p.nblocks, p.block, (unsigned long)p.nslots,
           p.nslots * (double)p.block / (1 << 20), p.status_us / 1000.0);

  /* After the last block the receiver keeps sending statuses (a lost final
   * status must not leave the sender waiting) until the sender confirms over
   * TCP that it saw everything, or for at most 30 s. */
  uint64_t finished_at = 0;
  int sender_gone = 0;
  for (;;) {
    int n = ibv_poll_cq(c.dcq, 64, wc);
    if (n < 0) die("ibv_poll_cq data");
    if (n > 0) rx.now_ns = now_ns();   /* arrival time carried in statuses */
    for (int i = 0; i < n; i++) {
      if (wc[i].status != IBV_WC_SUCCESS) {
        fprintf(stderr, "uc_sr_bw: data completion error %s\n", ibv_wc_status_str(wc[i].status));
        exit(1);
      }
      uint64_t b = sr_rx_block_of(&rx, ntohl(wc[i].imm_data));
      uint64_t hdr[2] = { UINT64_MAX, 0 };     /* block number, transmission number */
      if (b != UINT64_MAX) memcpy(hdr, c.data + (b % p.nslots) * p.block, sizeof(hdr));
      if (b != UINT64_MAX && p.verify && hdr[0] != b) { bad_data++; continue; }   /* not received */
      sr_rx_on_block(&rx, b, b != UINT64_MAX ? hdr[1] : 0);
    }
    consumed += n;
    if (c.rq_depth - consumed < rq_min) rq_min = c.rq_depth - consumed;
    if (consumed >= 64) { post_recvs(&c, consumed); consumed = 0; }

    /* control send completions */
    struct ibv_wc cw[8];
    int cn = ibv_poll_cq(c.ccq, 8, cw);
    for (int i = 0; i < cn; i++) {
      if (cw[i].status != IBV_WC_SUCCESS) {
        fprintf(stderr, "uc_sr_bw: control send error %s\n", ibv_wc_status_str(cw[i].status));
        exit(1);
      }
      ctrl_inflight--;
    }

    uint64_t now = now_ns();
    if (now - last_loop > max_gap_ns) max_gap_ns = now - last_loop;   /* longest loop pass */
    last_loop = now;
    int finished = rx.base >= p.nblocks;
    int gap = rx.new_gap && now - last_gap >= gap_min;
    int final = finished && !finished_at;   /* first status after the last block */
    if ((now >= next_status || gap || final) && ctrl_inflight < CTRL_SEND_BUFS) {
      struct sr_status *st = (struct sr_status *)(c.ctrl + ctrl_next * c.ctrl_buf);
      sr_rx_status(&rx, st);
      struct ibv_sge sge = { .addr = (uintptr_t)st, .length = (uint32_t)sr_status_size(st),
                             .lkey = c.ctrl_mr->lkey };
      struct ibv_send_wr wr = { .sg_list = &sge, .num_sge = 1, .opcode = IBV_WR_SEND,
                                .send_flags = IBV_SEND_SIGNALED }, *bad;
      { int prc = ibv_post_send(c.ctl, &wr, &bad); if (prc) die_rc("ibv_post_send status", prc); }
      ctrl_inflight++;
      statuses++;
      ctrl_next = (ctrl_next + 1) % CTRL_SEND_BUFS;
      if (gap) last_gap = now;
      if (now >= next_status) next_status = now + interval;
      if (final) finished_at = now;
      /* once per status: has the sender finished (or gone)? */
      struct pollfd pf = { .fd = sock, .events = POLLIN };
      if (poll(&pf, 1, 0) > 0) { sender_gone = 1; }
    }
    if (sender_gone) {
      if (!finished) { fprintf(stderr, "uc_sr_bw: sender closed the connection before the end\n"); exit(1); }
      break;
    }
    if (finished_at && now - finished_at > 30000000000ull) {
      fprintf(stderr, "uc_sr_bw: no confirmation from the sender after 30 s\n");
      break;
    }

    if ((o->verbose || log) && now >= next_report) {
      double dt = (now - last_report) / 1e9;
      uint64_t got = rx.received - last.received, miss = rx.skipped - last.skipped;
      double gbps = got * (double)p.block * 8 / dt / 1e9;
      /* losses seen: blocks found missing / blocks that should have arrived */
      double loss = got + miss ? 100.0 * miss / (got + miss) : 0;
      if (o->verbose)
        printf("rx %6.1f s: %7.2f Gb/s, %.2f GiB unique, missing %lu blocks (%.3f%%), holes span %lu, dups %lu; "
               "statuses %lu, fewest receive WRs %d of %d, longest loop pass %.2f ms, reordered %lu\n",
               (now - t0) / 1e9, gbps, rx.received * (double)p.block / 1073741824.0, (unsigned long)miss,
               loss, (unsigned long)(rx.highest - rx.base), (unsigned long)(rx.dups - last.dups),
               (unsigned long)(statuses - last_statuses), rq_min, c.rq_depth, max_gap_ns / 1e6,
               (unsigned long)(rx.reordered - last.reordered));
      if (log)
        fprintf(log, "%.3f,%.3f,%lu,%lu,%.4f,%lu,%lu,%lu,%lu,%d,%.3f,%lu\n", (now - t0) / 1e9, gbps, (unsigned long)got,
                (unsigned long)miss, loss, (unsigned long)(rx.dups - last.dups),
                (unsigned long)(rx.highest - rx.base), (unsigned long)rx.base,
                (unsigned long)(statuses - last_statuses), rq_min, max_gap_ns / 1e6,
                (unsigned long)(rx.reordered - last.reordered));
      last_statuses = statuses;
      rq_min = c.rq_depth;
      max_gap_ns = 0;
      last = rx;
      last_report = now;
      next_report = now + 1000000000ull;
    }
  }
  double secs = (now_ns() - t0) / 1e9;
  double bytes = p.nblocks * (double)p.block;
  printf("receiver: %.2f GiB in %.3f s = %.2f Gb/s goodput; duplicates %lu, stale %lu, bad data %lu\n",
         bytes / 1073741824.0, secs, bytes * 8 / secs / 1e9, (unsigned long)rx.dups,
         (unsigned long)rx.stale, (unsigned long)bad_data);
  printf("receiver: %lu blocks found missing in all (%.3f%% of blocks); %lu arrived out of order\n",
         (unsigned long)rx.skipped, 100.0 * rx.skipped / (rx.received + rx.skipped), (unsigned long)rx.reordered);
  print_cpu("receiver", secs);
  if (log) fclose(log);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Sender                                                              */
/* ------------------------------------------------------------------ */

static void post_ctrl_recv(struct conn *c, int i) {
  struct ibv_sge sge = { .addr = (uintptr_t)(c->ctrl + i * c->ctrl_buf), .length = (uint32_t)c->ctrl_buf,
                         .lkey = c->ctrl_mr->lkey };
  struct ibv_recv_wr wr = { .wr_id = (uint64_t)i, .sg_list = &sge, .num_sge = 1 }, *bad;
  { int prc = ibv_post_recv(c->ctl, &wr, &bad); if (prc) die_rc("ibv_post_recv control", prc); }
}

static int run_sender(struct opts *o, int sock) {
  double rtt_ms = o->rtt_ms > 0 ? o->rtt_ms : tcp_rtt_ms(sock);
  if (rtt_ms <= 0) rtt_ms = 1;
  struct params p = { .magic = PARAMS_MAGIC, .block = (uint32_t)o->block, .verify = (uint32_t)o->verify };
  p.nblocks = (o->total + o->block - 1) / o->block;
  if (o->window) {
    p.nslots = o->window / o->block;
  } else {
    /* default: 3 x BDP at the configured rate (or 100 Gb/s), at least 256 MiB */
    double gbps = o->rate_gbps > 0 ? o->rate_gbps : 100;
    double bytes = 3 * gbps * 1e9 / 8 * rtt_ms / 1e3;
    if (bytes < 256.0 * (1 << 20)) bytes = 256.0 * (1 << 20);
    p.nslots = (uint64_t)(bytes / o->block);
  }
  p.nslots = sr_round_slots(p.nslots);
  if (p.nslots >= (1ull << 31)) { fprintf(stderr, "uc_sr_bw: window too large\n"); return 1; }
  p.rtt_us = (uint64_t)(rtt_ms * 1000);
  p.status_us = (uint64_t)(o->status_ms * 1000);
  if (write_full(sock, &p, sizeof(p))) die("send parameters");

  struct conn c = { .sock = sock };
  uint64_t ts0 = now_ns();
  setup(&c, o, &p, 0);
  for (int i = 0; i < CTRL_RECV_BUFS; i++) post_ctrl_recv(&c, i);
  struct qp_info remote;
  uint64_t ts1 = now_ns();
  connect_qps(&c, &p, &remote);
  printf("sender: setup %.2f s: window %.0f MiB populated in %.2f s (%d threads), registered in %.2f s; "
         "QP handshake %.2f s (waits for the receiver's setup)\n", (now_ns() - ts0) / 1e9,
         (double)p.nslots * p.block / (1 << 20), c.populate_s, POPULATE_THREADS, c.register_s,
         (now_ns() - ts1) / 1e9);

  uint64_t rtt_ns = (uint64_t)(rtt_ms * 1e6), interval = p.status_us * 1000;
  struct sr_tx tx;
  if (sr_tx_init(&tx, p.nblocks, p.nslots, 2 * rtt_ns + 4 * interval))
    die("sender state");
  struct sr_loss loss;
  sr_loss_init(&loss, o->loss, o->burst, o->seed);
  /* rate control: AIMD on our own loss rate, ceiling -r (or 100 Gb/s) */
  struct sr_rc rc;
  uint64_t epoch = rtt_ns > 4 * interval ? rtt_ns : 4 * interval;
  sr_rc_init(&rc, o->rate_gbps > 0 ? o->rate_gbps : 100, 1, (uint32_t)o->block, epoch,
             1000000000ull + 4 * rtt_ns);
  sr_rc_start_at(&rc, o->start_gbps);

  printf("sender: %.2f GiB in %lu blocks of %lu B; window %lu slots = %.0f MiB (%.1f x BDP at %.0f Gb/s); "
         "RTT %.2f ms; status every %.1f ms; GID index %d; loss %.2g burst %u; rate %s%s\n",
         p.nblocks * (double)p.block / 1073741824.0, (unsigned long)p.nblocks, (unsigned long)o->block,
         (unsigned long)p.nslots, p.nslots * (double)p.block / (1 << 20),
         p.nslots * (double)p.block / ((o->rate_gbps > 0 ? o->rate_gbps : 100) * 1e9 / 8 * rtt_ms / 1e3),
         o->rate_gbps > 0 ? o->rate_gbps : 100, rtt_ms, o->status_ms, c.gid_index, o->loss, o->burst, o->adaptive ? "adaptive (-A), ceiling " : o->rate_gbps > 0 ? "limited by -r" : "port (dcb) or line rate",
         o->adaptive ? (o->rate_gbps > 0 ? "-r" : "100 Gb/s") : "");

  struct ibv_send_wr wr[POST_BATCH], *bad;
  struct ibv_sge sge[POST_BATCH];
  struct ibv_wc wc[64];
  uint64_t posted = 0, completed = 0, wire_bytes = 0;
  /* pacing: token bucket holding at most 64 blocks, so time spent unable to
   * send (window full) never turns into a burst at line rate afterwards */
  double tokens = 0, max_tokens = 64.0 * o->block;
  uint64_t t0 = now_ns(), last_tok = t0, next_rto = t0 + interval, next_report = t0 + 1000000000ull;
  if (o->adaptive && o->trace_path) {
    rc.trace = fopen(o->trace_path, "w");
    if (!rc.trace) fprintf(stderr, "cannot open %s: %s\n", o->trace_path, strerror(errno));
    sr_rc_trace_header(&rc, t0);
  }
  uint64_t last_report = t0, last_sim = 0;
  struct sr_tx last = tx;   /* counters at the previous report (arrays not used) */
  FILE *log = open_log(o, "t_s,goodput_gbps,offered_gbps,new_blocks,retx_blocks,nack_lost,"
                          "timeout_lost,simulated_drops,loss_pct,in_flight,statuses,delay_min_ms,delay_max_ms,"
                          "rate_gbps");

  /* no status for this long: the receiver or the path is gone */
  uint64_t watchdog = 20 * rtt_ns + 50 * interval;
  if (watchdog < 5000000000ull) watchdog = 5000000000ull;
  tx.last_status_ns = t0;
  while (tx.base < p.nblocks) {
    /* statuses */
    int cn = ibv_poll_cq(c.ccq, 64, wc);
    if (cn < 0) die("ibv_poll_cq control");
    uint64_t now = now_ns();
    if (now - tx.last_status_ns > watchdog) {
      fprintf(stderr, "uc_sr_bw: no status from the receiver for %.1f s, giving up\n",
              (now - tx.last_status_ns) / 1e9);
      exit(1);
    }
    for (int i = 0; i < cn; i++) {
      if (wc[i].status != IBV_WC_SUCCESS) {
        fprintf(stderr, "uc_sr_bw: control receive error %s\n", ibv_wc_status_str(wc[i].status));
        exit(1);
      }
      int idx = (int)wc[i].wr_id;
      struct sr_status *st = (struct sr_status *)(c.ctrl + idx * c.ctrl_buf);
      if (sr_status_check(st, wc[i].byte_len, p.nslots, p.nblocks) == 0) sr_tx_on_status(&tx, st, now);
      post_ctrl_recv(&c, idx);
    }
    /* send completions */
    int n = ibv_poll_cq(c.dcq, 64, wc);
    if (n < 0) die("ibv_poll_cq data");
    for (int i = 0; i < n; i++) {
      if (wc[i].status != IBV_WC_SUCCESS) {
        fprintf(stderr, "uc_sr_bw: data send error %s\n", ibv_wc_status_str(wc[i].status));
        exit(1);
      }
      completed += SIG_EVERY;
    }
    if (now >= next_rto) {
      sr_tx_rto_scan(&tx, now);
      sr_tx_tail_probe(&tx, now, 3 * interval);
      next_rto = now + interval;
    }
    if (o->adaptive) sr_rc_tick(&rc, &tx, now);
    double rate = o->adaptive ? rc.rate_gbps : o->rate_gbps;
    if (rate > 0) {
      tokens += (now - last_tok) * rate / 8;
      if (tokens > max_tokens) tokens = max_tokens;
    }
    last_tok = now;

    /* post a batch */
    int k = 0;
    while (k < POST_BATCH && posted + k - completed < SQ_DEPTH - POST_BATCH) {
      if (rate > 0 && tokens < o->block) break;
      uint64_t b = sr_tx_pick(&tx);
      if (b == UINT64_MAX) break;
      if (rate > 0) tokens -= o->block;
      uint64_t hdr[2] = { b, sr_tx_sent(&tx, b, now) };   /* block number, transmission number */
      wire_bytes += o->block;
      if (sr_loss_drop(&loss)) continue;
      uint64_t slot = b % p.nslots;
      char *src = c.data + slot * o->block;
      memcpy(src, hdr, sizeof(hdr));    /* in the first 16 bytes */
      sge[k] = (struct ibv_sge){ .addr = (uintptr_t)src, .length = (uint32_t)o->block, .lkey = c.data_mr->lkey };
      memset(&wr[k], 0, sizeof(wr[k]));
      wr[k].sg_list = &sge[k];
      wr[k].num_sge = 1;
      wr[k].opcode = IBV_WR_RDMA_WRITE_WITH_IMM;
      wr[k].imm_data = htonl((uint32_t)b);
      wr[k].wr.rdma.remote_addr = remote.addr + slot * o->block;
      wr[k].wr.rdma.rkey = remote.rkey;
      if ((posted + k + 1) % SIG_EVERY == 0) wr[k].send_flags = IBV_SEND_SIGNALED;
      wr[k].next = NULL;
      if (k) wr[k - 1].next = &wr[k];
      k++;
    }
    if (k) {
      { int prc = ibv_post_send(c.uc, wr, &bad); if (prc) die_rc("ibv_post_send UC", prc); }
      posted += k;
    }

    if ((o->verbose || log) && now >= next_report) {
      double dt = (now - last_report) / 1e9;
      uint64_t sent = (tx.tx_new + tx.tx_retx) - (last.tx_new + last.tx_retx);
      uint64_t lost = (tx.nack_retx + tx.rto_retx + tx.probe_retx) -
                      (last.nack_retx + last.rto_retx + last.probe_retx);
      uint64_t sim = loss.dropped - last_sim;
      double good = (tx.base - last.base) * (double)o->block * 8 / dt / 1e9;
      double offered = sent * (double)o->block * 8 / dt / 1e9;
      /* losses detected this second (NACK, or timeout and tail probe in the rto
       * column) over blocks sent this second;
       * detection lags the send by about one RTT */
      double lossp = sent ? 100.0 * lost / sent : 0;
      double dmin = tx.delay_min_ns == UINT64_MAX ? 0 : tx.delay_min_ns / 1e6, dmax = tx.delay_max_ns / 1e6;
      if (o->verbose)
        printf("tx %6.1f s: goodput %7.2f Gb/s, offered %7.2f Gb/s, lost %lu blocks (%.3f%%; nack %lu, rto %lu, "
               "simulated %lu), in flight %lu, statuses %lu, delay %.1f-%.1f ms, rate %.1f\n",
               (now - t0) / 1e9, good, offered, (unsigned long)lost, lossp,
               (unsigned long)(tx.nack_retx - last.nack_retx), (unsigned long)(tx.rto_retx + tx.probe_retx - last.rto_retx - last.probe_retx),
               (unsigned long)sim, (unsigned long)(tx.next - tx.base), (unsigned long)(tx.statuses - last.statuses),
               dmin, dmax, rate);
      if (log)
        fprintf(log, "%.3f,%.3f,%.3f,%lu,%lu,%lu,%lu,%lu,%.4f,%lu,%lu,%.3f,%.3f,%.3f\n", (now - t0) / 1e9, good, offered,
                (unsigned long)(tx.tx_new - last.tx_new), (unsigned long)(tx.tx_retx - last.tx_retx),
                (unsigned long)(tx.nack_retx - last.nack_retx), (unsigned long)(tx.rto_retx + tx.probe_retx - last.rto_retx - last.probe_retx),
                (unsigned long)sim, lossp, (unsigned long)(tx.next - tx.base),
                (unsigned long)(tx.statuses - last.statuses), dmin, dmax, rate);
      tx.delay_min_ns = UINT64_MAX;
      tx.delay_max_ns = 0;
      last = tx;
      last_sim = loss.dropped;
      last_report = now;
      next_report = now + 1000000000ull;
    }
  }
  double secs = (now_ns() - t0) / 1e9;
  char done = 1;
  if (write_full(sock, &done, 1)) fprintf(stderr, "uc_sr_bw: could not confirm the end to the receiver\n");
  double bytes = p.nblocks * (double)o->block;
  printf("sender: %.2f GiB in %.3f s = %.2f Gb/s goodput, %.2f Gb/s offered "
         "(%lu new + %lu retransmitted blocks; %lu by NACK, %lu by tail probe, %lu by timeout; "
         "%lu simulated drops)\n",
         bytes / 1073741824.0, secs, bytes * 8 / secs / 1e9, wire_bytes * 8 / secs / 1e9,
         (unsigned long)tx.tx_new, (unsigned long)tx.tx_retx, (unsigned long)tx.nack_retx,
         (unsigned long)tx.probe_retx,
         (unsigned long)tx.rto_retx, (unsigned long)loss.dropped);
  printf("sender: blocks delivered after 1/2/3/4+ transmissions: %lu / %lu / %lu / %lu; statuses %lu\n",
         (unsigned long)tx.retx_hist[0], (unsigned long)tx.retx_hist[1], (unsigned long)tx.retx_hist[2],
         (unsigned long)tx.retx_hist[3], (unsigned long)tx.statuses);
  if (o->adaptive)
    printf("sender: rate control: %lu epochs, %lu cuts (%lu queue drains), %lu increases; final rate %.1f Gb/s\n",
           (unsigned long)rc.epochs, (unsigned long)rc.decreases, (unsigned long)rc.drains,
           (unsigned long)rc.increases, rc.rate_gbps);
  if (rc.trace) fclose(rc.trace);
  print_cpu("sender", secs);
  if (log) fclose(log);
  return 0;
}

/* ------------------------------------------------------------------ */

static void usage(void) {
  fprintf(stderr,
    "usage: uc_sr_bw [options]               receiver (server)\n"
    "       uc_sr_bw [options] <server IPv4>  sender (client)\n"
    "  -p PORT    TCP port for setup (18600)\n"
    "  -d DEV     RDMA device (default: the one with a GID for the local IP)\n"
    "  -i PORT    device port (1)\n"
    "  -x INDEX   GID index (default: IPv4 GID of the local IP, type from -T)\n"
    "  -T 1|2     RoCE version for the automatic GID (2)\n"
    " sender only:\n"
    "  -b SIZE    block size (16K)\n"
    "  -w SIZE    window (default 3 x BDP at -r, or at 100 Gb/s; at least 256M)\n"
    "  -s SIZE    total to transfer (10G)\n"
    "  -r GBPS    software rate limit (default none: use dcb maxrate on the port)\n"
    "  -A         adaptive rate: AIMD on our own loss (cut above 2%%, grow below 0.5%%) and\n"
    "             queueing delay, never above -r (or 100 Gb/s); starts at half of it and\n"
    "             grows 25%% per RTT until the first loss or queue\n"
    "  -G GBPS    with -A: starting rate (-G equal to -r: start at the ceiling)\n"
    "  -V FILE    with -A: one CSV line per rate-control verdict\n"
    "  -R MS      RTT (default: measured on the TCP setup connection)\n"
    "  -I MS      status interval (5)\n"
    "  -l P       simulated loss: fraction of transmissions dropped before posting (0)\n"
    "  -B N       simulated loss burst length in blocks (1)\n"
    "  -S SEED    loss random seed\n"
    "  -n         do not verify block numbers in the data\n"
    "  -v         progress every second\n"
    "  -L FILE    per-second log as CSV (both sides): rates, losses seen, retransmissions\n");
  exit(2);
}

int main(int argc, char **argv) {
  struct opts o = { .ib_port = 1, .gid_index = -1, .roce_version = 2, .tcp_port = 18600, .verify = 1,
                    .block = 16384, .total = 10ull << 30, .status_ms = 5, .burst = 1 };
  int ch;
  while ((ch = getopt(argc, argv, "p:d:i:x:T:b:w:s:r:G:V:R:I:l:B:S:L:Anvh")) != -1) {
    switch (ch) {
      case 'p': o.tcp_port = atoi(optarg); break;
      case 'd': o.dev = optarg; break;
      case 'i': o.ib_port = atoi(optarg); break;
      case 'x': o.gid_index = atoi(optarg); break;
      case 'T': o.roce_version = atoi(optarg); break;
      case 'b': o.block = parse_size(optarg); break;
      case 'w': o.window = parse_size(optarg); break;
      case 's': o.total = parse_size(optarg); break;
      case 'r': o.rate_gbps = atof(optarg); break;
      case 'G': o.start_gbps = atof(optarg); break;
      case 'V': o.trace_path = optarg; break;
      case 'R': o.rtt_ms = atof(optarg); break;
      case 'I': o.status_ms = atof(optarg); break;
      case 'l': o.loss = atof(optarg); break;
      case 'B': o.burst = (uint32_t)atoi(optarg); break;
      case 'S': o.seed = strtoull(optarg, NULL, 0); break;
      case 'n': o.verify = 0; break;
      case 'v': o.verbose = 1; break;
      case 'A': o.adaptive = 1; break;
      case 'L': o.log_path = optarg; break;
      default: usage();
    }
  }
  if (optind < argc) o.server = argv[optind];
  if (o.block < 64 || o.block > (1u << 30) || o.status_ms <= 0 || o.loss < 0 || o.loss >= 1 ||
      (o.roce_version != 1 && o.roce_version != 2))
    usage();
  if (!o.seed) o.seed = (uint64_t)time(NULL) * 2654435761u;

  int sock;
  if (o.server) {
    struct sockaddr_in a = { .sin_family = AF_INET, .sin_port = htons(o.tcp_port) };
    if (inet_pton(AF_INET, o.server, &a.sin_addr) != 1) { fprintf(stderr, "uc_sr_bw: need an IPv4 address\n"); return 2; }
    int tries = 0;
    for (;;) {
      sock = socket(AF_INET, SOCK_STREAM, 0);
      if (connect(sock, (struct sockaddr *)&a, sizeof(a)) == 0) break;
      close(sock);
      if (++tries >= 300) die("connect");
      usleep(10000);
    }
    return run_sender(&o, sock);
  }
  int ls = socket(AF_INET, SOCK_STREAM, 0), one = 1;
  setsockopt(ls, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  struct sockaddr_in a = { .sin_family = AF_INET, .sin_port = htons(o.tcp_port), .sin_addr.s_addr = INADDR_ANY };
  if (bind(ls, (struct sockaddr *)&a, sizeof(a)) || listen(ls, 1)) die("listen");
  printf("receiver: waiting on TCP port %d\n", o.tcp_port);
  fflush(stdout);
  sock = accept(ls, NULL, NULL);
  if (sock < 0) die("accept");
  close(ls);
  return run_receiver(&o, sock);
}
