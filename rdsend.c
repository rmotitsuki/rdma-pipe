/*
 * cc -o rdsend rdsend.c -libverbs
 *
 * usage:
 * rdsend [-v] <server> <port> <key> [filename]
 *
 * Reads data from stdin and RDMA sends it to the given server and port,
 * authenticating with the key.
 *
 * Uses a TCP socket for QP handshake to avoid ibacm dependency.
 *
 * Environment variables (sender decides, receiver follows):
 *   RDMA_BUF_SIZE   - chunk size in MB (default 32)
 *   RDMA_RING_SIZE  - receiver ring depth (default 4)
 */
/*
 * rdma-pipe  RDMA transfer utilities
 *
 * Original project: Copyright 2023 Ilmari Heikkinen
 * Original project license: Apache License 2.0 (see LICENSE).
 *
 * This variant incorporates implementation changes attributed to Yuhong
 * Zhong (GitHub account: yuhong-zhong). The exact fork URL and revision used
 * as the source for those changes have not yet been independently recorded;
 * see README.md for project provenance notes.
 *
 * Local modifications for the SC26-RDMA research project include additional
 * diagnostics, argument validation, and robust handling of TCP control
 * messages. This file has been modified from the upstream version.
 */

#define _GNU_SOURCE

#include <arpa/inet.h>
#include <fcntl.h>
#include <errno.h>
#include <netdb.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/vfs.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <ifaddrs.h>
#include <time.h>
#include <unistd.h>
#include <omp.h>
#include <pthread.h>
#include <sched.h>

#include <infiniband/verbs.h>

#include "ucsr_verbs.h"
#include "host_mem.h"

/* TCP is a byte stream: one read()/write() is not guaranteed to transfer
 * an entire control structure. Return 0 only when all bytes are transferred. */
static int read_full(int fd, void *buf, size_t len) {
  size_t done = 0;
  while (done < len) {
    ssize_t n = read(fd, (char *)buf + done, len - done);
    if (n < 0 && errno == EINTR) continue;
    if (n == 0) errno = 0;   /* peer closed: no errno (a stale one misled, e.g. "No space left on device") */
    if (n <= 0) return -1;
    done += (size_t)n;
  }
  return 0;
}

static int write_full(int fd, const void *buf, size_t len) {
  size_t done = 0;
  while (done < len) {
    ssize_t n = write(fd, (const char *)buf + done, len - done);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return -1;
    done += (size_t)n;
  }
  return 0;
}

struct qp_info {
  uint32_t qpn;
  uint32_t psn;
  union ibv_gid gid;
  uint32_t window;  /* receiver: chunks it takes in flight (0 = as asked);
                       smaller than asked when its disk is the bottleneck */
  uint32_t pad;
};

/* Sent by rdsend to rdrecv before RDMA setup so rdrecv can allocate correctly */
struct rdma_params {
  uint32_t buf_size;
  uint32_t ring_size;
  uint64_t file_size;  /* 0 = unknown (stdin source) */
  uint32_t transport;  /* TRANSPORT_RC or TRANSPORT_UC_SR */
  uint32_t block;      /* UC-SR block size in bytes */
  uint32_t status_us;  /* UC-SR status interval */
  uint32_t pad;
};

static double now_sec(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return t.tv_sec + t.tv_nsec * 1e-9;
}
#define TS(label) do { if (verbose) fprintf(stderr, "TS %.3f %s\n", now_sec() - _ts0, label); } while (0)

/* Emit transfer progress at most once per second when verbose logging is enabled. */
static void report_send_progress(int verbose, uint64_t total_bytes,
                                 double transfer_start, double *last_report_time,
                                 uint64_t *last_report_bytes) {
  if (!verbose) return;
  double now = now_sec();
  double interval = now - *last_report_time;
  if (interval < 1.0) return;
  double interval_mib_s = (double)(total_bytes - *last_report_bytes) /
                          interval / (1024.0 * 1024.0);
  double elapsed = now - transfer_start;
  double average_mib_s = elapsed > 0.0
      ? (double)total_bytes / elapsed / (1024.0 * 1024.0) : 0.0;
  fprintf(stderr,
          "Progress: %.2f GiB sent; elapsed %.1f s; %.1f Gb/s (avg %.1f Gb/s; %.0f MiB/s)\n",
          (double)total_bytes / (1024.0 * 1024.0 * 1024.0), elapsed,
          interval_mib_s * 1048576.0 * 8.0 / 1e9,
          average_mib_s * 1048576.0 * 8.0 / 1e9, average_mib_s);
  *last_report_time = now;
  *last_report_bytes = total_bytes;
}

void usage() {
  fprintf(stderr, "USAGE: rdsend [-v] <server> <port> <key> [filename]\n");
}

// Returns 1 if GID at (devname, port, gidx) is of type "RoCE v2"
static int gid_is_roce_v2(const char *devname, uint8_t port, int gidx) {
  char path[256];
  char typebuf[32] = {};
  snprintf(path, sizeof(path),
           "/sys/class/infiniband/%s/ports/%d/gid_attrs/types/%d",
           devname, port, gidx);
  FILE *f = fopen(path, "r");
  if (!f) return 0;
  if (!fgets(typebuf, sizeof(typebuf), f)) { fclose(f); return 0; }
  fclose(f);
  // strip trailing newline
  typebuf[strcspn(typebuf, "\n")] = '\0';
  return strcmp(typebuf, "RoCE v2") == 0;
}

// Find the ibv_context and port for the device whose RoCEv2 GID matches the
// local IP used to route to target_ip.
struct ibv_context *find_rdma_device(const char *target_ip, uint8_t *port_out,
                                     int *gid_idx_out, union ibv_gid *gid_out, int verbose) {
  // Find which local IP routes to target
  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock < 0) return NULL;
  struct sockaddr_in remote = {
      .sin_family = AF_INET,
      .sin_port = htons(1),
  };
  inet_aton(target_ip, &remote.sin_addr);
  if (connect(sock, (struct sockaddr *)&remote, sizeof(remote)) < 0) {
    close(sock);
    return NULL;
  }
  struct sockaddr_in local;
  socklen_t slen = sizeof(local);
  getsockname(sock, (struct sockaddr *)&local, &slen);
  close(sock);
  uint32_t local_ip = local.sin_addr.s_addr; // network byte order

  if (verbose) fprintf(stderr, "DEBUG: local_ip = %08x (looking for RoCEv2 GID)\n", local_ip);

  int num_devices;
  struct ibv_device **devlist = ibv_get_device_list(&num_devices);
  if (!devlist) return NULL;

  for (int i = 0; i < num_devices; i++) {
    if (verbose) fprintf(stderr, "DEBUG: checking device %s\n", ibv_get_device_name(devlist[i]));
    struct ibv_context *ctx = ibv_open_device(devlist[i]);
    if (!ctx) continue;

    struct ibv_device_attr attr;
    if (ibv_query_device(ctx, &attr)) {
      ibv_close_device(ctx);
      continue;
    }

    for (uint8_t port = 1; port <= attr.phys_port_cnt; port++) {
      struct ibv_port_attr pattr;
      if (ibv_query_port(ctx, port, &pattr)) continue;
      if (pattr.state != IBV_PORT_ACTIVE) continue;

      for (int gidx = 0; gidx < pattr.gid_tbl_len; gidx++) {
        union ibv_gid gid;
        if (ibv_query_gid(ctx, port, gidx, &gid)) continue;
        // RoCEv2 IPv4-mapped GID: bytes 0-9 are zero, 10-11 are 0xFF,
        // bytes 12-15 are the IPv4 address.
        int is_roce_v2 = gid_is_roce_v2(ibv_get_device_name(devlist[i]), port, gidx);
        if (gid.raw[10] == 0xFF && gid.raw[11] == 0xFF) {
          uint32_t gid_ip;
          memcpy(&gid_ip, &gid.raw[12], 4);
          if (verbose) fprintf(stderr, "DEBUG:  gid[%d]: ip=%08x local=%08x roce_v2=%d\n",
                  gidx, gid_ip, local_ip, is_roce_v2);
          if (gid_ip == local_ip && is_roce_v2) {
            *port_out = port;
            *gid_idx_out = gidx;
            *gid_out = gid;
            ibv_free_device_list(devlist);
            return ctx;
          }
        }
      }
    }
    ibv_close_device(ctx);
  }
  ibv_free_device_list(devlist);
  return NULL;
}

/* Read a regular file in independent, contiguous stripes. Each worker owns
 * one disjoint destination range; pread() avoids shared file-offset races.
 * O_DIRECT reads are used only for complete chunks, with a buffered fallback
 * for short/error cases and for the final potentially unaligned tail. */
#define IO_STRIPES 8

static int pread_full_or_eof(int fd, void *buf, size_t len, off_t offset,
                             size_t *bytes_out) {
  size_t done = 0;
  while (done < len) {
    ssize_t n = pread(fd, (char *)buf + done, len - done,
                      offset + (off_t)done);
    if (n < 0 && errno == EINTR) continue;
    if (n < 0) return -1;
    if (n == 0) break;
    done += (size_t)n;
  }
  *bytes_out = done;
  return 0;
}

static int read_file_parallel(int fd, void *buf, uint32_t buf_size,
                              uint64_t offset, int direct_io,
                              uint64_t *bytes_out) {
  if (buf_size % IO_STRIPES != 0) {
    errno = EINVAL;
    return -1;
  }
  const size_t stripe_size = buf_size / IO_STRIPES;
  size_t stripe_bytes[IO_STRIPES] = {0};
  int stripe_errors[IO_STRIPES] = {0};

#pragma omp parallel for schedule(static, 1)
  for (int i = 0; i < IO_STRIPES; ++i) {
    uint64_t stripe_offset = offset + (uint64_t)i * stripe_size;
    if (stripe_offset > (uint64_t)INT64_MAX) {
      stripe_errors[i] = EOVERFLOW;
      continue;
    }
    if (direct_io) {
      ssize_t n;
      do {
        n = pread(fd, (char *)buf + (size_t)i * stripe_size,
                  stripe_size, (off_t)stripe_offset);
      } while (n < 0 && errno == EINTR);
      if (n != (ssize_t)stripe_size) stripe_errors[i] = n < 0 ? errno : EIO;
      else stripe_bytes[i] = (size_t)n;
    } else if (pread_full_or_eof(fd, (char *)buf + (size_t)i * stripe_size,
                                 stripe_size, (off_t)stripe_offset,
                                 &stripe_bytes[i]) != 0) {
      stripe_errors[i] = errno ? errno : EIO;
    }
  }

  uint64_t total = 0;
  for (int i = 0; i < IO_STRIPES; ++i) {
    if (stripe_errors[i]) {
      errno = stripe_errors[i];
      return -1;
    }
    total += stripe_bytes[i];
  }
  *bytes_out = total;
  return 0;
}

/*
 * Read-ahead for the file path. A reader thread fills send slots ahead of the
 * network so disk/NVMe-oF reads overlap with RDMA sends instead of
 * alternating with them. There are `nslots` slots (window + read-ahead); the
 * slot of chunk i is reused for chunk i + nslots once chunk i has been both
 * send-completed and ACKed by the receiver.
 */
struct reader_ctx {
  int fd, direct_fd, verbose;
  char *base;
  uint32_t buf_size, nslots;
  uint64_t chunks, file_size;
  uint64_t *bytes;            /* per slot */
  uint64_t *slot_seq;         /* per slot: chunk+1 once read (atomic) */
  uint64_t next;              /* next chunk ticket (atomic) */
  uint64_t freed;             /* chunks whose slot may be reused (atomic) */
  int stop;                   /* atomic */
  int err;                    /* errno of a failed read (atomic), 0 = ok */
  uint64_t err_offset;
  double busy_seconds;        /* summed read time over workers (under lock) */
  uint64_t chunks_read;
  pthread_mutex_t lock;
};

/* One full-chunk pread (O_DIRECT when possible) by the calling thread. */
static int read_chunk(struct reader_ctx *rc, uint64_t chunk_seq, char *slot_buf,
                      uint64_t *bytes_out) {
  uint32_t buf_size = rc->buf_size;
  uint64_t offset = chunk_seq * (uint64_t)buf_size;
  uint64_t remaining = rc->file_size - offset;
  size_t want = remaining < buf_size ? (size_t)remaining : buf_size;
  size_t got = 0;
  int use_direct = rc->direct_fd >= 0 && want == buf_size;
  if (use_direct) {
    if (pread_full_or_eof(rc->direct_fd, slot_buf, want, (off_t)offset, &got) != 0 ||
        got != want) {
      int direct_error = errno;
      if (rc->verbose)
        fprintf(stderr, "rdsend: O_DIRECT chunk read failed (%s); retrying buffered\n",
                got != want ? "short read" : strerror(direct_error));
      use_direct = 0;
    }
  }
  if (!use_direct &&
      pread_full_or_eof(rc->fd, slot_buf, want, (off_t)offset, &got) != 0)
    return -1;
  /* The size was announced to the receiver: a short read means the file
   * shrank while it was being sent. UC-SR would send stale buffer contents
   * for the missing part, RC a short chunk; both are wrong. */
  if (got != want) {
    fprintf(stderr, "rdsend: the input file changed during the transfer (chunk %llu: read %zu of %zu bytes)\n",
            (unsigned long long)chunk_seq, got, want);
    errno = EIO;
    return -1;
  }
  *bytes_out = got;
  return 0;
}

/* Reader workers take chunk tickets in order; each reads one whole chunk. */
static void *reader_worker(void *arg) {
  struct reader_ctx *rc = arg;
  double busy = 0.0;
  uint64_t nread = 0;
  for (;;) {
    uint64_t i = __atomic_fetch_add(&rc->next, 1, __ATOMIC_ACQ_REL);
    if (i >= rc->chunks) break;
    while (i >= __atomic_load_n(&rc->freed, __ATOMIC_ACQUIRE) + rc->nslots) {
      if (__atomic_load_n(&rc->stop, __ATOMIC_ACQUIRE)) goto out;
      sched_yield();
    }
    if (__atomic_load_n(&rc->stop, __ATOMIC_ACQUIRE)) break;
    uint32_t slot = (uint32_t)(i % rc->nslots);
    uint64_t bytes = 0;
    double t0 = now_sec();
    if (read_chunk(rc, i, rc->base + (size_t)slot * rc->buf_size, &bytes) != 0) {
      rc->err_offset = i * (uint64_t)rc->buf_size;
      __atomic_store_n(&rc->err, errno ? errno : EIO, __ATOMIC_RELEASE);
      break;
    }
    busy += now_sec() - t0;
    nread++;
    rc->bytes[slot] = bytes;
    __atomic_store_n(&rc->slot_seq[slot], i + 1, __ATOMIC_RELEASE);
  }
out:
  pthread_mutex_lock(&rc->lock);
  rc->busy_seconds += busy;
  rc->chunks_read += nread;
  pthread_mutex_unlock(&rc->lock);
  return NULL;
}

#ifndef MADV_POPULATE_READ
#define MADV_POPULATE_READ 22
#endif

/* Zero-copy source preparation: worker threads fault the source mapping in
 * (and, for an ODP MR, prefetch the NIC translation) one chunk at a time. */
struct zc_prep {
  char *base;
  uint64_t size;
  uint32_t chunk;
  uint64_t next;              /* atomic ticket */
  struct ibv_pd *pd;
  struct ibv_mr *mr;          /* non-NULL: ODP MR to prefetch */
  int advise_ok;              /* atomic */
  int touch_fallback;         /* atomic */
};

static void *zc_prep_worker(void *arg) {
  struct zc_prep *z = arg;
  for (;;) {
    uint64_t i = __atomic_fetch_add(&z->next, 1, __ATOMIC_ACQ_REL);
    uint64_t off = i * (uint64_t)z->chunk;
    if (off >= z->size) return NULL;
    size_t len = z->size - off < z->chunk ? (size_t)(z->size - off) : z->chunk;
    char *addr = z->base + off;
    if (!__atomic_load_n(&z->touch_fallback, __ATOMIC_RELAXED) &&
        madvise(addr, len, MADV_POPULATE_READ) != 0 && errno == EINVAL)
      __atomic_store_n(&z->touch_fallback, 1, __ATOMIC_RELAXED);
    if (__atomic_load_n(&z->touch_fallback, __ATOMIC_RELAXED)) {
      volatile char sink = 0;
      for (size_t o = 0; o < len; o += 4096) sink += addr[o];
      (void)sink;
    }
    if (z->mr && __atomic_load_n(&z->advise_ok, __ATOMIC_RELAXED)) {
      struct ibv_sge sg = { .addr = (uintptr_t)addr, .length = (uint32_t)len,
                            .lkey = z->mr->lkey };
      if (ibv_advise_mr(z->pd, IBV_ADVISE_MR_ADVICE_PREFETCH,
                        IBV_ADVISE_MR_FLAG_FLUSH, &sg, 1) != 0)
        __atomic_store_n(&z->advise_ok, 0, __ATOMIC_RELAXED);
    }
  }
}

static double zc_prepare(struct zc_prep *z, int nthreads) {
  double t0 = now_sec();
  pthread_t th[64];
  int started = 0;
  for (int i = 0; i < nthreads && i < 64; ++i) {
    if (pthread_create(&th[i], NULL, zc_prep_worker, z) != 0) break;
    started++;
  }
  if (started == 0) zc_prep_worker(z);
  for (int i = 0; i < started; ++i) pthread_join(th[i], NULL);
  return now_sec() - t0;
}

/*
 * RDMA_QP_TIMEOUT: RC local ACK timeout exponent, 4.096 us * 2^N (1..30).
 * The default 14 (~67 ms) is fine on a LAN but shorter than a long-haul RTT,
 * which causes spurious retransmissions; use a value whose timeout is at
 * least ~2x the RTT (e.g. 17 = ~537 ms for a 115 ms RTT). Set it on both
 * sides; each side applies it to its own QP.
 */
static int qp_timeout_from_env(void) {
  const char *t = getenv("RDMA_QP_TIMEOUT");
  if (!t || !*t) return 14;
  char *end = NULL;
  long v = strtol(t, &end, 10);
  if (*end != '\0' || v < 1 || v > 30) return -1;
  return (int)v;
}

/*
 * Auto-configuration from the path RTT. The kernel's TCP RTT estimate for the
 * control connection (TCP_INFO) is used, so no extra protocol messages are
 * needed. RDMA_AUTO=0 disables it (fixed defaults).
 */
static double tcp_rtt_ms(int sock) {
  struct tcp_info ti;
  socklen_t len = sizeof(ti);
  memset(&ti, 0, sizeof(ti));
  if (getsockopt(sock, IPPROTO_TCP, TCP_INFO, &ti, &len) != 0) return -1.0;
  return ti.tcpi_rtt / 1000.0;   /* microseconds -> ms */
}

static int auto_enabled(void) {
  const char *a = getenv("RDMA_AUTO");
  return !(a && (strcmp(a, "0") == 0 || strcmp(a, "off") == 0));
}

/* Smallest exponent >= 14 whose ACK timeout (4.096 us * 2^N) is >= 2 x RTT. */
static int qp_timeout_for_rtt(double rtt_ms) {
  int n = 14;
  while (n < 30 && 4.096e-3 * (double)(1UL << n) < 2.0 * rtt_ms) n++;
  return n;
}

/* Explicit RDMA_QP_TIMEOUT wins; otherwise derived from the RTT (or 14). */
static int choose_qp_timeout(double rtt, int verbose) {
  int t = qp_timeout_from_env();
  if (t < 0) return -1;
  const char *env = getenv("RDMA_QP_TIMEOUT");
  const char *why = "default";
  if (env && *env) why = "RDMA_QP_TIMEOUT";
  else if (auto_enabled() && rtt >= 0) { t = qp_timeout_for_rtt(rtt); why = "auto: >= 2 x TCP RTT"; }
  if (verbose)
    fprintf(stderr, "QP ACK timeout: %d (%.1f ms; %s; TCP RTT %.3f ms)\n", t,
            4.096e-3 * (double)(1UL << t), why, rtt);
  return t;
}

/* Speed of the interface that owns the local address of `sock`, in Gb/s
 * (from /sys/class/net/<if>/speed); -1 if unknown (e.g. some VLAN devices). */
static double link_gbps_for_socket(int sock, char *ifname, size_t ifname_len) {
  struct sockaddr_in la;
  socklen_t ll = sizeof(la);
  if (getsockname(sock, (struct sockaddr *)&la, &ll) != 0) return -1.0;
  struct ifaddrs *ifs = NULL, *it;
  if (getifaddrs(&ifs) != 0) return -1.0;
  double gbps = -1.0;
  for (it = ifs; it; it = it->ifa_next) {
    if (!it->ifa_addr || it->ifa_addr->sa_family != AF_INET) continue;
    if (((struct sockaddr_in *)it->ifa_addr)->sin_addr.s_addr != la.sin_addr.s_addr) continue;
    snprintf(ifname, ifname_len, "%s", it->ifa_name);
    char path[256];
    snprintf(path, sizeof(path), "/sys/class/net/%s/speed", it->ifa_name);
    FILE *f = fopen(path, "r");
    long mbps = -1;
    if (f) { if (fscanf(f, "%ld", &mbps) != 1) mbps = -1; fclose(f); }
    if (mbps > 0) gbps = mbps / 1000.0;
    break;
  }
  freeifaddrs(ifs);
  return gbps;
}

/*
 * UC-SR send loop (RDMA_TRANSPORT=uc-sr). Every block goes out as one UC
 * RDMA WRITE with immediate (the block number) straight to its place in the
 * receiver's buffer; statuses come back on the UC control QP; lost blocks
 * are sent again from the same source (read slot or zero-copy mapping),
 * which is kept until the receiver has every block of its chunk. Pacing is a
 * token bucket at the rate chosen by the rate control (AIMD on our own loss
 * and on queueing delay), never above the ceiling.
 */
struct ucsr_tx_args {
  int verbose, zerocopy, adaptive;
  struct ibv_pd *pd;
  struct ibv_qp *dqp, *cqp;
  struct ibv_cq *dcq, *ccq;
  struct ibv_mr *mr, *src_mr;
  char *send_base, *src_map;
  struct reader_ctx *rc;        /* read slots (not zero-copy) */
  uint32_t nslots;              /* read slots */
  uint64_t file_size, chunks;
  uint32_t buf_size, block, ring_size;
  struct ucsr_info remote;
  char *ctrl;                   /* status receive buffers (registered: ctrl_mr) */
  struct ibv_mr *ctrl_mr;
  size_t ctrl_buf;
  double rtt_ms, ceiling_gbps, start_gbps;
  uint64_t status_ns;
};

static int ucsr_post_ctrl_recv(struct ucsr_tx_args *a, int i) {
  struct ibv_sge sge = { .addr = (uintptr_t)(a->ctrl + (size_t)i * a->ctrl_buf),
                         .length = (uint32_t)a->ctrl_buf, .lkey = a->ctrl_mr->lkey };
  struct ibv_recv_wr wr = { .wr_id = (uint64_t)i, .sg_list = &sge, .num_sge = 1 }, *bad;
  int rc = ibv_post_recv(a->cqp, &wr, &bad);
  if (rc) errno = rc;
  return rc ? -1 : 0;
}

static int ucsr_send(struct ucsr_tx_args *a) {
  uint64_t bpc = a->buf_size / a->block;
  uint64_t nblocks = (a->file_size + a->block - 1) / a->block;
  uint64_t nslots = ucsr_window_blocks(a->ring_size, a->buf_size, a->block);
  uint64_t rtt_ns = (uint64_t)(a->rtt_ms > 0 ? a->rtt_ms * 1e6 : 1e6);
  uint64_t interval = a->status_ns;
  struct sr_tx tx;
  if (sr_tx_init(&tx, nblocks, nslots, 2 * rtt_ns + 4 * interval)) {
    fprintf(stderr, "rdsend: out of memory\n");
    return -1;
  }
  tx.rx_limit = a->remote.limit;
  struct sr_rc rc;
  sr_rc_init(&rc, a->ceiling_gbps, 1, a->block, rtt_ns > 4 * interval ? rtt_ns : 4 * interval,
             1000000000ull + 4 * rtt_ns);
  sr_rc_start_at(&rc, a->start_gbps);
  if (a->verbose)
    fprintf(stderr, "UC-SR send: %llu blocks of %u KiB, window %llu blocks (%.0f MiB), "
            "rate %s %.1f Gb/s (start %.1f), status every %.1f ms, RTT %.2f ms\n",
            (unsigned long long)nblocks, a->block / 1024U, (unsigned long long)nslots,
            (double)nslots * a->block / 1048576.0, a->adaptive ? "adaptive, ceiling" : "fixed",
            a->ceiling_gbps, a->adaptive ? rc.rate_gbps : a->ceiling_gbps, interval / 1e6, a->rtt_ms);

  struct ibv_send_wr wr[UCSR_POST_BATCH], *bad;
  struct ibv_sge sge[UCSR_POST_BATCH];
  struct ibv_wc wc[64];
  uint64_t posted = 0, completed = 0, signaled = 0;
  uint64_t ready = 0;                       /* chunks read, in order */
  uint64_t freed = 0, free_target = 0, free_mark = 0;
  double tokens = 0, max_tokens = 64.0 * a->block;
  uint64_t t0 = ucsr_now_ns(), last_tok = t0, next_rto = t0 + interval;
  const char *trace_path = getenv("RDMA_UCSR_TRACE");
  if (a->adaptive && trace_path && *trace_path) {
    rc.trace = fopen(trace_path, "w");
    if (!rc.trace) fprintf(stderr, "rdsend: cannot open RDMA_UCSR_TRACE '%s': %s\n", trace_path, strerror(errno));
    sr_rc_trace_header(&rc, t0);
  }
  uint64_t next_report = t0 + 1000000000ull, last_report = t0;
  uint64_t watchdog = 20 * rtt_ns + 50 * interval;
  if (watchdog < 5000000000ull) watchdog = 5000000000ull;
  tx.last_status_ns = t0;
  struct sr_tx last = tx;
  int failed = 0;
  uint64_t bad_status = 0;
  /* time with nothing new to send because of the receiver's limit (its disk
   * or memory not ready), the window, or the source not read yet */
  enum { HELD_NONE, HELD_RX, HELD_WINDOW, HELD_SRC } held = HELD_NONE;
  uint64_t held_ns[4] = {0}, last_held[4] = {0}, last_loop = t0;

  while (tx.base < nblocks && !failed) {
    uint64_t now = ucsr_now_ns();
    held_ns[held] += now - last_loop;
    last_loop = now;
    /* statuses */
    int cn = ibv_poll_cq(a->ccq, 64, wc);
    if (cn < 0) { fprintf(stderr, "rdsend: ibv_poll_cq control failed\n"); failed = 1; break; }
    for (int i = 0; i < cn; i++) {
      if (wc[i].status != IBV_WC_SUCCESS) {
        fprintf(stderr, "rdsend: status receive failed: %s\n", ibv_wc_status_str(wc[i].status));
        failed = 1; break;
      }
      int idx = (int)wc[i].wr_id;
      struct sr_status *st = (struct sr_status *)(a->ctrl + (size_t)idx * a->ctrl_buf);
      if (sr_status_check(st, wc[i].byte_len, nslots, nblocks) == 0)
        sr_tx_on_status(&tx, st, now);
      else
        bad_status++;
      if (ucsr_post_ctrl_recv(a, idx)) {
        fprintf(stderr, "rdsend: re-posting status receive failed: %s\n", strerror(errno));
        failed = 1; break;
      }
    }
    if (failed) break;
    if (now - tx.last_status_ns > watchdog) {
      fprintf(stderr, "rdsend: no status from the receiver for %.1f s; giving up\n",
              (now - tx.last_status_ns) / 1e9);
      failed = 1; break;
    }
    /* send completions (every UCSR_SIG_EVERY-th write is signaled) */
    int n = ibv_poll_cq(a->dcq, 64, wc);
    if (n < 0) { fprintf(stderr, "rdsend: ibv_poll_cq data failed\n"); failed = 1; break; }
    for (int i = 0; i < n; i++) {
      if (wc[i].status != IBV_WC_SUCCESS) {
        fprintf(stderr, "rdsend: data write failed: %s\n", ibv_wc_status_str(wc[i].status));
        failed = 1; break;
      }
      completed = wc[i].wr_id;
    }
    if (failed) break;

    /* Read slots: new blocks only from chunks already read; a chunk's slot is
     * released once the receiver has all its blocks and every write posted
     * before that point has completed (none still reads from the slot). */
    if (!a->zerocopy) {
      while (ready < a->chunks &&
             __atomic_load_n(&a->rc->slot_seq[ready % a->nslots], __ATOMIC_ACQUIRE) == ready + 1)
        ready++;
      tx.src_limit = ready >= a->chunks ? nblocks : ready * bpc;
      uint64_t acked = tx.base >= nblocks ? a->chunks : tx.base / bpc;
      if (free_target > freed && completed >= free_mark) {
        freed = free_target;
        __atomic_store_n(&a->rc->freed, freed, __ATOMIC_RELEASE);
      }
      if (acked > free_target && free_target == freed) { free_target = acked; free_mark = posted; }
      int rerr = __atomic_load_n(&a->rc->err, __ATOMIC_ACQUIRE);
      if (rerr) {
        fprintf(stderr, "rdsend: file read failed at offset %llu: %s\n",
                (unsigned long long)a->rc->err_offset, strerror(rerr));
        failed = 1; break;
      }
    }

    if (now >= next_rto) {
      sr_tx_rto_scan(&tx, now);
      sr_tx_tail_probe(&tx, now, 3 * interval);
      next_rto = now + interval;
    }
    if (a->adaptive) sr_rc_tick(&rc, &tx, now);
    double rate = a->adaptive ? rc.rate_gbps : a->ceiling_gbps;
    tokens += (now - last_tok) * rate / 8;
    if (tokens > max_tokens) tokens = max_tokens;
    last_tok = now;

    int k = 0, idle = 0;
    while (k < UCSR_POST_BATCH && posted + k - completed < UCSR_SQ_DEPTH - UCSR_POST_BATCH &&
           tokens >= a->block) {
      uint64_t b = sr_tx_pick(&tx);
      if (b == UINT64_MAX) { idle = 1; break; }
      sr_tx_sent(&tx, b, now);
      uint64_t c = b / bpc, off = b * (uint64_t)a->block;
      uint32_t len = a->file_size - off < a->block ? (uint32_t)(a->file_size - off) : a->block;
      tokens -= a->block;
      char *src = a->zerocopy ? a->src_map + off
                              : a->send_base + (size_t)(c % a->nslots) * a->buf_size + (b % bpc) * a->block;
      uint64_t raddr = a->remote.ring_slots
          ? a->remote.addr + (c % a->remote.ring_slots) * (uint64_t)a->buf_size + (b % bpc) * a->block
          : a->remote.addr + off;
      sge[k] = (struct ibv_sge){ .addr = (uintptr_t)src, .length = len,
                                 .lkey = a->zerocopy ? a->src_mr->lkey : a->mr->lkey };
      memset(&wr[k], 0, sizeof(wr[k]));
      wr[k].wr_id = posted + k + 1;
      wr[k].sg_list = &sge[k];
      wr[k].num_sge = 1;
      wr[k].opcode = IBV_WR_RDMA_WRITE_WITH_IMM;
      wr[k].imm_data = htonl((uint32_t)b);
      wr[k].wr.rdma.remote_addr = raddr;
      wr[k].wr.rdma.rkey = a->remote.rkey;
      if ((posted + k + 1) % UCSR_SIG_EVERY == 0) {
        wr[k].send_flags = IBV_SEND_SIGNALED;
        signaled = posted + k + 1;
      }
      if (k) wr[k - 1].next = &wr[k];
      k++;
    }
    held = HELD_NONE;
    if (idle && tx.next < nblocks && tx.rq_head == tx.rq_tail) {
      if (tx.rx_limit && tx.next >= tx.rx_limit) held = HELD_RX;
      else if (tx.next >= tx.base + nslots) held = HELD_WINDOW;
      else if (tx.next >= tx.src_limit) held = HELD_SRC;
    }
    if (k) {
      /* Nothing more to send for now: signal the last write, so its
       * completion arrives and the read slots it used can be released (with
       * only every 16th write signaled, the reader could wait forever). */
      if (idle) { wr[k - 1].send_flags = IBV_SEND_SIGNALED; signaled = posted + k; }
      int prc = ibv_post_send(a->dqp, wr, &bad);
      if (prc) { fprintf(stderr, "rdsend: posting writes failed: %s\n", strerror(prc)); failed = 1; break; }
      posted += k;
    } else if (idle && signaled < posted && posted - completed < UCSR_SQ_DEPTH - 1) {
      /* Idle after an unsignaled write: a signaled zero-length write (no
       * immediate, nothing reaches the receiver's queue) flushes completions. */
      struct ibv_send_wr z;
      memset(&z, 0, sizeof(z));
      z.wr_id = posted + 1;
      z.opcode = IBV_WR_RDMA_WRITE;
      z.send_flags = IBV_SEND_SIGNALED;
      z.wr.rdma.remote_addr = a->remote.addr;
      z.wr.rdma.rkey = a->remote.rkey;
      int prc = ibv_post_send(a->dqp, &z, &bad);
      if (prc) { fprintf(stderr, "rdsend: posting a flush write failed: %s\n", strerror(prc)); failed = 1; break; }
      posted++;
      signaled = posted;
    }

    if (a->verbose && now >= next_report) {
      double dt = (now - last_report) / 1e9;
      uint64_t sent = (tx.tx_new + tx.tx_retx) - (last.tx_new + last.tx_retx);
      uint64_t lost = (tx.nack_retx + tx.rto_retx + tx.probe_retx) -
                      (last.nack_retx + last.rto_retx + last.probe_retx);
      fprintf(stderr, "Progress: %.2f GiB acknowledged; %.1f Gb/s goodput, %.1f Gb/s offered; "
              "lost %llu blocks (%.3f%%); rate %.1f Gb/s; delay %.1f-%.1f ms; "
              "held by receiver %.0f%%, window %.0f%%, source %.0f%%\n",
              (double)tx.base * a->block / 1073741824.0,
              (tx.base - last.base) * (double)a->block * 8 / dt / 1e9,
              sent * (double)a->block * 8 / dt / 1e9, (unsigned long long)lost,
              sent ? 100.0 * lost / sent : 0.0, rate,
              tx.delay_min_ns == UINT64_MAX ? 0.0 : tx.delay_min_ns / 1e6, tx.delay_max_ns / 1e6,
              (held_ns[HELD_RX] - last_held[HELD_RX]) / 1e7 / dt,
              (held_ns[HELD_WINDOW] - last_held[HELD_WINDOW]) / 1e7 / dt,
              (held_ns[HELD_SRC] - last_held[HELD_SRC]) / 1e7 / dt);
      memcpy(last_held, held_ns, sizeof(last_held));
      tx.delay_min_ns = UINT64_MAX;
      tx.delay_max_ns = 0;
      last = tx;
      last_report = now;
      next_report = now + 1000000000ull;
    }
  }
  if (a->verbose) {
    fprintf(stderr, "UC-SR send: %llu new + %llu retransmitted blocks (%llu by NACK, %llu by tail probe, "
            "%llu by timeout); delivered after 1/2/3/4+ transmissions: %llu / %llu / %llu / %llu\n",
            (unsigned long long)tx.tx_new, (unsigned long long)tx.tx_retx,
            (unsigned long long)tx.nack_retx, (unsigned long long)tx.probe_retx, (unsigned long long)tx.rto_retx,
            (unsigned long long)tx.retx_hist[0], (unsigned long long)tx.retx_hist[1],
            (unsigned long long)tx.retx_hist[2], (unsigned long long)tx.retx_hist[3]);
    double total_s = (ucsr_now_ns() - t0) / 1e9;
    fprintf(stderr, "UC-SR send: held with nothing new to send: by the receiver's limit %.2f s, "
            "by the window %.2f s, by the source %.2f s (of %.2f s)\n", held_ns[HELD_RX] / 1e9,
            held_ns[HELD_WINDOW] / 1e9, held_ns[HELD_SRC] / 1e9, total_s);
    if (bad_status || tx.rq_overflow)
      fprintf(stderr, "UC-SR send: %llu malformed statuses ignored, %llu retransmit queue overflows\n",
              (unsigned long long)bad_status, (unsigned long long)tx.rq_overflow);
    if (a->adaptive)
      fprintf(stderr, "UC-SR rate control: %llu epochs, %llu cuts (%llu queue drains), %llu increases; "
              "final rate %.1f Gb/s\n", (unsigned long long)rc.epochs, (unsigned long long)rc.decreases,
              (unsigned long long)rc.drains, (unsigned long long)rc.increases, rc.rate_gbps);
  }
  if (rc.trace) fclose(rc.trace);
  sr_tx_free(&tx);
  return failed ? -1 : 0;
}

int main(int argc, char *argv[]) {
  double _ts0 = now_sec();
  struct ibv_context *ctx = NULL;
  struct ibv_pd *pd = NULL;
  struct ibv_comp_channel *comp_chan = NULL;
  struct ibv_cq *cq = NULL;
  struct ibv_cq *evt_cq = NULL;
  struct ibv_mr *mr = NULL;
  struct ibv_qp *qp = NULL;
  struct ibv_sge sge, rsge;
  struct ibv_send_wr send_wr = {};
  struct ibv_send_wr *bad_send_wr;
  struct ibv_recv_wr recv_wr = {};
  struct ibv_recv_wr *bad_recv_wr;
  struct ibv_wc wc;
  void *cq_context;

  uint32_t *buf, *buf2, *tmp;

  uint32_t event_count = 0;
  struct timespec now, tmstart;
  double seconds;

  uint64_t total_bytes, buf_read_bytes;
  double transfer_start = 0.0, last_report_time = 0.0;
  uint64_t last_report_bytes = 0;
  int wr_id = 1, more_to_send = 1;
  size_t buf_len = 0;

  char *host, *ports;
  int port;
  char *key;
  uint32_t keylen;

  int verbose = 0;
  int argv_idx = 1;
  int zerocopy = 0;
  char *src_map = NULL;
  struct ibv_mr *src_mr = NULL;

  if (argc < 4) {
    usage();
    return 1;
  }

  if (strcmp(argv[argv_idx], "-v") == 0) {
    verbose++;
    argv_idx++;
  }

  host = argv[argv_idx++];
  ports = argv[argv_idx++];
  char *port_end = NULL;
  errno = 0;
  long parsed_port = strtol(ports, &port_end, 10);
  if (errno || ports[0] == '\0' || *port_end != '\0' ||
      parsed_port < 1 || parsed_port > 65535) {
    fprintf(stderr, "rdsend: invalid TCP port '%s' (expected 1..65535)\n", ports);
    usage();
    return EXIT_FAILURE;
  }
  port = (int)parsed_port;

  key = argv[argv_idx++];
  keylen = strlen(key);

  /* Sender decides buf_size and ring_size; these are sent to rdrecv before
   * RDMA setup so the receiver can allocate accordingly. */
  struct rdma_params params = {
      .buf_size  = 32 * 1024 * 1024,
      .ring_size = 4,
  };
  int buf_from_env = 0, ring_from_env = 0;
  const char *bs_env = getenv("RDMA_BUF_SIZE");
  if (bs_env) {
    char *end = NULL;
    errno = 0;
    long mb = strtol(bs_env, &end, 10);
    if (errno || bs_env[0] == '\0' || *end != '\0' ||
        mb < 1 || (unsigned long)mb > (UINT32_MAX - 4U) / (2U * 1024U * 1024U)) {
      fprintf(stderr, "rdsend: invalid RDMA_BUF_SIZE='%s' (expected 1..2047 MB)\n", bs_env);
      return EXIT_FAILURE;
    }
    params.buf_size = (uint32_t)mb * 1024U * 1024U;
    buf_from_env = 1;
  }
  const char *rs_env = getenv("RDMA_RING_SIZE");
  if (rs_env) {
    char *end = NULL;
    errno = 0;
    long ring = strtol(rs_env, &end, 10);
    if (errno || rs_env[0] == '\0' || *end != '\0' ||
        ring < 2 || ring > 256) {
      fprintf(stderr, "rdsend: invalid RDMA_RING_SIZE='%s' (expected integer 2..256)\n", rs_env);
      return EXIT_FAILURE;
    }
    params.ring_size = (uint32_t)ring;
    ring_from_env = 1;
  }

  int fd = STDIN_FILENO;
  int direct_fd = -1;
  if (argv_idx < argc) {
    fd = open(argv[argv_idx], O_RDONLY);
    if (fd < 0) {
      fprintf(stderr, "rdsend: cannot open input file '%s': %s\n",
              argv[argv_idx], strerror(errno));
      return EXIT_FAILURE;
    }
    struct stat st;
    if (fstat(fd, &st) == 0 && S_ISREG(st.st_mode)) {
      if (st.st_size < 0) {
        fprintf(stderr, "rdsend: input file has a negative size\n");
        close(fd);
        return EXIT_FAILURE;
      }
      params.file_size = (uint64_t)st.st_size;
      if (params.file_size > 0) {
        /*
         * RDSEND_ZEROCOPY = auto (default) | on | off. Zero-copy maps the
         * source file and registers it with the NIC, so chunks are sent
         * straight from the page cache with no read() copy. `auto` uses it
         * only for tmpfs/shmem sources, whose pages are already in RAM; a
         * disk file would be faulted in from one thread, which is slower
         * than the parallel O_DIRECT readers.
         */
        const char *zc_env = getenv("RDSEND_ZEROCOPY");
        struct statfs sfs;
        int src_tmpfs = fstatfs(fd, &sfs) == 0 && sfs.f_type == 0x01021994; /* TMPFS_MAGIC */
        if (!zc_env || !*zc_env || strcmp(zc_env, "auto") == 0) zerocopy = src_tmpfs;
        else if (strcmp(zc_env, "on") == 0 || strcmp(zc_env, "1") == 0) zerocopy = 1;
        else if (strcmp(zc_env, "off") == 0 || strcmp(zc_env, "0") == 0) zerocopy = 0;
        else {
          fprintf(stderr, "rdsend: RDSEND_ZEROCOPY must be auto, on or off\n");
          return EXIT_FAILURE;
        }
        direct_fd = open(argv[argv_idx], O_RDONLY | O_DIRECT);
        if (direct_fd < 0 && verbose)
          fprintf(stderr, "rdsend: O_DIRECT unavailable (%s); using buffered parallel reads\n",
                  strerror(errno));
      }
    } else if (fstat(fd, &st) < 0) {
      fprintf(stderr, "rdsend: fstat input file '%s' failed: %s\n",
              argv[argv_idx], strerror(errno));
      close(fd);
      return EXIT_FAILURE;
    }
  }

  /*
   * RDMA_TRANSPORT = rc (default) | uc-sr. uc-sr: UC writes of blocks with
   * selective repeat and rate control in software, for lossy long paths where
   * RC's go-back-N collapses. Regular files only.
   *   RDMA_UCSR_BLOCK_KB   block size (16; power of two, 4..1024)
   *   RDMA_UCSR_RATE_GBPS  rate ceiling (default: interface speed)
   *   RDMA_UCSR_TRACE      file: one CSV line per rate-control verdict
   *   RDMA_UCSR_START_GBPS starting rate (default: 70% of the ceiling, then
   *                        +25% per RTT until the first loss or queue)
   *   RDMA_UCSR_ADAPTIVE   1 (default): AIMD on own loss and queueing delay;
   *                        0: fixed rate at the ceiling
   *   RDMA_UCSR_STATUS_MS  receiver status interval (5)
   */
  int ucsr = 0, ucsr_adaptive = 1;
  double ucsr_rate = 0.0, ucsr_status_ms = 5.0, ucsr_start = 0.0;
  uint32_t ucsr_block = 16384;
  {
    const char *tr = getenv("RDMA_TRANSPORT");
    if (tr && *tr) {
      if (strcmp(tr, "uc-sr") == 0) ucsr = 1;
      else if (strcmp(tr, "rc") != 0) {
        fprintf(stderr, "rdsend: RDMA_TRANSPORT must be rc or uc-sr\n");
        return EXIT_FAILURE;
      }
    }
    if (ucsr && params.file_size == 0) {
      fprintf(stderr, "rdsend: RDMA_TRANSPORT=uc-sr needs a regular file; using rc for this stream\n");
      ucsr = 0;
    }
    const char *e;
    if ((e = getenv("RDMA_UCSR_BLOCK_KB")) && *e) ucsr_block = (uint32_t)strtoul(e, NULL, 10) * 1024U;
    if ((e = getenv("RDMA_UCSR_RATE_GBPS")) && *e) ucsr_rate = atof(e);
    if ((e = getenv("RDMA_UCSR_START_GBPS")) && *e) ucsr_start = atof(e);
    if ((e = getenv("RDMA_UCSR_ADAPTIVE")) && *e) ucsr_adaptive = strcmp(e, "0") != 0 && strcmp(e, "off") != 0;
    if ((e = getenv("RDMA_UCSR_STATUS_MS")) && *e) ucsr_status_ms = atof(e);
    if (ucsr && (ucsr_status_ms < 0.1 || ucsr_status_ms > 1000 || ucsr_rate < 0 || ucsr_start < 0)) {
      fprintf(stderr, "rdsend: invalid RDMA_UCSR_STATUS_MS, RDMA_UCSR_RATE_GBPS or RDMA_UCSR_START_GBPS\n");
      return EXIT_FAILURE;
    }
  }

  /* Connect TCP and send params to rdrecv before allocating buffers.
   * This lets rdrecv allocate the right size ring immediately. */
  struct sockaddr_in addr = {
      .sin_family = AF_INET,
      .sin_port = htons(port),
  };
  if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
    fprintf(stderr, "rdsend: target '%s' is not a numeric IPv4 address; use the receiver's IPv4 address\n", host);
    if (fd != STDIN_FILENO) close(fd);
    return EXIT_FAILURE;
  }

  int tcp_sock = -1;
  int retries = 0;
  int last_connect_errno = 0;
  while (tcp_sock < 0) {
    int candidate = socket(AF_INET, SOCK_STREAM, 0);
    if (candidate < 0) {
      fprintf(stderr, "rdsend: socket creation failed: %s\n", strerror(errno));
      if (fd != STDIN_FILENO) close(fd);
      return EXIT_FAILURE;
    }
    if (connect(candidate, (struct sockaddr *)&addr, sizeof(addr)) == 0) {
      tcp_sock = candidate;
      break;
    }
    last_connect_errno = errno;
    close(candidate);
    retries++;
    if (retries > 300) {
      fprintf(stderr, "rdsend: connection to %s:%d failed after %d attempts: %s\n",
              host, port, retries, strerror(last_connect_errno));
      if (fd != STDIN_FILENO) close(fd);
      return EXIT_FAILURE;
    }
    nanosleep((const struct timespec[]){{0, 10000000L}}, NULL);
  }

  /*
   * Window auto-configuration: buf_size x ring_size >= 1.5 x BDP, where
   * BDP = link rate x TCP RTT. Explicit RDMA_BUF_SIZE / RDMA_RING_SIZE win.
   * RDMA_LINK_GBPS overrides the link rate (default: interface speed, or 100).
   */
  {
    double rtt = tcp_rtt_ms(tcp_sock);
    char ifname[64] = "?";
    double gbps = link_gbps_for_socket(tcp_sock, ifname, sizeof(ifname));
    const char *lg = getenv("RDMA_LINK_GBPS");
    const char *rate_src = "interface speed";
    if (lg && *lg && atof(lg) > 0) { gbps = atof(lg); rate_src = "RDMA_LINK_GBPS"; }
    else if (gbps <= 0) { gbps = 100.0; rate_src = "assumed; set RDMA_LINK_GBPS"; }
    double bdp = rtt > 0 ? gbps * 1e9 / 8.0 * rtt / 1000.0 : 0.0;
    if (ucsr_rate <= 0) ucsr_rate = gbps;
    /* uc-sr: a lost block holds the window for about one RTT while it is
     * resent, so it needs 2-3 x BDP to keep sending meanwhile (international
     * loop, 233 ms: 0.9 x BDP gave 59.8 Gb/s, 2.6 x BDP 75.3). */
    double target = (ucsr ? 3.0 : 1.5) * bdp;
    const double MiB = 1024.0 * 1024.0;
    const char *how = "defaults (RDMA_AUTO=0)";
    if (auto_enabled() && !buf_from_env && !ring_from_env) {
      if (target <= 256.0 * MiB) {
        params.buf_size = 4U * 1024U * 1024U;
        params.ring_size = 64;
      } else if (ucsr && target > 224.0 * 16.0 * MiB) {
        params.buf_size = 32U * 1024U * 1024U;      /* up to 8 GiB */
        double r = target / (32.0 * MiB);
        params.ring_size = r > 255.0 ? 256U : (uint32_t)r + 1U;
      } else {
        params.buf_size = 16U * 1024U * 1024U;
        double r = target / (16.0 * MiB);
        params.ring_size = r > 224.0 ? 224U : (uint32_t)r + 1U;
      }
      how = "auto";
    } else if (auto_enabled() && buf_from_env && !ring_from_env) {
      double r = (target > 256.0 * MiB ? target : 256.0 * MiB) / params.buf_size;
      params.ring_size = r > 256.0 ? 256U : (r < 2.0 ? 2U : (uint32_t)r + 1U);
      if (params.ring_size > 256U) params.ring_size = 256U;
      how = "auto ring for RDMA_BUF_SIZE";
    } else if (auto_enabled() && !buf_from_env && ring_from_env) {
      double b = (target > 256.0 * MiB ? target : 256.0 * MiB) / params.ring_size / MiB;
      uint32_t mb = b < 1.0 ? 1U : (uint32_t)b + 1U;
      if (mb > 2047U) mb = 2047U;
      params.buf_size = mb * 1024U * 1024U;
      how = "auto chunk size for RDMA_RING_SIZE";
    } else if (buf_from_env && ring_from_env) {
      how = "RDMA_BUF_SIZE x RDMA_RING_SIZE";
    }
    double window = (double)params.buf_size * params.ring_size;
    if (verbose) {
      fprintf(stderr, "Path: TCP RTT %.3f ms, link %.0f Gb/s (%s, %s), BDP %.1f MB\n",
              rtt, gbps, ifname, rate_src, bdp / 1e6);
      fprintf(stderr, "Window: %u MiB x %u = %.0f MiB (%s)\n",
              params.buf_size / (1024U * 1024U), params.ring_size, window / MiB, how);
    }
    if (rtt > 0 && window < bdp)
      fprintf(stderr, "rdsend: warning: window %.0f MiB is smaller than the BDP (%.0f MiB); "
              "throughput is capped near %.1f Gb/s\n",
              window / MiB, bdp / MiB, window * 8.0 / (rtt / 1000.0) / 1e9);
  }
  uint32_t buf_size = params.buf_size;
  if (ucsr) {
    if (!ucsr_block_ok(ucsr_block, buf_size)) {
      fprintf(stderr, "rdsend: RDMA_UCSR_BLOCK_KB must be a power of two from 4 to 1024 "
              "that divides the chunk size (%u KiB)\n", buf_size / 1024U);
      return EXIT_FAILURE;
    }
    params.transport = TRANSPORT_UC_SR;
    params.block = ucsr_block;
    params.status_us = (uint32_t)(ucsr_status_ms * 1000.0);
    if (verbose)
      fprintf(stderr, "Transport: UC-SR (%u KiB blocks, rate %s %.1f Gb/s, status every %.1f ms)\n",
              ucsr_block / 1024U, ucsr_adaptive ? "adaptive up to" : "fixed at", ucsr_rate, ucsr_status_ms);
  }

  int params_sent = write_full(tcp_sock, &params, sizeof(params));
  if (params_sent != 0) {
    fprintf(stderr, "rdsend: failed to send transfer parameters: %s\n", strerror(errno));
    close(tcp_sock);
    if (fd != STDIN_FILENO) close(fd);
    return EXIT_FAILURE;
  }

  /*
   * Send slots: the in-flight window (ring_size) plus RDSEND_READ_AHEAD
   * read-ahead slots (default ring_size) for regular files, followed by one
   * 4-byte ACK receive area per window slot.
   */
  /* Default read-ahead: ring_size slots, capped at 256 MiB of extra memory. */
  uint32_t read_ahead = params.ring_size;
  uint32_t ra_cap = (uint32_t)((256ULL * 1024 * 1024) / buf_size);
  if (ra_cap < 2) ra_cap = 2;
  if (read_ahead > ra_cap) read_ahead = ra_cap;
  const char *ra_env = getenv("RDSEND_READ_AHEAD");
  if (ra_env && *ra_env) {
    char *end = NULL;
    long ra = strtol(ra_env, &end, 10);
    if (*end != '\0' || ra < 0 || ra > 64) {
      fprintf(stderr, "rdsend: invalid RDSEND_READ_AHEAD='%s' (expected 0..64)\n", ra_env);
      return EXIT_FAILURE;
    }
    read_ahead = (uint32_t)ra;
  }
  uint32_t nslots = params.ring_size + (params.file_size > 0 && !zerocopy ? read_ahead : 0);
  /* uc-sr with a zero-copy source sends straight from the mapping: the send
   * buffer only carries the key and the sentinel (its window can be 8 GiB). */
  if (ucsr && zerocopy) nslots = 1;
  buf_len = (size_t)buf_size * nslots + params.ring_size * 4U;
  /* the send buffer is pinned: it must fit (see host_mem.h) */
  if (host_memory_check("rdsend", "the send buffer", buf_len) != 0) return EXIT_FAILURE;
  buf = mmap(NULL, buf_len, PROT_READ | PROT_WRITE,
             MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (buf == MAP_FAILED) { fprintf(stderr, "rdsend: mmap of %zu-byte send buffer failed: %s\n", buf_len, strerror(errno)); return 113; }
  madvise(buf, buf_len, MADV_HUGEPAGE);
  memset(buf, 0, buf_len);  /* prefault before ibv_reg_mr */
  buf2 = (uint32_t *)(((char *)buf) + buf_size);

  // Find RDMA device for target
  uint8_t port_num;
  int gid_idx;
  union ibv_gid local_gid;
  TS("RDMA device discovery start");
  ctx = find_rdma_device(host, &port_num, &gid_idx, &local_gid, verbose);
  TS("RDMA device discovery done");
  if (!ctx) {
    fprintf(stderr, "rdsend: no active RoCEv2 GID matches the interface used to reach %s; check link state, IP assignment, and GID table\n", host);
    return 101;
  }

  pd = ibv_alloc_pd(ctx);
  if (!pd) { fprintf(stderr, "rdsend: ibv_alloc_pd failed: %s\n", strerror(errno)); return 109; }

  comp_chan = ibv_create_comp_channel(ctx);
  if (!comp_chan) { fprintf(stderr, "rdsend: ibv_create_comp_channel failed: %s\n", strerror(errno)); return 110; }

  cq = ibv_create_cq(ctx, (int)(2 * params.ring_size + 8), NULL, comp_chan, 0);
  if (!cq) { fprintf(stderr, "rdsend: ibv_create_cq failed: %s\n", strerror(errno)); return 111; }

  if (ibv_req_notify_cq(cq, 0)) { fprintf(stderr, "rdsend: ibv_req_notify_cq failed: %s\n", strerror(errno)); return 112; }

  mr = ibv_reg_mr(pd, buf, buf_len, IBV_ACCESS_LOCAL_WRITE);
  if (!mr) { fprintf(stderr, "rdsend: ibv_reg_mr failed for %zu-byte buffer: %s; check RLIMIT_MEMLOCK and pinned-memory limits\n", buf_len, strerror(errno)); return 99; }

  if (zerocopy) {
    /*
     * RDSEND_ZEROCOPY_MR = odp (default) | pinned.
     *   odp:    registration is immediate; worker threads fault the source in
     *           and prefetch the NIC translation (ibv_advise_mr).
     *   pinned: worker threads fault the source in, then the whole file is
     *           pinned. Pinning 10 GiB can stall when the NUMA node is short
     *           of memory, so it is opt-in.
     * RDSEND_ZEROCOPY_THREADS = preparation threads (default 8).
     */
    const char *zm = getenv("RDSEND_ZEROCOPY_MR");
    int want_pinned = zm && strcmp(zm, "pinned") == 0;
    if (zm && *zm && !want_pinned && strcmp(zm, "odp") != 0) {
      fprintf(stderr, "rdsend: RDSEND_ZEROCOPY_MR must be odp or pinned\n");
      return EXIT_FAILURE;
    }
    int zthreads = 8;
    const char *zt = getenv("RDSEND_ZEROCOPY_THREADS");
    if (zt && *zt) zthreads = atoi(zt);
    if (zthreads < 1) zthreads = 1;
    if (zthreads > 64) zthreads = 64;

    TS("zero-copy mmap start");
    src_map = mmap(NULL, (size_t)params.file_size, PROT_READ, MAP_SHARED, fd, 0);
    if (src_map == MAP_FAILED) src_map = NULL;
    TS("zero-copy mmap done");
    struct zc_prep z = { .base = src_map, .size = params.file_size, .chunk = buf_size,
                         .pd = pd, .advise_ok = 1 };
    double prep_s = 0.0, reg_s = 0.0;
    if (src_map && want_pinned) {
      TS("zero-copy populate start");
      prep_s = zc_prepare(&z, zthreads);
      TS("zero-copy populate done; pin start");
      double r0 = now_sec();
      src_mr = ibv_reg_mr(pd, src_map, (size_t)params.file_size, 0);
      reg_s = now_sec() - r0;
      TS("zero-copy pin done");
    } else if (src_map) {
      TS("zero-copy ODP register start");
      double r0 = now_sec();
      src_mr = ibv_reg_mr(pd, src_map, (size_t)params.file_size, IBV_ACCESS_ON_DEMAND);
      reg_s = now_sec() - r0;
      TS("zero-copy ODP register done; prefetch start");
      if (src_mr) {
        z.mr = src_mr;
        prep_s = zc_prepare(&z, zthreads);
      }
      TS("zero-copy prefetch done");
    }
    if (!src_mr && ucsr) {
      fprintf(stderr, "rdsend: zero-copy registration of the source failed (%s); "
              "rerun with RDSEND_ZEROCOPY=off\n", strerror(errno));
      return EXIT_FAILURE;
    }
    if (!src_mr) {
      fprintf(stderr, "rdsend: zero-copy registration of the source failed (%s); "
              "using reader threads\n", strerror(errno));
      if (src_map) munmap(src_map, (size_t)params.file_size);
      src_map = NULL;
      zerocopy = 0;
    } else if (verbose) {
      fprintf(stderr, "Zero-copy source: %.2f GiB, %s MR; populate%s %.3f s (%d threads), "
              "register %.3f s%s%s\n",
              (double)params.file_size / (1024.0 * 1024.0 * 1024.0),
              want_pinned ? "pinned" : "ODP", want_pinned ? "" : " + prefetch",
              prep_s, zthreads, reg_s,
              z.touch_fallback ? " [touch fallback]" : "",
              !want_pinned && !z.advise_ok ? " [no ibv_advise_mr]" : "");
    }
  }

  struct ibv_qp_init_attr qp_init = {
      .send_cq = cq,
      .recv_cq = cq,
      .qp_type = IBV_QPT_RC,
      .cap = {.max_send_wr = params.ring_size + 2,
              .max_send_sge = 1,
              .max_recv_wr = params.ring_size + 2,
              .max_recv_sge = 1},
  };
  qp = ibv_create_qp(pd, &qp_init);
  if (!qp) { fprintf(stderr, "rdsend: ibv_create_qp failed: %s\n", strerror(errno)); return 114; }

  // Move QP to INIT
  struct ibv_qp_attr init_attr = {
      .qp_state = IBV_QPS_INIT,
      .pkey_index = 0,
      .port_num = port_num,
      .qp_access_flags = 0,
  };
  if (ibv_modify_qp(qp, &init_attr,
                    IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT |
                        IBV_QP_ACCESS_FLAGS)) {
    fprintf(stderr, "rdsend: failed to move QP to INIT: %s\n", strerror(errno));
    return 115;
  }

  /* UC-SR: data and control UC QPs on their own (busy-polled) CQs, and the
   * status receive buffers. */
  struct ibv_cq *ucsr_dcq = NULL, *ucsr_ccq = NULL;
  struct ibv_qp *ucsr_dqp = NULL, *ucsr_cqp = NULL;
  struct ibv_mr *ucsr_cmr = NULL;
  char *ucsr_ctrl = NULL;
  size_t ucsr_cbuf = 0;
  if (ucsr) {
    uint64_t ns = ucsr_window_blocks(params.ring_size, buf_size, ucsr_block);
    ucsr_cbuf = (sr_status_max(ns) + 63) & ~(size_t)63;
    size_t clen = (ucsr_cbuf * UCSR_CTRL_RECV_BUFS + 4095) & ~(size_t)4095;
    ucsr_ctrl = aligned_alloc(4096, clen);
    if (ucsr_ctrl) ucsr_cmr = ibv_reg_mr(pd, ucsr_ctrl, clen, IBV_ACCESS_LOCAL_WRITE);
    ucsr_dcq = ibv_create_cq(ctx, UCSR_SQ_DEPTH, NULL, NULL, 0);
    ucsr_ccq = ibv_create_cq(ctx, 256, NULL, NULL, 0);
    if (ucsr_dcq && ucsr_ccq) {
      ucsr_dqp = ucsr_create_uc_qp(pd, ucsr_dcq, UCSR_SQ_DEPTH, 1);
      ucsr_cqp = ucsr_create_uc_qp(pd, ucsr_ccq, 1, UCSR_CTRL_RECV_BUFS);
    }
    if (!ucsr_cmr || !ucsr_dqp || !ucsr_cqp ||
        ucsr_to_init(ucsr_dqp, port_num, 0) || ucsr_to_init(ucsr_cqp, port_num, 0)) {
      fprintf(stderr, "rdsend: UC-SR setup failed: %s\n", strerror(errno));
      return EXIT_FAILURE;
    }
    for (int i = 0; i < UCSR_CTRL_RECV_BUFS; i++) {
      struct ibv_sge cs = { .addr = (uintptr_t)(ucsr_ctrl + (size_t)i * ucsr_cbuf),
                            .length = (uint32_t)ucsr_cbuf, .lkey = ucsr_cmr->lkey };
      struct ibv_recv_wr cw = { .wr_id = (uint64_t)i, .sg_list = &cs, .num_sge = 1 }, *cb;
      if (ibv_post_recv(ucsr_cqp, &cw, &cb)) {
        fprintf(stderr, "rdsend: posting status receives failed\n");
        return EXIT_FAILURE;
      }
    }
  }

  /* Exchange QP info over the same TCP connection */
  uint32_t local_psn = (uint32_t)(lrand48() & 0xFFFFFF);
  struct qp_info local_info = {
      .qpn = qp->qp_num,
      .psn = local_psn,
      .gid = local_gid,
  };
  struct qp_info remote_info;

  // rdrecv sends first, then waits for ours
  int n = read_full(tcp_sock, &remote_info, sizeof(remote_info));
  if (n != 0) {
    fprintf(stderr, "rdsend: TCP QP handshake read failed: %s\n", errno ? strerror(errno) : "peer closed connection before sending the full structure");
    return 116;
  }
  n = write_full(tcp_sock, &local_info, sizeof(local_info));
  if (n != 0) {
    fprintf(stderr, "rdsend: TCP QP handshake write failed: %s\n", strerror(errno));
    return 117;
  }
  /* The receiver may take a smaller window than asked (its disk is the
   * bottleneck; see RDRECV_RING): keep no more than that in flight. */
  if (params.file_size > 0 && remote_info.window >= 2 && remote_info.window < params.ring_size) {
    if (verbose)
      fprintf(stderr, "Window: the receiver takes %u chunks (%.0f MiB) instead of %u: "
              "its disk is the bottleneck\n", remote_info.window,
              (double)remote_info.window * buf_size / 1048576.0, params.ring_size);
    params.ring_size = remote_info.window;
  }
  /* Read the RTT while the control socket is still open (more samples now). */
  double ctrl_rtt_ms = tcp_rtt_ms(tcp_sock);
  struct ucsr_info ucsr_remote = {0};
  if (ucsr) {
    struct ucsr_info li = {
      .data_qpn = ucsr_dqp->qp_num, .ctl_qpn = ucsr_cqp->qp_num,
      .data_psn = (uint32_t)(lrand48() & 0xFFFFFF), .ctl_psn = (uint32_t)(lrand48() & 0xFFFFFF),
    };
    if (read_full(tcp_sock, &ucsr_remote, sizeof(ucsr_remote)) || write_full(tcp_sock, &li, sizeof(li))) {
      fprintf(stderr, "rdsend: UC-SR handshake failed\n");
      return EXIT_FAILURE;
    }
    int r1 = ucsr_to_rts(ucsr_dqp, port_num, gid_idx, &remote_info.gid, ucsr_remote.data_qpn,
                         ucsr_remote.data_psn, li.data_psn);
    int r2 = ucsr_to_rts(ucsr_cqp, port_num, gid_idx, &remote_info.gid, ucsr_remote.ctl_qpn,
                         ucsr_remote.ctl_psn, li.ctl_psn);
    if (r1 || r2) {
      fprintf(stderr, "rdsend: UC-SR QPs to RTS failed: %s\n", strerror(r1 ? r1 : r2));
      return EXIT_FAILURE;
    }
  }
  close(tcp_sock);

  // Move QP to RTR
  struct ibv_qp_attr rtr_attr = {
      .qp_state = IBV_QPS_RTR,
      .path_mtu = IBV_MTU_4096,
      .dest_qp_num = remote_info.qpn,
      .rq_psn = remote_info.psn,
      .max_dest_rd_atomic = 1,
      .min_rnr_timer = 12,
      .ah_attr =
          {
              .is_global = 1,
              .grh =
                  {
                      .dgid = remote_info.gid,
                      .sgid_index = gid_idx,
                      .hop_limit = 64,
                  },
              .sl = 0,
              .port_num = port_num,
          },
  };
  if (ibv_modify_qp(qp, &rtr_attr,
                    IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU |
                        IBV_QP_DEST_QPN | IBV_QP_RQ_PSN |
                        IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER)) {
    fprintf(stderr, "rdsend: failed to move QP to RTR: %s (check GID, port, and MTU)\n", strerror(errno));
    return 118;
  }

  // Move QP to RTS
  int qp_timeout = choose_qp_timeout(ctrl_rtt_ms, verbose);
  if (qp_timeout < 0) {
    fprintf(stderr, "rdsend: invalid RDMA_QP_TIMEOUT (expected integer 1..30)\n");
    return EXIT_FAILURE;
  }
  struct ibv_qp_attr rts_attr = {
      .qp_state = IBV_QPS_RTS,
      .timeout = (uint8_t)qp_timeout,
      .retry_cnt = 7,
      .rnr_retry = 7,
      .sq_psn = local_psn,
      .max_rd_atomic = 1,
  };
  if (ibv_modify_qp(qp, &rts_attr,
                    IBV_QP_STATE | IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT |
                        IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN |
                        IBV_QP_MAX_QP_RD_ATOMIC)) {
    fprintf(stderr, "rdsend: failed to move QP to RTS: %s\n", strerror(errno));
    return 119;
  }

  /* Prepost recv for ACK */
  rsge.addr = (uintptr_t)(((char *)buf) + 2 * buf_size);
  rsge.length = 4;
  rsge.lkey = mr->lkey;

  recv_wr.wr_id = 0;
  recv_wr.sg_list = &rsge;
  recv_wr.num_sge = 1;

  /*
   * Stream path: the key travels in the first message together with the
   * pipeline, so the clock starts here. The zero-copy path restarts the clock
   * after the key ACK, which is the same event at which rdrecv starts timing.
   */
  clock_gettime(CLOCK_MONOTONIC, &tmstart);
  TS("transfer start");
  transfer_start = now_sec();
  last_report_time = transfer_start;
  last_report_bytes = 0;
  total_bytes = 0;

  memcpy((void *)buf, key, keylen + 1);
  buf_read_bytes = keylen + 1;
  total_bytes = 0;
  more_to_send = 1;

  if (params.file_size > 0) {
    const uint32_t window = params.ring_size;
    if (verbose) fprintf(stderr, "RDMA pipeline depth: %u chunks (%u MiB each)\n",
                         window, buf_size / (1024U * 1024U));
    char *send_base = (char *)buf;
    char *ack_base = send_base + (size_t)nslots * buf_size;
    uint64_t chunks = params.file_size / buf_size +
                      ((params.file_size % buf_size) != 0);

    /* Send and acknowledge the authentication key before opening the data window. */
    struct ibv_sge ack_sge = { .addr=(uintptr_t)ack_base, .length=4, .lkey=mr->lkey };
    struct ibv_recv_wr ack_recv = { .wr_id=0, .sg_list=&ack_sge, .num_sge=1 };
    if (ibv_post_recv(qp, &ack_recv, &bad_recv_wr)) {
      fprintf(stderr, "rdsend: failed to post key ACK receive: %s\n", strerror(errno));
      return EXIT_FAILURE;
    }
    sge.addr = (uintptr_t)send_base;
    sge.length = keylen + 1;
    sge.lkey = mr->lkey;
    send_wr.wr_id = 1;
    send_wr.opcode = IBV_WR_SEND;
    send_wr.send_flags = IBV_SEND_SIGNALED;
    send_wr.sg_list = &sge;
    send_wr.num_sge = 1;
    if (ibv_post_send(qp, &send_wr, &bad_send_wr)) {
      fprintf(stderr, "rdsend: failed to send authentication key: %s\n", strerror(errno));
      return EXIT_FAILURE;
    }
    int key_send_done = 0, key_ack_done = 0;
    while (!key_send_done || !key_ack_done) {
      /* UC-SR: the receiver ACKs the key at once; RC keeps waiting (its
       * receiver first prefaults its window). */
      if (ucsr_wait_cq(cq, comp_chan, &wc, &event_count, ucsr ? 120000 : -1) != 0) {
        fprintf(stderr, "rdsend: waiting for the key ACK failed: %s\n",
                errno == ETIMEDOUT ? "no answer from the receiver for 120 s" : strerror(errno));
        return EXIT_FAILURE;
      }
      if (wc.status != IBV_WC_SUCCESS) {
        fprintf(stderr, "rdsend: key completion failed: %s\n", ibv_wc_status_str(wc.status));
        return EXIT_FAILURE;
      }
      if (wc.opcode == IBV_WC_RECV) key_ack_done = 1;
      else if (wc.opcode == IBV_WC_SEND) key_send_done = 1;
    }
    /* Receiver is authenticated and its first receive window is posted. */
    clock_gettime(CLOCK_MONOTONIC, &tmstart);
    TS("transfer start (key ACK received)");
    transfer_start = now_sec();
    last_report_time = transfer_start;

    /*
     * Sliding window: chunk k is posted as soon as it has been read and
     * fewer than `window` chunks are unacknowledged (the receiver has one
     * posted receive per window slot and re-posts before each ACK). The CQ
     * is busy-polled so a newly read chunk is posted without waiting for the
     * next completion event.
     */
    struct reader_ctx rc = {
      .fd = fd, .direct_fd = direct_fd, .verbose = verbose,
      .base = send_base, .buf_size = buf_size, .nslots = nslots,
      .chunks = chunks, .file_size = params.file_size,
      .lock = PTHREAD_MUTEX_INITIALIZER,
    };
    rc.bytes = calloc(nslots, sizeof(*rc.bytes));
    rc.slot_seq = calloc(nslots, sizeof(*rc.slot_seq));
    if (!rc.bytes || !rc.slot_seq) { fprintf(stderr, "rdsend: out of memory\n"); return EXIT_FAILURE; }
    /* RDSEND_READ_THREADS: parallel whole-chunk readers (default 8). */
    int nreaders = 8;
    const char *rt_env = getenv("RDSEND_READ_THREADS");
    if (rt_env && *rt_env) nreaders = atoi(rt_env);
    if (nreaders < 1) nreaders = 1;
    if (nreaders > 64) nreaders = 64;
    if ((uint32_t)nreaders > nslots) nreaders = (int)nslots;
    pthread_t readers[64];
    int nstarted = 0;
    for (int i = 0; !zerocopy && i < nreaders; ++i) {
      if (pthread_create(&readers[i], NULL, reader_worker, &rc) != 0) break;
      nstarted++;
    }
    if (!zerocopy && nstarted == 0) {
      fprintf(stderr, "rdsend: failed to start reader threads\n");
      return EXIT_FAILURE;
    }
    if (zerocopy && verbose)
      fprintf(stderr, "Zero-copy send: chunks go straight from the source mapping, no reader threads\n");
    else if (verbose)
      fprintf(stderr, "Read-ahead: %u slots (%u MiB) beyond the %u-chunk window, %d reader threads\n",
              nslots - window, (nslots - window) * (buf_size / (1024U * 1024U)),
              window, nstarted);

    total_bytes = 0;
    uint64_t posted = 0, sends_done = 0, acks_done = 0;
    double read_stall = 0.0, stall_start = 0.0;
    int failed = 0;
    if (ucsr) {
      struct ucsr_tx_args ua = {
        .verbose = verbose, .zerocopy = zerocopy, .adaptive = ucsr_adaptive, .pd = pd,
        .dqp = ucsr_dqp, .cqp = ucsr_cqp, .dcq = ucsr_dcq, .ccq = ucsr_ccq,
        .mr = mr, .src_mr = src_mr, .send_base = send_base, .src_map = src_map, .rc = &rc,
        .nslots = nslots, .file_size = params.file_size, .chunks = chunks,
        .buf_size = buf_size, .block = ucsr_block, .ring_size = params.ring_size,
        .remote = ucsr_remote, .ctrl = ucsr_ctrl, .ctrl_mr = ucsr_cmr, .ctrl_buf = ucsr_cbuf,
        .rtt_ms = ctrl_rtt_ms, .ceiling_gbps = ucsr_rate, .start_gbps = ucsr_start,
        .status_ns = (uint64_t)params.status_us * 1000ull,
      };
      failed = ucsr_send(&ua) != 0;
      if (!failed) total_bytes = params.file_size;
    } else
    while (acks_done < chunks || sends_done < chunks) {
      /* Post every chunk that is read and fits in the window. */
      while (posted < chunks && posted - acks_done < window &&
             (zerocopy ||
              __atomic_load_n(&rc.slot_seq[posted % nslots], __ATOMIC_ACQUIRE) == posted + 1)) {
        uint32_t slot = (uint32_t)(posted % nslots);
        uint64_t zc_off = posted * (uint64_t)buf_size;
        uint64_t bytes = zerocopy ?
            (params.file_size - zc_off < buf_size ? params.file_size - zc_off : buf_size) :
            rc.bytes[slot];
        ack_sge.addr = (uintptr_t)(ack_base + (size_t)(posted % window) * 4U);
        ack_sge.length = 4;
        ack_recv.wr_id = posted;
        if (ibv_post_recv(qp, &ack_recv, &bad_recv_wr)) {
          fprintf(stderr, "rdsend: failed to post ACK receive for chunk %llu: %s\n",
                  (unsigned long long)posted, strerror(errno));
          failed = 1; break;
        }
        sge.addr = zerocopy ? (uintptr_t)(src_map + zc_off)
                            : (uintptr_t)(send_base + (size_t)slot * buf_size);
        sge.length = (uint32_t)bytes;
        sge.lkey = zerocopy ? src_mr->lkey : mr->lkey;
        send_wr.wr_id = posted + 2;
        send_wr.opcode = IBV_WR_SEND;
        send_wr.send_flags = IBV_SEND_SIGNALED;
        send_wr.sg_list = &sge;
        send_wr.num_sge = 1;
        if (ibv_post_send(qp, &send_wr, &bad_send_wr)) {
          fprintf(stderr, "rdsend: failed to post data chunk %llu: %s\n",
                  (unsigned long long)posted, strerror(errno));
          failed = 1; break;
        }
        total_bytes += bytes;
        posted++;
      }
      if (failed) break;

      /* Window has room but the next chunk is not read yet: disk-bound. */
      int starved = !zerocopy && posted < chunks && posted - acks_done < window &&
                    __atomic_load_n(&rc.slot_seq[posted % nslots], __ATOMIC_ACQUIRE) != posted + 1;
      if (starved && stall_start == 0.0) stall_start = now_sec();
      else if (!starved && stall_start != 0.0) {
        read_stall += now_sec() - stall_start;
        stall_start = 0.0;
      }
      int rerr = __atomic_load_n(&rc.err, __ATOMIC_ACQUIRE);
      if (rerr) {
        fprintf(stderr, "rdsend: file read failed at offset %llu: %s\n",
                (unsigned long long)rc.err_offset, strerror(rerr));
        failed = 1; break;
      }

      int n = ibv_poll_cq(cq, 1, &wc);
      if (n < 0) {
        fprintf(stderr, "rdsend: ibv_poll_cq failed\n");
        failed = 1; break;
      }
      if (n == 0) {
        if (starved || posted == acks_done) sched_yield();
        continue;
      }
      if (wc.status != IBV_WC_SUCCESS) {
        fprintf(stderr, "rdsend: pipeline completion failed: %s (vendor_err=%u)\n",
                ibv_wc_status_str(wc.status), wc.vendor_err);
        failed = 1; break;
      }
      if (wc.opcode == IBV_WC_RECV) {
        acks_done++;
        report_send_progress(verbose, acks_done < chunks ?
                             acks_done * (uint64_t)buf_size : params.file_size,
                             transfer_start, &last_report_time, &last_report_bytes);
      } else if (wc.opcode == IBV_WC_SEND) {
        sends_done++;
      }
      __atomic_store_n(&rc.freed, sends_done < acks_done ? sends_done : acks_done,
                       __ATOMIC_RELEASE);
    }
    if (stall_start != 0.0) read_stall += now_sec() - stall_start;
    __atomic_store_n(&rc.stop, 1, __ATOMIC_RELEASE);
    for (int i = 0; i < nstarted; ++i) pthread_join(readers[i], NULL);
    free(rc.bytes);
    free(rc.slot_seq);
    sge.lkey = mr->lkey;   /* the sentinel goes from the send buffer */
    if (failed) return EXIT_FAILURE;
    if (verbose && !zerocopy) {
      fprintf(stderr, "Read stall (window open, waiting on file read): %.3f s\n",
              read_stall);
      if (rc.busy_seconds > 0)
        fprintf(stderr, "Reader: %d threads, %.3f s busy in total, %.2f GB/s (%.1f Gb/s) per thread\n",
                nstarted, rc.busy_seconds,
                (double)rc.chunks_read * buf_size / rc.busy_seconds / 1e9,
                (double)rc.chunks_read * buf_size * 8.0 / rc.busy_seconds / 1e9);
    }

    /* End-of-stream sentinel remains ordered after all data sends. */
    ack_sge.addr = (uintptr_t)ack_base;
    ack_sge.length = 4;
    ack_recv.wr_id = UINT64_MAX;
    if (ibv_post_recv(qp, &ack_recv, &bad_recv_wr)) {
      fprintf(stderr, "rdsend: failed to post sentinel ACK receive: %s\n", strerror(errno));
      return EXIT_FAILURE;
    }
    sge.addr = (uintptr_t)send_base;
    sge.length = 0;
    send_wr.wr_id = UINT64_MAX;
    send_wr.opcode = IBV_WR_SEND;
    send_wr.send_flags = IBV_SEND_SIGNALED;
    send_wr.sg_list = &sge;
    send_wr.num_sge = 1;
    if (ibv_post_send(qp, &send_wr, &bad_send_wr)) {
      fprintf(stderr, "rdsend: failed to post sentinel: %s\n", strerror(errno));
      return EXIT_FAILURE;
    }
    int sentinel_send_done = 0, sentinel_ack_done = 0;
    /* UC-SR: the receiver ACKs the sentinel as soon as it arrives, unless it
     * found the data bad: do not wait for it forever. */
    int64_t sentinel_ms = -1;
    if (ucsr) {
      sentinel_ms = (int64_t)(20 * ctrl_rtt_ms);
      if (sentinel_ms < 30000) sentinel_ms = 30000;
    }
    while (!sentinel_send_done || !sentinel_ack_done) {
      if (ucsr_wait_cq(cq, comp_chan, &wc, &event_count, sentinel_ms) != 0) {
        fprintf(stderr, "rdsend: waiting for the end-of-transfer ACK failed: %s\n",
                errno == ETIMEDOUT ? "no answer from the receiver; it may have rejected the data, see its log"
                                   : strerror(errno));
        return EXIT_FAILURE;
      }
      if (wc.status != IBV_WC_SUCCESS) {
        fprintf(stderr, "rdsend: sentinel completion failed: %s\n", ibv_wc_status_str(wc.status));
        return EXIT_FAILURE;
      }
      if (wc.opcode == IBV_WC_RECV) sentinel_ack_done = 1;
      else if (wc.opcode == IBV_WC_SEND) sentinel_send_done = 1;
    }
  } else {
  while (more_to_send) {
    if (buf_read_bytes == 0) {
      more_to_send = 0;
    }

    if (ibv_post_recv(qp, &recv_wr, &bad_recv_wr)) { fprintf(stderr, "rdsend: ibv_post_recv failed while posting ACK receive: %s\n", strerror(errno)); return 1; }

    sge.addr = (uintptr_t)buf;
    sge.length = buf_read_bytes;
    sge.lkey = mr->lkey;

    send_wr.wr_id = wr_id;
    send_wr.opcode = IBV_WR_SEND;
    send_wr.send_flags = IBV_SEND_SIGNALED;
    send_wr.sg_list = &sge;
    send_wr.num_sge = 1;

    if (ibv_post_send(qp, &send_wr, &bad_send_wr)) { fprintf(stderr, "rdsend: ibv_post_send failed: %s\n", strerror(errno)); return 1; }

    tmp = buf;
    buf = buf2;
    buf2 = tmp;

    if (params.file_size > 0) {
      uint64_t bytes = 0;
      uint64_t remaining = params.file_size - total_bytes;
      if (direct_fd >= 0 && remaining < buf_size) {
        /* O_DIRECT tail lengths may violate device alignment; use buffered I/O. */
        size_t tail_bytes = 0;
        if (pread_full_or_eof(fd, buf, (size_t)remaining,
                              (off_t)total_bytes, &tail_bytes) != 0) {
          fprintf(stderr, "rdsend: final buffered read failed at offset %llu: %s\n",
                  (unsigned long long)total_bytes, strerror(errno));
          return EXIT_FAILURE;
        }
        bytes = tail_bytes;
      } else if (read_file_parallel(direct_fd >= 0 ? direct_fd : fd, buf,
                                    buf_size, total_bytes, direct_fd >= 0,
                                    &bytes) != 0) {
        int direct_error = errno;
        if (direct_fd >= 0 &&
            read_file_parallel(fd, buf, buf_size, total_bytes, 0, &bytes) == 0) {
          if (verbose)
            fprintf(stderr, "rdsend: O_DIRECT chunk read failed (%s); retried buffered\n",
                    strerror(direct_error));
        } else {
          fprintf(stderr, "rdsend: parallel file read failed at offset %llu: %s\n",
                  (unsigned long long)total_bytes, strerror(errno));
          return EXIT_FAILURE;
        }
      }
      buf_read_bytes = bytes;
    } else {
      /* stdin and non-regular sources are streams: preserve sequential reads. */
      ssize_t r;
      do { r = read(fd, buf, buf_size); } while (r < 0 && errno == EINTR);
      if (r < 0) {
        fprintf(stderr, "rdsend: read from stream failed: %s\n", strerror(errno));
        return EXIT_FAILURE;
      }
      buf_read_bytes = (uint64_t)r;
    }
    total_bytes += buf_read_bytes;

    /* Wait for send completion */
    if (ibv_get_cq_event(comp_chan, &evt_cq, &cq_context)) { fprintf(stderr, "rdsend: ibv_get_cq_event (send completion) failed: %s\n", strerror(errno)); return 2; }
    if (ibv_req_notify_cq(cq, 0)) { fprintf(stderr, "rdsend: ibv_req_notify_cq (send completion) failed: %s\n", strerror(errno)); return 3; }
    int polled = ibv_poll_cq(cq, 1, &wc);
    if (polled != 1) { fprintf(stderr, "rdsend: ibv_poll_cq returned %d waiting for send completion\n", polled); return 4; }
    if (wc.status != IBV_WC_SUCCESS) {
      fprintf(stderr, "send WC error: %s\n", ibv_wc_status_str(wc.status));
      return 5;
    }

    /* Wait for recv completion (ACK from rdrecv) */
    if (ibv_get_cq_event(comp_chan, &evt_cq, &cq_context)) { fprintf(stderr, "rdsend: ibv_get_cq_event (receiver ACK) failed: %s\n", strerror(errno)); return 6; }
    if (ibv_req_notify_cq(cq, 0)) { fprintf(stderr, "rdsend: ibv_req_notify_cq (receiver ACK) failed: %s\n", strerror(errno)); return 7; }
    polled = ibv_poll_cq(cq, 1, &wc);
    if (polled != 1) { fprintf(stderr, "rdsend: ibv_poll_cq returned %d waiting for receiver ACK\n", polled); return 8; }
    if (wc.status != IBV_WC_SUCCESS) { fprintf(stderr, "rdsend: ACK completion failed: %s (vendor_err=%u)\n", ibv_wc_status_str(wc.status), wc.vendor_err); return 9; }

    event_count += 2;
    report_send_progress(verbose, total_bytes, transfer_start,
                         &last_report_time, &last_report_bytes);
  }
  } /* params.file_size == 0: legacy stream stop-and-wait path */

  clock_gettime(CLOCK_MONOTONIC, &now);
  seconds = (double)((now.tv_sec + now.tv_nsec * 1e-9) -
                     (double)(tmstart.tv_sec + tmstart.tv_nsec * 1e-9));
  TS("transfer data complete");
  if (verbose > 0) {
    fprintf(stderr, "Setup time (process start -> transfer start): %.3f s\n",
            transfer_start - _ts0);
    fprintf(stderr, "Transfer time (elapsed): %.3f s\n", seconds);
    fprintf(stderr, "Transferred: %llu bytes (%.2f GiB)\n", (unsigned long long)total_bytes,
            (double)total_bytes / (1024.0 * 1024.0 * 1024.0));
    fprintf(stderr, "Bandwidth %.3f GB/s = %.2f Gb/s\n",
            seconds > 0 ? (total_bytes / seconds) / 1e9 : 0.0,
            seconds > 0 ? (total_bytes * 8.0 / seconds) / 1e9 : 0.0);
  }
  TS("resource cleanup start");

  ibv_ack_cq_events(cq, event_count);

  if (src_mr) ibv_dereg_mr(src_mr);
  if (src_map) munmap(src_map, (size_t)params.file_size);
  ibv_destroy_qp(qp);
  ibv_dereg_mr(mr);
  ibv_destroy_cq(cq);
  ibv_dealloc_pd(pd);
  ibv_destroy_comp_channel(comp_chan);
  ibv_close_device(ctx);
  if (direct_fd >= 0) close(direct_fd);
  if (fd != STDIN_FILENO) close(fd);
  TS("resource cleanup done");
  if (verbose) fprintf(stderr, "Total command time: %.3f s\n", now_sec() - _ts0);

  return 0;
}
