/*
 * host_mem.h - how much memory a large buffer can get, for rdsend / rdrecv.
 *
 * Pinning (ibv_reg_mr) or populating more memory than the NUMA node(s) a
 * process is bound to can hold does not fail cleanly: populate returned
 * ENOMEM that went unnoticed (the file got holes that read as zeros), and
 * ibv_reg_mr hung in the kernel, deaf to Ctrl-C (turquesa, numactl -m0 with
 * node 0 nearly full). Both programs check the size first.
 */
#ifndef HOST_MEM_H
#define HOST_MEM_H

#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static inline uint64_t host_meminfo_field(const char *path, const char *name) {
  FILE *f = fopen(path, "r");
  char line[256];
  unsigned long kb = 0;
  if (!f) return 0;
  while (fgets(line, sizeof(line), f)) {
    char *p = strstr(line, name);
    if (p && sscanf(p + strlen(name), " %lu", &kb) == 1) break;
  }
  fclose(f);
  return (uint64_t)kb * 1024;
}

/* Memory the calling thread can still get: under a strict binding
 * (numactl -m / --membind) the free memory plus page cache of the bound
 * nodes, else MemAvailable. *bound tells which. 0 = unknown. */
static inline uint64_t host_memory_available(int *bound) {
  unsigned long mask[16] = {0};
  int mode = -1;
  *bound = 0;
  if (syscall(SYS_get_mempolicy, &mode, mask, (unsigned long)(sizeof(mask) * 8), NULL, 0UL) == 0 &&
      mode == 2 /* MPOL_BIND */) {
    uint64_t sum = 0;
    for (int n = 0; n < (int)(sizeof(mask) * 8); n++) {
      if (!(mask[n / (8 * sizeof(long))] & (1UL << (n % (8 * sizeof(long)))))) continue;
      char path[96];
      snprintf(path, sizeof(path), "/sys/devices/system/node/node%d/meminfo", n);
      sum += host_meminfo_field(path, "MemFree:") + host_meminfo_field(path, "Active(file):") +
             host_meminfo_field(path, "Inactive(file):");
    }
    *bound = 1;
    return sum;
  }
  return host_meminfo_field("/proc/meminfo", "MemAvailable:");
}

/* 0 if `bytes` (plus 512 MiB of headroom) fits in 90% of what is available;
 * else prints why not, prefixed with `who` and `what`, and returns -1. */
static inline int host_memory_check(const char *who, const char *what, uint64_t bytes) {
  int bound = 0;
  uint64_t avail = host_memory_available(&bound);
  uint64_t need = bytes + (512ULL << 20);
  if (!avail || need <= avail / 10 * 9) return 0;
  fprintf(stderr, "%s: %s needs %.1f GiB of memory but only %.1f GiB is available%s; "
          "free memory, use a smaller %s%s\n", who, what, need / 1073741824.0, avail / 1073741824.0,
          bound ? " on the NUMA node(s) it is bound to (numactl -m)" : "",
          strstr(what, "destination") ? "file" : "window (RDMA_BUF_SIZE / RDMA_RING_SIZE)",
          bound ? " or numactl --preferred instead of -m" : "");
  return -1;
}

#endif /* HOST_MEM_H */
