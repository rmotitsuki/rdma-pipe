# rdma-pipe — SC-RDMA working copy

Utilities to transfer files over RDMA networks, currently focused on RoCEv2.

## Code lineage and status

This working copy is derived from [kig/rdma-pipe](https://github.com/kig/rdma-pipe), originally authored by **Ilmari Heikkinen**, and incorporates the RoCEv2/`libibverbs` implementation maintained in the [yuhong-zhong/rdma-pipe fork](https://github.com/yuhong-zhong/rdma-pipe). Credit and copyright notices for the upstream work remain applicable; see [`LICENSE`](LICENSE).

The SC26-RDMA working copy adds further local changes, including diagnostic/error reporting, argument validation, and helpers for complete TCP reads/writes. These local changes have not yet undergone a complete code audit or a comprehensive test suite. The fact that a test transfer succeeded is not a claim that all code paths are correct.

**Compatibility note:** the yuhong-zhong fork changes the low-level implementation and connection handshake compared with the original upstream version. Do not assume protocol or command-line compatibility between these versions. The low-level tools use a TCP connection for the QP handshake and `libibverbs` for RDMA data transfer; this implementation does not require `ibacm` for that handshake.

**Benchmark note:** performance figures and benchmark descriptions inherited from the upstream README are historical results for the environments in which they were measured. They are not measurements of the SC26-RDMA working copy and must not be cited as results for this version.


# Why would you want to use this?

Maybe you have large files to copy around and you want to use all the bandwidth you can get.

5.3 GB/s file copy from ext4 RAID-10 to ZFS page cache across two Mellanox ConnectX-3 adapters.

3.7 GB/s file copy from page cache to ext4 RAID-10.

# What's in the box

Use `rdcp` to copy files over RDMA. Uses `ssh` to start the receiver on the remote end and then sends the file over.

```bash
$ rdcp -v big_file receiving-host:/dev/null
Bandwidth 5.103 GB/s

# You can also send directory trees.
$ rdcp -v -r node_modules receiving-host:/dev/shm/node_modules
Bandwidth 0.432 GB/s
```

Use `rdrecv` and `rdsend` to pipe data over RDMA.

```bash
[receiving-host]$ rdrecv 12345 some_key_string
[sending-host]$ echo 'Hello RDMA!' | rdsend receiving-host 12345 some_key_string

# It's nice for sending ZFS snapshots.
backup$ rdrecv 1234 super_great | zfs recv rpool/home
live$ zfs send rpool/home@today | rdsend backup 1234 super_great
```

# Install

```bash
sudo make install
```

The low-level `rdsend` and `rdrecv` programs use `libibverbs` directly and use TCP for the QP handshake; this variant does not require `librdmacm` for that handshake. The `rdpipe` utility also needs Ruby. OpenMP support is used by the fork's build.

On Ubuntu (package names may vary by release):

    sudo apt install -y libibverbs-dev libgomp1 ruby

On CentOS/RHEL (package names may vary by release):

    sudo yum install -y rdma-core-devel libgomp ruby

# Uninstall

```bash
sudo make uninstall
```

# Usage

## rdcp - Copy files over RDMA

```bash
rdcp [-v] [-r] SRC DST
# -v Print out the bandwidth.
# -r Copy a directory tree.
# SRC The source file or directory.
# DST The destination file or directory.
#
# SRC and DST can be local paths or remote paths.
#
# E.g. /home/user/file, host:file, user@host:file
#
# Examples:
#
# Copy file to a server.
# $ rdcp file server:file
#
# Copy file from a server.
# $ rdcp server:file file
#
# Copy a directory to a server.
# $ rdcp -r dir server:dir
#
# Copy a directory from a server.
# $ rdcp -r server:dir dir
```

## rdsend - Send data over RDMA

```bash
rdsend [-v] HOST PORT KEY [FILE]
# -v prints transfer diagnostics and bandwidth/timing information.
# If FILE is omitted, rdsend reads from stdin.
```

## rdrecv - Receive data over RDMA

In this working copy, the output filename is required:

```bash
rdrecv [-v] PORT KEY FILENAME
```

To transfer a file from hostA to hostB:

```bash
# On hostB: listen and write to the named destination file.
rdrecv -v 12345 secret_key mycopy.txt

# On hostA: send the source file.
rdsend -v hostB 12345 secret_key myfile.txt
```

Start `rdrecv` first, then run `rdsend`. The sender and receiver must use the same key and compatible builds of this protocol. The receiver writes directly to the named file; the old upstream examples that redirect `rdrecv` stdout are not appropriate for this variant.

The commands are best executed with rdrecv first, so that rdsend can connect on the first attempt. 

If rdrecv is not up, rdsend tries to connect for ~10 seconds before timing out.

### Tuning (environment variables)

Sender (`rdsend`, sent to the receiver during the handshake):

| Variable | Default | Meaning |
|---|---|---|
| `RDMA_BUF_SIZE` | 32 | Chunk size in MiB |
| `RDMA_RING_SIZE` | 4 | Chunks in flight (2..256). With smaller chunks (e.g. `RDMA_BUF_SIZE=4`) use a deeper window. |
| `RDMA_AUTO` | on | Auto-configuration from the control connection's TCP RTT (kernel `TCP_INFO`): the sender sizes the window (`RDMA_BUF_SIZE` × `RDMA_RING_SIZE` ≥ 1.5 × link rate × RTT; 4 MiB × 64 up to ~10 ms at 100G, then 16 MiB chunks) and each side picks `RDMA_QP_TIMEOUT` ≥ 2 × RTT. Explicit variables always win. `RDMA_AUTO=0` restores fixed defaults (32 MiB × 4, timeout 14). |
| `RDMA_LINK_GBPS` | interface speed | Link rate used by the auto window, when the interface speed is unknown (e.g. some VLAN devices) or a path is slower than the NIC. |
| `RDMA_QP_TIMEOUT` | auto (14 on a LAN) | RC ACK timeout exponent (4.096 µs × 2^N, 1..30), set on both sides. 14 ≈ 67 ms suits a LAN; on long-haul links use a timeout of at least ~2× the RTT (17 ≈ 537 ms for 115 ms). |
| `RDSEND_READ_AHEAD` | ring size, at most 256 MiB | Extra send slots filled ahead of the in-flight window, so file reads overlap with RDMA sends (0..64). |
| `RDSEND_ZEROCOPY` | `auto` | Send chunks straight from the mapped source file, with no read copy and no reader threads. `auto` = on for tmpfs/shmem sources only; `on` / `off` force it. |
| `RDSEND_ZEROCOPY_MR` | `odp` | Zero-copy source registration: `odp` (immediate; threads prefetch) or `pinned` (threads populate, then the file is pinned). |
| `RDSEND_ZEROCOPY_THREADS` | 8 | Threads that fault in / prefetch the zero-copy source. |
| `RDSEND_READ_THREADS` | 8 | Reader threads; each reads one whole chunk (O_DIRECT when possible), so several chunks are read concurrently. |
| `RDMA_TRANSPORT` | `rc` | `uc-sr`: UC writes with selective repeat and rate control in software (see below). Regular files only; a stream falls back to `rc`. |
| `RDMA_UCSR_BLOCK_KB` | 16 | `uc-sr` block size (power of two, 4..1024 KiB, dividing the chunk size). One lost packet costs one block. |
| `RDMA_UCSR_RATE_GBPS` | interface speed | `uc-sr` rate ceiling. |
| `RDMA_UCSR_START_GBPS` | 70% of the ceiling | `uc-sr` starting rate; it then grows 10% per RTT until the queue starts to grow or loss is clear. Equal to the ceiling: start there, no ramp. |
| `RDMA_UCSR_TRACE` | — | `uc-sr` sender: file for one CSV line per rate-control verdict (rates, loss, queueing delay, action). |
| `RDMA_UCSR_ADAPTIVE` | 1 | `uc-sr` rate control: AIMD on the sender's own loss (cut above 2%, grow below 0.5%) and on queueing delay. `0` = fixed rate at the ceiling. |
| `RDMA_UCSR_STATUS_MS` | 5 | `uc-sr` receiver status interval. |

Receiver (`rdrecv`, zero-copy file path):

| Variable | Default | Meaning |
|---|---|---|
| `RDRECV_WRITEBACK_LAG` | 8 | Start page-cache writeback of each chunk as it completes and wait for the chunk this many positions behind before ACKing. Bounds dirty memory and makes the sender run at disk speed. `0` disables (the whole file is flushed by the final `fdatasync`). |
| `RDRECV_FALLOCATE` | `auto` | Reserve the destination blocks with `fallocate` before the transfer. `auto` = on unless the destination is tmpfs; `on` / `off` force it. |
| `RDRECV_MODE` | `auto` | `mmap`: the NIC writes straight into the mapped destination (best for tmpfs). `direct`: receive into a ring of registered slots and write them with `O_DIRECT` writer threads (disk destinations; avoids buffered writeback). `auto` = mmap for tmpfs, direct otherwise. |
| `RDRECV_WRITE_THREADS` | 8 | `direct` mode: parallel `O_DIRECT` writer threads. |
| `RDRECV_RING` | `auto` | `direct` mode: receive window in chunks, which the sender adopts (never more than it asked). `auto`: write the first 256 MiB of the destination with `O_DIRECT` as the writers will; if the ring would then take more than 5 s to drain at the end, keep 4 × disk rate × RTT + 2 chunks (on a 237 MB/s disk at 233 ms: 9 chunks, a 544 MiB ring, ~2.4 s to drain, instead of 264 slots and 48 s). `full`: the sender's window. `N`: at most N chunks (2..256). |
| `RDRECV_WRITE_AHEAD` | ring size, at most 256 MiB | `direct` mode: slots beyond the receive window that can be waiting for or under disk writes. |
| `RDRECV_ODP` | `auto` | `auto`: pinned for tmpfs destinations, ODP otherwise. `on`: register the destination with On-Demand Paging. `off`: populate it with the prefault threads and pin it (classic registration); works on tmpfs, falls back to ODP where the kernel refuses to pin file pages. |
| `RDRECV_PREFAULT` | `ahead` | `ahead`: worker threads allocate destination pages and prefetch NIC translations ahead of the receive window. `upfront`: do it for the whole file before the transfer (reported as setup). `off`: let ODP fault pages in during the transfer. |
| `RDRECV_PREFAULT_THREADS` | 8 | Prefault worker threads. |
| `RDRECV_PREFAULT_AHEAD` | 64 | Maximum chunks prefaulted beyond the last completed one (`0` = unlimited). |

### UC-SR transport (`RDMA_TRANSPORT=uc-sr`)

RC recovers from a lost packet with go-back-N: everything after it is sent
again, and on a long, lossy path (SC26: 146 ms RTT, a low-priority class that
drops above its share) a 70 Gb/s transfer collapsed to 2 Gb/s. UC-SR keeps
the same zero-copy placement but recovers in software:

- data: a UC queue pair, one RDMA WRITE with immediate per block (16 KiB),
  straight to the block's place in the destination (mapped file or direct-mode
  ring slot); the immediate is the block number;
- control: a second UC queue pair; the receiver sends a status (lowest
  missing block, bitmap of what arrived, last block that arrived, how far its
  memory is ready) every 5 ms and on each new gap;
- the sender resends a block once something sent after it has arrived (writes
  on one queue pair arrive in order); at the tail, where nothing arrives after
  it, once the path delay plus 3 status intervals have passed with nothing
  new arriving (tail probe), else after a timeout;
- the rate starts at 70% of the ceiling, grows 10% per RTT until the queue
  starts to grow or loss is clear, and then follows the sender's own loss
  and the queueing delay; a queue above 30 ms is drained in about one RTT
  (rate cut in proportion to it, then back to what was getting through), and
  near that rate it probes up slowly. Statuses carry the receiver's arrival
  time, so the queueing delay is measured one way, without the status
  interval's noise (status format "UCS2": both sides must run this version);
- the key, its ACK and the end-of-stream sentinel still go over RC.

The automatic window targets 3 × BDP for uc-sr (1.5 × for rc), up to 8 GiB
(32 MiB × 256): with less, each lost block stops the sender for about one
round trip. On the 233 ms international loop, 2 GiB gave 59.8 Gb/s and 6 GiB
75.3 Gb/s. The receiver pins that much memory in direct mode.

Set it on the sender only (the receiver follows); both sides must be built
from the same version. The state machine is `uc_sr_core.h`; `bench/` has the
benchmark (`uc_sr_bw`) and the simulated-path test (`make bench-test`) used to
develop it, and the lab results. Limits: one queue pair (about one core per
side at 75 Gb/s with 16 KiB blocks); the loss rule assumes the path does not
reorder (the benchmark's receiver counts reordering); with `RDRECV_PREFAULT=off`
on an ODP destination, page faults drop blocks, which are then resent.

Failures end both sides instead of hanging: the sender gives up when no
status arrives for max(5 s, 20 RTT); the receiver when nothing arrives for
60 s while it is not holding the sender back; the key and end-of-transfer
ACKs are awaited at most 120 s / max(30 s, 20 RTT). Pinned buffers (send
buffer, direct-mode ring, tmpfs destination) are checked against the memory
the process may use (the bound NUMA nodes under `numactl -m`) before they are
allocated, and a tmpfs destination is checked for holes before the
end-of-transfer ACK, so the sender fails too if data was lost.

With `-v`, both sides report the same transfer interval (from key
verification to the end-of-stream sentinel); the receiver additionally
reports setup, writeback backpressure, prefault stall, finalization
(munmap/ftruncate/fdatasync) and transfer+persistence time.

In direct mode the receiver's progress line also shows what is on disk in
order (its limit advances only over ring slots written in order), the slowest
write of the last second (counting one still running) and how many slots were
written past the first unfinished one; the final report adds the average and
slowest write. One write that stalls for about a second (seen on a disk shared
with the system) holds the sender for that second while the other writers go
on; the sender then catches up in one burst and the disk never idles. With
8 writers sharing a 237 MB/s disk, each 32 MiB write takes ~1.1 s anyway:
compare the slowest write with the average, not with a fixed number.

The receiver reports success to the sender when every block has arrived,
while its ring may still hold data the disk has not written; it reports the
drain once a second ("Writing the ring to disk: ... left") until it is done.
To keep that tail short, `RDRECV_RING=auto` measures the disk during setup
and, when the disk is the bottleneck, takes a smaller window (the receiver
sends it in the QP handshake; both sides must be this version). The window
still carries 4x the measured disk rate: in the simulator, 9 chunks on the
233 ms loop with 1e-4 loss gave 6.7 Gb/s, 3.5x that disk.


## rdpipe

The <code>rdpipe</code> utility sends its <code>stdin</code> to a command running on a remote host and writes the results to its <code>stdout</code>.
The send and receive operations are done in parallel over RDMA.

To pipe data from localhost to a command on remote host:

    $ rdpipe other_host:'wc -c' < myfile

Maybe you've got a fast checksum server and you'd like to <code>sha1sum</code> a file:

    $ rdpipe other_host:'sha1sum' < myfile

If you want to save the data to a file, you can use the <code>></code> operator, <code>cat >file</code> or <code>tee</code>:

    $ rdpipe other_host:'> mycopy' < myfile
    $ rdpipe other_host:'tee mycopy | wc -c; echo done' < myfile

For a more useful example, pull a ZFS snapshot from the file server to backup replica:

    $ rdpipe backup@fileserver:'zfs send -I tank/media@latest_backup tank/media@head' | pv | zfs recv tank/media

If you want to pipe data across multiple hosts, you can give rdpipe multiple commands:

    $ rdpipe fs1:'zfs send tank/media@snap' \
             fs2:'tee >(zfs recv tank/media)' \
             backup:'tee >(zfs recv tank/media)' \
             logs:'tee >(sha1sum >> snap_sha1) | wc -c >> snap_sizes; echo done'

Multi-host pipelines send data directly between the hosts. The pipeline setup and control is done from the machine running rdpipe.
The above pipeline would send data from *fs1* to *fs2*, then from *fs2* to *backup*, then from *backup* to *logs*. 

A major benefit of this kind of setup is that the pipeline can run at link speed rather than having to send the same data to multiple places from the same server.
If you implemented the same process by sending data from *fs1* to all three servers simultaneously, the maximum speed you could reach is a third of your uplink bandwidth.
With a pipeline, you can theoretically reach full uplink bandwidth.

Note that the pipeline processes data at the speed of the slowest command in the pipeline.
In the above example <code>sha1sum</code> might bottleneck your pipeline to 700 MB/s, or slow disks on backup to 150 MB/s.

If your pipeline starts from a remote file, you can use the <code><</code> operator. If you want to write the pipeline to a remote file, you can use the <code>></code> operator:

    $ rdpipe fs1:'< textfile' CAPS:'tr [:lower:] [:upper:]' fs2:'> TEXTFILE'

Note that multi-host pipelines use the same port number *7691* for the receive server on every host. 
So if you try to pipe data back to a server already on the pipeline, it will fail and you get to go kill stray processes (patches welcome!)

### rdpipe operators *<*, *>* and *>>*

The *<*, *>* and *>>* operators are used for lifting files directly into the pipeline and writing output directly to files. They exist primarily for performance reasons, 
as piping data through <code>cat</code> has a visible performance penalty on my network, especially with machines under load.

To use them, start the command with them. For example, <code>rdpipe host:'< file1' host2:'> file2'</code> copies *file1* from *host* to *file2* on *host2*.

If you use *<* in the middle of the pipeline, the output of the previous pipeline segment is directed to <code>/dev/null</code>. In practice, this waits until the
previous pipeline segments finish executing and starts a new pipeline that runs after the previous one.

Similarly, *>* ends the preceding pipeline and starts a new one after it. If a *>* segment has no input, it creates an new file using 
<code>truncate</code>, or in the case of using the *>>* operator, <code>touch</code>.

The normal <code>rdpipe</code> segment receives data from the previous host, sends it through the given command, and forwards the output to the next host:
<code>rdrecv \| ($cmd) \| rdsend next_host</code>. With the *<* operator, <code>rdpipe</code> passes it as an input file redirect to <code>rdsend</code> and
redirects the input to <code>/dev/null</code>: <code>rdrecv > /dev/null; rdsend next_host $cmd</code>. The *>* and *>>* operators do a similar transform, sending
an empty stream to the next host: <code>rdrecv > $cmd; rdsend next_host</code>


# Notes

Data is sent as-is, so if you need encryption or compression, try piping through `openssl` and `pzstd`. Something like the below.

```bash
recv$ rdrecv 1234 my_key | openssl enc -aes-256-cbc -pbkdf2 -d -k "super_secure" | pzstd -d > wow
send$ pzstd -1 -c wow | openssl enc -aes-256-cbc -pbkdf2 -k "super_secure" | rdsend recv 1234 my_key
```

In my testing, `pzstd` runs at 1.6 GB/s, `openssl` at 500 MB/s. For decent perf, I should roll these into the `rdsend` / `rdrecv` programs.
(OpenSSL running on 16 cores should give you 8 GB/s and I have per-block compression in [crash](https://github.com/kig/crash) that goes at 10+ GB/s on a good day.)

**WARNING** This version is not backwards compatible with the 2019 version. The protocol has changed.
(The old protocol prefixed the send buffers with the length of the buffer. The new protocol uses the RDMA send length field. This change makes the code simpler and we can align the buffers to 4k pages for direct IO.)


# Troubleshooting

## Check that <code>ulimit -l</code> is above 16500

Run <code>ulimit -l</code> on your hosts to find out how much memory you can pin as a non-root user. 
The returned number is in kB. The rdma-pipe utils pin around 16 MB of memory. 
If the <code>ulimit -l</code> result is too small, you need to raise the limit.

Create the file <code>/etc/security/limits.d/rdma.conf</code> with the following contents:

    # configuration for rdma tuning
    *       soft    memlock         unlimited
    *       hard    memlock         unlimited
    # rdma tuning end

Log back in for the changes to take effect.


# Project goals

* Copy files from one host to another as fast as the network allows. 
    * We want the file to be in usable state ASAP, so writing to the page cache is perfectly fine.
* Workloads to optimize
    * rdcp -r weights-server:huggingface/hub/models_dir worker:.cache/huggingface/hub/models_dir
        * `-r` is slow on large files because it pipes the directory tree through `tar`.
        * We should send the small files first with tar, then send the large files with separate sends. Or make a faster tar.
    * zfs send | rdsend backup & rdrecv | zfs recv
        * The [`rdpipe`](rdpipe) utility was written for this use case. `rdpipe 'zfs send' backup:'zfs recv'`
        * Maybe rewrite it in bash :-)
    * rdcp --sync -r ingest-server:/videos ./videos/

# Alternatives

NVMEoF - export NVMe devices over Fabrics. Great performance, but exports an entire NVMe namespace.

* [nvmetcli](https://git.infradead.org/users/hch/nvmetcli.git) - NVMe target config tool
* [Simple script to export an NVMe disk over TCP or RDMA](https://gist.github.com/kig/edfba72e7de681542ec2939ede2f1199)
* If you have a static file cache, you could `mount -o ro` the exported device from multiple hosts. But now you have to umount & remount the filesystem to see changes.
* If you want to export a RAID array, you'd need to export each disk separately and then reassemble the array on the receiving end. If you want to export to multiple clients, maybe `mdadm --assemble --readonly` would work?
* fio to remote PCIe Gen3 NVMeof/RDMA: 2.6 GB/s reads and 2 GB/s writes, performing the same as a local device.
* fio to remote PCIe Gen4 NVMeof/RDMA: 5.1 GB/s reads, local drive hit 7.4 GB/s reads, so we're network-limited here.
* NVMeoF/TCP is slower than NVMeoF/RDMA here (1.5 GB/s reads, 1.2 GB/s writes), probably because of my ancient NICs & ipoib.

`nginx` - serve files over HTTP, using curl to download to /dev/null. 1.9 GB/s. 0.9 GB/s with HTTPS.

`ssh` - pipe the data over SSH to /dev/null. 400 MB/s. If I split the file into ten 1 GB chunks and send them in parallel, I get 1.5 GB/s. `for f in {0..9}; do dd if=input_file of=/dev/stdout bs=10MB count=100 iflag=skip_bytes skip=${f}GB | ssh remote dd if=/dev/stdin of=/dev/null bs=8MB oflag=seek_bytes seek=${f}GB & done; wait`. Doing actual file writes is slower, about 400 MB/s.

`scp` - copy files over SSH. Uses the ssh connection to send the file. Reaches 400 MB/s here.

`rsync` - sync directories to a remote host. 377 MB/s.

`rcopy` - copy files over RDMA. 480 MB/s, probably because the write is slow. (Similar to rdrecv > file.)

`wdt` - copy files over TCP. Supposed to be super fast, need to test. https://github.com/facebook/wdt

# Benchmarks

The following tests were done on Infiniband FDR 56 Gbps. Network test with qperf achieves 49 Gbps.

```bash
# Make a test file, pull it into page cache.
[sending-host]$ head -c 10G /dev/zero > big_file
[sending-host]$ cat big_file >/dev/null
# Send it to /dev/null
[receiving-host]$ rdrecv 12345 password_string >/dev/null
[sending-host]$ rdsend -v receiving-host 12345 password_string <big_file
Bandwidth 5.127 GB/s

# For optimized file I/O, set the last arg to a filename.
# This should give you higher write bandwidth on NVMe devices.
# (File I/O uses 8 threads and writes using direct IO when possible.)
# You probably need to play with taskset CPU pinning to get the best perf.
[receiving-host]$ taskset -c 4 rdrecv 12345 password >/dev/null
[sending-host]$ taskset -c 16,20,24 rdsend receiving-host 12345 password source_file
Bandwidth 5.636 GB/s

# If your file is in page cache, just < pipe it to rdsend.
# The O_DIRECT file I/O is slower in that case.
# I would like to make this automatic.

# Write speed is still WIP.
# This is on a 4x NVMe SSD RAID-10, with 14 GB/s write bandwidth in fio.
# The network transfer goes at 5.1 GB/s. The write speed is 3.7 GB/s.
# The bottleneck is the file I/O on the receiving end.
[receiving-host]$ taskset -c 16 rdrecv 12345 password target_file
[sending-host]$ taskset -c 8-16 rdsend receiving-host 12345 password source_file
Bandwidth 3.756 GB/s

# Writing to ZFS is faster as the write lands into the ARC.
# (I think my ZFS settings are running with scissors.)
# For production use, this _might_ be fine if you're just slinging files around in a cluster.
# Now how to get the mdraid + ext4 to match this...
[receiving-host]$ taskset -c 16 rdrecv 12345 password /zfs/target_file
[sending-host]$ taskset -c 8-16 rdsend receiving-host 12345 password source_file
Bandwidth 5.329 GB/s

```

# Attribution and license

- **Original project:** [kig/rdma-pipe](https://github.com/kig/rdma-pipe), Copyright © 2023 Ilmari Heikkinen.
- **RoCEv2 implementation and fork:** [yuhong-zhong/rdma-pipe](https://github.com/yuhong-zhong/rdma-pipe), by Yuhong Zhong. The fork's implementation and documentation are acknowledged here; see the linked repository for its history and source attribution.
- **SC26-RDMA working-copy changes:** local diagnostic, validation, and robustness changes made for experimental use. These changes are not represented as upstream changes by either original author.

The upstream project is licensed under the **Apache License, Version 2.0**. This working copy retains Apache-2.0; the complete license text is provided in [`LICENSE`](LICENSE). Do not remove the original attribution or license text when redistributing the code. Apache-2.0 also requires modified files to carry prominent notices stating that they have been changed; add such notices to modified source files before distributing this working copy. This documentation is an attribution summary, not legal advice.

