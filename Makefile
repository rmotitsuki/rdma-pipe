CC=gcc
CFLAGS=-fopenmp -O2 -Wall -Werror
INCLUDES=
LDFLAGS=
LIBS=-lrdmacm -libverbs -pthread

SRCS=rdsend.c rdrecv.c
OBJS=$(SRCS:.c=.o)
PROG=rdsend rdrecv

all: $(PROG)

debug: CFLAGS=-Wall -Werror -g -DDEBUG
debug: $(PROG)

%.o: %.c uc_sr_core.h ucsr_verbs.h host_mem.h
	$(CC) $(CFLAGS) $(INCLUDES) -c -o $@ $<

rdsend: $(OBJS)
	$(CC) $(CFLAGS) $(INCLUDES) -o $@ $@.o $(LDFLAGS) $(LIBS)

rdrecv: $(OBJS)
	$(CC) $(CFLAGS) $(INCLUDES) -o $@ $@.o $(LDFLAGS) $(LIBS)

# UC-SR benchmark (phase 1): make bench; make bench-test runs the simulated-link test
bench: bench/uc_sr_bw bench/uc_sr_test

bench/uc_sr_bw: bench/uc_sr_bw.c uc_sr_core.h
	$(CC) -O2 -Wall -Werror -o $@ bench/uc_sr_bw.c -libverbs -pthread

bench/uc_sr_test: bench/uc_sr_test.c uc_sr_core.h
	$(CC) -O2 -Wall -Werror -o $@ bench/uc_sr_test.c -lm

bench-test: bench/uc_sr_test
	./bench/uc_sr_test

clean:
	$(RM) *.o *~ $(PROG) bench/uc_sr_bw bench/uc_sr_test

install: $(PROG)
	install -m 0755 $(PROG) rdcp rdpipe /usr/local/bin

uninstall:
	cd /usr/local/bin && $(RM) $(PROG) rdcp rdpipe 
