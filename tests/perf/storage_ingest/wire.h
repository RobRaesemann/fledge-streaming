#ifndef _STORAGE_INGEST_BENCH_WIRE_H
#define _STORAGE_INGEST_BENCH_WIRE_H
/*
 * Fledge storage ingest benchmark: wire byte accounting.
 *
 * Released under the Apache 2.0 Licence
 */
#include <stdint.h>

struct WireCounters {
	uint64_t	txBytes;	// bytes accepted by the kernel on TCP sockets
	uint64_t	rxBytes;	// bytes returned by the kernel from TCP sockets
	uint64_t	txCalls;	// send-side system calls that moved data
	uint64_t	rxCalls;	// receive-side system calls that moved data
};

/* Turn the counting on or off for this process (off by default) */
void		wireEnable(bool on);

/* Current totals for this process */
WireCounters	wireSnapshot();

/*
 * Kernel cross-check: sum of tcpi_bytes_acked and tcpi_bytes_received over
 * every connected TCP socket this process has used. Returns the number of
 * sockets that answered TCP_INFO.
 */
int		wireTcpInfo(uint64_t *acked, uint64_t *received);

#endif
