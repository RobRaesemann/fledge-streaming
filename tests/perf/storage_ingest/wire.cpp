/*
 * Fledge storage ingest benchmark: wire byte accounting.
 *
 * Released under the Apache 2.0 Licence
 *
 * The benchmark executable defines its own read/write/send/recv family. Calls
 * made by the code compiled into the executable (Boost.Asio, StorageClient)
 * and by the shared libraries it loads bind to these definitions, which call
 * the real libc function and add the returned byte count to a per process
 * total when the descriptor is a TCP socket. For a plain (non TLS) TCP socket
 * the bytes moved by these system calls are exactly the TCP payload bytes.
 *
 * This file is its own translation unit because
 *  - the libc I/O functions must not be fortified inline wrappers here, and
 *  - <linux/tcp.h> (for tcpi_bytes_acked / tcpi_bytes_received) cannot be
 *    included together with <netinet/tcp.h>, which Boost.Asio pulls in.
 */
#undef _FORTIFY_SOURCE
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <sys/types.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <linux/tcp.h>
#include <dlfcn.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>
#include <atomic>

#include "wire.h"

#ifndef SOL_TCP
#define SOL_TCP 6
#endif

#define FD_TABLE_SIZE	65536
enum { FD_UNKNOWN = 0, FD_TCP = 1, FD_OTHER = 2 };

static std::atomic<bool>		g_enabled(false);
static std::atomic<uint64_t>		g_txBytes(0), g_rxBytes(0), g_txCalls(0), g_rxCalls(0);
static std::atomic<unsigned char>	g_fdKind[FD_TABLE_SIZE];

void wireEnable(bool on)
{
	g_enabled = on;
}

WireCounters wireSnapshot()
{
	WireCounters c;
	c.txBytes = g_txBytes;
	c.rxBytes = g_rxBytes;
	c.txCalls = g_txCalls;
	c.rxCalls = g_rxCalls;
	return c;
}

static unsigned char classify(int fd)
{
	int	saved = errno;
	int	domain = 0, type = 0;
	socklen_t len = sizeof(domain);
	unsigned char kind = FD_OTHER;
	if (getsockopt(fd, SOL_SOCKET, SO_DOMAIN, &domain, &len) == 0)
	{
		len = sizeof(type);
		if (getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &len) == 0 &&
		    (domain == AF_INET || domain == AF_INET6) && type == SOCK_STREAM)
		{
			kind = FD_TCP;
		}
	}
	errno = saved;
	return kind;
}

static inline bool isTcp(int fd)
{
	if (fd < 0 || fd >= FD_TABLE_SIZE)
		return false;
	unsigned char kind = g_fdKind[fd].load(std::memory_order_relaxed);
	if (kind == FD_UNKNOWN)
	{
		kind = classify(fd);
		g_fdKind[fd].store(kind, std::memory_order_relaxed);
	}
	return kind == FD_TCP;
}

static inline void sent(int fd, ssize_t n)
{
	if (n > 0 && g_enabled.load(std::memory_order_relaxed) && isTcp(fd))
	{
		g_txBytes.fetch_add((uint64_t)n, std::memory_order_relaxed);
		g_txCalls.fetch_add(1, std::memory_order_relaxed);
	}
}

static inline void received(int fd, ssize_t n)
{
	if (n > 0 && g_enabled.load(std::memory_order_relaxed) && isTcp(fd))
	{
		g_rxBytes.fetch_add((uint64_t)n, std::memory_order_relaxed);
		g_rxCalls.fetch_add(1, std::memory_order_relaxed);
	}
}

int wireTcpInfo(uint64_t *acked, uint64_t *rcvd)
{
	int	saved = errno;
	int	sockets = 0;
	*acked = 0;
	*rcvd = 0;
	for (int fd = 0; fd < FD_TABLE_SIZE; fd++)
	{
		if (g_fdKind[fd].load(std::memory_order_relaxed) != FD_TCP)
			continue;
		struct tcp_info ti;
		socklen_t len = sizeof(ti);
		memset(&ti, 0, sizeof(ti));
		if (getsockopt(fd, SOL_TCP, TCP_INFO, &ti, &len) != 0)
			continue;
		*acked += ti.tcpi_bytes_acked;
		*rcvd += ti.tcpi_bytes_received;
		sockets++;
	}
	errno = saved;
	return sockets;
}

#define REAL(ret, name, args) \
	typedef ret (*name##_fn) args; \
	static name##_fn real = (name##_fn)dlsym(RTLD_NEXT, #name)

extern "C" {

ssize_t write(int fd, const void *buf, size_t count)
{
	REAL(ssize_t, write, (int, const void *, size_t));
	ssize_t r = real(fd, buf, count);
	sent(fd, r);
	return r;
}

ssize_t writev(int fd, const struct iovec *iov, int iovcnt)
{
	REAL(ssize_t, writev, (int, const struct iovec *, int));
	ssize_t r = real(fd, iov, iovcnt);
	sent(fd, r);
	return r;
}

ssize_t send(int fd, const void *buf, size_t len, int flags)
{
	REAL(ssize_t, send, (int, const void *, size_t, int));
	ssize_t r = real(fd, buf, len, flags);
	sent(fd, r);
	return r;
}

ssize_t sendto(int fd, const void *buf, size_t len, int flags,
	       const struct sockaddr *addr, socklen_t addrlen)
{
	REAL(ssize_t, sendto, (int, const void *, size_t, int, const struct sockaddr *, socklen_t));
	ssize_t r = real(fd, buf, len, flags, addr, addrlen);
	sent(fd, r);
	return r;
}

ssize_t sendmsg(int fd, const struct msghdr *msg, int flags)
{
	REAL(ssize_t, sendmsg, (int, const struct msghdr *, int));
	ssize_t r = real(fd, msg, flags);
	sent(fd, r);
	return r;
}

ssize_t read(int fd, void *buf, size_t count)
{
	REAL(ssize_t, read, (int, void *, size_t));
	ssize_t r = real(fd, buf, count);
	received(fd, r);
	return r;
}

ssize_t readv(int fd, const struct iovec *iov, int iovcnt)
{
	REAL(ssize_t, readv, (int, const struct iovec *, int));
	ssize_t r = real(fd, iov, iovcnt);
	received(fd, r);
	return r;
}

ssize_t recv(int fd, void *buf, size_t len, int flags)
{
	REAL(ssize_t, recv, (int, void *, size_t, int));
	ssize_t r = real(fd, buf, len, flags);
	if (!(flags & MSG_PEEK))
		received(fd, r);
	return r;
}

ssize_t recvfrom(int fd, void *buf, size_t len, int flags,
		 struct sockaddr *addr, socklen_t *addrlen)
{
	REAL(ssize_t, recvfrom, (int, void *, size_t, int, struct sockaddr *, socklen_t *));
	ssize_t r = real(fd, buf, len, flags, addr, addrlen);
	if (!(flags & MSG_PEEK))
		received(fd, r);
	return r;
}

ssize_t recvmsg(int fd, struct msghdr *msg, int flags)
{
	REAL(ssize_t, recvmsg, (int, struct msghdr *, int));
	ssize_t r = real(fd, msg, flags);
	if (!(flags & MSG_PEEK))
		received(fd, r);
	return r;
}

/*
 * Descriptor numbers are reused. Forget what we knew about a descriptor
 * when it is closed, and classify sockets when they are created, so a
 * number that used to be a pipe is not mistaken for one when it comes back
 * as a TCP socket (libc's own internal close() calls do not pass through
 * here).
 */
int close(int fd)
{
	REAL(int, close, (int));
	if (fd >= 0 && fd < FD_TABLE_SIZE)
		g_fdKind[fd].store(FD_UNKNOWN, std::memory_order_relaxed);
	return real(fd);
}

int socket(int domain, int type, int protocol) noexcept
{
	REAL(int, socket, (int, int, int));
	int fd = real(domain, type, protocol);
	if (fd >= 0 && fd < FD_TABLE_SIZE)
	{
		bool tcp = (domain == AF_INET || domain == AF_INET6) &&
			   (type & 0xf) == SOCK_STREAM;
		g_fdKind[fd].store(tcp ? FD_TCP : FD_OTHER, std::memory_order_relaxed);
	}
	return fd;
}

int accept(int fd, struct sockaddr *addr, socklen_t *addrlen)
{
	REAL(int, accept, (int, struct sockaddr *, socklen_t *));
	int nfd = real(fd, addr, addrlen);
	if (nfd >= 0 && nfd < FD_TABLE_SIZE)
		g_fdKind[nfd].store(FD_UNKNOWN, std::memory_order_relaxed);
	return nfd;
}

int accept4(int fd, struct sockaddr *addr, socklen_t *addrlen, int flags)
{
	REAL(int, accept4, (int, struct sockaddr *, socklen_t *, int));
	int nfd = real(fd, addr, addrlen, flags);
	if (nfd >= 0 && nfd < FD_TABLE_SIZE)
		g_fdKind[nfd].store(FD_UNKNOWN, std::memory_order_relaxed);
	return nfd;
}

}
