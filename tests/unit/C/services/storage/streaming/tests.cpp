/*
 * Fledge storage reading-stream hang reproduction tests.
 *
 * Released under the Apache 2.0 Licence
 *
 * These tests host the real storage service StorageApi + StreamHandler in
 * process, load the real sqlitelb / sqlite storage plugins and drive them with
 * the real StorageClient compiled with ENABLE_STREAMING=1. They try to trigger
 * three theories for the storage stream hang:
 *
 *  (a) a short writev() in StorageClient::streamReadings is not resumed, the
 *      caller resends the block and the server desynchronises;
 *  (b) a block of exactly RDS_BLOCK (10000) readings never returns the server
 *      state machine to BlkHdr;
 *  (c) a single reading larger than the TCP receive buffer can never be
 *      completely available() in RdBody, so server and client deadlock.
 *
 * Each case runs in a forked child process with a watchdog. A case that does
 * not reach a consistent end state inside the timeout is reported as
 * HANG_TIMEOUT and fails the test. Every case appends START/END lines with
 * timings to $STREAM_REPRO_LOG (default /tmp/fledge-build/stream-repro.log).
 *
 * See STREAMING_REPRO.md in this directory.
 */
#include <gtest/gtest.h>

#include <sys/socket.h>
#include <sys/ioctl.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/time.h>
#include <linux/sockios.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <poll.h>
#include <signal.h>
#include <dlfcn.h>
#include <dirent.h>
#include <unistd.h>
#include <fcntl.h>
#include <pthread.h>
#include <errno.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstring>
#include <ctime>
#include <fstream>
#include <functional>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

// Everything storage_api.h / stream_handler.h depend upon is included first so
// that the private->public trick below only changes the access of the
// classes whose internal state the tests need to observe (StorageClient's
// m_streaming, StorageApi's streamHandler and the StreamHandler::Stream
// protocol state machine). Nothing is modified through it.
#include <server_http.hpp>
#include <client_http.hpp>
#include <logger.h>
#include <reading.h>
#include <reading_set.h>
#include <datapoint.h>
#include <resultset.h>
#include <purge_result.h>
#include <query.h>
#include <insert.h>
#include <json_properties.h>
#include <expression.h>
#include <update_modifier.h>
#define private public
#include <storage_client.h>
#undef private
#include <plugin_manager.h>
#include <management_api.h>
#include <storage_plugin.h>
#include <storage_stats.h>
#include <storage_registry.h>
#include <perfmonitors.h>
#include <reading_stream.h>
#define private public
#include <stream_handler.h>
#include <storage_api.h>
#undef private

using namespace std;

typedef StreamHandler::Stream ServerStream;

/* ------------------------------------------------------------------------ */
/* Configuration                                                            */
/* ------------------------------------------------------------------------ */

static int envInt(const char *name, int dflt)
{
	const char *v = getenv(name);
	return (v && *v) ? atoi(v) : dflt;
}

static string envStr(const char *name, const string& dflt)
{
	const char *v = getenv(name);
	return (v && *v) ? string(v) : dflt;
}

static int caseTimeoutSec()	{ return envInt("STREAM_REPRO_TIMEOUT", 25); }
static int sweepTimeoutSec()	{ return envInt("STREAM_REPRO_SWEEP_TIMEOUT", 10); }
static string logPath()		{ return envStr("STREAM_REPRO_LOG", "/tmp/fledge-build/stream-repro.log"); }
static string workRoot()	{ return envStr("STREAM_REPRO_WORKDIR", "/tmp/fledge-build/stream-repro"); }

static string isoNow()
{
	struct timeval tv;
	gettimeofday(&tv, NULL);
	struct tm tm;
	gmtime_r(&tv.tv_sec, &tm);
	char buf[64];
	strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", &tm);
	char out[80];
	snprintf(out, sizeof(out), "%s.%03ldZ", buf, (long)(tv.tv_usec / 1000));
	return out;
}

static double monoNow()
{
	return chrono::duration<double>(chrono::steady_clock::now().time_since_epoch()).count();
}

/* One directory per test binary invocation so nothing ever has to be deleted */
static const string& runDir()
{
	static string dir;
	if (dir.empty())
	{
		time_t t = time(0);
		struct tm tm;
		localtime_r(&t, &tm);
		char buf[64];
		strftime(buf, sizeof(buf), "%Y%m%d-%H%M%S", &tm);
		dir = workRoot() + "/run-" + buf + "-" + to_string(getpid());
	}
	return dir;
}

static void mkdirs(const string& path)
{
	string cur;
	stringstream ss(path);
	string part;
	while (getline(ss, part, '/'))
	{
		if (part.empty()) { cur += "/"; continue; }
		cur += part + "/";
		mkdir(cur.c_str(), 0755);
	}
}

static void appendLog(const string& line)
{
	string path = logPath();
	size_t slash = path.rfind('/');
	if (slash != string::npos)
		mkdirs(path.substr(0, slash));
	ofstream f(path, ios::app);
	f << line << endl;
	cout << line << endl;
}

/* ------------------------------------------------------------------------ */
/* writev() interposer: records every writev() result so short writes from  */
/* StorageClient::streamReadings are directly observable.                   */
/* ------------------------------------------------------------------------ */

struct WritevRecord {
	int	fd;
	size_t	requested;
	ssize_t	returned;
	int	err;
};
static mutex			g_writevMutex;
static vector<WritevRecord>	g_writevLog;
/*
 * Optional pacing of the client stream writes (test-side timing only, the
 * bytes written are untouched). Used to keep the server's receive queue
 * short so that the (b) block-boundary logic can be reached without the
 * receive-window deadlock of (c) getting in first.
 */
static atomic<int>		g_paceFd(-1);
static atomic<int>		g_paceUs(0);

extern "C" ssize_t writev(int fd, const struct iovec *iov, int iovcnt)
{
	typedef ssize_t (*writev_t)(int, const struct iovec *, int);
	static writev_t real = (writev_t)dlsym(RTLD_NEXT, "writev");
	size_t req = 0;
	for (int i = 0; i < iovcnt; i++)
		req += iov[i].iov_len;
	ssize_t r = real(fd, iov, iovcnt);
	int e = errno;
	{
		lock_guard<mutex> g(g_writevMutex);
		g_writevLog.push_back({fd, req, r, r < 0 ? e : 0});
	}
	if (fd == g_paceFd && g_paceUs > 0)
		usleep(g_paceUs);
	errno = e;
	return r;
}

/* ------------------------------------------------------------------------ */
/* Child-side harness                                                       */
/* ------------------------------------------------------------------------ */

static atomic<int>	g_sigpipeCount(0);
static atomic<int>	g_sigusr1Count(0);
static void onSigpipe(int) { g_sigpipeCount++; }
static void onSigusr1(int) { g_sigusr1Count++; }

/* Flags raised by the log interceptor */
static atomic<int>	g_logDesync(0);		// server: "incorrect header found"
static atomic<int>	g_logShortWrite(0);	// client: "Write of block short"
static atomic<int>	g_logStreamClosed(0);	// client noticed stream closed
static atomic<int>	g_logServerShortRead(0);// server: "Short read for reading"
static atomic<int>	g_logNotEnoughBody(0);	// server: waiting in RdBody
static atomic<int>	g_logTooMany(0);	// server: "Too many readings in block"
static FILE		*g_fledgeLog = NULL;
static mutex		g_fledgeLogMutex;
static vector<string>	g_interesting;		// first N notable log lines

static void interceptor(Logger::LogLevel, const string& msg, void *)
{
	if (msg.find("incorrect header found") != string::npos)	g_logDesync++;
	if (msg.find("Write of block short") != string::npos)	g_logShortWrite++;
	if (msg.find("closed stream unexpectedly") != string::npos ||
	    msg.find("Stream has been closed") != string::npos)	g_logStreamClosed++;
	if (msg.find("Short read for reading") != string::npos)	g_logServerShortRead++;
	if (msg.find("Not enough bytes") != string::npos &&
	    msg.find("for reading ") != string::npos &&
	    msg.find("reading header") == string::npos)		g_logNotEnoughBody++;
	if (msg.find("Too many readings") != string::npos)	g_logTooMany++;
	lock_guard<mutex> g(g_fledgeLogMutex);
	if (g_fledgeLog)
	{
		fprintf(g_fledgeLog, "%s %s\n", isoNow().c_str(), msg.c_str());
		fflush(g_fledgeLog);
	}
	bool notable = msg.find("ERROR") == 0 || msg.find("FATAL") == 0 ||
		msg.find("Write of block") != string::npos ||
		msg.find("Failed to write block header") != string::npos;
	if (notable && g_interesting.size() < 12)
		g_interesting.push_back(msg);
}

/* Write key=value result lines to the parent */
class Reporter {
	public:
		Reporter(int fd) : m_fd(fd) {}
		void kv(const string& k, const string& v)
		{
			lock_guard<mutex> g(m_mutex);
			string line = k + "=" + v + "\n";
			for (auto& c : line) if (c == '\0') c = ' ';
			// keep one record per line
			for (size_t i = 0; i + 1 < line.size(); i++) if (line[i] == '\n') line[i] = ' ';
			ssize_t off = 0;
			while (off < (ssize_t)line.size())
			{
				ssize_t n = ::write(m_fd, line.data() + off, line.size() - off);
				if (n <= 0) break;
				off += n;
			}
		}
		void note(const string& v) { kv("note", isoNow() + " " + v); }
	private:
		int	m_fd;
		mutex	m_mutex;
};

static string fmt(const char *f, ...)
{
	char buf[2048];
	va_list ap;
	va_start(ap, f);
	vsnprintf(buf, sizeof(buf), f, ap);
	va_end(ap);
	return buf;
}

static const char *protoName(int s)
{
	switch (s) { case 0: return "BlkHdr"; case 1: return "RdHdr"; case 2: return "RdBody"; }
	return "?";
}
static const char *statusName(int s)
{
	switch (s) { case 0: return "Closed"; case 1: return "Listen"; case 2: return "AwaitingToken"; case 3: return "Connected"; }
	return "?";
}

struct Ctx {
	string		plugin;
	string		caseName;
	string		dir;
	Reporter	*rep;
	StorageApi	*api;
	StorageClient	*client;	// streaming client (ENABLE_STREAMING=1)
	StorageClient	*queryClient;	// plain HTTP client for verification
	atomic<pid_t>	clientTid;
	atomic<int>	inAppend;
	atomic<double>	appendStart;
	atomic<const char *> phase;
	int		clientFd;
	unsigned long	expectedRows;	// readings in appends that returned true
	unsigned long	blocksSent;	// streamReadings calls that started a block
	double		deadline;	// monotonic seconds
	string		outcome;
	Ctx() : rep(NULL), api(NULL), client(NULL), queryClient(NULL), clientTid(0),
		inAppend(0), appendStart(0), phase("init"), clientFd(-1), expectedRows(0),
		blocksSent(0), deadline(0) {}
};

static ServerStream *serverStream(Ctx& c)
{
	StreamHandler *h = c.api->streamHandler;
	if (!h)
		return NULL;
	// Benign race: m_streams only changes when a stream is created
	if (h->m_streams.empty())
		return NULL;
	return h->m_streams.back();
}

static int sockInt(int fd, int level, int opt)
{
	int v = -1;
	socklen_t l = sizeof(v);
	if (getsockopt(fd, level, opt, &v, &l) < 0)
		return -1;
	return v;
}

static int ioctlInt(int fd, unsigned long req)
{
	int v = -1;
	if (fd < 0 || ioctl(fd, req, &v) < 0)
		return -1;
	return v;
}

static string readFile(const string& path)
{
	ifstream f(path);
	string s;
	getline(f, s);
	return s;
}

static string serverStateString(Ctx& c)
{
	ServerStream *s = serverStream(c);
	if (!s)
		return "server stream: none";
	int sfd = s->m_socket;
	bool open = fcntl(sfd, F_GETFD) != -1;
	return fmt("server stream: status=%s proto=%s blockNo=%u readingNo=%u blockSize=%u "
		"readingSize=%zu port=%u fd=%d fdOpen=%d serverFIONREAD=%d serverSO_RCVBUF=%d "
		"clientSIOCOUTQ=%d clientSO_SNDBUF=%d",
		statusName((int)s->m_status), protoName((int)s->m_protocolState),
		s->m_blockNo, s->m_readingNo, s->m_blockSize, s->m_readingSize, s->m_port,
		sfd, open ? 1 : 0, open ? ioctlInt(sfd, FIONREAD) : -1,
		open ? sockInt(sfd, SOL_SOCKET, SO_RCVBUF) : -1,
		ioctlInt(c.clientFd, SIOCOUTQ), c.clientFd >= 0 ? sockInt(c.clientFd, SOL_SOCKET, SO_SNDBUF) : -1);
}

static string clientThreadState(Ctx& c)
{
	pid_t tid = c.clientTid;
	if (!tid)
		return "client thread: unknown";
	string base = fmt("/proc/self/task/%d/", (int)tid);
	string sc = readFile(base + "syscall");
	string wchan = readFile(base + "wchan");
	string nr = sc.substr(0, sc.find(' '));
	string name = nr == "20" ? "writev" : nr == "1" ? "write" : nr == "0" ? "read" :
		nr == "7" ? "poll" : nr == "232" ? "epoll_wait" : nr == "202" ? "futex" : nr;
	return fmt("client thread tid=%d inReadingAppend=%d (for %.1fs) phase=%s syscall=%s(%s) wchan=%s",
		(int)tid, (int)c.inAppend, c.inAppend ? monoNow() - c.appendStart : 0.0,
		(const char *)c.phase, name.c_str(), nr.c_str(), wchan.c_str());
}

static string writevSummary(Ctx& c)
{
	lock_guard<mutex> g(g_writevMutex);
	int calls = 0, shortw = 0, fails = 0;
	size_t maxReq = 0;
	string shorts;
	for (auto& w : g_writevLog)
	{
		if (c.clientFd < 0 || w.fd != c.clientFd)
			continue;
		calls++;
		maxReq = max(maxReq, w.requested);
		if (w.returned < 0)
		{
			fails++;
			shorts += fmt(" [-1 errno=%d %s of %zu]", w.err, strerror(w.err), w.requested);
		}
		else if ((size_t)w.returned < w.requested)
		{
			shortw++;
			if (shortw <= 5)
				shorts += fmt(" [short %zd of %zu]", w.returned, w.requested);
		}
	}
	return fmt("stream writev calls=%d short=%d failed=%d maxRequested=%zu%s",
			calls, shortw, fails, maxReq, shorts.c_str());
}

static int shortWritevCount(Ctx& c)
{
	lock_guard<mutex> g(g_writevMutex);
	int n = 0;
	for (auto& w : g_writevLog)
		if (w.fd == c.clientFd && w.returned >= 0 && (size_t)w.returned < w.requested)
			n++;
	return n;
}

/* writev() calls on the stream that did not transfer the whole request (short or -1) */
static int incompleteWritevCount(Ctx& c)
{
	lock_guard<mutex> g(g_writevMutex);
	int n = 0;
	for (auto& w : g_writevLog)
		if (w.fd == c.clientFd && (w.returned < 0 || (size_t)w.returned < w.requested))
			n++;
	return n;
}

/* Find our client-side stream socket: the socket whose peer port is the stream port */
static int findClientFd(uint16_t port)
{
	DIR *d = opendir("/proc/self/fd");
	if (!d)
		return -1;
	int found = -1;
	struct dirent *e;
	while ((e = readdir(d)) != NULL)
	{
		int fd = atoi(e->d_name);
		if (fd <= 2)
			continue;
		struct sockaddr_in a;
		socklen_t l = sizeof(a);
		if (getpeername(fd, (struct sockaddr *)&a, &l) == 0 && a.sin_family == AF_INET &&
		    ntohs(a.sin_port) == port)
		{
			found = fd;
			break;
		}
	}
	closedir(d);
	return found;
}

/* Kernel view of both ends of the stream socket (window, skmem, rcv_mss...) */
static string ssDump(Ctx& c)
{
	ServerStream *s = serverStream(c);
	if (!s)
		return "ss: no stream";
	string cmd = fmt("ss -tnmiH '( sport = :%u or dport = :%u )' 2>&1", s->m_port, s->m_port);
	FILE *p = popen(cmd.c_str(), "r");
	if (!p)
		return "ss: popen failed";
	string out;
	char buf[1024];
	while (fgets(buf, sizeof(buf), p))
	{
		string l = buf;
		// squeeze whitespace
		string q;
		bool sp = false;
		for (char ch : l)
		{
			if (ch == '\n' || ch == '\t' || ch == ' ')
			{
				if (!sp) q += ' ';
				sp = true;
			}
			else
			{
				q += ch;
				sp = false;
			}
		}
		out += q + "| ";
	}
	pclose(p);
	return "ss: " + out;
}

static vector<Reading *> makeReadings(const string& asset, int n, size_t payloadBytes, int spacingUs = 1000)
{
	static long seq = 0;
	vector<Reading *> v;
	v.reserve(n);
	struct timeval base;
	gettimeofday(&base, NULL);
	string payload(payloadBytes, 'x');
	for (int i = 0; i < n; i++)
	{
		vector<Datapoint *> dps;
		DatapointValue sv((long)seq++);
		dps.push_back(new Datapoint("seq", sv));
		if (payloadBytes)
		{
			DatapointValue pv(payload);
			dps.push_back(new Datapoint("blob", pv));
		}
		Reading *r = new Reading(asset, dps);
		struct timeval tv = base;
		long usec = (long)tv.tv_usec + (long)i * spacingUs;
		tv.tv_sec += usec / 1000000;
		tv.tv_usec = usec % 1000000;
		r->setUserTimestamp(tv);
		v.push_back(r);
	}
	return v;
}

static void freeReadings(vector<Reading *>& v)
{
	for (auto r : v)
		delete r;
	v.clear();
}

/* Call StorageClient::readingAppend and record the result */
static bool doAppend(Ctx& c, const char *label, const vector<Reading *>& rds)
{
	c.phase = label;
	c.appendStart = monoNow();
	c.inAppend = 1;
	bool wasStreaming = c.client->m_streaming;
	bool ok = c.client->readingAppend(rds);
	double el = monoNow() - c.appendStart;
	c.inAppend = 0;
	if (wasStreaming || c.client->m_streaming)
		c.blocksSent++;
	if (ok)
		c.expectedRows += rds.size();
	c.rep->note(fmt("append[%s] readings=%zu returned=%s elapsed=%.3fs clientStreaming=%d",
			label, rds.size(), ok ? "true" : "false", el, (int)c.client->m_streaming));
	return ok;
}

enum SyncState { SYNCED, SERVER_CLOSED, STUCK };

/*
 * Wait for the server to consume everything the client sent and return to
 * the BlkHdr state with the expected number of blocks seen.
 */
static SyncState waitServerSync(Ctx& c, double until)
{
	while (monoNow() < until)
	{
		ServerStream *s = serverStream(c);
		if (s)
		{
			int sfd = s->m_socket;
			if (g_logDesync || s->m_status == 0 || fcntl(sfd, F_GETFD) == -1)
				return SERVER_CLOSED;
			if (s->m_status == 3 && s->m_protocolState == 0 &&
			    s->m_blockNo == c.blocksSent &&
			    ioctlInt(sfd, FIONREAD) == 0 &&
			    ioctlInt(c.clientFd, SIOCOUTQ) == 0)
			{
				// make sure it is stable
				this_thread::sleep_for(chrono::milliseconds(200));
				if (s->m_protocolState == 0 && s->m_blockNo == c.blocksSent &&
				    ioctlInt(sfd, FIONREAD) == 0)
					return SYNCED;
			}
		}
		this_thread::sleep_for(chrono::milliseconds(50));
	}
	return STUCK;
}

static long countRows(Ctx& c)
{
	try {
		ReadingSet *rs = c.queryClient->readingFetch(1, 1000000);
		if (!rs)
			return -1;
		long n = (long)rs->getCount();
		delete rs;
		return n;
	} catch (exception& e) {
		c.rep->note(string("readingFetch threw: ") + e.what());
		return -1;
	} catch (...) {
		return -1;
	}
}

/*
 * Common end-of-case evaluation: wait for the stream to be in sync, then
 * check that the rows the client believes were stored actually were.
 */
static string finish(Ctx& c, double syncBudgetSec = -1)
{
	c.phase = "wait-sync";
	double until = c.deadline - 1.5;
	if (syncBudgetSec > 0)
		until = min(until, monoNow() + syncBudgetSec);
	SyncState st = waitServerSync(c, until);
	c.rep->note(serverStateString(c));
	c.rep->note(ssDump(c));
	c.rep->note(writevSummary(c));
	c.rep->note(fmt("log flags: serverDesync=%d clientShortWrite=%d clientSawClose=%d "
		"serverShortRead=%d serverWaitingRdBody=%d tooManyReadings=%d SIGPIPE=%d",
		(int)g_logDesync, (int)g_logShortWrite, (int)g_logStreamClosed,
		(int)g_logServerShortRead, (int)g_logNotEnoughBody, (int)g_logTooMany,
		(int)g_sigpipeCount));
	if (st == STUCK)
	{
		c.rep->note("server never returned to BlkHdr with all bytes consumed before the timeout");
		return "HANG_TIMEOUT";
	}
	if (st == SERVER_CLOSED)
	{
		this_thread::sleep_for(chrono::milliseconds(1000));
		long rows = countRows(c);
		c.rep->note(fmt("after desync: rows fetched via readingFetch=%ld, readings in appends that returned true=%lu",
				rows, c.expectedRows));
		return "DESYNC";
	}
	c.phase = "count-rows";
	long rows = countRows(c);
	c.rep->note(fmt("rows fetched via readingFetch=%ld expected(appends that returned true)=%lu",
			rows, c.expectedRows));
	if (rows < (long)c.expectedRows)
		return "NOT_STORED";
	return "PASS";
}

/* Open the stream with a small fast block and locate the sockets */
static bool openStream(Ctx& c)
{
	vector<Reading *> rds = makeReadings("repro_opener", 30, 32, 1000);
	bool ok = doAppend(c, "opener", rds);
	freeReadings(rds);
	ServerStream *s = serverStream(c);
	if (!c.client->m_streaming || !s)
	{
		c.rep->note("stream was not opened by StorageClient::readingAppend (ENABLE_STREAMING not active?)");
		return false;
	}
	c.clientFd = findClientFd(s->m_port);
	c.rep->note(fmt("stream opened: port=%u clientFd=%d serverFd=%d opener returned=%d",
			s->m_port, c.clientFd, s->m_socket, ok));
	SyncState st = waitServerSync(c, monoNow() + 2);
	c.rep->note(string("after opener: ") + serverStateString(c));
	if (st == STUCK)
	{
		// Seen intermittently: the token header and the first block arrive in
		// the same EPOLLET edge, handleEvent() returns after the token exchange
		// without draining the socket, so the first block is only processed
		// when more data arrives. Record it and carry on; the next block
		// provides the edge.
		ServerStream *s2 = serverStream(c);
		if (s2 && s2->m_protocolState == 0 && s2->m_blockNo == 0 && ioctlInt(s2->m_socket, FIONREAD) > 0)
			c.rep->note("OBSERVED token-edge stall: opener block left unread in the socket after the token exchange");
		c.rep->note(ssDump(c));
	}
	return st != SERVER_CLOSED;
}

/* ---------------------------- scenarios --------------------------------- */

typedef function<string(Ctx&)> Scenario;

static void shrinkSndbuf(Ctx& c, int bytes)
{
	setsockopt(c.clientFd, SOL_SOCKET, SO_SNDBUF, &bytes, sizeof(bytes));
	c.rep->note(fmt("client SO_SNDBUF set to %d (kernel reports %d)", bytes,
				sockInt(c.clientFd, SOL_SOCKET, SO_SNDBUF)));
}

/*
 * (a) natural: default socket buffers, chunks of ~100KB per writev() with
 * 1KB readings, no signals. Records whether writev ever returns short.
 */
static string scenarioPartialNatural(Ctx& c)
{
	if (!openStream(c)) return "SETUP_ERROR";
	for (int b = 0; b < 5; b++)
	{
		vector<Reading *> rds = makeReadings("repro_a_natural", 1000, 1024, 10);
		doAppend(c, "large-block", rds);
		freeReadings(rds);
	}
	string o = finish(c);
	if (shortWritevCount(c) == 0)
		c.rep->note("no short writev observed: blocking writev completed every request");
	return o;
}

/*
 * (c) variant: the same receive-side wait as (c) but triggered with modest
 * 16KB readings. Shrinking the client SO_SNDBUF makes the sender emit many
 * small segments; their kernel memory (truesize) fills the server SO_RCVBUF
 * before a whole 16KB reading is available(), the window closes and neither
 * side ever moves again.
 */
static string scenarioSmallSegments(Ctx& c)
{
	if (!openStream(c)) return "SETUP_ERROR";
	shrinkSndbuf(c, 4096);
	for (int b = 0; b < 3; b++)
	{
		vector<Reading *> rds = makeReadings("repro_c_segments", 250, 16 * 1024, 100);
		doAppend(c, "large-block", rds);
		freeReadings(rds);
	}
	return finish(c);
}

/*
 * (a) forced: small (512 byte) readings, shrunk client SO_SNDBUF so that
 * writev() blocks, and the client thread is hit by a storm of
 * SIGUSR1 (handler installed without SA_RESTART) while it is blocked in
 * writev. Linux then returns the number of bytes already queued, i.e. a
 * genuine kernel short write. We then behave like Ingest::processQueue and
 * resend the same vector, then send one more block.
 */
static string scenarioPartialInterrupted(Ctx& c)
{
	if (!openStream(c)) return "SETUP_ERROR";
	shrinkSndbuf(c, 4096);
	pthread_t self = pthread_self();
	bool gotShort = false;
	vector<Reading *> failed;
	for (int attempt = 0; attempt < 5 && !gotShort; attempt++)
	{
		vector<Reading *> rds = makeReadings("repro_a_interrupt", 1000, 512, 10);
		int before = incompleteWritevCount(c);
		atomic<bool> storm(true);
		thread stormer([&]() {
			while (storm)
			{
				pthread_kill(self, SIGUSR1);
				this_thread::sleep_for(chrono::microseconds(200));
			}
		});
		bool ok = doAppend(c, "interrupted-block", rds);
		storm = false;
		stormer.join();
		// A short writev, or a writev failing with EINTR after the block
		// header and earlier chunks were sent, both leave a partial block on
		// the wire while readingAppend() returns false.
		if (!ok && incompleteWritevCount(c) > before)
		{
			gotShort = true;
			failed = rds;
		}
		else
			freeReadings(rds);
	}
	c.rep->note(fmt("SIGUSR1 delivered=%d", (int)g_sigusr1Count));
	if (!gotShort)
	{
		c.rep->note(writevSummary(c));
		c.rep->note("could not provoke an incomplete writev (short or EINTR) mid-block from the client");
		finish(c, 5);
		return "INCONCLUSIVE";
	}
	c.rep->note(string("after incomplete writev (") + (shortWritevCount(c) ? "short" : "EINTR") +
			"): " + serverStateString(c));
	// Ingest::processQueue keeps the failed vector on m_resendQueues and resends it
	doAppend(c, "resend-same-vector", failed);
	freeReadings(failed);
	vector<Reading *> more = makeReadings("repro_a_after", 30, 32, 1000);
	doAppend(c, "next-block", more);
	freeReadings(more);
	return finish(c);
}

static string scenarioBlockOf(Ctx& c, int count, bool paced)
{
	if (!openStream(c)) return "SETUP_ERROR";
	if (paced)
	{
		g_paceFd = c.clientFd;
		g_paceUs = 3000;
		c.rep->note("client stream writev paced at 3ms per 99-reading chunk (timing only)");
	}
	else
		c.rep->note("client stream writes unpaced (burst)");
	vector<Reading *> big = makeReadings("repro_b", count, 16, 50);
	doAppend(c, "big-block", big);
	freeReadings(big);
	c.rep->note(string("after big block: ") + serverStateString(c));
	for (int i = 0; i < 3; i++)
	{
		this_thread::sleep_for(chrono::milliseconds(300));
		vector<Reading *> more = makeReadings("repro_b_after", 50, 16, 1000);
		doAppend(c, "following-block", more);
		freeReadings(more);
	}
	return finish(c);
}

static string scenarioSingleReading(Ctx& c, size_t payload)
{
	if (!openStream(c)) return "SETUP_ERROR";
	vector<Reading *> rds = makeReadings("repro_c", 1, payload);
	c.rep->note(fmt("sending 1 reading with a %zu byte payload (serverSO_RCVBUF=%d, tcp_rmem=%s)",
			payload, serverStream(c) ? sockInt(serverStream(c)->m_socket, SOL_SOCKET, SO_RCVBUF) : -1,
			readFile("/proc/sys/net/ipv4/tcp_rmem").c_str()));
	doAppend(c, "single-reading", rds);
	freeReadings(rds);
	vector<Reading *> more = makeReadings("repro_c_after", 30, 32, 1000);
	doAppend(c, "following-block", more);
	freeReadings(more);
	return finish(c);
}

/* -------------------------- child process ------------------------------- */

static int childMain(const string& plugin, const string& caseName, const string& dir,
		     Scenario fn, int timeoutSec, int outFd)
{
	Reporter rep(outFd);
	struct sigaction sa;
	memset(&sa, 0, sizeof(sa));
	sa.sa_handler = onSigpipe;
	sigaction(SIGPIPE, &sa, NULL);
	sa.sa_handler = onSigusr1;
	sa.sa_flags = 0;	// no SA_RESTART
	sigaction(SIGUSR1, &sa, NULL);

	setenv("FLEDGE_DATA", dir.c_str(), 1);
	g_fledgeLog = fopen((dir + "/fledge.log").c_str(), "w");

	Logger *logger = new Logger("StreamRepro");
	logger->setMinLevel("info");
	logger->registerInterceptor(Logger::LogLevel::ERROR, interceptor, NULL);
	logger->registerInterceptor(Logger::LogLevel::WARNING, interceptor, NULL);
	logger->registerInterceptor(Logger::LogLevel::INFO, interceptor, NULL);
	logger->registerInterceptor(Logger::LogLevel::FATAL, interceptor, NULL);

	Ctx c;
	c.plugin = plugin;
	c.caseName = caseName;
	c.dir = dir;
	c.rep = &rep;
	c.deadline = monoNow() + timeoutSec;

	PluginManager *manager = PluginManager::getInstance();
	manager->setPluginType(PLUGIN_TYPE_ID_STORAGE);
	PLUGIN_HANDLE handle = manager->loadPlugin(plugin, PLUGIN_TYPE_STORAGE);
	if (!handle)
	{
		rep.note("failed to load storage plugin " + plugin + " (is FLEDGE_ROOT set to a built tree?)");
		rep.kv("outcome", "SETUP_ERROR");
		return 2;
	}
	StoragePlugin *sp = new StoragePlugin(plugin, handle);
	rep.note(fmt("plugin %s loaded, stream support=%d", plugin.c_str(), (int)sp->hasStreamSupport()));

	ManagementApi *mgmt = new ManagementApi("StreamRepro", 0);
	(void)mgmt;
	StorageApi *api = new StorageApi(0, 2, 2);
	api->setPlugin(sp);
	api->initResources();
	api->start();
	unsigned short port = 0;
	for (int i = 0; i < 100 && port == 0; i++)
	{
		try {
			// throws until the acceptor has been opened by the server thread
			port = api->getListenerPort();
		} catch (...) {
			port = 0;
		}
		if (!port)
			this_thread::sleep_for(chrono::milliseconds(50));
	}
	if (!port)
	{
		rep.kv("outcome", "SETUP_ERROR");
		rep.note("storage API did not start");
		return 2;
	}
	rep.note(fmt("storage API listening on %u", port));
	c.api = api;
	c.client = new StorageClient("localhost", port);
	c.queryClient = new StorageClient("localhost", port);

	mutex m;
	condition_variable cv;
	bool done = false;
	string outcome;
	thread worker([&]() {
		c.clientTid = (pid_t)syscall(SYS_gettid);
		string o;
		try {
			o = fn(c);
		} catch (exception& e) {
			rep.note(string("scenario threw: ") + e.what());
			o = "ERROR";
		}
		lock_guard<mutex> g(m);
		outcome = o;
		done = true;
		cv.notify_all();
	});

	unique_lock<mutex> lk(m);
	bool finished = cv.wait_until(lk, chrono::steady_clock::now() +
			chrono::milliseconds((long)((c.deadline - monoNow()) * 1000)),
			[&]() { return done; });
	if (!finished)
	{
		// Watchdog: the scenario thread is stuck. Gather evidence and bail out.
		rep.note("WATCHDOG: case did not complete inside the timeout");
		rep.note(clientThreadState(c));
		rep.note(serverStateString(c));
		rep.note(ssDump(c));
		rep.note(writevSummary(c));
		rep.note(fmt("log flags: serverDesync=%d clientShortWrite=%d clientSawClose=%d "
			"serverShortRead=%d serverWaitingRdBody=%d SIGPIPE=%d",
			(int)g_logDesync, (int)g_logShortWrite, (int)g_logStreamClosed,
			(int)g_logServerShortRead, (int)g_logNotEnoughBody, (int)g_sigpipeCount));
		{
			lock_guard<mutex> g(g_fledgeLogMutex);
			for (auto& s : g_interesting)
				rep.note("log: " + s);
		}
		rep.kv("outcome", "HANG_TIMEOUT");
		fflush(NULL);
		_exit(3);
	}
	this_thread::sleep_for(chrono::milliseconds(100));	// let the log interceptor drain
	{
		lock_guard<mutex> g(g_fledgeLogMutex);
		for (auto& s : g_interesting)
			rep.note("log: " + s);
	}
	rep.kv("outcome", outcome);
	fflush(NULL);
	_exit(0);
}

/* -------------------------- parent side --------------------------------- */

struct CaseResult {
	string		outcome;
	double		elapsed;
	vector<string>	notes;
	string		exitInfo;
};

static string sqliteCli()
{
	const char *root = getenv("FLEDGE_ROOT");
	if (root)
	{
		string p = string(root) + "/plugins/storage/sqlite/sqlite3";
		if (access(p.c_str(), X_OK) == 0)
			return p;
	}
	return "sqlite3";
}

/* Create the fledge and readings databases for the plugin, like scripts/plugins/storage/<plugin>.sh */
static bool createDatabases(const string& plugin, const string& dir, string& err)
{
	string scripts = string(STREAM_REPRO_REPO_ROOT) + "/scripts/plugins/storage/" + plugin;
	mkdirs(dir + "/etc");
	string cli = sqliteCli();
	string readingsFile = plugin == "sqlite" ? "readings_1.db" : "readings.db";
	string readingsAlias = plugin == "sqlite" ? "readings_1" : "readings";
	string cmd1 = "cd '" + dir + "' && printf \"PRAGMA page_size = 4096;\\nATTACH DATABASE '" + dir +
		"/fledge.db' AS 'fledge';\\n.read '" + scripts + "/init.sql'\\n.quit\\n\" | " + cli +
		" '" + dir + "/fledge.db' > '" + dir + "/init.out' 2>&1";
	string cmd2 = "cd '" + dir + "' && printf \"PRAGMA page_size = 4096;\\nATTACH DATABASE '" + dir +
		"/" + readingsFile + "' AS '" + readingsAlias + "';\\n.read '" + scripts +
		"/init_readings.sql'\\n.quit\\n\" | " + cli + " '" + dir + "/" + readingsFile +
		"' >> '" + dir + "/init.out' 2>&1";
	if (system(cmd1.c_str()) != 0 || system(cmd2.c_str()) != 0)
	{
		err = "database initialisation failed, see " + dir + "/init.out";
		return false;
	}
	return true;
}

static CaseResult runCase(const string& plugin, const string& caseName, Scenario fn, int timeoutSec)
{
	CaseResult res;
	static int seq = 0;	// unique directory per execution (supports --gtest_repeat)
	string dir = runDir() + "/" + plugin + "/" + caseName + "-" + to_string(++seq);
	mkdirs(dir);
	string start = isoNow();
	double t0 = monoNow();
	appendLog(fmt("%s START plugin=%s case=%s timeout=%ds dir=%s", start.c_str(),
			plugin.c_str(), caseName.c_str(), timeoutSec, dir.c_str()));
	string err;
	if (!createDatabases(plugin, dir, err))
	{
		res.outcome = "SETUP_ERROR";
		res.notes.push_back(err);
	}
	else
	{
		int fds[2];
		if (pipe(fds) != 0)
		{
			res.outcome = "SETUP_ERROR";
			return res;
		}
		fflush(NULL);
		pid_t pid = fork();
		if (pid < 0)
		{
			close(fds[0]);
			close(fds[1]);
			res.outcome = "SETUP_ERROR";
			res.notes.push_back(string("fork failed: ") + strerror(errno));
			res.elapsed = monoNow() - t0;
			return res;
		}
		if (pid == 0)
		{
			// The child must never return into gtest
			int rc = 4;
			close(fds[0]);
			try {
				rc = childMain(plugin, caseName, dir, fn, timeoutSec, fds[1]);
			} catch (exception& e) {
				string m = string("outcome=SETUP_ERROR\nnote=child setup threw: ") + e.what() + "\n";
				if (::write(fds[1], m.data(), m.size()) < 0) {}
			} catch (...) {
				string m = "outcome=SETUP_ERROR\nnote=child setup threw an unknown exception\n";
				if (::write(fds[1], m.data(), m.size()) < 0) {}
			}
			_exit(rc);
		}
		close(fds[1]);
		double hardDeadline = monoNow() + timeoutSec + 5;
		string buf;
		bool killed = false;
		while (true)
		{
			double left = hardDeadline - monoNow();
			if (left <= 0)
			{
				kill(pid, SIGKILL);
				killed = true;
				break;
			}
			struct pollfd p = { fds[0], POLLIN, 0 };
			int r = poll(&p, 1, (int)(left * 1000));
			if (r <= 0)
				continue;
			char tmp[4096];
			ssize_t n = read(fds[0], tmp, sizeof(tmp));
			if (n <= 0)
				break;
			buf.append(tmp, n);
		}
		close(fds[0]);
		int status = 0;
		waitpid(pid, &status, 0);
		stringstream ss(buf);
		string line;
		while (getline(ss, line))
		{
			size_t eq = line.find('=');
			if (eq == string::npos) continue;
			string k = line.substr(0, eq), v = line.substr(eq + 1);
			if (k == "outcome") res.outcome = v;
			else res.notes.push_back(v);
		}
		if (WIFSIGNALED(status))
			res.exitInfo = fmt("child killed by signal %d (%s)%s", WTERMSIG(status),
					strsignal(WTERMSIG(status)), killed ? " by the parent hard timeout" : "");
		else
			res.exitInfo = fmt("child exit status %d", WEXITSTATUS(status));
		if (res.outcome.empty())
			res.outcome = killed ? "HANG_TIMEOUT" : "CRASH";
	}
	res.elapsed = monoNow() - t0;
	for (auto& n : res.notes)
		appendLog("    " + n);
	appendLog("    " + res.exitInfo + "; fledge log: " + dir + "/fledge.log");
	appendLog(fmt("%s END plugin=%s case=%s outcome=%s elapsed=%.3fs (start %s)",
			isoNow().c_str(), plugin.c_str(), caseName.c_str(), res.outcome.c_str(),
			res.elapsed, start.c_str()));
	return res;
}

/* ------------------------------ gtest ----------------------------------- */

struct CaseDef {
	const char	*name;
	const char	*theory;
	Scenario	fn;
};

static const vector<CaseDef>& cases()
{
	static vector<CaseDef> v = {
		{ "a_partial_writev_natural", "a", scenarioPartialNatural },
		{ "a_partial_writev_interrupted_resend", "a", scenarioPartialInterrupted },
		{ "b_exact_10000_block", "b", [](Ctx& c) { return scenarioBlockOf(c, RDS_BLOCK, true); } },
		{ "b_control_9999_block", "b-control", [](Ctx& c) { return scenarioBlockOf(c, RDS_BLOCK - 1, true); } },
		{ "c_oversized_reading_16MB", "c", [](Ctx& c) { return scenarioSingleReading(c, 16 * 1024 * 1024); } },
		{ "c_control_32KB_reading", "c-control", [](Ctx& c) { return scenarioSingleReading(c, 32 * 1024); } },
		{ "c_small_segments_16KB_readings", "c", scenarioSmallSegments },
		{ "c_burst_9999_small_readings", "c", [](Ctx& c) { return scenarioBlockOf(c, RDS_BLOCK - 1, false); } },
	};
	return v;
}

class StreamRepro : public ::testing::TestWithParam<tuple<string, int>> {};

TEST_P(StreamRepro, Case)
{
	const string plugin = get<0>(GetParam());
	const CaseDef& def = cases()[get<1>(GetParam())];
	CaseResult r = runCase(plugin, def.name, def.fn, caseTimeoutSec());
	if (r.outcome == "INCONCLUSIVE")
		GTEST_SKIP() << def.name << " on " << plugin << " was inconclusive, see " << logPath();
	EXPECT_EQ("PASS", r.outcome) << def.name << " (theory " << def.theory << ") on " << plugin
		<< " took " << r.elapsed << "s; details in " << logPath();
}

static string paramName(const ::testing::TestParamInfo<tuple<string, int>>& info)
{
	return get<0>(info.param) + "_" + cases()[get<1>(info.param)].name;
}

INSTANTIATE_TEST_SUITE_P(Plugins, StreamRepro,
		::testing::Combine(::testing::Values(string("sqlitelb"), string("sqlite")),
				   ::testing::Range(0, (int)cases().size())),
		paramName);

/* Threshold sweep for theory (c): the smallest single reading that wedges the stream */
class StreamReproSweep : public ::testing::TestWithParam<tuple<string, int>> {};

TEST_P(StreamReproSweep, SingleReadingSize)
{
	const string plugin = get<0>(GetParam());
	size_t kb = (size_t)get<1>(GetParam());
	string name = fmt("c_sweep_%zuKB", kb);
	CaseResult r = runCase(plugin, name,
			[kb](Ctx& c) { return scenarioSingleReading(c, kb * 1024); }, sweepTimeoutSec());
	EXPECT_EQ("PASS", r.outcome) << name << " on " << plugin << " took " << r.elapsed << "s";
}

static string sweepName(const ::testing::TestParamInfo<tuple<string, int>>& info)
{
	return get<0>(info.param) + "_" + to_string(get<1>(info.param)) + "KB";
}

INSTANTIATE_TEST_SUITE_P(Plugins, StreamReproSweep,
		::testing::Combine(::testing::Values(string("sqlitelb"), string("sqlite")),
				   ::testing::Values(64, 128, 256, 512, 1024, 2048, 4096, 8192)),
		sweepName);

int main(int argc, char **argv)
{
	testing::InitGoogleTest(&argc, argv);
	if (!getenv("FLEDGE_ROOT"))
	{
		cerr << "FLEDGE_ROOT must point at a built Fledge tree (plugins/storage/<name>/lib<name>.so)" << endl;
		return 1;
	}
	appendLog(fmt("%s RUN pid=%d workdir=%s timeout=%ds sweepTimeout=%ds FLEDGE_ROOT=%s",
			isoNow().c_str(), (int)getpid(), runDir().c_str(), caseTimeoutSec(),
			sweepTimeoutSec(), getenv("FLEDGE_ROOT")));
	return RUN_ALL_TESTS();
}
