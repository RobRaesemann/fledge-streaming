/*
 * Fledge storage ingest benchmark.
 *
 * Released under the Apache 2.0 Licence
 *
 * Measures the readings ingest path end to end with the real code:
 *
 *   StorageClient::readingAppend  ->  HTTP POST /storage/reading
 *     ->  StorageApi::readingAppend  ->  storage plugin (sqlitelb / sqlite)
 *
 * One invocation is one run and appends one row to a CSV file. A forked child
 * hosts the real StorageApi and a real storage plugin on a fresh set of
 * databases. The parent is the client: ONE StorageClient, one thread, closed
 * loop, as fast as it will go. Server side timers live in a MAP_SHARED
 * anonymous mapping created before the fork.
 *
 * Nothing in the product is modified. The harness only observes, using
 * "#define private public" around three headers to reach
 * StorageClient::m_streaming, StoragePlugin's function pointers and
 * StorageApi::m_server.
 *
 * See README.md in this directory.
 */
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <signal.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

// Everything the three opened-up headers depend upon is included first so
// that the private->public trick only changes the access of StorageClient,
// StoragePlugin and StorageApi.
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
#include <rapidjson/document.h>
#define private public
#include <storage_client.h>
#undef private
#include <plugin.h>
#include <plugin_manager.h>
#include <management_api.h>
#include <reading_stream.h>
#include <plugin_configuration.h>
#define private public
#include <storage_plugin.h>
#undef private
#include <storage_stats.h>
#include <storage_registry.h>
#include <perfmonitors.h>
#include <stream_handler.h>
#define private public
#include <storage_api.h>
#undef private

// The binary reading codec does not exist yet. When it does the same harness
// measures it, selected at run time with --format binary.
#if defined(__has_include)
# if __has_include(<reading_binary_codec.h>)
#  include <reading_binary_codec.h>
#  define BENCH_HAVE_BINARY_CODEC 1
# endif
#endif
#ifndef BENCH_HAVE_BINARY_CODEC
#define BENCH_HAVE_BINARY_CODEC 0
#endif

#include "wire.h"

/*
 * COUNTER HOOKS (both off by default, switch on from cmake with
 * -DBENCH_HAVE_APPEND_COUNTERS=ON / -DBENCH_HAVE_APPEND_STATS=ON once the
 * product has them):
 *
 *  BENCH_HAVE_APPEND_COUNTERS  StorageApi::getReadingAppendCounters() exists.
 *      The server child copies its atomics into the shared mapping, see
 *      copyProductCounters(). They then fill server_decode_us_per_reading and
 *      server_reencode_us_per_reading.
 *  BENCH_HAVE_BINARY_DIRECT    The optional plugin_reading_append_binary entry point
 *      exists (reading_append_binary.h): time it like plugin_reading_append and
 *      report how the binary appends reached the plugin. Run with
 *      FLEDGE_BINARY_DIRECT=0 in the environment for the binary-envelope arm.
 *      Needs BENCH_HAVE_APPEND_COUNTERS.
 *  BENCH_HAVE_APPEND_STATS     StorageClient::getLastAppendStats() exists.
 *      The client sums encodeSec / requestSec per append, see appendOne.
 */
#ifndef BENCH_HAVE_APPEND_COUNTERS
#define BENCH_HAVE_APPEND_COUNTERS 0
#endif
#ifndef BENCH_HAVE_APPEND_STATS
#define BENCH_HAVE_APPEND_STATS 0
#endif

using namespace std;

#ifndef BENCH_REPO_ROOT
#define BENCH_REPO_ROOT "."
#endif
#ifndef BENCH_DEFAULT_FLEDGE_ROOT
#define BENCH_DEFAULT_FLEDGE_ROOT ""
#endif
#ifndef BENCH_OPT_FLAGS
#define BENCH_OPT_FLAGS "?"
#endif
#ifndef BENCH_STREAM_CLIENT
#define BENCH_STREAM_CLIENT 0
#endif

#define BINARY_CONTENT_TYPE	"application/x-fledge-readings"
#define TIMESTAMP_SPACING_US	10	// user timestamps of consecutive readings

/* ------------------------------------------------------------------------ */
/* Small utilities                                                          */
/* ------------------------------------------------------------------------ */

static inline uint64_t nowNs()
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static double nowSec()
{
	return (double)nowNs() / 1e9;
}

static string fmt(const char *f, ...)
{
	char buf[4096];
	va_list ap;
	va_start(ap, f);
	vsnprintf(buf, sizeof(buf), f, ap);
	va_end(ap);
	return buf;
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

static string runCommand(const string& cmd, int *rc = NULL)
{
	string out;
	FILE *p = popen(cmd.c_str(), "r");
	if (!p)
	{
		if (rc) *rc = -1;
		return out;
	}
	char buf[4096];
	size_t n;
	while ((n = fread(buf, 1, sizeof(buf), p)) > 0)
		out.append(buf, n);
	int st = pclose(p);
	if (rc) *rc = st;
	return out;
}

/* CPU time (user + system, all threads) consumed so far by a process, in seconds */
static double processCpuSec(pid_t pid, const char **how = NULL)
{
	clockid_t cid;
	struct timespec ts;
	if (clock_getcpuclockid(pid, &cid) == 0 && clock_gettime(cid, &ts) == 0)
	{
		if (how) *how = "cpuclock";
		return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
	}
	// Fallback: utime + stime from /proc/<pid>/stat, in clock ticks
	if (how) *how = "procstat";
	ifstream f(fmt("/proc/%d/stat", (int)pid));
	string line;
	getline(f, line);
	size_t rp = line.rfind(')');
	if (rp == string::npos)
		return -1;
	stringstream ss(line.substr(rp + 2));
	string tok;
	unsigned long long utime = 0, stime = 0;
	for (int field = 3; field <= 15 && (ss >> tok); field++)
	{
		if (field == 14) utime = strtoull(tok.c_str(), NULL, 10);
		if (field == 15) stime = strtoull(tok.c_str(), NULL, 10);
	}
	return (double)(utime + stime) / (double)sysconf(_SC_CLK_TCK);
}

static double selfCpuSec()
{
	struct timespec ts;
	clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts);
	return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

/* ------------------------------------------------------------------------ */
/* Options                                                                  */
/* ------------------------------------------------------------------------ */

struct Options {
	string		plugin = "sqlitelb";
	string		payload = "small";
	int		batch = 100;
	string		format = "json";
	string		phase = "dev";
	string		path;			// CSV label, default derived
	int		run = 1;
	string		csv;
	string		workdir = "/tmp/fledge-bench-work";
	double		minSeconds = 3.0;
	long		minAppends = 10;
	double		warmupSeconds = 0.5;
	long		warmupAppends = 2;
	int		timeout = BENCH_STREAM_CLIENT ? 60 : 120;
	int		assets = 1;
	int		apiThreads = 1;		// storage service default "threads"
	int		workerPool = 5;		// storage service default "workerPool"
	int		largeBytes = 8192;	// target toJSON() size of a large reading
	string		notes;
	string		scriptsRoot = BENCH_REPO_ROOT;
	bool		keepDb = false;
	// Sustained mode
	double		sustainSeconds = 0;	// > 0: fixed duration timed window
	double		rate = 0;		// > 0: target readings per second
	double		intervalSeconds = 5.0;	// per interval report
	string		intervalCsv;
	// Stream reference only: wait for the server to drain after every append
	bool		streamSync = false;
};

static void usage()
{
	cout <<
"storage_ingest_bench: one benchmark run of the storage readings ingest path\n"
"\n"
"  --plugin sqlitelb|sqlite     storage plugin (default sqlitelb)\n"
"  --payload small|large        5 datapoints, or ~100 datapoints / ~8 KB JSON\n"
"  --batch N                    readings per readingAppend call (default 100)\n"
"  --format json|binary         sets FLEDGE_READING_FORMAT before the client is created\n"
"  --phase NAME                 CSV phase column (default dev)\n"
"  --path NAME                  CSV path column (default: the format, or stream_ref)\n"
"  --run N                      CSV run column\n"
"  --csv FILE                   append the result row to FILE (header added if empty)\n"
"  --workdir DIR                per run database directories (default /tmp/fledge-bench-work)\n"
"  --min-seconds S              timed window lasts at least S seconds (default 3)\n"
"  --min-appends N              ... and at least N appends (default 10)\n"
"  --warmup-seconds S           warm up, not counted (default 0.5)\n"
"  --warmup-appends N           warm up, not counted (default 2)\n"
"  --timeout S                  watchdog for the whole run (default 120, stream 60)\n"
"  --assets N                   distinct asset codes (default 1)\n"
"  --api-threads N              StorageApi HTTP threads (default 1, the service default)\n"
"  --worker-pool N              StorageApi readings worker pool (default 5, the service default)\n"
"  --large-bytes N              target JSON size of one large reading (default 8192)\n"
"  --scripts-root DIR           tree holding scripts/plugins/storage/<plugin>/init*.sql\n"
"  --notes TEXT                 free text added to the notes column\n"
"\n"
"Sustained mode (drift and stalls):\n"
"  --sustain-seconds S          timed window of exactly S seconds (replaces --min-*)\n"
"  --rate R                     target readings per second (default 0: flat out)\n"
"  --interval-seconds S         report throughput every S seconds (default 5)\n"
"  --interval-csv FILE          append one row per interval to FILE\n"
"\n"
"Old stream reference (storage_ingest_bench_stream only):\n"
"  --stream-sync 1              after each append wait until the plugin has been\n"
"                               handed every reading sent (harness flow control)\n"
"\n"
"Environment: FLEDGE_ROOT (plugins are loaded from $FLEDGE_ROOT/plugins/storage),\n"
"BENCH_KEEP_DB=1 keeps the per run database directory.\n";
}

static bool parseOptions(int argc, char **argv, Options& o)
{
	for (int i = 1; i < argc; i++)
	{
		string a = argv[i];
		if (a == "--help" || a == "-h")
		{
			usage();
			exit(0);
		}
		if (i + 1 >= argc)
		{
			cerr << "missing value for " << a << endl;
			return false;
		}
		string v = argv[++i];
		if (a == "--plugin") o.plugin = v;
		else if (a == "--payload") o.payload = v;
		else if (a == "--batch") o.batch = atoi(v.c_str());
		else if (a == "--format") o.format = v;
		else if (a == "--phase") o.phase = v;
		else if (a == "--path") o.path = v;
		else if (a == "--run") o.run = atoi(v.c_str());
		else if (a == "--csv") o.csv = v;
		else if (a == "--workdir") o.workdir = v;
		else if (a == "--min-seconds") o.minSeconds = atof(v.c_str());
		else if (a == "--min-appends") o.minAppends = atol(v.c_str());
		else if (a == "--warmup-seconds") o.warmupSeconds = atof(v.c_str());
		else if (a == "--warmup-appends") o.warmupAppends = atol(v.c_str());
		else if (a == "--timeout") o.timeout = atoi(v.c_str());
		else if (a == "--assets") o.assets = max(1, atoi(v.c_str()));
		else if (a == "--api-threads") o.apiThreads = max(1, atoi(v.c_str()));
		else if (a == "--worker-pool") o.workerPool = max(1, atoi(v.c_str()));
		else if (a == "--large-bytes") o.largeBytes = atoi(v.c_str());
		else if (a == "--scripts-root") o.scriptsRoot = v;
		else if (a == "--notes") o.notes = v;
		else if (a == "--sustain-seconds") o.sustainSeconds = atof(v.c_str());
		else if (a == "--rate") o.rate = atof(v.c_str());
		else if (a == "--interval-seconds") o.intervalSeconds = max(0.1, atof(v.c_str()));
		else if (a == "--interval-csv") o.intervalCsv = v;
		else if (a == "--stream-sync") o.streamSync = atoi(v.c_str()) != 0;
		else
		{
			cerr << "unknown option " << a << endl;
			return false;
		}
	}
	if (o.payload != "small" && o.payload != "large")
	{
		cerr << "--payload must be small or large" << endl;
		return false;
	}
	if (o.format != "json" && o.format != "binary")
	{
		cerr << "--format must be json or binary" << endl;
		return false;
	}
	if (o.batch < 1)
	{
		cerr << "--batch must be at least 1" << endl;
		return false;
	}
	if (o.path.empty())
		o.path = BENCH_STREAM_CLIENT ? (o.streamSync ? "stream_ref_sync" : "stream_ref") : o.format;
	const char *keep = getenv("BENCH_KEEP_DB");
	o.keepDb = keep && *keep && strcmp(keep, "0") != 0;
	return true;
}

/* ------------------------------------------------------------------------ */
/* State shared between the client (parent) and the server (child)          */
/* ------------------------------------------------------------------------ */

struct Shared {
	atomic<uint64_t>	serverState;	// 0 starting, 1 ready, 2 failed
	atomic<uint64_t>	port;

	// Wrapped POST /storage/reading resource
	atomic<uint64_t>	postCalls;	// requests that reached the resource
	atomic<uint64_t>	postBodyBytes;	// request body bytes as seen by the server
	atomic<uint64_t>	handlerDone;	// requests whose response was released
	atomic<uint64_t>	handlerNs;	// resource entry -> response released
	atomic<uint64_t>	contentTypeChanges;

	// Plugin trampolines
	atomic<uint64_t>	appendCalls, appendNs, appendRows, appendErrors;
	atomic<uint64_t>	streamCalls, streamNs, streamReadings, streamErrors;

	// storage_ingest_bench_record() hook, for timers inside the product code
	atomic<uint64_t>	decodeCalls, decodeNs, reencodeCalls, reencodeNs;

	// Copy of StorageApi::getReadingAppendCounters(), see copyProductCounters()
	atomic<uint64_t>	prodValid;
	atomic<uint64_t>	prodJsonRequests, prodBinaryRequests, prodBinaryRejected;
	atomic<uint64_t>	prodReadingsDecoded, prodBodyBytes;
	atomic<uint64_t>	prodDecodeNs, prodReencodeNs, prodPluginNs, prodHandlerNs;
	atomic<uint64_t>	prodDirectRequests, prodDirectDeclined, prodDirectEnvelopes;
	atomic<uint64_t>	prodDirectEnabled, prodDirectSupported;

	atomic<uint64_t>	logErrors;	// ERROR / FATAL log messages in the server
	char			contentType[128];
	char			firstError[400];
	char			setupError[400];
};

static Shared *g_shared = NULL;

/* A plain copy of the counters, taken while the server is quiescent */
struct Counters {
	uint64_t postCalls, postBodyBytes, handlerDone, handlerNs, contentTypeChanges;
	uint64_t appendCalls, appendNs, appendRows, appendErrors;
	uint64_t streamCalls, streamNs, streamReadings, streamErrors;
	uint64_t decodeCalls, decodeNs, reencodeCalls, reencodeNs;
	uint64_t prodValid, prodJsonRequests, prodBinaryRequests, prodBinaryRejected;
	uint64_t prodReadingsDecoded, prodBodyBytes;
	uint64_t prodDecodeNs, prodReencodeNs, prodPluginNs, prodHandlerNs;
	uint64_t prodDirectRequests, prodDirectDeclined, prodDirectEnvelopes;
	uint64_t prodDirectEnabled, prodDirectSupported;
};

static Counters snapshotCounters()
{
	Counters c;
	Shared *s = g_shared;
	c.postCalls = s->postCalls; c.postBodyBytes = s->postBodyBytes;
	c.handlerDone = s->handlerDone; c.handlerNs = s->handlerNs;
	c.contentTypeChanges = s->contentTypeChanges;
	c.appendCalls = s->appendCalls; c.appendNs = s->appendNs;
	c.appendRows = s->appendRows; c.appendErrors = s->appendErrors;
	c.streamCalls = s->streamCalls; c.streamNs = s->streamNs;
	c.streamReadings = s->streamReadings; c.streamErrors = s->streamErrors;
	c.decodeCalls = s->decodeCalls; c.decodeNs = s->decodeNs;
	c.reencodeCalls = s->reencodeCalls; c.reencodeNs = s->reencodeNs;
	c.prodValid = s->prodValid;
	c.prodJsonRequests = s->prodJsonRequests; c.prodBinaryRequests = s->prodBinaryRequests;
	c.prodBinaryRejected = s->prodBinaryRejected;
	c.prodReadingsDecoded = s->prodReadingsDecoded; c.prodBodyBytes = s->prodBodyBytes;
	c.prodDecodeNs = s->prodDecodeNs; c.prodReencodeNs = s->prodReencodeNs;
	c.prodPluginNs = s->prodPluginNs; c.prodHandlerNs = s->prodHandlerNs;
	c.prodDirectRequests = s->prodDirectRequests; c.prodDirectDeclined = s->prodDirectDeclined;
	c.prodDirectEnvelopes = s->prodDirectEnvelopes;
	c.prodDirectEnabled = s->prodDirectEnabled; c.prodDirectSupported = s->prodDirectSupported;
	return c;
}

/*
 * Hook for timers inside product code (server decode / re-encode of the
 * binary format). The product can declare this weak and call it when it is
 * present; outside this benchmark the symbol does not exist and nothing
 * happens:
 *
 *   extern "C" void storage_ingest_bench_record(const char *, unsigned long long)
 *		__attribute__((weak));
 *   ...
 *   if (storage_ingest_bench_record)
 *	storage_ingest_bench_record("decode", elapsedNanoseconds);
 *
 * Recognised names: "decode", "reencode".
 */
extern "C" __attribute__((visibility("default")))
void storage_ingest_bench_record(const char *what, unsigned long long ns)
{
	if (!g_shared || !what)
		return;
	if (strcmp(what, "decode") == 0)
	{
		g_shared->decodeCalls++;
		g_shared->decodeNs += ns;
	}
	else if (strcmp(what, "reencode") == 0)
	{
		g_shared->reencodeCalls++;
		g_shared->reencodeNs += ns;
	}
}

/* ------------------------------------------------------------------------ */
/* Server (child process)                                                   */
/* ------------------------------------------------------------------------ */

static int (*g_realAppend)(PLUGIN_HANDLE, const char *) = NULL;
static int (*g_realStream)(PLUGIN_HANDLE, ReadingStream **, bool) = NULL;
static mutex g_serverMutex;

/* Times plugin_reading_append: JSON parse + inserts + commit */
static int appendTrampoline(PLUGIN_HANDLE handle, const char *payload)
{
	uint64_t t0 = nowNs();
	int rval = g_realAppend(handle, payload);
	uint64_t t1 = nowNs();
	g_shared->appendNs += t1 - t0;
	if (rval < 0)
		g_shared->appendErrors++;
	else
		g_shared->appendRows += (uint64_t)rval;
	g_shared->appendCalls++;
	return rval;
}

#if BENCH_HAVE_BINARY_DIRECT
static int (*g_realAppendBinary)(PLUGIN_HANDLE, const std::vector<Reading *>&) = NULL;

/*
 * Times plugin_reading_append_binary: serialise + inserts + commit. A batch
 * the plugin declines is not an append: the JSON append that follows is
 * counted by appendTrampoline, but the time spent here is plugin time.
 */
static int appendBinaryTrampoline(PLUGIN_HANDLE handle, const std::vector<Reading *>& readings)
{
	uint64_t t0 = nowNs();
	int rval = g_realAppendBinary(handle, readings);
	uint64_t t1 = nowNs();
	g_shared->appendNs += t1 - t0;
	if (rval == READING_APPEND_BINARY_DECLINED)
		return rval;
	if (rval < 0)
		g_shared->appendErrors++;
	else
		g_shared->appendRows += (uint64_t)rval;
	g_shared->appendCalls++;
	return rval;
}
#endif

/* Times plugin_readingStream and counts the readings it was handed */
static int streamTrampoline(PLUGIN_HANDLE handle, ReadingStream **readings, bool commit)
{
	uint64_t n = 0;
	while (readings[n])
		n++;
	uint64_t t0 = nowNs();
	int rval = g_realStream(handle, readings, commit);
	uint64_t t1 = nowNs();
	g_shared->streamNs += t1 - t0;
	if (rval < 0)
		g_shared->streamErrors++;
	g_shared->streamCalls++;
	g_shared->streamReadings += n;		// processed, stored or not
	return rval;
}

static void serverLogInterceptor(Logger::LogLevel, const string& msg, void *)
{
	lock_guard<mutex> guard(g_serverMutex);
	if (g_shared->logErrors++ == 0)
		snprintf(g_shared->firstError, sizeof(g_shared->firstError), "%s", msg.c_str());
}

static void serverFail(const string& why)
{
	snprintf(g_shared->setupError, sizeof(g_shared->setupError), "%s", why.c_str());
	g_shared->serverState = 2;
	_exit(2);
}

static StorageApi *g_serverApi = NULL;

/*
 * ==== COUNTER HOOK ====
 * Copies the product's own reading append counters into the shared mapping
 * so that the client process can read them. Called in the server when a
 * request enters and leaves the wrapped resource and every 10 ms from the
 * server's main thread. Compiled out unless BENCH_HAVE_APPEND_COUNTERS=1.
 */
static void copyProductCounters()
{
#if BENCH_HAVE_APPEND_COUNTERS
	if (!g_serverApi)
		return;
	const ReadingAppendCounters& c = g_serverApi->getReadingAppendCounters();
	Shared *s = g_shared;
	s->prodJsonRequests = c.jsonRequests.load();
	s->prodBinaryRequests = c.binaryRequests.load();
	s->prodBinaryRejected = c.binaryRejected.load();
	s->prodReadingsDecoded = c.readingsDecoded.load();
	s->prodBodyBytes = c.bodyBytes.load();
	s->prodDecodeNs = c.decodeNs.load();
	s->prodReencodeNs = c.reencodeNs.load();
	s->prodPluginNs = c.pluginNs.load();
	s->prodHandlerNs = c.handlerNs.load();
#if BENCH_HAVE_BINARY_DIRECT
	s->prodDirectRequests = c.binaryDirectRequests.load();
	s->prodDirectDeclined = c.binaryDirectDeclined.load();
	s->prodDirectEnvelopes = c.binaryDirectEnvelopes.load();
	s->prodDirectEnabled = g_serverApi->getBinaryDirect() ? 1 : 0;
#endif
	s->prodValid = 1;
#endif
}

/*
 * Releases the real response when the storage worker thread has finished
 * with the request. Simple-Web-Server sends the response when the last
 * shared_ptr to it goes away, so the destructor marks the end of the
 * server side handling, just before the response is written to the socket.
 */
struct HandlerGuard {
	shared_ptr<HttpServer::Response>	response;
	uint64_t				start;
	~HandlerGuard()
	{
		g_shared->handlerNs += nowNs() - start;
		copyProductCounters();
		g_shared->handlerDone++;
	}
};

static void serverMain(const Options& o, const string& dir)
{
	// Never outlive the benchmark
	prctl(PR_SET_PDEATHSIG, SIGKILL);
	if (getppid() == 1)
		_exit(1);
	wireEnable(false);
	setenv("FLEDGE_DATA", dir.c_str(), 1);

	Logger *logger = new Logger("StorageIngestBench");
	logger->setMinLevel("warning");		// the storage service default
	logger->registerInterceptor(Logger::LogLevel::ERROR, serverLogInterceptor, NULL);
	logger->registerInterceptor(Logger::LogLevel::FATAL, serverLogInterceptor, NULL);

	PluginManager *manager = PluginManager::getInstance();
	manager->setPluginType(PLUGIN_TYPE_ID_STORAGE);
	PLUGIN_HANDLE handle = manager->loadPlugin(o.plugin, PLUGIN_TYPE_STORAGE);
	if (!handle)
		serverFail("failed to load storage plugin " + o.plugin + " from FLEDGE_ROOT=" +
				(getenv("FLEDGE_ROOT") ? getenv("FLEDGE_ROOT") : "(unset)"));
	StoragePlugin *plugin = new StoragePlugin(o.plugin, handle);

	g_realAppend = plugin->readingsAppendPtr;
	plugin->readingsAppendPtr = appendTrampoline;
#if BENCH_HAVE_BINARY_DIRECT
	if (plugin->readingsAppendBinaryPtr)
	{
		g_realAppendBinary = plugin->readingsAppendBinaryPtr;
		plugin->readingsAppendBinaryPtr = appendBinaryTrampoline;
		g_shared->prodDirectSupported = 1;
	}
#endif
	if (plugin->readingStreamPtr)
	{
		g_realStream = plugin->readingStreamPtr;
		plugin->readingStreamPtr = streamTrampoline;
	}

	new ManagementApi("StorageIngestBench", 0);
	StorageApi *api = new StorageApi(0, (unsigned int)o.apiThreads, (unsigned int)o.workerPool);
	api->setPlugin(plugin);
	api->initResources();
	g_serverApi = api;

	// Wrap the POST /storage/reading resource: record the Content-Type the
	// server actually received and time the request from the moment the
	// resource is entered to the moment the response is released.
	auto& resource = api->m_server->resource[READING_ACCESS]["POST"];
	auto original = resource;
	resource = [original](shared_ptr<HttpServer::Response> response,
			      shared_ptr<HttpServer::Request> request)
	{
		uint64_t start = nowNs();
		string contentType = "none";
		auto it = request->header.find("Content-Type");
		if (it != request->header.end())
			contentType = it->second;
		{
			lock_guard<mutex> guard(g_serverMutex);
			if (strncmp(g_shared->contentType, contentType.c_str(),
				    sizeof(g_shared->contentType) - 1) != 0)
			{
				snprintf(g_shared->contentType, sizeof(g_shared->contentType),
						"%s", contentType.c_str());
				g_shared->contentTypeChanges++;
			}
		}
		g_shared->postBodyBytes += request->content.size();
		g_shared->postCalls++;
		auto guard = make_shared<HandlerGuard>();
		guard->response = response;
		guard->start = start;
		// Aliasing constructor: same Response object, lifetime tied to the guard
		shared_ptr<HttpServer::Response> proxy(guard, response.get());
		guard.reset();
		original(proxy, request);
	};

	api->start();
	unsigned short port = 0;
	for (int i = 0; i < 200 && port == 0; i++)
	{
		try {
			// throws until the acceptor has been opened by the server thread
			port = api->getListenerPort();
		} catch (...) {
			port = 0;
		}
		if (!port)
			this_thread::sleep_for(chrono::milliseconds(25));
	}
	if (!port)
		serverFail("storage API did not start listening");
	g_shared->port = port;
	g_shared->serverState = 1;
	for (;;)
	{
#if BENCH_HAVE_APPEND_COUNTERS
		usleep(10000);
		copyProductCounters();
#else
		pause();
#endif
	}
}

/* ------------------------------------------------------------------------ */
/* Databases                                                                */
/* ------------------------------------------------------------------------ */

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

/* Create the fledge and readings databases, like scripts/plugins/storage/<plugin>.sh */
static bool createDatabases(const Options& o, const string& dir, string& err)
{
	string scripts = o.scriptsRoot + "/scripts/plugins/storage/" + o.plugin;
	if (access((scripts + "/init.sql").c_str(), R_OK) != 0)
	{
		err = "no init.sql in " + scripts;
		return false;
	}
	mkdirs(dir + "/etc");
	string cli = sqliteCli();
	string readingsFile = o.plugin == "sqlite" ? "readings_1.db" : "readings.db";
	string readingsAlias = o.plugin == "sqlite" ? "readings_1" : "readings";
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

/*
 * Count the stored readings with the sqlite3 command line tool: every table
 * called "readings" or "readings_<n>..." in every readings*.db file of the
 * run directory. That covers sqlitelb (readings.readings), the sqlite plugin
 * (readings_<db>.readings_<db>_<n>) and whatever table readingStream writes.
 * Returns -1 on error; "detail" lists the tables that hold rows.
 */
static long countRows(const string& dir, string& detail)
{
	detail.clear();
	string cli = sqliteCli();
	vector<string> files;
	DIR *d = opendir(dir.c_str());
	if (!d)
		return -1;
	struct dirent *e;
	while ((e = readdir(d)) != NULL)
	{
		string name = e->d_name;
		if (name.compare(0, 8, "readings") == 0 && name.size() > 3 &&
		    name.compare(name.size() - 3, 3, ".db") == 0)
			files.push_back(name);
	}
	closedir(d);
	sort(files.begin(), files.end());
	long total = 0;
	for (auto& file : files)
	{
		string db = dir + "/" + file;
		int rc = 0;
		string tables = runCommand(cli + " '" + db + "' \"select name from sqlite_master "
				"where type='table' and (name = 'readings' or name glob 'readings_[0-9]*');\" 2>&1", &rc);
		if (rc != 0)
		{
			detail = "list tables failed on " + file + ": " + tables;
			return -1;
		}
		stringstream ss(tables);
		string table;
		string sql;
		vector<string> names;
		while (getline(ss, table))
		{
			if (table.empty())
				continue;
			names.push_back(table);
			sql += "select count(*) from \"" + table + "\";";
		}
		if (names.empty())
			continue;
		string counts = runCommand(cli + " '" + db + "' '" + sql + "' 2>&1", &rc);
		if (rc != 0)
		{
			detail = "count failed on " + file + ": " + counts;
			return -1;
		}
		stringstream cs(counts);
		string line;
		size_t i = 0;
		while (getline(cs, line) && i < names.size())
		{
			long n = atol(line.c_str());
			if (n > 0)
			{
				total += n;
				if (!detail.empty())
					detail += "+";
				detail += file.substr(0, file.size() - 3) + "." + names[i] + ":" + to_string(n);
			}
			i++;
		}
	}
	return total;
}

static int removeEntry(const char *path, const struct stat *, int, struct FTW *)
{
	return remove(path);
}

/* Remove a per run database directory that this process created */
static void removeRunDir(const Options& o, const string& dir)
{
	// Only ever a directory directly below our own work directory
	if (dir.size() <= o.workdir.size() + 1 || dir.compare(0, o.workdir.size() + 1, o.workdir + "/") != 0 ||
	    dir.find('/', o.workdir.size() + 1) != string::npos || dir.find("..") != string::npos)
		return;
	nftw(dir.c_str(), removeEntry, 16, FTW_DEPTH | FTW_PHYS);
}

/* ------------------------------------------------------------------------ */
/* Readings                                                                 */
/* ------------------------------------------------------------------------ */

struct Rng {
	uint64_t state;
	explicit Rng(uint64_t seed) : state(seed) {}
	uint64_t next()
	{
		state = state * 6364136223846793005ULL + 1442695040888963407ULL;
		return state >> 17;
	}
	double real(double lo, double hi)
	{
		// six decimal places, like a typical sensor value
		double v = lo + (hi - lo) * (double)(next() % 1000000007ULL) / 1000000007.0;
		return floor(v * 1e6) / 1e6;
	}
	string text(size_t len)
	{
		static const char alphabet[] = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 -_";
		string s(len, ' ');
		for (size_t i = 0; i < len; i++)
			s[i] = alphabet[next() % (sizeof(alphabet) - 1)];
		return s;
	}
};

static int g_largeTextLen = 250;

static Reading *makeReading(const Options& o, uint64_t n, Rng& rng)
{
	vector<Datapoint *> dps;
	if (o.payload == "small")
	{
		// 5 datapoints: 3 floats, 1 integer, 1 short string
		DatapointValue t(rng.real(-20.0, 60.0));
		DatapointValue p(rng.real(950.0, 1050.0));
		DatapointValue h(rng.real(0.0, 100.0));
		DatapointValue c((long)(n % 100000));
		DatapointValue s(string((n & 1) ? "RUN-" : "IDL-") + to_string(rng.next() % 10000));
		dps.push_back(new Datapoint("temperature", t));
		dps.push_back(new Datapoint("pressure", p));
		dps.push_back(new Datapoint("humidity", h));
		dps.push_back(new Datapoint("count", c));
		dps.push_back(new Datapoint("status", s));
	}
	else
	{
		// 100 datapoints: 60 floats, 20 integers, 20 strings
		char name[64];
		for (int i = 0; i < 60; i++)
		{
			snprintf(name, sizeof(name), "sensor_channel_%03d_value", i);
			DatapointValue v(rng.real(-1000.0, 1000.0));
			dps.push_back(new Datapoint(name, v));
		}
		for (int i = 0; i < 20; i++)
		{
			snprintf(name, sizeof(name), "counter_%03d_total", i);
			DatapointValue v((long)(rng.next() % 1000000000ULL));
			dps.push_back(new Datapoint(name, v));
		}
		for (int i = 0; i < 20; i++)
		{
			snprintf(name, sizeof(name), "label_%03d_text", i);
			DatapointValue v(rng.text((size_t)g_largeTextLen));
			dps.push_back(new Datapoint(name, v));
		}
	}
	string asset = o.assets > 1 ? fmt("bench_asset_%d", (int)(n % (uint64_t)o.assets)) : string("bench_asset");
	return new Reading(asset, dps);
}

struct Pool {
	vector<vector<Reading *>>	batches;
	double				jsonBytesPerReading = 0;
	int				datapoints = 0;
};

/* Pre-generate the readings, outside any timed section */
static void buildPool(const Options& o, Pool& pool)
{
	Rng rng(0x5eedULL + (uint64_t)o.batch * 7919ULL);
	if (o.payload == "large")
	{
		// Size the string datapoints so that toJSON() is close to the target
		Reading *probe = makeReading(o, 0, rng);
		long size = (long)probe->toJSON().size();
		delete probe;
		g_largeTextLen = max(8, (int)(g_largeTextLen + (o.largeBytes - size) / 20));
	}
	// Distinct batches, bounded so that a 10000 x large cell fits in memory
	long budget = o.payload == "large" ? 10000 : 20000;
	long nBatches = min(256L, max(1L, budget / o.batch));
	uint64_t n = 0;
	pool.batches.resize((size_t)nBatches);
	for (auto& b : pool.batches)
	{
		b.reserve((size_t)o.batch);
		for (int i = 0; i < o.batch; i++)
			b.push_back(makeReading(o, n++, rng));
	}
	pool.datapoints = (int)pool.batches[0][0]->getReadingData().size();
	// Mean toJSON() size over a sample
	size_t bytes = 0, count = 0;
	for (auto& b : pool.batches)
	{
		for (auto r : b)
		{
			bytes += r->toJSON().size();
			if (++count >= 2000)
				break;
		}
		if (count >= 2000)
			break;
	}
	pool.jsonBytesPerReading = (double)bytes / (double)count;
}

/* Give a batch fresh, strictly increasing timestamps */
static inline void restamp(vector<Reading *>& batch, uint64_t baseUs, uint64_t& seq)
{
	for (auto r : batch)
	{
		uint64_t us = baseUs + (seq++) * TIMESTAMP_SPACING_US;
		struct timeval tv;
		tv.tv_sec = (time_t)(us / 1000000ULL);
		tv.tv_usec = (suseconds_t)(us % 1000000ULL);
		r->setUserTimestamp(tv);
		r->setTimestamp(tv);
	}
}

/* The JSON envelope, built exactly as StorageClient::readingAppend builds it */
static string clientEnvelope(const vector<Reading *>& readings)
{
	ostringstream convert;
	convert << "{ \"readings\" : [ ";
	for (vector<Reading *>::const_iterator it = readings.cbegin(); it != readings.cend(); ++it)
	{
		if (it != readings.cbegin())
		{
			convert << ", ";
		}
		convert << (*it)->toJSON();
	}
	convert << " ] }";
	return convert.str();
}

/* ------------------------------------------------------------------------ */
/* Result of one run                                                        */
/* ------------------------------------------------------------------------ */

static const double NA = -1.0;

struct Result {
	string		status;
	vector<string>	notes;
	uint64_t	readings = 0;		// readings in appends that returned true, timed window
	uint64_t	appends = 0;		// readingAppend calls, timed window
	double		duration = 0;
	double		p50 = NA, p99 = NA, maxMs = NA;
	double		clientCpuUs = NA, serverCpuUs = NA;
	double		bodyBytes = NA, wireBytes = NA;
	double		encodeUs = NA, handlerUs = NA, decodeUs = NA, reencodeUs = NA;
	double		pluginUs = NA, jsonParseUs = NA;
	string		contentType = "NA";
	string		rowsVerified = "no";
};

// Progress, readable by the watchdog while the worker is stuck
static atomic<const char *>	g_phase("setup");
static atomic<uint64_t>		g_appendsDone(0), g_readingsAcked(0), g_readingsSent(0);
static atomic<double>		g_appendStarted(0);
static atomic<int>		g_inAppend(0);
static atomic<int>		g_clientErrors(0);
static mutex			g_clientMutex;
static string			g_clientFirstError;

static void clientLogInterceptor(Logger::LogLevel, const string& msg, void *)
{
	lock_guard<mutex> guard(g_clientMutex);
	if (g_clientErrors++ == 0)
		g_clientFirstError = msg;
}

static string sanitize(string s)
{
	for (auto& c : s)
	{
		if (c == ',' || c == '\n' || c == '\r' || c == '"' || c == '\t')
			c = ' ';
	}
	return s;
}

static string num(double v, const char *format = "%.3f")
{
	if (v == NA || std::isnan(v))
		return "NA";
	return fmt(format, v);
}

static const char *CSV_HEADER =
	"phase,path,plugin,payload,batch,run,status,readings,appends,duration_s,readings_per_s,"
	"p50_ms,p99_ms,max_ms,client_cpu_us_per_reading,server_cpu_us_per_reading,"
	"body_bytes_per_reading,wire_bytes_per_reading,encode_us_per_reading,"
	"server_handler_us_per_reading,server_decode_us_per_reading,server_reencode_us_per_reading,"
	"plugin_us_per_reading,json_parse_us_per_reading,content_type,rows_verified,notes";

static string csvRow(const Options& o, const Result& r)
{
	string notes;
	for (auto& n : r.notes)
	{
		if (!notes.empty())
			notes += ";";
		notes += sanitize(n);
	}
	double rate = r.duration > 0 ? (double)r.readings / r.duration : NA;
	ostringstream row;
	row << sanitize(o.phase) << "," << sanitize(o.path) << "," << o.plugin << "," << o.payload << ","
	    << o.batch << "," << o.run << "," << r.status << "," << r.readings << "," << r.appends << ","
	    << num(r.duration) << "," << num(rate, "%.1f") << ","
	    << num(r.p50, "%.4f") << "," << num(r.p99, "%.4f") << "," << num(r.maxMs, "%.4f") << ","
	    << num(r.clientCpuUs) << "," << num(r.serverCpuUs) << ","
	    << num(r.bodyBytes, "%.1f") << "," << num(r.wireBytes, "%.1f") << ","
	    << num(r.encodeUs) << "," << num(r.handlerUs) << "," << num(r.decodeUs) << ","
	    << num(r.reencodeUs) << "," << num(r.pluginUs) << "," << num(r.jsonParseUs) << ","
	    << sanitize(r.contentType) << "," << r.rowsVerified << "," << notes;
	return row.str();
}

static void appendLine(const string& file, const char *header, const string& row);

static void writeCsv(const Options& o, const Result& r)
{
	string row = csvRow(o, r);
	cout << CSV_HEADER << "\n" << row << endl;
	if (o.csv.empty())
		return;
	appendLine(o.csv, CSV_HEADER, row);
}

/* ------------------------------------------------------------------------ */
/* Offline measurements (outside the timed loop)                            */
/* ------------------------------------------------------------------------ */

/*
 * Run fn() over every batch of the pool repeatedly and return the mean time
 * per reading in microseconds. fn returns the nanoseconds to account for the
 * batch. The first pass is a warm up when there is time for more than one.
 */
static double timePerReading(Pool& pool, const function<uint64_t(vector<Reading *>&)>& fn)
{
	uint64_t readingsPerPass = 0;
	for (auto& b : pool.batches)
		readingsPerPass += b.size();
	double total = 0, first = 0;
	int passes = 0;
	double started = nowSec();
	while (true)
	{
		uint64_t ns = 0;
		for (auto& b : pool.batches)
			ns += fn(b);
		double sec = (double)ns / 1e9;
		if (passes == 0)
			first = sec;
		total += sec;
		passes++;
		double elapsed = nowSec() - started;
		if ((passes >= 3 && elapsed >= 0.3) || elapsed >= 8.0)
			break;
	}
	double timed = passes > 1 ? (total - first) / (double)(passes - 1) : total;
	return timed * 1e6 / (double)readingsPerPass;
}

// Same thresholds as the plugins: sqlitelb parses in situ on a copy of a
// payload above INSITU_THRESHOLD (10240) bytes, the sqlite plugin always
// uses Document::Parse.
#define SQLITELB_INSITU_THRESHOLD	10240

static void offlineMeasurements(const Options& o, Pool& pool, Result& r, bool streaming)
{
	if (streaming)
		return;		// no envelope and no JSON on the stream path
	size_t sink = 0;

	// Client encode: the request body the client builds for this format
	if (o.format == "binary")
	{
#if BENCH_HAVE_BINARY_CODEC
		r.encodeUs = timePerReading(pool, [&](vector<Reading *>& b) {
			uint64_t t0 = nowNs();
			string out;
			ReadingBinaryCodec::encode(b, out);
			uint64_t t1 = nowNs();
			sink += out.size();
			return t1 - t0;
		});
		// Offline estimate of the codec decode. It goes in the notes: the
		// CSV decode column is reserved for the timer inside the server.
		bool decodeFailed = false;
		double decodeUs = timePerReading(pool, [&](vector<Reading *>& b) {
			string encoded, error;
			ReadingBinaryCodec::encode(b, encoded);
			vector<Reading *> decoded;
			uint64_t t0 = nowNs();
			if (!ReadingBinaryCodec::decode(encoded.data(), encoded.size(), decoded, error))
				decodeFailed = true;
			uint64_t t1 = nowNs();
			for (auto d : decoded)
				delete d;
			return t1 - t0;
		});
		r.notes.push_back(fmt("offline_codec_decode_us_per_reading=%.3f", decodeUs));
		if (decodeFailed)
			r.notes.push_back("offline_codec_decode_failed");
#else
		r.notes.push_back("no_binary_codec_header");
#endif
	}
	else
	{
		r.encodeUs = timePerReading(pool, [&](vector<Reading *>& b) {
			uint64_t t0 = nowNs();
			string body = clientEnvelope(b);
			uint64_t t1 = nowNs();
			sink += body.size();
			return t1 - t0;
		});
	}

	// Plugin JSON parse share: RapidJSON parse of an identical envelope
	bool insitu = o.plugin != "sqlite";
	r.jsonParseUs = timePerReading(pool, [&](vector<Reading *>& b) {
		string payload = clientEnvelope(b);
		uint64_t t0 = nowNs();
		{
			const char *readings = payload.c_str();
			size_t len = strlen(readings) + 1;
			rapidjson::Document doc;
			char *copy = NULL;
			if (insitu && len > SQLITELB_INSITU_THRESHOLD)
			{
				copy = (char *)malloc(len);
				memcpy(copy, readings, len);
				doc.ParseInsitu(copy);
			}
			else
			{
				doc.Parse(readings);
			}
			if (!doc.HasParseError() && doc.HasMember("readings"))
				sink += doc["readings"].Size();
			if (copy)
				free(copy);
		}
		return nowNs() - t0;
	});
	if (sink == 0)
		r.notes.push_back("offline_sink_zero");
}

/* ------------------------------------------------------------------------ */
/* The run                                                                  */
/* ------------------------------------------------------------------------ */

static bool iequalsPrefix(const string& s, const char *prefix)
{
	size_t n = strlen(prefix);
	return s.size() >= n && strncasecmp(s.c_str(), prefix, n) == 0;
}

static void percentiles(vector<double>& lat, Result& r)
{
	if (lat.empty())
		return;
	sort(lat.begin(), lat.end());
	size_t n = lat.size();
	r.p50 = lat[(n - 1) / 2];
	size_t i99 = (size_t)ceil(0.99 * (double)n);
	r.p99 = lat[min(n - 1, i99 ? i99 - 1 : 0)];
	r.maxMs = lat[n - 1];
}

static pid_t		g_serverPid = -1;
static atomic<bool>	g_serverReaped(false);

static void sleepUntilNs(uint64_t when)
{
	struct timespec ts;
	ts.tv_sec = (time_t)(when / 1000000000ULL);
	ts.tv_nsec = (long)(when % 1000000000ULL);
	while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL) == EINTR)
		;
}

/* Resident set size of a process in MiB, from /proc/<pid>/statm */
static double processRssMb(pid_t pid)
{
	ifstream f(fmt("/proc/%d/statm", (int)pid));
	unsigned long long size = 0, resident = 0;
	if (!(f >> size >> resident))
		return NA;
	return (double)resident * (double)sysconf(_SC_PAGESIZE) / (1024.0 * 1024.0);
}

static const char *INTERVAL_CSV_HEADER =
	"phase,path,plugin,payload,batch,run,interval,elapsed_s,interval_s,readings,readings_per_s,"
	"appends,p50_ms,p99_ms,max_ms,client_cpu_pct,server_cpu_pct,server_rss_mb";

static void appendLine(const string& file, const char *header, const string& row)
{
	int fd = open(file.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
	if (fd < 0)
	{
		cerr << "cannot open " << file << ": " << strerror(errno) << endl;
		return;
	}
	struct stat st;
	string out;
	if (fstat(fd, &st) == 0 && st.st_size == 0)
		out = string(header) + "\n";
	out += row + "\n";
	// One write so that rows from a crashed run are never half written
	if (::write(fd, out.data(), out.size()) != (ssize_t)out.size())
		cerr << "short write to " << file << endl;
	close(fd);
}

static void killServer()
{
	if (g_serverPid > 0 && !g_serverReaped.exchange(true))
	{
		kill(g_serverPid, SIGKILL);
		int status;
		waitpid(g_serverPid, &status, 0);
	}
}

static void runBenchmark(const Options& o, const string& dir, Result& r)
{
	// Wait for the server
	g_phase = "server-start";
	while (g_shared->serverState == 0)
	{
		int status;
		if (waitpid(g_serverPid, &status, WNOHANG) == g_serverPid)
		{
			g_serverReaped = true;
			r.status = "SETUP_ERROR";
			r.notes.push_back(fmt("server exited during start (status 0x%x)", status));
			return;
		}
		this_thread::sleep_for(chrono::milliseconds(10));
	}
	if (g_shared->serverState != 1)
	{
		r.status = "SETUP_ERROR";
		r.notes.push_back(string("server: ") + g_shared->setupError);
		return;
	}
	unsigned short port = (unsigned short)g_shared->port.load();

	g_phase = "generate";
	Pool pool;
	buildPool(o, pool);
	r.notes.push_back(fmt("json_bytes_per_reading=%.1f", pool.jsonBytesPerReading));
	r.notes.push_back(fmt("datapoints=%d", pool.datapoints));
	cout << fmt("payload %s: %d datapoints, mean toJSON() %.1f bytes/reading, %zu distinct batches of %d",
			o.payload.c_str(), pool.datapoints, pool.jsonBytesPerReading,
			pool.batches.size(), o.batch) << endl;

	Logger *logger = new Logger("StorageIngestBenchClient");
	logger->setMinLevel("warning");
	logger->registerInterceptor(Logger::LogLevel::ERROR, clientLogInterceptor, NULL);
	logger->registerInterceptor(Logger::LogLevel::FATAL, clientLogInterceptor, NULL);

	// The one client, reused for the whole run (keep-alive)
	wireEnable(true);
	StorageClient client("localhost", port);

	struct timeval tvBase;
	gettimeofday(&tvBase, NULL);
	uint64_t baseUs = (uint64_t)tvBase.tv_sec * 1000000ULL + (uint64_t)tvBase.tv_usec;
	uint64_t seq = 0;
	size_t next = 0;
	bool failed = false;
	uint64_t totalAcked = 0;	// readings in appends that returned true, warm up included
	uint64_t totalSent = 0;		// readings handed to readingAppend

	// Sums of StorageClient::getLastAppendStats(), see BENCH_HAVE_APPEND_STATS
	double statEncodeSec = 0, statRequestSec = 0;
	uint64_t statBinaryAppends = 0, statBodyBytes = 0;
	(void)statEncodeSec; (void)statRequestSec; (void)statBinaryAppends; (void)statBodyBytes;

	auto appendOne = [&](double *latencyMs) -> bool {
		vector<Reading *>& batch = pool.batches[next++ % pool.batches.size()];
		restamp(batch, baseUs, seq);
		g_appendStarted = nowSec();
		g_inAppend = 1;
		uint64_t t0 = nowNs();
		bool ok = client.readingAppend(batch);
		uint64_t t1 = nowNs();
		totalSent += batch.size();
		g_readingsSent = totalSent;
#if BENCH_HAVE_APPEND_STATS
		// ==== CLIENT STATS HOOK ====
		if (ok)
		{
			const StorageAppendStats& st = client.getLastAppendStats();
			statEncodeSec += st.encodeSec;
			statRequestSec += st.requestSec;
			statBodyBytes += st.bodyBytes;
			if (st.binary)
				statBinaryAppends++;
		}
#endif
		if (ok && o.streamSync && client.m_streaming)
		{
			// Harness flow control for the old stream: nothing more is
			// sent until the plugin has been handed everything so far.
			// The latency of the append then includes that wait.
			while (g_shared->streamReadings.load() < totalSent)
				usleep(20);
			t1 = nowNs();
		}
		g_inAppend = 0;
		if (latencyMs)
			*latencyMs = (double)(t1 - t0) / 1e6;
		if (ok)
		{
			totalAcked += batch.size();
			g_readingsAcked = totalAcked;
		}
		g_appendsDone++;
		return ok;
	};

	// In stream mode an append returns before anything is stored. Wait for
	// the plugin to have been handed every reading sent so far.
	auto streamDrained = [&]() {
		return g_shared->streamReadings.load() >= totalSent;
	};

	// ---- warm up, not counted ----
	g_phase = "warmup";
	double warmStart = nowSec();
	long warmAppends = 0;
	while (!failed && (warmAppends < o.warmupAppends || nowSec() - warmStart < o.warmupSeconds))
	{
		if (!appendOne(NULL))
			failed = true;
		warmAppends++;
	}
	bool streaming = client.m_streaming;
	if (streaming)
	{
		g_phase = "warmup-drain";
		double until = nowSec() + 2.0;
		while (!streamDrained() && nowSec() < until)
			usleep(200);
		if (!streamDrained())
			r.notes.push_back("warmup_not_drained_after_2s");
	}
	if (BENCH_STREAM_CLIENT && !streaming)
		r.notes.push_back("stream_not_opened");

	// ---- timed window ----
	vector<double> lat;
	lat.reserve(1 << 16);
	g_phase = "timed";
	uint64_t tcpAcked0 = 0, tcpRcvd0 = 0, tcpAcked1 = 0, tcpRcvd1 = 0;
	wireTcpInfo(&tcpAcked0, &tcpRcvd0);
	Counters c0 = snapshotCounters();
	WireCounters w0 = wireSnapshot();
	const char *cpuHow = "";
	double serverCpu0 = processCpuSec(g_serverPid, &cpuHow);
	double clientCpu0 = selfCpuSec();
	uint64_t acked0 = totalAcked;
	uint64_t t0 = nowNs();
	uint64_t t1 = t0;
	uint64_t appends = 0;
	bool sustained = o.sustainSeconds > 0;
	double windowSeconds = sustained ? o.sustainSeconds : o.minSeconds;
	uint64_t minAppends = sustained ? 1 : (uint64_t)o.minAppends;
	double statEncode0 = statEncodeSec, statRequest0 = statRequestSec;
	uint64_t statBinary0 = statBinaryAppends;
	// Pacing
	uint64_t windowSent = 0;
	double maxLagMs = 0;
	// Per interval report (sustained mode)
	uint64_t ivStart = t0, ivReadings = 0, ivAppends = 0;
	int ivIndex = 0;
	double ivClientCpu = clientCpu0, ivServerCpu = serverCpu0;
	double ivMinRate = -1, ivMaxRate = 0;
	vector<double> ivLat;
	auto emitInterval = [&](uint64_t now) {
		double secs = (double)(now - ivStart) / 1e9;
		if (secs <= 0 || ivAppends == 0)
			return;
		Result ir;
		percentiles(ivLat, ir);
		double cc = selfCpuSec(), sc = processCpuSec(g_serverPid);
		double rate = (double)ivReadings / secs;
		string row = fmt("%s,%s,%s,%s,%d,%d,%d,%.3f,%.3f,%llu,%.1f,%llu,%.4f,%.4f,%.4f,%.1f,%.1f,%s",
				sanitize(o.phase).c_str(), sanitize(o.path).c_str(), o.plugin.c_str(),
				o.payload.c_str(), o.batch, o.run, ++ivIndex,
				(double)(now - t0) / 1e9, secs, (unsigned long long)ivReadings, rate,
				(unsigned long long)ivAppends, ir.p50, ir.p99, ir.maxMs,
				(cc - ivClientCpu) * 100.0 / secs, (sc - ivServerCpu) * 100.0 / secs,
				num(processRssMb(g_serverPid), "%.1f").c_str());
		if (ivIndex == 1)
			cout << INTERVAL_CSV_HEADER << "\n";
		cout << row << endl;
		if (!o.intervalCsv.empty())
			appendLine(o.intervalCsv, INTERVAL_CSV_HEADER, row);
		if (ivMinRate < 0 || rate < ivMinRate)
			ivMinRate = rate;
		ivMaxRate = max(ivMaxRate, rate);
		ivStart = now; ivReadings = 0; ivAppends = 0;
		ivClientCpu = cc; ivServerCpu = sc;
		ivLat.clear();
	};
	while (!failed)
	{
		if (o.rate > 0)
		{
			uint64_t due = t0 + (uint64_t)((double)windowSent * 1e9 / o.rate);
			uint64_t now = nowNs();
			if (now < due)
				sleepUntilNs(due);
			else
				maxLagMs = max(maxLagMs, (double)(now - due) / 1e6);
		}
		double ms;
		if (!appendOne(&ms))
			failed = true;
		lat.push_back(ms);
		appends++;
		windowSent += (uint64_t)o.batch;
		t1 = nowNs();
		if (sustained)
		{
			ivLat.push_back(ms);
			ivAppends++;
			if (!failed)
				ivReadings += (uint64_t)o.batch;
			if ((double)(t1 - ivStart) / 1e9 >= o.intervalSeconds)
				emitInterval(t1);
		}
		if ((double)(t1 - t0) / 1e9 >= windowSeconds && appends >= minAppends)
			break;
	}
	if (sustained)
	{
		emitInterval(t1);
		r.notes.push_back(fmt("sustained=%.0fs intervals=%d interval_rate_min=%.1f interval_rate_max=%.1f",
				o.sustainSeconds, ivIndex, ivMinRate, ivMaxRate));
	}
	if (o.rate > 0)
		r.notes.push_back(fmt("target_rate=%.1f max_lag_ms=%.2f", o.rate, maxLagMs));
	if (o.streamSync)
		r.notes.push_back("stream_sync=1 latency_includes_server_drain");
#if BENCH_HAVE_APPEND_STATS
	if (appends > 0)
		r.notes.push_back(fmt("client_stats_encode_ms_per_append=%.4f client_stats_request_ms_per_append=%.4f "
				"client_stats_binary_appends=%llu",
				(statEncodeSec - statEncode0) * 1e3 / (double)appends,
				(statRequestSec - statRequest0) * 1e3 / (double)appends,
				(unsigned long long)(statBinaryAppends - statBinary0)));
#else
	(void)statEncode0; (void)statRequest0; (void)statBinary0;
#endif
	double sendSeconds = (double)(t1 - t0) / 1e9;
	if (streaming && !failed)
	{
		// Throughput is measured to the point where the plugin has
		// processed (and, in readingStream, committed) every reading.
		g_phase = "stream-drain";
		while (!streamDrained())
			usleep(100);
		t1 = nowNs();
	}
	double clientCpu1 = selfCpuSec();
	double serverCpu1 = processCpuSec(g_serverPid);
	WireCounters w1 = wireSnapshot();
#if BENCH_HAVE_APPEND_COUNTERS
	usleep(30000);		// let the server's 10 ms copy of its counters land
#endif
	Counters c1 = snapshotCounters();
	int tcpSockets = wireTcpInfo(&tcpAcked1, &tcpRcvd1);
	wireEnable(false);

	r.appends = appends;
	r.duration = (double)(t1 - t0) / 1e9;
	r.readings = streaming ? (c1.streamReadings - c0.streamReadings) : (totalAcked - acked0);
	percentiles(lat, r);
	double n = (double)r.readings;
	if (r.readings > 0)
	{
		r.clientCpuUs = (clientCpu1 - clientCpu0) * 1e6 / n;
		r.serverCpuUs = (serverCpu1 - serverCpu0) * 1e6 / n;
		uint64_t wire = (w1.txBytes - w0.txBytes) + (w1.rxBytes - w0.rxBytes);
		r.wireBytes = (double)wire / n;
		r.notes.push_back(fmt("wire_tx_bytes_per_reading=%.1f", (double)(w1.txBytes - w0.txBytes) / n));
		r.notes.push_back(fmt("wire_rx_bytes_per_reading=%.2f", (double)(w1.rxBytes - w0.rxBytes) / n));
		r.notes.push_back(fmt("client_syscalls_per_append=%.1f",
				(double)((w1.txCalls - w0.txCalls) + (w1.rxCalls - w0.rxCalls)) / (double)appends));
		uint64_t tcp = (tcpAcked1 - tcpAcked0) + (tcpRcvd1 - tcpRcvd0);
		if (!streaming && wire > 0 && tcpSockets > 0)
		{
			double diff = ((double)tcp - (double)wire) * 100.0 / (double)wire;
			r.notes.push_back(fmt("tcpinfo_vs_wire_pct=%+.3f", diff));
		}
		if (streaming)
		{
			r.pluginUs = (double)(c1.streamNs - c0.streamNs) / 1e3 / n;
			r.notes.push_back(fmt("send_seconds=%.3f", sendSeconds));
			r.notes.push_back(fmt("stream_plugin_calls=%llu",
					(unsigned long long)(c1.streamCalls - c0.streamCalls)));
		}
		else
		{
			r.bodyBytes = (double)(c1.postBodyBytes - c0.postBodyBytes) / n;
			r.handlerUs = (double)(c1.handlerNs - c0.handlerNs) / 1e3 / n;
			r.pluginUs = (double)(c1.appendNs - c0.appendNs) / 1e3 / n;
			if (c1.decodeCalls > c0.decodeCalls)
				r.decodeUs = (double)(c1.decodeNs - c0.decodeNs) / 1e3 / n;
			if (c1.reencodeCalls > c0.reencodeCalls)
				r.reencodeUs = (double)(c1.reencodeNs - c0.reencodeNs) / 1e3 / n;
			if (c1.prodValid)
			{
				// ==== COUNTER HOOK ==== the product's own counters win
				uint64_t bin = c1.prodBinaryRequests - c0.prodBinaryRequests;
				if (bin > 0)
				{
					r.decodeUs = (double)(c1.prodDecodeNs - c0.prodDecodeNs) / 1e3 / n;
					r.reencodeUs = (double)(c1.prodReencodeNs - c0.prodReencodeNs) / 1e3 / n;
				}
				r.notes.push_back(fmt("prod_json_requests=%llu prod_binary_requests=%llu "
						"prod_binary_rejected=%llu prod_readings_decoded=%llu "
						"prod_body_bytes_per_reading=%.1f prod_plugin_us_per_reading=%.3f "
						"prod_handler_us_per_reading=%.3f",
						(unsigned long long)(c1.prodJsonRequests - c0.prodJsonRequests),
						(unsigned long long)bin,
						(unsigned long long)(c1.prodBinaryRejected - c0.prodBinaryRejected),
						(unsigned long long)(c1.prodReadingsDecoded - c0.prodReadingsDecoded),
						(double)(c1.prodBodyBytes - c0.prodBodyBytes) / n,
						(double)(c1.prodPluginNs - c0.prodPluginNs) / 1e3 / n,
						(double)(c1.prodHandlerNs - c0.prodHandlerNs) / 1e3 / n));
#if BENCH_HAVE_BINARY_DIRECT
				// Which of the three arms this was: json, binary-envelope
				// (FLEDGE_BINARY_DIRECT=0 or no entry point) or binary-direct
				uint64_t direct = c1.prodDirectRequests - c0.prodDirectRequests;
				uint64_t declined = c1.prodDirectDeclined - c0.prodDirectDeclined;
				r.notes.push_back(fmt("append_arm=%s binary_direct_enabled=%llu "
						"plugin_has_binary_append=%llu prod_binary_direct_requests=%llu "
						"prod_binary_direct_declined=%llu prod_binary_direct_envelopes=%llu",
						bin == 0 ? "json" : (direct == bin ? "binary-direct" :
							(direct == 0 && declined == 0 ? "binary-envelope" : "binary-mixed")),
						(unsigned long long)c1.prodDirectEnabled,
						(unsigned long long)c1.prodDirectSupported,
						(unsigned long long)direct,
						(unsigned long long)declined,
						(unsigned long long)(c1.prodDirectEnvelopes - c0.prodDirectEnvelopes)));
#endif
			}
		}
	}
	r.notes.push_back(string("server_cpu_from=") + cpuHow);

	// Which path actually ran
	uint64_t posts = c1.postCalls - c0.postCalls;
	if (streaming && posts == 0)
		r.contentType = "tcp-stream";
	else
	{
		r.contentType = g_shared->contentType[0] ? g_shared->contentType : "none";
		if (c1.contentTypeChanges != c0.contentTypeChanges)
			r.notes.push_back("content_type_changed_during_window");
		if (streaming)
			r.notes.push_back(fmt("mixed_stream_and_post posts=%llu", (unsigned long long)posts));
	}

	// ---- verify the rows in the database ----
	g_phase = "verify";
	string status = failed ? "APPEND_FAILED" : "OK";
	uint64_t expected = streaming ? totalSent : totalAcked;
	string detail;
	long rows = countRows(dir, detail);
	for (int i = 0; i < 20 && rows >= 0 && (uint64_t)rows < expected && streaming; i++)
	{
		// the stream has no acknowledgement, allow the last commit to land
		this_thread::sleep_for(chrono::milliseconds(100));
		rows = countRows(dir, detail);
	}
	r.notes.push_back(fmt("db_rows=%ld", rows));
	r.notes.push_back(fmt("expected_rows=%llu", (unsigned long long)expected));
	if (!detail.empty())
		r.notes.push_back("tables=" + detail);
	Counters cEnd = snapshotCounters();
	if (rows >= 0 && (uint64_t)rows == expected)
		r.rowsVerified = "yes";
	else if (status == "OK")
		status = streaming ? "NOT_STORED" : "ROWS_MISMATCH";
	if (!streaming && cEnd.appendRows != totalAcked)
		r.notes.push_back(fmt("plugin_rows=%llu", (unsigned long long)cEnd.appendRows));
	if (cEnd.appendErrors || cEnd.streamErrors)
		r.notes.push_back(fmt("plugin_errors=%llu",
				(unsigned long long)(cEnd.appendErrors + cEnd.streamErrors)));

	if (status == "OK" && !streaming)
	{
		bool binary = iequalsPrefix(r.contentType, BINARY_CONTENT_TYPE);
		if ((o.format == "binary") != binary)
			status = "FORMAT_MISMATCH";
	}
	if (status == "OK" && BENCH_STREAM_CLIENT && !streaming)
		status = "NOT_STREAMING";

	uint64_t serverErrors = g_shared->logErrors;
	if (serverErrors)
	{
		lock_guard<mutex> guard(g_serverMutex);
		r.notes.push_back(fmt("server_log_errors=%llu", (unsigned long long)serverErrors));
		r.notes.push_back(string("server_first_error=") + string(g_shared->firstError).substr(0, 160));
	}
	if (g_clientErrors)
	{
		lock_guard<mutex> guard(g_clientMutex);
		r.notes.push_back(fmt("client_log_errors=%d", (int)g_clientErrors));
		r.notes.push_back("client_first_error=" + g_clientFirstError.substr(0, 160));
	}

	// The server is no longer needed: free its memory before the offline work
	killServer();

	g_phase = "offline";
	offlineMeasurements(o, pool, r, streaming);

	r.status = status;
	g_phase = "done";
}

int main(int argc, char **argv)
{
	Options o;
	if (!parseOptions(argc, argv, o))
	{
		usage();
		return 64;
	}
	if (!getenv("FLEDGE_ROOT") && strlen(BENCH_DEFAULT_FLEDGE_ROOT))
		setenv("FLEDGE_ROOT", BENCH_DEFAULT_FLEDGE_ROOT, 1);
	if (!getenv("FLEDGE_ROOT"))
	{
		cerr << "FLEDGE_ROOT must point at a built Fledge tree (plugins/storage/<name>/lib<name>.so)" << endl;
		return 64;
	}
	// Selects the reading format in the client (and is inherited by the server)
	setenv("FLEDGE_READING_FORMAT", o.format.c_str(), 1);
	signal(SIGPIPE, SIG_IGN);

	Result r;
	r.status = "SETUP_ERROR";
	{
		double load[3] = {0, 0, 0};
		getloadavg(load, 3);
		time_t now = time(NULL);
		struct tm tm;
		gmtime_r(&now, &tm);
		char stamp[40];
		strftime(stamp, sizeof(stamp), "%Y-%m-%dT%H:%M:%SZ", &tm);
		r.notes.push_back(string("utc=") + stamp);
		r.notes.push_back(fmt("load1=%.2f", load[0]));
		r.notes.push_back(fmt("api_threads=%d worker_pool=%d", o.apiThreads, o.workerPool));
		r.notes.push_back(string("opt=") + BENCH_OPT_FLAGS);
		if (!o.notes.empty())
			r.notes.push_back(o.notes);
	}

	g_shared = (Shared *)mmap(NULL, sizeof(Shared), PROT_READ | PROT_WRITE,
				  MAP_SHARED | MAP_ANONYMOUS, -1, 0);
	if (g_shared == MAP_FAILED)
	{
		perror("mmap");
		return 70;
	}
	memset((void *)g_shared, 0, sizeof(Shared));

	// One fresh database directory per run
	mkdirs(o.workdir);
	string dir = o.workdir + "/" + fmt("%s-%s-b%d-r%d-%ld-%d", o.plugin.c_str(), o.payload.c_str(),
					   o.batch, o.run, (long)time(NULL), (int)getpid());
	bool ownDir = mkdir(dir.c_str(), 0755) == 0;
	string err;
	if (!ownDir)
	{
		r.notes.push_back("cannot create " + dir + ": " + strerror(errno));
		writeCsv(o, r);
		return 2;
	}
	if (!createDatabases(o, dir, err))
	{
		r.notes.push_back(err);
		writeCsv(o, r);
		return 2;
	}

	fflush(NULL);
	g_serverPid = fork();
	if (g_serverPid < 0)
	{
		r.notes.push_back(string("fork failed: ") + strerror(errno));
		writeCsv(o, r);
		return 2;
	}
	if (g_serverPid == 0)
	{
		try {
			serverMain(o, dir);
		} catch (exception& e) {
			serverFail(string("server threw: ") + e.what());
		} catch (...) {
			serverFail("server threw an unknown exception");
		}
		_exit(1);
	}

	// The benchmark runs in a worker thread, this thread is the watchdog
	mutex m;
	condition_variable cv;
	bool done = false;
	double started = nowSec();
	thread worker([&]() {
		try {
			runBenchmark(o, dir, r);
		} catch (exception& e) {
			r.status = "ERROR";
			r.notes.push_back(string("benchmark threw: ") + e.what());
		}
		lock_guard<mutex> guard(m);
		done = true;
		cv.notify_all();
	});

	int rc = 0;
	{
		// The run is abandoned when it has taken longer than the timeout
		// (plus the sustained duration), or when one readingAppend call
		// has been blocked for longer than the timeout.
		unique_lock<mutex> lk(m);
		double limit = (double)o.timeout + o.sustainSeconds;
		bool finished = false;
		while (!(finished = cv.wait_for(lk, chrono::milliseconds(250), [&]() { return done; })))
		{
			double now = nowSec();
			if (now - started >= limit)
				break;
			if (g_inAppend && now - g_appendStarted.load() >= (double)o.timeout)
				break;
		}
		if (!finished)
		{
			// The worker is stuck. Report what is known and leave; the
			// worker thread and the server die with this process.
			const char *phase = g_phase;
			bool inLoop = strcmp(phase, "warmup") == 0 || strcmp(phase, "timed") == 0 ||
				      strcmp(phase, "stream-drain") == 0 || strcmp(phase, "warmup-drain") == 0;
			Result t;
			t.status = inLoop ? "HANG" : "TIMEOUT";
			t.notes = r.notes;	// benign race: the worker is blocked
			t.notes.push_back(fmt("watchdog=%ds phase=%s", o.timeout, phase));
			t.notes.push_back(fmt("appends_done=%llu readings_sent=%llu readings_acked=%llu",
					(unsigned long long)g_appendsDone.load(),
					(unsigned long long)g_readingsSent.load(),
					(unsigned long long)g_readingsAcked.load()));
			if (g_inAppend)
				t.notes.push_back(fmt("blocked_in_readingAppend_for=%.1fs",
						nowSec() - g_appendStarted.load()));
			t.notes.push_back(fmt("server_stream_readings=%llu server_post_calls=%llu",
					(unsigned long long)g_shared->streamReadings.load(),
					(unsigned long long)g_shared->postCalls.load()));
			string detail;
			long rows = countRows(dir, detail);
			t.notes.push_back(fmt("db_rows=%ld", rows));
			if (g_shared->logErrors)
				t.notes.push_back(string("server_first_error=") +
						string(g_shared->firstError).substr(0, 160));
			t.readings = g_readingsAcked;
			t.appends = g_appendsDone;
			t.duration = nowSec() - started;
			killServer();
			writeCsv(o, t);
			if (!o.keepDb)
				removeRunDir(o, dir);
			fflush(NULL);
			_exit(3);
		}
	}
	worker.join();
	killServer();
	r.notes.push_back(fmt("run_seconds=%.1f", nowSec() - started));
	writeCsv(o, r);
	if (!o.keepDb)
		removeRunDir(o, dir);
	else
		cout << "database directory kept: " << dir << endl;
	rc = r.status == "OK" ? 0 : 1;
	fflush(NULL);
	// Skip static destructors: the client and logger threads are still alive
	_exit(rc);
}
