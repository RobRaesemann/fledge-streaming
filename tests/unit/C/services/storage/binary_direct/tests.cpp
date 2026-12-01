/*
 * Equivalence tests of the direct binary readings append
 * (plugin_reading_append_binary, see reading_append_binary.h).
 *
 * Four storage services run in forked children, each a real StorageApi on
 * loopback with its own fresh databases:
 *
 *   json      sqlitelb, sent the JSON payload
 *   envelope  sqlitelb, sent the binary body, started with
 *             FLEDGE_BINARY_DIRECT=0: decode, re-encode as JSON, JSON append
 *   direct    sqlitelb, sent the binary body, default environment: decode,
 *             plugin_reading_append_binary
 *   spy       a plugin without plugin_reading_append_binary that records
 *             the payloads it is given, sent the binary body
 *
 * Every batch is sent to json, envelope and direct and the three must give
 * the same HTTP status and response body and leave the same rows behind:
 * id, asset_code, reading and user_ts compared byte for byte (hex), and ts
 * (the insert time, set by the database) present. Whether a batch is
 * accepted at all is part of what must be equal: several batches below are
 * refused by the JSON path because Reading::toJSON() does not produce JSON
 * for them, and the direct path must refuse them in the same way.
 *
 *   FLEDGE_ROOT=<tree with plugins/storage/sqlitelb> ./RunBinaryDirectTests
 *
 * Copyright (c) 2026 Dianomic Systems
 *
 * Released under the Apache 2.0 Licence
 */
#include <gtest/gtest.h>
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
#include <storage_client.h>
#include <plugin.h>
#include <plugin_manager.h>
#include <management_api.h>
#include <reading_stream.h>
#include <plugin_configuration.h>
#include <storage_plugin.h>
#include <storage_stats.h>
#include <storage_registry.h>
#include <perfmonitors.h>
#include <stream_handler.h>
#include <storage_api.h>
#include <reading_binary_codec.h>
#include <reading_append_binary.h>

#include <stdlib.h>
#include <unistd.h>
#include <signal.h>
#include <limits.h>
#include <float.h>
#include <math.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <sys/prctl.h>
#include <chrono>
#include <string>
#include <sstream>
#include <fstream>
#include <thread>
#include <mutex>
#include <atomic>
#include <random>
#include <map>
#include <vector>

using namespace std;
using HttpClient = SimpleWeb::Client<SimpleWeb::HTTP>;
using TestHttpServer = SimpleWeb::Server<SimpleWeb::HTTP>;

namespace {

/* The counters of a server, see ReadingAppendCounters */
struct Counters {
	uint64_t json, binary, rejected, direct, declined, envelopes;
	uint64_t decodeNs, reencodeNs, pluginNs;
	int	 directEnabled, hasSymbol;
};

/* One storage service in a child process */
struct Arm {
	string		name;
	string		plugin;
	bool		binary;		// Format of the appends sent to it
	const char	*directEnv;	// FLEDGE_BINARY_DIRECT for the server, NULL: unset
	pid_t		pid;
	int		cmdFd, respFd;
	unsigned short	port;
	string		dir;
	long		lastId;		// Highest row id already compared

	Arm(const string& n, const string& p, bool b, const char *env) :
		name(n), plugin(p), binary(b), directEnv(env), pid(-1), cmdFd(-1), respFd(-1),
		port(0), lastId(0) {};
};

Arm	g_json("json", "sqlitelb", false, NULL);
Arm	g_envelope("envelope", "sqlitelb", true, "0");
Arm	g_direct("direct", "sqlitelb", true, NULL);
Arm	g_spy("spy", "envelopespy", true, NULL);
string	g_root;

string runCommand(const string& cmd)
{
	string out;
	FILE *p = popen(cmd.c_str(), "r");
	if (!p)
		return out;
	char buf[65536];
	size_t n;
	while ((n = fread(buf, 1, sizeof(buf), p)) > 0)
		out.append(buf, n);
	pclose(p);
	return out;
}

string sqliteCli()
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

vector<string> lines(const string& out)
{
	vector<string> rows;
	size_t start = 0, nl;
	while ((nl = out.find('\n', start)) != string::npos)
	{
		rows.push_back(out.substr(start, nl - start));
		start = nl + 1;
	}
	if (start < out.size())
		rows.push_back(out.substr(start));
	return rows;
}

string sql(const Arm& arm, const string& statement)
{
	string file = arm.dir + "/query.sql";
	{
		ofstream f(file);
		f << statement << "\n";
	}
	return runCommand(sqliteCli() + " '" + arm.dir + "/readings.db' < '" + file + "' 2>&1");
}

/*
 * Every column of the rows with an id above `afterId`. The text columns are
 * dumped as hex so that the comparison is of bytes and no content can upset
 * the line format. ts is the time of the insert: only that it was set.
 */
vector<string> dumpRows(const Arm& arm, long afterId)
{
	return lines(sql(arm, "select id || '|' || hex(asset_code) || '|' || hex(reading) || '|' || "
			"typeof(reading) || '|' || coalesce(hex(user_ts), 'NULL') || '|' || "
			"(ts is not null and length(ts) = 29) from readings where id > " +
			to_string(afterId) + " order by id;"));
}

/* The reading column of the rows of one asset, in id order */
vector<string> readingsOf(const Arm& arm, const string& asset)
{
	return lines(sql(arm, "select reading from readings where asset_code = '" + asset + "' order by id;"));
}

/* user_ts of the rows of one asset, in id order */
vector<string> userTsOf(const Arm& arm, const string& asset)
{
	return lines(sql(arm, "select user_ts from readings where asset_code = '" + asset + "' order by id;"));
}

/* Create the databases like scripts/plugins/storage/sqlitelb.sh does */
bool createDatabases(const string& dir)
{
	string scripts = string(BINARY_DIRECT_REPO_ROOT) + "/scripts/plugins/storage/sqlitelb";
	mkdir((dir + "/etc").c_str(), 0755);
	string cli = sqliteCli();
	string cmd1 = "cd '" + dir + "' && printf \"PRAGMA page_size = 4096;\\nATTACH DATABASE '" + dir +
		"/fledge.db' AS 'fledge';\\n.read '" + scripts + "/init.sql'\\n.quit\\n\" | " + cli +
		" '" + dir + "/fledge.db' > '" + dir + "/init.out' 2>&1";
	string cmd2 = "cd '" + dir + "' && printf \"PRAGMA page_size = 4096;\\nATTACH DATABASE '" + dir +
		"/readings.db' AS 'readings';\\n.read '" + scripts + "/init_readings.sql'\\n.quit\\n\" | " +
		cli + " '" + dir + "/readings.db' >> '" + dir + "/init.out' 2>&1";
	return system(cmd1.c_str()) == 0 && system(cmd2.c_str()) == 0;
}

bool writeAll(int fd, const string& s)
{
	size_t done = 0;
	while (done < s.size())
	{
		ssize_t n = write(fd, s.data() + done, s.size() - done);
		if (n <= 0)
			return false;
		done += (size_t)n;
	}
	return true;
}

bool readLine(int fd, string& line)
{
	line.clear();
	char c;
	for (;;)
	{
		ssize_t n = read(fd, &c, 1);
		if (n <= 0)
			return false;
		if (c == '\n')
			return true;
		line += c;
	}
}

/*
 * The child: host a StorageApi for one arm and answer the parent's
 * commands. 'C': one line of counters. 'Q' or end of file: exit.
 */
void serveArm(const Arm& arm, int cmdFd, int respFd)
{
	prctl(PR_SET_PDEATHSIG, SIGKILL);
	setenv("FLEDGE_DATA", arm.dir.c_str(), 1);
	if (arm.directEnv)
		setenv(BINARY_DIRECT_ENV, arm.directEnv, 1);
	else
		unsetenv(BINARY_DIRECT_ENV);
	setenv("FLEDGE_PLUGIN_PATH", BINARY_DIRECT_PLUGIN_PATH, 1);
	setenv("ENVELOPE_SPY_FILE", (arm.dir + "/payloads").c_str(), 1);

	Logger *logger = new Logger("BinaryDirectTests-" + arm.name);
	logger->setMinLevel("warning");

	PluginManager *manager = PluginManager::getInstance();
	manager->setPluginType(PLUGIN_TYPE_ID_STORAGE);
	PLUGIN_HANDLE handle = manager->loadPlugin(arm.plugin, PLUGIN_TYPE_STORAGE);
	if (!handle)
	{
		writeAll(respFd, "ERROR cannot load plugin " + arm.plugin + "\n");
		_exit(1);
	}
	StoragePlugin *plugin = new StoragePlugin(arm.plugin, handle);

	new ManagementApi("BinaryDirectTests", 0);
	StorageApi *api = new StorageApi(0, 1, 4);
	api->setPlugin(plugin);
	api->initResources();
	api->start();
	unsigned short port = 0;
	for (int i = 0; i < 200 && port == 0; i++)
	{
		try {
			port = api->getListenerPort();
		} catch (...) {
			port = 0;
		}
		if (!port)
			this_thread::sleep_for(chrono::milliseconds(50));
	}
	if (!port)
	{
		writeAll(respFd, "ERROR storage API did not start\n");
		_exit(1);
	}
	writeAll(respFd, "PORT " + to_string(port) + "\n");

	char cmd;
	while (read(cmdFd, &cmd, 1) == 1)
	{
		if (cmd == 'Q')
			break;
		if (cmd == 'C')
		{
			const ReadingAppendCounters& c = api->getReadingAppendCounters();
			ostringstream line;
			line << c.jsonRequests.load() << " " << c.binaryRequests.load() << " "
				<< c.binaryRejected.load() << " " << c.binaryDirectRequests.load() << " "
				<< c.binaryDirectDeclined.load() << " " << c.binaryDirectEnvelopes.load() << " "
				<< c.decodeNs.load() << " " << c.reencodeNs.load() << " " << c.pluginNs.load() << " "
				<< (api->getBinaryDirect() ? 1 : 0) << " "
				<< (plugin->hasBinaryAppendSupport() ? 1 : 0) << "\n";
			writeAll(respFd, line.str());
		}
	}
	_exit(0);
}

bool startArm(Arm& arm)
{
	arm.dir = g_root + "/" + arm.name;
	if (mkdir(arm.dir.c_str(), 0755) != 0)
		return false;
	if (arm.plugin == "sqlitelb" && !createDatabases(arm.dir))
		return false;
	int cmd[2], resp[2];
	if (pipe(cmd) != 0 || pipe(resp) != 0)
		return false;
	arm.pid = fork();
	if (arm.pid < 0)
		return false;
	if (arm.pid == 0)
	{
		close(cmd[1]);
		close(resp[0]);
		serveArm(arm, cmd[0], resp[1]);
		_exit(0);
	}
	close(cmd[0]);
	close(resp[1]);
	arm.cmdFd = cmd[1];
	arm.respFd = resp[0];
	string line;
	if (!readLine(arm.respFd, line) || line.compare(0, 5, "PORT ") != 0)
	{
		fprintf(stderr, "arm %s: %s\n", arm.name.c_str(), line.c_str());
		return false;
	}
	arm.port = (unsigned short)atoi(line.c_str() + 5);
	return arm.port != 0;
}

void stopArm(Arm& arm)
{
	if (arm.pid > 0)
	{
		writeAll(arm.cmdFd, "Q");
		int status;
		for (int i = 0; i < 40; i++)
		{
			if (waitpid(arm.pid, &status, WNOHANG) == arm.pid)
			{
				arm.pid = -1;
				return;
			}
			this_thread::sleep_for(chrono::milliseconds(50));
		}
		kill(arm.pid, SIGKILL);
		waitpid(arm.pid, &status, 0);
		arm.pid = -1;
	}
}

Counters counters(const Arm& arm)
{
	Counters c;
	memset(&c, 0, sizeof(c));
	string line;
	if (writeAll(arm.cmdFd, "C") && readLine(arm.respFd, line))
	{
		istringstream in(line);
		in >> c.json >> c.binary >> c.rejected >> c.direct >> c.declined >> c.envelopes
			>> c.decodeNs >> c.reencodeNs >> c.pluginNs >> c.directEnabled >> c.hasSymbol;
	}
	else
	{
		ADD_FAILURE() << "no counters from arm " << arm.name;
	}
	return c;
}

/* POST a body to a server, return "<status>|<body>" */
string httpRequest(const Arm& arm, const string& method, const string& path, const string& body,
		const string& contentType = "")
{
	HttpClient client("localhost:" + to_string(arm.port));
	SimpleWeb::CaseInsensitiveMultimap headers;
	if (!contentType.empty())
		headers.emplace("Content-Type", contentType);
	try {
		auto res = client.request(method, path, body, headers);
		return res->status_code + "|" + res->content.string();
	} catch (const exception& e) {
		return string("EXCEPTION|") + e.what();
	}
}

/* The JSON payload exactly as StorageClient::postReadings builds it */
string jsonPayload(const vector<Reading *>& readings)
{
	ostringstream convert;
	convert << "{ \"readings\" : [ ";
	for (auto it = readings.cbegin(); it != readings.cend(); ++it)
	{
		if (it != readings.cbegin())
			convert << ", ";
		convert << (*it)->toJSON();
	}
	convert << " ] }";
	return convert.str();
}

/* Send a batch to one arm in the format of that arm */
string append(const Arm& arm, const vector<Reading *>& readings)
{
	if (arm.binary)
	{
		string body;
		ReadingBinaryCodec::encode(readings, body);
		return httpRequest(arm, "POST", "/storage/reading", body, READINGS_BINARY_CONTENT_TYPE);
	}
	return httpRequest(arm, "POST", "/storage/reading", jsonPayload(readings));
}

/* What happened to a batch that was sent to the three sqlitelb arms */
struct Outcome {
	string	response;	// "<status>|<body>" of the direct arm
	bool	accepted;	// HTTP 200
	long	rows;		// New rows in the direct arm
	long	direct;		// Batches the plugin stored directly: 0 or 1
	long	declined;	// Batches the plugin declined: 0 or 1
	bool	equal;		// All three arms agree
};

/*
 * Send a batch to json, envelope and direct and require that the three
 * give the same response and the same new rows.
 */
Outcome ingest(const vector<Reading *>& readings, const string& what)
{
	Outcome o;
	// Encode first: a batch the binary format cannot carry must not reach any arm
	string binaryBody;
	ReadingBinaryCodec::encode(readings, binaryBody);
	Counters before = counters(g_direct);
	string rj = append(g_json, readings);
	string re = append(g_envelope, readings);
	string rd = append(g_direct, readings);
	Counters after = counters(g_direct);
	o.response = rd;
	o.accepted = rd.compare(0, 4, "200 ") == 0;
	o.direct = (long)(after.direct - before.direct);
	o.declined = (long)(after.declined - before.declined);
	o.equal = true;

	EXPECT_EQ(rj, re) << what << ": json and binary-envelope responses differ";
	EXPECT_EQ(rj, rd) << what << ": json and binary-direct responses differ";
	EXPECT_EQ(1, o.direct + o.declined) << what << ": the direct entry point was not called exactly once";
	if (rj != re || rj != rd)
		o.equal = false;

	vector<string> dj = dumpRows(g_json, g_json.lastId);
	vector<string> de = dumpRows(g_envelope, g_envelope.lastId);
	vector<string> dd = dumpRows(g_direct, g_direct.lastId);
	o.rows = (long)dd.size();
	EXPECT_EQ(dj.size(), de.size()) << what << ": row counts differ, json vs binary-envelope";
	EXPECT_EQ(dj.size(), dd.size()) << what << ": row counts differ, json vs binary-direct";
	if (dj.size() != de.size() || dj.size() != dd.size())
		o.equal = false;
	size_t reported = 0;
	for (size_t i = 0; i < dj.size() && i < dd.size() && i < de.size(); i++)
	{
		if (dj[i] != dd[i] || dj[i] != de[i])
		{
			o.equal = false;
			if (reported++ < 3)
			{
				ADD_FAILURE() << what << ": row " << i << " differs\n  json    : " << dj[i]
					<< "\n  envelope: " << de[i] << "\n  direct  : " << dd[i];
			}
		}
	}
	// Remember how far the comparison got
	Arm *arms[] = { &g_json, &g_envelope, &g_direct };
	for (Arm *arm : arms)
	{
		string max = sql(*arm, "select coalesce(max(id), 0) from readings;");
		arm->lastId = atol(max.c_str());
	}
	return o;
}

/* ---- building readings ---- */

Datapoint *dp(const string& name, const DatapointValue& v)
{
	DatapointValue copy(v);
	return new Datapoint(name, copy);
}

Datapoint *dpS(const string& name, const string& value) { return dp(name, DatapointValue(value)); }
Datapoint *dpI(const string& name, long value) { return dp(name, DatapointValue(value)); }
Datapoint *dpF(const string& name, double value) { return dp(name, DatapointValue(value)); }

Datapoint *dpArray(const string& name, const vector<double>& values)
{
	DatapointValue dv(values);
	return new Datapoint(name, dv);
}

Datapoint *dp2D(const string& name, const vector<vector<double> >& rows)
{
	vector<vector<double> *> v;
	for (const auto& row : rows)
		v.push_back(new vector<double>(row));
	DatapointValue dv(v);
	for (auto row : v)
		delete row;
	return new Datapoint(name, dv);
}

/* Takes ownership of the children */
Datapoint *dpNested(const string& name, const vector<Datapoint *>& children, bool isDict)
{
	vector<Datapoint *> *vec = new vector<Datapoint *>(children);
	DatapointValue dv(vec, isDict);
	return new Datapoint(name, dv);
}

Datapoint *dpImage(const string& name, int width, int height, int depth)
{
	size_t nBytes = (size_t)width * height * (depth / 8);
	vector<unsigned char> pixels(nBytes + 1);
	for (size_t i = 0; i < nBytes; i++)
		pixels[i] = (unsigned char)(i * 7 + 3);
	DatapointValue dv(new DPImage(width, height, depth, pixels.data()));
	return new Datapoint(name, dv);
}

Datapoint *dpBuffer(const string& name, size_t itemSize, size_t count)
{
	DataBuffer *buffer = new DataBuffer(itemSize, count);
	unsigned char *data = (unsigned char *)buffer->getData();
	for (size_t i = 0; i < itemSize * count; i++)
		data[i] = (unsigned char)(i * 13 + 5);
	DatapointValue dv(buffer);
	return new Datapoint(name, dv);
}

long g_clock = 1700000000;

Reading *mk(const string& asset, const vector<Datapoint *>& dps)
{
	Reading *r = new Reading(asset, dps);
	struct timeval tv;
	tv.tv_sec = g_clock++;
	tv.tv_usec = (g_clock * 7919) % 1000000;
	r->setUserTimestamp(tv);
	tv.tv_sec += 3;
	r->setTimestamp(tv);
	return r;
}

Reading *mkAt(const string& asset, long sec, long usec)
{
	vector<Datapoint *> dps;
	dps.push_back(dpI("n", 1));
	Reading *r = new Reading(asset, dps);
	struct timeval tv;
	tv.tv_sec = sec;
	tv.tv_usec = usec;
	r->setUserTimestamp(tv);
	tv.tv_sec = 1700000000;
	tv.tv_usec = 5;
	r->setTimestamp(tv);
	return r;
}

void freeReadings(vector<Reading *>& v)
{
	for (auto r : v)
		delete r;
	v.clear();
}

/* Ingest a batch of one reading with one datapoint and free it */
Outcome ingestOne(const string& asset, Datapoint *datapoint, const string& what)
{
	vector<Reading *> v;
	vector<Datapoint *> dps;
	dps.push_back(datapoint);
	v.push_back(mk(asset, dps));
	Outcome o = ingest(v, what);
	freeReadings(v);
	return o;
}

/* A batch of plain readings like a south service produces */
vector<Reading *> plainBatch(const string& asset, int n)
{
	vector<Reading *> v;
	for (int i = 0; i < n; i++)
	{
		vector<Datapoint *> dps;
		dps.push_back(dpI("count", i * 1000003L - 7));
		dps.push_back(dpF("temperature", i * 0.1 - 3.25));
		dps.push_back(dpF("pressure", 1013.25 + i / 7.0));
		dps.push_back(dpS("state", string("running \"fast\" it's ") + to_string(i)));
		v.push_back(mk(asset, dps));
	}
	return v;
}

class BinaryDirectEnvironment : public ::testing::Environment {
	public:
		void SetUp() override
		{
			const char *tmp = getenv("TMPDIR");
			string tmpl = string(tmp && *tmp ? tmp : "/tmp") + "/fledge-binary-direct-XXXXXX";
			char *dir = mkdtemp(&tmpl[0]);
			ASSERT_TRUE(dir != NULL);
			g_root = dir;
			ASSERT_TRUE(startArm(g_json)) << "see " << g_root;
			ASSERT_TRUE(startArm(g_envelope)) << "see " << g_root;
			ASSERT_TRUE(startArm(g_direct)) << "see " << g_root;
			ASSERT_TRUE(startArm(g_spy)) << "see " << g_root;
			// The parent logs too (Reading, StorageClient)
			Logger *logger = new Logger("BinaryDirectTests");
			logger->setMinLevel("warning");
		}
		void TearDown() override
		{
			stopArm(g_json);
			stopArm(g_envelope);
			stopArm(g_direct);
			stopArm(g_spy);
			if (!::testing::UnitTest::GetInstance()->Failed() && !getenv("BINARY_DIRECT_KEEP"))
			{
				string cmd = "rm -rf '" + g_root + "'";
				if (system(cmd.c_str()) != 0)
					fprintf(stderr, "could not remove %s\n", g_root.c_str());
			}
			else
			{
				fprintf(stderr, "databases kept in %s\n", g_root.c_str());
			}
		}
};

} // namespace

/* The arms are what they claim to be */
TEST(BinaryDirect, ArmsAndSwitch)
{
	Counters j = counters(g_json), e = counters(g_envelope), d = counters(g_direct), s = counters(g_spy);
	// sqlitelb has the entry point, the spy plugin does not
	EXPECT_EQ(1, j.hasSymbol);
	EXPECT_EQ(1, e.hasSymbol);
	EXPECT_EQ(1, d.hasSymbol);
	EXPECT_EQ(0, s.hasSymbol);
	// Direct is the default; FLEDGE_BINARY_DIRECT=0 turns it off
	EXPECT_EQ(1, j.directEnabled);
	EXPECT_EQ(0, e.directEnabled);
	EXPECT_EQ(1, d.directEnabled);
	EXPECT_EQ(1, s.directEnabled);
}

TEST(BinaryDirect, PlainReadingsGoDirect)
{
	Counters j0 = counters(g_json), e0 = counters(g_envelope), d0 = counters(g_direct);
	vector<Reading *> v = plainBatch("plain", 5);
	Outcome o = ingest(v, "plain");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ("200 OK|{ \"response\" : \"appended\", \"readings_added\" : 5 }", o.response);
	EXPECT_EQ(5, o.rows);
	EXPECT_EQ(1, o.direct);
	EXPECT_EQ(0, o.declined);

	Counters j1 = counters(g_json), e1 = counters(g_envelope), d1 = counters(g_direct);
	// json: a JSON request, nothing decoded
	EXPECT_EQ(j0.json + 1, j1.json);
	EXPECT_EQ(j0.binary, j1.binary);
	EXPECT_EQ(j0.decodeNs, j1.decodeNs);
	EXPECT_EQ(j0.reencodeNs, j1.reencodeNs);
	EXPECT_GT(j1.pluginNs, j0.pluginNs);
	// envelope (FLEDGE_BINARY_DIRECT=0): decoded and re-encoded, the direct entry point is not used
	EXPECT_EQ(e0.binary + 1, e1.binary);
	EXPECT_EQ(e0.direct, e1.direct);
	EXPECT_EQ(e0.declined, e1.declined);
	EXPECT_GT(e1.decodeNs, e0.decodeNs);
	EXPECT_GT(e1.reencodeNs, e0.reencodeNs);
	EXPECT_GT(e1.pluginNs, e0.pluginNs);
	// direct: decoded, no JSON built at all
	EXPECT_EQ(d0.binary + 1, d1.binary);
	EXPECT_EQ(d0.direct + 1, d1.direct);
	EXPECT_EQ(d0.json, d1.json);
	EXPECT_GT(d1.decodeNs, d0.decodeNs);
	EXPECT_EQ(d0.reencodeNs, d1.reencodeNs);
	EXPECT_EQ(d0.envelopes, d1.envelopes);
	EXPECT_GT(d1.pluginNs, d0.pluginNs);

	// What is stored is the RapidJSON rewrite of the payload: a single
	// quote is doubled by the plugin's escape() (in every arm)
	vector<string> rows = readingsOf(g_direct, "plain");
	ASSERT_EQ(5u, rows.size());
	EXPECT_EQ("{\"count\":-7,\"temperature\":-3.25,\"pressure\":1013.25,\"state\":\"running \\\"fast\\\" it''s 0\"}",
			rows[0]);
	EXPECT_EQ(rows, readingsOf(g_json, "plain"));
}

TEST(BinaryDirect, EmptyBatch)
{
	vector<Reading *> v;
	Outcome o = ingest(v, "empty batch");
	EXPECT_EQ("200 OK|{ \"response\" : \"appended\", \"readings_added\" : 0 }", o.response);
	EXPECT_EQ(0, o.rows);
	EXPECT_EQ(1, o.direct);
}

TEST(BinaryDirect, Integers)
{
	vector<Reading *> v;
	vector<Datapoint *> dps;
	dps.push_back(dpI("zero", 0));
	dps.push_back(dpI("one", 1));
	dps.push_back(dpI("minus", -1));
	dps.push_back(dpI("int32max", 2147483647L));
	dps.push_back(dpI("int32min", -2147483648L));
	dps.push_back(dpI("uint32max", 4294967295L));
	dps.push_back(dpI("above32", 4294967296L));
	dps.push_back(dpI("below32", -4294967297L));
	dps.push_back(dpI("two53plus1", 9007199254740993L));
	dps.push_back(dpI("max", LONG_MAX));
	dps.push_back(dpI("min", LONG_MIN));
	v.push_back(mk("integers", dps));
	Outcome o = ingest(v, "integers");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(1, o.direct);
	vector<string> rows = readingsOf(g_direct, "integers");
	ASSERT_EQ(1u, rows.size());
	EXPECT_EQ("{\"zero\":0,\"one\":1,\"minus\":-1,\"int32max\":2147483647,\"int32min\":-2147483648,"
			"\"uint32max\":4294967295,\"above32\":4294967296,\"below32\":-4294967297,"
			"\"two53plus1\":9007199254740993,\"max\":9223372036854775807,\"min\":-9223372036854775808}",
			rows[0]);
}

/*
 * Floats are not stored as sent, in any arm: toJSON() prints "%.10f" and
 * the plugin stores what RapidJSON makes of that text.
 */
TEST(BinaryDirect, Floats)
{
	vector<Reading *> v;
	vector<Datapoint *> dps;
	dps.push_back(dpF("zero", 0.0));
	dps.push_back(dpF("negzero", -0.0));
	dps.push_back(dpF("one", 1.0));
	dps.push_back(dpF("half", 1.5));
	dps.push_back(dpF("neg", -3.25));
	dps.push_back(dpF("tenth", 0.1));
	dps.push_back(dpF("third", 1.0 / 3.0));
	dps.push_back(dpF("tiny", 1e-11));		// below the 10 decimals: 0.0
	dps.push_back(dpF("negtiny", -1e-11));		// -0.0
	dps.push_back(dpF("small", 1e-10));
	dps.push_back(dpF("pi", 3.141592653589793));
	dps.push_back(dpF("big", 123456789.125));
	dps.push_back(dpF("e15", 1e15));
	dps.push_back(dpF("e20", 1e20));
	dps.push_back(dpF("e21", 1e21));
	dps.push_back(dpF("two53", 9007199254740992.0));
	v.push_back(mk("floats", dps));
	Outcome o = ingest(v, "floats");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(1, o.direct);
	vector<string> rows = readingsOf(g_direct, "floats");
	ASSERT_EQ(1u, rows.size());
	EXPECT_EQ("{\"zero\":0.0,\"negzero\":-0.0,\"one\":1.0,\"half\":1.5,\"neg\":-3.25,\"tenth\":0.1,"
			"\"third\":0.3333333333,\"tiny\":0.0,\"negtiny\":-0.0,\"small\":1e-10,"
			"\"pi\":3.1415926536,\"big\":123456789.125,\"e15\":1000000000000000.0,"
			"\"e20\":100000000000000000000.0,\"e21\":1e21,\"two53\":9007199254740992.0}",
			rows[0]);
}

/*
 * The whole range of magnitudes, each value in a batch of its own because
 * some of them are not accepted: "%.10f" of a float of 1e89 and above does
 * not fit the 100 byte buffer of DatapointValue::toString(), the text is cut
 * off and a different, much smaller, number is stored; where the cut leaves
 * a number ending in "." the payload is not JSON and the append fails. All
 * of that must be the same in the three arms.
 */
TEST(BinaryDirect, FloatMagnitudes)
{
	int accepted = 0, refused = 0, direct = 0;
	for (int e = -320; e <= 308; e += 3)
	{
		double d = pow(10.0, e) * 1.2345678901234567;
		for (int sign = 0; sign < 2; sign++)
		{
			Outcome o = ingestOne("magnitude", dpF("v", sign ? -d : d), "float 1.23e" + to_string(e));
			EXPECT_TRUE(o.equal);
			accepted += o.accepted ? 1 : 0;
			refused += o.accepted ? 0 : 1;
			direct += (int)o.direct;
		}
	}
	// Exactly the powers of ten around the buffer limit
	for (int e = 85; e <= 102; e++)
	{
		Outcome o = ingestOne("magnitude", dpF("v", pow(10.0, e)), "float 1e" + to_string(e));
		EXPECT_TRUE(o.equal);
		accepted += o.accepted ? 1 : 0;
		refused += o.accepted ? 0 : 1;
		direct += (int)o.direct;
	}
	Outcome o = ingestOne("magnitude", dpF("v", DBL_MAX), "DBL_MAX");
	EXPECT_TRUE(o.equal);
	o = ingestOne("magnitude", dpF("v", DBL_MIN), "DBL_MIN");
	EXPECT_TRUE(o.equal);
	EXPECT_TRUE(o.accepted);
	o = ingestOne("magnitude", dpF("v", 4.9e-324), "denormal");
	EXPECT_TRUE(o.equal);
	EXPECT_TRUE(o.accepted);
	printf("            float magnitudes: %d accepted, %d refused by every arm, %d stored directly\n",
			accepted, refused, direct);
	EXPECT_GT(accepted, 300);
	EXPECT_GT(direct, 300);
}

/*
 * NaN and infinity: toJSON() writes nan / inf / -inf, which is not JSON, so
 * the JSON path refuses the whole batch with a parse error. The direct path
 * declines such a batch and the JSON path then refuses it in the same way.
 */
TEST(BinaryDirect, NaNAndInfinityAreRefusedAsByJSON)
{
	double values[] = { NAN, -NAN, INFINITY, -INFINITY };
	for (double d : values)
	{
		vector<Reading *> v = plainBatch("nonfinite", 3);
		vector<Datapoint *> dps;
		dps.push_back(dpF("bad", d));
		v.push_back(mk("nonfinite", dps));
		Outcome o = ingest(v, "non finite float");
		freeReadings(v);
		EXPECT_TRUE(o.equal);
		EXPECT_FALSE(o.accepted) << o.response;
		EXPECT_EQ(0, o.response.compare(0, 4, "400 ")) << o.response;
		EXPECT_EQ(0, o.rows);
		EXPECT_EQ(1, o.declined);
		EXPECT_EQ(0, o.direct);

		// And inside an array of floats
		vector<double> arr = { 1.0, d, 2.0 };
		o = ingestOne("nonfinite", dpArray("arr", arr), "non finite float in an array");
		EXPECT_TRUE(o.equal);
		EXPECT_FALSE(o.accepted) << o.response;
		EXPECT_EQ(0, o.rows);
		EXPECT_EQ(1, o.declined);
	}
	EXPECT_EQ(0u, readingsOf(g_direct, "nonfinite").size());
}

/* Strings, names and asset codes that the direct path handles itself */
TEST(BinaryDirect, StringsStoredDirectly)
{
	vector<string> samples = {
		"", " ", "plain", "with \"double\" quotes", "\"", "\"\"", "it's", "''", "'\"'",
		"slash / and // more", "{\"json\":[1,2]}", "tab-free but long " + string(5000, 'x'),
		"caf\xc3\xa9 \xe2\x82\xac \xf0\x9f\x98\x80 \xe6\x97\xa5\xe6\x9c\xac",	// UTF-8: 2, 3 and 4 byte
		"\xff\xfe invalid utf8 \x80",						// not UTF-8 at all
		"del \x7f char", "percent %s %d %%", "semi; drop table readings; --", "<xml attr='1'/>",
		"new\xc2\x85line nbsp\xc2\xa0",
	};
	vector<Reading *> v;
	int n = 0;
	for (const string& s : samples)
	{
		vector<Datapoint *> dps;
		dps.push_back(dpS("value", s));
		dps.push_back(dpS(s, "as a name"));
		dps.push_back(dpI(s + "#", n));
		v.push_back(mk("strings", dps));
		// and as the asset code (an empty asset code is covered elsewhere)
		if (!s.empty())
		{
			vector<Datapoint *> one;
			one.push_back(dpI("n", n));
			v.push_back(mk(s, one));
		}
		n++;
	}
	Outcome o = ingest(v, "strings");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(1, o.direct) << "a string without a backslash or a control character was declined";
	EXPECT_EQ((long)(samples.size() * 2 - 1), o.rows);

	vector<string> rows = readingsOf(g_direct, "strings");
	ASSERT_EQ(samples.size(), rows.size());
	EXPECT_EQ("{\"value\":\"with \\\"double\\\" quotes\",\"with \\\"double\\\" quotes\":\"as a name\","
			"\"with \\\"double\\\" quotes#\":3}", rows[3]);
	EXPECT_EQ("{\"value\":\"it''s\",\"it''s\":\"as a name\",\"it''s#\":6}", rows[6]);
}

/*
 * Backslashes and control characters. Reading::escape() does not make valid
 * or faithful JSON of these: "a\b" reaches the plugin as a backspace, "\q"
 * is a parse error, a raw newline is a parse error. The direct path declines
 * every batch that has one anywhere, so that the JSON path decides, and the
 * rest of the batch is stored (or not) exactly as by JSON.
 */
TEST(BinaryDirect, BackslashesAndControlCharactersAreLeftToJSON)
{
	vector<string> samples = {
		"\\", "\\\\", "a\\b", "a\\\\b", "C:\\temp\\new", "trailing\\", "\\leading", "\\\"", "a\\\"b",
		"a\\/b", "\\u0041", "\\u00e9", "\\n", "\\q", "\\x41", "quote then bs \"\\", "\\\\\"", "\\\\\\\"",
		"line1\nline2", "tab\there", "cr\rhere", "bell\x07", "\x01", "esc\x1b[0m", "unit\x1f",
		string("nul\0inside", 10), "\b\f",
	};
	int accepted = 0, refused = 0;
	for (int where = 0; where < 3; where++)	// 0: string value, 1: datapoint name, 2: asset code
	{
		for (const string& s : samples)
		{
			vector<Reading *> v = plainBatch("unsafe_filler", 2);
			vector<Datapoint *> dps;
			dps.push_back(where == 1 ? dpS(s, "v") : dpS("s", where == 0 ? s : "v"));
			v.push_back(mk(where == 2 ? "unsafe" + s : "unsafe", dps));
			vector<Reading *> more = plainBatch("unsafe_filler", 2);
			v.insert(v.end(), more.begin(), more.end());
			Outcome o = ingest(v, "unsafe string, position " + to_string(where));
			freeReadings(v);
			EXPECT_TRUE(o.equal);
			EXPECT_EQ(1, o.declined) << "position " << where << " sample " << s;
			EXPECT_EQ(0, o.direct);
			accepted += o.accepted ? 1 : 0;
			refused += o.accepted ? 0 : 1;
			if (!o.accepted)
			{
				EXPECT_EQ(0, o.rows);
			}
		}
	}
	printf("            unsafe strings: %d batches accepted, %d refused, identically in every arm\n",
			accepted, refused);
	EXPECT_GT(accepted, 0);
	EXPECT_GT(refused, 0);

	// Nested: a backslash deep inside a dict in a list
	vector<Datapoint *> inner;
	inner.push_back(dpS("path", "C:\\dir"));
	vector<Datapoint *> list;
	list.push_back(dpNested("d", inner, true));
	Outcome o = ingestOne("unsafe_nested", dpNested("l", list, false), "nested backslash");
	EXPECT_TRUE(o.equal);
	EXPECT_EQ(1, o.declined);
}

TEST(BinaryDirect, NestedDictsAndLists)
{
	vector<Reading *> v;
	vector<Datapoint *> dps;

	vector<Datapoint *> leaf;
	leaf.push_back(dpI("i", 42));
	leaf.push_back(dpF("f", 2.5));
	leaf.push_back(dpS("s", "deep \"quoted\" it's"));
	vector<double> arr = { 1.0, 2.5, -3.0 };
	leaf.push_back(dpArray("a", arr));
	vector<Datapoint *> level2;
	level2.push_back(dpNested("leaf", leaf, true));
	level2.push_back(dpI("sibling", 7));
	vector<Datapoint *> level1;
	level1.push_back(dpNested("level2", level2, true));
	dps.push_back(dpNested("dict", level1, true));

	vector<Datapoint *> listMembers;
	listMembers.push_back(dpI("ignored name", 1));
	listMembers.push_back(dpF("x", 2.0));
	listMembers.push_back(dpS("y", "three"));
	vector<Datapoint *> dictInList;
	dictInList.push_back(dpI("k", 4));
	listMembers.push_back(dpNested("z", dictInList, true));
	vector<Datapoint *> listInList;
	listInList.push_back(dpI("p", 5));
	listInList.push_back(dpI("q", 6));
	listMembers.push_back(dpNested("w", listInList, false));
	dps.push_back(dpNested("list", listMembers, false));

	dps.push_back(dpNested("emptydict", vector<Datapoint *>(), true));
	dps.push_back(dpNested("emptylist", vector<Datapoint *>(), false));

	// Duplicate names are kept, in order
	vector<Datapoint *> dup;
	dup.push_back(dpI("same", 1));
	dup.push_back(dpI("same", 2));
	dps.push_back(dpNested("dup", dup, true));
	dps.push_back(dpI("top", 1));
	dps.push_back(dpI("top", 2));
	// Names the JSON path could confuse with the envelope
	dps.push_back(dpS("reading", "r"));
	dps.push_back(dpS("asset_code", "a"));
	dps.push_back(dpS("user_ts", "now()"));
	v.push_back(mk("nested", dps));

	// 40 levels deep
	Datapoint *deep = dpI("bottom", 1);
	for (int i = 0; i < 40; i++)
	{
		vector<Datapoint *> one;
		one.push_back(deep);
		deep = dpNested("l" + to_string(i), one, i % 2 == 0);
	}
	vector<Datapoint *> d2;
	d2.push_back(deep);
	v.push_back(mk("nested_deep", d2));

	Outcome o = ingest(v, "nested");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(1, o.direct);
	EXPECT_EQ(2, o.rows);
	vector<string> rows = readingsOf(g_direct, "nested");
	ASSERT_EQ(1u, rows.size());
	EXPECT_EQ("{\"dict\":{\"level2\":{\"leaf\":{\"i\":42,\"f\":2.5,\"s\":\"deep \\\"quoted\\\" it''s\","
			"\"a\":[1,2.5,-3]},\"sibling\":7}},"
			"\"list\":[1,2.0,\"three\",{\"k\":4},[5,6]],"
			"\"emptydict\":{},\"emptylist\":[],\"dup\":{\"same\":1,\"same\":2},\"top\":1,\"top\":2,"
			"\"reading\":\"r\",\"asset_code\":\"a\",\"user_ts\":\"now()\"}", rows[0]);
}

/*
 * Arrays of floats are printed by toJSON() with 6 significant digits and
 * without a decimal point for whole numbers, so those come back as integers
 * (and -0.0 as 0) while 3e+09 comes back as a float. In every arm.
 */
TEST(BinaryDirect, FloatArrays)
{
	vector<Reading *> v;
	vector<Datapoint *> dps;
	vector<double> a = { 0.0, -0.0, 1.0, -1.0, 1.5, 0.1, 1.0 / 3.0, 123456.7, 1234567.0, 12345678.9,
			1e-5, 1e-7, 1.5e-10, 1e20, 1e100, -2.5e-300, 1e300, 999999.5, 4294967296.0,
			3000000000.0, -3000000000.0, 100000.0, 1e6 };
	dps.push_back(dpArray("a", a));
	dps.push_back(dpArray("empty", vector<double>()));
	dps.push_back(dpArray("one", vector<double>(1, 7.25)));
	vector<vector<double> > m = { { 1.0, 2.5, -3.75 }, {}, { 1e10, 1e-10 }, { 0.1 } };
	dps.push_back(dp2D("m", m));
	dps.push_back(dp2D("m0", vector<vector<double> >()));
	v.push_back(mk("arrays", dps));
	Outcome o = ingest(v, "float arrays");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(1, o.direct);
	vector<string> rows = readingsOf(g_direct, "arrays");
	ASSERT_EQ(1u, rows.size());
	EXPECT_EQ("{\"a\":[0,0,1,-1,1.5,0.1,0.333333,123457,1234570.0,12345700.0,0.00001,1e-7,1.5e-10,"
			"100000000000000000000.0,1e100,-2.5e-300,1e300,1000000.0,4294970000.0,3000000000.0,"
			"-3000000000.0,100000,1000000.0],"
			"\"empty\":[],\"one\":[7.25],"
			"\"m\":[[1,2.5,-3.75],[],[10000000000.0,1e-10],[0.1]],\"m0\":[]}", rows[0]);
}

/* Images and data buffers are stored as "__DPIMAGE:..." / "__DATABUFFER:..." strings */
TEST(BinaryDirect, ImagesAndDataBuffers)
{
	vector<Reading *> v;
	vector<Datapoint *> dps;
	dps.push_back(dpImage("img8", 4, 3, 8));
	dps.push_back(dpImage("img16", 5, 2, 16));
	dps.push_back(dpImage("img24", 64, 48, 24));
	dps.push_back(dpImage("empty", 0, 0, 8));
	// Shapes that Base64DataBuffer::encode() handles without overrunning
	dps.push_back(dpBuffer("bytes", 1, 10));
	dps.push_back(dpBuffer("more", 1, 301));
	dps.push_back(dpBuffer("shorts", 2, 9));
	dps.push_back(dpI("n", 1));
	v.push_back(mk("media", dps));
	Outcome o = ingest(v, "images and data buffers");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(1, o.direct);
	vector<string> rows = readingsOf(g_direct, "media");
	ASSERT_EQ(1u, rows.size());
	EXPECT_EQ(0u, rows[0].find("{\"img8\":\"__DPIMAGE:4,3,8_")) << rows[0].substr(0, 80);
	EXPECT_NE(string::npos, rows[0].find("\"bytes\":\"__DATABUFFER:"));
}

/*
 * User timestamps. A Reading always has one, so "missing" does not arise:
 * the nearest things are the epoch and a reading that keeps the time it was
 * created. Anything that does not format as
 * YYYY-MM-DD HH:MM:SS.uuuuuu+00:00 goes through the plugin's formatDate().
 */
TEST(BinaryDirect, UserTimestamps)
{
	vector<Reading *> v;
	v.push_back(mkAt("ts", 0, 0));				// the epoch
	v.push_back(mkAt("ts", 0, 1));
	v.push_back(mkAt("ts", 1, 999999));
	v.push_back(mkAt("ts", 1700000000, 0));
	v.push_back(mkAt("ts", 1700000000, 123456));
	v.push_back(mkAt("ts", 951782400, 500000));		// 2000-02-29
	v.push_back(mkAt("ts", 2147483647, 999999));		// end of 32 bit time
	v.push_back(mkAt("ts", 2147483648L, 0));
	v.push_back(mkAt("ts", 4102444800L, 42));		// 2100-01-01
	v.push_back(mkAt("ts", 253402300799L, 999999));		// 9999-12-31 23:59:59
	{
		// Created now, user timestamp never set by the caller
		vector<Datapoint *> dps;
		dps.push_back(dpI("n", 1));
		v.push_back(new Reading("ts", dps));
	}
	Outcome o = ingest(v, "user timestamps");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(1, o.direct);
	EXPECT_EQ(11, o.rows);
	vector<string> ts = userTsOf(g_direct, "ts");
	ASSERT_EQ(11u, ts.size());
	EXPECT_EQ("1970-01-01 00:00:00.000000+00:00", ts[0]);
	EXPECT_EQ("1970-01-01 00:00:01.999999+00:00", ts[2]);
	EXPECT_EQ("2023-11-14 22:13:20.123456+00:00", ts[4]);
	EXPECT_EQ("9999-12-31 23:59:59.999999+00:00", ts[9]);
	EXPECT_EQ(ts, userTsOf(g_json, "ts"));

	// Unusual values, one batch each: whatever the JSON path makes of them
	long odd[][2] = {
		{ -1, 0 }, { -86400, 500000 }, { -2208988800L, 0 },	// before the epoch
		{ 253402300800L, 0 },					// year 10000
		{ 32503680000L, 7 },					// year 3000
		{ 1700000000, 1000000 }, { 1700000000, 12345678 },	// microseconds out of range
		{ 1700000000, -1 }, { 1700000000, -500000 },
		{ 36028797018963967L, 0 }, { -36028797018963967L, 0 },	// the limits of the binary format
		{ -62167219200L, 0 }, { -62198755200L, 0 },		// year 0 and before
	};
	for (auto& t : odd)
	{
		vector<Reading *> one = plainBatch("ts_filler", 1);
		one.push_back(mkAt("ts_odd", t[0], t[1]));
		Outcome r = ingest(one, "user_ts " + to_string(t[0]) + "." + to_string(t[1]));
		freeReadings(one);
		EXPECT_TRUE(r.equal);
	}
}

TEST(BinaryDirect, MultipleAssetsInOneBatch)
{
	vector<Reading *> v;
	for (int i = 0; i < 60; i++)
	{
		vector<Datapoint *> dps;
		dps.push_back(dpI("i", i));
		dps.push_back(dpF("f", i / 8.0));
		v.push_back(mk("multi_" + to_string(i % 7), dps));
	}
	Outcome o = ingest(v, "multiple assets");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(1, o.direct);
	EXPECT_EQ(60, o.rows);
	EXPECT_EQ(9u, readingsOf(g_direct, "multi_0").size());
	EXPECT_EQ(8u, readingsOf(g_direct, "multi_6").size());
}

/*
 * A reading with an empty asset code is skipped. In a batch of fewer than
 * 100 it just is not stored. In a multi-row insert of 100 the JSON path
 * leaves the values of the last row unbound and the insert fails on the
 * NOT NULL asset_code: the direct path must fail in the same way, with the
 * same message.
 */
TEST(BinaryDirect, EmptyAssetCode)
{
	vector<Reading *> v = plainBatch("empty_asset", 4);
	vector<Reading *> skipped = plainBatch("", 2);
	v.insert(v.begin() + 1, skipped.begin(), skipped.end());
	Outcome o = ingest(v, "empty asset code in a small batch");
	freeReadings(v);
	EXPECT_TRUE(o.accepted) << o.response;
	EXPECT_EQ("200 OK|{ \"response\" : \"appended\", \"readings_added\" : 4 }", o.response);
	EXPECT_EQ(4, o.rows);
	EXPECT_EQ(1, o.direct);

	// Only readings without an asset code
	v = plainBatch("", 3);
	o = ingest(v, "only empty asset codes");
	freeReadings(v);
	EXPECT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(0, o.rows);

	for (int position : { 0, 50, 99, 100, 149, 150 })
	{
		v = plainBatch("empty_asset_big", 150);
		skipped = plainBatch("", 1);
		v.insert(v.begin() + position, skipped.begin(), skipped.end());
		o = ingest(v, "empty asset code at " + to_string(position) + " of 151");
		freeReadings(v);
		EXPECT_TRUE(o.equal);
		EXPECT_EQ(1, o.direct) << "an error in the direct path is reported by the direct path";
		if (position < 100)
		{
			EXPECT_FALSE(o.accepted) << o.response;
			EXPECT_EQ(0, o.rows);
			EXPECT_NE(string::npos, o.response.find("NOT NULL constraint failed")) << o.response;
		}
		else
		{
			EXPECT_TRUE(o.accepted) << o.response;
			EXPECT_EQ(150, o.rows);
		}
	}
}

/* Around the 100 row multi-row insert of the plugin */
TEST(BinaryDirect, BatchSizes)
{
	for (int n : { 1, 2, 99, 100, 101, 199, 200, 250, 1000, 1234 })
	{
		vector<Reading *> v = plainBatch("size_" + to_string(n), n);
		Outcome o = ingest(v, "batch of " + to_string(n));
		freeReadings(v);
		ASSERT_TRUE(o.accepted) << o.response;
		EXPECT_EQ("200 OK|{ \"response\" : \"appended\", \"readings_added\" : " + to_string(n) + " }", o.response);
		EXPECT_EQ(n, o.rows);
		EXPECT_EQ(1, o.direct);
	}
}

/*
 * The plugin finds out that it has to decline a batch after it has already
 * inserted rows of it: nothing of the declined attempt may remain and the
 * ids must continue as if it had not happened.
 */
TEST(BinaryDirect, DeclineAfterPartialInsertLeavesNothingBehind)
{
	for (int position : { 0, 99, 100, 230, 349 })
	{
		vector<Reading *> v = plainBatch("late_decline", 350);
		vector<Datapoint *> dps;
		dps.push_back(dpS("path", "C:\\\\data\\\\file"));	// valid JSON once escaped: accepted
		delete v[position];
		v[position] = mk("late_decline", dps);
		Outcome o = ingest(v, "decline at " + to_string(position));
		freeReadings(v);
		EXPECT_TRUE(o.equal);
		EXPECT_TRUE(o.accepted) << o.response;
		EXPECT_EQ(350, o.rows);
		EXPECT_EQ(1, o.declined);
		EXPECT_EQ(0, o.direct);
	}
	// and one that the JSON path then refuses
	vector<Reading *> v = plainBatch("late_decline", 350);
	vector<Datapoint *> dps;
	dps.push_back(dpF("bad", NAN));
	delete v[300];
	v[300] = mk("late_decline", dps);
	Outcome o = ingest(v, "refused after decline");
	freeReadings(v);
	EXPECT_TRUE(o.equal);
	EXPECT_FALSE(o.accepted);
	EXPECT_EQ(0, o.rows);
	// The next batch goes direct again
	v = plainBatch("late_decline", 120);
	o = ingest(v, "after declines");
	freeReadings(v);
	EXPECT_EQ(1, o.direct);
	EXPECT_EQ(120, o.rows);
}

namespace {

/* Random content for the sweep below */
struct Fuzz {
	mt19937_64 rng;
	bool	   unsafe;	// May produce backslashes and control characters

	Fuzz(uint64_t seed) : rng(seed), unsafe(false) {};

	uint64_t pick(uint64_t n) { return rng() % n; }

	string text()
	{
		static const char *pieces[] = { "a", "B", "9", " ", "_", "-", ".", "/", "\"", "'", "{", "}", "[", "]",
			":", ",", "\xc3\xa9", "\xe2\x82\xac", "\xf0\x9f\x98\x80", "\x7f", "\xff", "%", "#", "now()" };
		static const char *bad[] = { "\\", "\\\\", "\\\"", "\n", "\t", "\x01", "\\u0041", "\\n", "\\b" };
		string s;
		size_t len = pick(4) == 0 ? pick(60) : pick(8);
		for (size_t i = 0; i < len; i++)
		{
			if (unsafe && pick(12) == 0)
				s += bad[pick(sizeof(bad) / sizeof(bad[0]))];
			else
				s += pieces[pick(sizeof(pieces) / sizeof(pieces[0]))];
		}
		return s;
	}

	double number()
	{
		switch (pick(6))
		{
		case 0:
			return (double)((long)pick(2000000) - 1000000) / 100.0;
		case 1:
			return (double)((long)pick(2000) - 1000);
		case 2:
			return ((double)pick(1000000) / 1000.0 + 0.001) * pow(10.0, (double)((long)pick(60) - 30))
				* (pick(2) ? 1.0 : -1.0);
		case 3:
			{
				// Any finite bit pattern
				for (;;)
				{
					uint64_t bits = rng();
					double d;
					memcpy(&d, &bits, sizeof(d));
					if (isfinite(d))
						return d;
				}
			}
		case 4:
			return pick(2) ? 0.0 : -0.0;
		default:
			return (double)pick(100000) / 7.0;
		}
	}

	Datapoint *datapoint(int depth)
	{
		string name = text();
		switch (pick(depth >= 3 ? 5 : 8))
		{
		case 0:
			return dpI(name, (long)rng() >> pick(64));
		case 1:
		case 2:
			return dpF(name, number());
		case 3:
			return dpS(name, text());
		case 4:
			{
				vector<double> a;
				size_t n = pick(6);
				for (size_t i = 0; i < n; i++)
					a.push_back(number());
				return dpArray(name, a);
			}
		case 5:
			{
				vector<vector<double> > m(pick(4));
				for (auto& row : m)
				{
					size_t n = pick(4);
					for (size_t i = 0; i < n; i++)
						row.push_back(number());
				}
				return dp2D(name, m);
			}
		default:
			{
				vector<Datapoint *> children;
				size_t n = pick(5);
				for (size_t i = 0; i < n; i++)
					children.push_back(datapoint(depth + 1));
				return dpNested(name, children, pick(2) == 0);
			}
		}
	}

	Reading *reading()
	{
		vector<Datapoint *> dps;
		size_t n = pick(7);
		for (size_t i = 0; i < n; i++)
			dps.push_back(datapoint(0));
		string asset = "fz" + text();
		return mk(asset, dps);
	}
};

} // namespace

/*
 * Random readings of every type the direct path handles, random names,
 * strings and asset codes, random batch sizes. One batch in four may also
 * contain backslashes and control characters. Every batch must come out the
 * same in the three arms, accepted or not.
 */
TEST(BinaryDirect, RandomSweep)
{
	Fuzz fuzz(20261201);
	int accepted = 0, refused = 0, direct = 0, declined = 0;
	long rows = 0;
	const int batches = getenv("BINARY_DIRECT_SWEEP") ? atoi(getenv("BINARY_DIRECT_SWEEP")) : 400;
	for (int b = 0; b < batches; b++)
	{
		fuzz.unsafe = b % 4 == 3;
		vector<Reading *> v;
		size_t n = fuzz.pick(10) == 0 ? 90 + fuzz.pick(130) : 1 + fuzz.pick(12);
		for (size_t i = 0; i < n; i++)
			v.push_back(fuzz.reading());
		Outcome o = ingest(v, "random batch " + to_string(b));
		freeReadings(v);
		ASSERT_TRUE(o.equal) << "random batch " << b;
		accepted += o.accepted ? 1 : 0;
		refused += o.accepted ? 0 : 1;
		direct += (int)o.direct;
		declined += (int)o.declined;
		rows += o.rows;
	}
	printf("            random sweep: %d batches, %d accepted (%ld rows), %d refused by every arm, "
			"%d stored directly, %d declined to JSON\n", batches, accepted, rows, refused, direct, declined);
	EXPECT_GT(direct, batches / 4);
	EXPECT_GT(declined, 0);
	EXPECT_GT(refused, 0);
}

TEST(BinaryDirect, LargeBatchesAndLargeReadings)
{
	vector<Reading *> v = plainBatch("large_10000", 10000);
	Outcome o = ingest(v, "batch of 10000");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(10000, o.rows);
	EXPECT_EQ(1, o.direct);

	// ~8 KB readings like the benchmark's large payload, and one of 2 MB
	for (int i = 0; i < 120; i++)
	{
		vector<Datapoint *> dps;
		for (int d = 0; d < 60; d++)
			dps.push_back(dpF("float_datapoint_number_" + to_string(d), i * 1000.0 + d / 3.0));
		for (int d = 0; d < 20; d++)
			dps.push_back(dpI("integer_datapoint_number_" + to_string(d), (long)i * 1000003L + d));
		for (int d = 0; d < 20; d++)
			dps.push_back(dpS("string_datapoint_number_" + to_string(d), string(250, (char)('a' + (i + d) % 26))));
		v.push_back(mk("large_readings", dps));
	}
	vector<Datapoint *> dps;
	dps.push_back(dpS("huge", string(2 * 1024 * 1024, 'z')));
	v.push_back(mk("large_readings", dps));
	o = ingest(v, "large readings");
	freeReadings(v);
	ASSERT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(121, o.rows);
	EXPECT_EQ(1, o.direct);
}

/* The real StorageClient, JSON and binary, against the three arms */
TEST(BinaryDirect, RealStorageClient)
{
	Counters d0 = counters(g_direct), e0 = counters(g_envelope);
	vector<Reading *> v = plainBatch("client", 250);
	{
		StorageClient json("localhost", g_json.port);
		json.setReadingFormat(StorageClient::ReadingFormatJSON);
		ASSERT_TRUE(json.readingAppend(v));
		StorageClient envelope("localhost", g_envelope.port);
		envelope.setReadingFormat(StorageClient::ReadingFormatBinary);
		ASSERT_TRUE(envelope.readingAppend(v));
		ASSERT_TRUE(envelope.getLastAppendStats().binary);
		StorageClient direct("localhost", g_direct.port);
		direct.setReadingFormat(StorageClient::ReadingFormatBinary);
		ASSERT_TRUE(direct.readingAppend(v));
		ASSERT_TRUE(direct.getLastAppendStats().binary);
		EXPECT_EQ(StorageClient::ReadingFormatBinary, direct.getReadingFormat());
	}
	freeReadings(v);
	Counters d1 = counters(g_direct), e1 = counters(g_envelope);
	EXPECT_EQ(d0.direct + 1, d1.direct);
	EXPECT_EQ(d0.reencodeNs, d1.reencodeNs);
	EXPECT_EQ(e0.direct, e1.direct);
	EXPECT_GT(e1.reencodeNs, e0.reencodeNs);

	vector<string> dj = dumpRows(g_json, g_json.lastId);
	vector<string> de = dumpRows(g_envelope, g_envelope.lastId);
	vector<string> dd = dumpRows(g_direct, g_direct.lastId);
	ASSERT_EQ(250u, dj.size());
	EXPECT_EQ(dj, de);
	EXPECT_EQ(dj, dd);
	g_json.lastId += 250;
	g_envelope.lastId += 250;
	g_direct.lastId += 250;
}

/*
 * FLEDGE_BINARY_DIRECT=0: after everything above the envelope arm has never
 * used the direct entry point, and the json arm has never seen a binary body.
 */
TEST(BinaryDirect, SwitchOffNeverCallsDirect)
{
	Counters j = counters(g_json), e = counters(g_envelope), d = counters(g_direct);
	EXPECT_EQ(0u, e.direct);
	EXPECT_EQ(0u, e.declined);
	EXPECT_EQ(0u, e.envelopes);
	EXPECT_GT(e.binary, 100u);
	EXPECT_EQ(0u, e.json);
	EXPECT_EQ(0u, j.binary);
	EXPECT_EQ(0u, j.direct);
	EXPECT_EQ(e.binary, d.binary);
	EXPECT_EQ(d.binary, d.direct + d.declined + d.rejected);
	EXPECT_GT(d.direct, 100u);
	EXPECT_GT(d.declined, 50u);
	// Nothing has asked for the JSON payload of a direct append so far
	EXPECT_EQ(0u, d.envelopes);
}

/* After all of the above the three databases are the same, row for row */
TEST(BinaryDirect, WholeDatabasesIdentical)
{
	vector<string> dj = dumpRows(g_json, 0);
	vector<string> de = dumpRows(g_envelope, 0);
	vector<string> dd = dumpRows(g_direct, 0);
	printf("            %zu rows in each database\n", dj.size());
	EXPECT_GT(dj.size(), 15000u);
	ASSERT_EQ(dj.size(), de.size());
	ASSERT_EQ(dj.size(), dd.size());
	size_t differing = 0;
	for (size_t i = 0; i < dj.size(); i++)
	{
		if (dj[i] != de[i] || dj[i] != dd[i])
			differing++;
	}
	EXPECT_EQ(0u, differing);
	// Indexes and everything else SQLite checks
	EXPECT_EQ("ok\n", sql(g_direct, "pragma integrity_check;"));
}

/* A malformed binary body is rejected before any plugin is involved */
TEST(BinaryDirect, MalformedBodyIsRejected)
{
	Counters d0 = counters(g_direct);
	string r = httpRequest(g_direct, "POST", "/storage/reading", "FRDB garbage", READINGS_BINARY_CONTENT_TYPE);
	EXPECT_EQ(0, r.compare(0, 4, "400 ")) << r;
	EXPECT_NE(string::npos, r.find("Invalid binary readings payload")) << r;
	Counters d1 = counters(g_direct);
	EXPECT_EQ(d0.rejected + 1, d1.rejected);
	EXPECT_EQ(d0.direct, d1.direct);
	EXPECT_EQ(d0.declined, d1.declined);
	EXPECT_EQ(dumpRows(g_json, g_json.lastId).size(), dumpRows(g_direct, g_direct.lastId).size());
}

/*
 * A plugin without plugin_reading_append_binary is given, for a binary
 * append, exactly the JSON payload the client would have sent.
 */
TEST(BinaryDirect, PluginWithoutEntryPointGetsTheJSONPayload)
{
	Counters s0 = counters(g_spy);
	ASSERT_EQ(0, s0.hasSymbol);
	ASSERT_EQ(1, s0.directEnabled);

	vector<Reading *> v = plainBatch("spy", 7);
	vector<Datapoint *> dps;
	dps.push_back(dpS("path", "C:\\temp"));
	vector<double> arr = { 1.0, 2.5 };
	dps.push_back(dpArray("a", arr));
	v.push_back(mk("spy \"quoted\"", dps));
	string expected = jsonPayload(v);
	string r = append(g_spy, v);
	freeReadings(v);
	EXPECT_EQ("200 OK|{ \"response\" : \"appended\", \"readings_added\" : 8 }", r);

	Counters s1 = counters(g_spy);
	EXPECT_EQ(s0.binary + 1, s1.binary);
	EXPECT_EQ(0u, s1.direct);
	EXPECT_EQ(0u, s1.declined);
	EXPECT_EQ(0u, s1.envelopes);
	EXPECT_GT(s1.reencodeNs, s0.reencodeNs);

	ifstream f(g_spy.dir + "/payloads", ios::binary);
	ASSERT_TRUE(f.good());
	string lengthLine;
	getline(f, lengthLine);
	size_t len = (size_t)atol(lengthLine.c_str());
	string payload(len, '\0');
	f.read(&payload[0], (streamsize)len);
	EXPECT_EQ(expected.size(), len);
	EXPECT_EQ(expected, payload);
}

/*
 * Notifications. A service that registered an interest in readings is sent
 * the JSON payload of every append (all assets), or the readings of one
 * asset. After a direct append that payload does not exist, so it has to be
 * built for the registry, and only when somebody is registered.
 */
TEST(BinaryDirect, NotificationsSeeTheSamePayload)
{
	mutex mtx;
	map<string, vector<string> > received;
	TestHttpServer server;
	server.config.port = 0;
	server.config.thread_pool_size = 2;
	server.resource["^/(all|one)/(json|envelope|direct)$"]["POST"] =
		[&](shared_ptr<TestHttpServer::Response> response, shared_ptr<TestHttpServer::Request> request)
	{
		{
			lock_guard<mutex> guard(mtx);
			received[request->path].push_back(request->content.string());
		}
		*response << "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
	};
	unsigned short port = 0;
	thread serverThread([&]() {
		server.start([&](unsigned short p) { port = p; });
	});
	for (int i = 0; i < 200 && port == 0; i++)
		this_thread::sleep_for(chrono::milliseconds(20));
	ASSERT_NE(0, port);

	Arm *arms[] = { &g_json, &g_envelope, &g_direct };

	// Nobody is registered yet: a direct append builds no JSON
	Counters d0 = counters(g_direct);
	vector<Reading *> v = plainBatch("notify_none", 3);
	Outcome o = ingest(v, "before registration");
	freeReadings(v);
	EXPECT_EQ(1, o.direct);
	Counters d1 = counters(g_direct);
	EXPECT_EQ(d0.envelopes, d1.envelopes);
	EXPECT_EQ(d0.reencodeNs, d1.reencodeNs);

	for (Arm *arm : arms)
	{
		string base = "http://localhost:" + to_string(port);
		string r = httpRequest(*arm, "POST", "/storage/reading/interest/*",
				"{ \"url\" : \"" + base + "/all/" + arm->name + "\" }");
		ASSERT_EQ(0, r.compare(0, 4, "200 ")) << r;
		r = httpRequest(*arm, "POST", "/storage/reading/interest/notify_b",
				"{ \"url\" : \"" + base + "/one/" + arm->name + "\" }");
		ASSERT_EQ(0, r.compare(0, 4, "200 ")) << r;
	}

	// Two assets, floats and strings that are reformatted by the plugin
	// but not in the payload a registered service is sent
	v = plainBatch("notify_a", 4);
	vector<Reading *> more = plainBatch("notify_b", 3);
	v.insert(v.end(), more.begin(), more.end());
	string expected = jsonPayload(v);
	o = ingest(v, "with registrations");
	freeReadings(v);
	EXPECT_TRUE(o.accepted) << o.response;
	EXPECT_EQ(1, o.direct);
	EXPECT_EQ(7, o.rows);
	Counters d2 = counters(g_direct);
	EXPECT_EQ(d1.envelopes + 1, d2.envelopes);
	EXPECT_GT(d2.reencodeNs, d1.reencodeNs);

	for (int i = 0; i < 500; i++)
	{
		{
			lock_guard<mutex> guard(mtx);
			if (received.size() == 6)
				break;
		}
		this_thread::sleep_for(chrono::milliseconds(20));
	}

	for (Arm *arm : arms)
	{
		httpRequest(*arm, "DELETE", "/storage/reading/interest/*",
				"{ \"url\" : \"http://localhost:" + to_string(port) + "/all/" + arm->name + "\" }");
		httpRequest(*arm, "DELETE", "/storage/reading/interest/notify_b",
				"{ \"url\" : \"http://localhost:" + to_string(port) + "/one/" + arm->name + "\" }");
	}

	{
		lock_guard<mutex> guard(mtx);
		ASSERT_EQ(6u, received.size());
		for (auto& entry : received)
			ASSERT_EQ(1u, entry.second.size()) << entry.first;
		// Everything: the payload itself
		EXPECT_EQ(expected, received["/all/json"][0]);
		EXPECT_EQ(expected, received["/all/envelope"][0]);
		EXPECT_EQ(expected, received["/all/direct"][0]);
		// One asset: the filtered payload
		EXPECT_NE(string::npos, received["/one/json"][0].find("notify_b"));
		EXPECT_EQ(string::npos, received["/one/json"][0].find("notify_a"));
		EXPECT_EQ(received["/one/json"][0], received["/one/envelope"][0]);
		EXPECT_EQ(received["/one/json"][0], received["/one/direct"][0]);
	}

	// Unregistered again: no more JSON for direct appends
	v = plainBatch("notify_none", 3);
	o = ingest(v, "after unregistration");
	freeReadings(v);
	EXPECT_EQ(1, o.direct);
	Counters d3 = counters(g_direct);
	EXPECT_EQ(d2.envelopes, d3.envelopes);

	server.stop();
	serverThread.join();
}

/*
 * Several clients appending at once through the direct path (the service
 * has four workers). Run last: the ids then differ between the arms, so
 * the comparison is per asset.
 */
TEST(BinaryDirect, ConcurrentDirectAppends)
{
	const int threads = 6, batches = 12, perBatch = 130;
	Counters d0 = counters(g_direct);
	atomic<int> failures(0);
	vector<thread> workers;
	for (int t = 0; t < threads; t++)
	{
		workers.emplace_back([t, &failures, batches, perBatch]() {
			for (int b = 0; b < batches; b++)
			{
				vector<Reading *> v;
				for (int i = 0; i < perBatch; i++)
				{
					vector<Datapoint *> dps;
					dps.push_back(dpI("seq", b * 1000 + i));
					dps.push_back(dpF("value", t + i / 16.0));
					dps.push_back(dpS("text", "thread " + to_string(t) + " it's \"" + to_string(i) + "\""));
					Reading *r = new Reading("concurrent_" + to_string(t), dps);
					struct timeval tv;
					tv.tv_sec = 1800000000 + b;
					tv.tv_usec = i;
					r->setUserTimestamp(tv);
					v.push_back(r);
				}
				string rd = append(g_direct, v);
				string rj = append(g_json, v);
				if (rd != rj || rd.compare(0, 4, "200 ") != 0)
					failures++;
				for (auto r : v)
					delete r;
			}
		});
	}
	for (auto& w : workers)
		w.join();
	EXPECT_EQ(0, failures.load());
	Counters d1 = counters(g_direct);
	EXPECT_EQ(d0.direct + (uint64_t)(threads * batches), d1.direct);
	EXPECT_EQ(d0.declined, d1.declined);
	for (int t = 0; t < threads; t++)
	{
		string asset = "concurrent_" + to_string(t);
		vector<string> direct = readingsOf(g_direct, asset);
		EXPECT_EQ((size_t)(batches * perBatch), direct.size());
		EXPECT_EQ(readingsOf(g_json, asset), direct);
		EXPECT_EQ(userTsOf(g_json, asset), userTsOf(g_direct, asset));
	}
	EXPECT_EQ("ok\n", sql(g_direct, "pragma integrity_check;"));
}

int main(int argc, char **argv)
{
	::testing::InitGoogleTest(&argc, argv);
	::testing::AddGlobalTestEnvironment(new BinaryDirectEnvironment);
	return RUN_ALL_TESTS();
}
