/*
 * End to end tests of the binary readings append.
 *
 * A real StorageApi runs in this process with the real sqlitelb plugin on a
 * fresh database; the real StorageClient (and a raw HTTP client for hostile
 * bodies) talk to it over loopback on POST /storage/reading.
 *
 *   FLEDGE_ROOT=<tree with plugins/storage/sqlitelb> ./RunBinaryAppendTests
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

#include <stdlib.h>
#include <unistd.h>
#include <sys/stat.h>
#include <chrono>
#include <string>
#include <thread>
#include <atomic>
#include <vector>

using namespace std;
using HttpClient = SimpleWeb::Client<SimpleWeb::HTTP>;

namespace {

StorageApi	*g_api = NULL;
/*
 * The one StorageClient that appends. StorageClient numbers its appends per
 * thread ("SeqNum" header, "<pid>#<thread id>_<n>") and the server answers a
 * number it has already seen for that key with "readings_added 0" without
 * storing anything. A second client on the same thread, or a client on a new
 * thread that reuses an old thread id, restarts at 1 and collides, so all
 * appends go through this client on the main thread; the format is switched
 * with setReadingFormat(). Clients built to check FLEDGE_READING_FORMAT do
 * not append.
 */
StorageClient	*g_client = NULL;
unsigned short	g_port = 0;
string		g_dir;

string runCommand(const string& cmd)
{
	string out;
	FILE *p = popen(cmd.c_str(), "r");
	if (!p)
		return out;
	char buf[4096];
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

/* Rows of the sqlitelb readings table for one asset: "user_ts|reading" */
vector<string> rowsFor(const string& asset)
{
	string out = runCommand(sqliteCli() + " '" + g_dir + "/readings.db' "
			"\"select user_ts || '|' || reading from readings where asset_code = '" + asset +
			"' order by id;\" 2>&1");
	vector<string> rows;
	size_t start = 0, nl;
	while ((nl = out.find('\n', start)) != string::npos)
	{
		rows.push_back(out.substr(start, nl - start));
		start = nl + 1;
	}
	return rows;
}

long rowCount()
{
	string out = runCommand(sqliteCli() + " '" + g_dir + "/readings.db' \"select count(*) from readings;\" 2>&1");
	return atol(out.c_str());
}

/* Create the databases like scripts/plugins/storage/sqlitelb.sh does */
bool createDatabases(const string& dir)
{
	string scripts = string(BINARY_APPEND_REPO_ROOT) + "/scripts/plugins/storage/sqlitelb";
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

Datapoint *dp(const string& name, const DatapointValue& v)
{
	DatapointValue copy(v);
	return new Datapoint(name, copy);
}

/* A mixed batch; `tag` keeps rows of different tests apart */
vector<Reading *> makeReadings(const string& asset, int n, size_t textLen = 12)
{
	vector<Reading *> v;
	for (int i = 0; i < n; i++)
	{
		vector<Datapoint *> dps;
		dps.push_back(dp("int", DatapointValue((long)(i * 1000003L - 7))));
		dps.push_back(dp("float", DatapointValue(i * 0.1 - 3.25)));
		dps.push_back(dp("quote\"name", DatapointValue(string("say \"hi\" / ") + to_string(i))));
		dps.push_back(dp("text", DatapointValue(string(textLen, (char)('a' + i % 26)))));
		vector<double> arr = { 1.5, -2.25, (double)i };
		dps.push_back(dp("array", DatapointValue(arr)));
		vector<Datapoint *> *children = new vector<Datapoint *>();
		children->push_back(dp("x", DatapointValue((long)i)));
		children->push_back(dp("y", DatapointValue(string("inner"))));
		dps.push_back(dp("nested", DatapointValue(children, true)));
		Reading *r = new Reading(asset, dps);
		struct timeval tv;
		tv.tv_sec = 1700000000 + i;
		tv.tv_usec = (i * 7919) % 1000000;
		r->setUserTimestamp(tv);
		v.push_back(r);
	}
	return v;
}

void freeReadings(vector<Reading *>& v)
{
	for (auto r : v)
		delete r;
	v.clear();
}

/* POST a raw body to /storage/reading, return "<status>|<body>" */
string rawPost(const string& body, const string& contentType)
{
	HttpClient client("localhost:" + to_string(g_port));
	SimpleWeb::CaseInsensitiveMultimap headers;
	if (!contentType.empty())
		headers.emplace("Content-Type", contentType);
	auto res = client.request("POST", "/storage/reading", body, headers);
	return res->status_code + "|" + res->content.string();
}

class EnvFormat {
	public:
		EnvFormat(const char *value)
		{
			const char *old = getenv(READING_FORMAT_ENV);
			m_had = old != NULL;
			if (old)
				m_old = old;
			if (value)
				setenv(READING_FORMAT_ENV, value, 1);
			else
				unsetenv(READING_FORMAT_ENV);
		}
		~EnvFormat()
		{
			if (m_had)
				setenv(READING_FORMAT_ENV, m_old.c_str(), 1);
			else
				unsetenv(READING_FORMAT_ENV);
		}
	private:
		bool	m_had;
		string	m_old;
};

class BinaryAppendEnvironment : public ::testing::Environment {
	public:
		void SetUp() override
		{
			char tmpl[] = "/tmp/fledge-binary-append-XXXXXX";
			char *dir = mkdtemp(tmpl);
			ASSERT_TRUE(dir != NULL);
			g_dir = dir;
			ASSERT_TRUE(createDatabases(g_dir)) << "see " << g_dir << "/init.out";
			setenv("FLEDGE_DATA", g_dir.c_str(), 1);

			Logger *logger = new Logger("BinaryAppendTests");
			logger->setMinLevel("warning");

			PluginManager *manager = PluginManager::getInstance();
			manager->setPluginType(PLUGIN_TYPE_ID_STORAGE);
			PLUGIN_HANDLE handle = manager->loadPlugin("sqlitelb", PLUGIN_TYPE_STORAGE);
			ASSERT_TRUE(handle != NULL) << "cannot load sqlitelb from FLEDGE_ROOT="
				<< (getenv("FLEDGE_ROOT") ? getenv("FLEDGE_ROOT") : "(unset)");
			StoragePlugin *plugin = new StoragePlugin("sqlitelb", handle);

			new ManagementApi("BinaryAppendTests", 0);
			g_api = new StorageApi(0, 1, 2);
			g_api->setPlugin(plugin);
			g_api->initResources();
			g_api->start();
			for (int i = 0; i < 100 && g_port == 0; i++)
			{
				try {
					g_port = g_api->getListenerPort();
				} catch (...) {
					g_port = 0;
				}
				if (!g_port)
					this_thread::sleep_for(chrono::milliseconds(50));
			}
			ASSERT_NE(0, g_port) << "storage API did not start";
			g_client = new StorageClient("localhost", g_port);
		}
};

uint64_t binaryRequests() { return g_api->getReadingAppendCounters().binaryRequests.load(); }
uint64_t jsonRequests() { return g_api->getReadingAppendCounters().jsonRequests.load(); }
uint64_t binaryRejected() { return g_api->getReadingAppendCounters().binaryRejected.load(); }

} // namespace

TEST(BinaryAppend, DefaultFormatIsJSON)
{
	EnvFormat env(NULL);
	StorageClient fresh("localhost", g_port);
	ASSERT_EQ(StorageClient::ReadingFormatJSON, fresh.getReadingFormat());

	g_client->setReadingFormat(StorageClient::ReadingFormatJSON);
	vector<Reading *> rds = makeReadings("default_json", 5);
	uint64_t json0 = jsonRequests(), bin0 = binaryRequests();
	ASSERT_TRUE(g_client->readingAppend(rds));
	ASSERT_EQ(json0 + 1, jsonRequests());
	ASSERT_EQ(bin0, binaryRequests());
	ASSERT_FALSE(g_client->getLastAppendStats().binary);
	ASSERT_EQ(5u, g_client->getLastAppendStats().readings);
	ASSERT_EQ(5u, rowsFor("default_json").size());
	freeReadings(rds);
}

TEST(BinaryAppend, EnvironmentSelectsFormat)
{
	{
		EnvFormat env("binary");
		StorageClient client("localhost", g_port);
		ASSERT_EQ(StorageClient::ReadingFormatBinary, client.getReadingFormat());
	}
	{
		EnvFormat env("BINARY");
		StorageClient client("localhost", g_port);
		ASSERT_EQ(StorageClient::ReadingFormatBinary, client.getReadingFormat());
	}
	{
		EnvFormat env("json");
		StorageClient client("localhost", g_port);
		ASSERT_EQ(StorageClient::ReadingFormatJSON, client.getReadingFormat());
	}
	{
		EnvFormat env("xml");	// unknown: warn and keep JSON
		StorageClient client("localhost", g_port);
		ASSERT_EQ(StorageClient::ReadingFormatJSON, client.getReadingFormat());
		client.setReadingFormat(StorageClient::ReadingFormatBinary);
		ASSERT_EQ(StorageClient::ReadingFormatBinary, client.getReadingFormat());
	}
}

TEST(BinaryAppend, BinaryStoresTheSameRowsAsJSON)
{
	vector<Reading *> forJson = makeReadings("same_rows_json", 50);
	vector<Reading *> forBinary = makeReadings("same_rows_binary", 50);

	g_client->setReadingFormat(StorageClient::ReadingFormatJSON);
	ASSERT_TRUE(g_client->readingAppend(forJson));

	g_client->setReadingFormat(StorageClient::ReadingFormatBinary);
	uint64_t bin0 = binaryRequests(), decoded0 = g_api->getReadingAppendCounters().readingsDecoded.load();
	ASSERT_TRUE(g_client->readingAppend(forBinary));
	ASSERT_EQ(bin0 + 1, binaryRequests());
	ASSERT_EQ(decoded0 + 50, g_api->getReadingAppendCounters().readingsDecoded.load());
	ASSERT_TRUE(g_client->getLastAppendStats().binary);
	// Still binary: the client did not fall back to JSON
	ASSERT_EQ(StorageClient::ReadingFormatBinary, g_client->getReadingFormat());

	vector<string> a = rowsFor("same_rows_json");
	vector<string> b = rowsFor("same_rows_binary");
	ASSERT_EQ(50u, a.size());
	ASSERT_EQ(a, b);
	freeReadings(forJson);
	freeReadings(forBinary);
}

TEST(BinaryAppend, MalformedBinaryIsRejectedWith400)
{
	vector<Reading *> rds = makeReadings("malformed", 3);
	string valid;
	ReadingBinaryCodec::encode(rds, valid);
	freeReadings(rds);

	string badVersion = valid;
	badVersion[4] = 2;
	string badMagic = valid;
	badMagic[0] = 'X';
	string countTooHigh = valid;
	countTooHigh[8] = 4;
	string recordTooLong = valid;
	recordTooLong[12] = (char)((unsigned char)recordTooLong[12] + 1);

	const vector<pair<string, string>> bodies = {
		{ "empty body", "" },
		{ "not binary", "{ \"readings\" : [ ] }" },
		{ "bad magic", badMagic },
		{ "bad version", badVersion },
		{ "truncated", valid.substr(0, valid.size() - 5) },
		{ "trailing byte", valid + "x" },
		{ "count mismatch", countTooHigh },
		{ "record length", recordTooLong },
	};
	long rows0 = rowCount();
	uint64_t rejected0 = binaryRejected();
	for (auto& body : bodies)
	{
		string res = rawPost(body.second, READINGS_BINARY_CONTENT_TYPE);
		EXPECT_EQ(0u, res.find("400")) << body.first << ": " << res;
		EXPECT_NE(string::npos, res.find("Invalid binary readings payload")) << body.first << ": " << res;
	}
	ASSERT_EQ(rejected0 + bodies.size(), binaryRejected());
	ASSERT_EQ(rows0, rowCount());

	// The valid message is accepted on the same endpoint
	string ok = rawPost(valid, READINGS_BINARY_CONTENT_TYPE);
	ASSERT_EQ(0u, ok.find("200")) << ok;
	ASSERT_NE(string::npos, ok.find("\"readings_added\" : 3")) << ok;
	ASSERT_EQ(rows0 + 3, rowCount());

	// and the JSON path is untouched
	vector<Reading *> more = makeReadings("malformed_after", 2);
	g_client->setReadingFormat(StorageClient::ReadingFormatJSON);
	ASSERT_TRUE(g_client->readingAppend(more));
	ASSERT_EQ(rows0 + 5, rowCount());
	freeReadings(more);
}

TEST(BinaryAppend, ContentTypeParametersAreAccepted)
{
	vector<Reading *> rds = makeReadings("content_type_params", 2);
	string valid;
	ReadingBinaryCodec::encode(rds, valid);
	freeReadings(rds);
	string res = rawPost(valid, string(READINGS_BINARY_CONTENT_TYPE) + "; version=1");
	ASSERT_EQ(0u, res.find("200")) << res;
	ASSERT_EQ(2u, rowsFor("content_type_params").size());
}

TEST(BinaryAppend, LargeBatchesAndLargeReadings)
{
	g_client->setReadingFormat(StorageClient::ReadingFormatBinary);
	// 10000 hung the old stream protocol; check both sides of it
	vector<Reading *> b10000 = makeReadings("batch_10000", 10000);
	ASSERT_TRUE(g_client->readingAppend(b10000));
	freeReadings(b10000);
	vector<Reading *> b10001 = makeReadings("batch_10001", 10001);
	ASSERT_TRUE(g_client->readingAppend(b10001));
	freeReadings(b10001);
	ASSERT_EQ(10000u, rowsFor("batch_10000").size());
	ASSERT_EQ(10001u, rowsFor("batch_10001").size());

	// Single readings far larger than any socket buffer
	vector<Reading *> big = makeReadings("big_reading", 2, 4 * 1024 * 1024);
	ASSERT_TRUE(g_client->readingAppend(big));
	ASSERT_TRUE(g_client->getLastAppendStats().binary);
	ASSERT_GT(g_client->getLastAppendStats().bodyBytes, 8u * 1024 * 1024);
	freeReadings(big);
	ASSERT_EQ(2u, rowsFor("big_reading").size());
}

TEST(BinaryAppend, FallsBackToJSONWhenTheServerRejectsBinary)
{
	// A storage service without binary support hands the body to the plugin,
	// whose JSON parse fails, and answers 400. Stand in for one with a plain
	// HTTP server that does exactly that.
	typedef SimpleWeb::Server<SimpleWeb::HTTP> FakeServer;
	FakeServer server;
	server.config.port = 0;
	atomic<int> binaryPosts(0), jsonPosts(0);
	server.resource["^/storage/reading$"]["POST"] = [&](shared_ptr<FakeServer::Response> response,
							     shared_ptr<FakeServer::Request> request) {
		auto ct = request->header.find("Content-Type");
		string body = request->content.string();
		if (ct != request->header.end() && ct->second == READINGS_BINARY_CONTENT_TYPE)
		{
			binaryPosts++;
			string err = "{ \"entryPoint\" : \"appendReadings\", \"message\" : \"Invalid value.\", \"retryable\" : false}";
			*response << "HTTP/1.1 400 Bad Request\r\nContent-Length: " << err.size() << "\r\n\r\n" << err;
			return;
		}
		jsonPosts++;
		string ok = "{ \"response\" : \"appended\", \"readings_added\" : 1 }";
		*response << "HTTP/1.1 200 OK\r\nContent-Length: " << ok.size() << "\r\n\r\n" << ok;
	};
	unsigned short port = 0;
	thread serverThread([&]() {
		server.start([&](unsigned short p) { port = p; });
	});
	for (int i = 0; i < 100 && port == 0; i++)
		this_thread::sleep_for(chrono::milliseconds(20));
	ASSERT_NE(0, port);

	vector<Reading *> rds = makeReadings("fallback", 3);
	{
		StorageClient client("localhost", port);
		client.setReadingFormat(StorageClient::ReadingFormatBinary);
		ASSERT_TRUE(client.readingAppend(rds));
		ASSERT_EQ(1, binaryPosts.load());
		ASSERT_EQ(1, jsonPosts.load());
		ASSERT_EQ(StorageClient::ReadingFormatJSON, client.getReadingFormat());
		ASSERT_TRUE(client.readingAppend(rds));
		ASSERT_EQ(1, binaryPosts.load());	// no more binary attempts
		ASSERT_EQ(2, jsonPosts.load());
	}
	freeReadings(rds);
	server.stop();
	serverThread.join();
}

int main(int argc, char **argv)
{
	::testing::InitGoogleTest(&argc, argv);
	::testing::AddGlobalTestEnvironment(new BinaryAppendEnvironment);
	return RUN_ALL_TESTS();
}
