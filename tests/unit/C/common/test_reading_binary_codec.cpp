/*
 * Unit tests for the binary batched readings codec
 *
 * NOTE: main.cpp runs every test 200 times (gtest repeat). The expensive
 * tests here (multi megabyte readings, 10000 reading batches, the mutation
 * loop) therefore do their work on the first iteration only.
 */
#include <gtest/gtest.h>
#include <reading.h>
#include <reading_binary_codec.h>
#include <string.h>
#include <stdint.h>
#include <stdlib.h>
#include <limits.h>
#include <cfloat>
#include <cmath>
#include <limits>
#include <string>
#include <vector>
#include <stdexcept>

using namespace std;

namespace {

#if defined(__SANITIZE_ADDRESS__)
#define CODEC_TEST_ASAN 1
#else
#define CODEC_TEST_ASAN 0
#endif

// ---------------------------------------------------------------------
// Helpers to build readings
// ---------------------------------------------------------------------

Datapoint *dpInt(const string& name, long v)
{
	DatapointValue dv(v);
	return new Datapoint(name, dv);
}

Datapoint *dpFloat(const string& name, double v)
{
	DatapointValue dv(v);
	return new Datapoint(name, dv);
}

Datapoint *dpStr(const string& name, const string& v)
{
	DatapointValue dv(v);
	return new Datapoint(name, dv);
}

Datapoint *dpFloatArray(const string& name, const vector<double>& v)
{
	DatapointValue dv(v);
	return new Datapoint(name, dv);
}

Datapoint *dp2D(const string& name, const vector<vector<double> >& rows)
{
	vector<vector<double> *> ptrs;
	vector<vector<double> > copy(rows);
	for (size_t i = 0; i < copy.size(); i++)
		ptrs.push_back(&copy[i]);
	DatapointValue dv(ptrs);
	return new Datapoint(name, dv);
}

// Takes ownership of the children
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

Reading *mkReading(const string& asset, const vector<Datapoint *>& dps,
		long userSec = 1700000000, long userUsec = 123456,
		long tsSec = 1700000001, long tsUsec = 654321)
{
	Reading *r = new Reading(asset, dps);
	struct timeval tv;
	tv.tv_sec = userSec;
	tv.tv_usec = userUsec;
	r->setUserTimestamp(tv);
	tv.tv_sec = tsSec;
	tv.tv_usec = tsUsec;
	r->setTimestamp(tv);
	return r;
}

void freeReadings(vector<Reading *>& readings)
{
	for (size_t i = 0; i < readings.size(); i++)
		delete readings[i];
	readings.clear();
}

/**
 * Decode from a heap buffer of exactly the message size, so that any
 * read beyond the message is visible to the address sanitizer.
 */
bool decodeExact(const string& msg, vector<Reading *>& out, string& error)
{
	char *buf = (char *)malloc(msg.size() ? msg.size() : 1);
	memcpy(buf, msg.data(), msg.size());
	bool rval = ReadingBinaryCodec::decode(buf, msg.size(), out, error);
	free(buf);
	return rval;
}

/**
 * Encode, decode and require every decoded reading to produce the same
 * JSON, byte for byte, and the same timestamps as the original.
 */
void expectRoundTrip(const vector<Reading *>& in, size_t *encodedSize = NULL)
{
	string encoded;
	size_t n = ReadingBinaryCodec::encode(in, encoded);
	ASSERT_EQ(n, encoded.size());
	if (encodedSize)
		*encodedSize = n;

	vector<Reading *> out;
	string error;
	ASSERT_TRUE(decodeExact(encoded, out, error)) << error;
	ASSERT_EQ(in.size(), out.size());
	size_t mismatches = 0;
	for (size_t i = 0; i < in.size(); i++)
	{
		if (in[i]->toJSON() != out[i]->toJSON())
		{
			if (++mismatches < 4)
				ADD_FAILURE() << "toJSON differs for reading " << i;
		}
		struct timeval a, b;
		in[i]->getUserTimestamp(&a);
		out[i]->getUserTimestamp(&b);
		if (a.tv_sec != b.tv_sec || a.tv_usec != b.tv_usec)
			mismatches++;
		in[i]->getTimestamp(&a);
		out[i]->getTimestamp(&b);
		if (a.tv_sec != b.tv_sec || a.tv_usec != b.tv_usec)
			mismatches++;
		if (in[i]->getAssetName() != out[i]->getAssetName())
			mismatches++;
	}
	EXPECT_EQ(0u, mismatches);
	freeReadings(out);
}

/**
 * The message must be refused, with a reason, and must leave the output
 * vector exactly as it was.
 */
void expectReject(const string& msg, const char *reasonContains = NULL)
{
	Reading *sentinel = mkReading("sentinel", vector<Datapoint *>());
	vector<Reading *> out;
	out.push_back(sentinel);
	string error;
	bool ok = decodeExact(msg, out, error);
	EXPECT_FALSE(ok) << "message of " << msg.size() << " bytes was accepted";
	EXPECT_FALSE(error.empty());
	if (reasonContains && !ok)
	{
		EXPECT_NE(string::npos, error.find(reasonContains)) << "error was: " << error;
	}
	if (out.size() == 1)
	{
		EXPECT_EQ(sentinel, out[0]);
	}
	else
	{
		ADD_FAILURE() << "output vector was modified, size " << out.size();
	}
	freeReadings(out);
}

// ---------------------------------------------------------------------
// Helpers to hand craft messages
// ---------------------------------------------------------------------

struct Raw {
	string	s;

	Raw& u8(unsigned int v) { s.push_back((char)v); return *this; }
	Raw& u32(uint32_t v)
	{
		for (int i = 0; i < 4; i++)
			s.push_back((char)((v >> (8 * i)) & 0xff));
		return *this;
	}
	Raw& u64(uint64_t v)
	{
		for (int i = 0; i < 8; i++)
			s.push_back((char)((v >> (8 * i)) & 0xff));
		return *this;
	}
	Raw& str(const string& v) { u32((uint32_t)v.size()); s += v; return *this; }
	Raw& raw(const string& v) { s += v; return *this; }
};

string rawHeader(uint32_t count, unsigned int version = 1)
{
	Raw r;
	r.raw("FRDB").u8(version).u8(0).u8(0).u8(0).u32(count);
	return r.s;
}

// Asset code and timestamps, i.e. a record body up to the datapoint count
string rawRecordStart(const string& asset = "a")
{
	Raw r;
	r.str(asset).u64(1700000000).u64(1).u64(1700000000).u64(2);
	return r.s;
}

string rawRecord(const string& body)
{
	Raw r;
	r.u32((uint32_t)body.size()).raw(body);
	return r.s;
}

// A whole message holding one reading with one datapoint named "v"
string rawSingleDatapoint(unsigned int tag, const string& value)
{
	Raw body;
	body.raw(rawRecordStart()).u32(1).str("v").u8(tag).raw(value);
	return rawHeader(1) + rawRecord(body.s);
}

void put32(string& msg, size_t offset, uint32_t v)
{
	for (int i = 0; i < 4; i++)
		msg[offset + i] = (char)((v >> (8 * i)) & 0xff);
}

uint32_t get32(const string& msg, size_t offset)
{
	uint32_t v = 0;
	for (int i = 0; i < 4; i++)
		v |= ((uint32_t)(unsigned char)msg[offset + i]) << (8 * i);
	return v;
}

/*
 * Layout of the message produced by simpleMessage(), used by the tests
 * that patch individual fields:
 *    0 magic, 4 version, 5 flags, 6 reserved, 8 count
 *   12 recLen, 16 assetLen, 20 asset "ab", 22 timestamps (32 bytes)
 *   54 dpCount, 58 nameLen, 62 name "x", 63 tag, 64 value (8 bytes)
 */
enum {
	OFF_VERSION = 4, OFF_FLAGS = 5, OFF_COUNT = 8, OFF_RECLEN = 12,
	OFF_ASSETLEN = 16, OFF_USERSEC = 22, OFF_DPCOUNT = 54, OFF_NAMELEN = 58,
	OFF_TAG = 63, SIMPLE_SIZE = 72
};

string simpleMessage()
{
	vector<Reading *> in;
	vector<Datapoint *> dps;
	dps.push_back(dpInt("x", 42));
	in.push_back(mkReading("ab", dps));
	string msg;
	ReadingBinaryCodec::encode(in, msg);
	freeReadings(in);
	return msg;
}

// Datapoints of every type; the data buffer is optional because
// DatapointValue::toString() for buffers cannot be used in every test
vector<Datapoint *> allTypes(bool withBuffer)
{
	vector<Datapoint *> dps;
	dps.push_back(dpStr("string", "hello \"world\""));
	dps.push_back(dpInt("integer", -12345));
	dps.push_back(dpFloat("float", 3.14159265358979));
	vector<double> arr;
	arr.push_back(1.5);
	arr.push_back(-2.25);
	arr.push_back(1e100);
	dps.push_back(dpFloatArray("floatArray", arr));

	vector<Datapoint *> inner;
	inner.push_back(dpInt("i", 1));
	inner.push_back(dpStr("s", "two"));
	vector<Datapoint *> list;
	list.push_back(dpFloat("unused1", 1.25));
	list.push_back(dpStr("unused2", "x"));
	list.push_back(dpNested("unused3", vector<Datapoint *>(), true));
	inner.push_back(dpNested("list", list, false));
	vector<Datapoint *> outer;
	outer.push_back(dpNested("inner", inner, true));
	outer.push_back(dpFloat("f", -0.5));
	dps.push_back(dpNested("dict", outer, true));

	vector<Datapoint *> topList;
	topList.push_back(dpInt("a", 1));
	topList.push_back(dpInt("b", 2));
	dps.push_back(dpNested("list", topList, false));

	dps.push_back(dpImage("image", 5, 3, 16));
	if (withBuffer)
		dps.push_back(dpBuffer("buffer", 2, 9));

	vector<vector<double> > rows;
	rows.push_back(vector<double>(3, 1.5));
	rows.push_back(vector<double>());
	rows.push_back(vector<double>(1, -7.0));
	dps.push_back(dp2D("matrix", rows));
	return dps;
}

struct Rng {
	uint64_t state;
	Rng(uint64_t seed) : state(seed) {}
	uint64_t next()
	{
		state ^= state << 13;
		state ^= state >> 7;
		state ^= state << 17;
		return state;
	}
	size_t below(size_t n) { return (size_t)(next() % n); }
};

} // namespace

// ---------------------------------------------------------------------
// Round trips
// ---------------------------------------------------------------------

TEST(ReadingBinaryCodecTest, ContentTypeAndConstants)
{
	ASSERT_STREQ("application/x-fledge-readings", READINGS_BINARY_CONTENT_TYPE);
	ASSERT_EQ(1, (int)ReadingBinaryCodec::VERSION);
	ASSERT_EQ(12, (int)ReadingBinaryCodec::HEADER_SIZE);
}

// Pins the wire format: a change to these bytes needs a new version
TEST(ReadingBinaryCodecTest, GoldenBytes)
{
	vector<Reading *> in;
	vector<Datapoint *> dps;
	dps.push_back(dpInt("x", 42));
	in.push_back(mkReading("ab", dps, 1, 2, 3, 4));
	string msg;
	ReadingBinaryCodec::encode(in, msg);
	freeReadings(in);

	Raw body;
	body.str("ab").u64(1).u64(2).u64(3).u64(4).u32(1).str("x").u8(2).u64(42);
	Raw expected;
	expected.raw("FRDB").u8(1).u8(0).u8(0).u8(0).u32(1).u32((uint32_t)body.s.size()).raw(body.s);
	ASSERT_EQ((size_t)SIMPLE_SIZE, msg.size());
	ASSERT_EQ(expected.s, msg);
}

TEST(ReadingBinaryCodecTest, EmptyBatch)
{
	vector<Reading *> in;
	string msg = "stale content that must be replaced";
	ASSERT_EQ((size_t)ReadingBinaryCodec::HEADER_SIZE, ReadingBinaryCodec::encode(in, msg));
	ASSERT_EQ(rawHeader(0), msg);

	vector<Reading *> out;
	string error;
	ASSERT_TRUE(decodeExact(msg, out, error)) << error;
	ASSERT_EQ(0u, out.size());
}

TEST(ReadingBinaryCodecTest, SmallReadings)
{
	vector<Reading *> in;
	vector<Datapoint *> dps;

	dps.push_back(dpInt("zero", 0));
	dps.push_back(dpInt("negative", -1));
	dps.push_back(dpInt("min", std::numeric_limits<long>::min()));
	dps.push_back(dpInt("max", std::numeric_limits<long>::max()));
	dps.push_back(dpInt("int64min", (long)INT64_MIN));
	dps.push_back(dpInt("int64max", (long)INT64_MAX));
	in.push_back(mkReading("integers", dps));

	dps.clear();
	dps.push_back(dpFloat("tenth", 0.1));
	dps.push_back(dpFloat("third", 1.0 / 3.0));
	dps.push_back(dpFloat("pi", 3.141592653589793));
	dps.push_back(dpFloat("tiny", 1.0e-10));
	dps.push_back(dpFloat("smaller", 4.9e-11));
	dps.push_back(dpFloat("large", 123456789012345.678));
	dps.push_back(dpFloat("huge", 1.0e300));
	dps.push_back(dpFloat("negzero", -0.0));
	dps.push_back(dpFloat("neg", -273.15));
	dps.push_back(dpFloat("denorm", DBL_MIN / 4));
	dps.push_back(dpFloat("max", DBL_MAX));
	dps.push_back(dpFloat("inf", std::numeric_limits<double>::infinity()));
	dps.push_back(dpFloat("nan", std::numeric_limits<double>::quiet_NaN()));
	in.push_back(mkReading("floats", dps));

	dps.clear();
	dps.push_back(dpStr("empty", ""));
	dps.push_back(dpStr("", "empty name"));
	dps.push_back(dpStr("quotes", "say \"hello\" to 'them'"));
	dps.push_back(dpStr("escapes", "a\\\"b a\\\\b c:\\dir tab\there\nnewline \\/ end\\"));
	dps.push_back(dpStr("unicode", "caf\xc3\xa9 \xe6\x97\xa5\xe6\x9c\xac\xe8\xaa\x9e \xf0\x9f\x98\x80"));
	dps.push_back(dpStr("nul", string("before\0after", 12)));
	dps.push_back(dpStr("binary", string("\x01\x02\xff\xfe\x80", 5)));
	dps.push_back(dpStr("na\"me \xc3\xa9", "odd name"));
	in.push_back(mkReading("strings", dps));

	// Asset codes with quotes, unicode and escapes, and an empty one
	dps.clear();
	dps.push_back(dpInt("v", 1));
	in.push_back(mkReading("asset \"quoted\" \xc3\xa9\xe2\x82\xac path\\to\\x /slash", dps));
	dps.clear();
	dps.push_back(dpInt("v", 2));
	in.push_back(mkReading("", dps));

	// No datapoints at all
	in.push_back(mkReading("nothing", vector<Datapoint *>()));

	expectRoundTrip(in);
	freeReadings(in);
}

TEST(ReadingBinaryCodecTest, Timestamps)
{
	vector<Reading *> in;
	const long secs[] = { 0, 1, 59, 1700000000, 2147483647L, 2147483648L, 4102444800L,
				253402300799L, -1, -86400, (1L << 55), -(1L << 55) };
	const long usecs[] = { 0, 1, 9, 100000, 499999, 999999 };
	for (size_t i = 0; i < sizeof(secs) / sizeof(secs[0]); i++)
	{
		for (size_t j = 0; j < sizeof(usecs) / sizeof(usecs[0]); j++)
		{
			vector<Datapoint *> dps;
			dps.push_back(dpInt("v", (long)(i * 10 + j)));
			// Different user and system timestamps
			in.push_back(mkReading("ts", dps, secs[i], usecs[j],
						secs[(i + 1) % 6], usecs[(j + 1) % 6]));
		}
	}
	// Microsecond values no clock produces are still carried unchanged
	vector<Datapoint *> dps;
	dps.push_back(dpInt("v", 1));
	in.push_back(mkReading("odd", dps, 10, 1000000, 10, -5));

	expectRoundTrip(in);

	// Check the decoded values directly, not only through toJSON
	string msg;
	ReadingBinaryCodec::encode(in, msg);
	vector<Reading *> out;
	string error;
	ASSERT_TRUE(decodeExact(msg, out, error)) << error;
	struct timeval tv;
	out[3 * 6 + 1]->getUserTimestamp(&tv);
	ASSERT_EQ(1700000000, tv.tv_sec);
	ASSERT_EQ(1, tv.tv_usec);
	out[3 * 6 + 1]->getTimestamp(&tv);
	ASSERT_EQ(2147483647L, tv.tv_sec);
	ASSERT_EQ(9, tv.tv_usec);
	ASSERT_FALSE(out[0]->hasId());
	freeReadings(out);
	freeReadings(in);
}

TEST(ReadingBinaryCodecTest, EveryDatapointType)
{
	vector<Reading *> in;
	in.push_back(mkReading("everything", allTypes(false)));
	in.push_back(mkReading("again", allTypes(false)));

	// Empty containers
	vector<Datapoint *> dps;
	dps.push_back(dpFloatArray("noFloats", vector<double>()));
	dps.push_back(dpNested("emptyDict", vector<Datapoint *>(), true));
	dps.push_back(dpNested("emptyList", vector<Datapoint *>(), false));
	dps.push_back(dp2D("noRows", vector<vector<double> >()));
	dps.push_back(dpImage("noPixels", 0, 0, 8));
	dps.push_back(dpImage("grey", 7, 1, 8));
	dps.push_back(dpImage("rgb", 2, 2, 24));
	in.push_back(mkReading("empties", dps));

	expectRoundTrip(in);

	// The values really are the right types and contents
	string msg;
	ReadingBinaryCodec::encode(in, msg);
	vector<Reading *> out;
	string error;
	ASSERT_TRUE(decodeExact(msg, out, error)) << error;
	Reading *r = out[0];
	ASSERT_EQ(8u, r->getDatapointCount());
	ASSERT_EQ(DatapointValue::T_STRING, r->getDatapoint("string")->getData().getType());
	ASSERT_EQ("hello \"world\"", r->getDatapoint("string")->getData().toStringValue());
	ASSERT_EQ(DatapointValue::T_INTEGER, r->getDatapoint("integer")->getData().getType());
	ASSERT_EQ(-12345, r->getDatapoint("integer")->getData().toInt());
	ASSERT_EQ(DatapointValue::T_FLOAT, r->getDatapoint("float")->getData().getType());
	ASSERT_EQ(3.14159265358979, r->getDatapoint("float")->getData().toDouble());
	ASSERT_EQ(DatapointValue::T_FLOAT_ARRAY, r->getDatapoint("floatArray")->getData().getType());
	ASSERT_EQ(3u, r->getDatapoint("floatArray")->getData().getDpArr()->size());
	ASSERT_EQ(1e100, (*r->getDatapoint("floatArray")->getData().getDpArr())[2]);
	ASSERT_EQ(DatapointValue::T_DP_DICT, r->getDatapoint("dict")->getData().getType());
	vector<Datapoint *> *dict = r->getDatapoint("dict")->getData().getDpVec();
	ASSERT_EQ(2u, dict->size());
	ASSERT_EQ("inner", (*dict)[0]->getName());
	vector<Datapoint *> *inner = (*dict)[0]->getData().getDpVec();
	ASSERT_EQ(3u, inner->size());
	ASSERT_EQ(DatapointValue::T_DP_LIST, (*inner)[2]->getData().getType());
	ASSERT_EQ("unused2", (*(*inner)[2]->getData().getDpVec())[1]->getName());
	ASSERT_EQ(DatapointValue::T_DP_LIST, r->getDatapoint("list")->getData().getType());
	ASSERT_EQ(DatapointValue::T_IMAGE, r->getDatapoint("image")->getData().getType());
	DPImage *image = r->getDatapoint("image")->getData().getImage();
	ASSERT_EQ(5, image->getWidth());
	ASSERT_EQ(3, image->getHeight());
	ASSERT_EQ(16, image->getDepth());
	DPImage *original = in[0]->getDatapoint("image")->getData().getImage();
	ASSERT_EQ(0, memcmp(original->getData(), image->getData(), 5 * 3 * 2));
	ASSERT_EQ(DatapointValue::T_2D_FLOAT_ARRAY, r->getDatapoint("matrix")->getData().getType());
	vector<vector<double> *> *rows = r->getDatapoint("matrix")->getData().getDp2DArr();
	ASSERT_EQ(3u, rows->size());
	ASSERT_EQ(3u, (*rows)[0]->size());
	ASSERT_EQ(0u, (*rows)[1]->size());
	ASSERT_EQ(-7.0, (*(*rows)[2])[0]);
	freeReadings(out);
	freeReadings(in);
}

TEST(ReadingBinaryCodecTest, DataBuffer)
{
	vector<Reading *> in;
	vector<Datapoint *> dps;
	dps.push_back(dpBuffer("bytes", 1, 10));
	dps.push_back(dpBuffer("shorts", 2, 9));
	dps.push_back(dpBuffer("doubles", 8, 33));
	dps.push_back(dpBuffer("one", 1, 1));
	dps.push_back(dpBuffer("none", 4, 0));
	in.push_back(mkReading("buffers", dps));

	string msg;
	ReadingBinaryCodec::encode(in, msg);
	vector<Reading *> out;
	string error;
	ASSERT_TRUE(decodeExact(msg, out, error)) << error;
	ASSERT_EQ(1u, out.size());
	vector<Datapoint *>& a = in[0]->getReadingData();
	vector<Datapoint *>& b = out[0]->getReadingData();
	ASSERT_EQ(a.size(), b.size());
	for (size_t i = 0; i < a.size(); i++)
	{
		ASSERT_EQ(a[i]->getName(), b[i]->getName());
		ASSERT_EQ(DatapointValue::T_DATABUFFER, b[i]->getData().getType());
		DataBuffer *x = a[i]->getData().getDataBuffer();
		DataBuffer *y = b[i]->getData().getDataBuffer();
		ASSERT_EQ(x->getItemSize(), y->getItemSize());
		ASSERT_EQ(x->getItemCount(), y->getItemCount());
		ASSERT_EQ(0, memcmp(x->getData(), y->getData(), x->getItemSize() * x->getItemCount()));
	}
	freeReadings(out);
	freeReadings(in);

#if !CODEC_TEST_ASAN
	// Base64DataBuffer::encode(), used by toJSON(), writes one byte past
	// its allocation and cannot handle fewer than two items, so the JSON
	// comparison is limited to safe shapes and skipped under ASan.
	dps.clear();
	dps.push_back(dpBuffer("bytes", 1, 10));
	dps.push_back(dpBuffer("more", 1, 301));
	dps.push_back(dpBuffer("shorts", 2, 9));
	in.push_back(mkReading("buffers", dps));
	in.push_back(mkReading("mixed", allTypes(true)));
	expectRoundTrip(in);
	freeReadings(in);
#endif
}

TEST(ReadingBinaryCodecTest, AppendsToOutput)
{
	vector<Reading *> in;
	vector<Datapoint *> dps;
	dps.push_back(dpInt("v", 7));
	in.push_back(mkReading("first", dps));
	dps.clear();
	dps.push_back(dpInt("v", 8));
	in.push_back(mkReading("second", dps));
	string msg;
	ReadingBinaryCodec::encode(in, msg);

	vector<Reading *> out;
	string error;
	ASSERT_TRUE(ReadingBinaryCodec::decode(msg.data(), msg.size(), out, error));
	ASSERT_TRUE(ReadingBinaryCodec::decode(msg.data(), msg.size(), out, error));
	ASSERT_EQ(4u, out.size());
	ASSERT_EQ("first", out[0]->getAssetName());
	ASSERT_EQ("second", out[1]->getAssetName());
	ASSERT_EQ("first", out[2]->getAssetName());
	ASSERT_EQ(in[1]->toJSON(), out[3]->toJSON());
	ASSERT_NE(out[1], out[3]);
	freeReadings(out);
	freeReadings(in);
}

TEST(ReadingBinaryCodecTest, MaximumNestingRoundTrip)
{
	// MAX_NESTING_DEPTH containers inside each other is accepted
	Datapoint *dp = dpInt("leaf", 99);
	for (int i = 0; i < ReadingBinaryCodec::MAX_NESTING_DEPTH; i++)
	{
		vector<Datapoint *> children;
		children.push_back(dp);
		dp = dpNested("level", children, (i % 3) != 0);
	}
	vector<Reading *> in;
	vector<Datapoint *> dps;
	dps.push_back(dp);
	in.push_back(mkReading("deep", dps));
	expectRoundTrip(in);

	// One more level cannot be encoded
	vector<Datapoint *> children;
	children.push_back(in[0]->removeDatapoint("level"));
	in[0]->addDatapoint(dpNested("level", children, true));
	string msg = "x";
	ASSERT_THROW(ReadingBinaryCodec::encode(in, msg), std::runtime_error);
	ASSERT_TRUE(msg.empty());
	freeReadings(in);
}

TEST(ReadingBinaryCodecTest, EncodeRefusesUnrepresentable)
{
	string msg;
	vector<Reading *> in;
	in.push_back(NULL);
	ASSERT_THROW(ReadingBinaryCodec::encode(in, msg), std::runtime_error);
	in.clear();

	vector<Datapoint *> dps;
	dps.push_back(dpInt("v", 1));
	in.push_back(mkReading("far future", dps, (1L << 55) + 1, 0, 0, 0));
	ASSERT_THROW(ReadingBinaryCodec::encode(in, msg), std::runtime_error);
	ASSERT_TRUE(msg.empty());
	freeReadings(in);
}

// ---------------------------------------------------------------------
// Sizes: no batch boundary, no reading size assumption
// ---------------------------------------------------------------------

TEST(ReadingBinaryCodecTest, HugeReading)
{
	static bool done = false;
	if (done)
		return;		// Expensive: first gtest repeat iteration only
	done = true;

	const size_t big = 16 * 1024 * 1024 + 12345;	// More than 16 MB
	string text(big, 'x');
	for (size_t i = 0; i < big; i += 4099)
		text[i] = (char)('a' + (i % 26));
	text[big / 2] = '"';
	text[big - 1] = '!';

	vector<Reading *> in;
	vector<Datapoint *> dps;
	dps.push_back(dpInt("before", 1));
	dps.push_back(dpStr("payload", text));
	dps.push_back(dpInt("after", 2));
	in.push_back(mkReading("hugeString", dps));
	// Small neighbours, the big record must not disturb them
	dps.clear();
	dps.push_back(dpInt("v", 3));
	in.push_back(mkReading("small", dps));

	size_t encodedSize = 0;
	expectRoundTrip(in, &encodedSize);
	ASSERT_GT(encodedSize, big);
	freeReadings(in);

	// A data buffer of more than 16 MB, compared byte for byte
	dps.clear();
	dps.push_back(dpBuffer("blob", 1, big));
	in.push_back(mkReading("hugeBuffer", dps));
	string msg;
	ASSERT_GT(ReadingBinaryCodec::encode(in, msg), big);
	vector<Reading *> out;
	string error;
	ASSERT_TRUE(ReadingBinaryCodec::decode(msg.data(), msg.size(), out, error)) << error;
	ASSERT_EQ(1u, out.size());
	DataBuffer *x = in[0]->getDatapoint("blob")->getData().getDataBuffer();
	DataBuffer *y = out[0]->getDatapoint("blob")->getData().getDataBuffer();
	ASSERT_EQ(big, y->getItemCount());
	ASSERT_EQ(1u, y->getItemSize());
	ASSERT_EQ(0, memcmp(x->getData(), y->getData(), big));
#if !CODEC_TEST_ASAN
	ASSERT_EQ(in[0]->toJSON(), out[0]->toJSON());
#endif
	freeReadings(out);

	// Losing the tail of a huge record is detected
	msg.resize(msg.size() - 1);
	ASSERT_FALSE(ReadingBinaryCodec::decode(msg.data(), msg.size(), out, error));
	ASSERT_EQ(0u, out.size());
	freeReadings(in);
}

TEST(ReadingBinaryCodecTest, LargeBatches)
{
	static bool done = false;
	if (done)
		return;		// Expensive: first gtest repeat iteration only
	done = true;

	// Exactly 10000 readings hung the old stream path, test around it
	const size_t sizes[] = { 9999, 10000, 10001 };
	for (size_t s = 0; s < 3; s++)
	{
		vector<Reading *> in;
		in.reserve(sizes[s]);
		for (size_t i = 0; i < sizes[s]; i++)
		{
			vector<Datapoint *> dps;
			dps.push_back(dpInt("sequence", (long)i));
			dps.push_back(dpFloat("value", (double)i * 0.001 - 3.0));
			dps.push_back(dpStr("label", "reading " + to_string(i)));
			in.push_back(mkReading("asset" + to_string(i % 17), dps,
						1700000000 + (long)(i / 1000), (long)((i * 1000) % 1000000),
						1700000100 + (long)(i / 1000), (long)(i % 1000000)));
		}
		size_t encodedSize = 0;
		expectRoundTrip(in, &encodedSize);
		ASSERT_GT(encodedSize, sizes[s] * 44);
		freeReadings(in);
	}
}

// ---------------------------------------------------------------------
// Malformed input
// ---------------------------------------------------------------------

TEST(ReadingBinaryCodecTest, RejectsBadHeader)
{
	string good = simpleMessage();
	ASSERT_EQ((size_t)SIMPLE_SIZE, good.size());

	string msg = good;
	msg[0] = 'X';
	expectReject(msg, "magic");
	msg = good;
	msg[3] = 'b';
	expectReject(msg, "magic");

	msg = good;
	msg[OFF_VERSION] = 0;
	expectReject(msg, "version");
	msg[OFF_VERSION] = 2;
	expectReject(msg, "version");
	msg[OFF_VERSION] = (char)0xff;
	expectReject(msg, "version");

	for (int i = 0; i < 3; i++)
	{
		msg = good;
		msg[OFF_FLAGS + i] = 1;
		expectReject(msg, "flags");
	}

	expectReject(string(), "shorter than the header");
	expectReject(string("FRDB"), "shorter than the header");
	expectReject(string("{ \"readings\" : [ ] }"), "magic");

	vector<Reading *> out;
	string error;
	ASSERT_FALSE(ReadingBinaryCodec::decode(NULL, 0, out, error));
	ASSERT_FALSE(error.empty());
	ASSERT_FALSE(ReadingBinaryCodec::decode(NULL, 100, out, error));
	ASSERT_EQ(0u, out.size());
}

TEST(ReadingBinaryCodecTest, RejectsTruncationAtEveryByte)
{
	vector<Reading *> in;
	in.push_back(mkReading("first", allTypes(true)));
	vector<Datapoint *> dps;
	dps.push_back(dpInt("x", 1));
	in.push_back(mkReading("second", dps));
	in.push_back(mkReading("third", allTypes(true)));
	string msg;
	ReadingBinaryCodec::encode(in, msg);
	freeReadings(in);

	vector<Reading *> out;
	string error;
	ASSERT_TRUE(decodeExact(msg, out, error)) << error;
	ASSERT_EQ(3u, out.size());
	freeReadings(out);

	size_t accepted = 0, noReason = 0;
	for (size_t len = 0; len < msg.size(); len++)
	{
		error.clear();
		if (decodeExact(msg.substr(0, len), out, error))
			accepted++;
		if (error.empty())
			noReason++;
		if (!out.empty())
		{
			accepted++;
			freeReadings(out);
		}
	}
	ASSERT_EQ(0u, accepted);
	ASSERT_EQ(0u, noReason);

	// The single reading message as well, with the full checks
	string simple = simpleMessage();
	for (size_t len = 0; len < simple.size(); len++)
		expectReject(simple.substr(0, len));
}

TEST(ReadingBinaryCodecTest, RejectsCountMismatch)
{
	string good = simpleMessage();

	string msg = good;
	put32(msg, OFF_COUNT, 2);		// One more than present
	expectReject(msg);
	put32(msg, OFF_COUNT, 0);		// One fewer: the record is trailing data
	expectReject(msg, "trailing");
	put32(msg, OFF_COUNT, 0xffffffffu);
	expectReject(msg, "count exceeds");
	put32(msg, OFF_COUNT, 0x7fffffffu);
	expectReject(msg, "count exceeds");

	// Two records, count says one and three
	msg = good + good.substr(ReadingBinaryCodec::HEADER_SIZE);
	put32(msg, OFF_COUNT, 2);
	vector<Reading *> out;
	string error;
	ASSERT_TRUE(decodeExact(msg, out, error)) << error;
	ASSERT_EQ(2u, out.size());
	freeReadings(out);
	put32(msg, OFF_COUNT, 1);
	expectReject(msg, "trailing");
	put32(msg, OFF_COUNT, 3);
	expectReject(msg);

	// An empty batch followed by anything
	expectReject(rawHeader(0) + string(1, '\0'), "trailing");
}

TEST(ReadingBinaryCodecTest, RejectsRecordLengthMismatch)
{
	string good = simpleMessage();
	uint32_t recLen = get32(good, OFF_RECLEN);
	ASSERT_EQ((uint32_t)(SIMPLE_SIZE - 16), recLen);

	// Too long for the message
	string msg = good;
	put32(msg, OFF_RECLEN, recLen + 1);
	expectReject(msg, "record length exceeds");
	put32(msg, OFF_RECLEN, 0xffffffffu);
	expectReject(msg, "record length exceeds");

	// Too short for its content
	put32(msg, OFF_RECLEN, recLen - 1);
	expectReject(msg);
	put32(msg, OFF_RECLEN, 0);
	expectReject(msg);
	put32(msg, OFF_RECLEN, 4);
	expectReject(msg);

	// Longer than its content although the bytes exist in the message
	msg = good + string(3, '\0');
	put32(msg, OFF_RECLEN, recLen + 3);
	expectReject(msg, "record length mismatch");

	// A short first record must not be rescued by the following one
	msg = good + good.substr(ReadingBinaryCodec::HEADER_SIZE);
	put32(msg, OFF_COUNT, 2);
	put32(msg, OFF_RECLEN, recLen - 8);
	expectReject(msg);
	put32(msg, OFF_RECLEN, recLen + 8);
	expectReject(msg);
}

TEST(ReadingBinaryCodecTest, RejectsTrailingGarbage)
{
	string good = simpleMessage();
	expectReject(good + string(1, '\0'), "trailing");
	expectReject(good + "garbage", "trailing");
	expectReject(good + good, "trailing");
	expectReject(good + string(4096, (char)0xff), "trailing");
}

TEST(ReadingBinaryCodecTest, RejectsAbsurdLengths)
{
	string good = simpleMessage();
	const uint32_t absurd[] = { 0xffffffffu, 0xfffffff0u, 0x80000000u, 0x7fffffffu,
					0x10000000u, 0x00010000u, 1000u };
	const size_t fields[] = { OFF_ASSETLEN, OFF_DPCOUNT, OFF_NAMELEN };
	for (size_t f = 0; f < sizeof(fields) / sizeof(fields[0]); f++)
	{
		for (size_t a = 0; a < sizeof(absurd) / sizeof(absurd[0]); a++)
		{
			string msg = good;
			put32(msg, fields[f], absurd[a]);
			expectReject(msg, "exceeds record");
		}
	}

	for (size_t a = 0; a < sizeof(absurd) / sizeof(absurd[0]); a++)
	{
		uint32_t n = absurd[a];
		Raw value;
		// String, float array, dict, list and 2D array share a leading count
		value.u32(n).raw("12345678");
		expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_STRING, value.s), "exceeds record");
		expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_FLOAT_ARRAY, value.s), "exceeds record");
		expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_DP_DICT, value.s), "exceeds record");
		expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_DP_LIST, value.s), "exceeds record");
		expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_2D_FLOAT_ARRAY, value.s), "exceeds record");

		// A row length inside a 2D array
		Raw rows;
		rows.u32(1).u32(n).raw("12345678");
		expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_2D_FLOAT_ARRAY, rows.s), "exceeds record");

		// Data buffers: either factor absurd, and products that overflow
		Raw buf1, buf2, buf3;
		buf1.u64(n).u64(n).raw("12345678");
		expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_DATABUFFER, buf1.s), "exceeds record");
		buf2.u64(((uint64_t)1) << 63).u64(2).raw("12345678");
		expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_DATABUFFER, buf2.s), "exceeds record");
		buf3.u64(0).u64(0xffffffffffffffffULL).raw("12345678");
		expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_DATABUFFER, buf3.s), "exceeds record");
	}

	// Images: size beyond the record, geometry that overflows or is negative
	Raw img;
	img.u32(1000).u32(1000).u32(8).u32(1000000).raw("12345678");
	expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_IMAGE, img.s), "exceeds record");
	img.s.clear();
	img.u32(2).u32(2).u32(8).u32(8).raw("12345678");	// Needs 4 bytes, claims 8
	expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_IMAGE, img.s), "geometry");
	img.s.clear();
	img.u32(0x7fffffffu).u32(0x7fffffffu).u32(32).u32(4).raw("1234");
	expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_IMAGE, img.s), "geometry");
	img.s.clear();
	img.u32(65536).u32(65536).u32(0).u32(0);		// int overflow of width * height
	expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_IMAGE, img.s), "geometry");
	img.s.clear();
	img.u32(0xffffffffu).u32(0xfffffffcu).u32(8).u32(4).raw("1234");	// -1 * -4
	expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_IMAGE, img.s), "geometry");
	img.s.clear();
	img.u32(2).u32(2).u32(0xfffffff8u).u32(4).raw("1234");
	expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_IMAGE, img.s), "geometry");

	// Timestamps the decoded reading could not format
	string msg = good;
	put32(msg, OFF_USERSEC + 4, 0x7fffffffu);
	expectReject(msg, "timestamp");
	put32(msg, OFF_USERSEC + 4, 0x80000000u);
	expectReject(msg, "timestamp");
	msg = good;
	put32(msg, OFF_USERSEC + 16 + 4, 0x01000000u);	// System timestamp, 2^56
	expectReject(msg, "timestamp");

	// Sanity check of the hand crafted form used above
	Raw ok;
	ok.u64(7);
	vector<Reading *> out;
	string error;
	ASSERT_TRUE(decodeExact(rawSingleDatapoint(ReadingBinaryCodec::TAG_INTEGER, ok.s), out, error)) << error;
	ASSERT_EQ(1u, out.size());
	ASSERT_EQ(7, out[0]->getDatapoint("v")->getData().toInt());
	freeReadings(out);
}

TEST(ReadingBinaryCodecTest, RejectsUnknownTag)
{
	string good = simpleMessage();
	const unsigned int tags[] = { 0, 10, 11, 64, 127, 128, 255 };
	for (size_t i = 0; i < sizeof(tags) / sizeof(tags[0]); i++)
	{
		string msg = good;
		msg[OFF_TAG] = (char)tags[i];
		expectReject(msg, "unknown datapoint type tag");
	}

	// Unknown tag deep inside a nested value, after valid siblings
	Raw value;
	value.u32(2).str("ok").u8(ReadingBinaryCodec::TAG_INTEGER).u64(1)
		.str("bad").u8(42).u64(1);
	expectReject(rawSingleDatapoint(ReadingBinaryCodec::TAG_DP_DICT, value.s), "unknown datapoint type tag");
}

TEST(ReadingBinaryCodecTest, RejectsExcessiveNesting)
{
	for (int levels = ReadingBinaryCodec::MAX_NESTING_DEPTH - 1;
			levels <= ReadingBinaryCodec::MAX_NESTING_DEPTH + 2; levels++)
	{
		Raw body;
		body.raw(rawRecordStart()).u32(1);
		for (int i = 0; i < levels; i++)
			body.str("").u8((i & 1) ? ReadingBinaryCodec::TAG_DP_LIST : ReadingBinaryCodec::TAG_DP_DICT).u32(1);
		body.str("leaf").u8(ReadingBinaryCodec::TAG_INTEGER).u64(5);
		string msg = rawHeader(1) + rawRecord(body.s);
		if (levels <= ReadingBinaryCodec::MAX_NESTING_DEPTH)
		{
			vector<Reading *> out;
			string error;
			ASSERT_TRUE(decodeExact(msg, out, error)) << levels << ": " << error;
			ASSERT_EQ(1u, out.size());
			freeReadings(out);
		}
		else
		{
			expectReject(msg, "nested too deeply");
		}
	}

	// Far too deep: must fail cleanly rather than exhaust the stack
	Raw body;
	body.raw(rawRecordStart()).u32(1);
	for (int i = 0; i < 100000; i++)
		body.str("").u8(ReadingBinaryCodec::TAG_DP_DICT).u32(1);
	body.str("leaf").u8(ReadingBinaryCodec::TAG_INTEGER).u64(5);
	expectReject(rawHeader(1) + rawRecord(body.s), "nested too deeply");
}

// Overwrite every 4 byte window with absurd values: whatever the field,
// the decoder must either refuse or produce readings that can be freed
TEST(ReadingBinaryCodecTest, FieldSweepNeverCrashes)
{
	vector<Reading *> in;
	in.push_back(mkReading("sweep", allTypes(true)));
	string good;
	ReadingBinaryCodec::encode(in, good);
	freeReadings(in);

	const uint32_t values[] = { 0xffffffffu, 0x7fffffffu, 0x80000000u, 0u, 1u, 0x00ffffffu };
	size_t rejected = 0, total = 0;
	for (size_t off = 0; off + 4 <= good.size(); off++)
	{
		for (size_t v = 0; v < sizeof(values) / sizeof(values[0]); v++)
		{
			string msg = good;
			put32(msg, off, values[v]);
			vector<Reading *> out;
			string error;
			total++;
			if (!decodeExact(msg, out, error))
			{
				rejected++;
				if (!out.empty() || error.empty())
					ADD_FAILURE() << "bad failure state at offset " << off;
			}
			freeReadings(out);
		}
	}
	ASSERT_GT(rejected, total / 4);
}

// Deterministic random mutation: bit flips, byte overwrites, truncations,
// insertions and duplicated ranges. The decoder must never crash, and what
// it accepts must be usable.
TEST(ReadingBinaryCodecTest, RandomMutationNeverCrashes)
{
	static bool done = false;
	if (done)
		return;		// Expensive: first gtest repeat iteration only
	done = true;

	// Base with every type; and one without data buffers whose accepted
	// mutations are also rendered with toJSON() (see the DataBuffer test
	// for why buffers are excluded from that)
	vector<string> bases;
	vector<Reading *> in;
	in.push_back(mkReading("mutant", allTypes(true)));
	vector<Datapoint *> dps;
	dps.push_back(dpInt("x", 1));
	dps.push_back(dpFloat("y", 2.5));
	in.push_back(mkReading("small", dps));
	in.push_back(mkReading("another", allTypes(true)));
	string msg;
	ReadingBinaryCodec::encode(in, msg);
	bases.push_back(msg);
	freeReadings(in);

	in.push_back(mkReading("mutant", allTypes(false)));
	dps.clear();
	dps.push_back(dpInt("x", 1));
	dps.push_back(dpStr("s", "short"));
	in.push_back(mkReading("small", dps));
	ReadingBinaryCodec::encode(in, msg);
	bases.push_back(msg);
	freeReadings(in);

	Rng rng(0x9e3779b97f4a7c15ULL);
	const int iterations = 60000;
	size_t accepted = 0, rejected = 0, badState = 0;
	for (int iter = 0; iter < iterations; iter++)
	{
		size_t which = rng.below(bases.size());
		string m = bases[which];
		int nMutations = 1 + (int)rng.below(4);
		for (int k = 0; k < nMutations && !m.empty(); k++)
		{
			switch (rng.below(7))
			{
			case 0:		// Bit flip
			case 1:
				m[rng.below(m.size())] ^= (char)(1 << rng.below(8));
				break;
			case 2:		// Random byte
				m[rng.below(m.size())] = (char)rng.below(256);
				break;
			case 3:		// Truncate
				m.resize(rng.below(m.size() + 1));
				break;
			case 4:		// Interesting 32 bit value
				if (m.size() >= 4)
				{
					static const uint32_t interesting[] = { 0, 1, 0xff, 0xffff, 0x7fffffffu,
									0x80000000u, 0xffffffffu, 9, 65 };
					put32(m, rng.below(m.size() - 3), interesting[rng.below(9)]);
				}
				break;
			case 5:		// Insert bytes
				m.insert(rng.below(m.size() + 1), string(1 + rng.below(8), (char)rng.below(256)));
				break;
			default:	// Duplicate a range over another place
				{
					size_t from = rng.below(m.size()), len = rng.below(m.size() - from + 1);
					string piece = m.substr(from, len);
					m.insert(rng.below(m.size() + 1), piece);
				}
				break;
			}
		}

		vector<Reading *> out;
		string error;
		if (decodeExact(m, out, error))
		{
			accepted++;
			if (which == 1)
			{
				for (size_t i = 0; i < out.size(); i++)
				{
					if (out[i]->toJSON().empty())
						badState++;
				}
			}
			// Accepted input must re-encode to exactly the same bytes
			string again;
			ReadingBinaryCodec::encode(out, again);
			if (again != m)
				badState++;
		}
		else
		{
			rejected++;
			if (!out.empty() || error.empty())
				badState++;
		}
		freeReadings(out);
	}
	ASSERT_EQ(0u, badState);
	ASSERT_EQ((size_t)iterations, accepted + rejected);
	ASSERT_GT(rejected, (size_t)iterations / 2);
	printf("             mutation loop: %d inputs, %zu rejected, %zu accepted\n",
			iterations, rejected, accepted);
}

// ---------------------------------------------------------------------
// toJSONEnvelope: the storage service builds the plugin payload for binary
// appends with it, so it must be byte identical to the JSON body that
// StorageClient::readingAppend builds from Reading::toJSON()
// ---------------------------------------------------------------------

namespace {

string referenceEnvelope(const vector<Reading *>& readings)
{
	string json = "{ \"readings\" : [ ";
	for (size_t i = 0; i < readings.size(); i++)
	{
		if (i)
			json += ", ";
		json += readings[i]->toJSON();
	}
	json += " ] }";
	return json;
}

void expectSameEnvelope(const vector<Reading *>& readings)
{
	string fast;
	ReadingBinaryCodec::toJSONEnvelope(readings, fast);
	ASSERT_EQ(referenceEnvelope(readings), fast);

	// And after a trip through the binary format, as the server does it
	string msg, error;
	vector<Reading *> decoded;
	ReadingBinaryCodec::encode(readings, msg);
	ASSERT_TRUE(ReadingBinaryCodec::decode(msg.data(), msg.size(), decoded, error)) << error;
	string viaBinary;
	ReadingBinaryCodec::toJSONEnvelope(decoded, viaBinary);
	freeReadings(decoded);
	ASSERT_EQ(fast, viaBinary);
}

} // namespace

TEST(ReadingBinaryCodecEnvelopeTest, EmptyBatch)
{
	vector<Reading *> none;
	string out = "stale";
	ReadingBinaryCodec::toJSONEnvelope(none, out);
	ASSERT_EQ(referenceEnvelope(none), out);
}

TEST(ReadingBinaryCodecEnvelopeTest, EveryDatapointType)
{
	vector<Reading *> in;
	in.push_back(mkReading("everything", allTypes(true)));
	vector<Datapoint *> dps;
	dps.push_back(dpFloatArray("noFloats", vector<double>()));
	dps.push_back(dpNested("emptyDict", vector<Datapoint *>(), true));
	dps.push_back(dpNested("emptyList", vector<Datapoint *>(), false));
	dps.push_back(dp2D("noRows", vector<vector<double> >()));
	in.push_back(mkReading("empties", dps));
	in.push_back(mkReading("noDatapoints", vector<Datapoint *>()));
	expectSameEnvelope(in);
	freeReadings(in);
}

TEST(ReadingBinaryCodecEnvelopeTest, Floats)
{
	const double values[] = {
		0.0, -0.0, 1.0, -1.0, 0.5, 0.1, 1.0 / 3.0, 123.456, -987654.321,
		1e-5, 1e-10, 1e-11, 4.9e-324, DBL_MIN, 12345678901234.5678,
		1e15, 1e20, 1e100, 1e300, DBL_MAX, -DBL_MAX, 100.0, 1000.0000000001,
		std::numeric_limits<double>::infinity(), -std::numeric_limits<double>::infinity(),
		std::numeric_limits<double>::quiet_NaN()
	};
	vector<Datapoint *> dps;
	for (size_t i = 0; i < sizeof(values) / sizeof(values[0]); i++)
		dps.push_back(dpFloat("f" + to_string(i), values[i]));
	Rng rng(42);
	for (int i = 0; i < 500; i++)
	{
		double d = (double)(int64_t)rng.next() / (double)(1ULL << (rng.below(60)));
		dps.push_back(dpFloat("r" + to_string(i), d));
	}
	vector<Reading *> in;
	in.push_back(mkReading("floats", dps));
	expectSameEnvelope(in);
	freeReadings(in);
}

TEST(ReadingBinaryCodecEnvelopeTest, Integers)
{
	vector<Datapoint *> dps;
	dps.push_back(dpInt("zero", 0));
	dps.push_back(dpInt("min", LONG_MIN));
	dps.push_back(dpInt("max", LONG_MAX));
	dps.push_back(dpInt("neg", -42));
	vector<Reading *> in;
	in.push_back(mkReading("ints", dps));
	expectSameEnvelope(in);
	freeReadings(in);
}

TEST(ReadingBinaryCodecEnvelopeTest, StringsNamesAndAssetsNeedingEscapes)
{
	// Quotes, backslashes in every position (including first, where the
	// shared escape() logic is deferred to), already escaped quotes,
	// slashes, unicode, control characters and empty strings
	const char *texts[] = {
		"", "plain", "with \"quotes\"", "\"", "\"\"", "a\\b", "\\leading", "trailing\\",
		"\\\"already\\\" escaped", "a\\\\b", "\\\\", "x\\/y", "/slash/", "tab\tnew\nline",
		"\xc3\xa9t\xc3\xa9 \xe2\x82\xac \xf0\x9f\x98\x80", "mixed \\\" and \" and \\\\\"",
		"\\", "a\\", "\\\"", "\"\\", "end\\\\"
	};
	vector<Reading *> in;
	for (size_t i = 0; i < sizeof(texts) / sizeof(texts[0]); i++)
	{
		vector<Datapoint *> dps;
		dps.push_back(dpStr(texts[i], texts[i]));
		dps.push_back(dpStr("value", texts[i]));
		dps.push_back(dpInt(texts[i] + string("#n"), (long)i));
		in.push_back(mkReading(texts[i], dps));
	}
	expectSameEnvelope(in);
	freeReadings(in);
}

TEST(ReadingBinaryCodecEnvelopeTest, Timestamps)
{
	vector<Reading *> in;
	in.push_back(mkReading("epoch", vector<Datapoint *>(1, dpInt("v", 1)), 0, 0, 0, 0));
	in.push_back(mkReading("usec", vector<Datapoint *>(1, dpInt("v", 1)), 1700000000, 999999, 1700000001, 1));
	in.push_back(mkReading("future", vector<Datapoint *>(1, dpInt("v", 1)), 4102444800L, 500000, 4102444800L, 7));
	expectSameEnvelope(in);
	freeReadings(in);
}

TEST(ReadingBinaryCodecEnvelopeTest, RandomReadings)
{
	Rng rng(7);
	const char alphabet[] = "abcXYZ019 _-\"\\/{}[]:,.\t\xc3\xa9";
	vector<Reading *> in;
	for (int r = 0; r < 200; r++)
	{
		vector<Datapoint *> dps;
		size_t n = rng.below(12);
		for (size_t i = 0; i < n; i++)
		{
			string name;
			size_t len = rng.below(8);
			for (size_t k = 0; k < len; k++)
				name += alphabet[rng.below(sizeof(alphabet) - 1)];
			switch (rng.below(4))
			{
			case 0:
				dps.push_back(dpInt(name, (long)rng.next()));
				break;
			case 1:
				dps.push_back(dpFloat(name, (double)(int64_t)rng.next() / 1e6));
				break;
			case 2:
				{
					string text;
					size_t tl = rng.below(20);
					for (size_t k = 0; k < tl; k++)
						text += alphabet[rng.below(sizeof(alphabet) - 1)];
					dps.push_back(dpStr(name, text));
				}
				break;
			default:
				dps.push_back(dpFloatArray(name, vector<double>(rng.below(4), 1.5)));
				break;
			}
		}
		in.push_back(mkReading("asset" + string(1, alphabet[rng.below(sizeof(alphabet) - 1)]), dps,
					1700000000 + (long)rng.below(100000), (long)rng.below(1000000)));
	}
	expectSameEnvelope(in);
	freeReadings(in);
}

TEST(ReadingBinaryCodecEnvelopeTest, AppendFloatJSONMatchesToString)
{
	// The public helper storage plugins use to reproduce the float text of
	// Reading::toJSON(): appends, and equals DatapointValue::toString()
	const double values[] = { 0.0, -0.0, 1.0, -1.0, 1.5, 0.1, 1.0 / 3.0, 1e-10, -1e-11, 5e-11,
		123456789.125, 1e15, 1e20, 1e28, ldexp(1.0, 93), 1e40, 1e88, 1e89, 1e97, 1e98, 1e99,
		1e100, -1e100, 1e300, DBL_MAX, -DBL_MAX, DBL_MIN, 4.9e-324, 9007199254740993.0,
		NAN, -NAN, INFINITY, -INFINITY };
	for (double d : values)
	{
		DatapointValue dv(d);
		string out = "prefix:";
		ASSERT_TRUE(ReadingBinaryCodec::appendFloatJSON(out, d)) << d;
		ASSERT_EQ("prefix:" + dv.toString(), out) << d;
	}
}

TEST(ReadingBinaryCodecEnvelopeTest, FloatFormattingMatchesPrintf)
{
	// toJSONEnvelope formats floats with integer arithmetic rather than
	// snprintf("%.10f"); compare against the original for awkward values
	static bool done = false;	// main.cpp repeats every test 200 times
	if (done)
		return;
	done = true;
	vector<double> values;
	Rng rng(2026);
	// Random bit patterns over the whole finite range
	while (values.size() < 6000)
	{
		uint64_t bits = rng.next();
		double d;
		memcpy(&d, &bits, 8);
		if (std::isfinite(d))
			values.push_back(d);
	}
	// Random values at every binary exponent from subnormal to 2^100
	for (int e = -1074; e <= 100; e++)
	{
		double m = 1.0 + (double)(rng.next() >> 12) / 4503599627370496.0;
		values.push_back(ldexp(m, e));
		values.push_back(-ldexp(m, e));
	}
	// Exact ties at the 10th decimal: odd multiples of 2^-11 (x * 10^10 ends in .5)
	for (int i = 0; i < 2000; i++)
	{
		double d = ldexp((double)((rng.next() % 100000000ULL) | 1ULL), -11);
		values.push_back(d);
		values.push_back(-d);
	}
	// Around the 2^93 fast path limit and other edges
	const double edges[] = { ldexp(1.0, 93), nextafter(ldexp(1.0, 93), 0.0), ldexp(1.0, 92),
		0.00000000005, 0.00000000015, 0.99999999995, 9.99999999995, 4.9e-324, -4.9e-324,
		0.0, -0.0, 1e-10, -1e-10, 5e-11, -5e-11, 1e28, 9007199254740993.0 };
	for (double d : edges)
		values.push_back(d);

	const size_t perReading = 500;
	vector<Reading *> in;
	for (size_t start = 0; start < values.size(); start += perReading)
	{
		vector<Datapoint *> dps;
		for (size_t i = start; i < values.size() && i < start + perReading; i++)
			dps.push_back(dpFloat("v" + to_string(i), values[i]));
		in.push_back(mkReading("floats", dps));
	}
	string fast;
	ReadingBinaryCodec::toJSONEnvelope(in, fast);
	string reference = referenceEnvelope(in);
	if (reference != fast)
	{
		// Point at the first differing value to make a failure readable
		size_t i = 0;
		while (i < fast.size() && i < reference.size() && fast[i] == reference[i])
			i++;
		size_t from = i > 60 ? i - 60 : 0;
		FAIL() << "first difference at byte " << i << "\nexpected: " << reference.substr(from, 120)
			<< "\nactual:   " << fast.substr(from, 120);
	}
	freeReadings(in);
}
