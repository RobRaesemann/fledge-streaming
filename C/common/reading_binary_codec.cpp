/*
 * Fledge binary encoding of batches of readings.
 *
 * Copyright (c) 2026 Dianomic Systems
 *
 * Released under the Apache 2.0 Licence
 *
 * The wire format is documented in reading_binary_codec.h
 */
#include <reading_binary_codec.h>
#include <string_utils.h>
#include <stdio.h>
#include <endian.h>
#include <stdint.h>
#include <string.h>
#include <limits.h>
#include <memory>
#include <stdexcept>

using namespace std;

namespace {

const unsigned char	MAGIC[4] = { 'F', 'R', 'D', 'B' };

// Largest absolute value of timestamp seconds carried. gmtime_r() only
// fails when the year overflows an int (about 6.7e16 seconds), so every
// value in this range can be formatted by Reading::toJSON()
const int64_t		MAX_TS_SECONDS = ((int64_t)1) << 55;

// Smallest possible encodings, used to validate counts before allocating
const size_t		MIN_RECORD_SIZE = 4 + 4 + 32 + 4;	// recLen, assetLen, timestamps, dpCount
const size_t		MIN_DATAPOINT_SIZE = 4 + 1 + 4;		// nameLen, tag, smallest value

#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#define CODEC_HOST_IS_LE	1
#else
#define CODEC_HOST_IS_LE	0
#endif

/* ------------------------------------------------------------------ *
 * Encoder
 * ------------------------------------------------------------------ */

/**
 * Append only writer on top of a std::string. The string is grown
 * geometrically and written to through a raw pointer, which avoids the
 * per field cost of string::append; finish() trims it to the real size.
 */
class Writer {
	public:
		Writer(string& out) : m_out(out), m_pos(0)
		{
			m_out.clear();
		}

		inline char *claim(size_t n)
		{
			if (n > m_out.size() - m_pos)
			{
				grow(n);
			}
			char *rval = &m_out[m_pos];
			m_pos += n;
			return rval;
		}

		inline void u8(uint8_t v)
		{
			*claim(1) = (char)v;
		}

		inline void u32(uint32_t v)
		{
			v = htole32(v);
			memcpy(claim(4), &v, 4);
		}

		inline void u64(uint64_t v)
		{
			v = htole64(v);
			memcpy(claim(8), &v, 8);
		}

		inline void f64(double d)
		{
			uint64_t v;
			memcpy(&v, &d, 8);
			u64(v);
		}

		inline void bytes(const void *src, size_t n)
		{
			if (n)
			{
				memcpy(claim(n), src, n);
			}
		}

		/**
		 * Write a 32 bit length, refusing values that do not fit
		 */
		inline void len32(size_t n, const char *what)
		{
			if (n > 0xffffffffULL)
			{
				throw length_error(string("ReadingBinaryCodec: ") + what + " is too large to encode");
			}
			u32((uint32_t)n);
		}

		void doubles(const vector<double>& v)
		{
			if (v.empty())
			{
				return;
			}
#if CODEC_HOST_IS_LE
			bytes(v.data(), v.size() * 8);
#else
			for (size_t i = 0; i < v.size(); i++)
			{
				f64(v[i]);
			}
#endif
		}

		void patch32(size_t offset, uint32_t v)
		{
			v = htole32(v);
			memcpy(&m_out[offset], &v, 4);
		}

		void reserve(size_t n)
		{
			if (n > m_out.size())
			{
				m_out.resize(n);
			}
		}

		size_t pos() const
		{
			return m_pos;
		}

		void finish()
		{
			m_out.resize(m_pos);
		}

	private:
		void grow(size_t n)
		{
			size_t wanted = m_pos + n;
			size_t size = m_out.size() * 2;
			if (size < 256)
			{
				size = 256;
			}
			if (size < wanted)
			{
				size = wanted;
			}
			m_out.resize(size);
		}

		string&		m_out;
		size_t		m_pos;
};

void encodeDatapoints(Writer& w, vector<Datapoint *> *dps, int depth);

void encodeDatapoint(Writer& w, Datapoint *dp, int depth)
{
	if (!dp)
	{
		throw runtime_error("ReadingBinaryCodec: NULL datapoint");
	}
	// getName() returns a copy; names are short so this stays within
	// the small string buffer for typical data
	const string name = dp->getName();
	w.len32(name.size(), "datapoint name");
	w.bytes(name.data(), name.size());

	DatapointValue& value = dp->getData();
	switch (value.getType())
	{
	case DatapointValue::T_STRING:
		{
			// The public API only hands out a copy of the string
			const string str = value.toStringValue();
			w.u8(ReadingBinaryCodec::TAG_STRING);
			w.len32(str.size(), "string datapoint");
			w.bytes(str.data(), str.size());
		}
		break;
	case DatapointValue::T_INTEGER:
		w.u8(ReadingBinaryCodec::TAG_INTEGER);
		w.u64((uint64_t)(int64_t)value.toInt());
		break;
	case DatapointValue::T_FLOAT:
		w.u8(ReadingBinaryCodec::TAG_FLOAT);
		w.f64(value.toDouble());
		break;
	case DatapointValue::T_FLOAT_ARRAY:
		{
			vector<double> *arr = value.getDpArr();
			w.u8(ReadingBinaryCodec::TAG_FLOAT_ARRAY);
			w.len32(arr ? arr->size() : 0, "float array");
			if (arr)
			{
				w.doubles(*arr);
			}
		}
		break;
	case DatapointValue::T_DP_DICT:
	case DatapointValue::T_DP_LIST:
		if (depth >= ReadingBinaryCodec::MAX_NESTING_DEPTH)
		{
			throw runtime_error("ReadingBinaryCodec: datapoints are nested too deeply to encode");
		}
		w.u8(value.getType() == DatapointValue::T_DP_DICT
				? ReadingBinaryCodec::TAG_DP_DICT : ReadingBinaryCodec::TAG_DP_LIST);
		encodeDatapoints(w, value.getDpVec(), depth + 1);
		break;
	case DatapointValue::T_IMAGE:
		{
			DPImage *image = value.getImage();
			if (!image)
			{
				throw runtime_error("ReadingBinaryCodec: NULL image");
			}
			int width = image->getWidth(), height = image->getHeight(), depthBits = image->getDepth();
			int64_t area = (int64_t)width * height;
			int64_t bpp = depthBits / 8;
			if (width < 0 || height < 0 || depthBits < 0 || area > INT_MAX
					|| (bpp != 0 && area > INT_MAX / bpp))
			{
				throw runtime_error("ReadingBinaryCodec: image geometry cannot be encoded");
			}
			size_t nBytes = (size_t)(area * bpp);
			if (nBytes && !image->getData())
			{
				throw runtime_error("ReadingBinaryCodec: image has no pixel data");
			}
			w.u8(ReadingBinaryCodec::TAG_IMAGE);
			w.u32((uint32_t)width);
			w.u32((uint32_t)height);
			w.u32((uint32_t)depthBits);
			w.u32((uint32_t)nBytes);
			w.bytes(image->getData(), nBytes);
		}
		break;
	case DatapointValue::T_DATABUFFER:
		{
			DataBuffer *buffer = value.getDataBuffer();
			if (!buffer)
			{
				throw runtime_error("ReadingBinaryCodec: NULL data buffer");
			}
			uint64_t itemSize = buffer->getItemSize(), count = buffer->getItemCount();
			if (itemSize != 0 && count > ((uint64_t)SIZE_MAX) / itemSize)
			{
				throw length_error("ReadingBinaryCodec: data buffer is too large to encode");
			}
			size_t nBytes = (size_t)(itemSize * count);
			if (nBytes && !buffer->getData())
			{
				throw runtime_error("ReadingBinaryCodec: data buffer has no data");
			}
			w.u8(ReadingBinaryCodec::TAG_DATABUFFER);
			w.u64(itemSize);
			w.u64(count);
			w.bytes(buffer->getData(), nBytes);
		}
		break;
	case DatapointValue::T_2D_FLOAT_ARRAY:
		{
			vector<vector<double> *> *rows = value.getDp2DArr();
			w.u8(ReadingBinaryCodec::TAG_2D_FLOAT_ARRAY);
			w.len32(rows ? rows->size() : 0, "2D float array");
			if (rows)
			{
				for (size_t i = 0; i < rows->size(); i++)
				{
					vector<double> *row = (*rows)[i];
					w.len32(row ? row->size() : 0, "2D float array row");
					if (row)
					{
						w.doubles(*row);
					}
				}
			}
		}
		break;
	default:
		throw runtime_error("ReadingBinaryCodec: datapoint type cannot be encoded");
	}
}

void encodeDatapoints(Writer& w, vector<Datapoint *> *dps, int depth)
{
	if (!dps)
	{
		w.u32(0);
		return;
	}
	w.len32(dps->size(), "datapoint count");
	for (size_t i = 0; i < dps->size(); i++)
	{
		encodeDatapoint(w, (*dps)[i], depth);
	}
}

void encodeTimestamp(Writer& w, const struct timeval& tv)
{
	int64_t sec = (int64_t)tv.tv_sec;
	if (sec > MAX_TS_SECONDS || sec < -MAX_TS_SECONDS)
	{
		throw runtime_error("ReadingBinaryCodec: timestamp is out of range");
	}
	w.u64((uint64_t)sec);
	w.u64((uint64_t)(int64_t)tv.tv_usec);
}

/* ------------------------------------------------------------------ *
 * Decoder
 * ------------------------------------------------------------------ */

/**
 * Bounds checked read cursor over a window of the message. Nothing is
 * read or skipped without first comparing against the bytes that remain.
 */
struct Cursor {
	const unsigned char	*p;
	const unsigned char	*end;
	const char		*err;

	Cursor(const unsigned char *start, size_t len) : p(start), end(start + len), err(NULL)
	{
	}

	inline size_t remaining() const
	{
		return (size_t)(end - p);
	}

	inline bool fail(const char *reason)
	{
		if (!err)
		{
			err = reason;
		}
		return false;
	}

	inline bool u8(uint8_t& v)
	{
		if (remaining() < 1)
			return fail("truncated record or record length too short");
		v = *p++;
		return true;
	}

	inline bool u32(uint32_t& v)
	{
		if (remaining() < 4)
			return fail("truncated record or record length too short");
		memcpy(&v, p, 4);
		v = le32toh(v);
		p += 4;
		return true;
	}

	inline bool u64(uint64_t& v)
	{
		if (remaining() < 8)
			return fail("truncated record or record length too short");
		memcpy(&v, p, 8);
		v = le64toh(v);
		p += 8;
		return true;
	}

	/**
	 * Read n doubles into a vector. The caller has validated n against
	 * the remaining bytes.
	 */
	void doubles(vector<double>& v, size_t n)
	{
		v.resize(n);
		if (n == 0)
		{
			return;
		}
#if CODEC_HOST_IS_LE
		memcpy(v.data(), p, n * 8);
#else
		for (size_t i = 0; i < n; i++)
		{
			uint64_t raw;
			memcpy(&raw, p + i * 8, 8);
			raw = le64toh(raw);
			memcpy(&v[i], &raw, 8);
		}
#endif
		p += n * 8;
	}
};

/**
 * Reading built directly from decoded fields. Deriving from Reading gives
 * access to the protected default constructor and members, which avoids a
 * gettimeofday() call and a copy of the datapoint vector per reading.
 */
class DecodedReading : public Reading {
	public:
		DecodedReading(const char *asset, size_t assetLen,
				const struct timeval& userTs, const struct timeval& ts)
		{
			m_asset.assign(asset, assetLen);
			m_id = 0;
			m_has_id = false;
			m_userTimestamp = userTs;
			m_timestamp = ts;
		}
};

bool decodeTimestamp(Cursor& c, struct timeval& tv)
{
	uint64_t rawSec, rawUsec;
	if (!c.u64(rawSec) || !c.u64(rawUsec))
	{
		return false;
	}
	int64_t sec = (int64_t)rawSec, usec = (int64_t)rawUsec;
	if (sec > MAX_TS_SECONDS || sec < -MAX_TS_SECONDS)
	{
		return c.fail("timestamp out of range");
	}
	tv.tv_sec = (time_t)sec;
	tv.tv_usec = (suseconds_t)usec;
	// Only relevant where time_t or suseconds_t are narrower than 64 bits
	if ((int64_t)tv.tv_sec != sec || (int64_t)tv.tv_usec != usec)
	{
		return c.fail("timestamp out of range");
	}
	return true;
}

bool decodeDatapoints(Cursor& c, vector<Datapoint *>& into, int depth);

/**
 * Decode one datapoint.
 *
 * Containers (arrays, dicts, lists) are created empty, wrapped in their
 * Datapoint and then filled in place: the Datapoint constructor deep
 * copies its value, so filling first would copy every nested level again.
 *
 * @return	The new datapoint or NULL with c.err set
 */
Datapoint *decodeDatapoint(Cursor& c, int depth)
{
	uint32_t nameLen;
	if (!c.u32(nameLen))
	{
		return NULL;
	}
	if (nameLen > c.remaining())
	{
		c.fail("datapoint name length exceeds record");
		return NULL;
	}
	const string name((const char *)c.p, nameLen);
	c.p += nameLen;

	uint8_t tag;
	if (!c.u8(tag))
	{
		return NULL;
	}
	switch (tag)
	{
	case ReadingBinaryCodec::TAG_STRING:
		{
			uint32_t len;
			if (!c.u32(len))
			{
				return NULL;
			}
			if (len > c.remaining())
			{
				c.fail("string length exceeds record");
				return NULL;
			}
			const string str((const char *)c.p, len);
			c.p += len;
			DatapointValue value(str);
			return new Datapoint(name, value);
		}
	case ReadingBinaryCodec::TAG_INTEGER:
		{
			uint64_t raw;
			if (!c.u64(raw))
			{
				return NULL;
			}
			long l = (long)(int64_t)raw;
			if ((int64_t)l != (int64_t)raw)
			{
				c.fail("integer out of range");
				return NULL;
			}
			DatapointValue value(l);
			return new Datapoint(name, value);
		}
	case ReadingBinaryCodec::TAG_FLOAT:
		{
			uint64_t raw;
			if (!c.u64(raw))
			{
				return NULL;
			}
			double d;
			memcpy(&d, &raw, 8);
			DatapointValue value(d);
			return new Datapoint(name, value);
		}
	case ReadingBinaryCodec::TAG_FLOAT_ARRAY:
		{
			uint32_t n;
			if (!c.u32(n))
			{
				return NULL;
			}
			if (n > c.remaining() / 8)
			{
				c.fail("float array length exceeds record");
				return NULL;
			}
			const vector<double> empty;
			DatapointValue value(empty);
			unique_ptr<Datapoint> dp(new Datapoint(name, value));
			c.doubles(*(dp->getData().getDpArr()), n);
			return dp.release();
		}
	case ReadingBinaryCodec::TAG_DP_DICT:
	case ReadingBinaryCodec::TAG_DP_LIST:
		{
			if (depth >= ReadingBinaryCodec::MAX_NESTING_DEPTH)
			{
				c.fail("datapoints nested too deeply");
				return NULL;
			}
			vector<Datapoint *> *children = new vector<Datapoint *>();
			// The value takes ownership of the vector
			DatapointValue value(children, tag == ReadingBinaryCodec::TAG_DP_DICT);
			unique_ptr<Datapoint> dp(new Datapoint(name, value));
			if (!decodeDatapoints(c, *(dp->getData().getDpVec()), depth + 1))
			{
				return NULL;
			}
			return dp.release();
		}
	case ReadingBinaryCodec::TAG_IMAGE:
		{
			uint32_t rawWidth, rawHeight, rawDepth, nBytes;
			if (!c.u32(rawWidth) || !c.u32(rawHeight) || !c.u32(rawDepth) || !c.u32(nBytes))
			{
				return NULL;
			}
			int32_t width = (int32_t)rawWidth, height = (int32_t)rawHeight, depthBits = (int32_t)rawDepth;
			if (width < 0 || height < 0 || depthBits < 0)
			{
				c.fail("invalid image geometry");
				return NULL;
			}
			// Mirror the int arithmetic of DPImage without overflowing
			int64_t area = (int64_t)width * height;
			int64_t bpp = depthBits / 8;
			if (area > INT_MAX || (bpp != 0 && area > INT_MAX / bpp))
			{
				c.fail("invalid image geometry");
				return NULL;
			}
			if ((uint64_t)(area * bpp) != (uint64_t)nBytes)
			{
				c.fail("image size does not match its geometry");
				return NULL;
			}
			if (nBytes > c.remaining())
			{
				c.fail("image size exceeds record");
				return NULL;
			}
			// The value takes ownership of the image
			DatapointValue value(new DPImage(width, height, depthBits, (void *)c.p));
			c.p += nBytes;
			return new Datapoint(name, value);
		}
	case ReadingBinaryCodec::TAG_DATABUFFER:
		{
			uint64_t itemSize, count;
			if (!c.u64(itemSize) || !c.u64(count))
			{
				return NULL;
			}
			uint64_t remaining = c.remaining();
			if (itemSize != 0 && count > remaining / itemSize)
			{
				c.fail("data buffer size exceeds record");
				return NULL;
			}
			if (itemSize == 0 && count > remaining)
			{
				// No bytes back these items, do not let the count be arbitrary
				c.fail("data buffer size exceeds record");
				return NULL;
			}
			size_t nBytes = (size_t)(itemSize * count);
			DataBuffer *buffer = new DataBuffer((size_t)itemSize, (size_t)count);
			// The value takes ownership of the buffer
			DatapointValue value(buffer);
			if (nBytes)
			{
				memcpy(buffer->getData(), c.p, nBytes);
			}
			c.p += nBytes;
			return new Datapoint(name, value);
		}
	case ReadingBinaryCodec::TAG_2D_FLOAT_ARRAY:
		{
			uint32_t nRows;
			if (!c.u32(nRows))
			{
				return NULL;
			}
			if (nRows > c.remaining() / 4)
			{
				c.fail("2D float array row count exceeds record");
				return NULL;
			}
			const vector<vector<double> *> empty;
			DatapointValue value(empty);
			unique_ptr<Datapoint> dp(new Datapoint(name, value));
			vector<vector<double> *> *rows = dp->getData().getDp2DArr();
			rows->reserve(nRows);
			for (uint32_t i = 0; i < nRows; i++)
			{
				uint32_t n;
				if (!c.u32(n))
				{
					return NULL;
				}
				if (n > c.remaining() / 8)
				{
					c.fail("2D float array row length exceeds record");
					return NULL;
				}
				unique_ptr<vector<double> > row(new vector<double>());
				c.doubles(*row, n);
				rows->push_back(row.get());	// Cannot throw, space was reserved
				row.release();
			}
			return dp.release();
		}
	default:
		c.fail("unknown datapoint type tag");
		return NULL;
	}
}

/**
 * Decode a counted sequence of datapoints, appending them to `into`.
 * On failure the datapoints already appended remain owned by `into`.
 */
bool decodeDatapoints(Cursor& c, vector<Datapoint *>& into, int depth)
{
	uint32_t count;
	if (!c.u32(count))
	{
		return false;
	}
	if (count > c.remaining() / MIN_DATAPOINT_SIZE)
	{
		return c.fail("datapoint count exceeds record");
	}
	into.reserve(into.size() + count);
	for (uint32_t i = 0; i < count; i++)
	{
		Datapoint *dp = decodeDatapoint(c, depth);
		if (!dp)
		{
			return false;
		}
		into.push_back(dp);	// Cannot throw, space was reserved
	}
	return true;
}

/**
 * Decode the body of one record, which must fill the cursor exactly.
 *
 * @return	The new reading or NULL with c.err set
 */
Reading *decodeRecord(Cursor& c)
{
	uint32_t assetLen;
	if (!c.u32(assetLen))
	{
		return NULL;
	}
	if (assetLen > c.remaining())
	{
		c.fail("asset code length exceeds record");
		return NULL;
	}
	const char *asset = (const char *)c.p;
	c.p += assetLen;

	struct timeval userTs, ts;
	if (!decodeTimestamp(c, userTs) || !decodeTimestamp(c, ts))
	{
		return NULL;
	}
	unique_ptr<Reading> reading(new DecodedReading(asset, assetLen, userTs, ts));
	if (!decodeDatapoints(c, reading->getReadingData(), 0))
	{
		return NULL;
	}
	if (c.p != c.end)
	{
		c.fail("record length mismatch: record is longer than its content");
		return NULL;
	}
	return reading.release();
}

/**
 * Owns the readings decoded so far until the whole message is accepted
 */
struct DecodedBatch {
	vector<Reading *>	readings;

	~DecodedBatch()
	{
		for (size_t i = 0; i < readings.size(); i++)
		{
			delete readings[i];
		}
	}
};

bool decodeMessage(const unsigned char *data, size_t length, vector<Reading *>& out, string& error)
{
	if (!data || length < (size_t)ReadingBinaryCodec::HEADER_SIZE)
	{
		error = "message is shorter than the header";
		return false;
	}
	if (memcmp(data, MAGIC, sizeof(MAGIC)) != 0)
	{
		error = "bad magic";
		return false;
	}
	if (data[4] != ReadingBinaryCodec::VERSION)
	{
		error = "unsupported version " + to_string((unsigned int)data[4]);
		return false;
	}
	if (data[5] != 0 || data[6] != 0 || data[7] != 0)
	{
		error = "unsupported flags";
		return false;
	}
	uint32_t count;
	memcpy(&count, data + 8, 4);
	count = le32toh(count);

	const unsigned char *p = data + ReadingBinaryCodec::HEADER_SIZE;
	const unsigned char *end = data + length;
	if (count > (size_t)(end - p) / MIN_RECORD_SIZE)
	{
		error = "reading count exceeds message size";
		return false;
	}

	DecodedBatch batch;
	batch.readings.reserve(count);
	// Reserve now so that handing over the readings at the end cannot fail
	out.reserve(out.size() + count);

	for (uint32_t i = 0; i < count; i++)
	{
		const char *reason = NULL;
		if ((size_t)(end - p) < 4)
		{
			reason = "truncated message: missing record";
		}
		else
		{
			uint32_t recLen;
			memcpy(&recLen, p, 4);
			recLen = le32toh(recLen);
			p += 4;
			if (recLen > (size_t)(end - p))
			{
				reason = "record length exceeds message size";
			}
			else
			{
				Cursor c(p, recLen);
				Reading *reading = decodeRecord(c);
				if (reading)
				{
					batch.readings.push_back(reading);	// Cannot throw
					p += recLen;
				}
				else
				{
					reason = c.err ? c.err : "invalid record";
				}
			}
		}
		if (reason)
		{
			error = string(reason) + " (reading " + to_string(i) + ")";
			return false;
		}
	}
	if (p != end)
	{
		error = "trailing bytes after the last reading";
		return false;
	}
	out.insert(out.end(), batch.readings.begin(), batch.readings.end());
	batch.readings.clear();
	return true;
}

/* ------------------------------------------------------------------ *
 * JSON envelope writer
 * ------------------------------------------------------------------ */

/**
 * Append `s` escaped exactly as escape() in string_utils.cpp (and the
 * identical Reading::escape / DatapointValue::escape) would. The caller
 * guarantees `s` does not start with a backslash: for such strings that
 * shared logic reads the byte before the string, so the caller defers to
 * the original code instead.
 */
void appendEscaped(string& out, const string& s)
{
	if (s.find_first_of("\"\\") == string::npos)
	{
		out.append(s);
	}
	else
	{
		out.append(escape(s));
	}
}

inline bool startsWithBackslash(const string& s)
{
	return !s.empty() && s[0] == '\\';
}

/**
 * Format a finite double exactly as printf("%.10f") does with the default
 * round to nearest, ties to even mode, using integer arithmetic instead of
 * the (slow) general printf machinery.
 *
 * The value is m * 2^e exactly, so value * 10^10 = m * 10^10 * 2^e is
 * computed in 128 bits and rounded to an integer, ties to even, which is
 * what glibc does for %f. Values of 2^93 or more, NaN and infinity are not
 * handled and return 0 so the caller falls back to snprintf.
 *
 * @param d	The value
 * @param buf	At least 64 bytes; receives the text, NUL terminated
 * @return	The length of the text, 0 if not handled
 */
size_t formatFixed10(double d, char *buf)
{
	uint64_t bits;
	memcpy(&bits, &d, 8);
	bool negative = (bits >> 63) != 0;
	int biased = (int)((bits >> 52) & 0x7ff);
	uint64_t mantissa = bits & ((1ULL << 52) - 1);
	if (biased == 0x7ff)
	{
		return 0;			// NaN or infinity
	}
	if (biased == 0)
	{
		biased = 1;			// subnormal
	}
	else
	{
		mantissa |= 1ULL << 52;
	}
	int e = biased - 1075;			// d = mantissa * 2^e
	const uint64_t SCALE = 10000000000ULL;	// 10^10 < 2^34
	typedef unsigned __int128 u128;
	u128 q;
	if (e >= 0)
	{
		if (e > 40)
		{
			return 0;		// mantissa * 10^10 * 2^e would not fit in 128 bits
		}
		q = ((u128)mantissa * SCALE) << e;
	}
	else
	{
		int k = -e;
		u128 p = (u128)mantissa * SCALE;	// < 2^87
		if (k >= 120)
		{
			q = 0;			// p < 2^87 <= half of 2^k: rounds to zero
		}
		else
		{
			q = p >> k;
			u128 rem = p & ((((u128)1) << k) - 1);
			u128 half = ((u128)1) << (k - 1);
			if (rem > half || (rem == half && (q & 1)))
			{
				q++;
			}
		}
	}
	uint64_t frac = (uint64_t)(q % SCALE);
	u128 ip = q / SCALE;

	char digits[48];
	int nd = 0;
	do {
		digits[nd++] = (char)('0' + (int)(ip % 10));
		ip /= 10;
	} while (ip != 0);

	size_t len = 0;
	if (negative)
	{
		buf[len++] = '-';
	}
	while (nd > 0)
	{
		buf[len++] = digits[--nd];
	}
	buf[len++] = '.';
	for (int i = 9; i >= 0; i--)
	{
		buf[len + (size_t)i] = (char)('0' + (int)(frac % 10));
		frac /= 10;
	}
	len += 10;
	buf[len] = 0;
	return len;
}

/**
 * Append a float exactly as DatapointValue::toString() formats T_FLOAT:
 * "%.10f" into a 100 byte buffer, then trailing zeros removed, keeping
 * one zero after the point.
 *
 * @return	false if the value hits a case that the original handles
 *		with undefined behaviour (cannot happen for real values)
 */
bool appendFloat(string& out, double d)
{
	char tmp[100];
	size_t len = formatFixed10(d, tmp);
	if (len == 0)
	{
		snprintf(tmp, sizeof(tmp), "%.10f", d);
		len = strlen(tmp);
	}
	if (len == 0)
	{
		return false;
	}
	if (tmp[len - 1] == '0')
	{
		size_t k = len;
		while (k > 0 && tmp[k - 1] == '0')
		{
			k--;
		}
		if (k == 0)
		{
			return false;
		}
		len = k;
		out.append(tmp, len);
		if (tmp[len - 1] == '.')
		{
			out.push_back('0');
		}
		return true;
	}
	out.append(tmp, len);
	return true;
}

/**
 * Append one datapoint as Datapoint::toJSONProperty() would
 */
void appendDatapoint(string& out, Datapoint *dp)
{
	const string name = dp->getName();
	if (startsWithBackslash(name))
	{
		out.append(dp->toJSONProperty());
		return;
	}
	out.push_back('"');
	appendEscaped(out, name);
	out.append("\":");

	DatapointValue& value = dp->getData();
	switch (value.getType())
	{
	case DatapointValue::T_INTEGER:
		{
			char tmp[32];
			int n = snprintf(tmp, sizeof(tmp), "%ld", value.toInt());
			out.append(tmp, (size_t)n);
		}
		break;
	case DatapointValue::T_FLOAT:
		{
			size_t mark = out.size();
			if (!appendFloat(out, value.toDouble()))
			{
				out.resize(mark);
				out.append(value.toString());
			}
		}
		break;
	case DatapointValue::T_STRING:
		{
			const string str = value.toStringValue();
			if (startsWithBackslash(str))
			{
				out.append(value.toString());
			}
			else
			{
				out.push_back('"');
				appendEscaped(out, str);
				out.push_back('"');
			}
		}
		break;
	default:
		out.append(value.toString());
		break;
	}
}

/**
 * Append one reading as Reading::toJSON() would
 */
void appendReadingJSON(string& out, Reading *reading)
{
	const string& asset = reading->getAssetName();
	if (startsWithBackslash(asset))
	{
		out.append(reading->toJSON());
		return;
	}
	out.append("{\"asset_code\":\"");
	appendEscaped(out, asset);
	out.append("\",\"user_ts\":\"");
	out.append(reading->getAssetDateUserTime(Reading::FMT_DEFAULT));
	out.append("+00:00\",\"ts\":\"");
	out.append(reading->getAssetDateTime(Reading::FMT_DEFAULT));
	out.append("+00:00\",\"reading\":{");
	vector<Datapoint *>& dps = reading->getReadingData();
	for (size_t i = 0; i < dps.size(); i++)
	{
		if (i)
		{
			out.push_back(',');
		}
		appendDatapoint(out, dps[i]);
	}
	out.append("}}");
}

} // namespace

/**
 * Build the JSON readings envelope, see the header for the contract
 */
void ReadingBinaryCodec::toJSONEnvelope(const vector<Reading *>& readings, string& out)
{
	out.clear();
	out.append("{ \"readings\" : [ ");
	for (size_t i = 0; i < readings.size(); i++)
	{
		if (i)
		{
			out.append(", ");
		}
		appendReadingJSON(out, readings[i]);
	}
	out.append(" ] }");
}

/**
 * Append a float as Reading::toJSON() formats it, see the header
 */
bool ReadingBinaryCodec::appendFloatJSON(string& out, double d)
{
	size_t mark = out.size();
	if (!appendFloat(out, d))
	{
		out.resize(mark);
		return false;
	}
	return true;
}

/**
 * Encode a batch of readings, see the header for the contract
 */
size_t ReadingBinaryCodec::encode(const vector<Reading *>& readings, string& out)
{
	Writer w(out);
	try {
		w.reserve(HEADER_SIZE + readings.size() * 64);
		w.bytes(MAGIC, sizeof(MAGIC));
		w.u8(VERSION);
		w.u8(0);	// flags
		w.u8(0);	// reserved
		w.u8(0);
		w.len32(readings.size(), "reading count");

		for (size_t i = 0; i < readings.size(); i++)
		{
			Reading *reading = readings[i];
			if (!reading)
			{
				throw runtime_error("ReadingBinaryCodec: NULL reading");
			}
			size_t lenOffset = w.pos();
			w.u32(0);	// Record length, patched below
			size_t start = w.pos();

			const string& asset = reading->getAssetName();
			w.len32(asset.size(), "asset code");
			w.bytes(asset.data(), asset.size());

			struct timeval tv;
			reading->getUserTimestamp(&tv);
			encodeTimestamp(w, tv);
			reading->getTimestamp(&tv);
			encodeTimestamp(w, tv);

			encodeDatapoints(w, &reading->getReadingData(), 0);

			size_t recLen = w.pos() - start;
			if (recLen > 0xffffffffULL)
			{
				throw length_error("ReadingBinaryCodec: reading is too large to encode");
			}
			w.patch32(lenOffset, (uint32_t)recLen);

			if (i == 0 && readings.size() > 1)
			{
				// Readings in a batch tend to be alike: size the
				// buffer once from the first one
				size_t estimate = (recLen + 4) + (recLen + 4) / 8;
				if (estimate < ((size_t)1 << 30) / readings.size())
				{
					w.reserve(HEADER_SIZE + estimate * readings.size());
				}
			}
		}
		w.finish();
	} catch (...) {
		out.clear();
		throw;
	}
	return out.size();
}

/**
 * Decode a batch of readings, see the header for the contract
 */
bool ReadingBinaryCodec::decode(const char *data, size_t length, vector<Reading *>& out, string& error)
{
	try {
		return decodeMessage((const unsigned char *)data, length, out, error);
	} catch (const bad_alloc&) {
		error = "out of memory decoding readings";
	} catch (const exception& e) {
		error = string("failed to decode readings: ") + e.what();
	} catch (...) {
		error = "failed to decode readings";
	}
	return false;
}
