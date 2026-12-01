#ifndef _READING_BINARY_CODEC_H
#define _READING_BINARY_CODEC_H
/*
 * Fledge binary encoding of batches of readings.
 *
 * Copyright (c) 2026 Dianomic Systems
 *
 * Released under the Apache 2.0 Licence
 *
 * WIRE FORMAT, VERSION 1
 * ======================
 *
 * A message is one batch of readings: a fixed header followed by one
 * length prefixed record per reading. All integers are little-endian and
 * fixed width, there is no padding or alignment. Floating point values are
 * the raw 8 bytes of an IEEE-754 double (little-endian), so NaN payloads,
 * infinities and -0.0 survive unchanged.
 *
 *   message   := header record*
 *
 *   header    := magic     4 bytes  'F' 'R' 'D' 'B'
 *                version   u8       1
 *                flags     u8       must be 0 in version 1
 *                reserved  u16      must be 0 in version 1
 *                count     u32      number of records that follow
 *                                   (12 bytes in total)
 *
 *   record    := recLen    u32      bytes of this record AFTER this field
 *                assetLen  u32
 *                asset     assetLen bytes (no terminator, any bytes)
 *                userSec   i64      user timestamp, seconds since the epoch
 *                userUsec  i64      user timestamp, microseconds
 *                tsSec     i64      system timestamp, seconds since the epoch
 *                tsUsec    i64      system timestamp, microseconds
 *                dpCount   u32
 *                datapoint * dpCount
 *
 *   datapoint := nameLen   u32
 *                name      nameLen bytes
 *                tag       u8       one of the TAG_ values below
 *                value                (layout depends on the tag)
 *
 *   value     := TAG_STRING       (1)  len u32, bytes
 *                TAG_INTEGER      (2)  i64
 *                TAG_FLOAT        (3)  f64
 *                TAG_FLOAT_ARRAY  (4)  n u32, n * f64
 *                TAG_DP_DICT      (5)  n u32, n * datapoint
 *                TAG_DP_LIST      (6)  n u32, n * datapoint (the names are
 *                                      carried although toJSON ignores them)
 *                TAG_IMAGE        (7)  width i32, height i32, depth i32,
 *                                      byteLen u32, bytes. byteLen must equal
 *                                      width * height * (depth / 8)
 *                TAG_DATABUFFER   (8)  itemSize u64, itemCount u64,
 *                                      itemSize * itemCount bytes
 *                TAG_2D_FLOAT_ARRAY (9) rows u32, rows * (n u32, n * f64)
 *
 * The wire tags are part of the format and are deliberately independent of
 * the numeric values of the DatapointValue::DatapointTag enum.
 *
 * Why fixed width rather than varints: a reading is dominated by its names
 * and 8 byte values, so varints would save roughly 3 bytes per datapoint
 * while adding a branch per field, a second (non canonical) way to spell
 * every number that a strict decoder must reject, and a variable sized
 * record prefix that could not be back patched in one pass. Fixed fields
 * are a memcpy each and can be bounds checked with one comparison.
 *
 * Framing rules enforced by the decoder
 * -------------------------------------
 *  - The header count must equal the number of records and the records must
 *    account for every byte of the body: trailing bytes are an error.
 *  - Each record is parsed inside its own [start, start + recLen) window and
 *    must consume that window exactly.
 *  - Every length and count is validated against the bytes that remain in
 *    the current record BEFORE anything is allocated, so a hostile length
 *    cannot cause a large allocation.
 *  - Dict/list nesting is limited to MAX_NESTING_DEPTH levels.
 *  - Timestamp seconds must be within +/- 2^55 (far beyond any real date)
 *    so that the decoded Reading can always be formatted by toJSON().
 *  - Image dimensions must be non-negative and width * height * (depth / 8)
 *    must fit in an int, as DPImage computes its size that way.
 *
 * There is no limit on the number of readings in a batch nor on the size of
 * a reading other than the 32 bit length fields: a record, string or name
 * must be smaller than 4 GiB. An empty batch (count 0) is valid.
 *
 * What is NOT carried: the reading id (Reading::getId/hasId). It does not
 * appear in Reading::toJSON() and is assigned by the storage layer.
 */
#include <reading.h>
#include <string>
#include <vector>
#include <cstddef>

#define READINGS_BINARY_CONTENT_TYPE "application/x-fledge-readings"

class ReadingBinaryCodec {
	public:
		enum {
			VERSION = 1,			// Wire format version written and accepted
			HEADER_SIZE = 12,		// Size of the message header in bytes
			MAX_NESTING_DEPTH = 64		// Maximum depth of nested dicts/lists
		};

		// Datapoint value tags as they appear on the wire
		enum WireTag {
			TAG_STRING = 1,
			TAG_INTEGER = 2,
			TAG_FLOAT = 3,
			TAG_FLOAT_ARRAY = 4,
			TAG_DP_DICT = 5,
			TAG_DP_LIST = 6,
			TAG_IMAGE = 7,
			TAG_DATABUFFER = 8,
			TAG_2D_FLOAT_ARRAY = 9
		};

		/**
		 * Replace `out` with the encoding of `readings`.
		 *
		 * The readings are not modified. A batch that cannot be represented
		 * (a record, string or name of 4 GiB or more, nesting deeper than
		 * MAX_NESTING_DEPTH, a timestamp or image geometry the decoder would
		 * refuse, a NULL reading) throws a std::runtime_error (or a class
		 * derived from it) and leaves `out` empty; the caller can then fall
		 * back to the JSON payload.
		 *
		 * @param readings	The readings to encode, may be empty
		 * @param out		Receives the encoded message
		 * @return		out.size()
		 */
		static size_t	encode(const std::vector<Reading *>& readings, std::string& out);

		/**
		 * Decode a message, appending newly allocated Readings to `out`.
		 * The caller owns the appended readings.
		 *
		 * On any error nothing is appended, everything allocated by the
		 * decoder is freed and `error` is set to a short reason. This call
		 * does not throw.
		 *
		 * @param data		The encoded message
		 * @param length	Length of the encoded message in bytes
		 * @param out		Vector to which the readings are appended
		 * @param error		Set to the reason for failure
		 * @return		true if the whole message was decoded
		 */
		static bool	decode(const char *data, size_t length,
					std::vector<Reading *>& out, std::string& error);

		/**
		 * Replace `out` with the JSON body that StorageClient::readingAppend
		 * sends for `readings` in the JSON format:
		 *
		 *   { "readings" : [ <toJSON()>, <toJSON()>, ... ] }
		 *
		 * The result is byte for byte identical to joining Reading::toJSON(),
		 * but string, integer and float datapoints, names and asset codes are
		 * formatted directly into `out` rather than through an ostringstream
		 * per value. Every other datapoint type, and any string that starts
		 * with a backslash (where the shared escape() logic looks at the byte
		 * before the string), is formatted by the original Reading/Datapoint
		 * code. Used by the storage service to hand binary appends to plugins
		 * that take the JSON payload.
		 *
		 * @param readings	The readings, may be empty
		 * @param out		Receives the JSON body
		 */
		static void	toJSONEnvelope(const std::vector<Reading *>& readings, std::string& out);

		/**
		 * Append a float to `out` exactly as DatapointValue::toString()
		 * formats a T_FLOAT ("%.10f" in a 100 byte buffer, trailing zeros
		 * removed keeping one digit after the point), which is the text
		 * Reading::toJSON() puts in the JSON payload. For code that must
		 * reproduce what a consumer of that payload sees without building
		 * the payload (e.g. a storage plugin's direct binary append).
		 *
		 * @param out	The string to append to
		 * @param d	The value, may be NaN or infinite ("nan", "inf", ...)
		 * @return	false, with `out` unchanged, in the degenerate case
		 *		that only DatapointValue::toString() itself reproduces
		 */
		static bool	appendFloatJSON(std::string& out, double d);
};
#endif
