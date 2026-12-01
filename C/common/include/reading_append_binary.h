#ifndef _READING_APPEND_BINARY_H
#define _READING_APPEND_BINARY_H
/*
 * Fledge storage plugins: optional direct append of decoded readings.
 *
 * Copyright (c) 2026 Dianomic Systems
 *
 * Released under the Apache 2.0 Licence
 *
 * A storage plugin that provides readings storage MAY export
 *
 *   int plugin_reading_append_binary(PLUGIN_HANDLE handle,
 *                                    const std::vector<Reading *>& readings);
 *
 * next to the mandatory plugin_reading_append(). The storage service
 * resolves the symbol when it loads the plugin; a plugin without it is
 * simply never called this way and keeps receiving the JSON payload.
 *
 * When a client appends readings in the binary format
 * (application/x-fledge-readings, see reading_binary_codec.h) the storage
 * service decodes the body once and, if the plugin has this entry point,
 * hands it the decoded readings instead of re-encoding them as the JSON
 * payload of plugin_reading_append().
 *
 * Contract
 * --------
 *  - The readings and everything they point to belong to the caller and are
 *    only valid for the duration of the call. The plugin must not keep
 *    pointers to them, modify them or free them.
 *  - What ends up stored MUST be exactly what plugin_reading_append() stores
 *    for the payload
 *
 *        { "readings" : [ <readings[0]->toJSON()>, <readings[1]->toJSON()>, ... ] }
 *
 *    (ReadingBinaryCodec::toJSONEnvelope() builds it), including every
 *    quirk of formatting that results from going through that JSON.
 *  - Return value, as plugin_reading_append(): the number of readings
 *    added, or -1 on failure with the reason available from
 *    plugin_last_error().
 *  - Or READING_APPEND_BINARY_DECLINED: the plugin did not store anything
 *    from this batch (any work in progress was rolled back) and wants the
 *    caller to submit the batch through plugin_reading_append() instead.
 *    This lets a plugin implement the direct path only for the content it
 *    can prove it stores identically and leave anything else to its JSON
 *    code. It is not an error and plugin_last_error() is not consulted.
 *
 * The direct path can be turned off without rebuilding anything by starting
 * the storage service with FLEDGE_BINARY_DIRECT=0 in its environment: binary
 * appends are then always converted to the JSON payload.
 */
#include <reading.h>
#include <vector>

#define READING_APPEND_BINARY_SYMBOL	"plugin_reading_append_binary"
#define READING_APPEND_BINARY_DECLINED	(-2)
#define BINARY_DIRECT_ENV		"FLEDGE_BINARY_DIRECT"

#endif
