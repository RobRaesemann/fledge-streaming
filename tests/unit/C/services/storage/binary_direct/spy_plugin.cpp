/*
 * A minimal storage plugin WITHOUT the optional plugin_reading_append_binary
 * entry point, for RunBinaryDirectTests. It stores nothing: every payload
 * given to plugin_reading_append is appended to the file named by
 * ENVELOPE_SPY_FILE as "<length>\n<payload>\n" so that the test can check
 * what such a plugin receives for a binary append.
 *
 * Copyright (c) 2026 Dianomic Systems
 *
 * Released under the Apache 2.0 Licence
 */
#include <plugin_api.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern "C" {

static PLUGIN_INFORMATION info = {
	"envelopespy",		// Name
	"1.0.0",		// Version
	SP_COMMON|SP_READINGS,	// Flags
	PLUGIN_TYPE_STORAGE,	// Type
	"1.0.0",		// Interface version: plugin_init() without configuration
	NULL
};

static PLUGIN_ERROR lastError = { NULL, NULL, false };

PLUGIN_INFORMATION *plugin_info()
{
	return &info;
}

PLUGIN_HANDLE plugin_init()
{
	return (PLUGIN_HANDLE)&info;
}

int plugin_reading_append(PLUGIN_HANDLE handle, char *readings)
{
	const char *file = getenv("ENVELOPE_SPY_FILE");
	FILE *fp = file ? fopen(file, "a") : NULL;
	if (!fp)
	{
		return -1;
	}
	size_t len = strlen(readings);
	fprintf(fp, "%lu\n", (unsigned long)len);
	fwrite(readings, 1, len, fp);
	fputc('\n', fp);
	fclose(fp);
	// Count the readings the cheap way: one "asset_code" key each
	int count = 0;
	for (const char *p = readings; (p = strstr(p, "{\"asset_code\":")) != NULL; p++)
	{
		count++;
	}
	return count;
}

PLUGIN_ERROR *plugin_last_error(PLUGIN_HANDLE handle)
{
	return &lastError;
}

bool plugin_shutdown(PLUGIN_HANDLE handle)
{
	return true;
}

}
