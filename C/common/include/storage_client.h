#ifndef _STORAGE_CLIENT_H
#define _STORAGE_CLIENT_H
/*
 * Fledge storage client.
 *
 * Copyright (c) 2018 OSisoft, LLC
 *
 * Released under the Apache 2.0 Licence
 *
 * Author: Mark Riddoch, Massimiliano Pinto
 */
#include <client_http.hpp>
#include <reading.h>
#include <reading_set.h>
#include <resultset.h>
#include <purge_result.h>
#include <query.h>
#include <insert.h>
#include <json_properties.h>
#include <expression.h>
#include <update_modifier.h>
#include <logger.h>
#include <string>
#include <vector>
#include <thread>

using HttpClient = SimpleWeb::Client<SimpleWeb::HTTP>;

#define STREAM_BLK_SIZE 	100	// Readings to send per write call to a stream
#define STREAM_THRESHOLD	25	// Switch to streamed mode above this number of readings per second

// Backup values for repeated storage client exception messages
#define SC_INITIAL_BACKOFF	100
#define SC_MAX_BACKOFF		1000

#define DEFAULT_SCHEMA 	"fledge"

// Environment variable that selects the body format used by readingAppend(vector).
// "json" (default) or "binary" (application/x-fledge-readings, see reading_binary_codec.h)
#define READING_FORMAT_ENV	"FLEDGE_READING_FORMAT"

class ManagementClient;

/**
 * Timing and size of the last multi-reading append made by this client.
 * Intended for instrumentation and benchmarks; cheap to maintain.
 */
typedef struct {
	bool		binary;		// Body was sent in the binary format
	size_t		readings;	// Readings in the append
	size_t		bodyBytes;	// Size of the HTTP request body
	double		encodeSec;	// Time spent building the request body
	double		requestSec;	// Time spent in the HTTP request (send, server work, response)
} StorageAppendStats;

/**
 * Client for accessing the storage service
 */
class StorageClient {
	public:
		enum ReadingFormat { ReadingFormatJSON, ReadingFormatBinary };

		StorageClient(HttpClient *client);
		StorageClient(const std::string& hostname, const unsigned short port);
		~StorageClient();
		ResultSet	*queryTable(const std::string& schema, const std::string& tablename, const Query& query);
		ResultSet	*queryTable(const std::string& tablename, const Query& query);
		ReadingSet	*queryTableToReadings(const std::string& tableName, const Query& query);
		int 		insertTable(const std::string& schema, const std::string& tableName, const InsertValues& values);
		int             insertTable(const std::string& schema, const std::string& tableName,
                                                const std::vector<InsertValues>& values);
                int             insertTable(const std::string& tableName, const std::vector<InsertValues>& values);



		int		updateTable(const std::string& schema, const std::string& tableName, const InsertValues& values,
					const Where& where, const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& schema, const std::string& tableName, const JSONProperties& json,
					const Where& where, const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& schema, const std::string& tableName, const InsertValues& values,
					const JSONProperties& json, const Where& where, const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& schema, const std::string& tableName, const ExpressionValues& values,
					const Where& where, const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& schema, const std::string& tableName,
					std::vector<std::pair<ExpressionValues *, Where *>>& updates, const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& schema, const std::string& tableName, const InsertValues& values,
					const ExpressionValues& expressoins, const Where& where, const UpdateModifier *modifier = NULL);
		int		deleteTable(const std::string& schema, const std::string& tableName, const Query& query);
		int 		insertTable(const std::string& tableName, const InsertValues& values);
		int		updateTable(const std::string& tableName, const InsertValues& values, const Where& where, const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& tableName, const JSONProperties& json, const Where& where, const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& tableName, const InsertValues& values, const JSONProperties& json,
					const Where& where, const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& tableName, const ExpressionValues& values, const Where& where,
					const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& tableName, std::vector<std::pair<ExpressionValues *, Where *>>& updates,
					const UpdateModifier *modifier = NULL);
		int		updateTable(const std::string& tableName, const InsertValues& values, const ExpressionValues& expressions,
					const Where& where, const UpdateModifier *modifier = NULL);
		int 		updateTable(const std::string& schema, const std::string& tableName, 
					std::vector<std::pair<InsertValue*, Where* > > &updates, const UpdateModifier *modifier);

		int 		updateTable(const std::string& tableName, std::vector<std::pair<InsertValue*, Where*> >& updates, 
					const UpdateModifier *modifier = NULL);

		int		deleteTable(const std::string& tableName, const Query& query);
		bool		readingAppend(Reading& reading);
		bool		readingAppend(const std::vector<Reading *> & readings);
		ResultSet	*readingQuery(const Query& query);
		ReadingSet 	*readingQueryToReadings(const Query& query);
		ReadingSet	*readingFetch(const unsigned long readingId, const unsigned long count);
		PurgeResult	readingPurgeByAge(unsigned long age, unsigned long sent, bool purgeUnsent);
		PurgeResult	readingPurgeBySize(unsigned long size, unsigned long sent, bool purgeUnsent);
		PurgeResult	readingPurgeByAsset(const std::string& asset);
		bool		registerAssetNotification(const std::string& assetName,
							  const std::string& callbackUrl);
		bool		unregisterAssetNotification(const std::string& assetName,
							    const std::string& callbackUrl);
		bool		registerTableNotification(const std::string& tableName, const std::string& key, 
								std::vector<std::string> keyValues, const std::string& operation, const std::string& callbackUrl);
		bool		unregisterTableNotification(const std::string& tableName, const std::string& key, 
								std::vector<std::string> keyValues, const std::string& operation, const std::string& callbackUrl);
		void		registerManagement(ManagementClient *mgmnt) { m_management = mgmnt; };
		bool 		createSchema(const std::string&);
		bool		deleteHttpClient();
		void		setReadingFormat(ReadingFormat format) { m_readingFormat = format; };
		ReadingFormat	getReadingFormat() const { return m_readingFormat; };
		const StorageAppendStats&
				getLastAppendStats() const { return m_lastAppend; };

	private:
		static ReadingFormat
				readingFormatFromEnv();
		bool		postReadings(const std::vector<Reading *>& readings, bool binary,
					     int& httpStatus, std::string& responsePayload);
		void		handleUnexpectedResponse(const char *operation,
							const std::string& table,
							const std::string& responseCode,
							const std::string& payload);
		void		handleUnexpectedResponse(const char *operation,
							const std::string& responseCode,
							const std::string& payload);
		void		handleException(const std::exception& ex, const char *operation, ...);
		HttpClient 	*getHttpClient(void);
		bool		openStream();
		bool		streamReadings(const std::vector<Reading *> & readings);

		std::ostringstream 			m_urlbase;
		std::string				m_host;
		std::map<std::thread::id, HttpClient *> m_client_map;
		std::map<std::thread::id, std::atomic<int>> m_seqnum_map;
		Logger					*m_logger;
		pid_t					m_pid;
		bool					m_streaming;
		int					m_stream;
		uint32_t				m_readingBlock;
		std::string				m_lastException;
		int					m_exRepeat;
		int					m_backoff;
		ManagementClient			*m_management;
		ReadingFormat				m_readingFormat;
		StorageAppendStats			m_lastAppend;
};

#endif

