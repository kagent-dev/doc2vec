import * as path from 'path';
import crypto from 'crypto';
import BetterSqlite3, { Database } from "better-sqlite3";
import * as sqliteVec from "sqlite-vec";
import { QdrantClient } from '@qdrant/js-client-rest';
import { Logger } from './logger';
import { Utils } from './utils';
import { DOC_FIELD_NAMES, pickDocFields } from './doc-metadata';
import { 
    SourceConfig, 
    DatabaseConnection, 
    SqliteDB, 
    QdrantDB, 
    DocumentChunk,
    DocFields,
    StoredChunk,
    SqliteDatabaseParams,
    QdrantDatabaseParams,
    LocalDirectorySourceConfig
} from './types';

export class DatabaseManager {
    private static columnCache: WeakMap<Database, { hasBranch: boolean; hasRepo: boolean }> = new WeakMap();

    static async initDatabase(config: SourceConfig, parentLogger: Logger, embeddingDimension: number): Promise<DatabaseConnection> {
        const logger = parentLogger.child('database');
        const dbConfig = config.database_config;
        
        if (dbConfig.type === 'sqlite') {
            const params = dbConfig.params as SqliteDatabaseParams;
            const dbPath = params.db_path || path.join(process.cwd(), `${config.product_name.replace(/\s+/g, '_')}-${config.version}.db`);
            
            logger.info(`Opening SQLite database at ${dbPath}`);
            
            const db = new BetterSqlite3(dbPath, { allowExtension: true } as any);
            sqliteVec.load(db);

            logger.debug(`Creating vec_items table if it doesn't exist (dimension: ${embeddingDimension})`);
            db.exec(`
                CREATE VIRTUAL TABLE IF NOT EXISTS vec_items USING vec0(
                    embedding FLOAT[${embeddingDimension}],
                    product_name TEXT,
                    version TEXT,
                    branch TEXT,
                    repo TEXT,
                    heading_hierarchy TEXT,
                    section TEXT,
                    chunk_id TEXT UNIQUE,
                    content TEXT,
                    url TEXT,
                    hash TEXT,
                    chunk_index INTEGER,
                    total_chunks INTEGER
                );
            `);
            this.ensureChunkDatesTable(db);
            this.ensureDocFieldsTable(db);
            logger.info(`SQLite database initialized successfully`);
            return { db, type: 'sqlite' };
        } else if (dbConfig.type === 'qdrant') {
            const params = dbConfig.params as QdrantDatabaseParams;
            const collectionName = this.qdrantCollectionName(config);

            logger.info(`Connecting to Qdrant at ${params.qdrant_url || 'http://localhost:6333'}:${params.qdrant_port || 443}, collection: ${collectionName}`);
            const qdrantClient = this.qdrantClient(params);

            // Qdrant refuses to create a collection named like an alias, and
            // createCollectionQdrant reads that refusal as "already exists", so
            // the source would write through the alias into whatever collection
            // it points at, typically the previous version's.
            let aliasTarget: string | undefined;
            try {
                aliasTarget = await this.aliasTargetQdrant(qdrantClient, collectionName);
            } catch (error) {
                logger.warn(`Could not list Qdrant aliases to check that ${collectionName} is not one:`, error);
            }
            if (aliasTarget !== undefined) {
                throw new Error(`collection_name ${collectionName} is an alias of collection ${aliasTarget}; set collection_name to the collection this source writes, and the alias under 'alias'`);
            }

            await this.createCollectionQdrant(qdrantClient, collectionName, logger, embeddingDimension, !!params.keyword_index);
            await this.ensurePayloadIndexesQdrant(qdrantClient, collectionName, logger);
            const connection: QdrantDB = { client: qdrantClient, collectionName, type: 'qdrant' };
            if (params.keyword_index) {
                connection.keywordIndex = await this.ensureKeywordVectorQdrant(qdrantClient, collectionName, logger);
                if (connection.keywordIndex) {
                    // Best-effort: a failed backfill must not fail the sync. New
                    // chunks still get the vector, and the next sync resumes
                    // with the chunks that lack it.
                    try {
                        await this.backfillKeywordVectorsQdrant(connection, logger);
                    } catch (error) {
                        logger.warn(`Keyword vector backfill of ${collectionName} stopped early; it resumes on the next sync:`, error);
                    }
                }
            }
            logger.info(`Qdrant connection established successfully`);
            return connection;
        } else {
            const errMsg = `Unsupported database type: ${dbConfig.type}`;
            logger.error(errMsg);
            throw new Error(errMsg);
        }
    }

    static qdrantCollectionName(config: SourceConfig): string {
        const params = config.database_config.params as QdrantDatabaseParams;
        return params.collection_name || `${config.product_name.toLowerCase().replace(/\s+/g, '_')}_${config.version}`;
    }

    static qdrantClient(params: QdrantDatabaseParams): QdrantClient {
        return new QdrantClient({
            url: params.qdrant_url || 'http://localhost:6333',
            apiKey: process.env.QDRANT_API_KEY,
            port: params.qdrant_port || 443,
        });
    }

    static readonly QDRANT_TRANSIENT_ERROR_CODES = new Set([
        'UND_ERR_SOCKET',
        'UND_ERR_CONNECT_TIMEOUT',
        'UND_ERR_HEADERS_TIMEOUT',
        'ECONNRESET',
        'EPIPE',
        'ETIMEDOUT',
    ]);

    static qdrantRetryDelaysMs: number[] = [250, 1000];

    /**
     * Detect transient HTTP/socket transport errors (e.g., Node undici reusing a
     * keep-alive socket right as Qdrant's actix-web closes it after its 5s idle
     * timeout, surfacing as `TypeError: fetch failed`). Never retries HTTP 4xx/5xx
     * logical errors such as disk-full or invalid schema.
     */
    static isTransientQdrantError(error: unknown): boolean {
        if (!error || typeof error !== 'object') return false;
        const err = error as any;
        if (typeof err.status === 'number' && err.status >= 400) return false;
        const code = err.code ?? err.cause?.code;
        if (typeof code === 'string' && DatabaseManager.QDRANT_TRANSIENT_ERROR_CODES.has(code)) {
            return true;
        }
        const msg = `${err.message ?? ''} ${err.cause?.message ?? ''}`.toLowerCase();
        return msg.includes('fetch failed') || msg.includes('other side closed') || msg.includes('socket hang up');
    }

    static async retryTransientQdrant<T>(op: () => Promise<T>, logger?: Logger, label?: string): Promise<T> {
        let lastError: unknown;
        for (let attempt = 0; attempt <= DatabaseManager.qdrantRetryDelaysMs.length; attempt++) {
            try {
                return await op();
            } catch (error) {
                lastError = error;
                if (attempt >= DatabaseManager.qdrantRetryDelaysMs.length || !DatabaseManager.isTransientQdrantError(error)) {
                    throw error;
                }
                const delayMs = DatabaseManager.qdrantRetryDelaysMs[attempt];
                logger?.warn(`Transient Qdrant error${label ? ` during ${label}` : ''} (${error instanceof Error ? error.message : String(error)}); retrying in ${delayMs}ms...`);
                if (delayMs > 0) {
                    await new Promise(resolve => setTimeout(resolve, delayMs));
                }
            }
        }
        throw lastError;
    }

    static readonly DEFAULT_ALIAS_MIN_RATIO = 0.5;

    /** The collection `name` is an alias of, or undefined when it is not an alias. */
    static async aliasTargetQdrant(qdrantClient: QdrantClient, name: string): Promise<string | undefined> {
        const { aliases } = await qdrantClient.getAliases();
        return aliases.find(a => a.alias_name === name)?.collection_name;
    }

    /**
     * Moves a source's `alias` to its collection after a successful sync. Does
     * nothing for a source without an alias or not on Qdrant. Throws when the
     * alias can't or mustn't move, which fails the source.
     */
    static async updateAliasQdrant(config: SourceConfig, parentLogger: Logger): Promise<void> {
        if (config.database_config?.type !== 'qdrant') return;
        const params = config.database_config.params as QdrantDatabaseParams;
        if (!params.alias) return;
        const minRatio = params.alias_min_ratio === undefined ? this.DEFAULT_ALIAS_MIN_RATIO : Number(params.alias_min_ratio);
        await this.moveAliasQdrant(
            this.qdrantClient(params),
            params.alias,
            this.qdrantCollectionName(config),
            minRatio,
            parentLogger.child('alias'),
        );
    }

    /**
     * Points `alias` at `collectionName` in one request, so readers that use
     * the alias switch collections atomically and never see it missing.
     *
     * Refuses (throws) when `collectionName` is empty or holds fewer than
     * `minRatio` × the points of the alias's current target, so a collection
     * that is still filling never replaces a full one. A sync's own counters
     * can't serve as this check: an unchanged source reports no pages.
     *
     * Returns whether the alias moved, and the collection it pointed at
     * before (null when the alias is new).
     */
    static async moveAliasQdrant(
        qdrantClient: QdrantClient,
        alias: string,
        collectionName: string,
        minRatio: number,
        logger: Logger,
    ): Promise<{ moved: boolean; previous: string | null }> {
        if (!(Number.isFinite(minRatio) && minRatio >= 0 && minRatio <= 1)) {
            throw new Error(`alias_min_ratio must be a number from 0 to 1, got ${minRatio}`);
        }
        if (alias === collectionName) {
            throw new Error(`alias ${alias} is the same as collection_name; give the alias a version-free name of its own`);
        }

        const previous = (await this.aliasTargetQdrant(qdrantClient, alias)) ?? null;
        if (previous === collectionName) {
            logger.debug(`Alias ${alias} already points at ${collectionName}`);
            return { moved: false, previous };
        }
        if (previous === null) {
            const { collections } = await qdrantClient.getCollections();
            if (collections.some(c => c.name === alias)) {
                throw new Error(`alias ${alias} is the name of an existing collection, and Qdrant can't create an alias with that name`);
            }
        }

        const count = async (name: string) => (await qdrantClient.count(name, { exact: true })).count;
        const targetPoints = await count(collectionName);
        const previousPoints = previous === null ? 0 : await count(previous);
        if (targetPoints === 0 || targetPoints < minRatio * previousPoints) {
            throw new Error(
                `not moving alias ${alias} from ${previous} (${previousPoints} points) to ${collectionName} ` +
                `(${targetPoints} points): it needs more than 0 and at least ${minRatio} × ${previousPoints} points`,
            );
        }

        await qdrantClient.updateCollectionAliases({
            actions: [
                ...(previous === null ? [] : [{ delete_alias: { alias_name: alias } }]),
                { create_alias: { collection_name: collectionName, alias_name: alias } },
            ],
        });
        logger.info(`Moved alias ${alias} from ${previous ?? '(none)'} (${previousPoints} points) to ${collectionName} (${targetPoints} points)`);
        return { moved: true, previous };
    }

    // Qdrant computes the BM25 keyword vector itself from the chunk text
    // (the `qdrant/bm25` model) and applies IDF at query time (`idf` modifier).
    // The MCP server queries the same vector name with the same model.
    static readonly KEYWORD_VECTOR = 'bm25';
    static readonly KEYWORD_MODEL = 'qdrant/bm25';

    static keywordDocument(text: string) {
        return { text, model: DatabaseManager.KEYWORD_MODEL };
    }

    /**
     * Adds the keyword vector to a collection that predates it. Needs Qdrant
     * 1.18+ (vector schema updates); on an older server this logs a warning and
     * returns false, and chunks are stored without the keyword vector.
     */
    static async ensureKeywordVectorQdrant(qdrantClient: QdrantClient, collectionName: string, logger: Logger): Promise<boolean> {
        try {
            const info: any = await qdrantClient.getCollection(collectionName);
            const sparse = info?.config?.params?.sparse_vectors ?? {};
            if (sparse[DatabaseManager.KEYWORD_VECTOR]) {
                return true;
            }
            logger.info(`Adding keyword vector '${DatabaseManager.KEYWORD_VECTOR}' to collection ${collectionName}`);
            await qdrantClient.createVectorName(collectionName, DatabaseManager.KEYWORD_VECTOR, { sparse: { modifier: 'idf' } } as any);
            return true;
        } catch (error) {
            logger.warn(`Could not enable the keyword index on ${collectionName} (needs Qdrant 1.18 or later); storing chunks without it:`, error);
            return false;
        }
    }

    /**
     * Gives the keyword vector to every chunk stored before it existed. Only
     * points without it are read, so an interrupted backfill resumes on the
     * next sync and a finished one costs a single empty scroll.
     */
    static async backfillKeywordVectorsQdrant(db: QdrantDB, logger: Logger): Promise<number> {
        const { client, collectionName } = db;
        const filter = {
            must_not: [
                { has_vector: DatabaseManager.KEYWORD_VECTOR },
                { key: 'is_metadata', match: { value: true } },
            ],
        };
        let updated = 0;
        let offset: any = undefined;
        do {
            const page: any = await client.scroll(collectionName, {
                filter,
                limit: 256,
                offset,
                with_payload: ['content'],
                with_vector: false,
            });
            const points = (page?.points ?? [])
                .filter((p: any) => typeof p.payload?.content === 'string' && p.payload.content.trim().length > 0)
                .map((p: any) => ({
                    id: p.id,
                    vector: { [DatabaseManager.KEYWORD_VECTOR]: DatabaseManager.keywordDocument(p.payload.content) },
                }));
            if (points.length > 0) {
                await client.updateVectors(collectionName, { wait: true, points });
                updated += points.length;
            }
            offset = page?.next_page_offset;
        } while (offset !== undefined && offset !== null);
        if (updated > 0) {
            logger.info(`Backfilled the keyword vector for ${updated} chunks in ${collectionName}`);
        }
        return updated;
    }

    // Payload fields filtered on every sync (hash lookups, URL deletions,
    // metadata exclusion) and MCP query, and the document fields that readers
    // filter or sort by. Creating indexes turns full-collection payload scans
    // into indexed lookups. The document fields come last: a server too old for
    // a datetime index still gets the others.
    static readonly QDRANT_PAYLOAD_INDEXES: ReadonlyArray<{ field_name: string; field_schema: 'keyword' | 'bool' | 'datetime' }> = [
        { field_name: 'url', field_schema: 'keyword' },
        { field_name: 'is_metadata', field_schema: 'bool' },
        { field_name: 'product_name', field_schema: 'keyword' },
        { field_name: 'version', field_schema: 'keyword' },
        { field_name: 'repo', field_schema: 'keyword' },
        { field_name: 'branch', field_schema: 'keyword' },
        { field_name: 'doc_kind', field_schema: 'keyword' },
        { field_name: 'doc_state', field_schema: 'keyword' },
        { field_name: 'content_updated_at', field_schema: 'datetime' },
        { field_name: 'doc_created_at', field_schema: 'datetime' },
        { field_name: 'doc_last_activity_at', field_schema: 'datetime' },
    ];

    /**
     * Best-effort creation of Qdrant payload indexes for common filter fields.
     * Checks `payload_schema` first so already-indexed collections cost a single
     * metadata read and zero write requests.
     */
    static async ensurePayloadIndexesQdrant(qdrantClient: QdrantClient, collectionName: string, logger: Logger): Promise<number> {
        if (typeof (qdrantClient as any)?.createPayloadIndex !== 'function') {
            return 0;
        }
        try {
            let existingSchema: Record<string, unknown> = {};
            if (typeof (qdrantClient as any)?.getCollection === 'function') {
                const info: any = await qdrantClient.getCollection(collectionName);
                existingSchema = info?.payload_schema ?? {};
            }
            let created = 0;
            for (const { field_name, field_schema } of DatabaseManager.QDRANT_PAYLOAD_INDEXES) {
                if (existingSchema[field_name]) continue;
                await qdrantClient.createPayloadIndex(collectionName, {
                    field_name,
                    field_schema,
                    wait: true,
                });
                created++;
            }
            if (created > 0) {
                logger.info(`Created ${created} payload index(es) on Qdrant collection ${collectionName}`);
            }
            return created;
        } catch (error) {
            logger.warn(`Could not ensure payload indexes on ${collectionName}:`, error);
            return 0;
        }
    }

    static async createCollectionQdrant(qdrantClient: QdrantClient, collectionName: string, logger: Logger, embeddingDimension: number, keywordIndex: boolean = false) {
        try {
            logger.debug(`Checking if collection ${collectionName} exists`);
            const collections = await qdrantClient.getCollections();
            const collectionExists = collections.collections.some(
                (collection: any) => collection.name === collectionName
            );
            
            if (collectionExists) {
                logger.info(`Collection ${collectionName} already exists`);
                return;
            }
            
            logger.info(`Creating new collection ${collectionName} with dimension ${embeddingDimension}`);
            await qdrantClient.createCollection(collectionName, {
                vectors: {
                    size: embeddingDimension,
                    distance: "Cosine",
                },
                ...(keywordIndex && {
                    sparse_vectors: { [DatabaseManager.KEYWORD_VECTOR]: { modifier: 'idf' as const } },
                }),
            });
            logger.info(`Collection ${collectionName} created successfully`);
        } catch (error) {
            if (error instanceof Error) {
                const errorMsg = error.message.toLowerCase();
                const errorString = JSON.stringify(error).toLowerCase();
                
                if (
                    errorMsg.includes("already exists") || 
                    errorString.includes("already exists") ||
                    (error as any)?.status === 409 ||
                    errorString.includes("conflict")
                ) {
                    logger.info(`Collection ${collectionName} already exists (from error response)`);
                    return;
                }
            }
            
            logger.error(`Error creating Qdrant collection:`, error);
            logger.warn(`Continuing with existing collection...`);
        }
    }

    static async initDatabaseMetadata(dbConnection: DatabaseConnection, logger: Logger): Promise<void> {
        if (dbConnection.type === 'sqlite') {
            const db = dbConnection.db;
            logger.debug('Creating metadata table if it doesn\'t exist');
            db.exec(`
                CREATE TABLE IF NOT EXISTS vec_metadata (
                    key TEXT PRIMARY KEY,
                    value TEXT
                );
            `);
            logger.info('SQLite metadata table initialized');
        } else if (dbConnection.type === 'qdrant') {
            // For Qdrant, we'll use the same collection but verify it exists
            logger.info(`Using existing Qdrant collection for metadata: ${dbConnection.collectionName}`);
            // Nothing special to initialize as we'll use the same collection
        }
    }

    static async getMetadataValue(
        dbConnection: DatabaseConnection,
        key: string,
        defaultValue: string | undefined,
        logger: Logger
    ): Promise<string | undefined> {
        try {
            if (dbConnection.type === 'sqlite') {
                const stmt = dbConnection.db.prepare('SELECT value FROM vec_metadata WHERE key = ?');
                const result = stmt.get(key) as { value: string } | undefined;
                if (result) {
                    logger.debug(`Retrieved metadata value for ${key}: ${result.value}`);
                    return result.value;
                }
            } else if (dbConnection.type === 'qdrant') {
                const metadataUUID = Utils.generateMetadataUUID(key);
                logger.debug(`Looking up metadata with UUID: ${metadataUUID}`);
                try {
                    const response = await dbConnection.client.retrieve(dbConnection.collectionName, {
                        ids: [metadataUUID],
                        with_payload: true,
                        with_vector: false
                    });
                    if (response.length > 0 && response[0].payload?.metadata_value) {
                        const value = response[0].payload.metadata_value as string;
                        logger.debug(`Retrieved metadata value for ${key}: ${value}`);
                        return value;
                    }
                } catch (error) {
                    logger.warn(`Failed to retrieve metadata for ${key}:`, error);
                }
            }
        } catch (error) {
            logger.warn(`Error retrieving metadata value for ${key}:`, error);
        }

        if (defaultValue !== undefined) {
            logger.debug(`No metadata value found for ${key}, using default: ${defaultValue}`);
        }
        return defaultValue;
    }

    static async setMetadataValue(
        dbConnection: DatabaseConnection,
        key: string,
        value: string,
        logger: Logger,
        embeddingDimension: number
    ): Promise<void> {
        try {
            if (dbConnection.type === 'sqlite') {
                const stmt = dbConnection.db.prepare(`
                    INSERT INTO vec_metadata (key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value
                `);
                stmt.run(key, value);
                logger.debug(`Updated metadata value for ${key}`);
            } else if (dbConnection.type === 'qdrant') {
                const metadataUUID = Utils.generateMetadataUUID(key);
                const dummyEmbedding = new Array(embeddingDimension).fill(0);
                const metadataPoint = {
                    id: metadataUUID,
                    vector: dummyEmbedding,
                    payload: {
                        metadata_key: key,
                        metadata_value: value,
                        is_metadata: true,
                        content: `Metadata: ${key}`,
                        product_name: 'system',
                        version: 'metadata',
                        url: 'metadata://' + key
                    }
                };

                await dbConnection.client.upsert(dbConnection.collectionName, {
                    wait: true,
                    points: [metadataPoint]
                });

                logger.debug(`Updated metadata value for ${key}`);
            }
        } catch (error) {
            // Best-effort by design: a failed metadata write errs toward the
            // safe direction (redundant reprocessing next run — etag/lastmod/
            // watermark stay behind, never skip ahead), so we warn rather than
            // fail the job. Genuine disk/connection failures surface earlier at
            // the chunk-write stage (storeChunkInQdrant), which shares this
            // collection and throws.
            logger.warn(`Failed to update metadata value for ${key} (continuing; will retry next run):`, error);
        }
    }

    static async getLastRunDate(dbConnection: DatabaseConnection, repo: string, defaultDate: string, logger: Logger): Promise<string> {
        const metadataKey = `last_run_${repo.replace('/', '_')}`;
        
        try {
            if (dbConnection.type === 'sqlite') {
                const stmt = dbConnection.db.prepare('SELECT value FROM vec_metadata WHERE key = ?');
                const result = stmt.get(metadataKey) as { value: string } | undefined;
                
                if (result) {
                    logger.info(`Retrieved last run date for ${repo}: ${result.value}`);
                    return result.value;
                }
            } else if (dbConnection.type === 'qdrant') {
                // Generate a UUID for this repo's metadata
                const metadataUUID = Utils.generateMetadataUUID(repo);
                logger.debug(`Looking up metadata with UUID: ${metadataUUID}`);
                
                try {
                    // Try to retrieve the metadata point for this repo
                    const response = await dbConnection.client.retrieve(dbConnection.collectionName, {
                        ids: [metadataUUID],
                        with_payload: true,
                        with_vector: false
                    });
                    
                    if (response.length > 0 && response[0].payload?.metadata_value) {
                        const lastRunDate = response[0].payload.metadata_value as string;
                        logger.info(`Retrieved last run date for ${repo}: ${lastRunDate}`);
                        return lastRunDate;
                    }
                } catch (error) {
                    logger.warn(`Failed to retrieve metadata for ${repo}:`, error);
                }
            }
        } catch (error) {
            logger.warn(`Error retrieving last run date:`, error);
        }
        
        logger.info(`No saved run date found for ${repo}, using default: ${defaultDate}`);
        return defaultDate;
    }

    static async updateLastRunDate(
        dbConnection: DatabaseConnection,
        repo: string,
        logger: Logger,
        embeddingDimension: number,
        date: string
    ): Promise<void> {
        const now = date;
        
        try {
            if (dbConnection.type === 'sqlite') {
                const metadataKey = `last_run_${repo.replace('/', '_')}`;
                const stmt = dbConnection.db.prepare(`
                    INSERT INTO vec_metadata (key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value
                `);
                stmt.run(metadataKey, now);
                logger.info(`Updated last run date for ${repo} to ${now}`);
            } else if (dbConnection.type === 'qdrant') {
                // Generate UUID for this repo's metadata
                const metadataUUID = Utils.generateMetadataUUID(repo);
                const metadataKey = `last_run_${repo.replace('/', '_')}`;
                
                logger.debug(`Using UUID: ${metadataUUID} for metadata`);
                
                // Generate a dummy embedding (all zeros)
                const dummyEmbedding = new Array(embeddingDimension).fill(0);
                
                // Create a point with special metadata payload
                const metadataPoint = {
                    id: metadataUUID,
                    vector: dummyEmbedding,
                    payload: {
                        metadata_key: metadataKey,
                        metadata_value: now,
                        is_metadata: true, // Flag to identify metadata points
                        content: `Metadata: Last run date for ${repo}`,
                        product_name: 'system',
                        version: 'metadata',
                        url: 'metadata://' + repo
                    }
                };
                
                await dbConnection.client.upsert(dbConnection.collectionName, {
                    wait: true,
                    points: [metadataPoint]
                });
                
                logger.info(`Updated last run date for ${repo} to ${now}`);
            }
        } catch (error) {
            logger.error(`Failed to update last run date for ${repo}:`, error);
        }
    }

    /**
     * Chunk creation timestamps live in a companion table because vec_items is
     * a vec0 virtual table that cannot be ALTERed to add a column. Rows are
     * written on every chunk insert/update; stale rows for deleted chunks are
     * harmless (lookups always join against vec_items).
     */
    static ensureChunkDatesTable(db: Database): void {
        db.exec(`
            CREATE TABLE IF NOT EXISTS vec_chunk_dates (
                chunk_id   TEXT PRIMARY KEY,
                created_at TEXT NOT NULL
            );
        `);
    }

    /**
     * The document fields (doc_title, content_updated_at, ...) live in a companion
     * table for the same reason as the dates above. A reader that does not know
     * the table is unaffected.
     *
     * The key is the position in the document and not chunk_id: chunk_id is a
     * hash of the text, vec0 does not enforce its UNIQUE, and two documents with
     * the same text (a bot's comment) share it but not their title and dates.
     * Reads compare chunk_id too, so the row of a replaced chunk never counts.
     */
    static ensureDocFieldsTable(db: Database): void {
        db.exec(`
            CREATE TABLE IF NOT EXISTS vec_chunk_doc_fields (
                url         TEXT NOT NULL,
                chunk_index INTEGER NOT NULL,
                chunk_id    TEXT NOT NULL,
                ${DOC_FIELD_NAMES.map((name) => `${name} TEXT`).join(',\n                ')},
                PRIMARY KEY (url, chunk_index)
            );
        `);
    }

    /** Joins the fields `f` of a chunk to its row `v` of vec_items. */
    static readonly SQLITE_DOC_FIELDS_JOIN =
        'LEFT JOIN vec_chunk_doc_fields f ON f.url = v.url AND f.chunk_index = v.chunk_index AND f.chunk_id = v.chunk_id';

    /** `source` gives url, chunk_index and chunk_id, then one value for each field. */
    private static docFieldsUpsertSQL(source: string): string {
        return `
            INSERT INTO vec_chunk_doc_fields (url, chunk_index, chunk_id, ${DOC_FIELD_NAMES.join(', ')})
            ${source}
            ON CONFLICT(url, chunk_index) DO UPDATE SET ${['chunk_id', ...DOC_FIELD_NAMES].map((name) => `${name} = excluded.${name}`).join(', ')}
        `;
    }

    private static docFieldValues(fields: DocFields): Array<string | null> {
        return DOC_FIELD_NAMES.map((name) => fields[name] ?? null);
    }

    static prepareSQLiteStatements(db: Database) {
        let cached = this.columnCache.get(db);
        if (!cached) {
            this.ensureChunkDatesTable(db);
            this.ensureDocFieldsTable(db);
            cached = {
                hasBranch: this.hasColumn(db, 'branch'),
                hasRepo: this.hasColumn(db, 'repo')
            };
            this.columnCache.set(db, cached);
        }
        const hasBranchColumn = cached.hasBranch;
        const hasRepoColumn = cached.hasRepo;
        const insertColumns = [
            'embedding',
            'product_name',
            'version',
            ...(hasBranchColumn ? ['branch'] : []),
            ...(hasRepoColumn ? ['repo'] : []),
            'heading_hierarchy',
            'section',
            'chunk_id',
            'content',
            'url',
            'hash',
            'chunk_index',
            'total_chunks'
        ];
        const insertPlaceholders = insertColumns.map(() => '?').join(', ');
        const updateSet = [
            'embedding = ?',
            'product_name = ?',
            'version = ?',
            ...(hasBranchColumn ? ['branch = ?'] : []),
            ...(hasRepoColumn ? ['repo = ?'] : []),
            'heading_hierarchy = ?',
            'section = ?',
            'content = ?',
            'url = ?',
            'hash = ?',
            'chunk_index = ?',
            'total_chunks = ?'
        ].join(', ');

        return {
            insertStmt: db.prepare(`
                INSERT INTO vec_items (${insertColumns})
                VALUES (${insertPlaceholders})
            `),
            checkHashStmt: db.prepare(`SELECT hash FROM vec_items WHERE chunk_id = ?`),
            updateStmt: db.prepare(`
                UPDATE vec_items SET ${updateSet}
                WHERE chunk_id = ?
            `),
            getAllChunkIdsStmt: db.prepare(`SELECT chunk_id FROM vec_items`),
            deleteChunkStmt: db.prepare(`DELETE FROM vec_items WHERE chunk_id = ?`),
            touchDateStmt: db.prepare(`
                INSERT INTO vec_chunk_dates (chunk_id, created_at) VALUES (?, ?)
                ON CONFLICT(chunk_id) DO UPDATE SET created_at = excluded.created_at
            `),
            docFieldsStmt: db.prepare(this.docFieldsUpsertSQL(`VALUES (?, ?, ?, ${DOC_FIELD_NAMES.map(() => '?').join(', ')})`)),
            hasBranchColumn,
            hasRepoColumn
        };
    }

    static insertVectorsSQLite(db: Database, chunk: DocumentChunk, embedding: number[], logger: Logger, chunkHash?: string) {
        this.insertVectorsBatchSQLite(db, [{ chunk, embedding, hash: chunkHash }], logger);
    }

    /**
     * Insert or update a batch of chunks in SQLite inside a single transaction,
     * preparing statements once for the whole batch.
     */
    static insertVectorsBatchSQLite(
        db: Database,
        items: Array<{ chunk: DocumentChunk; embedding: number[]; hash?: string }>,
        logger: Logger
    ) {
        if (items.length === 0) return;
        const { insertStmt, updateStmt, touchDateStmt, docFieldsStmt, hasBranchColumn, hasRepoColumn } = this.prepareSQLiteStatements(db);
        const now = new Date().toISOString();

        const transaction = db.transaction(() => {
            for (const { chunk, embedding, hash: chunkHash } of items) {
                const hash = chunkHash || Utils.generateHash(chunk.content);
                // Use BigInt for true integer representation in SQLite vec0
                const chunkIndex = BigInt(chunk.metadata.chunk_index | 0);
                const totalChunks = BigInt(chunk.metadata.total_chunks | 0);

                try {
                    const insertValues: any[] = [
                        new Float32Array(embedding),
                        chunk.metadata.product_name,
                        chunk.metadata.version
                    ];

                    if (hasBranchColumn) {
                        insertValues.push(chunk.metadata.branch ?? '');
                    }

                    if (hasRepoColumn) {
                        insertValues.push(chunk.metadata.repo ?? '');
                    }

                    insertValues.push(
                        JSON.stringify(chunk.metadata.heading_hierarchy),
                        chunk.metadata.section,
                        chunk.metadata.chunk_id,
                        chunk.content,
                        chunk.metadata.url,
                        hash,
                        chunkIndex as any,
                        totalChunks as any
                    );

                    insertStmt.run(...insertValues);
                } catch (error) {
                    const updateValues: any[] = [
                        new Float32Array(embedding),
                        chunk.metadata.product_name,
                        chunk.metadata.version
                    ];

                    if (hasBranchColumn) {
                        updateValues.push(chunk.metadata.branch ?? '');
                    }

                    if (hasRepoColumn) {
                        updateValues.push(chunk.metadata.repo ?? '');
                    }

                    updateValues.push(
                        JSON.stringify(chunk.metadata.heading_hierarchy),
                        chunk.metadata.section,
                        chunk.content,
                        chunk.metadata.url,
                        hash,
                        chunkIndex as any,
                        totalChunks as any,
                        chunk.metadata.chunk_id
                    );

                    updateStmt.run(...updateValues);
                }

                touchDateStmt.run(chunk.metadata.chunk_id, now);
                docFieldsStmt.run(chunk.metadata.url, chunkIndex, chunk.metadata.chunk_id, ...this.docFieldValues(pickDocFields(chunk.metadata)));
            }
        });

        transaction();
    }

    /**
     * One point per position on a page. chunk_id is a hash of the chunk text,
     * so using it as the id merged the same text on two pages (or twice on one
     * page) into a single point: one page lost the chunk, and both looked
     * changed on every sync and were re-embedded. Every write path deletes a
     * page's chunks by URL before inserting the new set, so (url, chunk_index)
     * is unique and stable enough. Points written under the old scheme keep
     * their ids until their page changes; deletes go by URL or by the ids read
     * back, so the two schemes coexist.
     */
    static qdrantPointId(chunk: DocumentChunk): string {
        const { url, chunk_index, chunk_id } = chunk.metadata;
        if (url && typeof chunk_index === 'number') {
            return Utils.hashToUuid(Utils.generateHash(`${url}\u0000${chunk_index}`));
        }
        return Utils.isValidUuid(chunk_id) ? chunk_id : Utils.hashToUuid(chunk_id);
    }

    static readonly QDRANT_UPSERT_BATCH_SIZE = 100;

    static async storeChunkInQdrant(db: QdrantDB, chunk: DocumentChunk, embedding: number[], chunkHash?: string) {
        await this.storeChunksInQdrant(db, [{ chunk, embedding, hash: chunkHash }]);
    }

    /**
     * Upsert a batch of chunks into Qdrant in slices of QDRANT_UPSERT_BATCH_SIZE
     * instead of one HTTP round-trip per chunk.
     */
    static async storeChunksInQdrant(
        db: QdrantDB,
        items: Array<{ chunk: DocumentChunk; embedding: number[]; hash?: string }>
    ) {
        if (items.length === 0) return;
        const { client, collectionName } = db;
        const createdAt = new Date().toISOString();
        try {
            const points = items.map(({ chunk, embedding, hash: chunkHash }) => {
                let pointId: string;
                try {
                    pointId = DatabaseManager.qdrantPointId(chunk);
                } catch (e) {
                    pointId = crypto.randomUUID();
                }

                const hash = chunkHash || Utils.generateHash(chunk.content);

                // With a keyword index the point carries both vectors: the unnamed
                // dense one (named "" in a vector map) and the BM25 one
                const vector = db.keywordIndex
                    ? { '': embedding, [DatabaseManager.KEYWORD_VECTOR]: DatabaseManager.keywordDocument(chunk.content) }
                    : embedding;

                return {
                    id: pointId,
                    vector,
                    payload: {
                        content: chunk.content,
                        product_name: chunk.metadata.product_name,
                        version: chunk.metadata.version,
                        branch: chunk.metadata.branch,
                        repo: chunk.metadata.repo,
                        heading_hierarchy: chunk.metadata.heading_hierarchy,
                        section: chunk.metadata.section,
                        url: chunk.metadata.url,
                        hash: hash,
                        original_chunk_id: chunk.metadata.chunk_id,
                        chunk_index: chunk.metadata.chunk_index,
                        total_chunks: chunk.metadata.total_chunks,
                        created_at: createdAt,
                        ...pickDocFields(chunk.metadata),
                    },
                };
            });

            for (let i = 0; i < points.length; i += DatabaseManager.QDRANT_UPSERT_BATCH_SIZE) {
                const slice = points.slice(i, i + DatabaseManager.QDRANT_UPSERT_BATCH_SIZE);
                await DatabaseManager.retryTransientQdrant(
                    () => client.upsert(collectionName, {
                        wait: true,
                        points: slice,
                    }),
                    undefined,
                    `upsert(${collectionName})`
                );
            }
        } catch (error) {
            // Rethrow so the failure propagates to the top-level handler and the
            // job exits non-zero. Swallowing here previously let a sync "succeed"
            // while chunks silently failed to store (e.g. Qdrant disk full).
            const firstUrl = items[0]?.chunk.metadata.url;
            console.error(`Error storing chunk(s) in Qdrant (collection ${collectionName}, url ${firstUrl}):`, error);
            throw error;
        }
    }

    static removeObsoleteChunksSQLite(db: Database, visitedUrls: Set<string>, urlPrefix: string, logger: Logger): { items: number; chunks: number } {
        const getChunksForUrlStmt = db.prepare(`
            SELECT chunk_id, url FROM vec_items
            WHERE url LIKE ? || '%'
        `);
        const deleteChunkStmt = db.prepare(`DELETE FROM vec_items WHERE chunk_id = ?`);

        const existingChunks = getChunksForUrlStmt.all(urlPrefix) as { chunk_id: string; url: string }[];
        let deletedCount = 0;
        const deletedUrls = new Set<string>();

        const transaction = db.transaction(() => {
            for (const { chunk_id, url } of existingChunks) {
                if (!visitedUrls.has(url)) {
                    logger.debug(`Deleting obsolete chunk from SQLite: ${chunk_id.substring(0, 8)}... (URL not visited)`);
                    deleteChunkStmt.run(chunk_id);
                    deletedCount++;
                    deletedUrls.add(url);
                }
            }
        });
        transaction();

        logger.info(`Deleted ${deletedCount} obsolete chunks from SQLite for URL ${urlPrefix}`);
        return { items: deletedUrls.size, chunks: deletedCount };
    }

    static async removeObsoleteChunksQdrant(db: QdrantDB, visitedUrls: Set<string>, urlPrefix: string, logger: Logger): Promise<{ items: number; chunks: number }> {
        const { client, collectionName } = db;
        try {
            // Scroll through ALL points that match the URL prefix but are not
            // metadata points. Qdrant caps a single scroll at its page limit, so
            // we must paginate via next_page_offset — otherwise large collections
            // (e.g. tens of thousands of chunks) would only have their first page
            // examined and obsolete chunks beyond it would never be removed.
            const filter = {
                must: [
                    {
                        key: "url",
                        match: {
                            text: urlPrefix
                        }
                    }
                ],
                must_not: [
                    {
                        key: "is_metadata",
                        match: {
                            value: true
                        }
                    }
                ]
            };

            const obsoletePointIds: any[] = [];
            const obsoleteUrls = new Set<string>();
            let offset: any = undefined;
            do {
                const currentOffset = offset;
                const response: any = await DatabaseManager.retryTransientQdrant(
                    () => client.scroll(collectionName, {
                        limit: 1000,
                        offset: currentOffset,
                        with_payload: true,
                        with_vector: false,
                        filter
                    }),
                    logger,
                    `scroll(${collectionName})`
                );

                for (const point of response.points) {
                    const url = point.payload?.url;
                    // Double check it's not a metadata record
                    if (point.payload?.is_metadata === true) {
                        continue;
                    }
                    if (url && !visitedUrls.has(url)) {
                        obsoletePointIds.push(point.id);
                        obsoleteUrls.add(url);
                    }
                }

                offset = response.next_page_offset;
            } while (offset !== null && offset !== undefined);

            if (obsoletePointIds.length > 0) {
                await DatabaseManager.retryTransientQdrant(
                    () => client.delete(collectionName, {
                        points: obsoletePointIds,
                    }),
                    logger,
                    `delete(${collectionName})`
                );
                logger.info(`Deleted ${obsoletePointIds.length} obsolete chunks from Qdrant for URL ${urlPrefix}`);
            } else {
                logger.info(`No obsolete chunks to delete from Qdrant for URL ${urlPrefix}`);
            }
            return { items: obsoleteUrls.size, chunks: obsoletePointIds.length };
        } catch (error) {
            // Rethrow so a failed cleanup fails the job instead of silently
            // leaving orphans behind. This is idempotent and recomputed each
            // run, so a rerun retries it cleanly.
            logger.error(`Error removing obsolete chunks from Qdrant:`, error);
            throw error;
        }
    }

    private static hasColumn(db: Database, columnName: string): boolean {
        try {
            const columns = db.prepare('PRAGMA table_info(vec_items)').all() as { name?: string }[];
            return columns.some((column) => column.name === columnName);
        } catch (error) {
            return false;
        }
    }

    static removeChunksByUrlSQLite(db: Database, url: string, logger: Logger): number {
        const deleteStmt = db.prepare(`DELETE FROM vec_items WHERE url = ?`);
        const result = deleteStmt.run(url);
        logger.info(`Deleted ${result.changes} chunks from SQLite for URL ${url}`);
        return result.changes;
    }

    static async removeChunksByUrlQdrant(db: QdrantDB, url: string, logger: Logger): Promise<number> {
        const { client, collectionName } = db;
        try {
            const filter = {
                must: [
                    {
                        key: 'url',
                        match: {
                            value: url  // Exact match — must match getChunkHashesByUrlQdrant's filter
                        }
                    }
                ],
                must_not: [
                    {
                        key: 'is_metadata',
                        match: {
                            value: true
                        }
                    }
                ]
            };
            // Count first so callers can report how many chunks the delete removed
            // (Qdrant's delete-by-filter response doesn't include a count).
            let deletedCount = 0;
            try {
                const countResult = await client.count(collectionName, { filter, exact: true });
                deletedCount = countResult?.count ?? 0;
            } catch {
                // Count is informational only — never fail the delete over it
            }
            await DatabaseManager.retryTransientQdrant(
                () => client.delete(collectionName, { filter }),
                logger,
                `delete(${collectionName})`
            );
            logger.info(`Deleted chunks from Qdrant for URL ${url}`);
            return deletedCount;
        } catch (error) {
            // Rethrow so the failure propagates and the job exits non-zero.
            // A swallowed delete leaves stale chunks behind while the sync
            // reports success. Callers that treat deletion as best-effort
            // (e.g. 404 cleanup) wrap this call in their own try/catch.
            logger.error(`Error deleting chunks from Qdrant for URL ${url}:`, error);
            throw error;
        }
    }

    /**
     * Fetch all distinct URLs stored under a given URL prefix.
     * Used to pre-seed the crawl queue on re-runs so link discovery isn't lost
     * when pages are skipped via ETag matching.
     */
    static getStoredUrlsByPrefixSQLite(db: Database, urlPrefix: string): string[] {
        const stmt = db.prepare('SELECT DISTINCT url FROM vec_items WHERE url LIKE ? || \'%\'');
        const rows = stmt.all(urlPrefix) as { url: string }[];
        return rows.map(r => r.url);
    }

    static async getStoredUrlsByPrefixQdrant(db: QdrantDB, urlPrefix: string): Promise<string[]> {
        const { client, collectionName } = db;
        try {
            const filter = {
                must: [
                    {
                        key: 'url',
                        match: { text: urlPrefix }
                    }
                ],
                must_not: [
                    {
                        key: 'is_metadata',
                        match: { value: true }
                    }
                ]
            };
            const urls = new Set<string>();
            let offset: any = undefined;
            do {
                const currentOffset = offset;
                const response: any = await DatabaseManager.retryTransientQdrant(
                    () => client.scroll(collectionName, {
                        limit: 1000,
                        offset: currentOffset,
                        with_payload: { include: ['url'] },
                        with_vector: false,
                        filter
                    }),
                    undefined,
                    `scroll(${collectionName})`
                );
                for (const point of response.points ?? []) {
                    const url = (point as any).payload?.url as string;
                    if (url && url.startsWith(urlPrefix)) {
                        urls.add(url);
                    }
                }
                offset = response.next_page_offset;
            } while (offset !== null && offset !== undefined);
            return Array.from(urls);
        } catch (error) {
            return [];
        }
    }

    /**
     * Fetch all stored chunk content hashes for a given URL.
     * Returns a sorted array of hash strings for comparison.
     */
    static getChunkHashesByUrlSQLite(db: Database, url: string): string[] {
        const stmt = db.prepare('SELECT hash FROM vec_items WHERE url = ?');
        const rows = stmt.all(url) as { hash: string }[];
        return rows.map(r => r.hash).sort();
    }

    /**
     * Fetch all stored chunk content hashes for a given URL from Qdrant.
     * Returns a sorted array of hash strings for comparison.
     */
    static async getChunkHashesByUrlQdrant(db: QdrantDB, url: string): Promise<string[]> {
        const { client, collectionName } = db;
        try {
            const filter = {
                must: [
                    {
                        key: 'url',
                        match: { value: url }
                    }
                ],
                must_not: [
                    {
                        key: 'is_metadata',
                        match: { value: true }
                    }
                ]
            };
            const hashes: string[] = [];
            let offset: any = undefined;
            do {
                const currentOffset = offset;
                const response: any = await DatabaseManager.retryTransientQdrant(
                    () => client.scroll(collectionName, {
                        limit: 1000,
                        offset: currentOffset,
                        with_payload: { include: ['hash'] },
                        with_vector: false,
                        filter
                    }),
                    undefined,
                    `scroll(${collectionName})`
                );
                for (const point of response.points ?? []) {
                    const hash = (point as any).payload?.hash as string;
                    if (hash) hashes.push(hash);
                }
                offset = response.next_page_offset;
            } while (offset !== null && offset !== undefined);
            return hashes.sort();
        } catch (error) {
            // On error, return empty array so the caller treats it as "changed" (safe default)
            return [];
        }
    }

    // ─── Document fields of stored chunks ───────────────────────────────────

    /**
     * The stored chunks of the given documents, by URL. Throws when the database
     * cannot be read. Without `withText` the text is not read and stays empty.
     */
    static async getStoredChunks(dbConnection: DatabaseConnection, urls: string[], withText: boolean = true): Promise<Map<string, StoredChunk[]>> {
        const byUrl = new Map<string, StoredChunk[]>();
        const add = (id: string | number, row: any): void => {
            const chunk: StoredChunk = {
                id,
                url: row.url,
                hash: row.hash ?? '',
                chunk_index: typeof row.chunk_index === 'number' ? row.chunk_index : null,
                total_chunks: typeof row.total_chunks === 'number' ? row.total_chunks : null,
                heading_hierarchy: DatabaseManager.parseHierarchy(row.heading_hierarchy),
                content: row.content ?? '',
                fields: pickDocFields(row),
            };
            const chunks = byUrl.get(chunk.url);
            if (chunks) chunks.push(chunk);
            else byUrl.set(chunk.url, [chunk]);
        };
        if (urls.length === 0) return byUrl;

        const columns = ['url', 'hash', 'chunk_index', 'total_chunks', 'heading_hierarchy', ...(withText ? ['content'] : [])];
        if (dbConnection.type === 'sqlite') {
            const rows = dbConnection.db.prepare(`
                SELECT v.rowid AS id, ${columns.map((c) => `v.${c}`).join(', ')}, ${DOC_FIELD_NAMES.map((c) => `f.${c}`).join(', ')}
                FROM vec_items v ${this.SQLITE_DOC_FIELDS_JOIN}
                WHERE v.url IN (${urls.map(() => '?').join(', ')})
            `).all(...urls);
            for (const row of rows) add(row.id, row);
            return byUrl;
        }
        const filter = {
            must: [{ key: 'url', match: { any: urls } }],
            must_not: [{ key: 'is_metadata', match: { value: true } }],
        };
        for await (const points of DatabaseManager.scrollQdrant(dbConnection, filter, [...columns, ...DOC_FIELD_NAMES], 256)) {
            for (const point of points) add(point.id, point.payload ?? {});
        }
        return byUrl;
    }

    private static parseHierarchy(value: unknown): string[] {
        if (Array.isArray(value)) return value.map(String);
        try {
            const parsed = typeof value === 'string' ? JSON.parse(value) : [];
            return Array.isArray(parsed) ? parsed.map(String) : [];
        } catch {
            return [];
        }
    }

    /** Reads every matching point, one page at a time. */
    private static async *scrollQdrant(db: QdrantDB, filter: any, fields: string[], limit: number): AsyncGenerator<any[]> {
        let offset: any = undefined;
        do {
            const currentOffset = offset;
            const page: any = await DatabaseManager.retryTransientQdrant(
                () => db.client.scroll(db.collectionName, {
                    limit,
                    offset: currentOffset,
                    with_payload: { include: fields },
                    with_vector: false,
                    filter,
                }),
                undefined,
                `scroll(${db.collectionName})`
            );
            yield page?.points ?? [];
            offset = page?.next_page_offset;
        } while (offset !== null && offset !== undefined);
    }

    /**
     * Chunks that no version with document fields has written yet, in pages.
     * doc_kind is the marker, because every source type sets it. The prefix or
     * the product keeps a shared database's other sources out.
     */
    static async *chunksWithoutDocKind(
        dbConnection: DatabaseConnection,
        source: { urlPrefix: string } | { product_name: string; version: string }
    ): AsyncGenerator<Array<{ id: string | number; url: string; section: string }>> {
        const inSource = (row: any): boolean => !('urlPrefix' in source) || String(row?.url ?? '').startsWith(source.urlPrefix);
        if (dbConnection.type === 'sqlite') {
            const [where, params] = 'urlPrefix' in source
                ? [`substr(v.url, 1, ?) = ?`, [source.urlPrefix.length, source.urlPrefix]]
                : [`v.product_name = ? AND v.version = ?`, [source.product_name, source.version]];
            yield dbConnection.db.prepare(`
                SELECT v.rowid AS id, v.url, v.section
                FROM vec_items v ${this.SQLITE_DOC_FIELDS_JOIN}
                WHERE ${where} AND f.doc_kind IS NULL
            `).all(...params);
            return;
        }
        const filter = {
            must: [
                { is_empty: { key: 'doc_kind' } },
                ...('urlPrefix' in source
                    ? [{ key: 'url', match: { text: source.urlPrefix } }]
                    : [
                        { key: 'product_name', match: { value: source.product_name } },
                        { key: 'version', match: { value: source.version } },
                    ]),
            ],
            must_not: [{ key: 'is_metadata', match: { value: true } }],
        };
        for await (const points of DatabaseManager.scrollQdrant(dbConnection, filter, ['url', 'section'], 1000)) {
            yield points
                .filter((point) => inSource(point.payload))
                .map((point) => ({ id: point.id, url: point.payload.url, section: point.payload.section ?? '' }));
        }
    }

    static readonly QDRANT_PAYLOAD_OPERATIONS = 100;

    /**
     * Makes the document fields of stored chunks equal to `fields`, and leaves
     * everything else (text, vectors, created_at) as it is. A chunk that already
     * has these fields is not written.
     * @returns how many chunks were written
     */
    static async writeDocFields(
        dbConnection: DatabaseConnection,
        changes: Array<{ chunk: Pick<StoredChunk, 'id' | 'fields'>; fields: DocFields }>
    ): Promise<number> {
        const differing = changes.filter(({ chunk, fields }) =>
            DOC_FIELD_NAMES.some((name) => (chunk.fields[name] ?? '') !== (fields[name] ?? '')));
        if (differing.length === 0) return 0;

        if (dbConnection.type === 'sqlite') {
            const db: Database = dbConnection.db;
            const upsert = db.prepare(this.docFieldsUpsertSQL(
                `SELECT url, chunk_index, chunk_id, ${DOC_FIELD_NAMES.map(() => '?').join(', ')} FROM vec_items WHERE rowid = ?`
            ));
            db.transaction(() => {
                for (const { chunk, fields } of differing) upsert.run(...this.docFieldValues(fields), chunk.id);
            })();
            return differing.length;
        }

        // Most chunks of a document change in the same way: one operation each.
        // set_payload adds keys; it must never be overwrite_payload, which
        // would drop the chunk text.
        const operations = new Map<string, any>();
        const addTo = (operation: 'set_payload' | 'delete_payload', body: object, id: string | number): void => {
            const key = operation + JSON.stringify(body);
            const existing = operations.get(key);
            if (existing) existing[operation].points.push(id);
            else operations.set(key, { [operation]: { ...body, points: [id] } });
        };
        for (const { chunk, fields } of differing) {
            const names = DOC_FIELD_NAMES.filter((name) => (chunk.fields[name] ?? '') !== (fields[name] ?? ''));
            const set = names.filter((name) => fields[name]);
            const unset = names.filter((name) => !fields[name]);
            if (set.length > 0) addTo('set_payload', { payload: Object.fromEntries(set.map((name) => [name, fields[name]])) }, chunk.id);
            if (unset.length > 0) addTo('delete_payload', { keys: unset }, chunk.id);
        }
        const all = [...operations.values()];
        for (let i = 0; i < all.length; i += DatabaseManager.QDRANT_PAYLOAD_OPERATIONS) {
            await DatabaseManager.retryTransientQdrant(
                () => dbConnection.client.batchUpdate(dbConnection.collectionName, {
                    wait: true,
                    operations: all.slice(i, i + DatabaseManager.QDRANT_PAYLOAD_OPERATIONS),
                }),
                undefined,
                `batchUpdate(${dbConnection.collectionName})`
            );
        }
        return differing.length;
    }

    /**
     * Brings the document fields of an unchanged document up to date. `chunks`
     * has the same texts as the stored chunks; the same text can occur twice in
     * a document, so the position decides between equal hashes.
     * @returns how many chunks were written
     */
    static async updateDocFields(
        dbConnection: DatabaseConnection,
        url: string,
        chunks: Array<{ hash: string; chunk: DocumentChunk }>
    ): Promise<number> {
        const stored = (await this.getStoredChunks(dbConnection, [url], false)).get(url) ?? [];
        const changes = stored.flatMap((storedChunk) => {
            const sameText = chunks.filter(({ hash }) => hash === storedChunk.hash);
            const match = sameText.find(({ chunk }) => chunk.metadata.chunk_index === storedChunk.chunk_index) ?? sameText[0];
            return match ? [{ chunk: storedChunk, fields: pickDocFields(match.chunk.metadata) }] : [];
        });
        return this.writeDocFields(dbConnection, changes);
    }

    static removeObsoleteFilesSQLite(
        db: Database,
        processedFiles: Set<string>,
        pathConfig: { path: string; url_rewrite_prefix?: string } | string,
        logger: Logger
    ): { items: number; chunks: number } {
        const getChunksForPathStmt = db.prepare(`
            SELECT chunk_id, url FROM vec_items
            WHERE url LIKE ? || '%'
        `);
        const deleteChunkStmt = db.prepare(`DELETE FROM vec_items WHERE chunk_id = ?`);
        
        // Determine if we're using URL rewriting or direct file paths
        const isRewriteMode = typeof pathConfig === 'object' && pathConfig.url_rewrite_prefix;
        
        // Set up the URL prefix for searching
        let urlPrefix: string;
        if (isRewriteMode) {
            // Handle URL rewriting case
            urlPrefix = (pathConfig as { path: string; url_rewrite_prefix?: string }).url_rewrite_prefix || '';
            urlPrefix = urlPrefix.endsWith('/') ? urlPrefix.slice(0, -1) : urlPrefix;
        } else {
            // Handle direct file path case
            const dirPrefix = typeof pathConfig === 'string' ? pathConfig : pathConfig.path;
            const cleanedDirPrefix = dirPrefix.replace(/^\.\/+/, '');
            urlPrefix = `file://${cleanedDirPrefix}`;
        }
        
        logger.debug(`Searching for chunks with URL prefix: ${urlPrefix}`);
        const existingChunks = getChunksForPathStmt.all(urlPrefix) as { chunk_id: string; url: string }[];
        let deletedCount = 0;
        const deletedUrls = new Set<string>();

        const transaction = db.transaction(() => {
            for (const { chunk_id, url } of existingChunks) {
                // Skip if it's not from our URL prefix (safety check)
                if (!url.startsWith(urlPrefix)) continue;
                
                let filePath: string;
                let shouldDelete = false;
                
                if (isRewriteMode) {
                    // URL rewrite mode: extract relative path and construct full file path
                    const config = pathConfig as { path: string; url_rewrite_prefix?: string };
                    const relativePath = url.substring(urlPrefix.length + 1); // +1 for the '/'
                    filePath = path.join(config.path, relativePath);
                    shouldDelete = !processedFiles.has(filePath);
                } else {
                    // Direct file path mode: remove file:// prefix to match with processedFiles
                    filePath = url.substring(7); // Remove 'file://' prefix
                    shouldDelete = !processedFiles.has(filePath);
                }
                
                if (shouldDelete) {
                    logger.debug(`Deleting obsolete chunk from SQLite: ${chunk_id.substring(0, 8)}... (File not processed: ${filePath})`);
                    deleteChunkStmt.run(chunk_id);
                    deletedCount++;
                    deletedUrls.add(url);
                }
            }
        });
        transaction();

        logger.info(`Deleted ${deletedCount} obsolete chunks from SQLite for URL prefix ${urlPrefix}`);
        return { items: deletedUrls.size, chunks: deletedCount };
    }

    static async removeObsoleteFilesQdrant(
        db: QdrantDB,
        processedFiles: Set<string>,
        pathConfig: { path: string; url_rewrite_prefix?: string } | string,
        logger: Logger
    ): Promise<{ items: number; chunks: number }> {
        const { client, collectionName } = db;
        try {
            // Determine if we're using URL rewriting or direct file paths
            const isRewriteMode = typeof pathConfig === 'object' && pathConfig.url_rewrite_prefix;
            
            // Set up the URL prefix for searching
            let urlPrefix: string;
            if (isRewriteMode) {
                // Handle URL rewriting case
                urlPrefix = (pathConfig as { path: string; url_rewrite_prefix?: string }).url_rewrite_prefix || '';
                urlPrefix = urlPrefix.endsWith('/') ? urlPrefix.slice(0, -1) : urlPrefix;
            } else {
                // Handle direct file path case
                const dirPrefix = typeof pathConfig === 'string' ? pathConfig : pathConfig.path;
                const cleanedDirPrefix = dirPrefix.replace(/^\.\/+/, '');
                urlPrefix = `file://${cleanedDirPrefix}`;
            }
            
            logger.debug(`Checking for obsolete chunks with URL prefix: ${urlPrefix}`);

            // Scroll through ALL matching points via next_page_offset. A single
            // capped scroll would only examine the first page, so obsolete
            // chunks beyond it (in collections larger than the page limit) would
            // never be removed.
            const filter = {
                must: [
                    {
                        key: "url",
                        match: {
                            text: urlPrefix
                        }
                    }
                ],
                must_not: [
                    {
                        key: "is_metadata",
                        match: {
                            value: true
                        }
                    }
                ]
            };

            const obsoletePointIds: any[] = [];
            const obsoleteUrls = new Set<string>();
            let offset: any = undefined;
            do {
                const currentOffset = offset;
                const response: any = await DatabaseManager.retryTransientQdrant(
                    () => client.scroll(collectionName, {
                        limit: 1000,
                        offset: currentOffset,
                        with_payload: true,
                        with_vector: false,
                        filter
                    }),
                    logger,
                    `scroll(${collectionName})`
                );

                for (const point of response.points) {
                    const url = point.payload?.url;
                    // Double check it's not a metadata record
                    if (point.payload?.is_metadata === true) {
                        continue;
                    }

                    if (!url || !url.startsWith(urlPrefix)) {
                        continue;
                    }

                    let filePath: string;

                    if (isRewriteMode) {
                        // URL rewrite mode: extract relative path and construct full file path
                        const config = pathConfig as { path: string; url_rewrite_prefix?: string };
                        const relativePath = url.substring(urlPrefix.length + 1); // +1 for the '/'
                        filePath = path.join(config.path, relativePath);
                    } else {
                        // Direct file path mode: remove file:// prefix to match with processedFiles
                        filePath = url.startsWith('file://') ? url.substring(7) : '';
                    }

                    if (filePath && !processedFiles.has(filePath)) {
                        obsoletePointIds.push(point.id);
                        obsoleteUrls.add(url);
                    }
                }

                offset = response.next_page_offset;
            } while (offset !== null && offset !== undefined);

            if (obsoletePointIds.length > 0) {
                await DatabaseManager.retryTransientQdrant(
                    () => client.delete(collectionName, {
                        points: obsoletePointIds,
                    }),
                    logger,
                    `delete(${collectionName})`
                );
                logger.info(`Deleted ${obsoletePointIds.length} obsolete chunks from Qdrant for URL prefix ${urlPrefix}`);
            } else {
                logger.info(`No obsolete chunks to delete from Qdrant for URL prefix ${urlPrefix}`);
            }
            return { items: obsoleteUrls.size, chunks: obsoletePointIds.length };
        } catch (error) {
            // Rethrow so a failed cleanup fails the job instead of silently
            // leaving orphans behind (idempotent — retried cleanly next run).
            logger.error(`Error removing obsolete chunks from Qdrant:`, error);
            throw error;
        }
    }
}
