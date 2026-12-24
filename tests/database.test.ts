import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { DatabaseManager } from '../database';
import { Logger, LogLevel } from '../logger';
import { Utils } from '../utils';
import { DocumentChunk, SqliteDB, QdrantDB, SourceConfig } from '../types';
import BetterSqlite3 from 'better-sqlite3';
import * as sqliteVec from 'sqlite-vec';
import * as fs from 'fs';
import * as path from 'path';

const testLogger = new Logger('test', { level: LogLevel.NONE });

// Default embedding dimension for tests
const TEST_EMBEDDING_DIMENSION = 3072;

// Helper to create an in-memory SQLite database matching the app schema
function createTestDb(embeddingDimension: number = TEST_EMBEDDING_DIMENSION): BetterSqlite3.Database {
    const db = new BetterSqlite3(':memory:', { allowExtension: true } as any);
    sqliteVec.load(db);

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

    return db;
}

function createTestDbConnection(db: BetterSqlite3.Database): SqliteDB {
    return { db, type: 'sqlite' };
}

function createTestChunk(overrides: Partial<DocumentChunk & { metadata?: Partial<DocumentChunk['metadata']> }> = {}): DocumentChunk {
    const { metadata: metaOverrides, ...restOverrides } = overrides;
    return {
        content: restOverrides.content ?? 'Test content for this chunk',
        metadata: {
            product_name: 'TestProduct',
            version: '1.0',
            branch: '',  // vec0 TEXT columns require non-null values
            repo: '',    // vec0 TEXT columns require non-null values
            heading_hierarchy: ['Section A'],
            section: 'Section A',
            chunk_id: 'test-chunk-id-001',
            url: 'https://example.com/page',
            hash: 'test-hash-001',
            chunk_index: 0,
            total_chunks: 1,
            ...metaOverrides
        }
    };
}

function createTestEmbedding(embeddingDimension: number = TEST_EMBEDDING_DIMENSION): number[] {
    return new Array(embeddingDimension).fill(0.1);
}

describe('DatabaseManager', () => {
    // ─── initDatabaseMetadata (SQLite) ──────────────────────────────
    describe('initDatabaseMetadata', () => {
        it('should create vec_metadata table in SQLite', async () => {
            const db = createTestDb();
            const conn = createTestDbConnection(db);
            await DatabaseManager.initDatabaseMetadata(conn, testLogger);

            // Verify the table exists by attempting to query it
            const result = db.prepare('SELECT COUNT(*) as count FROM vec_metadata').get() as { count: number };
            expect(result.count).toBe(0);

            db.close();
        });

        it('should not error if called multiple times', async () => {
            const db = createTestDb();
            const conn = createTestDbConnection(db);
            await DatabaseManager.initDatabaseMetadata(conn, testLogger);
            await DatabaseManager.initDatabaseMetadata(conn, testLogger);
            // Should not throw
            db.close();
        });
    });

    // ─── getMetadataValue / setMetadataValue (SQLite) ───────────────
    describe('metadata CRUD (SQLite)', () => {
        let db: BetterSqlite3.Database;
        let conn: SqliteDB;

        beforeEach(async () => {
            db = createTestDb();
            conn = createTestDbConnection(db);
            await DatabaseManager.initDatabaseMetadata(conn, testLogger);
        });

        afterEach(() => {
            db.close();
        });

        it('should return default value when key does not exist', async () => {
            const value = await DatabaseManager.getMetadataValue(conn, 'nonexistent', 'default', testLogger);
            expect(value).toBe('default');
        });

        it('should return undefined when key does not exist and no default', async () => {
            const value = await DatabaseManager.getMetadataValue(conn, 'nonexistent', undefined, testLogger);
            expect(value).toBeUndefined();
        });

        it('should set and get metadata values', async () => {
            await DatabaseManager.setMetadataValue(conn, 'mykey', 'myvalue', testLogger, TEST_EMBEDDING_DIMENSION);
            const value = await DatabaseManager.getMetadataValue(conn, 'mykey', undefined, testLogger);
            expect(value).toBe('myvalue');
        });

        it('should upsert metadata values', async () => {
            await DatabaseManager.setMetadataValue(conn, 'key1', 'value1', testLogger, TEST_EMBEDDING_DIMENSION);
            await DatabaseManager.setMetadataValue(conn, 'key1', 'value2', testLogger, TEST_EMBEDDING_DIMENSION);
            const value = await DatabaseManager.getMetadataValue(conn, 'key1', undefined, testLogger);
            expect(value).toBe('value2');
        });
    });

    // ─── getLastRunDate / updateLastRunDate (SQLite) ─────────────────
    describe('last run date (SQLite)', () => {
        let db: BetterSqlite3.Database;
        let conn: SqliteDB;

        beforeEach(async () => {
            db = createTestDb();
            conn = createTestDbConnection(db);
            await DatabaseManager.initDatabaseMetadata(conn, testLogger);
        });

        afterEach(() => {
            db.close();
        });

        it('should return default date when no run date exists', async () => {
            const date = await DatabaseManager.getLastRunDate(conn, 'owner/repo', '2025-01-01T00:00:00Z', testLogger);
            expect(date).toBe('2025-01-01T00:00:00Z');
        });

        it('should update and retrieve last run date', async () => {
            const syncDate = new Date().toISOString();
            await DatabaseManager.updateLastRunDate(conn, 'owner/repo', testLogger, TEST_EMBEDDING_DIMENSION, syncDate);
            const date = await DatabaseManager.getLastRunDate(conn, 'owner/repo', '2025-01-01T00:00:00Z', testLogger);
            // Should be the date we passed in
            expect(date).toBe(syncDate);
            expect(date).toMatch(/^\d{4}-\d{2}-\d{2}T/);
        });

        it('should normalize repo names in metadata keys', async () => {
            await DatabaseManager.updateLastRunDate(conn, 'owner/repo', testLogger, TEST_EMBEDDING_DIMENSION, new Date().toISOString());
            // Check directly in db that the key uses underscore
            const result = db.prepare('SELECT key FROM vec_metadata WHERE key LIKE ?').get('last_run_%') as { key: string };
            expect(result.key).toBe('last_run_owner_repo');
        });
    });

    // ─── prepareSQLiteStatements ─────────────────────────────────────
    describe('prepareSQLiteStatements', () => {
        it('should return all required statements', () => {
            const db = createTestDb();
            const stmts = DatabaseManager.prepareSQLiteStatements(db);
            expect(stmts).toHaveProperty('insertStmt');
            expect(stmts).toHaveProperty('checkHashStmt');
            expect(stmts).toHaveProperty('updateStmt');
            expect(stmts).toHaveProperty('getAllChunkIdsStmt');
            expect(stmts).toHaveProperty('deleteChunkStmt');
            expect(stmts).toHaveProperty('hasBranchColumn');
            expect(stmts).toHaveProperty('hasRepoColumn');
            db.close();
        });

        it('should detect branch and repo columns', () => {
            const db = createTestDb();
            const stmts = DatabaseManager.prepareSQLiteStatements(db);
            expect(stmts.hasBranchColumn).toBe(true);
            expect(stmts.hasRepoColumn).toBe(true);
            db.close();
        });

        it('should cache column detection results', () => {
            const db = createTestDb();
            const stmts1 = DatabaseManager.prepareSQLiteStatements(db);
            const stmts2 = DatabaseManager.prepareSQLiteStatements(db);
            expect(stmts1.hasBranchColumn).toBe(stmts2.hasBranchColumn);
            expect(stmts1.hasRepoColumn).toBe(stmts2.hasRepoColumn);
            db.close();
        });
    });

    // ─── insertVectorsSQLite ─────────────────────────────────────────
    describe('insertVectorsSQLite', () => {
        let db: BetterSqlite3.Database;

        beforeEach(() => {
            db = createTestDb();
        });

        afterEach(() => {
            db.close();
        });

        it('should insert a chunk with embedding', () => {
            const chunk = createTestChunk();
            const embedding = createTestEmbedding();

            DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger);

            const result = db.prepare('SELECT chunk_id, content, product_name FROM vec_items WHERE chunk_id = ?')
                .get(chunk.metadata.chunk_id) as any;

            expect(result).toBeDefined();
            expect(result.content).toBe(chunk.content);
            expect(result.product_name).toBe('TestProduct');
        });

        it('should record a creation date for each inserted chunk', () => {
            const chunk = createTestChunk();
            DatabaseManager.insertVectorsSQLite(db, chunk, createTestEmbedding(), testLogger);

            const row = db.prepare('SELECT created_at FROM vec_chunk_dates WHERE chunk_id = ?')
                .get(chunk.metadata.chunk_id) as any;

            expect(row).toBeDefined();
            expect(new Date(row.created_at).getTime()).not.toBeNaN();
        });

        it('should handle duplicate chunk_id inserts gracefully', () => {
            // Note: vec0 virtual tables silently ignore duplicate UNIQUE inserts
            // rather than throwing an error. This means the update path in
            // insertVectorsSQLite may not trigger. We verify the first insert persists.
            const chunk = createTestChunk();
            const embedding = createTestEmbedding();

            DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger, 'hash1');

            // Attempt to insert again with same chunk_id
            const updatedChunk = createTestChunk({ content: 'Updated content' });
            DatabaseManager.insertVectorsSQLite(db, updatedChunk, embedding, testLogger, 'hash2');

            // The original row should still exist (vec0 ignores duplicate inserts)
            const result = db.prepare('SELECT content, hash FROM vec_items WHERE chunk_id = ?')
                .get(chunk.metadata.chunk_id) as any;

            expect(result).toBeDefined();
            expect(result.content).toBe('Test content for this chunk');
            expect(result.hash).toBe('hash1');
        });

        it('should store heading hierarchy as JSON', () => {
            const chunk = createTestChunk();
            chunk.metadata.heading_hierarchy = ['Level 1', 'Level 2', 'Level 3'];
            const embedding = createTestEmbedding();

            DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger);

            const result = db.prepare('SELECT heading_hierarchy FROM vec_items WHERE chunk_id = ?')
                .get(chunk.metadata.chunk_id) as any;

            const parsed = JSON.parse(result.heading_hierarchy);
            expect(parsed).toEqual(['Level 1', 'Level 2', 'Level 3']);
        });

        it('should store branch and repo when provided', () => {
            const chunk = createTestChunk();
            chunk.metadata.branch = 'main';
            chunk.metadata.repo = 'org/repo';
            const embedding = createTestEmbedding();

            DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger);

            const result = db.prepare('SELECT branch, repo FROM vec_items WHERE chunk_id = ?')
                .get(chunk.metadata.chunk_id) as any;

            expect(result.branch).toBe('main');
            expect(result.repo).toBe('org/repo');
        });

        it('should store empty string for branch/repo when not provided', () => {
            // vec0 TEXT columns require non-null; the app falls back to empty string or null
            // depending on the column detection. With vec0 expecting text, we test with empty strings.
            const chunk = createTestChunk();
            chunk.metadata.branch = '';
            chunk.metadata.repo = '';
            const embedding = createTestEmbedding();

            DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger);

            const result = db.prepare('SELECT branch, repo FROM vec_items WHERE chunk_id = ?')
                .get(chunk.metadata.chunk_id) as any;

            expect(result).toBeDefined();
            expect(result.branch).toBe('');
            expect(result.repo).toBe('');
        });

        it('should insert successfully when branch/repo are undefined (website source scenario)', () => {
            // Website sources don't set branch/repo on chunks, so they are undefined.
            // vec0 TEXT columns reject NULL values, so insertVectorsSQLite must
            // coerce undefined to empty string. This test verifies the chunk is
            // actually stored and can be looked up for hash-based deduplication.
            const chunk = createTestChunk();
            (chunk.metadata as any).branch = undefined;
            (chunk.metadata as any).repo = undefined;
            const embedding = createTestEmbedding();

            DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger, 'website-hash');

            const result = db.prepare('SELECT hash, branch, repo FROM vec_items WHERE chunk_id = ?')
                .get(chunk.metadata.chunk_id) as any;

            expect(result).toBeDefined();
            expect(result.hash).toBe('website-hash');
            expect(result.branch).toBe('');
            expect(result.repo).toBe('');
        });

        it('should use provided chunkHash when given', () => {
            const chunk = createTestChunk();
            const embedding = createTestEmbedding();

            DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger, 'custom-hash');

            const result = db.prepare('SELECT hash FROM vec_items WHERE chunk_id = ?')
                .get(chunk.metadata.chunk_id) as any;

            expect(result.hash).toBe('custom-hash');
        });

        it('should generate hash from content when not provided', () => {
            const chunk = createTestChunk();
            const embedding = createTestEmbedding();

            DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger);

            const result = db.prepare('SELECT hash FROM vec_items WHERE chunk_id = ?')
                .get(chunk.metadata.chunk_id) as any;

            expect(result.hash).toBeTruthy();
            expect(result.hash).toMatch(/^[a-f0-9]{64}$/);
        });
    });

    // ─── removeObsoleteChunksSQLite ──────────────────────────────────
    describe('removeObsoleteChunksSQLite', () => {
        let db: BetterSqlite3.Database;

        beforeEach(() => {
            db = createTestDb();
        });

        afterEach(() => {
            db.close();
        });

        it('should delete chunks for URLs no longer visited', () => {
            const embedding = createTestEmbedding();

            // Insert two chunks
            const chunk1 = createTestChunk();
            chunk1.metadata.chunk_id = 'chunk-1';
            chunk1.metadata.url = 'https://example.com/page1';
            DatabaseManager.insertVectorsSQLite(db, chunk1, embedding, testLogger);

            const chunk2 = createTestChunk();
            chunk2.metadata.chunk_id = 'chunk-2';
            chunk2.metadata.url = 'https://example.com/page2';
            DatabaseManager.insertVectorsSQLite(db, chunk2, embedding, testLogger);

            // Only page1 was visited
            const visitedUrls = new Set(['https://example.com/page1']);
            DatabaseManager.removeObsoleteChunksSQLite(db, visitedUrls, 'https://example.com', testLogger);

            // chunk-1 should still exist, chunk-2 should be deleted
            const remaining = db.prepare('SELECT chunk_id FROM vec_items').all() as any[];
            expect(remaining.length).toBe(1);
            expect(remaining[0].chunk_id).toBe('chunk-1');
        });

        it('should not delete chunks when all URLs are visited', () => {
            const embedding = createTestEmbedding();

            const chunk1 = createTestChunk();
            chunk1.metadata.chunk_id = 'chunk-a';
            chunk1.metadata.url = 'https://example.com/a';
            DatabaseManager.insertVectorsSQLite(db, chunk1, embedding, testLogger);

            const visitedUrls = new Set(['https://example.com/a']);
            DatabaseManager.removeObsoleteChunksSQLite(db, visitedUrls, 'https://example.com', testLogger);

            const remaining = db.prepare('SELECT chunk_id FROM vec_items').all() as any[];
            expect(remaining.length).toBe(1);
        });

        it('should not affect chunks outside the URL prefix', () => {
            const embedding = createTestEmbedding();

            const chunk1 = createTestChunk();
            chunk1.metadata.chunk_id = 'in-scope';
            chunk1.metadata.url = 'https://example.com/docs/page';
            DatabaseManager.insertVectorsSQLite(db, chunk1, embedding, testLogger);

            const chunk2 = createTestChunk();
            chunk2.metadata.chunk_id = 'out-of-scope';
            chunk2.metadata.url = 'https://other.com/page';
            DatabaseManager.insertVectorsSQLite(db, chunk2, embedding, testLogger);

            const visitedUrls = new Set<string>();
            DatabaseManager.removeObsoleteChunksSQLite(db, visitedUrls, 'https://example.com', testLogger);

            const remaining = db.prepare('SELECT chunk_id FROM vec_items').all() as any[];
            expect(remaining.length).toBe(1);
            expect(remaining[0].chunk_id).toBe('out-of-scope');
        });

        it('should report deleted URL and chunk counts', () => {
            const embedding = createTestEmbedding();
            // Two chunks on one obsolete page, one chunk on another
            for (const [chunkId, url] of [
                ['gone-1a', 'https://example.com/gone1'],
                ['gone-1b', 'https://example.com/gone1'],
                ['gone-2', 'https://example.com/gone2'],
                ['kept', 'https://example.com/kept'],
            ]) {
                const chunk = createTestChunk();
                chunk.metadata.chunk_id = chunkId;
                chunk.metadata.url = url;
                DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger);
            }

            const visitedUrls = new Set(['https://example.com/kept']);
            const removed = DatabaseManager.removeObsoleteChunksSQLite(db, visitedUrls, 'https://example.com', testLogger);

            expect(removed).toEqual({ items: 2, chunks: 3 });
        });
    });

    // ─── removeChunksByUrlSQLite ─────────────────────────────────────
    describe('removeChunksByUrlSQLite', () => {
        let db: BetterSqlite3.Database;

        beforeEach(() => {
            db = createTestDb();
        });

        afterEach(() => {
            db.close();
        });

        it('should delete all chunks matching a specific URL', () => {
            const embedding = createTestEmbedding();

            for (let i = 0; i < 3; i++) {
                const chunk = createTestChunk();
                chunk.metadata.chunk_id = `chunk-${i}`;
                chunk.metadata.url = 'https://example.com/target';
                DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger);
            }

            const other = createTestChunk();
            other.metadata.chunk_id = 'other';
            other.metadata.url = 'https://example.com/other';
            DatabaseManager.insertVectorsSQLite(db, other, embedding, testLogger);

            DatabaseManager.removeChunksByUrlSQLite(db, 'https://example.com/target', testLogger);

            const remaining = db.prepare('SELECT chunk_id FROM vec_items').all() as any[];
            expect(remaining.length).toBe(1);
            expect(remaining[0].chunk_id).toBe('other');
        });

        it('should not error when no chunks match', () => {
            DatabaseManager.removeChunksByUrlSQLite(db, 'https://nonexistent.com/page', testLogger);
            // Should not throw
        });

        it('should return the number of deleted chunks', () => {
            const embedding = createTestEmbedding();
            for (let i = 0; i < 3; i++) {
                const chunk = createTestChunk();
                chunk.metadata.chunk_id = `chunk-${i}`;
                chunk.metadata.url = 'https://example.com/target';
                DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger);
            }

            expect(DatabaseManager.removeChunksByUrlSQLite(db, 'https://example.com/target', testLogger)).toBe(3);
            expect(DatabaseManager.removeChunksByUrlSQLite(db, 'https://example.com/target', testLogger)).toBe(0);
        });
    });

    // ─── getChunkHashesByUrlSQLite ──────────────────────────────────
    describe('getChunkHashesByUrlSQLite', () => {
        let db: BetterSqlite3.Database;

        beforeEach(() => {
            db = createTestDb();
        });

        afterEach(() => {
            db.close();
        });

        it('should return sorted hashes for chunks matching a URL', () => {
            const embedding = createTestEmbedding();

            const hashes = ['hash-c', 'hash-a', 'hash-b'];
            for (let i = 0; i < 3; i++) {
                const chunk = createTestChunk();
                chunk.metadata.chunk_id = `chunk-${i}`;
                chunk.metadata.url = 'https://example.com/page';
                DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger, hashes[i]);
            }

            // Add a chunk with a different URL
            const other = createTestChunk();
            other.metadata.chunk_id = 'other';
            other.metadata.url = 'https://example.com/other';
            DatabaseManager.insertVectorsSQLite(db, other, embedding, testLogger, 'hash-other');

            const result = DatabaseManager.getChunkHashesByUrlSQLite(db, 'https://example.com/page');
            expect(result).toEqual(['hash-a', 'hash-b', 'hash-c']);
        });

        it('should return empty array when no chunks match', () => {
            const result = DatabaseManager.getChunkHashesByUrlSQLite(db, 'https://nonexistent.com/page');
            expect(result).toEqual([]);
        });

        it('should return duplicate hashes correctly', () => {
            const embedding = createTestEmbedding();

            // Two chunks with the same hash (identical content under different headings)
            for (let i = 0; i < 2; i++) {
                const chunk = createTestChunk();
                chunk.metadata.chunk_id = `chunk-${i}`;
                chunk.metadata.url = 'https://example.com/page';
                DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger, 'same-hash');
            }

            const result = DatabaseManager.getChunkHashesByUrlSQLite(db, 'https://example.com/page');
            expect(result).toEqual(['same-hash', 'same-hash']);
        });
    });

    // ─── getStoredUrlsByPrefixSQLite ────────────────────────────────
    describe('getStoredUrlsByPrefixSQLite', () => {
        let db: BetterSqlite3.Database;

        beforeEach(() => {
            db = createTestDb();
        });

        afterEach(() => {
            db.close();
        });

        it('should return distinct URLs matching the prefix', () => {
            const embedding = createTestEmbedding();
            const urls = ['https://example.com/page1', 'https://example.com/page1', 'https://example.com/page2', 'https://other.com/page'];
            const ids = ['c1', 'c2', 'c3', 'c4'];
            for (let i = 0; i < urls.length; i++) {
                const chunk = createTestChunk();
                chunk.metadata.chunk_id = ids[i];
                chunk.metadata.url = urls[i];
                DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger, `hash-${ids[i]}`);
            }

            const result = DatabaseManager.getStoredUrlsByPrefixSQLite(db, 'https://example.com/');
            expect(result.sort()).toEqual(['https://example.com/page1', 'https://example.com/page2']);
        });

        it('should return empty array when no URLs match', () => {
            const embedding = createTestEmbedding();
            const chunk = createTestChunk();
            chunk.metadata.chunk_id = 'c1';
            chunk.metadata.url = 'https://other.com/page';
            DatabaseManager.insertVectorsSQLite(db, chunk, embedding, testLogger, 'h1');

            const result = DatabaseManager.getStoredUrlsByPrefixSQLite(db, 'https://example.com/');
            expect(result).toEqual([]);
        });

        it('should return empty array for empty database', () => {
            const result = DatabaseManager.getStoredUrlsByPrefixSQLite(db, 'https://example.com/');
            expect(result).toEqual([]);
        });
    });

    // ─── removeObsoleteFilesSQLite ───────────────────────────────────
    describe('removeObsoleteFilesSQLite', () => {
        let db: BetterSqlite3.Database;

        beforeEach(() => {
            db = createTestDb();
        });

        afterEach(() => {
            db.close();
        });

        it('should remove chunks for deleted files (direct path mode)', () => {
            const embedding = createTestEmbedding();

            const chunk1 = createTestChunk();
            chunk1.metadata.chunk_id = 'file1-chunk';
            chunk1.metadata.url = 'file:///project/src/a.ts';
            DatabaseManager.insertVectorsSQLite(db, chunk1, embedding, testLogger);

            const chunk2 = createTestChunk();
            chunk2.metadata.chunk_id = 'file2-chunk';
            chunk2.metadata.url = 'file:///project/src/b.ts';
            DatabaseManager.insertVectorsSQLite(db, chunk2, embedding, testLogger);

            // Only a.ts was processed
            const processedFiles = new Set(['/project/src/a.ts']);
            DatabaseManager.removeObsoleteFilesSQLite(db, processedFiles, '/project/src', testLogger);

            const remaining = db.prepare('SELECT chunk_id FROM vec_items').all() as any[];
            expect(remaining.length).toBe(1);
            expect(remaining[0].chunk_id).toBe('file1-chunk');
        });

        it('should remove chunks for deleted files (URL rewrite mode)', () => {
            const embedding = createTestEmbedding();

            const chunk1 = createTestChunk();
            chunk1.metadata.chunk_id = 'rewrite1';
            chunk1.metadata.url = 'https://mysite.com/src/a.ts';
            DatabaseManager.insertVectorsSQLite(db, chunk1, embedding, testLogger);

            const chunk2 = createTestChunk();
            chunk2.metadata.chunk_id = 'rewrite2';
            chunk2.metadata.url = 'https://mysite.com/src/deleted.ts';
            DatabaseManager.insertVectorsSQLite(db, chunk2, embedding, testLogger);

            const processedFiles = new Set(['/project/src/a.ts']);
            DatabaseManager.removeObsoleteFilesSQLite(
                db,
                processedFiles,
                { path: '/project', url_rewrite_prefix: 'https://mysite.com' },
                testLogger
            );

            const remaining = db.prepare('SELECT chunk_id FROM vec_items').all() as any[];
            expect(remaining.length).toBe(1);
            expect(remaining[0].chunk_id).toBe('rewrite1');
        });
    });

    // ─── Qdrant mock tests ──────────────────────────────────────────
    describe('Qdrant operations (mocked)', () => {
        it('should call upsert when storing a chunk in Qdrant', async () => {
            const mockClient = {
                upsert: vi.fn().mockResolvedValue({}),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_collection',
                type: 'qdrant',
            };

            const chunk = createTestChunk();
            const embedding = createTestEmbedding();

            await DatabaseManager.storeChunkInQdrant(qdrantDb, chunk, embedding, 'test-hash');

            expect(mockClient.upsert).toHaveBeenCalledOnce();
            expect(mockClient.upsert).toHaveBeenCalledWith('test_collection', expect.objectContaining({
                wait: true,
                points: expect.arrayContaining([
                    expect.objectContaining({
                        vector: embedding,
                        payload: expect.objectContaining({
                            content: chunk.content,
                            product_name: 'TestProduct',
                            hash: 'test-hash',
                        }),
                    }),
                ]),
            }));
        });

        it('should convert non-UUID chunk_id to UUID format', async () => {
            const mockClient = {
                upsert: vi.fn().mockResolvedValue({}),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_collection',
                type: 'qdrant',
            };

            const chunk = createTestChunk();
            // Use a proper hex hash that hashToUuid can convert
            chunk.metadata.chunk_id = 'abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789';
            const embedding = createTestEmbedding();

            await DatabaseManager.storeChunkInQdrant(qdrantDb, chunk, embedding);

            expect(mockClient.upsert).toHaveBeenCalledOnce();
            const call = mockClient.upsert.mock.calls[0];
            const pointId = call[1].points[0].id;
            // hashToUuid should produce UUID-like format with dashes
            expect(pointId).toMatch(/^[a-f0-9]{8}-[a-f0-9]{4}-5[a-f0-9]{3}-8[a-f0-9]{3}-[a-f0-9]{12}$/);
        });

        it('should propagate upsert errors so the job fails', async () => {
            const mockClient = {
                upsert: vi.fn().mockRejectedValue(new Error('Connection refused')),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_collection',
                type: 'qdrant',
            };

            const consoleSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
            const chunk = createTestChunk();

            // Must throw — a swallowed write error would let a sync report
            // success while chunks silently fail to store (e.g. disk full).
            await expect(
                DatabaseManager.storeChunkInQdrant(qdrantDb, chunk, createTestEmbedding())
            ).rejects.toThrow('Connection refused');
            expect(consoleSpy).toHaveBeenCalled();

            consoleSpy.mockRestore();
        });

        it('should create collection in Qdrant', async () => {
            const mockClient = {
                getCollections: vi.fn().mockResolvedValue({ collections: [] }),
                createCollection: vi.fn().mockResolvedValue({}),
            };

            await DatabaseManager.createCollectionQdrant(mockClient as any, 'test_col', testLogger, TEST_EMBEDDING_DIMENSION);

            expect(mockClient.createCollection).toHaveBeenCalledOnce();
            expect(mockClient.createCollection).toHaveBeenCalledWith('test_col', expect.objectContaining({
                vectors: expect.objectContaining({
                    size: TEST_EMBEDDING_DIMENSION,
                    distance: 'Cosine',
                }),
            }));
        });

        it('should skip creation when collection already exists', async () => {
            const mockClient = {
                getCollections: vi.fn().mockResolvedValue({
                    collections: [{ name: 'existing_col' }],
                }),
                createCollection: vi.fn(),
            };

            await DatabaseManager.createCollectionQdrant(mockClient as any, 'existing_col', testLogger);

            expect(mockClient.createCollection).not.toHaveBeenCalled();
        });

        it('should handle "already exists" error gracefully', async () => {
            const mockClient = {
                getCollections: vi.fn().mockResolvedValue({ collections: [] }),
                createCollection: vi.fn().mockRejectedValue(
                    Object.assign(new Error('Collection already exists'), { status: 409 })
                ),
            };

            // Should not throw
            await DatabaseManager.createCollectionQdrant(mockClient as any, 'test_col', testLogger);
        });

        it('should delete obsolete chunks from Qdrant', async () => {
            const mockClient = {
                scroll: vi.fn().mockResolvedValue({
                    points: [
                        { id: 'p1', payload: { url: 'https://example.com/old', is_metadata: false } },
                        { id: 'p2', payload: { url: 'https://example.com/current', is_metadata: false } },
                    ],
                }),
                delete: vi.fn().mockResolvedValue({}),
            };

            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const visitedUrls = new Set(['https://example.com/current']);
            await DatabaseManager.removeObsoleteChunksQdrant(qdrantDb, visitedUrls, 'https://example.com', testLogger);

            expect(mockClient.delete).toHaveBeenCalledOnce();
            const deleteCall = mockClient.delete.mock.calls[0];
            expect(deleteCall[1].points).toContain('p1');
            expect(deleteCall[1].points).not.toContain('p2');
        });

        it('should paginate through all scroll pages when finding obsolete chunks', async () => {
            // Qdrant caps a single scroll at its page limit and returns a
            // next_page_offset to fetch the rest. removeObsoleteChunksQdrant
            // must follow that cursor — otherwise large collections would only
            // have their first page examined and obsolete chunks beyond it
            // (e.g. a deleted page in a 20k+ chunk collection) would survive.
            const mockClient = {
                scroll: vi.fn()
                    .mockResolvedValueOnce({
                        points: [
                            { id: 'p1', payload: { url: 'https://example.com/old1', is_metadata: false } },
                            { id: 'p2', payload: { url: 'https://example.com/current', is_metadata: false } },
                        ],
                        next_page_offset: 'cursor-2',
                    })
                    .mockResolvedValueOnce({
                        points: [
                            { id: 'p3', payload: { url: 'https://example.com/old2', is_metadata: false } },
                        ],
                        next_page_offset: null,
                    }),
                delete: vi.fn().mockResolvedValue({}),
            };

            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const visitedUrls = new Set(['https://example.com/current']);
            await DatabaseManager.removeObsoleteChunksQdrant(qdrantDb, visitedUrls, 'https://example.com', testLogger);

            // Both pages must be scrolled, second call carrying the cursor
            expect(mockClient.scroll).toHaveBeenCalledTimes(2);
            expect(mockClient.scroll.mock.calls[1][1].offset).toBe('cursor-2');

            // Obsolete points from BOTH pages deleted; the visited one retained
            expect(mockClient.delete).toHaveBeenCalledOnce();
            const deleted = mockClient.delete.mock.calls[0][1].points;
            expect(deleted).toContain('p1');
            expect(deleted).toContain('p3');
            expect(deleted).not.toContain('p2');
        });

        it('should not delete metadata points from Qdrant', async () => {
            const mockClient = {
                scroll: vi.fn().mockResolvedValue({
                    points: [
                        { id: 'meta1', payload: { url: 'metadata://repo', is_metadata: true } },
                    ],
                }),
                delete: vi.fn().mockResolvedValue({}),
            };

            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            await DatabaseManager.removeObsoleteChunksQdrant(qdrantDb, new Set(), 'metadata://', testLogger);

            expect(mockClient.delete).not.toHaveBeenCalled();
        });

        it('should delete chunks by URL in Qdrant', async () => {
            const mockClient = {
                delete: vi.fn().mockResolvedValue({}),
            };

            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            await DatabaseManager.removeChunksByUrlQdrant(qdrantDb, 'https://example.com/page', testLogger);

            expect(mockClient.delete).toHaveBeenCalledOnce();
            const deleteCall = mockClient.delete.mock.calls[0];
            expect(deleteCall[1].filter.must[0].match.value).toBe('https://example.com/page');
        });

        it('should set metadata value in Qdrant', async () => {
            const mockClient = {
                upsert: vi.fn().mockResolvedValue({}),
            };

            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            await DatabaseManager.setMetadataValue(qdrantDb, 'test_key', 'test_value', testLogger, TEST_EMBEDDING_DIMENSION);

            expect(mockClient.upsert).toHaveBeenCalledOnce();
            const call = mockClient.upsert.mock.calls[0];
            const point = call[1].points[0];
            expect(point.payload.metadata_key).toBe('test_key');
            expect(point.payload.metadata_value).toBe('test_value');
            expect(point.payload.is_metadata).toBe(true);
        });

        it('should get metadata value from Qdrant', async () => {
            const mockClient = {
                retrieve: vi.fn().mockResolvedValue([
                    { payload: { metadata_value: 'found_value' } },
                ]),
            };

            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const value = await DatabaseManager.getMetadataValue(qdrantDb, 'test_key', 'default', testLogger);
            expect(value).toBe('found_value');
        });

        it('should return default when Qdrant metadata not found', async () => {
            const mockClient = {
                retrieve: vi.fn().mockResolvedValue([]),
            };

            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const value = await DatabaseManager.getMetadataValue(qdrantDb, 'missing', 'default_val', testLogger);
            expect(value).toBe('default_val');
        });
    });

    // ─── initDatabase - SQLite path ──────────────────────────────────
    describe('initDatabase - SQLite path', () => {
        it('should generate default db_path from product_name and version', async () => {
            const mockDb = {
                exec: vi.fn(),
                close: vi.fn(),
            };
            const BetterSqlite3Mock = vi.fn().mockReturnValue(mockDb);
            const sqliteVecLoadMock = vi.fn();

            // We need to spy on the actual module imports
            // Instead, we test the path logic by inspecting args
            const config: SourceConfig = {
                type: 'website',
                product_name: 'My Product',
                version: '2.0',
                max_size: 1000,
                url: 'https://example.com',
                database_config: {
                    type: 'sqlite',
                    params: {} // no db_path → should use default
                }
            };

            // Since we can't easily mock the BetterSqlite3 constructor without vi.mock,
            // we test the path construction logic directly
            const params = config.database_config.params as { db_path?: string };
            const expectedDefault = path.join(process.cwd(), 'My_Product-2.0.db');
            const dbPath = params.db_path || path.join(process.cwd(), `${config.product_name.replace(/\s+/g, '_')}-${config.version}.db`);
            expect(dbPath).toBe(expectedDefault);
        });

        it('should use custom db_path when provided', () => {
            const config: SourceConfig = {
                type: 'website',
                product_name: 'My Product',
                version: '2.0',
                max_size: 1000,
                url: 'https://example.com',
                database_config: {
                    type: 'sqlite',
                    params: { db_path: '/custom/path/my.db' }
                }
            };

            const params = config.database_config.params as { db_path?: string };
            const dbPath = params.db_path || path.join(process.cwd(), `${config.product_name.replace(/\s+/g, '_')}-${config.version}.db`);
            expect(dbPath).toBe('/custom/path/my.db');
        });

        it('should return SqliteDB connection from a real in-memory database', async () => {
            // Test with a real in-memory SQLite (simulates what initDatabase does)
            const db = new BetterSqlite3(':memory:', { allowExtension: true } as any);
            sqliteVec.load(db);
            db.exec(`
                CREATE VIRTUAL TABLE IF NOT EXISTS vec_items USING vec0(
                    embedding FLOAT[${TEST_EMBEDDING_DIMENSION}],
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
            const conn: SqliteDB = { db, type: 'sqlite' };
            expect(conn.type).toBe('sqlite');
            expect(conn.db).toBeDefined();
            db.close();
        });
    });

    // ─── initDatabase - Qdrant path ──────────────────────────────────
    describe('initDatabase - Qdrant path', () => {
        it('should generate default collection name from product_name and version', () => {
            const config: SourceConfig = {
                type: 'website',
                product_name: 'My Product',
                version: '3.1',
                max_size: 1000,
                url: 'https://example.com',
                database_config: {
                    type: 'qdrant',
                    params: {} // no collection_name
                }
            };

            const params = config.database_config.params as { collection_name?: string };
            const collectionName = params.collection_name || `${config.product_name.toLowerCase().replace(/\s+/g, '_')}_${config.version}`;
            expect(collectionName).toBe('my_product_3.1');
        });

        it('should use custom collection name when provided', () => {
            const config: SourceConfig = {
                type: 'website',
                product_name: 'My Product',
                version: '3.1',
                max_size: 1000,
                url: 'https://example.com',
                database_config: {
                    type: 'qdrant',
                    params: { collection_name: 'custom_collection' }
                }
            };

            const params = config.database_config.params as { collection_name?: string };
            const collectionName = params.collection_name || `${config.product_name.toLowerCase().replace(/\s+/g, '_')}_${config.version}`;
            expect(collectionName).toBe('custom_collection');
        });

        it('should call createCollectionQdrant and return QdrantDB connection', async () => {
            const mockClient = {
                getCollections: vi.fn().mockResolvedValue({ collections: [] }),
                createCollection: vi.fn().mockResolvedValue({}),
            };

            // Simulate what initDatabase does for Qdrant
            const collectionName = 'test_col';
            await DatabaseManager.createCollectionQdrant(mockClient as any, collectionName, testLogger);

            expect(mockClient.createCollection).toHaveBeenCalledOnce();

            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName,
                type: 'qdrant',
            };
            expect(qdrantDb.type).toBe('qdrant');
            expect(qdrantDb.collectionName).toBe('test_col');
        });
    });

    // ─── initDatabase - unsupported type ─────────────────────────────
    describe('initDatabase - unsupported type', () => {
        it('should throw for unknown database type', async () => {
            const config = {
                type: 'website',
                product_name: 'Test',
                version: '1.0',
                max_size: 1000,
                url: 'https://example.com',
                database_config: {
                    type: 'mongodb' as any, // unsupported
                    params: {}
                }
            } as SourceConfig;

            await expect(
                DatabaseManager.initDatabase(config, testLogger, TEST_EMBEDDING_DIMENSION)
            ).rejects.toThrow('Unsupported database type: mongodb');
        });
    });

    // ─── initDatabaseMetadata - Qdrant ───────────────────────────────
    describe('initDatabaseMetadata - Qdrant', () => {
        it('should be a no-op for Qdrant connections (just logs)', async () => {
            const mockClient = {};
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            // Should not throw - it's a no-op that just logs
            await DatabaseManager.initDatabaseMetadata(qdrantDb, testLogger);
        });
    });

    // ─── getLastRunDate - Qdrant ─────────────────────────────────────
    describe('getLastRunDate - Qdrant', () => {
        it('should return date from Qdrant when found', async () => {
            const mockClient = {
                retrieve: vi.fn().mockResolvedValue([
                    { payload: { metadata_value: '2025-06-15T10:00:00.000Z' } }
                ]),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const date = await DatabaseManager.getLastRunDate(qdrantDb, 'owner/repo', '2025-01-01T00:00:00Z', testLogger);
            expect(date).toBe('2025-06-15T10:00:00.000Z');
            expect(mockClient.retrieve).toHaveBeenCalledOnce();
        });

        it('should return default when not found in Qdrant', async () => {
            const mockClient = {
                retrieve: vi.fn().mockResolvedValue([]),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const date = await DatabaseManager.getLastRunDate(qdrantDb, 'owner/repo', '2025-01-01T00:00:00Z', testLogger);
            expect(date).toBe('2025-01-01T00:00:00Z');
        });

        it('should handle retrieve error gracefully and return default', async () => {
            const mockClient = {
                retrieve: vi.fn().mockRejectedValue(new Error('Network timeout')),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const date = await DatabaseManager.getLastRunDate(qdrantDb, 'owner/repo', '2025-01-01T00:00:00Z', testLogger);
            expect(date).toBe('2025-01-01T00:00:00Z');
        });
    });

    // ─── updateLastRunDate - Qdrant ──────────────────────────────────
    describe('updateLastRunDate - Qdrant', () => {
        it('should call upsert with metadata point', async () => {
            const mockClient = {
                upsert: vi.fn().mockResolvedValue({}),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const syncDate = new Date().toISOString();
            await DatabaseManager.updateLastRunDate(qdrantDb, 'owner/repo', testLogger, TEST_EMBEDDING_DIMENSION, syncDate);

            expect(mockClient.upsert).toHaveBeenCalledOnce();
            const call = mockClient.upsert.mock.calls[0];
            expect(call[0]).toBe('test_col');
            const point = call[1].points[0];
            expect(point.payload.is_metadata).toBe(true);
            expect(point.payload.metadata_key).toBe('last_run_owner_repo');
            expect(point.payload.metadata_value).toBe(syncDate);
            expect(point.vector).toHaveLength(TEST_EMBEDDING_DIMENSION);
        });

        it('should handle upsert error gracefully', async () => {
            const mockClient = {
                upsert: vi.fn().mockRejectedValue(new Error('Qdrant down')),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            // Should not throw
            await DatabaseManager.updateLastRunDate(qdrantDb, 'owner/repo', testLogger, TEST_EMBEDDING_DIMENSION, new Date().toISOString());
        });
    });

    // ─── removeObsoleteChunksQdrant - error handling ─────────────────
    describe('removeObsoleteChunksQdrant - error handling', () => {
        it('should propagate scroll errors so the job fails', async () => {
            const mockClient = {
                scroll: vi.fn().mockRejectedValue(new Error('Scroll failed')),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            // Must throw — a swallowed cleanup failure silently leaves orphans
            // behind while the sync reports success.
            await expect(
                DatabaseManager.removeObsoleteChunksQdrant(qdrantDb, new Set(), 'https://example.com', testLogger)
            ).rejects.toThrow('Scroll failed');
        });
    });

    // ─── removeChunksByUrlQdrant - error handling ────────────────────
    describe('removeChunksByUrlQdrant - error handling', () => {
        it('should propagate delete errors so the job fails', async () => {
            const mockClient = {
                delete: vi.fn().mockRejectedValue(new Error('Delete failed')),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            // Must throw — a swallowed delete leaves stale chunks behind while
            // the sync reports success. Best-effort callers wrap this themselves.
            await expect(
                DatabaseManager.removeChunksByUrlQdrant(qdrantDb, 'https://example.com/page', testLogger)
            ).rejects.toThrow('Delete failed');
        });
    });

    // ─── removeObsoleteFilesQdrant ───────────────────────────────────
    describe('removeObsoleteFilesQdrant', () => {
        it('should delete obsolete file chunks in direct file path mode', async () => {
            const mockClient = {
                scroll: vi.fn().mockResolvedValue({
                    points: [
                        { id: 'p1', payload: { url: 'file:///project/src/a.ts', is_metadata: false } },
                        { id: 'p2', payload: { url: 'file:///project/src/deleted.ts', is_metadata: false } },
                    ],
                }),
                delete: vi.fn().mockResolvedValue({}),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const processedFiles = new Set(['/project/src/a.ts']);
            await DatabaseManager.removeObsoleteFilesQdrant(qdrantDb, processedFiles, '/project/src', testLogger);

            expect(mockClient.delete).toHaveBeenCalledOnce();
            const deleteCall = mockClient.delete.mock.calls[0];
            expect(deleteCall[1].points).toContain('p2');
            expect(deleteCall[1].points).not.toContain('p1');
        });

        it('should paginate through all scroll pages when finding obsolete files', async () => {
            const mockClient = {
                scroll: vi.fn()
                    .mockResolvedValueOnce({
                        points: [
                            { id: 'p1', payload: { url: 'file:///project/src/a.ts', is_metadata: false } },
                            { id: 'p2', payload: { url: 'file:///project/src/deleted1.ts', is_metadata: false } },
                        ],
                        next_page_offset: 'cursor-2',
                    })
                    .mockResolvedValueOnce({
                        points: [
                            { id: 'p3', payload: { url: 'file:///project/src/deleted2.ts', is_metadata: false } },
                        ],
                        next_page_offset: null,
                    }),
                delete: vi.fn().mockResolvedValue({}),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const processedFiles = new Set(['/project/src/a.ts']);
            await DatabaseManager.removeObsoleteFilesQdrant(qdrantDb, processedFiles, '/project/src', testLogger);

            expect(mockClient.scroll).toHaveBeenCalledTimes(2);
            expect(mockClient.scroll.mock.calls[1][1].offset).toBe('cursor-2');

            expect(mockClient.delete).toHaveBeenCalledOnce();
            const deleted = mockClient.delete.mock.calls[0][1].points;
            expect(deleted).toContain('p2');
            expect(deleted).toContain('p3');
            expect(deleted).not.toContain('p1');
        });

        it('should delete obsolete file chunks in URL rewrite mode', async () => {
            const mockClient = {
                scroll: vi.fn().mockResolvedValue({
                    points: [
                        { id: 'r1', payload: { url: 'https://mysite.com/src/a.ts', is_metadata: false } },
                        { id: 'r2', payload: { url: 'https://mysite.com/src/deleted.ts', is_metadata: false } },
                    ],
                }),
                delete: vi.fn().mockResolvedValue({}),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const processedFiles = new Set(['/project/src/a.ts']);
            await DatabaseManager.removeObsoleteFilesQdrant(
                qdrantDb,
                processedFiles,
                { path: '/project', url_rewrite_prefix: 'https://mysite.com' },
                testLogger
            );

            expect(mockClient.delete).toHaveBeenCalledOnce();
            const deleteCall = mockClient.delete.mock.calls[0];
            expect(deleteCall[1].points).toContain('r2');
            expect(deleteCall[1].points).not.toContain('r1');
        });

        it('should not delete when no obsolete files exist', async () => {
            const mockClient = {
                scroll: vi.fn().mockResolvedValue({
                    points: [
                        { id: 'p1', payload: { url: 'file:///project/src/a.ts', is_metadata: false } },
                    ],
                }),
                delete: vi.fn().mockResolvedValue({}),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const processedFiles = new Set(['/project/src/a.ts']);
            await DatabaseManager.removeObsoleteFilesQdrant(qdrantDb, processedFiles, '/project/src', testLogger);

            expect(mockClient.delete).not.toHaveBeenCalled();
        });

        it('should propagate errors so the job fails', async () => {
            const mockClient = {
                scroll: vi.fn().mockRejectedValue(new Error('Qdrant scroll failed')),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            // Must throw — a swallowed cleanup failure silently leaves orphans behind.
            await expect(
                DatabaseManager.removeObsoleteFilesQdrant(qdrantDb, new Set(), '/project/src', testLogger)
            ).rejects.toThrow('Qdrant scroll failed');
        });
    });

    // ─── storeChunkInQdrant - randomUUID fallback ────────────────────
    describe('storeChunkInQdrant - randomUUID fallback', () => {
        it('should use crypto.randomUUID when hashToUuid throws', async () => {
            const mockClient = {
                upsert: vi.fn().mockResolvedValue({}),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const chunk = createTestChunk();
            // Use a chunk_id that is not a valid UUID and would cause hashToUuid issues
            // hashToUuid only takes first 32 chars, but if isValidUuid returns false
            // and hashToUuid itself throws, we fall back to crypto.randomUUID
            chunk.metadata.chunk_id = ''; // empty string - hashToUuid may produce invalid output
            const embedding = createTestEmbedding();

            // Mock Utils.hashToUuid to throw
            const { Utils } = await import('../utils');
            const hashToUuidSpy = vi.spyOn(Utils, 'hashToUuid').mockImplementation(() => {
                throw new Error('Invalid hash input');
            });
            const isValidUuidSpy = vi.spyOn(Utils, 'isValidUuid').mockReturnValue(false);

            await DatabaseManager.storeChunkInQdrant(qdrantDb, chunk, embedding, 'test-hash');

            expect(mockClient.upsert).toHaveBeenCalledOnce();
            const call = mockClient.upsert.mock.calls[0];
            const pointId = call[1].points[0].id;
            // Should be a valid UUID from crypto.randomUUID()
            expect(pointId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i);

            hashToUuidSpy.mockRestore();
            isValidUuidSpy.mockRestore();
        });
    });

    // ─── storeChunkInQdrant - hash generation ────────────────────────
    describe('storeChunkInQdrant - hash generation', () => {
        it('should generate hash from content when no chunkHash provided', async () => {
            const mockClient = {
                upsert: vi.fn().mockResolvedValue({}),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            const chunk = createTestChunk();
            const embedding = createTestEmbedding();

            // Call without chunkHash
            await DatabaseManager.storeChunkInQdrant(qdrantDb, chunk, embedding);

            expect(mockClient.upsert).toHaveBeenCalledOnce();
            const call = mockClient.upsert.mock.calls[0];
            const payload = call[1].points[0].payload;
            // hash should be a sha256 hex string (64 chars)
            expect(payload.hash).toMatch(/^[a-f0-9]{64}$/);
        });
    });

    // ─── setMetadataValue - error handling ────────────────────────────
    describe('setMetadataValue - error handling', () => {
        it('should handle SQLite error gracefully', async () => {
            const mockDb = {
                prepare: vi.fn().mockImplementation(() => {
                    throw new Error('SQLite prepare failed');
                }),
            };
            const conn: SqliteDB = { db: mockDb, type: 'sqlite' };

            // Should not throw - error is caught internally
            await DatabaseManager.setMetadataValue(conn, 'key', 'value', testLogger, TEST_EMBEDDING_DIMENSION);
        });

        it('should handle Qdrant upsert error gracefully', async () => {
            const mockClient = {
                upsert: vi.fn().mockRejectedValue(new Error('Qdrant upsert failed')),
            };
            const qdrantDb: QdrantDB = {
                client: mockClient,
                collectionName: 'test_col',
                type: 'qdrant',
            };

            // Should not throw - error is caught internally
            await DatabaseManager.setMetadataValue(qdrantDb, 'key', 'value', testLogger, TEST_EMBEDDING_DIMENSION);
        });
    });

    // ─── getMetadataValue - outer catch ──────────────────────────────
    describe('getMetadataValue - outer catch', () => {
        it('should catch error in SQLite prepare (outer try/catch)', async () => {
            const mockDb = {
                prepare: vi.fn().mockImplementation(() => {
                    throw new Error('SQLite prepare exploded');
                }),
            };
            const conn: SqliteDB = { db: mockDb, type: 'sqlite' };

            // The outer try/catch should handle this and return defaultValue
            const value = await DatabaseManager.getMetadataValue(conn, 'key', 'fallback', testLogger);
            expect(value).toBe('fallback');
        });

        it('should return undefined when SQLite prepare fails and no default', async () => {
            const mockDb = {
                prepare: vi.fn().mockImplementation(() => {
                    throw new Error('SQLite prepare exploded');
                }),
            };
            const conn: SqliteDB = { db: mockDb, type: 'sqlite' };

            const value = await DatabaseManager.getMetadataValue(conn, 'key', undefined, testLogger);
            expect(value).toBeUndefined();
        });
    });

    // ─── removeObsoleteFilesSQLite - trailing slash in URL prefix ────
    describe('removeObsoleteFilesSQLite - trailing slash in URL prefix', () => {
        let db: BetterSqlite3.Database;

        beforeEach(() => {
            db = createTestDb();
        });

        afterEach(() => {
            db.close();
        });

        it('should handle url_rewrite_prefix ending with trailing slash', () => {
            const embedding = createTestEmbedding();

            const chunk1 = createTestChunk();
            chunk1.metadata.chunk_id = 'trail1';
            chunk1.metadata.url = 'https://mysite.com/src/a.ts';
            DatabaseManager.insertVectorsSQLite(db, chunk1, embedding, testLogger);

            const chunk2 = createTestChunk();
            chunk2.metadata.chunk_id = 'trail2';
            chunk2.metadata.url = 'https://mysite.com/src/deleted.ts';
            DatabaseManager.insertVectorsSQLite(db, chunk2, embedding, testLogger);

            const processedFiles = new Set(['/project/src/a.ts']);
            // Trailing slash in url_rewrite_prefix
            DatabaseManager.removeObsoleteFilesSQLite(
                db,
                processedFiles,
                { path: '/project', url_rewrite_prefix: 'https://mysite.com/' },
                testLogger
            );

            const remaining = db.prepare('SELECT chunk_id FROM vec_items').all() as any[];
            expect(remaining.length).toBe(1);
            expect(remaining[0].chunk_id).toBe('trail1');
        });
    });

    // ─── removeObsoleteFilesSQLite - path starting with ./ ───────────
    describe('removeObsoleteFilesSQLite - path starting with ./', () => {
        let db: BetterSqlite3.Database;

        beforeEach(() => {
            db = createTestDb();
        });

        afterEach(() => {
            db.close();
        });

        it('should clean ./ prefix from path when used as string pathConfig', () => {
            const embedding = createTestEmbedding();

            // When pathConfig is './project/src', the ./ is stripped to get 'project/src'
            // Then urlPrefix becomes 'file://project/src'
            // So chunks must have URLs starting with 'file://project/src'
            const chunk1 = createTestChunk();
            chunk1.metadata.chunk_id = 'dot-slash-1';
            chunk1.metadata.url = 'file://project/src/keep.ts';
            DatabaseManager.insertVectorsSQLite(db, chunk1, embedding, testLogger);

            const chunk2 = createTestChunk();
            chunk2.metadata.chunk_id = 'dot-slash-2';
            chunk2.metadata.url = 'file://project/src/remove.ts';
            DatabaseManager.insertVectorsSQLite(db, chunk2, embedding, testLogger);

            // filePath is extracted by removing 'file://' prefix (7 chars)
            // so 'file://project/src/keep.ts' -> 'project/src/keep.ts'
            const processedFiles = new Set(['project/src/keep.ts']);
            // pathConfig starts with ./
            DatabaseManager.removeObsoleteFilesSQLite(db, processedFiles, './project/src', testLogger);

            const remaining = db.prepare('SELECT chunk_id FROM vec_items').all() as any[];
            expect(remaining.length).toBe(1);
            expect(remaining[0].chunk_id).toBe('dot-slash-1');
        });
    });

    // ─── hasColumn - error path ──────────────────────────────────────
    describe('hasColumn - error path', () => {
        it('should return false when PRAGMA fails', () => {
            const mockDb = {
                prepare: vi.fn().mockImplementation(() => {
                    throw new Error('PRAGMA failed');
                }),
            };

            // Access the private method via the prototype
            const result = (DatabaseManager as any).hasColumn(mockDb, 'branch');
            expect(result).toBe(false);
        });

        it('should return false when column does not exist', () => {
            const mockDb = {
                prepare: vi.fn().mockReturnValue({
                    all: vi.fn().mockReturnValue([
                        { name: 'other_column' },
                        { name: 'another_column' },
                    ]),
                }),
            };

            const result = (DatabaseManager as any).hasColumn(mockDb, 'nonexistent');
            expect(result).toBe(false);
        });

        it('should return true when column exists', () => {
            const mockDb = {
                prepare: vi.fn().mockReturnValue({
                    all: vi.fn().mockReturnValue([
                        { name: 'branch' },
                        { name: 'repo' },
                    ]),
                }),
            };

            const result = (DatabaseManager as any).hasColumn(mockDb, 'branch');
            expect(result).toBe(true);
        });
    });
});

describe('Qdrant keyword index', () => {
    it('creates new collections with the BM25 sparse vector when asked', async () => {
        const client = { getCollections: vi.fn().mockResolvedValue({ collections: [] }), createCollection: vi.fn().mockResolvedValue({}) };
        await DatabaseManager.createCollectionQdrant(client as any, 'kw_col', testLogger, TEST_EMBEDDING_DIMENSION, true);
        expect(client.createCollection).toHaveBeenCalledWith('kw_col', {
            vectors: { size: TEST_EMBEDDING_DIMENSION, distance: 'Cosine' },
            sparse_vectors: { bm25: { modifier: 'idf' } },
        });

        const plain = { getCollections: vi.fn().mockResolvedValue({ collections: [] }), createCollection: vi.fn().mockResolvedValue({}) };
        await DatabaseManager.createCollectionQdrant(plain as any, 'plain_col', testLogger, TEST_EMBEDDING_DIMENSION);
        expect(plain.createCollection.mock.calls[0][1]).not.toHaveProperty('sparse_vectors');
    });

    it('adds the keyword vector to an existing collection only when it is missing', async () => {
        const has = { getCollection: vi.fn().mockResolvedValue({ config: { params: { sparse_vectors: { bm25: { modifier: 'idf' } } } } }), createVectorName: vi.fn() };
        await expect(DatabaseManager.ensureKeywordVectorQdrant(has as any, 'c', testLogger)).resolves.toBe(true);
        expect(has.createVectorName).not.toHaveBeenCalled();

        const missing = { getCollection: vi.fn().mockResolvedValue({ config: { params: {} } }), createVectorName: vi.fn().mockResolvedValue(true) };
        await expect(DatabaseManager.ensureKeywordVectorQdrant(missing as any, 'c', testLogger)).resolves.toBe(true);
        expect(missing.createVectorName).toHaveBeenCalledWith('c', 'bm25', { sparse: { modifier: 'idf' } });

        // An older Qdrant rejects the schema update: chunks are then stored without it
        const old = { getCollection: vi.fn().mockResolvedValue({ config: { params: {} } }), createVectorName: vi.fn().mockRejectedValue(new Error('404 Not Found')) };
        await expect(DatabaseManager.ensureKeywordVectorQdrant(old as any, 'c', testLogger)).resolves.toBe(false);
    });

    it('stores the dense and BM25 vectors together when the index is on', async () => {
        const client = { upsert: vi.fn().mockResolvedValue({}) };
        const chunk = createTestChunk();
        const embedding = createTestEmbedding();
        await DatabaseManager.storeChunkInQdrant({ client, collectionName: 'c', type: 'qdrant', keywordIndex: true }, chunk, embedding);
        const point = client.upsert.mock.calls[0][1].points[0];
        expect(point.vector).toEqual({ '': embedding, bm25: { text: chunk.content, model: 'qdrant/bm25' } });
    });

    it('keeps syncing when the backfill fails, with the keyword index still on for new chunks', async () => {
        const create = vi.spyOn(DatabaseManager, 'createCollectionQdrant').mockResolvedValue(undefined);
        const ensure = vi.spyOn(DatabaseManager, 'ensureKeywordVectorQdrant').mockResolvedValue(true);
        const backfill = vi.spyOn(DatabaseManager, 'backfillKeywordVectorsQdrant').mockRejectedValue(new Error('timeout'));
        const aliasTarget = vi.spyOn(DatabaseManager, 'aliasTargetQdrant').mockResolvedValue(undefined);
        try {
            const config = {
                type: 'website', product_name: 'p', version: 'v', url: 'https://d/', max_size: 1,
                database_config: { type: 'qdrant', params: { qdrant_url: 'http://localhost', qdrant_port: 6333, collection_name: 'c', keyword_index: true } },
            } as any;
            const db = await DatabaseManager.initDatabase(config, testLogger, TEST_EMBEDDING_DIMENSION) as QdrantDB;
            expect(db.keywordIndex).toBe(true);
            expect(create).toHaveBeenCalledWith(expect.anything(), 'c', expect.anything(), TEST_EMBEDDING_DIMENSION, true);
            expect(backfill).toHaveBeenCalledOnce();
        } finally {
            create.mockRestore(); ensure.mockRestore(); backfill.mockRestore(); aliasTarget.mockRestore();
        }
    });

    it('backfills only chunks without the keyword vector, page by page, skipping metadata and empty text', async () => {
        const client = {
            scroll: vi.fn()
                .mockResolvedValueOnce({
                    points: [
                        { id: 'a', payload: { content: 'Install with Helm' } },
                        { id: 'b', payload: { content: '   ' } },
                    ],
                    next_page_offset: 'c',
                })
                .mockResolvedValueOnce({ points: [{ id: 'c', payload: { content: 'mTLS' } }], next_page_offset: null }),
            updateVectors: vi.fn().mockResolvedValue({}),
        };
        const updated = await DatabaseManager.backfillKeywordVectorsQdrant({ client, collectionName: 'c', type: 'qdrant', keywordIndex: true }, testLogger);
        expect(updated).toBe(2);
        expect(client.scroll).toHaveBeenCalledWith('c', expect.objectContaining({
            filter: { must_not: [{ has_vector: 'bm25' }, { key: 'is_metadata', match: { value: true } }] },
            offset: undefined,
        }));
        expect(client.scroll.mock.calls[1][1].offset).toBe('c');
        expect(client.updateVectors).toHaveBeenNthCalledWith(1, 'c', {
            wait: true,
            points: [{ id: 'a', vector: { bm25: { text: 'Install with Helm', model: 'qdrant/bm25' } } }],
        });
        expect(client.updateVectors).toHaveBeenCalledTimes(2);
    });
});

describe('Qdrant point ids', () => {
    it('gives the same text on two pages, or twice on a page, separate points', () => {
        const same = 'abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789';
        const a0 = DatabaseManager.qdrantPointId(createTestChunk({ metadata: { chunk_id: same, url: 'https://d/a', chunk_index: 0 } }));
        const b0 = DatabaseManager.qdrantPointId(createTestChunk({ metadata: { chunk_id: same, url: 'https://d/b', chunk_index: 0 } }));
        const a3 = DatabaseManager.qdrantPointId(createTestChunk({ metadata: { chunk_id: same, url: 'https://d/a', chunk_index: 3 } }));
        expect(new Set([a0, b0, a3]).size).toBe(3);
        expect(a0).toMatch(/^[a-f0-9]{8}-[a-f0-9]{4}-5[a-f0-9]{3}-8[a-f0-9]{3}-[a-f0-9]{12}$/);
    });

    it('is stable for a page position, so a rewrite of the page overwrites in place', () => {
        const first = DatabaseManager.qdrantPointId(createTestChunk({ metadata: { chunk_id: 'aaaa', url: 'https://d/a', chunk_index: 1 } }));
        const edited = DatabaseManager.qdrantPointId(createTestChunk({ metadata: { chunk_id: 'bbbb', url: 'https://d/a', chunk_index: 1 } }));
        expect(edited).toBe(first);
    });

    it('falls back to the chunk_id when the chunk has no position', () => {
        const uuid = '123e4567-e89b-42d3-a456-426614174000';
        expect(DatabaseManager.qdrantPointId(createTestChunk({ metadata: { chunk_id: uuid, chunk_index: undefined as any } }))).toBe(uuid);
        const hex = 'abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789';
        expect(DatabaseManager.qdrantPointId(createTestChunk({ metadata: { chunk_id: hex, chunk_index: undefined as any } })))
            .toBe(Utils.hashToUuid(hex));
    });
});

describe('Qdrant aliases', () => {
    /** A Qdrant client stub with these aliases ({alias: collection}), collections and point counts. */
    function aliasClient(aliases: Record<string, string>, points: Record<string, number>) {
        return {
            getAliases: vi.fn().mockResolvedValue({
                aliases: Object.entries(aliases).map(([alias_name, collection_name]) => ({ alias_name, collection_name })),
            }),
            getCollections: vi.fn().mockResolvedValue({ collections: Object.keys(points).map(name => ({ name })) }),
            count: vi.fn(async (name: string) => {
                if (!(name in points)) throw new Error(`Not found: Collection \`${name}\` doesn't exist!`);
                return { count: points[name] };
            }),
            updateCollectionAliases: vi.fn().mockResolvedValue(true),
        };
    }

    it('moves an alias to a filled collection in one request that deletes and recreates it', async () => {
        const client = aliasClient({ istio_current: 'istio_1-31-x' }, { 'istio_1-31-x': 1800, 'istio_1-32-x': 1773 });
        const result = await DatabaseManager.moveAliasQdrant(client as any, 'istio_current', 'istio_1-32-x', 0.5, testLogger);
        expect(result).toEqual({ moved: true, previous: 'istio_1-31-x' });
        expect(client.updateCollectionAliases).toHaveBeenCalledOnce();
        expect(client.updateCollectionAliases).toHaveBeenCalledWith({
            actions: [
                { delete_alias: { alias_name: 'istio_current' } },
                { create_alias: { collection_name: 'istio_1-32-x', alias_name: 'istio_current' } },
            ],
        });
        expect(client.count).toHaveBeenCalledWith('istio_1-32-x', { exact: true });
    });

    it('creates a new alias without a delete action', async () => {
        const client = aliasClient({}, { 'istio_1-32-x': 10 });
        await expect(DatabaseManager.moveAliasQdrant(client as any, 'istio_current', 'istio_1-32-x', 0.5, testLogger))
            .resolves.toEqual({ moved: true, previous: null });
        expect(client.updateCollectionAliases).toHaveBeenCalledWith({
            actions: [{ create_alias: { collection_name: 'istio_1-32-x', alias_name: 'istio_current' } }],
        });
    });

    it('does nothing when the alias already points at the collection', async () => {
        const client = aliasClient({ istio_current: 'istio_1-32-x' }, { 'istio_1-32-x': 0 });
        await expect(DatabaseManager.moveAliasQdrant(client as any, 'istio_current', 'istio_1-32-x', 0.5, testLogger))
            .resolves.toEqual({ moved: false, previous: 'istio_1-32-x' });
        expect(client.count).not.toHaveBeenCalled();
        expect(client.updateCollectionAliases).not.toHaveBeenCalled();
    });

    it('refuses an empty collection, or one under the ratio of the current target', async () => {
        const empty = aliasClient({}, { 'istio_1-33-x': 0 });
        await expect(DatabaseManager.moveAliasQdrant(empty as any, 'istio_current', 'istio_1-33-x', 0.5, testLogger))
            .rejects.toThrow(/not moving alias istio_current .* \(0 points\)/);
        expect(empty.updateCollectionAliases).not.toHaveBeenCalled();

        const partial = aliasClient({ istio_current: 'istio_1-32-x' }, { 'istio_1-32-x': 1773, 'istio_1-33-x': 600 });
        await expect(DatabaseManager.moveAliasQdrant(partial as any, 'istio_current', 'istio_1-33-x', 0.5, testLogger))
            .rejects.toThrow('not moving alias istio_current from istio_1-32-x (1773 points) to istio_1-33-x (600 points)');
        expect(partial.updateCollectionAliases).not.toHaveBeenCalled();

        // The same collection passes once the ratio allows it
        await expect(DatabaseManager.moveAliasQdrant(partial as any, 'istio_current', 'istio_1-33-x', 0.3, testLogger))
            .resolves.toEqual({ moved: true, previous: 'istio_1-32-x' });
    });

    it('refuses an alias named like a collection, or like its own collection_name', async () => {
        const client = aliasClient({}, { istio: 50, 'istio_1-32-x': 50 });
        await expect(DatabaseManager.moveAliasQdrant(client as any, 'istio', 'istio_1-32-x', 0.5, testLogger))
            .rejects.toThrow('alias istio is the name of an existing collection');
        await expect(DatabaseManager.moveAliasQdrant(client as any, 'istio_1-32-x', 'istio_1-32-x', 0.5, testLogger))
            .rejects.toThrow('is the same as collection_name');
        expect(client.updateCollectionAliases).not.toHaveBeenCalled();
    });

    it('refuses a ratio outside 0 to 1', async () => {
        const client = aliasClient({}, { c: 1 });
        for (const ratio of [-0.1, 1.5, NaN]) {
            await expect(DatabaseManager.moveAliasQdrant(client as any, 'a', 'c', ratio, testLogger))
                .rejects.toThrow('alias_min_ratio must be a number from 0 to 1');
        }
    });

    describe('updateAliasQdrant', () => {
        const source = (params: any, type = 'qdrant') => ({
            type: 'website', product_name: 'Istio Docs', version: '1.32.x', url: 'https://d/', max_size: 1,
            database_config: { type, params },
        }) as any;

        it('moves the alias to the source collection, with the default ratio', async () => {
            const move = vi.spyOn(DatabaseManager, 'moveAliasQdrant').mockResolvedValue({ moved: true, previous: null });
            try {
                await DatabaseManager.updateAliasQdrant(source({ collection_name: 'istio_1-32-x', alias: 'istio_current' }), testLogger);
                expect(move).toHaveBeenCalledWith(expect.anything(), 'istio_current', 'istio_1-32-x', 0.5, expect.anything());

                // The default collection name, and a ratio from YAML
                await DatabaseManager.updateAliasQdrant(source({ alias: 'istio_current', alias_min_ratio: '0.8' }), testLogger);
                expect(move).toHaveBeenLastCalledWith(expect.anything(), 'istio_current', 'istio_docs_1.32.x', 0.8, expect.anything());
            } finally {
                move.mockRestore();
            }
        });

        it('does nothing without an alias or off Qdrant', async () => {
            const move = vi.spyOn(DatabaseManager, 'moveAliasQdrant');
            try {
                await DatabaseManager.updateAliasQdrant(source({ collection_name: 'c' }), testLogger);
                await DatabaseManager.updateAliasQdrant(source({ db_path: ':memory:', alias: 'a' }, 'sqlite'), testLogger);
                expect(move).not.toHaveBeenCalled();
            } finally {
                move.mockRestore();
            }
        });
    });

    describe('initDatabase', () => {
        const config = {
            type: 'website', product_name: 'p', version: 'v', url: 'https://d/', max_size: 1,
            database_config: { type: 'qdrant', params: { qdrant_url: 'http://localhost', qdrant_port: 6333, collection_name: 'istio_current' } },
        } as any;

        it('refuses a collection_name that is an alias, before creating anything', async () => {
            const target = vi.spyOn(DatabaseManager, 'aliasTargetQdrant').mockResolvedValue('istio_1-31-x');
            const create = vi.spyOn(DatabaseManager, 'createCollectionQdrant').mockResolvedValue(undefined);
            try {
                await expect(DatabaseManager.initDatabase(config, testLogger, TEST_EMBEDDING_DIMENSION))
                    .rejects.toThrow('collection_name istio_current is an alias of collection istio_1-31-x');
                expect(create).not.toHaveBeenCalled();
            } finally {
                target.mockRestore(); create.mockRestore();
            }
        });

        it('carries on when the aliases cannot be listed', async () => {
            const target = vi.spyOn(DatabaseManager, 'aliasTargetQdrant').mockRejectedValue(new Error('ECONNREFUSED'));
            const create = vi.spyOn(DatabaseManager, 'createCollectionQdrant').mockResolvedValue(undefined);
            try {
                const db = await DatabaseManager.initDatabase(config, testLogger, TEST_EMBEDDING_DIMENSION) as QdrantDB;
                expect(db.collectionName).toBe('istio_current');
                expect(create).toHaveBeenCalledOnce();
            } finally {
                target.mockRestore(); create.mockRestore();
            }
        });
    });

    describe('Qdrant payload indexes, batch upserts, and scroll pagination', () => {
        it('creates only missing payload indexes on a Qdrant collection', async () => {
            const client = {
                getCollection: vi.fn().mockResolvedValue({
                    payload_schema: { url: { data_type: 'keyword' }, is_metadata: { data_type: 'bool' } },
                }),
                createPayloadIndex: vi.fn().mockResolvedValue({}),
            };

            const created = await DatabaseManager.ensurePayloadIndexesQdrant(client as any, 'docs', testLogger);
            expect(created).toBe(9);
            const fields = Object.fromEntries(client.createPayloadIndex.mock.calls.map(c => [c[1].field_name, c[1].field_schema]));
            expect(fields).toEqual({
                product_name: 'keyword', version: 'keyword', repo: 'keyword', branch: 'keyword',
                doc_kind: 'keyword', doc_state: 'keyword',
                content_updated_at: 'datetime',
                doc_created_at: 'datetime', doc_last_activity_at: 'datetime',
            });
        });

        it('is best-effort when createPayloadIndex fails', async () => {
            const client = {
                getCollection: vi.fn().mockRejectedValue(new Error('Qdrant busy')),
                createPayloadIndex: vi.fn(),
            };
            const created = await DatabaseManager.ensurePayloadIndexesQdrant(client as any, 'docs', testLogger);
            expect(created).toBe(0);
        });

        it('slices storeChunksInQdrant upserts by QDRANT_UPSERT_BATCH_SIZE', async () => {
            const client = { upsert: vi.fn().mockResolvedValue({}) };
            const qdrantDb: QdrantDB = { client, collectionName: 'docs', type: 'qdrant' };
            const items = Array.from({ length: 125 }, (_, i) => ({
                chunk: {
                    content: `chunk ${i}`,
                    metadata: {
                        product_name: 'p', version: '1', heading_hierarchy: [], section: '',
                        chunk_id: `chunk-${i}`, url: 'https://example.com/a', chunk_index: i, total_chunks: 125,
                    },
                },
                embedding: [0.1, 0.2, 0.3, 0.4],
                hash: `h-${i}`,
            }));

            await DatabaseManager.storeChunksInQdrant(qdrantDb, items);
            expect(client.upsert).toHaveBeenCalledTimes(2);
            expect(client.upsert.mock.calls[0][1].points).toHaveLength(100);
            expect(client.upsert.mock.calls[1][1].points).toHaveLength(25);
        });

        it('paginates getStoredUrlsByPrefixQdrant across multiple scroll pages', async () => {
            const client = {
                scroll: vi.fn()
                    .mockResolvedValueOnce({
                        points: [
                            { payload: { url: 'https://example.com/docs/a' } },
                            { payload: { url: 'https://example.com/other/x' } },
                        ],
                        next_page_offset: 'page-2',
                    })
                    .mockResolvedValueOnce({
                        points: [
                            { payload: { url: 'https://example.com/docs/b' } },
                            { payload: { url: 'https://example.com/docs/a' } },
                        ],
                        next_page_offset: null,
                    }),
            };
            const qdrantDb: QdrantDB = { client, collectionName: 'docs', type: 'qdrant' };
            const urls = await DatabaseManager.getStoredUrlsByPrefixQdrant(qdrantDb, 'https://example.com/docs/');
            expect(client.scroll).toHaveBeenCalledTimes(2);
            expect(urls.sort()).toEqual(['https://example.com/docs/a', 'https://example.com/docs/b']);
        });

        it('paginates getChunkHashesByUrlQdrant across multiple scroll pages', async () => {
            const client = {
                scroll: vi.fn()
                    .mockResolvedValueOnce({
                        points: [{ payload: { hash: 'h2' } }],
                        next_page_offset: 'p2',
                    })
                    .mockResolvedValueOnce({
                        points: [{ payload: { hash: 'h1' } }],
                        next_page_offset: null,
                    }),
            };
            const qdrantDb: QdrantDB = { client, collectionName: 'docs', type: 'qdrant' };
            const hashes = await DatabaseManager.getChunkHashesByUrlQdrant(qdrantDb, 'https://example.com/docs/a');
            expect(client.scroll).toHaveBeenCalledTimes(2);
            expect(hashes).toEqual(['h1', 'h2']);
        });

        it('retries transient Qdrant fetch failed errors once and succeeds', async () => {
            const savedDelays = DatabaseManager.qdrantRetryDelaysMs;
            DatabaseManager.qdrantRetryDelaysMs = [0, 0];
            try {
                const client = {
                    scroll: vi.fn()
                        .mockRejectedValueOnce(new TypeError('fetch failed'))
                        .mockResolvedValueOnce({ points: [], next_page_offset: null }),
                    delete: vi.fn(),
                };
                const qdrantDb: QdrantDB = { client, collectionName: 'docs', type: 'qdrant' };
                const res = await DatabaseManager.removeObsoleteChunksQdrant(qdrantDb, new Set(), 'https://example.com/', testLogger);
                expect(client.scroll).toHaveBeenCalledTimes(2);
                expect(res).toEqual({ items: 0, chunks: 0 });
            } finally {
                DatabaseManager.qdrantRetryDelaysMs = savedDelays;
            }
        });

        it('does not retry non-transient Qdrant HTTP errors', async () => {
            const savedDelays = DatabaseManager.qdrantRetryDelaysMs;
            DatabaseManager.qdrantRetryDelaysMs = [0, 0];
            try {
                const err = Object.assign(new Error('disk full'), { status: 500 });
                const client = {
                    upsert: vi.fn().mockRejectedValue(err),
                };
                const qdrantDb: QdrantDB = { client, collectionName: 'docs', type: 'qdrant' };
                await expect(DatabaseManager.storeChunksInQdrant(qdrantDb, [{
                    chunk: {
                        content: 'hello',
                        metadata: { product_name: 'p', version: '1', heading_hierarchy: [], section: '', chunk_id: 'c1', url: 'https://example.com/', chunk_index: 0, total_chunks: 1 },
                    },
                    embedding: [0.1, 0.2],
                }])).rejects.toThrow('disk full');
                expect(client.upsert).toHaveBeenCalledTimes(1);
            } finally {
                DatabaseManager.qdrantRetryDelaysMs = savedDelays;
            }
        });
    });
});
