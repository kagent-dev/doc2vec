import { Pool, PoolConfig } from 'pg';
import { MarkdownStoreConfig } from './types';
import { Logger } from './logger';

/**
 * Stores generated markdown for website pages in a Postgres table.
 *
 * Table schema (single shared table, default name `markdown_pages`):
 *   url          TEXT PRIMARY KEY
 *   product_name TEXT NOT NULL
 *   markdown     TEXT NOT NULL
 *   updated_at   TIMESTAMPTZ DEFAULT NOW()
 *   final_url    TEXT
 *
 * `url` is the URL the crawler requested, and it stays the key: the ETag and
 * lastmod state, the known-URL list and the obsolete-page cleanup are all
 * keyed on it and scoped to the source's URL prefix.  `final_url` is where
 * the request ended after redirects.  A site that renames a section and
 * redirects the old paths (/docs/1.x/... -> /docs/latest/...) keeps serving
 * the old URLs, but every link inside its pages names the new ones, so a
 * reader that looks a page up by a link it found in another page needs
 * `final_url` to find the row.  NULL means the row was written before the
 * column existed.
 *
 * When a website source has `markdown_store: true`, the crawl loop uses this
 * store to decide whether to force-process a page that would otherwise be
 * skipped by lastmod / ETag caching.  If the URL is not yet in Postgres the
 * page is processed regardless of cache signals, ensuring the table is fully
 * populated after the first sync.  On subsequent syncs only pages with
 * detected changes are updated.
 */
export class MarkdownStore {
    private pool: Pool;
    private tableName: string;
    private logger: Logger;
    // Whether the table has the final_url column.  False only when init()
    // could not add it to a table that predates it.
    private hasFinalUrl = true;

    constructor(config: MarkdownStoreConfig, logger: Logger) {
        this.logger = logger.child('markdown-store');
        this.tableName = config.table_name ?? 'markdown_pages';

        const poolConfig: PoolConfig = {};

        if (config.connection_string) {
            poolConfig.connectionString = config.connection_string;
        } else {
            if (config.host) poolConfig.host = config.host;
            if (config.port) poolConfig.port = config.port;
            if (config.database) poolConfig.database = config.database;
            if (config.user) poolConfig.user = config.user;
            if (config.password) poolConfig.password = config.password;
        }

        this.pool = new Pool(poolConfig);
    }

    /**
     * Create the markdown table if it doesn't already exist.
     */
    async init(): Promise<void> {
        const query = `
            CREATE TABLE IF NOT EXISTS ${this.escapeIdentifier(this.tableName)} (
                url          TEXT PRIMARY KEY,
                product_name TEXT NOT NULL,
                markdown     TEXT NOT NULL,
                updated_at   TIMESTAMPTZ DEFAULT NOW(),
                final_url    TEXT
            );
        `;
        await this.pool.query(query);
        await this.ensureFinalUrlColumn();
        this.logger.info(`Initialized Postgres markdown store (table: ${this.tableName})`);
    }

    /**
     * Whether upserts record the post-redirect URL.  False when the table
     * predates the final_url column and this role could not add it.
     */
    get storesFinalUrl(): boolean {
        return this.hasFinalUrl;
    }

    /**
     * Add final_url, and an index on it, to a table created before the column
     * existed.
     *
     * Both statements need the table's owner.  A deployment whose role only
     * has INSERT/UPDATE on a table someone else created must keep syncing, so
     * a failure here is not fatal: the store goes on writing rows the way it
     * did before, without final_url, and says so once.
     */
    private async ensureFinalUrlColumn(): Promise<void> {
        const table = this.escapeIdentifier(this.tableName);
        try {
            await this.pool.query(`ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS final_url TEXT`);
        } catch (alterError) {
            // ALTER checks ownership before it checks whether the column is
            // there, so it also fails on a table an owner already migrated.
            let exists = false;
            try {
                const result = await this.pool.query(
                    `SELECT 1 FROM information_schema.columns
                     WHERE table_schema = current_schema() AND table_name = $1 AND column_name = 'final_url'`,
                    [this.tableName]
                );
                exists = result.rows.length > 0;
            } catch {
                // Treat an unreadable catalog as "column not there".
            }
            if (!exists) {
                this.hasFinalUrl = false;
                this.logger.warn(
                    `Could not add the final_url column to ${this.tableName}; markdown is stored without it, ` +
                    `so pages cannot be looked up by the URL they redirect to. ` +
                    `Run as the table owner: ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS final_url TEXT;`,
                    alterError
                );
                return;
            }
        }

        try {
            await this.pool.query(
                `CREATE INDEX IF NOT EXISTS ${this.escapeIdentifier(this.tableName + '_final_url_idx')} ` +
                `ON ${table} (final_url)`
            );
        } catch (indexError) {
            // The column works without the index; lookups by final_url are
            // only slower.
            this.logger.warn(`Could not create the final_url index on ${this.tableName}:`, indexError);
        }
    }

    /**
     * Return the set of URLs that already have markdown stored for a given URL
     * prefix (e.g., "https://istio.io/latest/docs/").  This is called once
     * before the crawl starts so the crawler can decide which pages need
     * force-processing.
     */
    async getUrlsWithMarkdown(urlPrefix: string): Promise<Set<string>> {
        const result = await this.pool.query(
            `SELECT url FROM ${this.escapeIdentifier(this.tableName)} WHERE url LIKE $1`,
            [urlPrefix + '%']
        );
        return new Set(result.rows.map((row: { url: string }) => row.url));
    }

    /**
     * Insert or update the markdown for a URL.  Called after a page is
     * successfully processed (fetched + converted to markdown).
     *
     * `finalUrl` is the URL the request ended on after redirects.  It equals
     * `url` for a page that does not redirect; it is stored either way, so a
     * NULL only ever means "not recorded yet".
     */
    async upsertMarkdown(url: string, productName: string, markdown: string, finalUrl?: string): Promise<void> {
        if (!this.hasFinalUrl) {
            await this.pool.query(`
                INSERT INTO ${this.escapeIdentifier(this.tableName)} (url, product_name, markdown, updated_at)
                VALUES ($1, $2, $3, NOW())
                ON CONFLICT (url) DO UPDATE SET
                    product_name = EXCLUDED.product_name,
                    markdown     = EXCLUDED.markdown,
                    updated_at   = NOW();
            `, [url, productName, markdown]);
            return;
        }
        const query = `
            INSERT INTO ${this.escapeIdentifier(this.tableName)} (url, product_name, markdown, updated_at, final_url)
            VALUES ($1, $2, $3, NOW(), $4)
            ON CONFLICT (url) DO UPDATE SET
                product_name = EXCLUDED.product_name,
                markdown     = EXCLUDED.markdown,
                updated_at   = NOW(),
                final_url    = EXCLUDED.final_url;
        `;
        await this.pool.query(query, [url, productName, markdown, finalUrl ?? url]);
    }

    /**
     * Remove a URL from the store (e.g., when a HEAD request returns 404).
     */
    async deleteMarkdown(url: string): Promise<void> {
        await this.pool.query(
            `DELETE FROM ${this.escapeIdentifier(this.tableName)} WHERE url = $1`,
            [url]
        );
    }

    /**
     * Close the connection pool.  Should be called once after all sources have
     * been processed.
     */
    async close(): Promise<void> {
        await this.pool.end();
        this.logger.info('Postgres markdown store connection pool closed');
    }

    /**
     * Escape a SQL identifier (table name) to prevent injection.
     * Uses double-quoting per the SQL standard.
     */
    private escapeIdentifier(identifier: string): string {
        return '"' + identifier.replace(/"/g, '""') + '"';
    }
}
