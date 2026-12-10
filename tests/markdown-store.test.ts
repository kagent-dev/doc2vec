import { describe, it, expect, vi, beforeEach } from 'vitest';
import { Logger, LogLevel } from '../logger';

const query = vi.fn();
const end = vi.fn();

vi.mock('pg', () => ({
    Pool: vi.fn().mockImplementation(function () {
        return { query, end };
    }),
}));

import { MarkdownStore } from '../markdown-store';

const testLogger = new Logger('test', { level: LogLevel.NONE });

describe('MarkdownStore', () => {
    beforeEach(() => {
        query.mockReset();
        query.mockResolvedValue({ rows: [] });
    });

    it('adds final_url to a table that predates it, and indexes it', async () => {
        const store = new MarkdownStore({ connection_string: 'postgres://unused' }, testLogger);
        await store.init();

        const statements = query.mock.calls.map(([sql]) => String(sql).replace(/\s+/g, ' ').trim());
        expect(statements[0]).toContain('CREATE TABLE IF NOT EXISTS "markdown_pages"');
        expect(statements[0]).toContain('final_url TEXT');
        expect(statements[1]).toBe('ALTER TABLE "markdown_pages" ADD COLUMN IF NOT EXISTS final_url TEXT');
        expect(statements[2]).toBe(
            'CREATE INDEX IF NOT EXISTS "markdown_pages_final_url_idx" ON "markdown_pages" (final_url)'
        );
    });

    it('names the index after a custom table', async () => {
        const store = new MarkdownStore({ connection_string: 'postgres://unused', table_name: 'pages' }, testLogger);
        await store.init();

        expect(String(query.mock.calls[2][0])).toContain('"pages_final_url_idx" ON "pages" (final_url)');
    });

    describe('when the role cannot alter the table', () => {
        const notOwner = Object.assign(new Error('must be owner of table markdown_pages'), { code: '42501' });
        const failAlter = (columnExists: boolean) => {
            query.mockImplementation(async (sql: unknown) => {
                const text = String(sql);
                if (text.includes('ALTER TABLE')) throw notOwner;
                if (text.includes('information_schema.columns')) {
                    return { rows: columnExists ? [{ '?column?': 1 }] : [] };
                }
                return { rows: [] };
            });
        };

        it('keeps syncing and writes rows without final_url', async () => {
            failAlter(false);
            const store = new MarkdownStore({ connection_string: 'postgres://unused' }, testLogger);

            await expect(store.init()).resolves.toBeUndefined();
            expect(store.storesFinalUrl).toBe(false);
            // No index on a column that is not there.
            expect(query.mock.calls.some(([sql]) => String(sql).includes('CREATE INDEX'))).toBe(false);

            query.mockClear();
            await store.upsertMarkdown('https://example.com/a', 'product', '# A', 'https://example.com/b');
            const [sql, params] = query.mock.calls[0];
            expect(String(sql)).not.toContain('final_url');
            expect(params).toEqual(['https://example.com/a', 'product', '# A']);
        });

        it('uses the column when an owner already added it', async () => {
            failAlter(true);
            const store = new MarkdownStore({ connection_string: 'postgres://unused' }, testLogger);

            await store.init();
            expect(store.storesFinalUrl).toBe(true);

            query.mockClear();
            await store.upsertMarkdown('https://example.com/a', 'product', '# A', 'https://example.com/b');
            expect(query.mock.calls[0][1]).toEqual(['https://example.com/a', 'product', '# A', 'https://example.com/b']);
        });
    });

    it('keeps the column when only the index cannot be created', async () => {
        query.mockImplementation(async (sql: unknown) => {
            if (String(sql).includes('CREATE INDEX')) throw new Error('permission denied');
            return { rows: [] };
        });
        const store = new MarkdownStore({ connection_string: 'postgres://unused' }, testLogger);

        await expect(store.init()).resolves.toBeUndefined();
        expect(store.storesFinalUrl).toBe(true);
    });

    it('stores the redirect target beside the requested URL', async () => {
        const store = new MarkdownStore({ connection_string: 'postgres://unused' }, testLogger);
        await store.upsertMarkdown(
            'https://example.com/docs/1.x/page/', 'product', '# Page',
            'https://example.com/docs/latest/page/'
        );

        const [sql, params] = query.mock.calls[0];
        expect(String(sql)).toContain('final_url    = EXCLUDED.final_url');
        expect(params).toEqual([
            'https://example.com/docs/1.x/page/', 'product', '# Page',
            'https://example.com/docs/latest/page/',
        ]);
    });

    it('stores the requested URL as the final URL when none is given', async () => {
        const store = new MarkdownStore({ connection_string: 'postgres://unused' }, testLogger);
        await store.upsertMarkdown('https://example.com/page', 'product', '# Page');

        expect(query.mock.calls[0][1]).toEqual([
            'https://example.com/page', 'product', '# Page', 'https://example.com/page',
        ]);
    });
});
