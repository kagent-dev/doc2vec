import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import axios from 'axios';
import { JSDOM } from 'jsdom';
import { ContentProcessor } from '../content-processor';
import { DatabaseManager } from '../database';
import { Doc2Vec } from '../doc2vec';
import {
    DOC_FIELD_NAMES,
    describeGithubIssue,
    describeHtmlPage,
    describeStoredConversation,
    describeTextFile,
    parseDayText,
    pickDocFields,
    titleFromMarkdown,
    toIsoUtc,
} from '../doc-metadata';
import { Logger, LogLevel } from '../logger';
import { DatabaseConnection, DocFields, MessageMark, StoredChunk } from '../types';
import { FakeQdrant } from './fake-qdrant';
import { lookupChunks } from '../controller/chunk-inspector';
import { createQueryHandlers, createQdrantProvider, createSqliteDbProvider, DOC_FIELD_NAMES as MCP_DOC_FIELD_NAMES } from '../mcp/src/server';
import { S3Client } from '@aws-sdk/client-s3';
import BetterSqlite3 from 'better-sqlite3';
import * as sqliteVec from 'sqlite-vec';

const logger = new Logger('test', { level: LogLevel.NONE });
const filler = (length: number) => 'Some words to fill the text. '.repeat(Math.ceil(length / 29)).slice(0, length).trim();

let dir: string;
beforeEach(() => { dir = fs.mkdtempSync(path.join(os.tmpdir(), 'doc2vec-metadata-')); });
afterEach(() => {
    vi.restoreAllMocks();
    fs.rmSync(dir, { recursive: true, force: true });
});

function makeDoc2Vec(source: object): any {
    const config = path.join(dir, 'config.yaml');
    fs.writeFileSync(config, JSON.stringify({ sources: [source], embedding: { provider: 'openai', dimension: 4, openai: { api_key: 'test' } } }));
    const instance = new Doc2Vec(config) as any;
    instance.logger = logger;
    vi.spyOn(instance, 'createEmbeddings').mockImplementation(async (texts: any) => texts.map(() => [0.1, 0.2, 0.3, 0.4]));
    return instance;
}

const databaseConfig = { type: 'qdrant', params: {} };

describe('toIsoUtc', () => {
    it.each([
        ['2025-07-15T10:20:30Z', '2025-07-15T10:20:30.000Z'],
        ['2025-07-15T10:20:30.5+02:00', '2025-07-15T08:20:30.500Z'],
        ['2025-07-15 10:20:30 +0000', '2025-07-15T10:20:30.000Z'],
        ['2025-07-15T10:20', '2025-07-15T10:20:00.000Z'],
        ['2025-07-15', '2025-07-15T00:00:00.000Z'],
    ])('reads %s', (value, expected) => expect(toIsoUtc(value)).toBe(expected));

    it.each([
        '2026-02-30', '2025-13-01', '0001-01-01T00:00:00Z', '9999-12-31', '2025-07-15T25:00:00Z',
        'March 3, 2026', 'soon', '', undefined, null, 20250715, { date: '2025-07-15' },
    ])('refuses %s', (value) => expect(toIsoUtc(value)).toBeUndefined());
});

describe('chunk times', () => {
    const processor = new ContentProcessor(logger);
    const source: any = { type: 'github', product_name: 'p', version: '1' };
    const created = '2025-03-01T08:00:00.000Z';
    const march = '2025-03-04T10:00:00.000Z';
    const november = '2025-11-04T10:00:00.000Z';

    async function chunkTimes(parts: Array<[string | undefined, string]>) {
        const marks: MessageMark[] = [];
        let text = '';
        for (const [at, part] of parts) {
            marks.push({ line: text.split('\n').length - 1, at });
            text += part;
        }
        const chunks = await processor.chunkMarkdown(text, source, 'https://example.com/1', marks);
        const plain = await processor.chunkMarkdown(text, source, 'https://example.com/1');
        // The marks add the times and change nothing else
        expect(chunks.map(({ content, metadata: { content_updated_at, ...metadata } }) => ({ content, metadata }))).toEqual(plain);
        return chunks.map(({ content, metadata }) => ({ content, time: metadata.content_updated_at }));
    }

    it('gives a chunk of several short comments the time of the last', async () => {
        const chunks = await chunkTimes([
            [created, `# Issue #1: x\n\n## Description\n\n${filler(700)}\n\n`],
            [undefined, '## Comments\n\n'],
            [march, '### bob - Tue Mar 04 2025\n\nShort\n\n---\n\n'],
            [november, '### carol - Tue Nov 04 2025\n\nAlso short\n\n---\n\n'],
        ]);
        expect(chunks.map(({ time }) => time)).toEqual([created, november]);
    });

    it('does not give a chunk that ends with the bare comments heading the time of a comment', async () => {
        // The description is just short enough to be merged with the heading, and then the chunk is full
        const chunks = await chunkTimes([
            [created, `# Issue #1: x\n\n${filler(580)}\n\n`],
            [undefined, '## Comments\n\n'],
            [march, '### bob - Tue Mar 04 2025\n\nShort\n'],
        ]);
        expect(chunks[0].content.endsWith('## Comments')).toBe(true);
        expect(chunks.map(({ time }) => time)).toEqual([created, march]);
    });

    it('gives every part of a long comment the time of that comment', async () => {
        const chunks = await chunkTimes([
            [created, `# Issue #1: x\n\n${filler(700)}\n\n`],
            [march, `### bob - Tue Mar 04 2025\n\n${filler(9000)}\n\n---\n\n`],
            [november, `### carol - Tue Nov 04 2025\n\n${filler(700)}\n\n---\n\n`],
        ]);
        expect(chunks.length).toBeGreaterThan(4);
        expect(chunks[0].time).toBe(created);
        expect(chunks[chunks.length - 1].time).toBe(november);
        for (const chunk of chunks.slice(1, -1)) expect(chunk.time).toBe(march);
    });

    it('splits a line of several thousand characters at the right message', async () => {
        const chunks = await chunkTimes([
            [march, `${filler(12000)}\n`],
            [november, 'short\n'],
        ]);
        expect(chunks[chunks.length - 1].time).toBe(november);
        for (const chunk of chunks.slice(0, -1)) expect(chunk.time).toBe(march);
    });

    it('keeps the time below headings inside a comment', async () => {
        const chunks = await chunkTimes([
            [created, `# Issue #1: x\n\n${filler(700)}\n\n`],
            [march, `### bob - Tue Mar 04 2025\n\n# Report\n\n${filler(700)}\n\n## Details\n\n${filler(700)}\n\n---\n\n`],
        ]);
        const details = chunks.find(({ content }) => content.includes('## Details'))!;
        expect(details.content).not.toContain('Mar 04 2025');   // the author line left the breadcrumb
        expect(details.time).toBe(march);
    });

    it('does not read a quoted comment heading as a comment', async () => {
        const chunks = await chunkTimes([
            [created, `# Issue #1: x\n\n${filler(700)}\n\n`],
            [november, `### carol - Tue Nov 04 2025\n\nHe wrote:\n\n### bob - Tue Mar 04 2025\n\n${filler(700)}\n\n---\n\n`],
        ]);
        expect(chunks[1].time).toBe(november);
    });

    it('writes no time without messages, or when the time is not known', async () => {
        const [chunk] = await processor.chunkMarkdown('# Page\n\ntext', source, 'https://example.com/1');
        expect(Object.keys(chunk.metadata).filter((key) => /^(doc_|content_updated)/.test(key))).toEqual([]);
        expect((await chunkTimes([[undefined, '# Page\n\ntext']]))[0].time).toBeUndefined();
    });
});

describe('describeTextFile', () => {
    it('reads common front matter names in any spelling', () => {
        expect(describeTextFile('---\ntitle: My page\ncreatedAt: "2025-03-04T05:06:07.000Z"\nlast_modified_at: 2025-04-01\n---\n# Heading'))
            .toEqual({ doc_title: 'My page', doc_created_at: '2025-03-04T05:06:07.000Z', doc_updated_at: '2025-04-01T00:00:00.000Z' });
        expect(describeTextFile('---\ndate: 2025-03-04\nlast_update:\n  date: 2025-04-01\n---\n'))
            .toMatchObject({ doc_created_at: '2025-03-04T00:00:00.000Z', doc_updated_at: '2025-04-01T00:00:00.000Z' });
        expect(describeTextFile('---\r\ndate:\r\n  created: 2025-03-04\r\n  updated: 2025-04-01\r\n---\r\n'))
            .toMatchObject({ doc_created_at: '2025-03-04T00:00:00.000Z', doc_updated_at: '2025-04-01T00:00:00.000Z' });
    });

    it('takes the next name when a date is not valid, and none when no name has one', () => {
        expect(describeTextFile('---\ncreated: "{Document creation timestamp}"\ndate: 2025-03-04\n---\n').doc_created_at).toBe('2025-03-04T00:00:00.000Z');
        expect(describeTextFile('---\ndate: 2026-02-30\nlastmod: soon\n---\n# Heading')).toEqual({ doc_title: 'Heading' });
        expect(describeTextFile('---\n: [broken\n---\n# Heading')).toEqual({ doc_title: 'Heading' });
        expect(describeTextFile('no front matter')).toEqual({});
    });

    it('uses the configured names instead of the default ones', () => {
        const file = '---\ndate: 2025-03-04\nupdated: 2025-04-01\nfirst-published: 2024-01-01\n---\n';
        expect(describeTextFile(file, { created: ['first_published'] }))
            .toMatchObject({ doc_created_at: '2024-01-01T00:00:00.000Z', doc_updated_at: '2025-04-01T00:00:00.000Z' });
        expect(describeTextFile(file, { created: [], updated: [] })).toEqual({});
    });
});

it('titleFromMarkdown takes the first H1 outside a code block', () => {
    expect(titleFromMarkdown('```sh\n# a comment\n```\n## Sub\n# The [title](https://x.example) of\\_it #\n# Other')).toBe('The title of_it');
    expect(titleFromMarkdown('text')).toBeUndefined();
});

describe('describeHtmlPage', () => {
    const page = (head: string, body = '') => describeHtmlPage(new JSDOM(`<html><head>${head}</head><body>${body}</body></html>`).window.document);

    it('reads meta tags before JSON-LD', () => {
        expect(page(`
            <title>Install</title>
            <meta property="article:published_time" content="2024-02-03T10:00:00+01:00">
            <script type="application/ld+json">{"@type":"Article","datePublished":"2020-01-01","dateModified":"2025-05-06"}</script>
        `)).toEqual({ doc_title: 'Install', doc_created_at: '2024-02-03T09:00:00.000Z', doc_updated_at: '2025-05-06T00:00:00.000Z' });
    });

    it('reads JSON-LD graphs and itemprop, and survives broken JSON-LD', () => {
        expect(page('<script type="application/ld+json">{broken</script><script type="application/ld+json">{"@graph":[{"@type":"WebSite"},{"dateModified":"2025-05-06"}]}</script>'))
            .toEqual({ doc_updated_at: '2025-05-06T00:00:00.000Z' });
        expect(page('', '<meta itemprop="dateModified" content="2025-05-06">')).toEqual({ doc_updated_at: '2025-05-06T00:00:00.000Z' });
    });

    it('states no date for a listing whose articles have different dates', () => {
        expect(page('<script type="application/ld+json">[{"datePublished":"2025-05-06"},{"datePublished":"2025-06-06"}]</script>')).toEqual({});
    });
});

describe('describeGithubIssue', () => {
    const issue = { title: ' A  title ', state: 'open', created_at: '2025-03-01T08:00:00Z', updated_at: '2025-03-02T08:00:00Z', closed_at: null, state_reason: null };
    it.each([
        ['an open issue', {}, { doc_kind: 'issue', doc_state: 'open' }],
        ['an issue closed as not planned', { state: 'closed', state_reason: 'not_planned', closed_at: '2025-03-02T08:00:00Z' },
            { doc_kind: 'issue', doc_state: 'closed', doc_state_reason: 'not_planned', doc_closed_at: '2025-03-02T08:00:00.000Z' }],
        ['an open pull request', { pull_request: { merged_at: null } }, { doc_kind: 'pull_request', doc_state: 'open' }],
        ['a closed pull request', { state: 'closed', pull_request: { merged_at: null }, closed_at: '2025-03-02T08:00:00Z' },
            { doc_kind: 'pull_request', doc_state: 'closed', doc_closed_at: '2025-03-02T08:00:00.000Z' }],
        ['a merged pull request', { state: 'closed', pull_request: { merged_at: '2025-03-02T08:00:00Z' }, closed_at: '2025-03-02T08:00:00Z' },
            { doc_kind: 'pull_request', doc_state: 'merged', doc_closed_at: '2025-03-02T08:00:00.000Z' }],
    ])('describes %s', (_name, overrides, expected) => {
        expect(pickDocFields(describeGithubIssue({ ...issue, ...overrides }))).toEqual({
            doc_title: 'A title', doc_created_at: '2025-03-01T08:00:00.000Z', doc_updated_at: '2025-03-02T08:00:00.000Z', ...expected,
        });
    });
});

describe('describeStoredConversation', () => {
    const url = 'https://github.com/octo/repo/issues/5';
    const day = (date: string) => `${date}T00:00:00.000Z`;
    const header = '# Issue #5: The title\n\n- **Type:** Issue\n- **Author:** alice\n- **State:** closed\n- **Created on:** Sat Mar 01 2025\n- **Updated on:** Fri Nov 14 2025\n- **Labels:** None\n\n## Description\n\nBroken';

    function stored(contents: string[], overrides: Record<number, Partial<StoredChunk>> = {}): StoredChunk[] {
        return contents.map((content, i) => ({
            id: i, url, hash: `h${i}`, chunk_index: i, total_chunks: contents.length, heading_hierarchy: [], content: `[Topic: x]\n${content}`, fields: {}, ...overrides[i],
        }));
    }
    const times = (chunks: StoredChunk[], known?: DocFields, source: 'github' | 'zendesk' = 'github') => {
        const { fields } = describeStoredConversation(chunks, source, known);
        return chunks.map((chunk) => fields.get(chunk.id)?.content_updated_at);
    };

    it('reads the header and carries the last comment heading forward', () => {
        const chunks = stored([
            header,
            '## Comments\n\n### bob - Tue Mar 04 2025\n\nStart of a long comment',
            'its middle\n\n# Own heading\n\nmore',
            'its end\n\n---\n\n### renovate[bot] - Tue Nov 04 2025\n\nShort',
        ]);
        expect(times(chunks)).toEqual([
            day('2025-03-01'),
            day('2025-03-04'),
            day('2025-03-04'),
            day('2025-11-04'),
        ]);
        expect(describeStoredConversation(chunks, 'github').fields.get(2)).toMatchObject({
            doc_title: 'The title', doc_kind: 'issue', doc_state: 'closed',
            doc_created_at: day('2025-03-01'), doc_updated_at: day('2025-11-14'), doc_last_activity_at: day('2025-11-04'),
        });
    });

    it('prefers what the API said, and never puts a comment before its document', () => {
        const known: DocFields = { doc_kind: 'pull_request', doc_state: 'merged', doc_created_at: '2025-03-01T08:00:00.000Z', doc_updated_at: '2025-11-14T08:00:00.000Z' };
        const chunks = stored([header, '## Comments\n\n### bob - Sat Mar 01 2025\n\nSame day']);
        expect(times(chunks, known)[1]).toBe(known.doc_created_at);
        expect(describeStoredConversation(chunks, 'github', known).fields.get(0)).toMatchObject(known);
    });

    it.each([
        ['before the document', '### bob - Tue Jan 07 2025'],
        ['after its last update', '### bob - Tue Dec 02 2025'],
        ['with a weekday that does not fit', '### bob - Mon Mar 11 2025'],
        ['that does not exist', '### bob - Sun Feb 30 2025'],
        ['in another heading form', '#### bob - Tue Mar 11 2025'],
        ['in a quote', '> ### bob - Tue Mar 11 2025'],
        ['with more text', '### bob - Tue Mar 11 2025 again'],
        ['earlier than the comment that quotes it', '### bob - Mon Mar 03 2025'],
    ])('does not accept a heading %s', (_name, heading) => {
        const chunks = stored([header, `## Comments\n\n### carol - Tue Mar 04 2025\n\nQuote:\n\n${heading}\n\ntext`]);
        expect(times(chunks)[1]).toBe(day('2025-03-04'));
    });

    it('does not accept a comment heading in the description', () => {
        expect(times(stored([`${header}\n\n### bob - Tue Mar 04 2025\n\ntext`]))[0]).toBe(day('2025-03-01'));
    });

    it('does not guess the kind or the merge of an old pull request', () => {
        const old = stored([header.replace('- **Type:** Issue\n', '')]);
        const fields = describeStoredConversation(old, 'github').fields.get(0)!;
        expect(fields.doc_title).toBe('The title');
        expect(fields).not.toHaveProperty('doc_kind');
        expect(fields).not.toHaveProperty('doc_state');
        const pr = stored([header.replace('# Issue', '# PR').replace('Type:** Issue', 'Type:** Pull request')]);
        const prFields = describeStoredConversation(pr, 'github').fields.get(0)!;
        expect(prFields.doc_kind).toBe('pull_request');
        expect(prFields).not.toHaveProperty('doc_state');   // closed, or merged: the text does not say
    });

    it('leaves out what a missing chunk could have held', () => {
        const all = stored([
            header,
            '## Comments\n\n### bob - Tue Mar 04 2025\n\nfirst',
            'text of a comment whose heading is in chunk 1 or 2',
            'more text\n\n### carol - Tue Nov 04 2025\n\nlast',
        ]);
        const withoutChunk2 = [all[0], all[1], all[3]];
        expect(times(withoutChunk2)[2]).toBe(day('2025-11-04'));
        expect(describeStoredConversation(withoutChunk2, 'github').complete).toBe(false);
        expect(describeStoredConversation(withoutChunk2, 'github').fields.get(3)!.doc_last_activity_at).toBe(day('2025-11-04'));

        // Without the end, the last comment is not known
        expect(describeStoredConversation(all.slice(0, 3), 'github').fields.get(1)).not.toHaveProperty('doc_last_activity_at');
    });

    it('survives a document without chunk 0', () => {
        const chunks = stored([header, 'text without a heading', 'text\n\n### carol - Tue Nov 04 2025\n\nlast'],
            { 1: { heading_hierarchy: ['Issue #5: The title', 'Comments', 'bob - Tue Mar 04 2025'] } }).slice(1);
        expect(times(chunks)).toEqual([
            day('2025-03-04'),     // from its breadcrumb
            day('2025-11-04'),
        ]);
        expect(describeStoredConversation(chunks, 'github').fields.get(1)).not.toHaveProperty('doc_title');
    });

    it('does not trust the order when two generations of a document are mixed', () => {
        const chunks = stored([header, '## Comments\n\n### bob - Tue Mar 04 2025\n\nfirst', 'continued'], { 2: { chunk_index: 1, total_chunks: 2 } });
        expect(times(chunks)[2]).toBeUndefined();
        expect(describeStoredConversation(chunks, 'github').complete).toBe(false);
    });

    it('reads Zendesk tickets, with internal comments', () => {
        const ticket = '# Ticket #5: Help\n\n- **Status:** solved\n- **Created:** Sat Mar 01 2025\n- **Updated:** Fri Nov 14 2025\n\n## Description\n\nx';
        const chunks = stored([ticket, '## Comments\n\n### 123 - Tue Mar 04 2025\n\na\n\n---\n\n### -1 - Tue Nov 04 2025 (internal)\n\nb'])
            .map((chunk) => ({ ...chunk, url: 'https://acme.zendesk.com/agent/tickets/5' }));
        expect(times(chunks, { doc_kind: 'ticket' }, 'zendesk')[1]).toBe(day('2025-11-04'));
        expect(describeStoredConversation(chunks, 'zendesk').fields.get(0)).toMatchObject({ doc_title: 'Help', doc_state: 'solved' });
    });

    it('parseDayText accepts only the form that doc2vec writes', () => {
        expect(parseDayText('Tue Mar 04 2025')).toBe(day('2025-03-04'));
        for (const text of ['Tue Mar 4 2025', '2025-03-04', 'Invalid Date', 'Tue Foo 04 2025']) expect(parseDayText(text)).toBeUndefined();
    });
});

/** Runs the same behaviour on both databases. */
interface Store {
    connection: DatabaseConnection;
    /** Everything about the stored chunks except the document fields. */
    content: () => any;
    fields: (url: string) => DocFields[];
    /** Makes the data look as if a version without document fields had written it. */
    removeFields: () => void;
}

const stores: Record<string, () => Promise<Store>> = {
    qdrant: async () => {
        const qdrant = new FakeQdrant();
        const isField = (key: string) => (DOC_FIELD_NAMES as readonly string[]).includes(key);
        return {
            connection: qdrant.connection,
            content: () => qdrant.chunks().map(({ id, vector, payload }) =>
                ({ id, vector, payload: Object.fromEntries(Object.entries(payload).filter(([key]) => !isField(key))) })),
            fields: (url) => qdrant.chunks(url).map(({ payload }) => pickDocFields(payload)),
            removeFields: () => {
                for (const [id, point] of qdrant.points) {
                    if (point.payload.metadata_key?.startsWith('doc_fields:')) qdrant.points.delete(id);
                    else for (const key of Object.keys(point.payload).filter(isField)) delete point.payload[key];
                }
            },
        };
    },
    sqlite: async () => {
        const connection = await DatabaseManager.initDatabase(
            { type: 'github', product_name: 'p', version: '1', database_config: { type: 'sqlite', params: { db_path: path.join(dir, 'test.db') } } } as any, logger, 4,
        );
        await DatabaseManager.initDatabaseMetadata(connection, logger);
        const db = (connection as any).db;
        return {
            connection,
            content: () => [db.prepare('SELECT * FROM vec_items ORDER BY url, chunk_index').all(), db.prepare('SELECT * FROM vec_chunk_dates ORDER BY chunk_id').all()],
            fields: (url) => db.prepare(`SELECT f.* FROM vec_items v ${DatabaseManager.SQLITE_DOC_FIELDS_JOIN} WHERE v.url = ? ORDER BY v.chunk_index`).all(url).map(pickDocFields),
            removeFields: () => {
                db.exec('DROP TABLE vec_chunk_doc_fields');
                db.prepare(`DELETE FROM vec_metadata WHERE key LIKE 'doc_fields:%'`).run();
                DatabaseManager.ensureDocFieldsTable(db);   // what opening the database does
            },
        };
    },
};

describe.each(Object.keys(stores))('document fields on %s', (name) => {
    const repo = 'octo/repo';
    const issueUrl = (n: number) => `https://github.com/${repo}/issues/${n}`;
    const githubSource = { type: 'github', product_name: 'gh', version: '1', repo, start_date: '2025-01-01', max_size: 1e6, database_config: databaseConfig };
    let store: Store;
    let issues: any[];
    let comments: Record<string, any[]>;
    let requests: Array<{ url: string; params: any }>;
    let headers: Record<string, string>;

    beforeEach(async () => {
        store = await stores[name]();
        requests = [];
        headers = {};
        const issue = (number: number, overrides: object) => ({
            number, title: `Item ${number}`, user: { login: 'alice' }, labels: [], body: filler(700), state: 'open', comments: 0,
            created_at: '2025-03-01T08:00:00Z', updated_at: `2025-11-0${number}T08:00:00Z`, closed_at: null, state_reason: null, ...overrides,
        });
        issues = [
            issue(1, {}),
            issue(2, { state: 'closed', state_reason: 'completed', closed_at: '2025-11-02T08:00:00Z', comments: 2 }),
            issue(3, { state: 'closed', closed_at: '2025-11-03T08:00:00Z', pull_request: { merged_at: '2025-11-03T08:00:00Z' }, comments: 1 }),
        ];
        comments = {
            2: [
                { user: { login: 'bob' }, created_at: '2025-03-04T10:00:00Z', body: 'Short' },
                { user: { login: 'carol' }, created_at: '2025-10-04T10:00:00Z', body: 'Short too' },
            ],
            3: [{ user: { login: 'bob' }, created_at: '2025-05-04T10:00:00Z', body: filler(9000) }],
        };
        vi.spyOn(axios, 'get').mockImplementation(async (url: string, options: any) => {
            requests.push({ url, params: options?.params });
            const issueComments = /issues\/(\d+)\/comments/.exec(url);
            if (issueComments) return { data: comments[issueComments[1]] ?? [], headers };
            // Two issues per page, in the order of updated_at, with a cursor
            const since = options?.params?.since ?? new URL(url).searchParams.get('since');
            const after = Number(new URL(url).searchParams.get('after') ?? 0);
            const matching = issues.filter((item) => item.updated_at >= since);
            const next = after + 2 < matching.length ? { link: `<https://api.github.com/repos/${repo}/issues?since=${since}&after=${after + 2}>; rel="next"` } : {};
            return { data: matching.slice(after, after + 2), headers: { ...headers, ...next } };
        });
    });

    const sync = async (instance: any) =>
        instance.fetchAndProcessGitHubIssues(repo, instance.config.sources[0], store.connection, logger);
    const flag = (key: string) => DatabaseManager.getMetadataValue(store.connection, `doc_fields:${key}`, undefined, logger);

    it('writes kind, state and exact times for GitHub items', async () => {
        await sync(makeDoc2Vec(githubSource));

        const created = '2025-03-01T08:00:00.000Z';
        expect(store.fields(issueUrl(1))).toEqual([{
            doc_title: 'Item 1', doc_kind: 'issue', doc_state: 'open', doc_created_at: created, doc_updated_at: '2025-11-01T08:00:00.000Z',
            doc_last_activity_at: created, content_updated_at: created,
        }, expect.objectContaining({ content_updated_at: created })]);
        const commented = store.fields(issueUrl(2));
        expect(commented[0]).toMatchObject({ doc_state: 'closed', doc_state_reason: 'completed', doc_last_activity_at: '2025-10-04T10:00:00.000Z', content_updated_at: created });
        expect(commented[commented.length - 1]).toMatchObject({ content_updated_at: '2025-10-04T10:00:00.000Z' });
        expect(store.fields(issueUrl(3))[0]).toMatchObject({ doc_kind: 'pull_request', doc_state: 'merged', doc_closed_at: '2025-11-03T08:00:00.000Z' });
        // Everything was just written with its fields: no second walk over the list
        expect(requests.filter(({ url }) => !url.includes('/comments'))).toHaveLength(2);
        expect(await flag(`github_${repo}`)).toBe('true');
    });

    it('gives stored GitHub chunks the fields one time, without embeddings or other changes', async () => {
        const instance = makeDoc2Vec(githubSource);
        await sync(instance);
        store.removeFields();
        const before = store.content();
        const lastRun = await DatabaseManager.getLastRunDate(store.connection, repo, 'none', logger);
        instance.createEmbeddings.mockClear();
        requests = [];

        await sync(instance);

        expect(instance.createEmbeddings).not.toHaveBeenCalled();
        expect(store.content()).toEqual(before);
        expect(requests.filter(({ url }) => url.includes('/comments'))).toEqual([]);
        expect(requests.map(({ params }) => params?.since)).toContain('2025-01-01T00:00:00Z');
        expect(await DatabaseManager.getLastRunDate(store.connection, repo, 'none', logger) >= lastRun).toBe(true);
        const fields = store.fields(issueUrl(2));
        expect(fields[fields.length - 1]).toEqual({
            doc_title: 'Item 2', doc_kind: 'issue', doc_state: 'closed', doc_state_reason: 'completed',
            doc_created_at: '2025-03-01T08:00:00.000Z', doc_updated_at: '2025-11-02T08:00:00.000Z', doc_closed_at: '2025-11-02T08:00:00.000Z',
            doc_last_activity_at: '2025-10-04T00:00:00.000Z', content_updated_at: '2025-10-04T00:00:00.000Z',
        });
        for (const chunk of store.fields(issueUrl(3)).slice(1)) expect(chunk.content_updated_at).toBe('2025-05-04T00:00:00.000Z');

        requests = [];
        await sync(instance);
        expect(requests).toHaveLength(1);   // done: only the sync's own list request
    });

    it('resumes a GitHub backfill that stopped, and does not fail the sync', async () => {
        const instance = makeDoc2Vec(githubSource);
        await sync(instance);
        store.removeFields();

        const original = DatabaseManager.writeDocFields.bind(DatabaseManager);
        let calls = 0;
        const failing = vi.spyOn(DatabaseManager, 'writeDocFields').mockImplementation(async (...args) => {
            if (++calls === 2) throw new Error('database went away');
            return original(...args);
        });
        await sync(instance);
        expect(store.fields(issueUrl(1))[0]?.doc_kind).toBe('issue');
        expect(store.fields(issueUrl(3))[0]?.doc_kind).toBeUndefined();
        expect(await flag(`github_${repo}`)).toBe('2025-11-02T08:00:00Z');   // the last item of the first page

        failing.mockRestore();
        requests = [];
        await sync(instance);
        expect(requests.map(({ params }) => params?.since)).toContain('2025-11-02T08:00:00Z');
        expect(store.fields(issueUrl(3))[0]?.doc_state).toBe('merged');
        expect(await flag(`github_${repo}`)).toBe('true');
    });

    it('pauses the backfill before it uses up the GitHub quota', async () => {
        const instance = makeDoc2Vec(githubSource);
        await sync(instance);
        store.removeFields();
        headers = { 'x-ratelimit-remaining': '5', 'x-ratelimit-limit': '60' };
        await sync(instance);
        expect(store.fields(issueUrl(3))[0]?.doc_kind).toBeUndefined();
        expect(await flag(`github_${repo}`)).toBe('2025-11-02T08:00:00Z');
    });

    it('keeps exact times that a new sync wrote, and fills issues that the list no longer has', async () => {
        const instance = makeDoc2Vec(githubSource);
        await sync(instance);
        const exact = store.fields(issueUrl(2));
        await DatabaseManager.setMetadataValue(store.connection, `doc_fields:github_${repo}`, '2025-01-01T00:00:00Z', logger, 4);
        await sync(instance);
        expect(store.fields(issueUrl(2))).toEqual(exact);

        store.removeFields();
        issues = issues.filter((item) => item.number !== 2);   // deleted or moved on GitHub
        await sync(instance);
        expect(store.fields(issueUrl(2))[0]).toMatchObject({ doc_kind: 'issue', doc_state: 'closed', doc_title: 'Item 2', doc_created_at: '2025-03-01T00:00:00.000Z' });
    });

    it('keeps the fields of two documents apart when they hold the same text', async () => {
        // A bot that writes the same comment on many issues: same text, same chunk_id
        const comment = { user: { login: 'bot' }, created_at: '2025-04-04T10:00:00Z', body: `# Stale\n\n${filler(700)}` };
        comments = { 1: [comment], 3: [{ ...comment, created_at: '2025-06-04T10:00:00Z' }] };
        issues[0].comments = 1;
        const instance = makeDoc2Vec(githubSource);
        await sync(instance);
        const check = (first: string, third: string) => {
            const [one, three] = [store.fields(issueUrl(1)), store.fields(issueUrl(3))].map((fields) => fields[fields.length - 1]);
            expect(one).toMatchObject({ doc_title: 'Item 1', doc_state: 'open', content_updated_at: first });
            expect(three).toMatchObject({ doc_title: 'Item 3', doc_state: 'merged', content_updated_at: third });
        };
        check('2025-04-04T10:00:00.000Z', '2025-06-04T10:00:00.000Z');
        store.removeFields();
        await sync(instance);
        check('2025-04-04T00:00:00.000Z', '2025-06-04T00:00:00.000Z');
    });

    describe('processChunksForUrl', () => {
        const url = 'https://example.com/page';
        const chunk = (content: string, chunk_index: number, fields: DocFields) => ({
            content,
            metadata: { product_name: 'p', version: '1', branch: '', repo: '', heading_hierarchy: [], section: 's', chunk_id: content, url, chunk_index, total_chunks: 3, ...fields },
        });

        it('writes only the fields when they changed and the text did not', async () => {
            const instance = makeDoc2Vec(githubSource);
            const process = (fields: DocFields[]) => instance.processChunksForUrl(['same', 'other', 'same'].map((text, i) => chunk(text, i, fields[i])), url, store.connection, logger);
            const closed = { doc_state: 'closed', doc_closed_at: '2025-05-01T00:00:00.000Z' };
            await process([1, 2, 3].map((n) => ({ ...closed, content_updated_at: `2025-04-0${n}T00:00:00.000Z` })));
            const before = store.content();
            instance.createEmbeddings.mockClear();

            const reopened = [1, 2, 3].map((n) => ({ doc_state: 'open', content_updated_at: `2025-04-0${n}T00:00:00.000Z` }));
            expect(await process(reopened)).toBe(0);
            expect(instance.createEmbeddings).not.toHaveBeenCalled();
            expect(store.content()).toEqual(before);
            expect(store.fields(url)).toEqual(reopened);   // doc_closed_at is gone, and equal texts keep their own time

            const write = vi.spyOn(DatabaseManager, 'writeDocFields');
            await process(reopened);
            expect(await write.mock.results[0].value).toBe(0);
        });
    });

    describe('Zendesk', () => {
        const source = { type: 'zendesk', product_name: 'zd', version: '1', zendesk_subdomain: 'acme', email: 'a@example.com', api_token: 't', start_date: '2025-01-01', max_size: 1e6, database_config: databaseConfig };
        const ticketUrl = 'https://acme.zendesk.com/agent/tickets/7';
        let ticketComments: any[];
        let articles: any[];

        beforeEach(() => {
            ticketComments = [
                { author_id: 1, public: true, created_at: '2025-03-04T10:00:00Z', plain_body: 'Hello' },
                { author_id: 2, public: false, created_at: '2025-04-04T10:00:00Z', plain_body: 'Only for agents' },
            ];
            articles = [{ id: 9, title: 'How to', html_url: 'https://help.example.com/9', body: 'text', created_at: '2024-03-01T08:00:00Z', updated_at: '2025-03-01T08:00:00Z' }];
            vi.spyOn(axios, 'get').mockImplementation(async (url: string) => {
                requests.push({ url, params: undefined });
                if (url.includes('/comments.json')) return { data: { comments: ticketComments } };
                if (url.includes('/articles.json')) return { data: { articles } };
                return { data: { tickets: [{ id: 7, subject: 'Help', status: 'open', created_at: '2025-03-01T08:00:00Z', updated_at: '2025-04-04T10:00:00Z', description: filler(700) }], end_of_stream: true } };
            });
        });
        const syncTickets = (instance: any) => instance.fetchAndProcessZendeskTickets(instance.config.sources[0], store.connection, logger);
        const syncArticles = (instance: any) => instance.fetchAndProcessZendeskArticles(instance.config.sources[0], store.connection, logger);

        it('does not let a skipped internal comment change a stored date', async () => {
            await syncTickets(makeDoc2Vec(source));
            const withHidden = store.fields(ticketUrl);
            expect(withHidden[0]).toMatchObject({ doc_kind: 'ticket', doc_state: 'open', doc_title: 'Help' });
            expect(withHidden[1]).toMatchObject({ doc_last_activity_at: '2025-03-04T10:00:00.000Z', content_updated_at: '2025-03-04T10:00:00.000Z' });

            ticketComments.pop();
            store = await stores.qdrant();
            await syncTickets(makeDoc2Vec(source));
            expect(store.fields(ticketUrl)).toEqual(withHidden);
        });

        it('uses the time of an internal comment that is stored', async () => {
            await syncTickets(makeDoc2Vec({ ...source, include_internal_comments: true }));
            expect(store.fields(ticketUrl)[1]).toMatchObject({ content_updated_at: '2025-04-04T10:00:00.000Z' });
        });

        it('fills stored tickets from their text, with no request per ticket', async () => {
            const instance = makeDoc2Vec(source);
            await syncTickets(instance);
            store.removeFields();
            const before = store.content();
            requests = [];
            await syncTickets(instance);
            expect(requests).toHaveLength(1);
            expect(store.content()).toEqual(before);
            expect(store.fields(ticketUrl)[1]).toEqual({
                doc_title: 'Help', doc_kind: 'ticket', doc_state: 'open', doc_created_at: '2025-03-01T00:00:00.000Z', doc_updated_at: '2025-04-04T00:00:00.000Z',
                doc_last_activity_at: '2025-03-04T00:00:00.000Z', content_updated_at: '2025-03-04T00:00:00.000Z',
            });
            expect(await flag('zendesk_tickets_acme')).toBe('true');
        });

        it('describes articles, and fills stored ones that are now before the start date', async () => {
            await syncArticles(makeDoc2Vec(source));
            const expected = [{
                doc_title: 'How to', doc_kind: 'article', doc_created_at: '2024-03-01T08:00:00.000Z', doc_updated_at: '2025-03-01T08:00:00.000Z',
                doc_last_activity_at: '2025-03-01T08:00:00.000Z', content_updated_at: '2025-03-01T08:00:00.000Z',
            }];
            expect(store.fields('https://help.example.com/9')).toEqual(expected);
            store.removeFields();
            const later = makeDoc2Vec({ ...source, start_date: '2025-06-01' });
            await syncArticles(later);
            expect(store.fields('https://help.example.com/9')).toEqual(expected);
            expect(later.createEmbeddings).not.toHaveBeenCalled();
        });
    });

    it('describes local files, and a file with no dates gets none', async () => {
        const files = path.join(dir, 'files');
        fs.mkdirSync(path.join(files, 'sub'), { recursive: true });
        fs.writeFileSync(path.join(files, 'dated.md'), '---\ntitle: Dated\ndate: 2025-03-04\nreviewed: 2025-05-05\n---\ntext');
        fs.writeFileSync(path.join(files, 'sub', 'plain.md'), 'text only');
        fs.writeFileSync(path.join(files, 'page.html'), '<html><head><title>T</title><meta property="article:modified_time" content="2025-06-01"></head><body><p>Hello</p></body></html>');
        const source = { type: 'local_directory', product_name: 'f', version: '1', path: files, url_rewrite_prefix: 'https://f.example', include_extensions: ['.md', '.html'], max_size: 1e6, database_config: databaseConfig };
        vi.spyOn(DatabaseManager, 'initDatabase').mockResolvedValue(store.connection);
        const instance = makeDoc2Vec(source);
        await instance.processLocalDirectory(instance.config.sources[0], logger);
        const at = (date: string) => ({ doc_last_activity_at: `${date}T00:00:00.000Z`, content_updated_at: `${date}T00:00:00.000Z` });
        expect(store.fields('https://f.example/dated.md')).toEqual([{ doc_title: 'Dated', doc_kind: 'file', doc_created_at: '2025-03-04T00:00:00.000Z', ...at('2025-03-04') }]);
        expect(store.fields('https://f.example/sub/plain.md')).toEqual([{ doc_title: 'sub/plain.md', doc_kind: 'file' }]);
        expect(store.fields('https://f.example/page.html')).toEqual([{ doc_title: 'T', doc_kind: 'file', doc_updated_at: '2025-06-01T00:00:00.000Z', ...at('2025-06-01') }]);

        // New names in the configuration reach stored chunks without embeddings
        const configured = makeDoc2Vec({ ...source, front_matter_dates: { updated: ['reviewed'] } });
        await configured.processLocalDirectory(configured.config.sources[0], logger);
        expect(configured.createEmbeddings).not.toHaveBeenCalled();
        expect(store.fields('https://f.example/dated.md')[0]).toMatchObject({ doc_updated_at: '2025-05-05T00:00:00.000Z', ...at('2025-05-05') });
    });

    it('fills stored code chunks of this source only', async () => {
        const code = path.join(dir, 'code');
        fs.mkdirSync(code);
        fs.writeFileSync(path.join(code, 'a.txt'), 'some code');
        const source = { type: 'code', source: 'local_directory', product_name: 'c', version: '1', path: code, include_extensions: ['.txt'], max_size: 1e6, database_config: databaseConfig };
        vi.spyOn(DatabaseManager, 'initDatabase').mockResolvedValue(store.connection);
        const instance = makeDoc2Vec(source);
        await instance.processCodeSource(instance.config.sources[0], logger);
        const url = `file://${path.join(code, 'a.txt')}`;
        expect(store.fields(url)).toEqual([{ doc_title: 'a.txt', doc_kind: 'code' }]);

        const other = { product_name: 'c', version: '1', branch: '', repo: '', heading_hierarchy: ['Page'], section: 'Page', chunk_id: 'page', url: 'https://docs.example.com/Page', chunk_index: 0, total_chunks: 1 };
        await instance.processChunksForUrl([{ content: 'A page of another source', metadata: other }], other.url, store.connection, logger);
        store.removeFields();
        instance.createEmbeddings.mockClear();
        await instance.processCodeSource(instance.config.sources[0], logger);
        expect(store.fields(url)).toEqual([{ doc_title: 'a.txt', doc_kind: 'code' }]);
        expect(store.fields(other.url)[0] ?? {}).toEqual({});
        expect(instance.createEmbeddings).not.toHaveBeenCalled();
    });
});

it('leaves the metadata points alone and never replaces a payload', async () => {
    const qdrant = new FakeQdrant();
    const metadata = { is_metadata: true, metadata_key: 'k', metadata_value: 'v', url: 'https://github.com/octo/repo/issues/1', product_name: 'system', version: 'metadata' };
    qdrant.points.set('meta', { id: 'meta', vector: [0], payload: { ...metadata } });
    qdrant.points.set('chunk', { id: 'chunk', vector: [1], payload: { url: metadata.url, content: 'text', hash: 'h', chunk_index: 0, total_chunks: 1 } });

    const listed = [];
    for await (const page of DatabaseManager.chunksWithoutDocKind(qdrant.connection, { urlPrefix: 'https://github.com/octo/repo/issues/' })) listed.push(...page);
    expect(listed.map(({ id }) => id)).toEqual(['chunk']);
    const stored = await DatabaseManager.getStoredChunks(qdrant.connection, [metadata.url]);
    expect(stored.get(metadata.url)!.map(({ id }) => id)).toEqual(['chunk']);

    await DatabaseManager.writeDocFields(qdrant.connection, stored.get(metadata.url)!.map((chunk) => ({ chunk, fields: { doc_kind: 'issue' as const } })));
    expect(qdrant.batchUpdates).toEqual([[{ set_payload: { payload: { doc_kind: 'issue' }, points: ['chunk'] } }]]);
    expect(qdrant.points.get('chunk')!.payload.content).toBe('text');
    expect(qdrant.points.get('meta')!.payload).toEqual(metadata);
});

describe('website dates', () => {
    const base = 'https://example.com/docs/';
    const source = { type: 'website', product_name: 'w', version: '1', url: base, sitemap_url: 'https://example.com/sitemap.xml', max_size: 1e6, render_mode: 'http', database_config: databaseConfig };
    let qdrant: FakeQdrant;
    let homeLastmod: string;

    beforeEach(() => {
        qdrant = new FakeQdrant();
        homeLastmod = '2025-02-02';
        vi.spyOn(DatabaseManager, 'initDatabase').mockResolvedValue(qdrant.connection);
        vi.stubEnv('DOC2VEC_REPORT_DIR', dir);
        vi.spyOn(axios, 'head').mockResolvedValue({ headers: { etag: '"1"' } } as any);
        vi.spyOn(axios, 'get').mockImplementation(async (url: string) => {
            if (url.endsWith('sitemap.xml')) {
                return { data: `<urlset><url><loc>${base}</loc><lastmod>${homeLastmod}</lastmod></url><url><loc>${base}a</loc></url><url><loc>${base}b</loc><lastmod>2025-02-03</lastmod></url></urlset>` };
            }
            const stated = url === `${base}b` ? '<meta property="article:modified_time" content="2025-01-05T00:00:00Z">' : '';
            return { status: 200, headers: { 'content-type': 'text/html', etag: '"1"' }, data: `<html><head><title>x</title>${stated}</head><body><main><h1>Page ${url.slice(base.length)}.</h1><p>${filler(700)}</p></main></body></html>` };
        });
    });
    afterEach(() => vi.unstubAllEnvs());

    const crawl = async (overrides = {}) => {
        const instance = makeDoc2Vec({ ...source, ...overrides });
        await instance.processWebsite(instance.config.sources[0], logger);
        return instance;
    };
    const updated = (page: string) => qdrant.chunks(`${base}${page}`)[0].payload.doc_updated_at;

    it('uses only the dates that a page states, unless the source trusts its sitemap', async () => {
        await crawl();
        expect(qdrant.chunks(`${base}b`)[0].payload).toMatchObject({ doc_kind: 'page', doc_title: 'Page b.', content_updated_at: '2025-01-05T00:00:00.000Z' });
        expect(updated('')).toBeUndefined();

        // Turning the setting on reaches the stored pages without embeddings,
        // although their lastmod did not change
        const second = await crawl({ use_sitemap_lastmod: true });
        expect(second.createEmbeddings).not.toHaveBeenCalled();
        expect(updated('')).toBe('2025-02-02T00:00:00.000Z');
        expect(updated('b')).toBe('2025-01-05T00:00:00.000Z');  // the page's own statement wins
        expect(updated('a')).toBeUndefined();                    // a parent's lastmod is not this page's date

        const get = vi.mocked(axios.get);
        get.mockClear();
        await crawl({ use_sitemap_lastmod: true });
        expect(get.mock.calls.map(([url]) => url)).not.toContain(base);   // back to normal caching

        // A new lastmod is the new date, although the ETag says that the page is the same
        homeLastmod = '2025-08-08';
        const last = await crawl({ use_sitemap_lastmod: true });
        expect(last.createEmbeddings).not.toHaveBeenCalled();
        expect(updated('')).toBe('2025-08-08T00:00:00.000Z');
    });
});

describe('S3 dates', () => {
    const source = { type: 's3', product_name: 's', version: '1', bucket: 'b', max_size: 1e6, database_config: databaseConfig };

    it('uses the dates in the file, and the upload time only when the source asks for it', async () => {
        const qdrant = new FakeQdrant();
        vi.spyOn(DatabaseManager, 'initDatabase').mockResolvedValue(qdrant.connection);
        const files: Record<string, string> = { 'dated.md': '---\nupdated: 2025-01-05\n---\n# Dated', 'plain.md': '# Plain' };
        const uploaded = new Date('2025-04-04T10:00:00Z');
        vi.spyOn(S3Client.prototype, 'send').mockImplementation(async (command: any) => command.input.Key
            ? { Body: { transformToString: async () => files[command.input.Key] } }
            : { Contents: Object.keys(files).map((Key) => ({ Key, LastModified: uploaded, Size: 10 })) });
        const sync = async (overrides = {}) => {
            const instance = makeDoc2Vec({ ...source, ...overrides });
            await instance.processS3(instance.config.sources[0], logger);
            return instance;
        };
        const updated = () => qdrant.chunks().map(({ payload }) => [payload.doc_title, payload.doc_updated_at]);

        await sync();
        expect(updated()).toEqual([['Dated', '2025-01-05T00:00:00.000Z'], ['Plain', undefined]]);
        const second = await sync({ use_last_modified: true });
        expect(second.createEmbeddings).not.toHaveBeenCalled();
        expect(updated()).toEqual([['Dated', '2025-01-05T00:00:00.000Z'], ['Plain', uploaded.toISOString()]]);
    });
});

describe('readers', () => {
    const url = 'https://github.com/octo/repo/issues/5';
    const fields: DocFields = {
        doc_title: 'Crash on start', doc_kind: 'issue', doc_state: 'closed', doc_state_reason: 'completed', doc_created_at: '2025-03-01T08:00:00.000Z',
        content_updated_at: '2025-11-04T10:00:00.000Z',
    };
    const chunk = (overrides: object) => ({
        content: 'crash text',
        metadata: { product_name: 'p', version: '1', branch: '', repo: '', heading_hierarchy: ['H'], section: 'H', chunk_id: 'same-id', url, chunk_index: 0, total_chunks: 1, ...overrides },
    });
    const config = (dbPath: string): any => ({ type: 'github', product_name: 'p', version: '1', repo: 'octo/repo', database_config: { type: 'sqlite', params: { db_path: dbPath } } });
    const inspect = async (dbPath: string) =>
        (await lookupChunks(JSON.stringify({ sources: [config(dbPath)] }), { product_name: 'p' }, url)).chunks;
    const mcpTexts = async (provider: any, dbName: string) => {
        const handlers = createQueryHandlers({ ...provider, createEmbeddings: async () => [0.1, 0.2, 0.3, 0.4], options: { hybrid: true } });
        const found = await handlers.queryDocumentationToolHandler({ queryText: 'crash', dbName, limit: 4 });
        const read = await handlers.getChunksToolHandler({ dbName, filePath: url });
        return [found, read].map((result) => result.content[0].text);
    };
    const expectShown = (text: string) => {
        for (const line of ['Title: Crash on start', 'Kind: issue', 'State: closed (completed)', 'Content updated: 2025-11-04T10:00:00Z', 'Document created: 2025-03-01T08:00:00Z']) {
            expect(text).toContain(`  ${line}\n`);
        }
        expect(text).not.toMatch(/undefined|Last activity/);
    };

    it('show the fields of a SQLite database, and open one that an older version wrote', async () => {
        // The tables of 2.22, with one chunk
        const dbPath = path.join(dir, 'old.db');
        const old = new BetterSqlite3(dbPath, { allowExtension: true } as any);
        sqliteVec.load(old);
        old.exec(`CREATE VIRTUAL TABLE vec_items USING vec0(embedding FLOAT[4], product_name TEXT, version TEXT, branch TEXT, repo TEXT, heading_hierarchy TEXT,
            section TEXT, chunk_id TEXT UNIQUE, content TEXT, url TEXT, hash TEXT, chunk_index INTEGER, total_chunks INTEGER)`);
        old.prepare(`INSERT INTO vec_items (embedding, product_name, version, branch, repo, heading_hierarchy, section, chunk_id, content, url, hash, chunk_index, total_chunks) VALUES (?, 'p', '1', '', '', '["H"]', 'H', 'same-id', 'crash text', ?, 'h', ?, ?)`)
            .run(new Float32Array([0.1, 0.2, 0.3, 0.4]), url, 0n, 1n);
        old.close();
        const provider = () => createSqliteDbProvider({ dbDir: dir, sqliteVec, Database: BetterSqlite3 as any, fs, path });

        // Readers of the new version work before the first sync
        expect((await inspect(dbPath))[0]).toMatchObject({ content: 'crash text', created_at: null });
        for (const text of await mcpTexts(provider(), dbPath)) expect(text).toContain('Content: crash text');

        const connection: any = await DatabaseManager.initDatabase(config(dbPath), logger, 4);
        const [stored] = (await DatabaseManager.getStoredChunks(connection, [url])).get(url)!;
        await DatabaseManager.writeDocFields(connection, [{ chunk: stored, fields }]);
        // Another document with the same text must not lend its fields
        DatabaseManager.insertVectorsSQLite(connection.db, chunk({ url: 'https://other.example', doc_title: 'Other' }) as any, [1, 1, 1, 1], logger, 'h');
        connection.db.close();

        expect((await inspect(dbPath))[0]).toMatchObject(fields);
        for (const text of await mcpTexts(provider(), dbPath)) expectShown(text);
    });

    it('show the fields of a Qdrant collection', async () => {
        const qdrant: any = new FakeQdrant();
        await DatabaseManager.storeChunksInQdrant(qdrant.connection, [{ chunk: chunk(fields) as any, embedding: [1] }]);
        qdrant.query = async () => ({ points: qdrant.chunks().map((point: any) => ({ ...point, score: 0.5 })) });
        const texts = await mcpTexts(createQdrantProvider({ client: { query: qdrant.query, scroll: (name: string, params: any) => qdrant.scroll(name, params) } }), 'c');
        for (const text of texts) expectShown(text);
    });

    it('know the same fields as the writer', () => expect(MCP_DOC_FIELD_NAMES).toEqual(DOC_FIELD_NAMES));
});
