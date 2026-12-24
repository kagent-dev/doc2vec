import { afterEach, describe, expect, it, vi } from 'vitest';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import axios from 'axios';
import { Doc2Vec } from '../doc2vec';
import { Utils } from '../utils';
import { FakeQdrant } from './fake-qdrant';

/**
 * The text of a chunk, its hash and its point id must stay the same between
 * releases: a changed text makes every user pay for all embeddings again. The
 * digests below were made by running this file on 2.22.0. Change one only when
 * a release changes the stored text on purpose.
 */
const EXPECTED = {
    github: 'f8ea7eaca7083f10ef3dd3dd77a0073997b8ce488e866de4dc6e0698772f419a',
    zendesk: '35253ce507bb3de2e97d8fa4e54cc6b3a46579ff70cfba7af3f8fbb7efc1bb07',
    zendeskInternal: 'd33fbfcbede72e5cfbf9fb441d96b68833c3e10e763d31dc5a2ab74eff2fffa4',
    article: '3f3d4d87960545a17c6859c9198e7b0d69cb012eb562dc6361a4f1b4efd27824',
};

const long = (label: string, length: number) => `${label} sentence with some words. `.repeat(Math.ceil(length / 30)).slice(0, length);

const issues = [
    { number: 1, title: 'No comments', state: 'open', body: null, comments: 0 },
    { number: 2, title: 'Short  comments [link](#x)', state: 'closed', body: 'Short body', comments: 3, state_reason: 'completed', closed_at: '2025-11-20T09:00:00Z' },
    { number: 3, title: 'Long 🚀 one', state: 'closed', body: long('body', 5000), comments: 3, pull_request: { merged_at: '2025-11-20T09:00:00Z' }, closed_at: '2025-11-20T09:00:00Z' },
].map((issue) => ({ user: { login: 'alice' }, labels: [{ name: 'bug' }], created_at: '2025-03-03T10:00:00Z', updated_at: '2025-11-20T09:00:00Z', ...issue }));

const githubComments: Record<string, any[]> = {
    2: [
        { user: { login: 'bob' }, created_at: '2025-03-04T10:00:00Z', body: 'First\r\nline' },
        { user: { login: 'carol' }, created_at: '2025-07-04T10:00:00Z', body: '# Own heading\n\ntext\n\n### dave - Mon Mar 03 2025\n\nquoted' },
        { user: { login: 'renovate[bot]' }, created_at: '2025-11-04T10:00:00Z', body: '```\n# not a heading\n```' },
    ],
    3: [
        { user: { login: 'bob' }, created_at: '2025-03-04T10:00:00Z', body: long('🚀 comment', 9000) },
        { user: { login: 'carol' }, created_at: '2025-07-04T10:00:00Z', body: `${long('middle', 700)}\n\n## Part\n\n${long('part', 800)}` },
        { user: { login: 'bob' }, created_at: '2025-11-04T10:00:00Z', body: 'Thanks' },
    ],
};

const ticket = {
    id: 7, subject: 'Help', status: 'solved', priority: 'high', type: 'question', requester_id: 1, assignee_id: 2,
    created_at: '2025-03-03T10:00:00Z', updated_at: '2025-11-20T09:00:00Z', tags: ['a', 'b'], description: long('description', 900),
};
const ticketComments = [
    { author_id: 1, public: true, created_at: '2025-03-04T10:00:00Z', plain_body: 'Hello&nbsp;there' },
    { author_id: 2, public: false, created_at: '2025-05-04T10:00:00Z', plain_body: long('internal', 700) },
    { author_id: 2, public: true, created_at: '2025-07-04T10:00:00Z', plain_body: '' },
];
const article = {
    id: 9, title: 'How to', author_id: 1, section_id: 2, html_url: 'https://acme.zendesk.com/hc/en-us/articles/9', body: '<h2>Step</h2><p>Do it</p>',
    created_at: '2025-03-03T10:00:00Z', updated_at: '2025-11-20T09:00:00Z', vote_sum: 1, vote_count: 2, label_names: ['x'],
};

describe('stored chunks are the same as in the release before document fields', () => {
    let dir: string;
    afterEach(() => {
        vi.restoreAllMocks();
        fs.rmSync(dir, { recursive: true, force: true });
    });

    async function sync(source: object, method: string, args: (config: any) => any[]): Promise<{ digest: string; count: number }> {
        // The generated text holds the local day of each date
        expect(new Date('2025-03-03T10:00:00Z').toDateString()).toBe('Mon Mar 03 2025');
        dir = fs.mkdtempSync(path.join(os.tmpdir(), 'doc2vec-identity-'));
        const config = path.join(dir, 'config.yaml');
        fs.writeFileSync(config, JSON.stringify({ sources: [source], embedding: { provider: 'openai', dimension: 2, openai: { api_key: 'test' } } }));
        const instance = new Doc2Vec(config) as any;
        vi.spyOn(instance, 'createEmbeddings').mockImplementation(async (texts: any) => texts.map(() => [0.1, 0.2]));
        vi.spyOn(axios, 'get').mockImplementation(async (url: string) => {
            const issueComments = /issues\/(\d+)\/comments/.exec(url);
            if (issueComments) return { data: githubComments[issueComments[1]] ?? [], headers: {} };
            if (url.includes('api.github.com')) return { data: issues, headers: {} };
            if (url.includes('/comments.json')) return { data: { comments: ticketComments }, headers: {} };
            if (url.includes('/incremental/tickets/')) return { data: { tickets: [ticket], end_of_stream: true }, headers: {} };
            if (url.includes('/articles.json')) return { data: { articles: [article] }, headers: {} };
            throw new Error(`unexpected request ${url}`);
        });
        const qdrant = new FakeQdrant();
        await instance[method](...args(instance.config.sources[0]).map((arg) => arg === 'db' ? qdrant.connection : arg === 'logger' ? instance.logger : arg));
        const chunks = qdrant.chunks().map(({ id, payload: p }) =>
            [id, p.content, p.hash, p.original_chunk_id, p.heading_hierarchy, p.section, p.chunk_index, p.total_chunks, p.url]);
        return { digest: Utils.generateHash(JSON.stringify(chunks)), count: chunks.length };
    }

    const zendesk = { type: 'zendesk', product_name: 'zd', version: '1', zendesk_subdomain: 'acme', email: 'a@example.com', api_token: 't', start_date: '2025-01-01', max_size: 1e6, database_config: { type: 'qdrant', params: {} } };

    it('GitHub issues and pull requests', async () => {
        const source = { type: 'github', product_name: 'gh', version: '1', repo: 'octo/repo', max_size: 1e6, database_config: { type: 'qdrant', params: {} } };
        const { digest, count } = await sync(source, 'fetchAndProcessGitHubIssues', (config) => ['octo/repo', config, 'db', 'logger']);
        expect(count).toBeGreaterThan(8);
        expect(digest).toBe(EXPECTED.github);
    });

    it('Zendesk tickets', async () => {
        const { digest } = await sync(zendesk, 'fetchAndProcessZendeskTickets', (config) => [config, 'db', 'logger']);
        expect(digest).toBe(EXPECTED.zendesk);
    });

    it('Zendesk tickets with internal comments', async () => {
        const { digest } = await sync({ ...zendesk, include_internal_comments: true }, 'fetchAndProcessZendeskTickets', (config) => [config, 'db', 'logger']);
        expect(digest).toBe(EXPECTED.zendeskInternal);
    });

    it('Zendesk articles', async () => {
        const { digest } = await sync(zendesk, 'fetchAndProcessZendeskArticles', (config) => [config, 'db', 'logger']);
        expect(digest).toBe(EXPECTED.article);
    });
});
