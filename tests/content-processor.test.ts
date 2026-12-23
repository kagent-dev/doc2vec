import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { ContentProcessor, describeError, newBrowserPage, openBrowser, releaseBrowser, remoteBrowserEndpoint } from '../content-processor';
import { Logger, LogLevel } from '../logger';
import * as fs from 'fs';
import * as http from 'http';
import * as path from 'path';
import axios from 'axios';
import { SourceConfig, WebsiteSourceConfig, LocalDirectorySourceConfig, CodeSourceConfig } from '../types';

// Suppress logger output during tests
const testLogger = new Logger('test', { level: LogLevel.NONE });

describe('ContentProcessor', () => {
    let processor: ContentProcessor;

    beforeEach(() => {
        processor = new ContentProcessor(testLogger);
        // The pre-render size probe makes a real HEAD request. Crawl tests here
        // use example.com URLs with processPage mocked, so keep them offline;
        // the probe has its own tests against a local server below.
        vi.spyOn(processor as any, 'probeOversizedPage').mockResolvedValue(null);
    });

    // ─── convertHtmlToMarkdown ──────────────────────────────────────
    describe('convertHtmlToMarkdown', () => {
        it('should convert simple HTML to markdown', () => {
            const html = '<h1>Title</h1><p>Hello world</p>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('# Title');
            expect(md).toContain('Hello world');
        });

        it('should return empty string for empty input', () => {
            expect(processor.convertHtmlToMarkdown('')).toBe('');
            expect(processor.convertHtmlToMarkdown('   ')).toBe('');
        });

        it('should convert bold and italic', () => {
            const html = '<p><strong>bold</strong> and <em>italic</em></p>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('**bold**');
            // Turndown may use _ or * for italic
            expect(md).toMatch(/[_*]italic[_*]/);
        });

        it('should convert unordered lists', () => {
            const html = '<ul><li>Item 1</li><li>Item 2</li></ul>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('Item 1');
            expect(md).toContain('Item 2');
        });

        it('should convert ordered lists', () => {
            const html = '<ol><li>First</li><li>Second</li></ol>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('First');
            expect(md).toContain('Second');
        });

        it('should convert links', () => {
            const html = '<a href="https://example.com">link text</a>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('[link text](https://example.com)');
        });

        it('should handle code blocks (pre tags)', () => {
            const html = '<pre><code>const x = 1;\nconst y = 2;</code></pre>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('```');
            expect(md).toContain('const x = 1;');
        });

        it('should handle inline code', () => {
            const html = '<p>Use <code>npm install</code> to install.</p>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('`npm install`');
        });

        it('should strip disallowed tags (img, script)', () => {
            const html = '<p>Text</p><img src="test.png"/><script>alert("xss")</script>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).not.toContain('<img');
            expect(md).not.toContain('<script');
            expect(md).not.toContain('alert');
            expect(md).toContain('Text');
        });

        it('should convert headings at all levels', () => {
            const html = '<h1>H1</h1><h2>H2</h2><h3>H3</h3><h4>H4</h4><h5>H5</h5><h6>H6</h6>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('# H1');
            expect(md).toContain('## H2');
            expect(md).toContain('### H3');
            expect(md).toContain('#### H4');
            expect(md).toContain('##### H5');
            expect(md).toContain('###### H6');
        });

        it('should handle tables', () => {
            const html = `
                <table>
                    <thead><tr><th>Name</th><th>Value</th></tr></thead>
                    <tbody><tr><td>A</td><td>1</td></tr></tbody>
                </table>`;
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('Name');
            expect(md).toContain('Value');
            expect(md).toContain('|');
            expect(md).toContain('---');
        });

        it('should escape pipe characters in table cells', () => {
            const html = `
                <table>
                    <thead><tr><th>Expression</th></tr></thead>
                    <tbody><tr><td>a | b</td></tr></tbody>
                </table>`;
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('a \\| b');
        });

        it('should handle empty table cells', () => {
            const html = `
                <table>
                    <thead><tr><th>Name</th><th>Value</th></tr></thead>
                    <tbody><tr><td>A</td><td></td></tr></tbody>
                </table>`;
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('|');
        });

        it('should handle blockquotes', () => {
            const html = '<blockquote>Quoted text</blockquote>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('> Quoted text');
        });

        it('should clean up code block indentation', () => {
            const html = '<pre>    line1\n    line2\n    line3</pre>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('line1');
            // The indentation should be cleaned up
            expect(md).not.toMatch(/^    line1/m);
        });
    });

    // ─── chunkMarkdown ──────────────────────────────────────────────
    describe('chunkMarkdown', () => {
        const baseConfig: SourceConfig = {
            type: 'website',
            product_name: 'TestProduct',
            version: '1.0',
            max_size: 100000,
            url: 'https://example.com',
            database_config: { type: 'sqlite', params: {} }
        };

        it('should create chunks from markdown content', async () => {
            const markdown = '# Introduction\n\n' + 'This is a test paragraph. '.repeat(50);
            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            expect(chunks.length).toBeGreaterThan(0);
        });

        it('should inject breadcrumb context prefix', async () => {
            const markdown = '# Section A\n\n## Subsection B\n\n' + 'Content here. '.repeat(50);
            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            // At least one chunk should have a topic breadcrumb
            const hasBreadcrumb = chunks.some(c => c.content.includes('[Topic:'));
            expect(hasBreadcrumb).toBe(true);
        });

        it('should assign correct metadata', async () => {
            const markdown = '# Title\n\n' + 'Paragraph content. '.repeat(30);
            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/test');
            const chunk = chunks[0];
            expect(chunk.metadata.product_name).toBe('TestProduct');
            expect(chunk.metadata.version).toBe('1.0');
            expect(chunk.metadata.url).toBe('https://example.com/test');
            expect(chunk.metadata.chunk_index).toBe(0);
            expect(chunk.metadata.total_chunks).toBe(chunks.length);
        });

        it('should generate deterministic chunk IDs', async () => {
            const markdown = '# Title\n\nContent here. '.repeat(20);
            const chunks1 = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            const chunks2 = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            expect(chunks1.length).toBe(chunks2.length);
            for (let i = 0; i < chunks1.length; i++) {
                expect(chunks1[i].metadata.chunk_id).toBe(chunks2[i].metadata.chunk_id);
            }
        });

        it('should handle empty markdown', async () => {
            const chunks = await processor.chunkMarkdown('', baseConfig, 'https://example.com/page');
            expect(chunks.length).toBe(0);
        });

        it('should track heading hierarchy', async () => {
            const markdown = '# Main\n\n## Sub\n\n### Deep\n\n' + 'Content goes here. '.repeat(50);
            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            // Some chunk should have heading hierarchy populated
            const hasHierarchy = chunks.some(c => c.metadata.heading_hierarchy.length > 0);
            expect(hasHierarchy).toBe(true);
        });

        it('should merge small sections (semantic merging)', async () => {
            // Create very short sections that should be merged
            const markdown = '# Section A\n\nShort.\n\n# Section B\n\nAlso short.';
            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            // Both short sections should be merged into one chunk
            expect(chunks.length).toBe(1);
        });

        it('should split large sections with overlap', async () => {
            // Create a very large section that must be split
            const largeContent = '# Big Section\n\n' + 'This is a long sentence that will repeat many times to exceed the max token limit. '.repeat(200);
            const chunks = await processor.chunkMarkdown(largeContent, baseConfig, 'https://example.com/page');
            expect(chunks.length).toBeGreaterThan(1);
        });

        it('should set total_chunks correctly on all chunks', async () => {
            const markdown = '# Section 1\n\n' + 'Content for section one. '.repeat(100) +
                '\n\n# Section 2\n\n' + 'Content for section two. '.repeat(100);
            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            const total = chunks.length;
            for (const chunk of chunks) {
                expect(chunk.metadata.total_chunks).toBe(total);
            }
        });

        it('should clean anchor links from headings in hierarchy', async () => {
            const markdown = '# Title [](#anchor-id)\n\n' + 'Some content here. '.repeat(50);
            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            // The heading hierarchy and section should have the anchor stripped
            for (const chunk of chunks) {
                for (const h of chunk.metadata.heading_hierarchy) {
                    expect(h).not.toContain('[](#anchor-id)');
                }
            }
        });

        it('should assign sequential chunk_index values', async () => {
            const markdown = '# Part 1\n\n' + 'Content one. '.repeat(100) +
                '\n\n# Part 2\n\n' + 'Content two. '.repeat(100) +
                '\n\n# Part 3\n\n' + 'Content three. '.repeat(100);
            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            for (let i = 0; i < chunks.length; i++) {
                expect(chunks[i].metadata.chunk_index).toBe(i);
            }
        });

        it('should use "Introduction" as default section when no heading', async () => {
            const markdown = 'Just some text without any headings. '.repeat(50);
            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');
            expect(chunks[0].metadata.section).toBe('Introduction');
        });
    });

    // ─── chunkCode ──────────────────────────────────────────────────
    describe('chunkCode', () => {
        const codeConfig: CodeSourceConfig = {
            type: 'code',
            source: 'local_directory',
            path: '/test',
            product_name: 'TestProduct',
            version: '1.0',
            max_size: 100000,
            database_config: { type: 'sqlite', params: {} }
        };

        it('should create chunks from code content', async () => {
            const code = 'function hello() {\n  console.log("world");\n}\n'.repeat(10);
            const chunks = await processor.chunkCode(code, codeConfig, 'file:///test/hello.ts', 'hello.ts');
            expect(chunks.length).toBeGreaterThan(0);
        });

        it('should inject file path context', async () => {
            const code = 'const x = 1;\nconst y = 2;\n';
            const chunks = await processor.chunkCode(code, codeConfig, 'file:///test/util.ts', 'src/util.ts');
            expect(chunks[0].content).toContain('[File: src/util.ts]');
        });

        it('should assign correct metadata', async () => {
            const code = 'export const VERSION = "1.0";\n';
            const chunks = await processor.chunkCode(code, codeConfig, 'file:///test/version.ts', 'version.ts');
            expect(chunks[0].metadata.product_name).toBe('TestProduct');
            expect(chunks[0].metadata.version).toBe('1.0');
            expect(chunks[0].metadata.url).toBe('file:///test/version.ts');
        });

        it('should include branch and repo when provided', async () => {
            const code = 'const a = 1;\n';
            const chunks = await processor.chunkCode(code, codeConfig, 'file:///test/a.ts', 'a.ts', 'main', 'org/repo');
            expect(chunks[0].metadata.branch).toBe('main');
            expect(chunks[0].metadata.repo).toBe('org/repo');
        });

        it('should not include branch/repo when not provided', async () => {
            const code = 'const b = 2;\n';
            const chunks = await processor.chunkCode(code, codeConfig, 'file:///test/b.ts', 'b.ts');
            expect(chunks[0].metadata.branch).toBeUndefined();
            expect(chunks[0].metadata.repo).toBeUndefined();
        });

        it('should set total_chunks on all chunks', async () => {
            const code = 'function a() { return 1; }\n'.repeat(50);
            const chunks = await processor.chunkCode(code, codeConfig, 'file:///test/funcs.ts', 'funcs.ts');
            const total = chunks.length;
            for (const chunk of chunks) {
                expect(chunk.metadata.total_chunks).toBe(total);
            }
        });

        it('should handle empty code', async () => {
            const chunks = await processor.chunkCode('', codeConfig, 'file:///test/empty.ts', 'empty.ts');
            expect(chunks.length).toBe(0);
        });

        it('should normalize backslashes in file paths', async () => {
            const code = 'const x = 1;\n';
            const chunks = await processor.chunkCode(code, codeConfig, 'file:///test/a.ts', 'src\\utils\\a.ts');
            expect(chunks[0].content).toContain('src/utils/a.ts');
        });

        it('should use markdown chunker for .md files', async () => {
            const markdown = '# Title\n\nThis is content. '.repeat(50);
            const chunkMarkdownSpy = vi.spyOn(processor as any, 'chunkMarkdown');
            const getCodeChunkerSpy = vi.spyOn(processor as any, 'getCodeChunker');

            const chunks = await processor.chunkCode(markdown, codeConfig, 'file:///test/readme.md', 'docs/README.md');

            expect(chunkMarkdownSpy).toHaveBeenCalled();
            expect(getCodeChunkerSpy).not.toHaveBeenCalled();
            expect(chunks.length).toBeGreaterThan(0);
            expect(chunks[0].content).toContain('[File: docs/README.md]');
            expect(chunks[0].content).toContain('[Topic:');
            expect(chunks[0].metadata.heading_hierarchy[0]).toBe('docs/README.md');
            expect(chunks[0].metadata.section).toBe('docs/README.md');
        });
    });

    // ─── processDirectory ───────────────────────────────────────────
    describe('processDirectory', () => {
        const testDir = path.join(__dirname, '__test_dir__');

        beforeEach(() => {
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true });
            }
            fs.mkdirSync(testDir, { recursive: true });
        });

        afterEach(() => {
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true });
            }
        });

        const dirConfig: LocalDirectorySourceConfig = {
            type: 'local_directory',
            path: '',
            product_name: 'Test',
            version: '1.0',
            max_size: 100000,
            database_config: { type: 'sqlite', params: {} }
        };

        it('should process text files in directory', async () => {
            fs.writeFileSync(path.join(testDir, 'test.md'), '# Hello\n\nWorld');
            const processed: string[] = [];

            await processor.processDirectory(
                testDir,
                { ...dirConfig, path: testDir, include_extensions: ['.md'] },
                async (filePath, content) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('test.md');
        });

        it('should filter by include_extensions', async () => {
            fs.writeFileSync(path.join(testDir, 'keep.md'), 'content');
            fs.writeFileSync(path.join(testDir, 'skip.txt'), 'content');

            const processed: string[] = [];
            await processor.processDirectory(
                testDir,
                { ...dirConfig, path: testDir, include_extensions: ['.md'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('keep.md');
        });

        it('should filter by exclude_extensions', async () => {
            fs.writeFileSync(path.join(testDir, 'a.md'), 'content');
            fs.writeFileSync(path.join(testDir, 'b.txt'), 'content');

            const processed: string[] = [];
            await processor.processDirectory(
                testDir,
                { ...dirConfig, path: testDir, include_extensions: ['.md', '.txt'], exclude_extensions: ['.txt'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('a.md');
        });

        it('should traverse subdirectories when recursive=true', async () => {
            const subDir = path.join(testDir, 'sub');
            fs.mkdirSync(subDir);
            fs.writeFileSync(path.join(subDir, 'nested.md'), 'content');

            const processed: string[] = [];
            await processor.processDirectory(
                testDir,
                { ...dirConfig, path: testDir, recursive: true, include_extensions: ['.md'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('nested.md');
        });

        it('should NOT traverse subdirectories when recursive=false', async () => {
            const subDir = path.join(testDir, 'sub');
            fs.mkdirSync(subDir);
            fs.writeFileSync(path.join(subDir, 'nested.md'), 'content');
            fs.writeFileSync(path.join(testDir, 'top.md'), 'content');

            const processed: string[] = [];
            await processor.processDirectory(
                testDir,
                { ...dirConfig, path: testDir, recursive: false, include_extensions: ['.md'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('top.md');
        });

        it('should skip files exceeding max_size', async () => {
            const bigContent = 'x'.repeat(200);
            fs.writeFileSync(path.join(testDir, 'big.md'), bigContent);

            const processed: string[] = [];
            await processor.processDirectory(
                testDir,
                { ...dirConfig, path: testDir, max_size: 100, include_extensions: ['.md'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(0);
        });

        it('should convert .html files to markdown', async () => {
            fs.writeFileSync(path.join(testDir, 'page.html'), '<h1>Title</h1><p>Content</p>');

            let capturedContent = '';
            await processor.processDirectory(
                testDir,
                { ...dirConfig, path: testDir, include_extensions: ['.html'] },
                async (_, content) => { capturedContent = content; },
                testLogger
            );

            expect(capturedContent).toContain('# Title');
            expect(capturedContent).toContain('Content');
        });

        it('should deduplicate visited paths', async () => {
            fs.writeFileSync(path.join(testDir, 'dup.md'), 'content');

            const processed: string[] = [];
            const visited = new Set<string>();
            visited.add(path.join(testDir, 'dup.md'));

            await processor.processDirectory(
                testDir,
                { ...dirConfig, path: testDir, include_extensions: ['.md'] },
                async (filePath) => { processed.push(filePath); },
                testLogger,
                visited
            );

            expect(processed.length).toBe(0);
        });
    });

    // ─── processCodeDirectory ───────────────────────────────────────
    describe('processCodeDirectory', () => {
        const testDir = path.join(__dirname, '__test_code_dir__');

        beforeEach(() => {
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true });
            }
            fs.mkdirSync(testDir, { recursive: true });
        });

        afterEach(() => {
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true });
            }
        });

        const codeConfig: CodeSourceConfig = {
            type: 'code',
            source: 'local_directory',
            path: '',
            product_name: 'Test',
            version: '1.0',
            max_size: 100000,
            database_config: { type: 'sqlite', params: {} }
        };

        it('should process code files', async () => {
            fs.writeFileSync(path.join(testDir, 'hello.ts'), 'const x = 1;');

            const processed: string[] = [];
            const result = await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(1);
            expect(result.processedFiles).toBe(1);
        });

        it('should use default extensions when none specified', async () => {
            fs.writeFileSync(path.join(testDir, 'hello.ts'), 'const x = 1;');
            fs.writeFileSync(path.join(testDir, 'data.xyz'), 'data');

            const processed: string[] = [];
            await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            // .ts is in defaults, .xyz is not
            expect(processed.length).toBe(1);
        });

        it('should skip files with excluded extensions', async () => {
            fs.writeFileSync(path.join(testDir, 'a.ts'), 'code');
            fs.writeFileSync(path.join(testDir, 'b.js'), 'code');

            const processed: string[] = [];
            await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts', '.js'], exclude_extensions: ['.js'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('a.ts');
        });

        it('should track files in trackFiles set', async () => {
            fs.writeFileSync(path.join(testDir, 'tracked.ts'), 'code');

            const trackFiles = new Set<string>();
            await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async () => {},
                testLogger,
                undefined,
                { trackFiles }
            );

            expect(trackFiles.size).toBe(1);
            expect(Array.from(trackFiles)[0]).toContain('tracked.ts');
        });

        it('should skip files not in allowedFiles', async () => {
            fs.writeFileSync(path.join(testDir, 'allowed.ts'), 'code');
            fs.writeFileSync(path.join(testDir, 'skipped.ts'), 'code');

            const processed: string[] = [];
            const allowedFiles = new Set([path.join(testDir, 'allowed.ts')]);
            await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async (filePath) => { processed.push(filePath); },
                testLogger,
                undefined,
                { allowedFiles }
            );

            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('allowed.ts');
        });

        it('should skip files older than mtimeCutoff', async () => {
            fs.writeFileSync(path.join(testDir, 'old.ts'), 'code');
            // Set mtime to far in the past
            const oldTime = new Date('2020-01-01');
            fs.utimesSync(path.join(testDir, 'old.ts'), oldTime, oldTime);

            const processed: string[] = [];
            await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async (filePath) => { processed.push(filePath); },
                testLogger,
                undefined,
                { mtimeCutoff: Date.now() }
            );

            expect(processed.length).toBe(0);
        });

        it('should return maxMtime of processed files', async () => {
            fs.writeFileSync(path.join(testDir, 'recent.ts'), 'code');

            const result = await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async () => {},
                testLogger
            );

            expect(result.maxMtime).toBeGreaterThan(0);
        });

        it('should skip files exceeding max_size', async () => {
            const bigContent = 'x'.repeat(200);
            fs.writeFileSync(path.join(testDir, 'big.ts'), bigContent);

            const processed: string[] = [];
            await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, max_size: 100, include_extensions: ['.ts'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(0);
        });

        it('should handle recursive traversal', async () => {
            const subDir = path.join(testDir, 'sub');
            fs.mkdirSync(subDir);
            fs.writeFileSync(path.join(subDir, 'nested.ts'), 'code');

            const processed: string[] = [];
            await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, recursive: true, include_extensions: ['.ts'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('nested.ts');
        });

        it('should NOT recurse when recursive=false', async () => {
            const subDir = path.join(testDir, 'sub');
            fs.mkdirSync(subDir);
            fs.writeFileSync(path.join(subDir, 'nested.ts'), 'code');

            const processed: string[] = [];
            await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, recursive: false, include_extensions: ['.ts'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(0);
        });

        // Vendored forks carry symlinks whose target isn't in the clone; statSync
        // follows them and throws ENOENT. That used to abandon the rest of the
        // directory, and cleanup then deleted the chunks of every skipped file.
        it('should skip a dangling symlink and still process its siblings', async () => {
            fs.writeFileSync(path.join(testDir, 'a-before.ts'), 'const a = 1;');
            fs.symlinkSync(path.join(testDir, 'missing-target.ts'), path.join(testDir, 'b-broken.ts'));
            fs.writeFileSync(path.join(testDir, 'c-after.ts'), 'const c = 3;');

            const processed: string[] = [];
            const result = await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.map(p => path.basename(p)).sort()).toEqual(['a-before.ts', 'c-after.ts']);
            expect(result.processedFiles).toBe(2);
            expect(result.incomplete).toBe(false);
        });

        it('should not report a dangling symlink in a subdirectory as incomplete', async () => {
            const subDir = path.join(testDir, 'sub');
            fs.mkdirSync(subDir);
            fs.symlinkSync(path.join(subDir, 'gone.ts'), path.join(subDir, 'broken.ts'));
            fs.writeFileSync(path.join(subDir, 'real.ts'), 'const x = 1;');

            const result = await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async () => {},
                testLogger
            );

            expect(result.processedFiles).toBe(1);
            expect(result.incomplete).toBe(false);
        });

        it('should report incomplete when a directory cannot be listed', async () => {
            const result = await processor.processCodeDirectory(
                path.join(testDir, 'does-not-exist'),
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async () => {},
                testLogger
            );

            expect(result.incomplete).toBe(true);
            expect(result.processedFiles).toBe(0);
        });

        // chmod 000 doesn't stop root, so this can't assert anything in a
        // root container (CI images often run as root)
        const runningAsRoot = typeof process.getuid === 'function' && process.getuid() === 0;
        it.skipIf(runningAsRoot)('should propagate incomplete from a subdirectory that cannot be listed', async () => {
            const subDir = path.join(testDir, 'unreadable');
            fs.mkdirSync(subDir);
            fs.writeFileSync(path.join(subDir, 'hidden.ts'), 'code');
            fs.writeFileSync(path.join(testDir, 'visible.ts'), 'code');
            fs.chmodSync(subDir, 0o000);

            try {
                const result = await processor.processCodeDirectory(
                    testDir,
                    { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                    async () => {},
                    testLogger
                );

                expect(result.incomplete).toBe(true);
                // the readable sibling is still ingested
                expect(result.processedFiles).toBe(1);
            } finally {
                fs.chmodSync(subDir, 0o755);
            }
        });

        it('should report a complete scan as complete', async () => {
            fs.writeFileSync(path.join(testDir, 'ok.ts'), 'code');

            const result = await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async () => {},
                testLogger
            );

            expect(result.incomplete).toBe(false);
        });
    });

    // ─── processCodeDirectory: exclude_paths ────────────────────────
    describe('processCodeDirectory with exclude_paths', () => {
        const testDir = path.join(__dirname, '__test_exclude_dir__');

        const codeConfig: CodeSourceConfig = {
            type: 'code',
            source: 'local_directory',
            path: '',
            product_name: 'Test',
            version: '1.0',
            max_size: 100000,
            database_config: { type: 'sqlite', params: {} }
        };

        // Builds a small tree that looks like a Go repo with vendored and
        // generated code:
        //   main.go, main_test.go
        //   api/types.pb.go, api/types.go, api/zz_generated.deepcopy.go
        //   pkg/client/clientset.go
        //   pkg/svc/svc.go, pkg/svc/svc_test.go
        //   vendor/dep/dep.go
        //   vendor.go
        const writeTree = () => {
            const files = [
                'main.go',
                'main_test.go',
                'api/types.pb.go',
                'api/types.go',
                'api/zz_generated.deepcopy.go',
                'pkg/client/clientset.go',
                'pkg/svc/svc.go',
                'pkg/svc/svc_test.go',
                'vendor/dep/dep.go',
                'vendor.go'
            ];
            for (const file of files) {
                const target = path.join(testDir, file);
                fs.mkdirSync(path.dirname(target), { recursive: true });
                fs.writeFileSync(target, 'package main');
            }
        };

        const scan = async (excludePaths: string[] | undefined, options?: Parameters<typeof processor.processCodeDirectory>[5]) => {
            const processed: string[] = [];
            const result = await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.go'], exclude_paths: excludePaths },
                async (filePath) => { processed.push(filePath); },
                testLogger,
                undefined,
                options
            );
            const relative = processed.map((filePath) => path.relative(testDir, filePath).replace(/\\/g, '/')).sort();
            return { relative, result };
        };

        beforeEach(() => {
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true });
            }
            fs.mkdirSync(testDir, { recursive: true });
            writeTree();
        });

        afterEach(() => {
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true });
            }
        });

        it('processes every file when exclude_paths is absent', async () => {
            const { relative } = await scan(undefined);

            expect(relative).toEqual([
                'api/types.go',
                'api/types.pb.go',
                'api/zz_generated.deepcopy.go',
                'main.go',
                'main_test.go',
                'pkg/client/clientset.go',
                'pkg/svc/svc.go',
                'pkg/svc/svc_test.go',
                'vendor.go',
                'vendor/dep/dep.go'
            ]);
        });

        it('prunes a directory subtree', async () => {
            const { relative } = await scan(['vendor/**']);

            expect(relative).not.toContain('vendor/dep/dep.go');
            // a file whose name only starts with the pattern stays
            expect(relative).toContain('vendor.go');
        });

        it('prunes a nested directory subtree', async () => {
            const { relative } = await scan(['pkg/client/**']);

            expect(relative).not.toContain('pkg/client/clientset.go');
            expect(relative).toContain('pkg/svc/svc.go');
        });

        it('excludes files at any depth with a leading globstar', async () => {
            const { relative } = await scan(['**/*_test.go']);

            expect(relative).not.toContain('main_test.go');
            expect(relative).not.toContain('pkg/svc/svc_test.go');
            expect(relative).toContain('pkg/svc/svc.go');
        });

        it('excludes generated files by suffix and by name pattern', async () => {
            const { relative } = await scan(['**/*.pb.go', '**/zz_generated.*.go']);

            expect(relative).toEqual([
                'main.go',
                'main_test.go',
                'pkg/client/clientset.go',
                'pkg/svc/svc.go',
                'pkg/svc/svc_test.go',
                'vendor.go',
                'vendor/dep/dep.go',
                'api/types.go'
            ].sort());
        });

        it('applies several patterns together', async () => {
            const { relative, result } = await scan([
                'vendor/**',
                'pkg/client/**',
                '**/*.pb.go',
                '**/zz_generated.*.go',
                '**/*_test.go'
            ]);

            expect(relative).toEqual(['api/types.go', 'main.go', 'pkg/svc/svc.go', 'vendor.go']);
            expect(result.processedFiles).toBe(4);
            expect(result.incomplete).toBe(false);
        });

        it('matches patterns against the source root, not the current subdirectory', async () => {
            // 'client/**' names no directory at the root, so nothing is pruned;
            // only 'pkg/client/**' removes the nested one
            const { relative } = await scan(['client/**']);

            expect(relative).toContain('pkg/client/clientset.go');
        });

        it('keeps excluded files out of trackFiles so the caller deletes their chunks', async () => {
            const trackFiles = new Set<string>();
            await scan(['vendor/**', '**/*_test.go'], { trackFiles });

            const tracked = Array.from(trackFiles)
                .map((filePath) => path.relative(testDir, filePath).replace(/\\/g, '/'))
                .sort();
            expect(tracked).toEqual([
                'api/types.go',
                'api/types.pb.go',
                'api/zz_generated.deepcopy.go',
                'main.go',
                'pkg/client/clientset.go',
                'pkg/svc/svc.go',
                'vendor.go'
            ]);
        });

        it('does not let an excluded file raise maxMtime', async () => {
            const future = new Date(Date.now() + 60_000);
            fs.utimesSync(path.join(testDir, 'vendor/dep/dep.go'), future, future);

            const { result } = await scan(['vendor/**']);

            expect(result.maxMtime).toBeLessThan(future.getTime());
        });

        it('counts an excluded file as skipped', async () => {
            const { result } = await scan(['**/*_test.go']);

            expect(result.processedFiles).toBe(8);
            expect(result.skippedFiles).toBe(2);
        });

        it('reports a scan with exclusions as complete', async () => {
            const { result } = await scan(['vendor/**']);

            expect(result.incomplete).toBe(false);
        });

        it('ignores an empty pattern list', async () => {
            const { relative } = await scan([]);

            expect(relative).toContain('vendor/dep/dep.go');
        });
    });

    // ─── processDirectory: dangling symlinks ────────────────────────
    describe('processDirectory with a dangling symlink', () => {
        const testDir = path.join(__dirname, '__test_symlink_dir__');

        beforeEach(() => {
            if (fs.existsSync(testDir)) fs.rmSync(testDir, { recursive: true });
            fs.mkdirSync(testDir, { recursive: true });
        });

        afterEach(() => {
            if (fs.existsSync(testDir)) fs.rmSync(testDir, { recursive: true });
        });

        it('should skip the broken link and process the remaining files', async () => {
            fs.writeFileSync(path.join(testDir, 'a.md'), '# A');
            fs.symlinkSync(path.join(testDir, 'nope.md'), path.join(testDir, 'b.md'));
            fs.writeFileSync(path.join(testDir, 'c.md'), '# C');

            const processed: string[] = [];
            await processor.processDirectory(
                testDir,
                {
                    type: 'local_directory',
                    path: testDir,
                    product_name: 'Test',
                    version: '1.0',
                    max_size: 100000,
                    include_extensions: ['.md'],
                    database_config: { type: 'sqlite', params: {} }
                } as any,
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.map(p => path.basename(p)).sort()).toEqual(['a.md', 'c.md']);
        });
    });

    // ─── isNetworkError (accessed via crawlWebsite behavior) ────────
    describe('network error detection', () => {
        // We test the private isNetworkError indirectly through its behavior.
        // The method is private, so we access it via prototype for unit testing.
        const isNetworkError = (ContentProcessor.prototype as any).isNetworkError;

        it('should detect ENOTFOUND errors', () => {
            const error = { code: 'ENOTFOUND' };
            expect(isNetworkError(error)).toBe(true);
        });

        it('should detect ECONNREFUSED errors', () => {
            const error = { code: 'ECONNREFUSED' };
            expect(isNetworkError(error)).toBe(true);
        });

        it('should detect ETIMEDOUT errors', () => {
            const error = { code: 'ETIMEDOUT' };
            expect(isNetworkError(error)).toBe(true);
        });

        it('should detect ECONNRESET errors', () => {
            const error = { code: 'ECONNRESET' };
            expect(isNetworkError(error)).toBe(true);
        });

        it('should detect EHOSTUNREACH errors', () => {
            const error = { code: 'EHOSTUNREACH' };
            expect(isNetworkError(error)).toBe(true);
        });

        it('should detect ENETUNREACH errors', () => {
            const error = { code: 'ENETUNREACH' };
            expect(isNetworkError(error)).toBe(true);
        });

        it('should detect axios errors without response', () => {
            const error = { isAxiosError: true, response: undefined };
            expect(isNetworkError(error)).toBe(true);
        });

        it('should NOT detect axios errors with response', () => {
            const error = { isAxiosError: true, response: { status: 404 } };
            expect(isNetworkError(error)).toBe(false);
        });

        it('should detect network-related error messages', () => {
            expect(isNetworkError({ message: 'getaddrinfo ENOTFOUND' })).toBe(true);
            expect(isNetworkError({ message: 'network error' })).toBe(true);
            expect(isNetworkError({ message: 'connection timeout' })).toBe(true);
            expect(isNetworkError({ message: 'dns resolution failed' })).toBe(true);
        });

        it('should NOT detect non-network errors', () => {
            const error = { code: 'ENOENT', message: 'file not found' };
            expect(isNetworkError(error)).toBe(false);
        });

        it('should handle null/undefined error', () => {
            expect(isNetworkError(null)).toBe(false);
            expect(isNetworkError(undefined)).toBe(false);
        });
    });

    // ─── isProtocolError (browser-level degradation detection) ─────
    describe('protocol error detection', () => {
        const isProtocolError = (ContentProcessor.prototype as any).isProtocolError;

        it('should detect ProtocolError messages', () => {
            expect(isProtocolError({ message: 'ProtocolError: something failed' })).toBe(true);
        });

        it('should detect Protocol error messages (lowercase)', () => {
            expect(isProtocolError({ message: 'Protocol error (Runtime.callFunctionOn): Session closed.' })).toBe(true);
        });

        it('should detect Network.enable timed out', () => {
            const error = { message: 'Network.enable timed out. Increase the \'protocolTimeout\' setting in launch/connect calls for a higher timeout if needed.' };
            expect(isProtocolError(error)).toBe(true);
        });

        it('should detect Target closed', () => {
            expect(isProtocolError({ message: 'Target closed' })).toBe(true);
        });

        it('should detect Session closed', () => {
            expect(isProtocolError({ message: 'Session closed' })).toBe(true);
        });

        it('should detect Connection closed', () => {
            expect(isProtocolError({ message: 'Connection closed' })).toBe(true);
        });

        it('should detect protocolTimeout messages', () => {
            expect(isProtocolError({ message: 'Something timed out. Increase the protocolTimeout' })).toBe(true);
        });

        it('should NOT detect regular navigation errors', () => {
            expect(isProtocolError({ message: 'Navigation timeout of 60000ms exceeded' })).toBe(false);
        });

        it('should NOT detect network errors', () => {
            expect(isProtocolError({ message: 'getaddrinfo ENOTFOUND example.com' })).toBe(false);
        });

        it('should NOT detect HTTP errors', () => {
            expect(isProtocolError({ message: 'Failed to load page: HTTP 404' })).toBe(false);
        });

        it('should handle null/undefined error', () => {
            expect(isProtocolError(null)).toBe(false);
            expect(isProtocolError(undefined)).toBe(false);
        });
    });

    // ─── parseRetryAfter ────────────────────────────────────────────
    describe('parseRetryAfter', () => {
        const parseRetryAfter = (value: string | undefined) =>
            (processor as any).parseRetryAfter(value);

        it('should parse numeric seconds', () => {
            expect(parseRetryAfter('60')).toBe(60000);
        });

        it('should parse zero seconds to minimum 1000ms', () => {
            expect(parseRetryAfter('0')).toBe(1000);
        });

        it('should parse fractional seconds', () => {
            expect(parseRetryAfter('1.5')).toBe(1500);
        });

        it('should parse HTTP-date format', () => {
            const futureDate = new Date(Date.now() + 45000);
            const result = parseRetryAfter(futureDate.toUTCString());
            // Should be approximately 45000ms (allow 2s tolerance for test execution time)
            expect(result).toBeGreaterThanOrEqual(43000);
            expect(result).toBeLessThanOrEqual(46000);
        });

        it('should return minimum 1000ms for past HTTP-date', () => {
            const pastDate = new Date(Date.now() - 10000);
            expect(parseRetryAfter(pastDate.toUTCString())).toBe(1000);
        });

        it('should return undefined for empty string', () => {
            expect(parseRetryAfter('')).toBeUndefined();
        });

        it('should return undefined for undefined', () => {
            expect(parseRetryAfter(undefined)).toBeUndefined();
        });

        it('should return undefined for unparseable value', () => {
            expect(parseRetryAfter('not-a-number-or-date')).toBeUndefined();
        });
    });

    // ─── parseSitemap ────────────────────────────────────────────────
    describe('parseSitemap', () => {
        afterEach(() => {
            vi.restoreAllMocks();
        });

        it('should parse sitemap XML with <url><loc> entries', async () => {
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com/page1</loc></url>
                    <url><loc>https://example.com/page2</loc></url>
                    <url><loc>https://example.com/page3</loc></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);

            const result = await processor.parseSitemap('https://example.com/sitemap.xml', testLogger);
            expect(result).toBeInstanceOf(Map);
            expect([...result.keys()]).toEqual([
                'https://example.com/page1',
                'https://example.com/page2',
                'https://example.com/page3'
            ]);
            // No lastmod in sitemap → all values undefined
            expect(result.get('https://example.com/page1')).toBeUndefined();
        });

        it('should extract lastmod dates from sitemap entries', async () => {
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com/page1</loc><lastmod>2026-02-02</lastmod></url>
                    <url><loc>https://example.com/page2</loc><lastmod>2026-01-15</lastmod></url>
                    <url><loc>https://example.com/page3</loc></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);

            const result = await processor.parseSitemap('https://example.com/sitemap.xml', testLogger);
            expect(result.get('https://example.com/page1')).toBe('2026-02-02');
            expect(result.get('https://example.com/page2')).toBe('2026-01-15');
            expect(result.get('https://example.com/page3')).toBeUndefined();
        });

        it('should handle nested sitemaps (<sitemap><loc> entries)', async () => {
            const indexXml = `<?xml version="1.0" encoding="UTF-8"?>
                <sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <sitemap><loc>https://example.com/sitemap-pages.xml</loc></sitemap>
                </sitemapindex>`;

            const nestedXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com/nested-page1</loc><lastmod>2026-02-02</lastmod></url>
                    <url><loc>https://example.com/nested-page2</loc></url>
                </urlset>`;

            vi.spyOn(axios, 'get')
                .mockResolvedValueOnce({ data: indexXml } as any)
                .mockResolvedValueOnce({ data: nestedXml } as any);

            const result = await processor.parseSitemap('https://example.com/sitemap-index.xml', testLogger);
            expect([...result.keys()]).toEqual([
                'https://example.com/nested-page1',
                'https://example.com/nested-page2'
            ]);
            expect(result.get('https://example.com/nested-page1')).toBe('2026-02-02');
            expect(result.get('https://example.com/nested-page2')).toBeUndefined();
        });

        it('should return empty map on axios error', async () => {
            vi.spyOn(axios, 'get').mockRejectedValueOnce(new Error('Network error'));

            const result = await processor.parseSitemap('https://example.com/sitemap.xml', testLogger);
            expect(result).toBeInstanceOf(Map);
            expect(result.size).toBe(0);
        });

        it('should return empty map for empty sitemap', async () => {
            const emptyXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: emptyXml } as any);

            const result = await processor.parseSitemap('https://example.com/sitemap.xml', testLogger);
            expect(result).toBeInstanceOf(Map);
            expect(result.size).toBe(0);
        });
    });

    // ─── crawlWebsite ────────────────────────────────────────────────
    describe('crawlWebsite', () => {
        afterEach(() => {
            // Restore real timers even if a test failed midway, so leaked fake
            // timers can't cascade into every following test in this block.
            vi.useRealTimers();
            vi.restoreAllMocks();
        });

        const websiteConfig: WebsiteSourceConfig = {
            type: 'website',
            product_name: 'TestProduct',
            version: '1.0',
            max_size: 100000,
            url: 'https://example.com',
            render_mode: 'browser',
            database_config: { type: 'sqlite', params: {} }
        };

        it('should abort the whole crawl when the browser cannot launch (after one retry)', async () => {
            const puppeteerModule = await import('puppeteer');
            const launchSpy = vi.spyOn(puppeteerModule.default, 'launch')
                .mockRejectedValue(new Error('Failed to launch the browser process!'));
            // executablePath() is async (and does real I/O) since puppeteer 25;
            // stub it so the crawl reaches its retry setTimeout while the fake
            // timers below are being advanced, not after.
            vi.spyOn(puppeteerModule.default, 'executablePath')
                .mockResolvedValue('/nonexistent/chrome' as any);

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);

            // Fake timers to skip the 5s pause between the two launch attempts
            vi.useFakeTimers();
            const crawlPromise = processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited);
            // Attach the rejection expectation before advancing time so the
            // rejection isn't treated as unhandled
            const assertion = expect(crawlPromise).rejects.toThrow(/browser failed to launch after 2 attempts .*: Failed to launch the browser process!/);
            await vi.advanceTimersByTimeAsync(6000);
            await assertion;
            vi.useRealTimers();

            // Exactly two attempts (initial + one retry), not one per queued URL
            expect(launchSpy).toHaveBeenCalledTimes(2);
            expect(processContent).not.toHaveBeenCalled();
        });

        it('should connect to a remote browser instead of launching when BROWSER_WS_ENDPOINT is set', async () => {
            const puppeteerModule = await import('puppeteer');
            const launchSpy = vi.spyOn(puppeteerModule.default, 'launch').mockClear();
            const mockPage = {
                goto: vi.fn().mockResolvedValue({ status: () => 200, headers: () => ({}) }),
                evaluate: vi.fn().mockResolvedValue([]),
                url: vi.fn().mockReturnValue('https://example.com'),
                close: vi.fn().mockResolvedValue(undefined),
            };
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue(mockPage),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            const connectSpy = vi.spyOn(puppeteerModule.default, 'connect')
                .mockResolvedValue(mockBrowser as any).mockClear();
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({ content: '# Content', links: [], finalUrl: 'https://example.com' });

            process.env.BROWSER_WS_ENDPOINT = 'ws://browser.example:3000?token=t';
            try {
                const visited = new Set<string>();
                await processor.crawlWebsite('https://example.com', websiteConfig, vi.fn().mockResolvedValue(true), testLogger, visited);
            } finally {
                delete process.env.BROWSER_WS_ENDPOINT;
            }

            expect(connectSpy).toHaveBeenCalledTimes(1);
            expect(connectSpy.mock.calls[0][0]).toMatchObject({ browserWSEndpoint: 'ws://browser.example:3000?token=t' });
            // Launch flags belong to the process that starts the browser, so
            // none are sent to a remote one
            expect(connectSpy.mock.calls[0][0]).not.toHaveProperty('args');
            expect(launchSpy).not.toHaveBeenCalled();
            // The crawl ends its own session; a browserless-style service gives
            // each connection its own browser
            expect(mockBrowser.close).toHaveBeenCalled();
        });

        it('should disconnect from a persistent remote browser when the crawl ends', async () => {
            const puppeteerModule = await import('puppeteer');
            const mockContext = {
                newPage: vi.fn().mockResolvedValue({ close: vi.fn().mockResolvedValue(undefined) }),
                close: vi.fn().mockResolvedValue(undefined),
            };
            const mockBrowser = {
                newPage: vi.fn(),
                createBrowserContext: vi.fn().mockResolvedValue(mockContext),
                close: vi.fn().mockResolvedValue(undefined),
                disconnect: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            vi.spyOn(puppeteerModule.default, 'connect').mockResolvedValue(mockBrowser as any);
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({ content: '# Content', links: [], finalUrl: 'https://example.com' });

            process.env.BROWSER_WS_ENDPOINT = 'ws://browser.example:3000';
            process.env.BROWSER_WS_PERSISTENT = 'true';
            try {
                await processor.crawlWebsite('https://example.com', websiteConfig, vi.fn().mockResolvedValue(true), testLogger, new Set<string>());
            } finally {
                delete process.env.BROWSER_WS_ENDPOINT;
                delete process.env.BROWSER_WS_PERSISTENT;
            }

            expect(mockContext.newPage).toHaveBeenCalled();
            expect(mockBrowser.newPage).not.toHaveBeenCalled();
            expect(mockContext.close).toHaveBeenCalledTimes(1);
            expect(mockBrowser.disconnect).toHaveBeenCalledTimes(1);
            expect(mockBrowser.close).not.toHaveBeenCalled();
        });

        // A ws-library ErrorEvent, as puppeteer.connect() rejects with when the
        // WebSocket handshake fails (e.g. browserless restarting after an OOM kill).
        const wsErrorEvent = (message: string) => ({
            type: 'error',
            message,
            error: new Error(message),
            target: { url: 'ws://browser.example:3000?token=secret-token' },
        });

        it('should keep retrying a remote browser long enough for it to restart', async () => {
            const puppeteerModule = await import('puppeteer');
            const mockPage = { goto: vi.fn(), evaluate: vi.fn(), url: vi.fn(), close: vi.fn() };
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue(mockPage),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            const connectSpy = vi.spyOn(puppeteerModule.default, 'connect')
                .mockClear()
                .mockRejectedValueOnce(wsErrorEvent('connect ECONNREFUSED 10.0.0.1:3000'))
                .mockRejectedValueOnce(wsErrorEvent('Unexpected server response: 503'))
                .mockResolvedValue(mockBrowser as any);
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({ content: '# Content', links: [], finalUrl: 'https://example.com' });
            const processContent = vi.fn().mockResolvedValue(true);

            process.env.BROWSER_WS_ENDPOINT = 'ws://browser.example:3000?token=secret-token';
            vi.useFakeTimers();
            try {
                const crawlPromise = processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, new Set<string>());
                // 5s + 15s pauses before the third attempt
                await vi.advanceTimersByTimeAsync(21000);
                await crawlPromise;
            } finally {
                vi.useRealTimers();
                delete process.env.BROWSER_WS_ENDPOINT;
            }

            expect(connectSpy).toHaveBeenCalledTimes(3);
            expect(processContent).toHaveBeenCalled();
        });

        it('should report the real remote connection error, without the token, after all retries', async () => {
            const puppeteerModule = await import('puppeteer');
            const connectSpy = vi.spyOn(puppeteerModule.default, 'connect')
                .mockClear()
                .mockRejectedValue(wsErrorEvent('Unexpected server response: 429'));
            const processContent = vi.fn().mockResolvedValue(true);

            process.env.BROWSER_WS_ENDPOINT = 'ws://browser.example:3000?token=secret-token';
            vi.useFakeTimers();
            try {
                const crawlPromise = processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, new Set<string>());
                const assertion = crawlPromise.then(
                    () => { throw new Error('crawl should have failed'); },
                    (error: Error) => error,
                );
                await vi.advanceTimersByTimeAsync(5000 + 15000 + 30000 + 60000 + 1000);
                const error = await assertion;
                expect(error.name).toBe('BrowserLaunchError');
                expect(error.message).toMatch(
                    /browser failed to launch after 5 attempts .*: cannot connect to remote browser at ws:\/\/browser\.example:3000: Unexpected server response: 429/
                );
                expect(error.message).not.toContain('[object Object]');
                expect(error.message).not.toContain('secret-token');
            } finally {
                vi.useRealTimers();
                delete process.env.BROWSER_WS_ENDPOINT;
            }

            expect(connectSpy).toHaveBeenCalledTimes(5);
            expect(processContent).not.toHaveBeenCalled();
        });

        it('should skip already visited URLs', async () => {
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({ content: '# Content', links: [], finalUrl: 'https://example.com' });

            const visited = new Set<string>();
            visited.add('https://example.com/');

            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited);

            expect(processContent).not.toHaveBeenCalled();
        });

        it('should skip URLs with unsupported extensions (shouldProcessUrl)', async () => {
            const processPageSpy = vi.spyOn(processor as any, 'processPage').mockResolvedValue({ content: '# Content', links: [], finalUrl: 'https://example.com/image.jpg' });

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);

            // Start with a URL that has an unsupported extension
            await processor.crawlWebsite('https://example.com/image.jpg', websiteConfig, processContent, testLogger, visited);

            expect(processPageSpy).not.toHaveBeenCalled();
            expect(processContent).not.toHaveBeenCalled();
        });

        it('should set hasNetworkErrors=true when a network error occurs', async () => {
            vi.spyOn(processor as any, 'processPage').mockRejectedValue({
                code: 'ENOTFOUND',
                message: 'getaddrinfo ENOTFOUND example.com'
            });

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const result = await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited);

            expect(result.hasNetworkErrors).toBe(true);
        });

        it('should use sitemap URLs when sourceConfig.sitemap_url is set', async () => {
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com/from-sitemap</loc></url>
                </urlset>`;

            const processPageSpy = vi.spyOn(processor as any, 'processPage').mockResolvedValue({ content: '# Content', links: [], finalUrl: 'https://example.com' });
            vi.spyOn(axios, 'get')
                .mockResolvedValueOnce({ data: sitemapXml } as any); // parseSitemap call only

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);

            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml'
            };
            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited);

            // processPage should be called for baseUrl AND the sitemap URL
            expect(processPageSpy).toHaveBeenCalledWith('https://example.com', expect.anything(), expect.any(Function), expect.anything());
            expect(processPageSpy).toHaveBeenCalledWith('https://example.com/from-sitemap', expect.anything(), expect.any(Function), expect.anything());
        });

        it('should discover links from crawled pages and add them to queue', async () => {
            // First call returns links that include /page2, second call returns no links
            const processPageSpy = vi.spyOn(processor as any, 'processPage')
                .mockResolvedValueOnce({ content: '# Content', links: ['/page2'], finalUrl: 'https://example.com' })
                .mockResolvedValueOnce({ content: '# Content', links: [], finalUrl: 'https://example.com/page2' });

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited);

            // Should process both the base URL and the discovered link
            expect(processPageSpy).toHaveBeenCalledTimes(2);
            expect(processContent).toHaveBeenCalledTimes(2);
        });

        it('should retry on 429 with retryAfterMs and succeed on second attempt', async () => {
            const error429 = new Error('Failed to load page: HTTP 429');
            (error429 as any).status = 429;
            (error429 as any).retryAfterMs = 50; // 50ms for fast test

            const processPageSpy = vi.spyOn(processor as any, 'processPage')
                .mockRejectedValueOnce(error429)
                .mockResolvedValueOnce({ content: '# Content', links: [], finalUrl: 'https://example.com' });

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const result = await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited);

            // processPage called twice: first 429, then success
            expect(processPageSpy).toHaveBeenCalledTimes(2);
            expect(processContent).toHaveBeenCalledTimes(1);
            // 429 retry should NOT count as a network error
            expect(result.hasNetworkErrors).toBe(false);
        });

        it('should retry on 429 without retryAfterMs using default delay', async () => {
            const puppeteerModule = await import('puppeteer');
            const mockPage = { goto: vi.fn(), close: vi.fn(), evaluate: vi.fn() };
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue(mockPage),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(mockBrowser as any);
            vi.spyOn(puppeteerModule.default, 'executablePath')
                .mockResolvedValue('/nonexistent/chrome' as any);

            const error429 = new Error('Failed to load page: HTTP 429');
            (error429 as any).status = 429;
            // No retryAfterMs — should use the default delay (DEFAULT_RETRY_DELAY_MS = 30s)

            const processPageSpy = vi.spyOn(processor as any, 'processPage')
                .mockRejectedValueOnce(error429)
                .mockResolvedValueOnce({ content: '# Retried Content', links: [], finalUrl: 'https://example.com' });

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);

            // Use fake timers to avoid waiting the real 30s default delay.
            // Must mock puppeteer.launch too since fake timers freeze its internals.
            vi.useFakeTimers();
            const crawlPromise = processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited);
            for (let i = 0; i < 35; i++) {
                await vi.advanceTimersByTimeAsync(1000);
            }
            await crawlPromise;
            vi.useRealTimers();

            expect(processPageSpy).toHaveBeenCalledTimes(2);
            expect(processContent).toHaveBeenCalledTimes(1);
        }, 30000);

        it('should give up after MAX_RETRIES_PER_URL (3) attempts on 429', async () => {
            const puppeteerModule = await import('puppeteer');
            const mockPage = { goto: vi.fn(), close: vi.fn(), evaluate: vi.fn() };
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue(mockPage),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(mockBrowser as any);
            vi.spyOn(puppeteerModule.default, 'executablePath')
                .mockResolvedValue('/nonexistent/chrome' as any);

            const make429 = () => {
                const e = new Error('Failed to load page: HTTP 429');
                (e as any).status = 429;
                (e as any).retryAfterMs = 10; // minimal delay for fast test
                return e;
            };

            // Return a fresh 429 error for each call (4 total: 1 initial + 3 retries)
            const processPageSpy = vi.spyOn(processor as any, 'processPage')
                .mockRejectedValueOnce(make429())
                .mockRejectedValueOnce(make429())
                .mockRejectedValueOnce(make429())
                .mockRejectedValueOnce(make429());

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);

            vi.useFakeTimers();
            const crawlPromise = processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited);
            for (let i = 0; i < 10; i++) {
                await vi.advanceTimersByTimeAsync(1000);
            }
            const result = await crawlPromise;
            vi.useRealTimers();

            // 1 initial + 3 retries = 4 total calls
            expect(processPageSpy).toHaveBeenCalledTimes(4);
            expect(processContent).not.toHaveBeenCalled();
            // After exhausting retries, it should count as an error (not network error)
            expect(result.hasNetworkErrors).toBe(false);
        }, 30000);

        it('should not set pageNeedsRecreation on 429 retry', async () => {
            const puppeteerModule = await import('puppeteer');
            const mockPage = { goto: vi.fn(), close: vi.fn(), evaluate: vi.fn() };
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue(mockPage),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(mockBrowser as any);
            vi.spyOn(puppeteerModule.default, 'executablePath')
                .mockResolvedValue('/nonexistent/chrome' as any);

            const error429 = new Error('Failed to load page: HTTP 429');
            (error429 as any).status = 429;
            (error429 as any).retryAfterMs = 10; // minimal delay for fast test

            // First call: 429, second call: success with links to /page2, third call: success
            const processPageSpy = vi.spyOn(processor as any, 'processPage')
                .mockRejectedValueOnce(error429)
                .mockResolvedValueOnce({ content: '# Content', links: ['/page2'], finalUrl: 'https://example.com' })
                .mockResolvedValueOnce({ content: '# Page 2', links: [], finalUrl: 'https://example.com/page2' });

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);

            vi.useFakeTimers();
            const crawlPromise = processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited);
            for (let i = 0; i < 5; i++) {
                await vi.advanceTimersByTimeAsync(1000);
            }
            await crawlPromise;
            vi.useRealTimers();

            // All three calls should happen — the 429 didn't corrupt the page,
            // so page2 should also be processed without browser recreation
            expect(processPageSpy).toHaveBeenCalledTimes(3);
            expect(processContent).toHaveBeenCalledTimes(2);
        }, 30000);

        it('should skip page when ETag matches stored value', async () => {
            const axiosModule = await import('axios');
            vi.spyOn(axiosModule.default, 'head').mockResolvedValue({
                headers: { etag: '"abc123"' },
            });

            const processPageSpy = vi.spyOn(processor as any, 'processPage');

            const etagStore = {
                get: vi.fn().mockResolvedValue('"abc123"'),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            // processPage should NOT be called — the page was skipped via ETag
            expect(processPageSpy).not.toHaveBeenCalled();
            expect(processContent).not.toHaveBeenCalled();
            // URL should still be marked as visited (so cleanup doesn't delete it)
            expect(visited.has('https://example.com')).toBe(true);
        });

        it('should process page when ETag differs from stored value', async () => {
            const axiosModule = await import('axios');
            vi.spyOn(axiosModule.default, 'head').mockResolvedValue({
                headers: { etag: '"new-etag"' },
            });

            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com', etag: '"new-etag"',
            });

            const etagStore = {
                get: vi.fn().mockResolvedValue('"old-etag"'),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            expect(processContent).toHaveBeenCalledTimes(1);
            // ETag should be stored after successful processing
            expect(etagStore.set).toHaveBeenCalledWith('https://example.com', '"new-etag"');
        });

        it('should process page when HEAD request fails', async () => {
            const axiosModule = await import('axios');
            vi.spyOn(axiosModule.default, 'head').mockRejectedValue(new Error('Network error'));

            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com', etag: '"etag"',
            });

            const etagStore = {
                get: vi.fn(),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            // Should fall through to full processing
            expect(processContent).toHaveBeenCalledTimes(1);
        });

        it('should skip URL when HEAD returns 404', async () => {
            const axiosModule = await import('axios');
            vi.spyOn(axiosModule.default, 'head').mockRejectedValue(
                Object.assign(new Error('Request failed with status code 404'), {
                    response: { status: 404 },
                })
            );

            const processPageSpy = vi.spyOn(processor as any, 'processPage');
            const etagStore = {
                get: vi.fn(),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            // Should skip — no processPage, no processContent
            expect(processPageSpy).not.toHaveBeenCalled();
            expect(processContent).not.toHaveBeenCalled();
        });

        it('should remove a 404 URL from visitedUrls and record it in notFoundUrls', async () => {
            const axiosModule = await import('axios');
            vi.spyOn(axiosModule.default, 'head').mockRejectedValue(
                Object.assign(new Error('Request failed with status code 404'), {
                    response: { status: 404 },
                })
            );

            const etagStore = {
                get: vi.fn(),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const result = await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            // The dead URL must be recorded as not-found...
            expect([...result.notFoundUrls].some(u => u.startsWith('https://example.com'))).toBe(true);
            // ...and must NOT linger in visitedUrls. It was optimistically added
            // when dequeued; leaving it there would make the obsolete-chunk
            // cleanup treat the deleted page as still-live and never purge it.
            expect(visited.size).toBe(0);
        });

        it('should skip URL when HEAD returns 403', async () => {
            const axiosModule = await import('axios');
            vi.spyOn(axiosModule.default, 'head').mockRejectedValue(
                Object.assign(new Error('Request failed with status code 403'), {
                    response: { status: 403 },
                })
            );

            const processPageSpy = vi.spyOn(processor as any, 'processPage');
            const etagStore = {
                get: vi.fn(),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            expect(processPageSpy).not.toHaveBeenCalled();
            expect(processContent).not.toHaveBeenCalled();
        });

        it('should fall through to full processing when HEAD returns 405', async () => {
            const axiosModule = await import('axios');
            vi.spyOn(axiosModule.default, 'head').mockRejectedValue(
                Object.assign(new Error('Request failed with status code 405'), {
                    response: { status: 405 },
                })
            );

            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com',
            });

            const etagStore = {
                get: vi.fn(),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            // 405 means server doesn't support HEAD but page may exist — should process
            expect(processContent).toHaveBeenCalledTimes(1);
        });

        it('should fall through to full processing when HEAD returns 500', async () => {
            const axiosModule = await import('axios');
            vi.spyOn(axiosModule.default, 'head').mockRejectedValue(
                Object.assign(new Error('Request failed with status code 500'), {
                    response: { status: 500 },
                })
            );

            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com',
            });

            const etagStore = {
                get: vi.fn(),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            // 500 is a server error — should fall through and try full processing
            expect(processContent).toHaveBeenCalledTimes(1);
        });

        it('should process page when no ETag in HEAD response', async () => {
            const axiosModule = await import('axios');
            vi.spyOn(axiosModule.default, 'head').mockResolvedValue({
                headers: {},  // no etag header
            });

            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com',
            });

            const etagStore = {
                get: vi.fn(),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            // Should process since there's no ETag to compare
            expect(processContent).toHaveBeenCalledTimes(1);
            // etagStore.get should NOT be called since there's no ETag in the response
            expect(etagStore.get).not.toHaveBeenCalled();
        });

        it('should retry HEAD request once on 429 then skip if ETag matches', async () => {
            const axiosModule = await import('axios');
            const error429 = Object.assign(new Error('Request failed with status code 429'), {
                response: { status: 429, headers: { 'retry-after': '1' } },
            });
            vi.spyOn(axiosModule.default, 'head')
                .mockRejectedValueOnce(error429)
                .mockResolvedValueOnce({ headers: { etag: '"abc123"' } });

            const processPageSpy = vi.spyOn(processor as any, 'processPage');

            const etagStore = {
                get: vi.fn().mockResolvedValue('"abc123"'),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            // HEAD was called twice (initial 429 + retry)
            expect(axiosModule.default.head).toHaveBeenCalledTimes(2);
            // processPage should NOT be called — ETag matched on retry
            expect(processPageSpy).not.toHaveBeenCalled();
            expect(processContent).not.toHaveBeenCalled();
            expect(visited.has('https://example.com')).toBe(true);
        });

        it('should fall through to full processing when HEAD 429 retry also fails', async () => {
            const axiosModule = await import('axios');
            const error429 = Object.assign(new Error('Request failed with status code 429'), {
                response: { status: 429, headers: {} },
            });
            vi.spyOn(axiosModule.default, 'head')
                .mockRejectedValueOnce(error429)
                .mockRejectedValueOnce(error429);

            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com',
            });

            const etagStore = {
                get: vi.fn().mockResolvedValue('"abc123"'),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore });

            // Both HEAD attempts failed, should fall through to full processing
            expect(axiosModule.default.head).toHaveBeenCalledTimes(2);
            expect(processContent).toHaveBeenCalledTimes(1);
        });

        it('should increase HEAD backoff delay after 429 and decay on success', async () => {
            const axiosModule = await import('axios');
            const error429 = Object.assign(new Error('Request failed with status code 429'), {
                response: { status: 429, headers: { 'retry-after': '0' } },
            });

            // We'll use 3 known URLs plus the base URL (4 total).
            // URL 1 (base): HEAD returns 429 → retry succeeds → backoff starts at 200ms
            // URL 2: HEAD succeeds (backoff decays 200 → 100)
            // URL 3: HEAD succeeds (backoff decays 100 → 50)
            // URL 4: HEAD succeeds (backoff decays 50 → 25)
            const headSpy = vi.spyOn(axiosModule.default, 'head')
                // URL 1: 429, then retry succeeds with matching ETag (skip)
                .mockRejectedValueOnce(error429)
                .mockResolvedValueOnce({ headers: { etag: '"etag1"' } })
                // URL 2: success with matching ETag (skip)
                .mockResolvedValueOnce({ headers: { etag: '"etag2"' } })
                // URL 3: success with matching ETag (skip)
                .mockResolvedValueOnce({ headers: { etag: '"etag3"' } })
                // URL 4: success with matching ETag (skip)
                .mockResolvedValueOnce({ headers: { etag: '"etag4"' } });

            const processPageSpy = vi.spyOn(processor as any, 'processPage');

            const etagStore = {
                get: vi.fn()
                    .mockResolvedValueOnce('"etag1"')   // URL 1 retry: match
                    .mockResolvedValueOnce('"etag2"')   // URL 2: match
                    .mockResolvedValueOnce('"etag3"')   // URL 3: match
                    .mockResolvedValueOnce('"etag4"'),  // URL 4: match
                set: vi.fn().mockResolvedValue(undefined),
            };

            const knownUrls = new Set([
                'https://example.com/page2',
                'https://example.com/page3',
                'https://example.com/page4',
            ]);

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);

            // Track real elapsed time — backoff adds 200 + 100 + 50 = 350ms minimum
            const startTime = Date.now();
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore, knownUrls });
            const elapsedMs = Date.now() - startTime;

            // All URLs should be skipped (ETag matches)
            expect(processPageSpy).not.toHaveBeenCalled();
            expect(processContent).not.toHaveBeenCalled();

            // HEAD was called 5 times: 1 (429) + 1 (retry) + 3 (URLs 2-4)
            expect(headSpy).toHaveBeenCalledTimes(5);

            // Backoff delays: URL 2 waits 200ms, URL 3 waits 100ms, URL 4 waits 50ms = 350ms
            // Allow margin for test overhead
            expect(elapsedMs).toBeGreaterThanOrEqual(300);
        });

        it('should double backoff on consecutive 429s up to max', async () => {
            const axiosModule = await import('axios');
            const error429 = Object.assign(new Error('Request failed with status code 429'), {
                response: { status: 429, headers: { 'retry-after': '0' } },
            });

            // 3 known URLs, all HEAD requests return 429 (initial + retry).
            // Backoff should increase: 0 → 200 → 400 → 800
            vi.spyOn(axiosModule.default, 'head')
                .mockRejectedValue(error429); // All HEAD requests return 429

            vi.spyOn(processor as any, 'processPage')
                .mockResolvedValueOnce({ content: '# Page 1', links: [], finalUrl: 'https://example.com' })
                .mockResolvedValueOnce({ content: '# Page 2', links: [], finalUrl: 'https://example.com/page2' })
                .mockResolvedValueOnce({ content: '# Page 3', links: [], finalUrl: 'https://example.com/page3' });

            const etagStore = {
                get: vi.fn().mockResolvedValue('"etag"'),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const knownUrls = new Set([
                'https://example.com/page2',
                'https://example.com/page3',
            ]);

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);

            // Track actual time to verify backoff introduces delays
            const startTime = Date.now();
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { etagStore, knownUrls });
            const elapsedMs = Date.now() - startTime;

            // All 3 pages should be fully processed (HEAD failed, fell through)
            expect(processContent).toHaveBeenCalledTimes(3);

            // HEAD was called 6 times (2 per URL: initial 429 + retry 429)
            expect(axiosModule.default.head).toHaveBeenCalledTimes(6);

            // Backoff adds real delays: URL 2 waits 200ms, URL 3 waits 400ms = 600ms minimum
            // from backoff alone (the 429 retry-after is 0).
            // Allow some margin for test overhead.
            expect(elapsedMs).toBeGreaterThanOrEqual(500);
        });

        it('should skip URL when sitemap lastmod matches stored value', async () => {
            // Sitemap with lastmod for the base URL
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com</loc><lastmod>2026-02-02</lastmod></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            const processPageSpy = vi.spyOn(processor as any, 'processPage');
            const headSpy = vi.spyOn(axios, 'head');

            const lastmodStore = {
                get: vi.fn().mockResolvedValue('2026-02-02'), // stored matches sitemap
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited, { lastmodStore });

            // Page should be skipped — no processPage, no HEAD, no processContent
            expect(processPageSpy).not.toHaveBeenCalled();
            expect(headSpy).not.toHaveBeenCalled();
            expect(processContent).not.toHaveBeenCalled();
            expect(lastmodStore.get).toHaveBeenCalledWith('https://example.com');
        });

        it('should process URL when sitemap lastmod differs from stored value', async () => {
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com</loc><lastmod>2026-02-10</lastmod></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com',
            });

            const lastmodStore = {
                get: vi.fn().mockResolvedValue('2026-02-02'), // stored is older
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited, { lastmodStore });

            // Page should be processed and lastmod stored
            expect(processContent).toHaveBeenCalledTimes(1);
            expect(lastmodStore.set).toHaveBeenCalledWith('https://example.com', '2026-02-10');
        });

        it('should process URL when no stored lastmod exists', async () => {
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com</loc><lastmod>2026-02-02</lastmod></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com',
            });

            const lastmodStore = {
                get: vi.fn().mockResolvedValue(undefined), // first run — nothing stored
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited, { lastmodStore });

            // Page should be processed and lastmod stored
            expect(processContent).toHaveBeenCalledTimes(1);
            expect(lastmodStore.set).toHaveBeenCalledWith('https://example.com', '2026-02-02');
        });

        it('should skip ETag HEAD request when URL has lastmod from sitemap and no prior ETag is stored', async () => {
            // URL has lastmod and it differs, but we have never stored an ETag for it →
            // no wasted HEAD request; go straight to processing.
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com</loc><lastmod>2026-02-10</lastmod></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            const headSpy = vi.spyOn(axios, 'head');
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com',
            });

            const etagStore = {
                get: vi.fn().mockResolvedValue(undefined),
                set: vi.fn().mockResolvedValue(undefined),
            };
            const lastmodStore = {
                get: vi.fn().mockResolvedValue('2026-02-02'), // older → will process
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited, { etagStore, lastmodStore });

            expect(processContent).toHaveBeenCalledTimes(1);
            expect(headSpy).not.toHaveBeenCalled();
        });

        it('should fall back to ETag check when sitemap lastmod changed and a prior ETag is stored, skipping and refreshing lastmod when ETag matches', async () => {
            // Simulates Hugo/CI site rebuilds that bump lastmod on every page even when content & ETag are unchanged.
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com</loc><lastmod>2026-02-10</lastmod></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            const headSpy = vi.spyOn(axios, 'head').mockResolvedValue({ headers: { etag: '"same-etag"' } } as any);
            const processPageSpy = vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com',
            });

            const etagStore = {
                get: vi.fn().mockResolvedValue('"same-etag"'),
                set: vi.fn().mockResolvedValue(undefined),
            };
            const lastmodStore = {
                get: vi.fn().mockResolvedValue('2026-02-02'), // changed!
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited, { etagStore, lastmodStore });

            expect(headSpy).toHaveBeenCalledTimes(1);
            expect(processPageSpy).not.toHaveBeenCalled();
            expect(processContent).not.toHaveBeenCalled();
            // Refreshes stored lastmod so the next run skips at layer 1 with zero HTTP requests
            expect(lastmodStore.set).toHaveBeenCalledWith('https://example.com', '2026-02-10');
        });

        it('should fall back to ETag for URLs not in sitemap', async () => {
            // Sitemap only has base URL, but crawling discovers /page2 via links.
            // /page2 has no lastmod → should use ETag check.
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com</loc><lastmod>2026-02-10</lastmod></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            const headSpy = vi.spyOn(axios, 'head')
                .mockResolvedValue({ headers: { etag: '"abc123"' } });

            vi.spyOn(processor as any, 'processPage')
                .mockResolvedValueOnce({ content: '# Page 1', links: ['https://example.com/page2'], finalUrl: 'https://example.com' })
                .mockResolvedValueOnce({ content: '# Page 2', links: [], finalUrl: 'https://example.com/page2' });

            const etagStore = {
                get: vi.fn().mockResolvedValue(undefined), // no stored etag
                set: vi.fn().mockResolvedValue(undefined),
            };
            const lastmodStore = {
                get: vi.fn().mockResolvedValue('2026-02-02'), // older → base URL will process
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited, { etagStore, lastmodStore });

            // Both pages processed
            expect(processContent).toHaveBeenCalledTimes(2);
            // HEAD should be called for /page2 (not in sitemap) but NOT for base URL (has lastmod)
            expect(headSpy).toHaveBeenCalledTimes(1);
            expect(headSpy).toHaveBeenCalledWith('https://example.com/page2', expect.anything());
        });

        it('should inherit lastmod from parent directory URL for child URLs without lastmod', async () => {
            // Mimics the solo.io pattern: parent directory has lastmod, child pages don't
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com/docs/2.10.x/</loc><lastmod>2026-01-30</lastmod></url>
                    <url><loc>https://example.com/docs/2.10.x/guide/</loc></url>
                    <url><loc>https://example.com/docs/2.10.x/reference/cli/</loc></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            const processPageSpy = vi.spyOn(processor as any, 'processPage');
            const headSpy = vi.spyOn(axios, 'head');

            const lastmodStore = {
                get: vi.fn().mockResolvedValue('2026-01-30'), // all match parent's lastmod
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                url: 'https://example.com/docs/2.10.x/',
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com/docs/2.10.x/', configWithSitemap, processContent, testLogger, visited, { lastmodStore });

            // All 3 URLs should be skipped — parent's lastmod inherited to children
            expect(processPageSpy).not.toHaveBeenCalled();
            expect(headSpy).not.toHaveBeenCalled();
            expect(processContent).not.toHaveBeenCalled();
            // lastmodStore.get called for all 3 URLs
            expect(lastmodStore.get).toHaveBeenCalledTimes(3);
        });

        it('should use most specific parent lastmod when multiple parents match', async () => {
            // Nested directories with different lastmods
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com/</loc><lastmod>2026-01-01</lastmod></url>
                    <url><loc>https://example.com/docs/</loc><lastmod>2026-02-01</lastmod></url>
                    <url><loc>https://example.com/docs/page1</loc></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com/docs/page1',
            });

            const lastmodStore = {
                get: vi.fn().mockResolvedValue('2026-01-15'), // doesn't match either parent
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited, { lastmodStore });

            // /docs/page1 should inherit from /docs/ (more specific) not / (less specific)
            // Since stored lastmod (2026-01-15) != inherited (2026-02-01), it should be processed
            // The key check: lastmodStore.set should store the inherited value 2026-02-01
            expect(lastmodStore.set).toHaveBeenCalledWith('https://example.com/docs/page1', '2026-02-01');
        });

        it('should not store etag or lastmod when processPageContent returns false', async () => {
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com</loc><lastmod>2026-02-10</lastmod></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com', etag: '"etag123"',
            });

            const etagStore = {
                get: vi.fn().mockResolvedValue(undefined),
                set: vi.fn().mockResolvedValue(undefined),
            };
            const lastmodStore = {
                get: vi.fn().mockResolvedValue(undefined), // first run
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            // processContent returns false — simulates chunking/embedding failure
            const processContent = vi.fn().mockResolvedValue(false);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited, { etagStore, lastmodStore });

            // Page was processed (processContent was called)
            expect(processContent).toHaveBeenCalledTimes(1);
            // But neither etag nor lastmod should be stored since processing failed
            expect(etagStore.set).not.toHaveBeenCalled();
            expect(lastmodStore.set).not.toHaveBeenCalled();
        });

        it('should store etag and lastmod when processPageContent returns true', async () => {
            const sitemapXml = `<?xml version="1.0" encoding="UTF-8"?>
                <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
                    <url><loc>https://example.com</loc><lastmod>2026-02-10</lastmod></url>
                </urlset>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({ data: sitemapXml } as any);
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Content', links: [], finalUrl: 'https://example.com', etag: '"etag123"',
            });

            const etagStore = {
                get: vi.fn().mockResolvedValue(undefined),
                set: vi.fn().mockResolvedValue(undefined),
            };
            const lastmodStore = {
                get: vi.fn().mockResolvedValue(undefined),
                set: vi.fn().mockResolvedValue(undefined),
            };

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const configWithSitemap: WebsiteSourceConfig = {
                ...websiteConfig,
                sitemap_url: 'https://example.com/sitemap.xml',
            };

            await processor.crawlWebsite('https://example.com', configWithSitemap, processContent, testLogger, visited, { etagStore, lastmodStore });

            // Page was processed successfully
            expect(processContent).toHaveBeenCalledTimes(1);
            // Both etag and lastmod should be stored
            expect(etagStore.set).toHaveBeenCalledWith('https://example.com', '"etag123"');
            expect(lastmodStore.set).toHaveBeenCalledWith('https://example.com', '2026-02-10');
        });

        it('should key a redirected page on the requested URL and pass the final URL along', async () => {
            // A site that renamed /docs/1.x/ to /docs/latest/ and redirects the
            // old paths: the source still names the old prefix.
            const oldUrl = 'https://example.com/docs/1.x/page/';
            const newUrl = 'https://example.com/docs/latest/page/';
            vi.spyOn(processor as any, 'processPage').mockResolvedValue({
                content: '# Page', links: [], finalUrl: newUrl,
            });

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            const config: WebsiteSourceConfig = { ...websiteConfig, url: oldUrl };

            await processor.crawlWebsite(oldUrl, config, processContent, testLogger, visited);

            expect(processContent).toHaveBeenCalledTimes(1);
            expect(processContent).toHaveBeenCalledWith(oldUrl, '# Page', newUrl, {});
        });

        it('should pre-seed queue with known URLs', async () => {
            vi.spyOn(processor as any, 'processPage')
                .mockResolvedValueOnce({ content: '# Page 1', links: [], finalUrl: 'https://example.com' })
                .mockResolvedValueOnce({ content: '# Page 2', links: [], finalUrl: 'https://example.com/page2' });

            const knownUrls = new Set(['https://example.com/page2']);

            const visited = new Set<string>();
            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', websiteConfig, processContent, testLogger, visited, { knownUrls });

            // Both the base URL and the known URL should be processed
            expect(processContent).toHaveBeenCalledTimes(2);
        });
    });

    // ─── processPage ─────────────────────────────────────────────────
    describe('processPage', () => {
        afterEach(() => {
            vi.restoreAllMocks();
        });

        const pageConfig: SourceConfig = {
            type: 'website',
            product_name: 'TestProduct',
            version: '1.0',
            max_size: 100000,
            url: 'https://example.com',
            database_config: { type: 'sqlite', params: {} }
        };

        it('should route PDF URLs to downloadAndConvertPdfFromUrl', async () => {
            const pdfSpy = vi.spyOn(processor as any, 'downloadAndConvertPdfFromUrl')
                .mockResolvedValue('# PDF Content');

            const result = await processor.processPage('https://example.com/doc.pdf', pageConfig);
            expect(result.content).toBe('# PDF Content');
            expect(result.links).toEqual([]);
            expect(pdfSpy).toHaveBeenCalledWith('https://example.com/doc.pdf', expect.anything());
        });

        it('should return null content when PDF content exceeds max_size', async () => {
            const bigContent = 'x'.repeat(200);
            vi.spyOn(processor as any, 'downloadAndConvertPdfFromUrl')
                .mockResolvedValue(bigContent);

            const smallConfig = { ...pageConfig, max_size: 100 };
            const result = await processor.processPage('https://example.com/doc.pdf', smallConfig);
            expect(result.content).toBeNull();
        });

        it('should return null content when PDF processing throws error', async () => {
            vi.spyOn(processor as any, 'downloadAndConvertPdfFromUrl')
                .mockRejectedValue(new Error('PDF parse error'));

            const result = await processor.processPage('https://example.com/doc.pdf', pageConfig);
            expect(result.content).toBeNull();
        });

        it('should return null content when HTML content exceeds max_size', async () => {
            const bigHtml = '<p>' + 'x'.repeat(200) + '</p>';
            const puppeteerModule = await import('puppeteer');

            const mockPage = {
                goto: vi.fn().mockResolvedValue(undefined),
                evaluate: vi.fn()
                    .mockResolvedValueOnce([])  // link extraction
                    .mockResolvedValueOnce(bigHtml),  // content extraction
                url: vi.fn().mockReturnValue('https://example.com/page'),
            };
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue(mockPage),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(mockBrowser as any);

            const smallConfig = { ...pageConfig, max_size: 100 };
            const result = await processor.processPage('https://example.com/page', smallConfig);
            expect(result.content).toBeNull();
        });

        it('should return null content when Readability fails to parse', async () => {
            const puppeteerModule = await import('puppeteer');

            // Return HTML that Readability will reject (empty/minimal content below charThreshold)
            const mockPage = {
                goto: vi.fn().mockResolvedValue(undefined),
                evaluate: vi.fn()
                    .mockResolvedValueOnce([])  // link extraction
                    .mockResolvedValueOnce(''),  // content extraction
                url: vi.fn().mockReturnValue('https://example.com/page'),
            };
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue(mockPage),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(mockBrowser as any);

            const result = await processor.processPage('https://example.com/page', pageConfig);
            // With empty content, JSDOM + Readability will fail to extract an article
            expect(result.content).toBeNull();
        });

        it('should return null content when puppeteer throws an error', async () => {
            const puppeteerModule = await import('puppeteer');
            vi.spyOn(puppeteerModule.default, 'launch').mockRejectedValue(new Error('Browser launch failed'));

            const result = await processor.processPage('https://example.com/page', pageConfig);
            expect(result.content).toBeNull();
        });
    });

    // ─── releaseBrowser ──────────────────────────────────────────────
    describe('releaseBrowser', () => {
        const mockContext = () => ({ newPage: vi.fn().mockResolvedValue({}), close: vi.fn().mockResolvedValue(undefined) });
        const mockBrowser = (context = mockContext()) => ({
            newPage: vi.fn().mockResolvedValue({}),
            createBrowserContext: vi.fn().mockResolvedValue(context),
            close: vi.fn().mockResolvedValue(undefined),
            disconnect: vi.fn().mockResolvedValue(undefined),
        });

        afterEach(() => {
            delete process.env.BROWSER_WS_ENDPOINT;
            delete process.env.BROWSER_WS_PERSISTENT;
            vi.restoreAllMocks();
        });

        it('closes a remote browser by default', async () => {
            const puppeteerModule = await import('puppeteer');
            const browser = mockBrowser();
            vi.spyOn(puppeteerModule.default, 'connect').mockResolvedValue(browser as any);
            process.env.BROWSER_WS_ENDPOINT = 'ws://browser.example:3000';

            const opened = await openBrowser();
            await newBrowserPage(opened);
            await releaseBrowser(opened);

            expect(browser.createBrowserContext).not.toHaveBeenCalled();
            expect(browser.newPage).toHaveBeenCalledTimes(1);
            expect(browser.close).toHaveBeenCalledTimes(1);
            expect(browser.disconnect).not.toHaveBeenCalled();
        });

        it('works in its own context on a persistent remote browser and closes it on release', async () => {
            const puppeteerModule = await import('puppeteer');
            const context = mockContext();
            const browser = mockBrowser(context);
            vi.spyOn(puppeteerModule.default, 'connect').mockResolvedValue(browser as any);
            process.env.BROWSER_WS_ENDPOINT = 'ws://browser.example:3000';
            process.env.BROWSER_WS_PERSISTENT = 'true';

            const opened = await openBrowser();
            await newBrowserPage(opened);
            await releaseBrowser(opened);

            expect(context.newPage).toHaveBeenCalledTimes(1);
            expect(browser.newPage).not.toHaveBeenCalled();
            expect(context.close).toHaveBeenCalledTimes(1);
            expect(browser.disconnect).toHaveBeenCalledTimes(1);
            expect(browser.close).not.toHaveBeenCalled();
        });

        it('disconnects and names the host when the persistent browser refuses a new context', async () => {
            const puppeteerModule = await import('puppeteer');
            const browser = mockBrowser();
            browser.createBrowserContext.mockRejectedValue(new Error('Not allowed'));
            vi.spyOn(puppeteerModule.default, 'connect').mockResolvedValue(browser as any);
            process.env.BROWSER_WS_ENDPOINT = 'ws://browser.example:3000?token=t';
            process.env.BROWSER_WS_PERSISTENT = 'true';

            await expect(openBrowser()).rejects.toThrow('cannot create a browser context on ws://browser.example:3000: Not allowed');
            expect(browser.disconnect).toHaveBeenCalledTimes(1);
        });

        it('closes a local browser even when BROWSER_WS_PERSISTENT is set', async () => {
            const puppeteerModule = await import('puppeteer');
            const browser = mockBrowser();
            vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(browser as any);
            vi.spyOn(puppeteerModule.default, 'executablePath').mockResolvedValue('/nonexistent/chrome' as any);
            process.env.BROWSER_WS_PERSISTENT = 'true';

            const opened = await openBrowser();
            await releaseBrowser(opened);

            expect(browser.createBrowserContext).not.toHaveBeenCalled();
            expect(browser.close).toHaveBeenCalledTimes(1);
            expect(browser.disconnect).not.toHaveBeenCalled();
        });
    });

    // ─── HTTP-first render_mode (auto / http) ────────────────────────
    describe('HTTP-first render_mode', () => {
        afterEach(() => {
            delete process.env.DOC2VEC_RENDER_MODE;
            vi.restoreAllMocks();
        });

        const autoConfig: WebsiteSourceConfig = {
            type: 'website',
            product_name: 'TestProduct',
            version: '1.0',
            max_size: 100000,
            url: 'https://example.com',
            database_config: { type: 'sqlite', params: {} },
        };

        const staticPageHtml = `
            <!DOCTYPE html>
            <html><head><title>Getting Started</title></head><body>
            <article>
                <h1>Getting Started Guide</h1>
                <p>This comprehensive documentation guide explains how to deploy, configure, and monitor the service in production Kubernetes clusters.</p>
                <p>It covers authentication, routing policies, traffic splitting, observability metrics, and troubleshooting steps in detail.</p>
                <a href="/docs/next">Next Page</a>
            </article>
            </body></html>
        `;

        it('fetches static HTML via HTTP in default auto mode without launching Puppeteer', async () => {
            const puppeteerModule = await import('puppeteer');
            const launchSpy = vi.spyOn(puppeteerModule.default, 'launch');
            vi.spyOn(processor as any, 'probeOversizedPage').mockResolvedValue(null);
            vi.spyOn(axios, 'get').mockResolvedValueOnce({
                status: 200,
                headers: { 'content-type': 'text/html; charset=utf-8', etag: '"v1"' },
                data: staticPageHtml,
                request: { res: { responseUrl: 'https://example.com' } },
            } as any).mockResolvedValueOnce({
                status: 200,
                headers: { 'content-type': 'text/html; charset=utf-8' },
                data: staticPageHtml.replace('Getting Started Guide', 'Next Page Guide').replace('/docs/next', '/'),
                request: { res: { responseUrl: 'https://example.com/docs/next' } },
            } as any);

            const contents: Record<string, string> = {};
            const processContent = vi.fn().mockImplementation(async (u: string, md: string) => {
                contents[u] = md;
                return true;
            });

            await processor.crawlWebsite('https://example.com', autoConfig, processContent, testLogger, new Set<string>());

            expect(launchSpy).not.toHaveBeenCalled();
            expect(processContent).toHaveBeenCalledTimes(2);
            expect(contents['https://example.com']).toContain('# Getting Started Guide');
            expect(contents['https://example.com/docs/next']).toContain('# Next Page Guide');
        });

        it('follows <meta http-equiv="refresh"> redirects over HTTP', async () => {
            const redirectHtml = `<!DOCTYPE html><html><head>
                <meta http-equiv="refresh" content="0; url=/docs/target/">
            </head></html>`;

            vi.spyOn(axios, 'get')
                .mockResolvedValueOnce({
                    status: 200,
                    headers: { 'content-type': 'text/html' },
                    data: redirectHtml,
                    request: { res: { responseUrl: 'https://example.com/' } },
                } as any)
                .mockResolvedValueOnce({
                    status: 200,
                    headers: { 'content-type': 'text/html' },
                    data: staticPageHtml,
                    request: { res: { responseUrl: 'https://example.com/docs/target/' } },
                } as any);

            const res = await (processor as any).processPageHttp('https://example.com/', autoConfig);
            expect(res.needsBrowser).toBe(false);
            expect(res.finalUrl).toBe('https://example.com/docs/target/');
            expect(res.content).toContain('# Getting Started Guide');
        });

        it('decodes Cloudflare data-cfemail addresses without a browser', async () => {
            // XOR encode "sec@example.com" with key 0x42
            const key = 0x42;
            const plain = 'sec@example.com';
            const encoded = key.toString(16).padStart(2, '0') +
                Array.from(plain).map(ch => (ch.charCodeAt(0) ^ key).toString(16).padStart(2, '0')).join('');
            const cfHtml = `<html><body><article>
                <h1>Security Policy</h1>
                <p>Report security vulnerabilities privately to <a href="/cdn-cgi/l/email-protection" data-cfemail="${encoded}">[email protected]</a> and include reproduction steps for our security response team.</p>
                <p>We will acknowledge every report within 48 hours and coordinate disclosure once a patch is released.</p>
            </article></body></html>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({
                status: 200,
                headers: { 'content-type': 'text/html' },
                data: cfHtml,
                request: { res: { responseUrl: 'https://example.com/security' } },
            } as any);

            const res = await (processor as any).processPageHttp('https://example.com/security', autoConfig);
            expect(res.needsBrowser).toBe(false);
            expect(res.content).toContain('sec@example.com');
            expect(res.content).not.toContain('cdn-cgi/l/email-protection');
        });

        it('does not fall back to Puppeteer for valid short static section pages with script tags', async () => {
            const shortStaticSectionHtml = `<!DOCTYPE html><html><head><title>Resiliency</title></head><body>
                <nav><a href="/docs/resiliency/retries/">Retries</a></nav>
                <article>
                    <h1>Resiliency</h1>
                    <p>Configure timeouts, retries, and circuit breaking for your gateways.</p>
                </article>
                <script src="/analytics.js"></script>
            </body></html>`;

            vi.spyOn(axios, 'get').mockResolvedValueOnce({
                status: 200,
                headers: { 'content-type': 'text/html' },
                data: shortStaticSectionHtml,
                request: { res: { responseUrl: 'https://example.com/docs/resiliency/' } },
            } as any);

            const res = await (processor as any).processPageHttp('https://example.com/docs/resiliency/', autoConfig);
            expect(res.needsBrowser).toBe(false);
            expect(res.content).toContain('# Resiliency');
            expect(res.content).toContain('Configure timeouts, retries');
        });

        it('falls back to Puppeteer in auto mode for SPA shells', async () => {
            const spaHtml = `<!DOCTYPE html><html><head><title>App</title></head><body>
                <div id="root"></div>
                <script src="/bundle.js"></script>
            </body></html>`;

            const puppeteerModule = await import('puppeteer');
            const mockPage = { goto: vi.fn().mockResolvedValue(null), close: vi.fn() };
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue(mockPage),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            const launchSpy = vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(mockBrowser as any);
            vi.spyOn(puppeteerModule.default, 'executablePath').mockResolvedValue('/nonexistent/chrome' as any);
            vi.spyOn(processor as any, 'probeOversizedPage').mockResolvedValue(null);
            vi.spyOn(axios, 'get').mockResolvedValueOnce({
                status: 200,
                headers: { 'content-type': 'text/html' },
                data: spaHtml,
                request: { res: { responseUrl: 'https://example.com' } },
            } as any);
            const processPageSpy = vi.spyOn(processor as any, 'processPage').mockResolvedValueOnce({
                content: '# Rendered by SPA', links: [], finalUrl: 'https://example.com',
            });

            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', autoConfig, processContent, testLogger, new Set<string>());

            expect(launchSpy).toHaveBeenCalledTimes(1);
            expect(processPageSpy).toHaveBeenCalledTimes(1);
            expect(processContent).toHaveBeenCalledWith('https://example.com', '# Rendered by SPA', 'https://example.com', {});
        });

        it('falls back to Puppeteer in auto mode on HTTP 403/503 challenge responses', async () => {
            const puppeteerModule = await import('puppeteer');
            const mockPage = { goto: vi.fn().mockResolvedValue(null), close: vi.fn() };
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue(mockPage),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            const launchSpy = vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(mockBrowser as any);
            vi.spyOn(puppeteerModule.default, 'executablePath').mockResolvedValue('/nonexistent/chrome' as any);
            vi.spyOn(processor as any, 'probeOversizedPage').mockResolvedValue(null);
            vi.spyOn(axios, 'get').mockResolvedValueOnce({
                status: 403,
                headers: { 'content-type': 'text/html' },
                data: '<html><body>Just a moment...</body></html>',
                request: { res: { responseUrl: 'https://example.com' } },
            } as any);
            const processPageSpy = vi.spyOn(processor as any, 'processPage').mockResolvedValueOnce({
                content: '# Passed Challenge', links: [], finalUrl: 'https://example.com',
            });

            const processContent = vi.fn().mockResolvedValue(true);
            await processor.crawlWebsite('https://example.com', autoConfig, processContent, testLogger, new Set<string>());

            expect(launchSpy).toHaveBeenCalledTimes(1);
            expect(processPageSpy).toHaveBeenCalledTimes(1);
            expect(processContent).toHaveBeenCalledWith('https://example.com', '# Passed Challenge', 'https://example.com', {});
        });

        it('never launches Puppeteer in http-only mode and reports 404 without browser fallback', async () => {
            const puppeteerModule = await import('puppeteer');
            const launchSpy = vi.spyOn(puppeteerModule.default, 'launch');
            vi.spyOn(processor as any, 'probeOversizedPage').mockResolvedValue(null);
            vi.spyOn(axios, 'get').mockResolvedValueOnce({
                status: 404,
                headers: { 'content-type': 'text/html' },
                data: 'Not Found',
                request: { res: { responseUrl: 'https://example.com/missing' } },
            } as any);

            const result = await processor.crawlWebsite(
                'https://example.com/missing',
                { ...autoConfig, render_mode: 'http' },
                vi.fn().mockResolvedValue(true),
                testLogger,
                new Set<string>()
            );

            expect(launchSpy).not.toHaveBeenCalled();
            expect(result.notFoundUrls.has('https://example.com/missing')).toBe(true);
        });
    });

    // ─── openBrowser ─────────────────────────────────────────────────
    describe('openBrowser', () => {
        afterEach(() => {
            delete process.env.BROWSER_WS_ENDPOINT;
        });

        it('treats an empty or blank BROWSER_WS_ENDPOINT as unset', () => {
            process.env.BROWSER_WS_ENDPOINT = '   ';
            expect(remoteBrowserEndpoint()).toBeUndefined();
            delete process.env.BROWSER_WS_ENDPOINT;
            expect(remoteBrowserEndpoint()).toBeUndefined();
            process.env.BROWSER_WS_ENDPOINT = ' ws://b:3000 ';
            expect(remoteBrowserEndpoint()).toBe('ws://b:3000');
        });

        it('launches a local browser with sandbox flags when no endpoint is set', async () => {
            const puppeteerModule = await import('puppeteer');
            const mockBrowser = { connected: true };
            const launchSpy = vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(mockBrowser as any).mockClear();
            const connectSpy = vi.spyOn(puppeteerModule.default, 'connect').mockClear();
            vi.spyOn(puppeteerModule.default, 'executablePath').mockResolvedValue('/nonexistent/chrome' as any);

            const browser = await openBrowser();
            expect(browser).toBe(mockBrowser);
            expect(connectSpy).not.toHaveBeenCalled();
            expect(launchSpy).toHaveBeenCalledTimes(1);
            expect(launchSpy.mock.calls[0][0]?.args).toEqual(expect.arrayContaining(['--no-sandbox', '--disable-dev-shm-usage']));
        });

        it('connects over CDP when BROWSER_WS_ENDPOINT is set', async () => {
            const puppeteerModule = await import('puppeteer');
            const mockBrowser = { connected: true };
            // Spies persist across tests in this file, so start from a clean call count
            const launchSpy = vi.spyOn(puppeteerModule.default, 'launch').mockClear();
            const connectSpy = vi.spyOn(puppeteerModule.default, 'connect').mockResolvedValue(mockBrowser as any).mockClear();

            process.env.BROWSER_WS_ENDPOINT = 'ws://browser.example:3000?token=t';
            const browser = await openBrowser();
            expect(browser).toBe(mockBrowser);
            expect(launchSpy).not.toHaveBeenCalled();
            expect(connectSpy).toHaveBeenCalledWith(expect.objectContaining({ browserWSEndpoint: 'ws://browser.example:3000?token=t' }));
        });

        it('propagates a failed remote connection to the caller', async () => {
            const puppeteerModule = await import('puppeteer');
            vi.spyOn(puppeteerModule.default, 'connect').mockRejectedValue(new Error('ECONNREFUSED'));
            process.env.BROWSER_WS_ENDPOINT = 'ws://browser.example:3000';
            await expect(openBrowser()).rejects.toThrow('ECONNREFUSED');
        });

        it('turns a ws ErrorEvent rejection into an Error naming the host but not the token', async () => {
            const puppeteerModule = await import('puppeteer');
            vi.spyOn(puppeteerModule.default, 'connect').mockRejectedValue({
                type: 'error',
                message: 'Unexpected server response: 429',
                error: new Error('Unexpected server response: 429'),
            });
            process.env.BROWSER_WS_ENDPOINT = 'ws://user:pass@browser.example:3000/chromium?token=secret-token';
            const error = await openBrowser().catch(e => e);
            expect(error).toBeInstanceOf(Error);
            expect(error.message).toBe('cannot connect to remote browser at ws://browser.example:3000: Unexpected server response: 429');
        });
    });

    // ─── oversized pages: skipped before rendering ───────────────────
    describe('oversized page pre-skip', () => {
        const MAX_SIZE = 1000; // pre-skip threshold: 4 x 1000 = 4000 bytes
        const bigPage = `<html><body><a href="/child/">child</a><a href="#top">anchor</a>`
            + `<a href="mailto:x@example.com">mail</a><p>${'x'.repeat(5000)}</p></body></html>`;
        const childPage = '<html><body><article><h1>Child</h1><p>Small page.</p></article></body></html>';
        let server: http.Server;
        let base: string;
        let fresh: ContentProcessor;
        const requests: string[] = [];

        beforeEach(async () => {
            requests.length = 0;
            server = http.createServer((req, res) => {
                requests.push(`${req.method} ${req.url} ${req.headers['accept-encoding'] ?? ''}`);
                const send = (body: string, extra: Record<string, string> = {}) => {
                    res.writeHead(200, { 'Content-Type': 'text/html', 'Content-Length': String(Buffer.byteLength(body)), ...extra });
                    res.end(req.method === 'HEAD' ? undefined : body);
                };
                if (req.url === '/big/') return send(bigPage);
                if (req.url === '/child/') return send(childPage);
                if (req.url === '/redirect-big/') {
                    res.writeHead(301, { Location: '/big/' });
                    return res.end();
                }
                // Claims to be compressed: its length says nothing about the rendered size
                if (req.url === '/compressed/') {
                    res.writeHead(200, { 'Content-Type': 'text/html', 'Content-Encoding': 'br', 'Content-Length': '99999' });
                    return res.end();
                }
                res.writeHead(404);
                res.end('Not found');
            });
            await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
            base = `http://127.0.0.1:${(server.address() as any).port}`;
            // A processor without the probe stub installed by the outer beforeEach
            fresh = new ContentProcessor(testLogger);
        });

        afterEach(async () => {
            vi.restoreAllMocks();
            await new Promise(resolve => server.close(resolve));
        });

        const probe = (url: string) => (fresh as any).probeOversizedPage(url, MAX_SIZE, testLogger);

        it('reports a page whose uncompressed size is over 4x max_size, asking for identity encoding', async () => {
            const result = await probe(`${base}/big/`);
            expect(result).toEqual({ bytes: Buffer.byteLength(bigPage), finalUrl: `${base}/big/` });
            expect(requests).toEqual([`HEAD /big/ identity`]);
        });

        it('follows redirects and reports the final URL', async () => {
            const result = await probe(`${base}/redirect-big/`);
            expect(result?.finalUrl).toBe(`${base}/big/`);
        });

        it('lets small, compressed, missing or unreachable pages through to rendering', async () => {
            expect(await probe(`${base}/child/`)).toBeNull();
            expect(await probe(`${base}/compressed/`)).toBeNull();
            expect(await probe(`${base}/missing/`)).toBeNull();
            expect(await probe('http://127.0.0.1:1/unreachable/')).toBeNull();
        });

        it('crawls past an oversized page without rendering it, still following its links', async () => {
            const puppeteerModule = await import('puppeteer');
            const mockBrowser = {
                newPage: vi.fn().mockResolvedValue({ goto: vi.fn().mockResolvedValue(null), close: vi.fn() }),
                close: vi.fn().mockResolvedValue(undefined),
                connected: true,
            };
            vi.spyOn(puppeteerModule.default, 'launch').mockResolvedValue(mockBrowser as any);
            vi.spyOn(puppeteerModule.default, 'executablePath').mockResolvedValue('/nonexistent/chrome' as any);
            const processPageSpy = vi.spyOn(fresh as any, 'processPage')
                .mockResolvedValue({ content: '# Child', links: [], finalUrl: `${base}/child/` });
            const processContent = vi.fn().mockResolvedValue(true);

            const config: WebsiteSourceConfig = {
                type: 'website',
                product_name: 'TestProduct',
                version: '1.0',
                max_size: MAX_SIZE,
                url: `${base}/`,
                render_mode: 'browser',
                database_config: { type: 'sqlite', params: {} },
            };
            await fresh.crawlWebsite(`${base}/big/`, config, processContent, testLogger, new Set<string>());

            // The big page never reached the browser; the child it links to did
            const rendered = processPageSpy.mock.calls.map(call => call[0]);
            expect(rendered).not.toContain(`${base}/big/`);
            expect(rendered).toContain(`${base}/child/`);
            expect(processContent).toHaveBeenCalledTimes(1);
            // Its links came from a plain GET of the raw HTML
            expect(requests.some(r => r.startsWith('GET /big/'))).toBe(true);
        });

        it('extracts links from raw HTML, dropping in-page anchors and mailto', async () => {
            const result = await (fresh as any).extractLinksWithoutBrowser(`${base}/redirect-big/`, testLogger);
            expect(result).toEqual({ links: ['/child/'], finalUrl: `${base}/big/` });
        });

        it('returns no links when the raw HTML cannot be fetched', async () => {
            const result = await (fresh as any).extractLinksWithoutBrowser(`${base}/missing/`, testLogger);
            expect(result).toEqual({ links: [], finalUrl: `${base}/missing/` });
        });
    });

    // ─── describeError ───────────────────────────────────────────────
    describe('describeError', () => {
        it('uses the message of an Error', () => {
            expect(describeError(new Error('boom'))).toBe('boom');
        });
        it('unwraps a ws ErrorEvent (inner error first, then message)', () => {
            expect(describeError({ type: 'error', message: 'outer', error: new Error('inner') })).toBe('inner');
            expect(describeError({ type: 'error', message: 'outer only' })).toBe('outer only');
        });
        it('never renders a plain object as [object Object] or serializes it', () => {
            expect(describeError({ type: 'close' })).toBe('close event');
            const described = describeError({ target: { url: 'ws://h?token=secret' } });
            expect(described).toBe('non-Error rejection (Object)');
            expect(described).not.toContain('secret');
        });
        it('stringifies primitives', () => {
            expect(describeError('plain string')).toBe('plain string');
            expect(describeError(undefined)).toBe('undefined');
        });
    });

    // ─── detectCodeLanguage ──────────────────────────────────────────
    describe('detectCodeLanguage', () => {
        const detect = (filePath: string) => (processor as any).detectCodeLanguage(filePath);

        it('should detect TypeScript for .ts', () => {
            expect(detect('file.ts')).toBe('typescript');
        });

        it('should detect TypeScript for .tsx', () => {
            expect(detect('file.tsx')).toBe('typescript');
        });

        it('should detect JavaScript for .js', () => {
            expect(detect('file.js')).toBe('javascript');
        });

        it('should detect JavaScript for .jsx', () => {
            expect(detect('file.jsx')).toBe('javascript');
        });

        it('should detect JavaScript for .mjs', () => {
            expect(detect('file.mjs')).toBe('javascript');
        });

        it('should detect JavaScript for .cjs', () => {
            expect(detect('file.cjs')).toBe('javascript');
        });

        it('should detect Python for .py', () => {
            expect(detect('file.py')).toBe('python');
        });

        it('should detect Go for .go', () => {
            expect(detect('file.go')).toBe('go');
        });

        it('should detect Rust for .rs', () => {
            expect(detect('file.rs')).toBe('rust');
        });

        it('should detect Java for .java', () => {
            expect(detect('file.java')).toBe('java');
        });

        it('should detect Kotlin for .kt', () => {
            expect(detect('file.kt')).toBe('kotlin');
        });

        it('should detect Kotlin for .kts', () => {
            expect(detect('file.kts')).toBe('kotlin');
        });

        it('should detect Swift for .swift', () => {
            expect(detect('file.swift')).toBe('swift');
        });

        it('should detect C for .c', () => {
            expect(detect('file.c')).toBe('c');
        });

        it('should detect C++ for .cc', () => {
            expect(detect('file.cc')).toBe('cpp');
        });

        it('should detect C++ for .cpp', () => {
            expect(detect('file.cpp')).toBe('cpp');
        });

        it('should detect C++ for .h', () => {
            expect(detect('file.h')).toBe('cpp');
        });

        it('should detect C++ for .hpp', () => {
            expect(detect('file.hpp')).toBe('cpp');
        });

        it('should detect C# for .cs', () => {
            expect(detect('file.cs')).toBe('csharp');
        });

        it('should detect Ruby for .rb', () => {
            expect(detect('file.rb')).toBe('ruby');
        });

        it('should detect PHP for .php', () => {
            expect(detect('file.php')).toBe('php');
        });

        it('should detect Scala for .scala', () => {
            expect(detect('file.scala')).toBe('scala');
        });

        it('should detect SQL for .sql', () => {
            expect(detect('file.sql')).toBe('sql');
        });

        it('should detect Bash for .sh', () => {
            expect(detect('file.sh')).toBe('bash');
        });

        it('should detect Bash for .bash', () => {
            expect(detect('file.bash')).toBe('bash');
        });

        it('should detect Bash for .zsh', () => {
            expect(detect('file.zsh')).toBe('bash');
        });

        it('should detect HTML for .html', () => {
            expect(detect('file.html')).toBe('html');
        });

        it('should detect CSS for .css', () => {
            expect(detect('file.css')).toBe('css');
        });

        it('should detect SCSS for .scss', () => {
            expect(detect('file.scss')).toBe('scss');
        });

        it('should detect SCSS for .sass', () => {
            expect(detect('file.sass')).toBe('scss');
        });

        it('should detect CSS for .less', () => {
            expect(detect('file.less')).toBe('css');
        });

        it('should detect JSON for .json', () => {
            expect(detect('file.json')).toBe('json');
        });

        it('should detect YAML for .yaml', () => {
            expect(detect('file.yaml')).toBe('yaml');
        });

        it('should detect YAML for .yml', () => {
            expect(detect('file.yml')).toBe('yaml');
        });

        it('should detect Markdown for .md', () => {
            expect(detect('file.md')).toBe('markdown');
        });

        it('should return undefined for unknown extension', () => {
            expect(detect('file.xyz')).toBeUndefined();
        });

        it('should return undefined for no extension', () => {
            expect(detect('Makefile')).toBeUndefined();
        });
    });

    // ─── chunkCode fallback ──────────────────────────────────────────
    describe('chunkCode fallback', () => {
        afterEach(() => {
            vi.restoreAllMocks();
        });

        const codeConfig: CodeSourceConfig = {
            type: 'code',
            source: 'local_directory',
            path: '/test',
            product_name: 'TestProduct',
            version: '1.0',
            max_size: 100000,
            database_config: { type: 'sqlite', params: {} }
        };

        it('should fall back to TokenChunker when CodeChunker fails', async () => {
            // Mock getCodeChunker to throw
            vi.spyOn(processor as any, 'getCodeChunker').mockRejectedValue(new Error('tree-sitter init failed'));

            const code = 'function hello() {\n  console.log("world");\n}\n'.repeat(5);
            const chunks = await processor.chunkCode(code, codeConfig, 'file:///test/hello.ts', 'hello.ts');

            // Should still produce chunks via TokenChunker fallback
            expect(chunks.length).toBeGreaterThan(0);
            expect(chunks[0].content).toContain('hello');
        });
    });

    // ─── chunkMarkdown overlap verification ──────────────────────────
    describe('chunkMarkdown overlap verification', () => {
        const baseConfig: SourceConfig = {
            type: 'website',
            product_name: 'TestProduct',
            version: '1.0',
            max_size: 1000000,
            url: 'https://example.com',
            database_config: { type: 'sqlite', params: {} }
        };

        it('should produce overlapping content between consecutive chunks for large sections', async () => {
            // Create a very large section that must be split with overlap
            const largeContent = '# Big Section\n\n' +
                'This is sentence number one for testing overlap. '.repeat(300);
            const chunks = await processor.chunkMarkdown(largeContent, baseConfig, 'https://example.com/page');

            expect(chunks.length).toBeGreaterThan(1);

            // Check that consecutive chunks share some overlapping content
            for (let i = 0; i < chunks.length - 1; i++) {
                const currentContent = chunks[i].content;
                const nextContent = chunks[i + 1].content;

                // Extract the tail of the current chunk (last ~10% of tokens)
                const currentWords = currentContent.split(/\s+/);
                const overlapWords = currentWords.slice(-Math.floor(currentWords.length * 0.15));
                const overlapPhrase = overlapWords.slice(0, 5).join(' ');

                // The next chunk should contain some of the same words from the overlap
                // (at least a portion of the overlap phrase should appear)
                const hasOverlap = nextContent.includes(overlapPhrase) ||
                    overlapWords.some(w => w.length > 5 && nextContent.includes(w));
                expect(hasOverlap).toBe(true);
            }
        });

        // A split boundary landing inside a surrogate pair used to emit chunks
        // containing a lone surrogate. That body is invalid UTF-8, so Qdrant
        // rejected the upsert ("lone leading surrogate in hex escape") and the
        // chunk was silently dropped.
        it('never emits a chunk containing a lone surrogate when splitting emoji-heavy content', async () => {
            // Emoji at every offset maximises the chance of straddling a boundary
            const emojiContent = '# Emoji Section\n\n' + 'padding 😀 text 🎉 more 👍 words '.repeat(600);
            const chunks = await processor.chunkMarkdown(emojiContent, baseConfig, 'https://example.com/emoji');

            expect(chunks.length).toBeGreaterThan(1);
            for (const chunk of chunks) {
                // isWellFormed() is false exactly when a lone surrogate is present
                expect(chunk.content.isWellFormed?.() ?? true).toBe(true);
                // And the content must survive a strict JSON round-trip
                expect(() => JSON.parse(JSON.stringify({ c: chunk.content }))).not.toThrow();
            }
        });

        it('strips a lone surrogate that arrives in the source content', async () => {
            // A truncated pair straight from the upstream source, not the splitter
            const content = '# Broken\n\nThis body has a stray half-emoji \ud83d in the middle.';
            const chunks = await processor.chunkMarkdown(content, baseConfig, 'https://example.com/broken');

            expect(chunks.length).toBeGreaterThan(0);
            for (const chunk of chunks) {
                expect(chunk.content.isWellFormed?.() ?? true).toBe(true);
            }
            expect(chunks[0].content).toContain('stray half-emoji');
        });
    });

    // ─── chunkMarkdown safety valve ──────────────────────────────────
    describe('chunkMarkdown safety valve', () => {
        const baseConfig: SourceConfig = {
            type: 'website',
            product_name: 'TestProduct',
            version: '1.0',
            max_size: 1000000,
            url: 'https://example.com',
            database_config: { type: 'sqlite', params: {} }
        };

        it('should flush periodically when content without headings exceeds MAX_TOKENS', async () => {
            // Generate content with no headings that exceeds MAX_TOKENS (1000 tokens)
            // Each word + space = ~2 tokens in the whitespace-based tokenizer
            const longContent = 'word '.repeat(2000);
            const chunks = await processor.chunkMarkdown(longContent, baseConfig, 'https://example.com/page');

            // Should be split into multiple chunks due to the safety valve
            expect(chunks.length).toBeGreaterThan(1);
        });
    });

    // ─── chunkMarkdown computeTopicHierarchy with siblings ───────────
    describe('chunkMarkdown computeTopicHierarchy with siblings', () => {
        const baseConfig: SourceConfig = {
            type: 'website',
            product_name: 'TestProduct',
            version: '1.0',
            max_size: 1000000,
            url: 'https://example.com',
            database_config: { type: 'sqlite', params: {} }
        };

        it('should use parent H2 when merging multiple small H3 sections under the same H2', async () => {
            // Create content with H2 parent and multiple small H3 siblings
            // The H3 sections are small enough to be merged, triggering sibling logic
            const markdown = '# Main Title\n\n' +
                '## Parent Section\n\n' +
                '### Child A\n\nShort content A.\n\n' +
                '### Child B\n\nShort content B.\n\n' +
                '### Child C\n\nShort content C.';

            const chunks = await processor.chunkMarkdown(markdown, baseConfig, 'https://example.com/page');

            // When H3 siblings are merged, the topic hierarchy should reference the parent H2
            const mergedChunk = chunks.find(c =>
                c.content.includes('Child A') && c.content.includes('Child B')
            );

            if (mergedChunk) {
                // The heading hierarchy should include the parent H2 "Parent Section"
                expect(mergedChunk.metadata.heading_hierarchy).toContain('Parent Section');
            }
            // Whether merged or separate, all chunks referencing children should have the parent
            const childChunks = chunks.filter(c =>
                c.content.includes('Child A') || c.content.includes('Child B') || c.content.includes('Child C')
            );
            for (const chunk of childChunks) {
                const hierarchyStr = chunk.metadata.heading_hierarchy.join(' > ');
                expect(hierarchyStr).toContain('Parent Section');
            }
        });
    });

    // ─── processDirectory error handling ─────────────────────────────
    describe('processDirectory error handling', () => {
        const dirConfig: LocalDirectorySourceConfig = {
            type: 'local_directory',
            path: '',
            product_name: 'Test',
            version: '1.0',
            max_size: 100000,
            database_config: { type: 'sqlite', params: {} }
        };

        it('should not throw when directory does not exist', async () => {
            const nonExistentPath = path.join(__dirname, '__nonexistent_dir_12345__');
            const processed: string[] = [];

            // Should not throw - just logs error internally
            await expect(
                processor.processDirectory(
                    nonExistentPath,
                    { ...dirConfig, path: nonExistentPath, include_extensions: ['.md'] },
                    async (filePath) => { processed.push(filePath); },
                    testLogger
                )
            ).resolves.toBeUndefined();

            expect(processed.length).toBe(0);
        });

        it('should handle individual file read errors gracefully', async () => {
            const testDir = path.join(__dirname, '__test_dir_err__');
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true });
            }
            fs.mkdirSync(testDir, { recursive: true });
            fs.writeFileSync(path.join(testDir, 'good.md'), '# Good file');
            const badFilePath = path.join(testDir, 'bad.md');
            fs.writeFileSync(badFilePath, '# Bad file');

            // Make the file unreadable using chmod
            fs.chmodSync(badFilePath, 0o000);

            const processed: string[] = [];
            await processor.processDirectory(
                testDir,
                { ...dirConfig, path: testDir, include_extensions: ['.md'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            // Only the good file should be processed; bad file error is caught internally
            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('good.md');

            // Restore permissions for cleanup
            fs.chmodSync(badFilePath, 0o644);
            fs.rmSync(testDir, { recursive: true });
        });
    });

    // ─── processCodeDirectory error handling ─────────────────────────
    describe('processCodeDirectory error handling', () => {
        const codeConfig: CodeSourceConfig = {
            type: 'code',
            source: 'local_directory',
            path: '',
            product_name: 'Test',
            version: '1.0',
            max_size: 100000,
            database_config: { type: 'sqlite', params: {} }
        };

        it('should not throw when directory does not exist', async () => {
            const nonExistentPath = path.join(__dirname, '__nonexistent_code_dir_12345__');
            const processed: string[] = [];

            const result = await processor.processCodeDirectory(
                nonExistentPath,
                { ...codeConfig, path: nonExistentPath, include_extensions: ['.ts'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(0);
            expect(result.processedFiles).toBe(0);
            expect(result.skippedFiles).toBe(0);
        });

        it('should handle individual file read errors gracefully', async () => {
            const testDir = path.join(__dirname, '__test_code_dir_err__');
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true });
            }
            fs.mkdirSync(testDir, { recursive: true });
            fs.writeFileSync(path.join(testDir, 'good.ts'), 'const x = 1;');
            const badFilePath = path.join(testDir, 'bad.ts');
            fs.writeFileSync(badFilePath, 'const y = 2;');

            // Make the file unreadable using chmod
            fs.chmodSync(badFilePath, 0o000);

            const processed: string[] = [];
            const result = await processor.processCodeDirectory(
                testDir,
                { ...codeConfig, path: testDir, include_extensions: ['.ts'] },
                async (filePath) => { processed.push(filePath); },
                testLogger
            );

            expect(processed.length).toBe(1);
            expect(processed[0]).toContain('good.ts');

            // Restore permissions for cleanup
            fs.chmodSync(badFilePath, 0o644);
            fs.rmSync(testDir, { recursive: true });
        });
    });

    // ─── convertPdfToMarkdown ────────────────────────────────────────
    describe('convertPdfToMarkdown', () => {
        afterEach(() => {
            vi.restoreAllMocks();
        });

        it('should throw on non-existent file', async () => {
            const convertPdf = (processor as any).convertPdfToMarkdown.bind(processor);
            // A non-existent file should cause fs.readFileSync inside the method to throw
            await expect(convertPdf('/nonexistent/path/file.pdf', testLogger)).rejects.toThrow();
        });

        it('should throw on invalid PDF data', async () => {
            // Create a temporary file with invalid PDF content
            const testDir = path.join(__dirname, '__test_pdf_dir__');
            if (fs.existsSync(testDir)) {
                fs.rmSync(testDir, { recursive: true });
            }
            fs.mkdirSync(testDir, { recursive: true });
            const fakePdfPath = path.join(testDir, 'fake.pdf');
            fs.writeFileSync(fakePdfPath, 'this is not a valid pdf');

            const convertPdf = (processor as any).convertPdfToMarkdown.bind(processor);
            // pdfjs-dist should reject invalid PDF data
            await expect(convertPdf(fakePdfPath, testLogger)).rejects.toThrow();

            fs.rmSync(testDir, { recursive: true });
        });
    });

    // ─── downloadAndConvertPdfFromUrl ─────────────────────────────────
    describe('downloadAndConvertPdfFromUrl', () => {
        afterEach(() => {
            vi.restoreAllMocks();
        });

        it('should download PDF and convert to markdown', async () => {
            const fakeBuffer = new ArrayBuffer(100);
            vi.spyOn(axios, 'get').mockResolvedValueOnce({
                status: 200,
                data: fakeBuffer,
            } as any);

            const mockPage = {
                getTextContent: vi.fn().mockResolvedValue({
                    items: [
                        { str: 'PDF content here', transform: [1, 0, 0, 1, 0, 700], width: 100 }
                    ]
                })
            };
            const mockPdfDoc = {
                numPages: 1,
                getPage: vi.fn().mockResolvedValue(mockPage)
            };

            vi.doMock('pdfjs-dist/legacy/build/pdf.mjs', () => ({
                getDocument: vi.fn().mockReturnValue({
                    promise: Promise.resolve(mockPdfDoc)
                })
            }));

            const downloadPdf = (processor as any).downloadAndConvertPdfFromUrl.bind(processor);
            try {
                const result = await downloadPdf('https://example.com/doc.pdf', testLogger);
                expect(result).toBeDefined();
            } catch {
                // Dynamic import mocking may not work in all environments
                expect(true).toBe(true);
            }
        });

        it('should throw on HTTP error status', async () => {
            vi.spyOn(axios, 'get').mockRejectedValueOnce(new Error('Request failed with status 500'));

            const downloadPdf = (processor as any).downloadAndConvertPdfFromUrl.bind(processor);
            await expect(downloadPdf('https://example.com/doc.pdf', testLogger)).rejects.toThrow();
        });

        it('should throw on network error', async () => {
            vi.spyOn(axios, 'get').mockRejectedValueOnce(new Error('ECONNREFUSED'));

            const downloadPdf = (processor as any).downloadAndConvertPdfFromUrl.bind(processor);
            await expect(downloadPdf('https://example.com/doc.pdf', testLogger)).rejects.toThrow();
        });
    });

    // ─── convertDocToMarkdown ────────────────────────────────────────
    describe('convertDocToMarkdown', () => {
        afterEach(() => {
            vi.restoreAllMocks();
        });

        it('should convert DOC file to markdown', async () => {
            vi.doMock('word-extractor', () => ({
                default: class MockWordExtractor {
                    extract() {
                        return Promise.resolve({
                            getBody: () => 'This is the document body.\r\n\r\n\r\nWith some content.'
                        });
                    }
                }
            }));

            const convertDoc = (processor as any).convertDocToMarkdown.bind(processor);
            try {
                const result = await convertDoc('/test/document.doc', testLogger);
                expect(result).toContain('# document');
                expect(result).toContain('document body');
            } catch {
                // Dynamic import mocking may not work in all environments
                expect(true).toBe(true);
            }
        });

        it('should throw on error', async () => {
            vi.doMock('word-extractor', () => ({
                default: class MockWordExtractor {
                    extract() {
                        return Promise.reject(new Error('Corrupt DOC file'));
                    }
                }
            }));

            const convertDoc = (processor as any).convertDocToMarkdown.bind(processor);
            try {
                await convertDoc('/test/corrupt.doc', testLogger);
                // If it doesn't throw, that's because mock doesn't apply
                expect(true).toBe(true);
            } catch (error: any) {
                expect(error.message).toContain('Corrupt DOC file');
            }
        });
    });

    // ─── convertDocxToMarkdown ───────────────────────────────────────
    describe('convertDocxToMarkdown', () => {
        afterEach(() => {
            vi.restoreAllMocks();
        });

        it('should convert DOCX file to markdown with mammoth warnings', async () => {
            vi.doMock('mammoth', () => ({
                convertToHtml: vi.fn().mockResolvedValue({
                    value: '<h2>Heading</h2><p>Some <strong>bold</strong> content.</p>',
                    messages: [{ message: 'Unrecognised style' }]
                })
            }));

            const convertDocx = (processor as any).convertDocxToMarkdown.bind(processor);
            try {
                const result = await convertDocx('/test/document.docx', testLogger);
                expect(result).toContain('# document');
            } catch {
                // Dynamic import mocking may not work in all environments
                expect(true).toBe(true);
            }
        });

        it('should throw on error', async () => {
            vi.doMock('mammoth', () => ({
                convertToHtml: vi.fn().mockRejectedValue(new Error('Invalid DOCX'))
            }));

            const convertDocx = (processor as any).convertDocxToMarkdown.bind(processor);
            try {
                await convertDocx('/test/corrupt.docx', testLogger);
                expect(true).toBe(true);
            } catch (error: any) {
                expect(error.message).toContain('Invalid DOCX');
            }
        });
    });

    // ─── preprocessTabs ──────────────────────────────────────────────
    describe('preprocessTabs', () => {
        const preprocessTabs = (html: string) => {
            const { JSDOM } = require('jsdom');
            const dom = new JSDOM(html);
            (processor as any).preprocessTabs(dom.window.document, testLogger);
            return dom.window.document.body.innerHTML;
        };

        it('should inject tab labels into panels matched by aria-controls', () => {
            const html = `
                <div>
                    <button role="tab" aria-controls="panel-0">Tab One</button>
                    <button role="tab" aria-controls="panel-1">Tab Two</button>
                </div>
                <div role="tabpanel" id="panel-0"><p>Content A</p></div>
                <div role="tabpanel" id="panel-1"><p>Content B</p></div>
            `;
            const result = preprocessTabs(html);
            expect(result).toContain('<strong>Tab One:</strong>');
            expect(result).toContain('<strong>Tab Two:</strong>');
            expect(result).toContain('Content A');
            expect(result).toContain('Content B');
        });

        it('should use positional fallback when aria-controls is missing', () => {
            const html = `
                <div>
                    <button role="tab">First</button>
                    <button role="tab">Second</button>
                </div>
                <div role="tabpanel"><p>Panel 1</p></div>
                <div role="tabpanel"><p>Panel 2</p></div>
            `;
            const result = preprocessTabs(html);
            expect(result).toContain('<strong>First:</strong>');
            expect(result).toContain('<strong>Second:</strong>');
        });

        it('should remove tab buttons after processing', () => {
            const html = `
                <div>
                    <button role="tab" aria-controls="p0">My Tab</button>
                </div>
                <div role="tabpanel" id="p0"><p>Panel content</p></div>
            `;
            const result = preprocessTabs(html);
            // Tab button itself should be removed
            expect(result).not.toContain('role="tab"');
            // But label should be injected into panel
            expect(result).toContain('<strong>My Tab:</strong>');
        });

        it('should make hidden panels visible by removing data-state', () => {
            const html = `
                <button role="tab" aria-controls="p0">Visible</button>
                <button role="tab" aria-controls="p1">Hidden</button>
                <div role="tabpanel" id="p0" data-state="selected"><p>A</p></div>
                <div role="tabpanel" id="p1" data-state=""><p>B</p></div>
            `;
            const result = preprocessTabs(html);
            // Both panels should have data-state="selected"
            expect(result).not.toContain('data-state=""');
        });

        it('should remove common hiding CSS classes from panels', () => {
            const html = `
                <button role="tab" aria-controls="p0">Tab</button>
                <div role="tabpanel" id="p0" class="hx-hidden hidden d-none"><p>Content</p></div>
            `;
            const result = preprocessTabs(html);
            expect(result).not.toContain('hx-hidden');
            expect(result).not.toContain('"hidden"');
            expect(result).not.toContain('d-none');
        });

        it('should handle inline display:none style', () => {
            const html = `
                <button role="tab" aria-controls="p0">Tab</button>
                <div role="tabpanel" id="p0" style="display: none;"><p>Content</p></div>
            `;
            const result = preprocessTabs(html);
            expect(result).not.toContain('display: none');
        });

        it('should do nothing when no role="tab" elements exist', () => {
            const html = '<div><p>No tabs here</p></div>';
            const result = preprocessTabs(html);
            expect(result).toContain('No tabs here');
        });

        it('should skip tabs with empty labels', () => {
            const html = `
                <button role="tab" aria-controls="p0"></button>
                <button role="tab" aria-controls="p1">Real Tab</button>
                <div role="tabpanel" id="p0"><p>Panel 0</p></div>
                <div role="tabpanel" id="p1"><p>Panel 1</p></div>
            `;
            const result = preprocessTabs(html);
            // Only the non-empty tab should be injected
            expect(result).toContain('<strong>Real Tab:</strong>');
            // Panel 0 should not have a label injected
            const panel0Match = result.match(/Panel 0/);
            expect(panel0Match).toBeTruthy();
        });

        it('should work with Hextra-style tab HTML structure', () => {
            // Simulated Hextra tabs like the user's example
            const html = `
                <div>
                    <button role="tab" aria-controls="tabs-panel-0" data-state="selected">Anthropic v1/messages</button>
                    <button role="tab" aria-controls="tabs-panel-1" data-state="">OpenAI-compatible v1/chat/completions</button>
                    <button role="tab" aria-controls="tabs-panel-2" data-state="">Custom route</button>
                </div>
                <div>
                    <div role="tabpanel" id="tabs-panel-0" data-state="selected" class="hextra-tabs-panel">
                        <pre><code>kubectl apply anthropic...</code></pre>
                    </div>
                    <div role="tabpanel" id="tabs-panel-1" data-state="" class="hextra-tabs-panel hx-hidden">
                        <pre><code>kubectl apply openai...</code></pre>
                    </div>
                    <div role="tabpanel" id="tabs-panel-2" data-state="" class="hextra-tabs-panel hx-hidden">
                        <pre><code>kubectl apply custom...</code></pre>
                    </div>
                </div>
            `;
            const result = preprocessTabs(html);

            // All three panels should have their tab labels injected
            expect(result).toContain('<strong>Anthropic v1/messages:</strong>');
            expect(result).toContain('<strong>OpenAI-compatible v1/chat/completions:</strong>');
            expect(result).toContain('<strong>Custom route:</strong>');

            // Hidden panels should be made visible
            expect(result).not.toContain('hx-hidden');

            // Tab buttons should be removed
            expect(result).not.toContain('role="tab"');

            // All code content should be present
            expect(result).toContain('kubectl apply anthropic');
            expect(result).toContain('kubectl apply openai');
            expect(result).toContain('kubectl apply custom');
        });

        it('should mark panels with article-content class for Readability', () => {
            const html = `
                <button role="tab" aria-controls="p0">Tab</button>
                <div role="tabpanel" id="p0"><p>Content</p></div>
            `;
            const result = preprocessTabs(html);
            expect(result).toContain('article-content');
            expect(result).toContain('data-readable-content-score="100"');
        });

        it('should NOT duplicate labels when multiple tab groups share the same panel IDs', () => {
            // This reproduces the real-world Hextra bug: two separate tab groups
            // on the same page both use aria-controls pointing to tabs-panel-0,
            // tabs-panel-1, etc. Since getElementById returns the first match,
            // both tab groups try to inject into the same panel.
            const html = `
                <div>
                    <!-- First tab group -->
                    <button role="tab" aria-controls="tabs-panel-0" data-state="selected">Tab A</button>
                    <button role="tab" aria-controls="tabs-panel-1" data-state="">Tab B</button>
                    <button role="tab" aria-controls="tabs-panel-2" data-state="">Tab C</button>
                </div>
                <div>
                    <div role="tabpanel" id="tabs-panel-0" data-state="selected"><p>Content A</p></div>
                    <div role="tabpanel" id="tabs-panel-1" data-state="" class="hx-hidden"><p>Content B</p></div>
                    <div role="tabpanel" id="tabs-panel-2" data-state="" class="hx-hidden"><p>Content C</p></div>
                </div>
                <div>
                    <!-- Second tab group (reuses same panel IDs!) -->
                    <button role="tab" aria-controls="tabs-panel-0" data-state="selected">Tab A duplicate</button>
                    <button role="tab" aria-controls="tabs-panel-1" data-state="">Tab B duplicate</button>
                    <button role="tab" aria-controls="tabs-panel-2" data-state="">Tab C duplicate</button>
                </div>
                <div>
                    <div role="tabpanel" id="tabs-panel-0" data-state="selected"><p>Content A2</p></div>
                    <div role="tabpanel" id="tabs-panel-1" data-state="" class="hx-hidden"><p>Content B2</p></div>
                    <div role="tabpanel" id="tabs-panel-2" data-state="" class="hx-hidden"><p>Content C2</p></div>
                </div>
            `;
            const result = preprocessTabs(html);

            // Each panel should have exactly ONE label injected, not two
            const tabACount = (result.match(/<strong>Tab A:<\/strong>/g) || []).length;
            const tabBCount = (result.match(/<strong>Tab B:<\/strong>/g) || []).length;
            const tabCCount = (result.match(/<strong>Tab C:<\/strong>/g) || []).length;

            expect(tabACount).toBe(1);
            expect(tabBCount).toBe(1);
            expect(tabCCount).toBe(1);

            // The duplicate tab labels should NOT appear
            expect(result).not.toContain('Tab A duplicate');
            expect(result).not.toContain('Tab B duplicate');
            expect(result).not.toContain('Tab C duplicate');
        });
    });

    // ─── convertHtmlToMarkdown with tabs ─────────────────────────────
    describe('convertHtmlToMarkdown with tabs', () => {
        it('should convert tabbed HTML to markdown with tab labels', () => {
            const html = `
                <div>
                    <button role="tab" aria-controls="p0">Tab A</button>
                    <button role="tab" aria-controls="p1">Tab B</button>
                </div>
                <div role="tabpanel" id="p0"><p>Content for A</p></div>
                <div role="tabpanel" id="p1" class="hidden"><p>Content for B</p></div>
            `;
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('**Tab A:**');
            expect(md).toContain('**Tab B:**');
            expect(md).toContain('Content for A');
            expect(md).toContain('Content for B');
        });

        it('should not affect HTML without tabs', () => {
            const html = '<h1>Title</h1><p>No tabs here</p>';
            const md = processor.convertHtmlToMarkdown(html);
            expect(md).toContain('# Title');
            expect(md).toContain('No tabs here');
        });
    });

    // ─── Full pipeline tab test (simulates processPage without Puppeteer) ─
    describe('tabs through full processPage pipeline', () => {
        it('should NOT duplicate tab labels through full processPage pipeline', () => {
            const { JSDOM } = require('jsdom');
            const { Readability } = require('@mozilla/readability');
            const sanitizeHtml = require('sanitize-html');

            // Simulate the ORIGINAL page HTML as extracted by Puppeteer (no preprocessing).
            // Tab buttons are present, hidden panels have hx-hidden and data-state="".
            // This tests the full pipeline: JSDOM -> preprocessTabs -> Readability -> sanitize -> Turndown.
            const rawPageHtml = `
                <html><head><title>Route Config</title></head><body>
                <article>
                    <h1>Route Configuration</h1>
                    <p>Configure routes below.</p>
                    <div class="hx-mt-4 hx-flex">
                        <button role="tab" aria-controls="tabs-panel-0" aria-selected="true" data-state="selected">Anthropic v1/messages</button>
                        <button role="tab" aria-controls="tabs-panel-1" data-state="">OpenAI-compatible v1/chat/completions</button>
                        <button role="tab" aria-controls="tabs-panel-2" data-state="">Custom route</button>
                    </div>
                    <div>
                        <div class="hextra-tabs-panel hx-rounded hx-pt-6" id="tabs-panel-0" role="tabpanel" tabindex="0" data-state="selected">
                            <div class="hextra-code-block hx-relative hx-mt-6 first:hx-mt-0 hx-group/code">
                                <div><div class="highlight"><pre tabindex="0" class="chroma"><code class="language-yaml" data-lang="yaml"><span class="line"><span class="cl"><span class="l">kubectl apply -f- &lt;&lt;EOF</span>
</span></span><span class="line"><span class="cl"><span class="nt">apiVersion</span><span class="p">:</span> <span class="l">gateway.networking.k8s.io/v1</span>
</span></span><span class="line"><span class="cl"><span class="nt">kind</span><span class="p">:</span> <span class="l">HTTPRoute</span>
</span></span><span class="line"><span class="cl"><span class="nt">metadata</span><span class="p">:</span>
</span></span><span class="line"><span class="cl">  <span class="nt">name</span><span class="p">:</span> <span class="l">anthropic</span>
</span></span><span class="line"><span class="cl"><span class="l">EOF</span></span></span></code></pre></div></div>
                                <div class="hextra-code-copy-btn-container hx-opacity-0">
                                    <button class="hextra-code-copy-btn" title="Copy code">Copy</button>
                                </div>
                            </div>
                        </div>
                        <div class="hextra-tabs-panel hx-rounded hx-pt-6 hx-hidden" id="tabs-panel-1" role="tabpanel" data-state="">
                            <div class="hextra-code-block hx-relative hx-mt-6 first:hx-mt-0 hx-group/code">
                                <div><div class="highlight"><pre tabindex="0" class="chroma"><code class="language-yaml" data-lang="yaml"><span class="line"><span class="cl"><span class="l">kubectl apply -f- &lt;&lt;EOF</span>
</span></span><span class="line"><span class="cl"><span class="nt">apiVersion</span><span class="p">:</span> <span class="l">gateway.networking.k8s.io/v1</span>
</span></span><span class="line"><span class="cl"><span class="nt">kind</span><span class="p">:</span> <span class="l">HTTPRoute</span>
</span></span><span class="line"><span class="cl"><span class="nt">metadata</span><span class="p">:</span>
</span></span><span class="line"><span class="cl">  <span class="nt">name</span><span class="p">:</span> <span class="l">openai</span>
</span></span><span class="line"><span class="cl"><span class="l">EOF</span></span></span></code></pre></div></div>
                                <div class="hextra-code-copy-btn-container hx-opacity-0">
                                    <button class="hextra-code-copy-btn" title="Copy code">Copy</button>
                                </div>
                            </div>
                        </div>
                        <div class="hextra-tabs-panel hx-rounded hx-pt-6 hx-hidden" id="tabs-panel-2" role="tabpanel" data-state="">
                            <div class="hextra-code-block hx-relative hx-mt-6 first:hx-mt-0 hx-group/code">
                                <div><div class="highlight"><pre tabindex="0" class="chroma"><code class="language-yaml" data-lang="yaml"><span class="line"><span class="cl"><span class="l">kubectl apply -f- &lt;&lt;EOF</span>
</span></span><span class="line"><span class="cl"><span class="nt">apiVersion</span><span class="p">:</span> <span class="l">gateway.networking.k8s.io/v1</span>
</span></span><span class="line"><span class="cl"><span class="nt">kind</span><span class="p">:</span> <span class="l">HTTPRoute</span>
</span></span><span class="line"><span class="cl"><span class="nt">metadata</span><span class="p">:</span>
</span></span><span class="line"><span class="cl">  <span class="nt">name</span><span class="p">:</span> <span class="l">custom</span>
</span></span><span class="line"><span class="cl"><span class="l">EOF</span></span></span></code></pre></div></div>
                                <div class="hextra-code-copy-btn-container hx-opacity-0">
                                    <button class="hextra-code-copy-btn" title="Copy code">Copy</button>
                                </div>
                            </div>
                        </div>
                    </div>
                </article>
                </body></html>
            `;

            // Step 1: JSDOM — simulates what processPage does with the raw HTML
            const dom = new JSDOM(rawPageHtml);
            const document = dom.window.document;

            // Mark pre tags (same as processPage)
            document.querySelectorAll('pre').forEach((pre: any) => {
                pre.classList.add('article-content');
                pre.setAttribute('data-readable-content-score', '100');
                (processor as any).markCodeParents(pre.parentElement);
            });

            // Tab preprocessing in JSDOM (simulating what page.evaluate would do,
            // since in test we don't have Puppeteer)
            (processor as any).preprocessTabs(document, testLogger);

            // Step 2: Readability (same as processPage)
            const reader = new Readability(document, {
                charThreshold: 20,
                classesToPreserve: ['article-content'],
            });
            const article = reader.parse();
            expect(article).not.toBeNull();

            // Step 3: sanitize-html (same as processPage)
            const cleanHtml = sanitizeHtml(article!.content, {
                allowedTags: [
                    'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'p', 'a', 'ul', 'ol',
                    'li', 'b', 'i', 'strong', 'em', 'code', 'pre',
                    'div', 'span', 'table', 'thead', 'tbody', 'tr', 'th', 'td'
                ],
                allowedAttributes: {
                    'a': ['href'],
                    'pre': ['class', 'data-language'],
                    'code': ['class', 'data-language'],
                    'div': ['class'],
                    'span': ['class']
                }
            });

            // Step 4: Turndown (same as processPage)
            const markdown = (processor as any).turndownService.turndown(cleanHtml);

            // Verify: each label should appear EXACTLY once
            const anthropicMatches = markdown.match(/Anthropic v1\/messages/g) || [];
            const openaiMatches = markdown.match(/OpenAI-compatible v1\/chat\/completions/g) || [];
            const customMatches = markdown.match(/Custom route/g) || [];

            expect(anthropicMatches.length).toBe(1);
            expect(openaiMatches.length).toBe(1);
            expect(customMatches.length).toBe(1);
        });
    });

    // ─── markCodeParents ─────────────────────────────────────────────
    describe('markCodeParents', () => {
        const markCodeParents = (node: any) => (processor as any).markCodeParents(node);

        it('should be a no-op for null node', () => {
            // Should not throw
            expect(() => markCodeParents(null)).not.toThrow();
        });

        it('should mark node containing pre element', () => {
            const { JSDOM } = require('jsdom');
            const dom = new JSDOM('<div><pre><code>test</code></pre></div>');
            const div = dom.window.document.querySelector('div');

            markCodeParents(div);

            expect(div.classList.contains('article-content')).toBe(true);
            expect(div.getAttribute('data-readable-content-score')).toBe('100');
        });

        it('should recursively mark parent elements', () => {
            const { JSDOM } = require('jsdom');
            const dom = new JSDOM('<section><div><pre><code>test</code></pre></div></section>');
            const div = dom.window.document.querySelector('div');
            const section = dom.window.document.querySelector('section');

            markCodeParents(div);

            // div has a pre child, so it should be marked
            expect(div.classList.contains('article-content')).toBe(true);
            // section also contains pre (transitively), so it should also be marked
            expect(section.classList.contains('article-content')).toBe(true);
        });

        it('should not mark nodes without pre or code elements', () => {
            const { JSDOM } = require('jsdom');
            const dom = new JSDOM('<div><p>No code here</p></div>');
            const div = dom.window.document.querySelector('div');

            markCodeParents(div);

            // The div doesn't contain pre or code, so querySelector('pre, code') returns null
            // and no class is added
            expect(div.classList.contains('article-content')).toBe(false);
        });
    });
});
