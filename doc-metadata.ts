import * as yaml from 'js-yaml';
import { DocFields, DocumentChunk, FrontMatterDateKeys, MessageMark, StoredChunk } from './types';
import { Utils } from './utils';

/**
 * Every document metadata field, in the order the README documents them. This
 * list drives the Qdrant payload, the SQLite companion table and the change
 * detection, so a new field needs an entry here and in DocFields only.
 */
export const DOC_FIELD_NAMES = [
    'doc_title',
    'doc_kind',
    'doc_state',
    'doc_state_reason',
    'doc_created_at',
    'doc_updated_at',
    'doc_last_activity_at',
    'doc_closed_at',
    'content_updated_at',
] as const satisfies ReadonlyArray<keyof DocFields>;

/** The known document fields of a payload, row or chunk; everything else, and every empty value, is dropped. */
export function pickDocFields(source: Record<string, any> | undefined | null): DocFields {
    const fields: Record<string, string> = {};
    for (const name of DOC_FIELD_NAMES) {
        const value = source?.[name];
        if (typeof value === 'string' && value !== '') fields[name] = value;
    }
    return fields as DocFields;
}

/** Sets the fields on every chunk of a document. Unknown values are left out, never written as empty. */
export function setDocFields(chunks: DocumentChunk[], fields: DocFields): void {
    const known = pickDocFields({ ...fields, doc_title: cleanTitle(fields.doc_title) });
    for (const chunk of chunks) Object.assign(chunk.metadata, known);
}

/**
 * Adds the times of a document that has no messages (a page, a file, an
 * article): all of its text is as old as its last change. The later of the two
 * dates counts, because a page can be edited before it is published.
 */
export function withDocumentTime(fields: DocFields): DocFields {
    const time = latest(fields.doc_created_at, fields.doc_updated_at);
    return { ...fields, doc_last_activity_at: time, content_updated_at: time };
}

/** The latest of the given times. They all come from toIsoUtc, so they sort as text. */
export function latest(...times: Array<string | undefined>): string | undefined {
    return times.reduce((max, time) => (time !== undefined && (max === undefined || time > max) ? time : max), undefined);
}

function cleanTitle(title: unknown): string | undefined {
    if (typeof title !== 'string') return undefined;
    // An unpaired surrogate makes the store's JSON body invalid
    return Utils.stripLoneSurrogates(title).replace(/\s+/g, ' ').trim();
}

const DAY_MS = 24 * 60 * 60 * 1000;
const EARLIEST_PLAUSIBLE_MS = Date.UTC(1990, 0, 1);

const ISO_DATE = /^(\d{4})-(\d{2})-(\d{2})(?:[Tt ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?\s*(?:([Zz])|([+-])(\d{2}):?(\d{2}))?)?$/;

/**
 * An ISO 8601 date or date-time as UTC with milliseconds, or undefined.
 * A date alone means midnight UTC, and a time without a zone is read as UTC.
 * Anything else ("March 3", a template placeholder, 2026-02-30, year 1) is
 * refused, because Date.parse would turn some of it into a wrong date.
 */
export function toIsoUtc(value: unknown): string | undefined {
    if (typeof value !== 'string') return undefined;
    const match = ISO_DATE.exec(value.trim());
    if (!match) return undefined;
    const [year, month, day, hour, minute, second] = match.slice(1, 7).map((part) => Number(part ?? 0));
    if (hour > 23 || minute > 59 || second > 60) return undefined;
    const midnight = new Date(Date.UTC(year, month - 1, day));
    if (midnight.getUTCMonth() !== month - 1 || midnight.getUTCDate() !== day) return undefined;
    const millis = match[7] ? Number(match[7].slice(0, 3).padEnd(3, '0')) : 0;
    const offsetMinutes = match[9] ? (match[9] === '-' ? -1 : 1) * (Number(match[10]) * 60 + Number(match[11])) : 0;
    const time = Date.UTC(year, month - 1, day, hour, minute, second, millis) - offsetMinutes * 60 * 1000;
    if (time < EARLIEST_PLAUSIBLE_MS || time > Date.now() + DAY_MS) return undefined;
    return new Date(time).toISOString();
}

/**
 * Markdown built message by message. It records the line on which each message
 * starts, so the chunker can tell which messages a chunk holds without reading
 * dates back out of text that anyone can write.
 */
export class MessageText {
    text = '';
    readonly marks: MessageMark[] = [];
    private line = 0;

    append(text: string): this {
        this.text += text;
        for (let i = text.indexOf('\n'); i !== -1; i = text.indexOf('\n', i + 1)) this.line++;
        return this;
    }

    /** The text from here on (a line start) was written at `time`; undefined for text of no message, or of an unknown time. */
    startMessage(time: string | undefined): this {
        this.marks.push({ line: this.line, at: time });
        return this;
    }

    /** The time of the last message, for doc_last_activity_at. */
    lastMessageAt(): string | undefined {
        return latest(...this.marks.map((mark) => mark.at));
    }
}

// ─── Files ──────────────────────────────────────────────────────────────────

/** Front matter keys read by default. Case, `_` and `-` do not matter; a dot steps into a nested value. */
export const DEFAULT_FRONT_MATTER_DATE_KEYS: Required<FrontMatterDateKeys> = {
    created: ['created', 'createdAt', 'date.created', 'published', 'publishedAt', 'publishDate', 'pubDate', 'date'],
    updated: ['updated', 'updatedAt', 'updatedDate', 'lastUpdated', 'last_update.date', 'date.updated', 'lastmod', 'modified', 'lastModified', 'lastModifiedAt'],
};

const FRONT_MATTER = /^\uFEFF?---[ \t]*\r?\n([\s\S]*?)\r?\n(?:---|\.\.\.)[ \t]*(?:\r?\n|$)/;

const normalizeKey = (key: string): string => key.toLowerCase().replace(/[_-]/g, '');

function lookUp(data: unknown, path: string): unknown {
    let value = data;
    for (const step of path.split('.')) {
        if (value === null || typeof value !== 'object' || Array.isArray(value)) return undefined;
        const wanted = normalizeKey(step);
        value = Object.entries(value).find(([key]) => normalizeKey(key) === wanted)?.[1];
    }
    return value;
}

/** Title and dates that a text file states about itself: its YAML front matter, else its first H1 for the title. */
export function describeTextFile(content: string, dateKeys: FrontMatterDateKeys = {}): DocFields {
    const match = FRONT_MATTER.exec(content);
    let data: unknown;
    if (match) {
        try {
            // CORE_SCHEMA keeps dates as text: the default schema turns
            // 2026-02-30 into March 2 instead of refusing it
            data = yaml.load(match[1], { schema: yaml.CORE_SCHEMA });
        } catch {
            // Not YAML: the file has no readable front matter
        }
    }
    const firstDate = (keys: string[]): string | undefined => {
        for (const key of keys) {
            const time = toIsoUtc(lookUp(data, key));
            if (time) return time;
        }
        return undefined;
    };
    const title = lookUp(data, 'title');
    return {
        doc_title: (typeof title === 'string' && title.trim()) || titleFromMarkdown(match ? content.slice(match[0].length) : content),
        doc_created_at: firstDate(dateKeys.created ?? DEFAULT_FRONT_MATTER_DATE_KEYS.created),
        doc_updated_at: firstDate(dateKeys.updated ?? DEFAULT_FRONT_MATTER_DATE_KEYS.updated),
    };
}

/** The text of the first H1 outside a code block. */
export function titleFromMarkdown(markdown: string): string | undefined {
    let fence: string | undefined;
    for (const line of markdown.split('\n')) {
        const marker = /^\s{0,3}(```|~~~)/.exec(line)?.[1];
        if (marker) {
            if (!fence) fence = marker;
            else if (fence === marker) fence = undefined;
            continue;
        }
        if (fence) continue;
        const heading = /^#\s+(.+?)\s*#*\s*$/.exec(line)?.[1];
        if (!heading) continue;
        const title = heading
            .replace(/!?\[([^\]]*)\]\([^)]*\)/g, '$1')         // links and images keep their text
            .replace(/\\([\\`*_{}[\]()#+\-.!~<>|])/g, '$1')    // markdown escapes
            .trim();
        if (title) return title;
    }
    return undefined;
}

// ─── HTML pages ─────────────────────────────────────────────────────────────

/**
 * Title and dates that an HTML page states about itself, in meta tags or
 * JSON-LD. A listing page can carry the dates of many articles: a date counts
 * only when every statement of the same form agrees on it.
 */
export function describeHtmlPage(document: Document): DocFields {
    const agreed = (values: unknown[]): string | undefined => {
        const times = new Set(values.map(toIsoUtc).filter((time) => time !== undefined));
        return times.size === 1 ? [...times][0] : undefined;
    };
    const meta = (name: string): string | undefined => {
        const wanted = name.toLowerCase();
        const tags = [...document.querySelectorAll('meta')].filter((tag) =>
            ['property', 'name', 'itemprop'].some((attribute) => tag.getAttribute(attribute)?.toLowerCase() === wanted));
        return agreed(tags.map((tag) => tag.getAttribute('content')));
    };

    const linkedData: any[] = [];
    document.querySelectorAll('script[type="application/ld+json"]').forEach((script) => {
        try {
            const data = JSON.parse(script.textContent ?? '');
            for (const item of Array.isArray(data) ? data : [data]) {
                linkedData.push(item, ...(Array.isArray(item?.['@graph']) ? item['@graph'] : []));
            }
        } catch {
            // Broken JSON-LD is common and says nothing
        }
    });
    const linked = (key: string): string | undefined => agreed(linkedData.map((item) => item?.[key]));

    return {
        doc_title: document.querySelector('title')?.textContent?.trim() || undefined,
        doc_created_at: meta('article:published_time') ?? linked('datePublished') ?? meta('datePublished'),
        doc_updated_at: meta('article:modified_time') ?? linked('dateModified') ?? meta('dateModified') ?? meta('og:updated_time'),
    };
}

// ─── GitHub ─────────────────────────────────────────────────────────────────

/** Fields of an item of GitHub's issue list, which holds issues and pull requests. */
export function describeGithubIssue(issue: any): DocFields {
    const mergedAt = toIsoUtc(issue.pull_request?.merged_at);
    return {
        doc_title: cleanTitle(issue.title),
        doc_kind: issue.pull_request ? 'pull_request' : 'issue',
        doc_state: mergedAt ? 'merged' : issue.state,
        doc_state_reason: issue.state_reason ?? undefined,
        doc_created_at: toIsoUtc(issue.created_at),
        doc_updated_at: toIsoUtc(issue.updated_at),
        doc_closed_at: toIsoUtc(issue.closed_at) ?? mergedAt,
    };
}

// ─── Zendesk ────────────────────────────────────────────────────────────────

export function describeZendeskTicket(ticket: any): DocFields {
    return {
        doc_title: cleanTitle(ticket.subject),
        doc_kind: 'ticket',
        doc_state: ticket.status,
        doc_created_at: toIsoUtc(ticket.created_at),
        doc_updated_at: toIsoUtc(ticket.updated_at),
    };
}

export function describeZendeskArticle(article: any): DocFields {
    return withDocumentTime({
        doc_title: cleanTitle(article.title),
        doc_kind: 'article',
        doc_created_at: toIsoUtc(article.created_at),
        doc_updated_at: toIsoUtc(article.updated_at),
    });
}

// ─── Stored text (backfill only) ────────────────────────────────────────────

const WEEKDAYS = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const DAY_TEXT = '[A-Z][a-z]{2} [A-Z][a-z]{2} \\d{2} \\d{4}';

/** Reads Date.toDateString() output ("Tue Mar 03 2026") as midnight UTC. The weekday must fit the date. */
export function parseDayText(text: string): string | undefined {
    const match = /^([A-Z][a-z]{2}) ([A-Z][a-z]{2}) (\d{2}) (\d{4})$/.exec(text);
    if (!match) return undefined;
    const month = MONTHS.indexOf(match[2]);
    if (month === -1) return undefined;
    const iso = toIsoUtc(`${match[4]}-${String(month + 1).padStart(2, '0')}-${match[3]}`);
    return iso && WEEKDAYS[new Date(iso).getUTCDay()] === match[1] ? iso : undefined;
}

interface ConversationFormat {
    title: RegExp;          // groups: label, number, title
    created: string;
    updated: string;
    state: string;
    /** `<author> - <day>` as written by the markdown generators, without the leading `### `. Group: day. */
    comment: RegExp;
}

const CONVERSATION_FORMATS: Record<'github' | 'zendesk', ConversationFormat> = {
    github: {
        title: /^# (Issue|PR) #(\d+): (.*)$/,
        created: 'Created on',
        updated: 'Updated on',
        state: 'State',
        comment: new RegExp(`^[A-Za-z0-9][A-Za-z0-9_-]*(?:\\[bot\\])? - (${DAY_TEXT})$`),
    },
    zendesk: {
        title: /^# (Ticket) #(\d+): (.*)$/,
        created: 'Created',
        updated: 'Updated',
        state: 'Status',
        comment: new RegExp(`^-?\\d+ - (${DAY_TEXT})(?: \\(internal\\))?$`),
    },
};

/** What the first lines of a stored issue or ticket say about it. */
function readConversationHeader(content: string, url: string, source: 'github' | 'zendesk'): DocFields {
    const format = CONVERSATION_FORMATS[source];
    const lines = withoutBreadcrumb(content).split('\n');
    const title = format.title.exec(lines[0].trim());
    if (!title || !url.endsWith(`/${title[2]}`)) return {};

    const values = new Map<string, string>();
    for (const line of lines.slice(1)) {
        if (line.startsWith('#')) break;
        const entry = /^- \*\*([^*]+):\*\* (.*)$/.exec(line.trim());
        if (entry && !values.has(entry[1])) values.set(entry[1], entry[2]);
    }
    const fields: DocFields = {
        doc_title: cleanTitle(title[3]),
        doc_created_at: parseDayText(values.get(format.created) ?? ''),
        doc_updated_at: parseDayText(values.get(format.updated) ?? ''),
    };
    const state = /^[a-z_]+$/.exec(values.get(format.state) ?? '')?.[0];
    if (source === 'zendesk') return { ...fields, doc_state: state };

    // Older versions titled every pull request "Issue #N" and wrote no Type
    // line, and the text never said that a pull request was merged. So the kind
    // is known only from the Type line or a "PR" title, and the state only for
    // an issue or while it is open.
    const isPullRequest = title[1] === 'PR' || values.get('Type') === 'Pull request';
    const isIssue = !isPullRequest && values.get('Type') === 'Issue';
    return {
        ...fields,
        doc_kind: isPullRequest ? 'pull_request' : isIssue ? 'issue' : undefined,
        doc_state: isIssue || (isPullRequest && state === 'open') ? state : undefined,
    };
}

function withoutBreadcrumb(content: string): string {
    return content.replace(/^\[Topic: .*\]\n/, '');
}

/**
 * Works out the fields of an issue or ticket that was stored before doc2vec
 * wrote them, from its stored text. `known` holds the fields that the API gave;
 * they win over the text.
 *
 * The time of a chunk can be in an earlier chunk (a long comment is split, and a
 * heading inside a comment removes the author line from the breadcrumb), so all
 * chunks of the document are read in order and the last comment heading is
 * carried forward. When a chunk is missing, what it held is not known, and the
 * chunks after it get no time until the next comment heading.
 */
export function describeStoredConversation(
    chunks: StoredChunk[],
    source: 'github' | 'zendesk',
    known: DocFields = {},
    hasComments: boolean = true,
): { fields: Map<StoredChunk['id'], DocFields>; complete: boolean } {
    const format = CONVERSATION_FORMATS[source];
    const sorted = chunks.slice().sort((a, b) => (a.chunk_index ?? 0) - (b.chunk_index ?? 0));
    // Two generations of one document can be stored side by side. Then the
    // order says nothing, and every chunk is treated as if it followed a gap.
    const consistent = sorted.every((chunk, i) =>
        typeof chunk.chunk_index === 'number'
        && chunk.total_chunks === sorted[0].total_chunks
        && chunk.chunk_index !== sorted[i - 1]?.chunk_index);
    const complete = consistent && sorted.length === sorted[0]?.total_chunks;

    const header = consistent && sorted[0]?.chunk_index === 0
        ? readConversationHeader(sorted[0].content, sorted[0].url, source)
        : {};
    const doc: DocFields = { ...pickDocFields(header), ...pickDocFields(known) };
    const created = doc.doc_created_at;

    // The text has the day in the time zone of the process that wrote it, so it
    // can differ by one day from the API's time
    const lowerBound = created ? Date.parse(created) - DAY_MS : -Infinity;
    const upperBound = doc.doc_updated_at ? Date.parse(doc.doc_updated_at) + DAY_MS : Infinity;
    let previousDay = '';
    const commentTime = (heading: string): string | undefined => {
        const day = parseDayText(format.comment.exec(heading)?.[1] ?? '');
        if (!day) return undefined;
        // Comments are stored oldest first: an earlier date is a quoted heading
        if (day < previousDay || Date.parse(day) < lowerBound || Date.parse(day) > upperBound) return undefined;
        previousDay = day;
        return latest(day, created);   // a comment is never older than its document
    };

    const times = new Map<StoredChunk['id'], string | undefined>();
    let current: string | undefined = created;          // time of the message at this point; undefined after a gap
    let commentsStarted: boolean | undefined = false;   // undefined after a gap: not known
    let nextIndex = 0;

    for (const chunk of sorted) {
        if (!hasComments) {
            times.set(chunk.id, created);
            continue;
        }
        const afterGap = !consistent || chunk.chunk_index !== nextIndex;
        nextIndex = (chunk.chunk_index ?? 0) + 1;
        if (afterGap) {
            current = undefined;
            commentsStarted = undefined;
            if (!consistent) previousDay = '';
        }

        let hasOwnHeading = false;
        for (const line of withoutBreadcrumb(chunk.content).split('\n')) {
            const text = line.trimEnd();
            if (text === '## Comments' && commentsStarted !== true) {
                commentsStarted = true;
                continue;
            }
            const time = commentsStarted !== false && text.startsWith('### ') ? commentTime(text.slice(4)) : undefined;
            if (time) {
                hasOwnHeading = true;
                current = time;
            }
        }
        if (afterGap && !hasOwnHeading) {
            // The breadcrumb names the comment that the whole chunk belongs to
            current = chunk.heading_hierarchy.map(commentTime).filter((time) => time !== undefined).pop();
        }
        times.set(chunk.id, current);   // comments are in order, so the last message is the newest
    }

    const lastChunk = sorted[sorted.length - 1];
    const endIsStored = consistent && lastChunk?.chunk_index === (lastChunk?.total_chunks ?? 0) - 1;
    const lastActivity = !hasComments ? created : endIsStored ? current : undefined;

    const fields = new Map<StoredChunk['id'], DocFields>();
    for (const [id, time] of times) {
        fields.set(id, pickDocFields({ ...doc, doc_last_activity_at: lastActivity, content_updated_at: time }));
    }
    return { fields, complete };
}
