import { QdrantDB } from '../types';

type Point = { id: string; vector: any; payload: Record<string, any> };

/** The parts of a Qdrant client that doc2vec uses, over a Map. An unknown filter throws instead of matching. */
export class FakeQdrant {
    points = new Map<string, Point>();
    /** Every write that is not an upsert, for tests that count them. */
    batchUpdates: any[][] = [];
    /** Throws once when it returns an error for the call. */
    failOn: (method: string) => Error | undefined = () => undefined;

    get connection(): QdrantDB {
        return { type: 'qdrant', client: this, collectionName: 'test' };
    }

    /** Stored chunks in document order, without the metadata points. */
    chunks(url?: string): Point[] {
        return [...this.points.values()]
            .filter((point) => !point.payload.is_metadata && (!url || point.payload.url === url))
            .sort((a, b) => a.payload.url.localeCompare(b.payload.url) || a.payload.chunk_index - b.payload.chunk_index);
    }

    private check(method: string): void {
        const error = this.failOn(method);
        if (error) throw error;
    }

    private matches(point: Point, filter: any = {}): boolean {
        const test = (condition: any): boolean => {
            if (condition.is_empty) return point.payload[condition.is_empty.key] === undefined;
            const value = point.payload[condition.key];
            if ('value' in condition.match) return value === condition.match.value;
            if ('any' in condition.match) return condition.match.any.includes(value);
            if ('text' in condition.match) return typeof value === 'string' && value.includes(condition.match.text);
            throw new Error(`unsupported condition ${JSON.stringify(condition)}`);
        };
        return (filter.must ?? []).every(test) && !(filter.must_not ?? []).some(test);
    }

    async upsert(_collection: string, { points }: any) {
        this.check('upsert');
        for (const point of points) this.points.set(point.id, structuredClone(point));
    }

    async scroll(_collection: string, { filter, limit, offset, with_payload }: any) {
        this.check('scroll');
        const all = [...this.points.values()].filter((point) => this.matches(point, filter)).sort((a, b) => a.id.localeCompare(b.id));
        const start = offset === undefined ? 0 : all.findIndex((point) => point.id >= offset);
        const page = start === -1 ? [] : all.slice(start, start + limit);
        const include: string[] | undefined = with_payload?.include;
        return {
            points: page.map(({ id, payload }) => ({
                id,
                payload: structuredClone(include ? Object.fromEntries(Object.entries(payload).filter(([key]) => include.includes(key))) : payload),
            })),
            next_page_offset: start === -1 ? null : all[start + limit]?.id ?? null,
        };
    }

    async retrieve(_collection: string, { ids }: any) {
        return ids.map((id: string) => this.points.get(id)).filter(Boolean);
    }

    async count(_collection: string, { filter }: any) {
        return { count: [...this.points.values()].filter((point) => this.matches(point, filter)).length };
    }

    async delete(_collection: string, { filter, points }: any) {
        for (const point of [...this.points.values()]) {
            if (points ? points.includes(point.id) : this.matches(point, filter)) this.points.delete(point.id);
        }
    }

    async batchUpdate(_collection: string, { operations }: any) {
        this.check('batchUpdate');
        this.batchUpdates.push(operations);
        for (const { set_payload, delete_payload, ...unknown } of operations) {
            if (Object.keys(unknown).length > 0) throw new Error(`unsupported operation ${Object.keys(unknown)}`);
            for (const id of (set_payload ?? delete_payload).points) {
                const payload = this.points.get(id)!.payload;
                if (set_payload) Object.assign(payload, set_payload.payload);
                for (const key of delete_payload?.keys ?? []) delete payload[key];
            }
        }
    }
}
