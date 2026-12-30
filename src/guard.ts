/**
 * One global Durable Object (a single instance, found by name) that every download talks to.
 * It is the only place where "who is downloading right now" can be counted exactly, because KV
 * is eventually consistent and a Durable Object handles one event at a time. Everything it knows is
 * also written to the Durable Object's storage, because an idle instance is removed from memory
 * (between two heartbeats, for example) and must not forget the running downloads. It keeps:
 *  - the live connections (per IP and per file) and refuses new ones above the limits below,
 *  - the statistics shown in /admin (bytes sent, active connections, flood per bot, cache hits),
 *  - the bot cooldowns, so two requests can never overwrite each other's update.
 */

// Concurrent download connections allowed. Download managers open 8-16 per file, so these leave room
// for one manager per person while stopping a 32-connection burst from causing FLOOD_WAIT.
export const MAX_CONN_PER_IP = 16;
export const MAX_CONN_PER_FILE = 32;

const LEASE_MS = 90_000;      // a connection that stops reporting is forgotten after this long
export const BEAT_MS = 30_000; // how often a running download reports in

interface Lease { ip: string; file: string; exp: number }
interface Stats {
    bytes: number;
    hit: number;
    miss: number;
    floods: Record<string, { count: number; last: number; seconds: number }>;
}

/** Counters for the current UTC day, reset automatically when the day changes. */
interface Daily {
    date: string;      // YYYY-MM-DD (UTC)
    requests: number;  // worker requests received today
    streamMs: number;  // time spent streaming today (ms), used for the GB-s estimate
    bytes: number;     // bytes sent today
    floods: number;    // FLOOD_WAIT events today
}

const emptyDaily = (): Daily => ({ date: "", requests: 0, streamMs: 0, bytes: 0, floods: 0 });
const utcDay = (ms: number) => new Date(ms).toISOString().slice(0, 10);
const utcDayStart = (ms: number) => {
    const d = new Date(ms);
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
};

/**
 * Calls the guard. Never throws: when the guard cannot be reached it returns null and the caller
 * carries on without it (statistics and limits must never break a download).
 */
export async function guardCall(env: { GUARD?: DurableObjectNamespace }, op: string, body: unknown = {}): Promise<any | null> {
    try {
        const stub = env.GUARD!.get(env.GUARD!.idFromName("main"));
        const res = await stub.fetch(`https://guard/${op}`, { method: "POST", body: JSON.stringify(body) });
        return res.ok ? await res.json() : null;
    } catch {
        return null;
    }
}

export class GuardDO {
    private leases = new Map<string, Lease>();
    private released = new Map<string, number>(); // finished connections, so a late heartbeat cannot revive them
    private stats: Stats = { bytes: 0, hit: 0, miss: 0, floods: {} };
    private daily: Daily = emptyDaily();
    private membersSql: SqlStorage | null = null; // SQLite table of unique users, null if unavailable
    private cooldowns: Record<string, number> = {};
    // Login hand-off (memory only, it lives a few seconds): one connection logs a bot in, the rest wait for its session.
    private loginLock = new Map<string, number>();
    private loginFresh = new Map<string, { session: string; exp: number }>();

    constructor(private state: DurableObjectState, _env: unknown) {
        state.blockConcurrencyWhile(async () => {
            const saved = await state.storage.get<Stats>("stats");
            if (saved) this.stats = { bytes: 0, hit: 0, miss: 0, floods: {}, ...saved };
            this.daily = (await state.storage.get<Daily>("daily")) ?? emptyDaily();
            this.cooldowns = (await state.storage.get<Record<string, number>>("cooldowns")) ?? {};
            this.leases = new Map(Object.entries((await state.storage.get<Record<string, Lease>>("leases")) ?? {}));
            try {
                state.storage.sql.exec("CREATE TABLE IF NOT EXISTS members (id INTEGER PRIMARY KEY, first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL)");
                state.storage.sql.exec("CREATE INDEX IF NOT EXISTS members_last_seen ON members (last_seen)");
                this.membersSql = state.storage.sql;
            } catch (e: any) {
                console.log("members table unavailable:", e?.message ?? e);
            }
        });
    }

    /** Starts a fresh daily counter when the UTC date changed (00:00 UTC = 03:30 Tehran). */
    private rollDay(now: number): void {
        const day = utcDay(now);
        if (this.daily.date !== day) this.daily = { date: day, requests: 0, streamMs: 0, bytes: 0, floods: 0 };
    }

    private purge(now: number): void {
        for (const [id, l] of this.leases) if (l.exp <= now) this.leases.delete(id);
        for (const [id, exp] of this.released) if (exp <= now) this.released.delete(id);
        for (const [k, until] of Object.entries(this.cooldowns)) if (until <= now) delete this.cooldowns[k];
        for (const [k, exp] of this.loginLock) if (exp <= now) this.loginLock.delete(k);
        for (const [k, v] of this.loginFresh) if (v.exp <= now) this.loginFresh.delete(k);
    }

    private saveLeases(): Promise<void> {
        return this.state.storage.put("leases", Object.fromEntries(this.leases));
    }

    private add(b: any): void {
        const n = (v: any) => (typeof v === "number" && Number.isFinite(v) && v > 0 ? v : 0);
        this.stats.bytes += n(b.bytes);
        this.stats.hit += n(b.hit);
        this.stats.miss += n(b.miss);
        this.daily.bytes += n(b.bytes);
        this.daily.streamMs += n(b.ms);
    }

    async fetch(request: Request): Promise<Response> {
        const op = new URL(request.url).pathname.slice(1);
        const b: any = await request.json().catch(() => ({}));
        const now = Date.now();
        this.purge(now);
        this.rollDay(now);
        const reply = (data: unknown) => Response.json(data);

        switch (op) {
            case "acquire": {
                const ip = String(b.ip ?? ""), file = String(b.file ?? "");
                let perIp = 0, perFile = 0;
                for (const l of this.leases.values()) {
                    if (ip && l.ip === ip) perIp++;
                    if (l.file === file) perFile++;
                }
                if (ip && perIp >= MAX_CONN_PER_IP) return reply({ ok: false, reason: "ip" });
                if (perFile >= MAX_CONN_PER_FILE) return reply({ ok: false, reason: "file" });
                this.leases.set(String(b.id), { ip, file, exp: now + LEASE_MS });
                await this.saveLeases();
                return reply({ ok: true });
            }
            case "beat": // also re-creates a connection the guard forgot (for example after a restart)
                if (!this.released.has(String(b.id))) {
                    this.leases.set(String(b.id), { ip: String(b.ip ?? ""), file: String(b.file ?? ""), exp: now + LEASE_MS });
                }
                this.add(b);
                await this.state.storage.put({ stats: this.stats, daily: this.daily, leases: Object.fromEntries(this.leases) });
                return reply({ ok: true });
            case "release":
                this.leases.delete(String(b.id));
                this.released.set(String(b.id), now + LEASE_MS);
                this.add(b);
                await this.state.storage.put({ stats: this.stats, daily: this.daily, leases: Object.fromEntries(this.leases) });
                return reply({ ok: true });
            case "add":
                this.add(b);
                await this.state.storage.put({ stats: this.stats, daily: this.daily });
                return reply({ ok: true });
            case "usage.hit": { // batched count of worker requests (daily free-tier limit)
                const n = Math.floor(Number(b.n) || 0);
                if (n > 0) {
                    this.daily.requests += Math.min(n, 100_000);
                    await this.state.storage.put("daily", this.daily);
                }
                return reply({ ok: true });
            }
            case "member.touch": { // one unique user per Telegram id; first_seen/last_seen drive the member stats
                const id = Number(b.id);
                if (!this.membersSql || !Number.isSafeInteger(id) || id <= 0) return reply({ ok: false });
                try {
                    // last_seen is only rewritten when the previous value is from an earlier day (or missing),
                    // so a user chatting a lot today causes a single write per day.
                    this.membersSql.exec(
                        `INSERT INTO members (id, first_seen, last_seen) VALUES (?, ?, ?)
                         ON CONFLICT(id) DO UPDATE SET last_seen = excluded.last_seen
                         WHERE members.last_seen < ?`,
                        id, now, now, utcDayStart(now),
                    );
                    return reply({ ok: true });
                } catch (e: any) {
                    console.log("member.touch failed:", e?.message ?? e);
                    return reply({ ok: false });
                }
            }
            case "flood": {
                const key = String(b.key);
                const prev = this.stats.floods[key];
                this.stats.floods[key] = { count: (prev?.count ?? 0) + 1, last: now, seconds: Number(b.seconds) || 0 };
                this.daily.floods += 1;
                await this.state.storage.put({ stats: this.stats, daily: this.daily });
                return reply({ ok: true });
            }
            case "stats": {
                let members = { total: 0, activeToday: 0, newToday: 0 };
                if (this.membersSql) {
                    try {
                        const dayStart = utcDayStart(now);
                        const total = this.membersSql.exec<{ n: number }>("SELECT COUNT(*) AS n FROM members").one();
                        const active = this.membersSql.exec<{ n: number }>("SELECT COUNT(*) AS n FROM members WHERE last_seen >= ?", dayStart).one();
                        const fresh = this.membersSql.exec<{ n: number }>("SELECT COUNT(*) AS n FROM members WHERE first_seen >= ?", dayStart).one();
                        members = { total: Number(total.n) || 0, activeToday: Number(active.n) || 0, newToday: Number(fresh.n) || 0 };
                    } catch (e: any) {
                        console.log("members stats failed:", e?.message ?? e);
                    }
                }
                return reply({ active: this.leases.size, ...this.stats, members, daily: this.daily });
            }
            case "cooldown.get":
                return reply({ map: this.cooldowns });
            case "cooldown.set": { // synchronous read-modify-write: no other request can run in between
                const key = String(b.key), until = Number(b.until);
                if (Number.isFinite(until)) this.cooldowns[key] = Math.max(until, this.cooldowns[key] ?? 0);
                await this.state.storage.put("cooldowns", this.cooldowns);
                return reply({ ok: true });
            }
            case "login": { // ok:true = you may log in now; session = somebody just did, use theirs; neither = wait
                const key = String(b.key);
                const fresh = this.loginFresh.get(key);
                if (fresh) return reply({ ok: false, session: fresh.session });
                if (this.loginLock.has(key)) return reply({ ok: false });
                this.loginLock.set(key, now + 20_000);
                return reply({ ok: true });
            }
            case "login.done": {
                const key = String(b.key);
                this.loginLock.delete(key);
                if (typeof b.session === "string" && b.session) this.loginFresh.set(key, { session: b.session, exp: now + 20_000 });
                return reply({ ok: true });
            }
            case "login.forget": { // that login was rejected by Telegram: stop handing it out
                const key = String(b.key);
                if (this.loginFresh.get(key)?.session === b.session) this.loginFresh.delete(key);
                return reply({ ok: true });
            }
            case "cooldown.clear":
                delete this.cooldowns[String(b.key)];
                await this.state.storage.put("cooldowns", this.cooldowns);
                return reply({ ok: true });
            default:
                return new Response("Not Found", { status: 404 });
        }
    }
}
