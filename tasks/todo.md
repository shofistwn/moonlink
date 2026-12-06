# Task List: Redis Database Flow Hardening

Plan reference: [tasks/plan.md](./plan.md)

## Task 1: Guard delete nested (`>=4` segmen) pada nilai primitif di `Redis`

**Description:** Perbaiki `executeBatch()` di `src/database/Redis.ts` saat menangani mutasi `parts.length >= 4` dengan `value === undefined` ketika field induk di Redis/batch bernilai primitif (bukan plain object). Saat ini kondisi `!isPlainObject(fieldObj)` mengubah nilai primitif tersebut menjadi `{}` lalu menimpanya ke Redis; seharusnya mutasi `undefined` pada non-object dilewati (no-op) seperti kasus `fieldObj === undefined`.

**Acceptance criteria:**
- [x] `redis.set('players.g1.meta', 'primitive')` diikuti `redis.set('players.g1.meta.sub', undefined)` mempertahankan nilai `'primitive'` tanpa menimpanya dengan `{}`.
- [x] Perilaku untuk `fieldObj` berupa plain object tetap menghapus nested key seperti biasa.

**Verification:**
- [x] Tests pass: `node --test tests/database.test.mjs`
- [x] Build succeeds: `npm run build`

**Dependencies:** None

**Files likely touched:**
- `src/database/Redis.ts`
- `tests/database.test.mjs`

**Estimated scope:** XS (1-2 files)

---

## Task 2: Hapus state `players.<guildId>` di `Player#destroyPlayback()` [SKIPPED]

**Status:** Dilewati sesuai keputusan user — data `players.<guildId>` dibiarkan permanen.

---

## Task 3: Tambah `Manager#shutdown()` untuk flush & tutup database

**Description:** Tambahkan method `shutdown(): Promise<void>` pada `Manager` (`src/core/Manager.ts`) yang membersihkan `idleCheckInterval` (jika aktif), memanggil `await this.database.shutdown()` jika `this.database` sudah diinisialisasi, dan menyetel `this.initialized = false` secara idempoten.

**Acceptance criteria:**
- [x] Memanggil `await manager.shutdown()` membersihkan `idleCheckInterval` dan memanggil `database.shutdown()`.
- [x] Pemanggilan berulang `manager.shutdown()` aman (tidak melempar error meski `database` belum diinisialisasi).

**Verification:**
- [x] Tests pass: `node --test tests/database.test.mjs`
- [x] Build succeeds: `npm run build`

**Dependencies:** None

**Files likely touched:**
- `src/core/Manager.ts`
- `tests/database.test.mjs`

**Estimated scope:** XS (1-2 files)

---

## Checkpoint: After Tasks 1-3
- [x] `npm run build` bersih tanpa error
- [x] `node --test tests/database.test.mjs` lulus 100%

---

## Task 4: Helper aman untuk serialisasi `track.requester` saat simpan DB

**Description:** Ekstrak satu helper ringan (mis. `serializeTrackForStorage` di `src/Util.ts`) untuk dipakai di seluruh call site penyimpanan track ke database (`Queue.ts`, `Player.ts`, `Node.ts`). Helper mencoba mempertahankan `requester` jika JSON-serializable; jika `JSON.stringify(track.requester)` gagal (circular reference atau `BigInt`), fallback ke ringkasan aman `{ id, username, tag }` (bila ada field string) atau `undefined`, sehingga `queue`, `current`, dan `previous` tetap tersimpan ke Redis/Local.

**Acceptance criteria:**
- [x] Track dengan `requester` objek biasa / string tersimpan identik seperti sebelumnya.
- [x] Track dengan `requester` berisi circular reference atau `BigInt` tidak menyebabkan `Player#updateData` gagal menyimpan `queue`/`current`/`previous`.
- [x] Tidak ada duplikasi mapping `{ encoded: t.encoded, requester: ... }` di `Queue.ts`, `Player.ts`, dan `Node.ts`.

**Verification:**
- [x] Tests pass: `node --test tests/database.test.mjs`
- [x] Build succeeds: `npm run build`

**Dependencies:** None

**Files likely touched:**
- `src/Util.ts`
- `src/entities/Queue.ts`
- `src/entities/Player.ts`
- `src/entities/Node.ts`
- `tests/database.test.mjs`

**Estimated scope:** M (4-5 files)

---

## Task 5: Tambah regression tests & verifikasi end-to-end

**Description:** Tambahkan unit test untuk seluruh perubahan Task 1–4 di `tests/database.test.mjs`, rebuild `dist/` agar sinkron dengan `src/`, dan jalankan test suite (termasuk live `REDIS_URL` jika server Redis tersedia).

**Acceptance criteria:**
- [x] Setiap task (1–4) memiliki minimal 1 test verifikasi di `tests/database.test.mjs`.
- [x] `npm run build && node --test tests/database.test.mjs` lulus tanpa kegagalan.
- [x] `dist/` bebas dari error tipe dan tidak membawa dependency keras `'ioredis'`.

**Verification:**
- [x] Build succeeds: `npm run build`
- [x] Tests pass: `node --test tests/database.test.mjs`
- [~] Optional live test: `REDIS_URL=redis://127.0.0.1:6379 node --test tests/database.test.mjs` *(di-skip sesuai keputusan user)*

**Dependencies:** Task 1, Task 2 (skipped), Task 3, Task 4

**Files likely touched:**
- `tests/database.test.mjs`
- `dist/**`

**Estimated scope:** S (test + build output)

---

## Checkpoint: Complete
- [x] Semua acceptance criteria di Tasks 1, 3, 4, 5 terpenuhi (Task 2 dilewati sesuai keputusan user)
- [x] Review diff sebelum commit
