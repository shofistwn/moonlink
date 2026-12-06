# Implementation Plan: Redis Database Provider & Flow Hardening

## Overview
Phase 1 (`Redis` provider di [src/database/Redis.ts](../src/database/Redis.ts), `DatabaseManager`, `Interfaces`, error boundaries di `Node` & `Player`, serta unit test di [tests/database.test.mjs](../tests/database.test.mjs)) sudah terimplementasi dan berada di git staging.
Phase 2 ini berfokus pada celah flow codebase dan edge case yang ditemukan saat audit: pembersihan data `players.<guildId>` saat `Player#destroy()`, penyediaan `Manager#shutdown()` untuk menutup `DatabaseManager`, proteksi serialisasi `track.requester`, serta perbaikan edge case minor di `Redis.ts`.

## Architecture Decisions
- **Minimalist & Zero Breaking Change (Ponytail):** Pertahankan kontrak `DatabaseManager` (`get`, `set`, `remove`, `has`, `keys`, `clear`, `shutdown`) untuk `Memory`, `Local`, dan `Redis` tanpa menambah abstraksi baru.
- **Cleanup Player di `destroyPlayback()`:** Hapus `players.<guildId>` dari database saat player dihancurkan agar key Redis tidak menumpuk permanen (player yang sudah di-destroy juga sudah dihapus dari Lavalink REST).
- **Graceful Shutdown di `Manager`:** Tambah `Manager#shutdown()` untuk membersihkan timer internal dan memanggil `await this.database.shutdown()` secara idempoten.
- **Safe `requester` Serialization:** Pertahankan `requester` apa adanya jika JSON-serializable; hanya fallback ke ringkasan aman (`{ id, username }` / `undefined`) jika `JSON.stringify` gagal (circular reference / `BigInt`) agar `queue` & `current` tidak gagal tersimpan.
- **Permanen secara default (tanpa `EXPIRE`/`ttl`):** Sesuai implementasi Phase 1 & test kontrak saat ini, key Redis tidak diberi TTL otomatis kecuali diminta eksplisit di iterasi berikutnya.

## Phase 1 Status (Sudah di Staging)
- [x] **1. Tipe & Metadata** — `IRedisClient`, `IRedisDatabaseOptions`, `peerDependencies.ioredis` di [src/typings/Interfaces.ts](../src/typings/Interfaces.ts) & [package.json](../package.json) *(catatan: opsi `ttl` dari rancangan awal tidak disertakan; penyimpanan bersifat permanen seperti `Memory`/`Local`)*.
- [x] **2. Shared Path Helpers** — Helper path di [src/database/Memory.ts](../src/database/Memory.ts).
- [x] **3. Provider `Redis`** — Hash bucket + microtask coalescing + `SCAN` + per-bucket queue di [src/database/Redis.ts](../src/database/Redis.ts).
- [x] **4. Integrasi & Error Boundary** — Integrasi `DatabaseManager` + `try/catch` di [src/entities/Player.ts](../src/entities/Player.ts) & [src/entities/Node.ts](../src/entities/Node.ts).
- [x] **5. Test Kontrak & Build** — 22/23 test lulus di [tests/database.test.mjs](../tests/database.test.mjs) (1 skipped: live `REDIS_URL`).

## Phase 2: Task List (Hardening & Flow Alignment)

### Phase 2A: Edge Case & Lifecycle
- [x] Task 1: Guard delete nested (`>=4` segmen) pada nilai primitif di `Redis`
- [~] Task 2: Hapus state `players.<guildId>` di `Player#destroyPlayback()` *(dilewati sesuai keputusan user: data dibiarkan permanen)*
- [x] Task 3: Tambah `Manager#shutdown()` untuk flush & tutup database

### Checkpoint: Lifecycle & Provider
- [x] `npm run build` bersih tanpa error TypeScript

### Phase 2B: Serialization & Verification
- [x] Task 4: Helper aman untuk serialisasi `track.requester` saat simpan DB
- [x] Task 5: Tambah regression tests & verifikasi build + test suite

### Checkpoint: Complete
- [x] Semua test di `tests/database.test.mjs` lulus *(mock suite; live `REDIS_URL` di-skip sesuai keputusan user)*
- [x] `dist/` tersinkronisasi melalui `npm run build`

## Risks and Mitigations
| Risk | Impact | Mitigation |
|------|--------|------------|
| Menghapus `players.<guildId>` saat `destroy()` berpotensi memengaruhi user yang membaca DB setelah `destroy` | Med | Konfirmasi dengan user sebelum eksekusi Task 2; `player.destroy()` sudah memanggil `rest.destroyPlayer()` sehingga player memang tidak bisa di-resume lagi |
| `Manager#shutdown()` dipanggil saat masih ada command berjalan | Med | Jalankan `await this.database.shutdown()` yang sudah memiliki `shutdownPromise` idempoten & menunggu `queues` selesai |
| `requester` Discord.js mengandung `BigInt` atau circular ref | High | Fallback aman di helper serialisasi agar `queue` & `current` tetap tersimpan meski `requester` tidak serializable |
| Multi-process bot menulis `guildId` & `field` yang sama bersamaan | Low | Di luar scope single-process; dokumentasikan bahwa `current.position` bersifat *last-write-wins* |

## Open Questions
- Semua pertanyaan terbuka sudah dikonfirmasi user:
  1. Data `players.<guildId>` dibiarkan permanen (tidak dihapus pada `player.destroy()`).
  2. Tidak perlu opsi `ttl` (`EXPIRE`).
  3. Verifikasi cukup memakai mock test (`tests/database.test.mjs`) untuk saat ini.
