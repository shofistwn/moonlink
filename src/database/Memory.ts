import type { Manager } from "../core/Manager";

const FORBIDDEN_PATH_PARTS = new Set(['__proto__', 'prototype', 'constructor']);

export function validatePathParts(key: string): string[] {
  const parts = key.split('.');
  if (parts.some(part => !part || FORBIDDEN_PATH_PARTS.has(part))) {
    throw new TypeError('Invalid memory storage path');
  }
  return parts;
}

export function getNestedValue<T>(root: any, parts: string[]): T | undefined {
  let value: any = root;
  for (const part of parts) {
    if (!value || typeof value !== 'object' || !Object.hasOwn(value, part)) return undefined;
    value = value[part];
  }
  return value as T;
}

export function setNestedValue(root: Record<string, any>, parts: string[], value: unknown): void {
  let current = root;
  for (const part of parts.slice(0, -1)) {
    if (!Object.hasOwn(current, part) || !current[part] || typeof current[part] !== 'object') {
      current[part] = Object.create(null);
    }
    current = current[part];
  }
  current[parts.at(-1)!] = value;
}

export function deleteNestedValue(root: any, parts: string[]): boolean {
  let current: any = root;
  for (const part of parts.slice(0, -1)) {
    if (!current || typeof current !== 'object' || !Object.hasOwn(current, part)) return false;
    current = current[part];
  }
  const last = parts.at(-1)!;
  if (!current || typeof current !== 'object' || !Object.hasOwn(current, last)) return false;
  delete current[last];
  return true;
}

export function flattenObjectKeys(root: Record<string, any>, prefix = ''): string[] {
  const keys: string[] = [];
  const ancestors = new Set<object>();
  const visit = (object: Record<string, any>, currentPrefix: string) => {
    ancestors.add(object);
    for (const [key, value] of Object.entries(object)) {
      const full = currentPrefix ? `${currentPrefix}.${key}` : key;
      if (value && typeof value === 'object' && !Array.isArray(value) && !ancestors.has(value)) visit(value, full);
      else keys.push(full);
    }
    ancestors.delete(object);
  };
  visit(root, prefix);
  return keys;
}

export function globToRegExp(pattern: string): RegExp {
  const escaped = pattern.split('*').map(part => part.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('.*');
  return new RegExp(`^${escaped}$`);
}

/** Volatile dotted-key storage, scoped to one Manager and never written to disk. */
export class Memory {
  protected store: Record<string, any> = Object.create(null);

  public async init(_manager: Manager, _options?: any): Promise<void> {}

  protected parts(key: string): string[] {
    return validatePathParts(key);
  }

  public async get<T>(key: string): Promise<T | undefined> {
    if (!key) return undefined;
    let parts: string[];
    try { parts = this.parts(key); } catch { return undefined; }
    return getNestedValue<T>(this.store, parts);
  }

  public async set<T>(key: string, value: T): Promise<void> {
    if (!key) return;
    const parts = this.parts(key);
    setNestedValue(this.store, parts, value);
  }

  public async has(key: string): Promise<boolean> { return await this.get(key) !== undefined; }

  public async remove(key: string): Promise<boolean> {
    if (!key) return false;
    const parts = this.parts(key);
    return deleteNestedValue(this.store, parts);
  }

  public async keys(pattern?: string): Promise<string[]> {
    const keys = flattenObjectKeys(this.store);
    if (!pattern || pattern === '*') return keys;
    const matcher = globToRegExp(pattern);
    return keys.filter(key => matcher.test(key));
  }

  public async clear(): Promise<void> { this.store = Object.create(null); }
  public async shutdown(): Promise<void> { await this.clear(); }
}
