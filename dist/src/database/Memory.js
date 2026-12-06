"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.Memory = void 0;
exports.validatePathParts = validatePathParts;
exports.getNestedValue = getNestedValue;
exports.setNestedValue = setNestedValue;
exports.deleteNestedValue = deleteNestedValue;
exports.flattenObjectKeys = flattenObjectKeys;
exports.globToRegExp = globToRegExp;
const FORBIDDEN_PATH_PARTS = new Set(['__proto__', 'prototype', 'constructor']);
function validatePathParts(key) {
    const parts = key.split('.');
    if (parts.some(part => !part || FORBIDDEN_PATH_PARTS.has(part))) {
        throw new TypeError('Invalid memory storage path');
    }
    return parts;
}
function getNestedValue(root, parts) {
    let value = root;
    for (const part of parts) {
        if (!value || typeof value !== 'object' || !Object.hasOwn(value, part))
            return undefined;
        value = value[part];
    }
    return value;
}
function setNestedValue(root, parts, value) {
    let current = root;
    for (const part of parts.slice(0, -1)) {
        if (!Object.hasOwn(current, part) || !current[part] || typeof current[part] !== 'object') {
            current[part] = Object.create(null);
        }
        current = current[part];
    }
    current[parts.at(-1)] = value;
}
function deleteNestedValue(root, parts) {
    let current = root;
    for (const part of parts.slice(0, -1)) {
        if (!current || typeof current !== 'object' || !Object.hasOwn(current, part))
            return false;
        current = current[part];
    }
    const last = parts.at(-1);
    if (!current || typeof current !== 'object' || !Object.hasOwn(current, last))
        return false;
    delete current[last];
    return true;
}
function flattenObjectKeys(root, prefix = '') {
    const keys = [];
    const ancestors = new Set();
    const visit = (object, currentPrefix) => {
        ancestors.add(object);
        for (const [key, value] of Object.entries(object)) {
            const full = currentPrefix ? `${currentPrefix}.${key}` : key;
            if (value && typeof value === 'object' && !Array.isArray(value) && !ancestors.has(value))
                visit(value, full);
            else
                keys.push(full);
        }
        ancestors.delete(object);
    };
    visit(root, prefix);
    return keys;
}
function globToRegExp(pattern) {
    const escaped = pattern.split('*').map(part => part.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('.*');
    return new RegExp(`^${escaped}$`);
}
class Memory {
    store = Object.create(null);
    async init(_manager, _options) { }
    parts(key) {
        return validatePathParts(key);
    }
    async get(key) {
        if (!key)
            return undefined;
        let parts;
        try {
            parts = this.parts(key);
        }
        catch {
            return undefined;
        }
        return getNestedValue(this.store, parts);
    }
    async set(key, value) {
        if (!key)
            return;
        const parts = this.parts(key);
        setNestedValue(this.store, parts, value);
    }
    async has(key) { return await this.get(key) !== undefined; }
    async remove(key) {
        if (!key)
            return false;
        const parts = this.parts(key);
        return deleteNestedValue(this.store, parts);
    }
    async keys(pattern) {
        const keys = flattenObjectKeys(this.store);
        if (!pattern || pattern === '*')
            return keys;
        const matcher = globToRegExp(pattern);
        return keys.filter(key => matcher.test(key));
    }
    async clear() { this.store = Object.create(null); }
    async shutdown() { await this.clear(); }
}
exports.Memory = Memory;
//# sourceMappingURL=Memory.js.map