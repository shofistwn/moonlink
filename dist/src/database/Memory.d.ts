import type { Manager } from "../core/Manager";
export declare function validatePathParts(key: string): string[];
export declare function getNestedValue<T>(root: any, parts: string[]): T | undefined;
export declare function setNestedValue(root: Record<string, any>, parts: string[], value: unknown): void;
export declare function deleteNestedValue(root: any, parts: string[]): boolean;
export declare function flattenObjectKeys(root: Record<string, any>, prefix?: string): string[];
export declare function globToRegExp(pattern: string): RegExp;
export declare class Memory {
    protected store: Record<string, any>;
    init(_manager: Manager, _options?: any): Promise<void>;
    protected parts(key: string): string[];
    get<T>(key: string): Promise<T | undefined>;
    set<T>(key: string, value: T): Promise<void>;
    has(key: string): Promise<boolean>;
    remove(key: string): Promise<boolean>;
    keys(pattern?: string): Promise<string[]>;
    clear(): Promise<void>;
    shutdown(): Promise<void>;
}
