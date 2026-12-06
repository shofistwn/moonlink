import { Manager } from "../core/Manager";
import { Memory } from "../database/Memory";
import { Local } from "../database/Local";
import { Redis } from "../database/Redis";

type DatabaseProvider = Memory | Local | Redis;

export class DatabaseManager {
  public provider: DatabaseProvider;
  private manager: Manager;
  private dbConfig: { type: 'memory' | 'local' | 'redis'; options?: any; };

  constructor(manager: Manager) {
    this.manager = manager;
    this.dbConfig = this.manager.options.database || { type: 'local' };
    
    switch (this.dbConfig.type) {
      case 'redis':
        this.provider = new Redis();
        break;
      case 'memory':
        this.provider = new Memory();
        break;
      case 'local':
      default:
        this.provider = new Local();
        break;
    }
  }

  public async initialize(): Promise<void> {
    await this.provider.init(this.manager, this.dbConfig.options);
  }

  public async get<T>(key: string): Promise<T | undefined> {
    return this.provider.get(key);
  }

  public async set<T>(key: string, value: T): Promise<void> {
    return this.provider.set(key, value);
  }

  public async remove(key: string): Promise<boolean> {
    return this.provider.remove(key);
  }

  public async has(key: string): Promise<boolean> {
    return this.provider.has(key);
  }

  public async keys(pattern?: string): Promise<string[]> {
    return this.provider.keys(pattern);
  }

  public async clear(): Promise<void> {
    return this.provider.clear();
  }

  public async shutdown(): Promise<void> {
    return this.provider.shutdown();
  }
}
