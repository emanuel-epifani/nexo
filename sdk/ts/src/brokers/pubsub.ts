import { AsyncLocalStorage } from 'async_hooks';
import { DEFAULT_CONFIG } from '../config';
import { NexoSession } from '../session';
import { Logger } from '../utils/logger';
import { Subscription } from '../subscription';
import { encodeData } from '../data';

const PubSubCommands = {
  publish: (session: NexoSession, topic: string, data: any, options: PublishOptions) => {
    if (options.ttl !== undefined && (options.ttl < 0 || !Number.isInteger(options.ttl))) {
      throw new Error(`[PubSub] Invalid ttl: ${options.ttl}`);
    }
    return session.invoke(o => session.clients.pubsub.publish({
      topic,
      payload: encodeData(data),
      retain: options.retain === true,
      clear: false,
      ttlSeconds: options.ttl,
    }, o));
  },

  clear: (session: NexoSession, topic: string) =>
    session.invoke(o => session.clients.pubsub.publish({
      topic,
      payload: new Uint8Array(0),
      retain: false,
      clear: true,
    }, o)),

  subscribe: (session: NexoSession, pattern: string) =>
    session.invoke(o => session.clients.pubsub.subscribe({
      sessionId: session.sessionId,
      topic: pattern,
    }, o)),

  unsubscribe: (session: NexoSession, pattern: string) =>
    session.invoke(o => session.clients.pubsub.unsubscribe({
      sessionId: session.sessionId,
      topic: pattern,
    }, o)),
};

export interface PublishOptions {
  retain?: boolean;
  ttl?: number;
}

export interface PubSubMessageMeta {
  topic: string;
}

export type PubSubHandler<T> = (data: T, meta: PubSubMessageMeta) => unknown | Promise<unknown>;

interface PatternEntry {
  readonly pattern: string;
  readonly wildcard: boolean;
  readonly listeners: Map<number, LocalListener<any>>;
  wireSubscribed: boolean;
  transition: Promise<void>;
}

class TrieNode {
  readonly literals = new Map<string, TrieNode>();
  plus: TrieNode | null = null;
  terminal: PatternEntry | null = null;
  hash: PatternEntry | null = null;
}

class PatternTrie {
  private readonly root = new TrieNode();

  insert(pattern: string, entry: PatternEntry): void {
    const parts = pattern.split('/');
    let node = this.root;
    for (const part of parts) {
      if (part === '#') {
        node.hash = entry;
        return;
      }
      if (part === '+') {
        if (node.plus === null) node.plus = new TrieNode();
        node = node.plus;
      } else {
        let child = node.literals.get(part);
        if (!child) {
          child = new TrieNode();
          node.literals.set(part, child);
        }
        node = child;
      }
    }
    node.terminal = entry;
  }

  remove(pattern: string, entry: PatternEntry): void {
    const parts = pattern.split('/');
    const path: { parent: TrieNode; part: string; node: TrieNode }[] = [];
    let node = this.root;
    for (const part of parts) {
      if (part === '#') {
        if (node.hash === entry) node.hash = null;
        this.prune(path);
        return;
      }
      const child = part === '+' ? node.plus : node.literals.get(part);
      if (!child) return;
      path.push({ parent: node, part, node: child });
      node = child;
    }
    if (node.terminal === entry) node.terminal = null;
    this.prune(path);
  }

  match(topic: string, visit: (entry: PatternEntry) => void): void {
    if (this.root.literals.size === 0 && this.root.plus === null && this.root.terminal === null && this.root.hash === null) return;
    const parts = topic.split('/');
    const stack: { node: TrieNode; depth: number }[] = [{ node: this.root, depth: 0 }];
    while (stack.length > 0) {
      const current = stack.pop()!;
      if (current.node.hash) visit(current.node.hash);
      if (current.depth === parts.length) {
        if (current.node.terminal) visit(current.node.terminal);
        continue;
      }
      const literal = current.node.literals.get(parts[current.depth]);
      if (literal) stack.push({ node: literal, depth: current.depth + 1 });
      if (current.node.plus) stack.push({ node: current.node.plus, depth: current.depth + 1 });
    }
  }

  private prune(path: { parent: TrieNode; part: string; node: TrieNode }[]): void {
    for (let index = path.length - 1; index >= 0; index--) {
      const { parent, part, node } = path[index];
      if (node.terminal || node.hash || node.plus || node.literals.size > 0) return;
      if (part === '+') parent.plus = null;
      else parent.literals.delete(part);
    }
  }
}

const callbackOwner = new AsyncLocalStorage<LocalListener<any>>();

/** Runs one callback at a time. When messages wait faster than it handles them, the oldest are dropped. */
class LocalListener<T> {
  active = true;
  failure: Error | null = null;
  private readonly queue: Array<{ data: T; meta: PubSubMessageMeta } | undefined> = [];
  private readonly capacity = DEFAULT_CONFIG.pubsub.listenerQueueCapacity;
  private head = 0;
  private tail = 0;
  private size = 0;
  /** Since the queue was last empty: one log when it starts, one when it ends. */
  private dropped = 0;
  private running = false;
  private resolveClosed!: () => void;
  readonly closed: Promise<void>;

  constructor(
    private readonly pattern: string,
    private readonly handler: PubSubHandler<T>,
    private readonly logger: Logger,
    private readonly onFailure: (error: Error) => void,
  ) {
    this.closed = new Promise(resolve => {
      this.resolveClosed = resolve;
    });
  }

  enqueue(data: T, meta: PubSubMessageMeta): void {
    if (!this.active) return;
    if (this.size === this.capacity) {
      this.takeOldest();
      if (this.dropped++ === 0) this.logger.error(`[PubSub:${this.pattern}] Callback too slow: dropping its oldest messages`);
    }

    this.queue[this.tail] = { data, meta };
    this.tail = (this.tail + 1) % this.capacity;
    this.size++;
    if (!this.running) {
      this.running = true;
      void callbackOwner.run(this, () => this.consume());
    }
  }

  get insideCallback(): boolean {
    return callbackOwner.getStore() === this;
  }

  fail(error: Error): void {
    this.failure = error;
    this.deactivate();
    this.onFailure(error);
  }

  deactivate(): void {
    if (!this.active) return;
    this.active = false;
    this.queue.length = 0;
    this.head = 0;
    this.tail = 0;
    this.size = 0;
    if (!this.running) this.resolveClosed();
  }

  private async consume(): Promise<void> {
    while (this.active && this.size > 0) {
      const message = this.takeOldest();
      try {
        await this.handler(message.data, message.meta);
      } catch (error) {
        this.logger.error('[PubSub] handler error', error);
      }
    }
    if (this.dropped > 0) {
      this.logger.error(`[PubSub:${this.pattern}] ${this.dropped} messages were dropped`);
      this.dropped = 0;
    }
    this.running = false;
    if (!this.active) this.resolveClosed();
  }

  private takeOldest(): { data: T; meta: PubSubMessageMeta } {
    const message = this.queue[this.head]!;
    this.queue[this.head] = undefined;
    this.head = (this.head + 1) % this.capacity;
    this.size--;
    return message;
  }
}

export class NexoTopic<T = any> {
  constructor(private readonly broker: NexoPubSub, public readonly name: string) { }

  publish(data: T, options: PublishOptions = {}): Promise<void> {
    return this.broker.publish(this.name, data, options);
  }

  clearRetained(): Promise<void> {
    return this.broker.clearRetained(this.name);
  }

  subscribe(callback: PubSubHandler<T>): Promise<Subscription> {
    return this.broker.subscribe(this.name, callback);
  }
}

export class NexoPattern<T = any> {
  constructor(private readonly broker: NexoPubSub, public readonly pattern: string) { }

  subscribe(callback: PubSubHandler<T>): Promise<Subscription> {
    return this.broker.subscribe(this.pattern, callback);
  }
}

export class NexoPubSub {
  private readonly entries = new Map<string, PatternEntry>();
  private readonly exact = new Map<string, PatternEntry>();
  private readonly wildcard = new PatternTrie();
  private nextListenerId = 1;

  constructor(private readonly session: NexoSession, private readonly logger: Logger) {
    session.onPush = (topic, data, replayPattern) => this.dispatch(topic, data, replayPattern);

    session.on('reconnect', () => {
      void this.restoreSubscriptions();
    });
  }

  topic<T = any>(concrete: string): NexoTopic<T> {
    NexoPubSub.validateTopic(concrete);
    return new NexoTopic<T>(this, concrete);
  }

  pattern<T = any>(wildcard: string): NexoPattern<T> {
    NexoPubSub.validatePattern(wildcard);
    return new NexoPattern<T>(this, wildcard);
  }

  async publish(topic: string, data: any, options: PublishOptions): Promise<void> {
    await PubSubCommands.publish(this.session, topic, data, options);
  }

  async clearRetained(topic: string): Promise<void> {
    await PubSubCommands.clear(this.session, topic);
  }

  async subscribe<T>(pattern: string, callback: PubSubHandler<T>): Promise<Subscription> {
    let entry = this.entries.get(pattern);
    if (!entry) {
      entry = {
        pattern,
        wildcard: NexoPubSub.isWildcard(pattern),
        listeners: new Map(),
        wireSubscribed: false,
        transition: Promise.resolve(),
      };
      this.entries.set(pattern, entry);
      if (entry.wildcard) this.wildcard.insert(pattern, entry);
      else this.exact.set(pattern, entry);
    }

    const listenerId = this.nextListenerId++;
    const listener = new LocalListener<T>(pattern, callback, this.logger, error => {
      void this.handleFailure(entry!, listenerId, listener, error);
    });
    entry.listeners.set(listenerId, listener);

    try {
      await this.ensureWireSubscribed(entry);
      if (listener.failure) throw listener.failure;
    } catch (error) {
      await this.detach(entry, listenerId, listener).catch(() => undefined);
      throw error;
    }

    return this.session.track(new Subscription(
      () => this.detach(entry!, listenerId, listener),
      () => listener.active,
      listener.closed,
      () => listener.failure,
      () => listener.insideCallback,
    ));
  }

  private dispatch(topic: string, data: any, replayPattern?: string): void {
    if (replayPattern !== undefined) {
      const entry = this.entries.get(replayPattern);
      if (entry) this.dispatchEntry(entry, topic, data);
      return;
    }
    const exactEntry = this.exact.get(topic);
    if (exactEntry) this.dispatchEntry(exactEntry, topic, data);
    this.wildcard.match(topic, entry => this.dispatchEntry(entry, topic, data));
  }

  private dispatchEntry(entry: PatternEntry, topic: string, data: any): void {
    const meta = { topic };
    for (const listener of entry.listeners.values()) {
      listener.enqueue(data, meta);
    }
  }

  private async detach(entry: PatternEntry, listenerId: number, listener: LocalListener<any>): Promise<void> {
    if (entry.listeners.get(listenerId) !== listener) {
      await listener.closed;
      return;
    }

    entry.listeners.delete(listenerId);
    listener.deactivate();
    let transition: Promise<void> = Promise.resolve();
    if (entry.listeners.size === 0) {
      transition = this.enqueueTransition(entry, async () => {
        if (entry.listeners.size > 0) return;
        try {
          // Best-effort: a dead socket must not make stop() fail. Sent even when
          // the SUB failed, since the server may have applied it before a timeout.
          if (this.session.isConnected) {
            await PubSubCommands.unsubscribe(this.session, entry.pattern);
          }
        } catch (error) {
          this.logger.error(`[PubSub] UNSUB for "${entry.pattern}" failed`, error);
        } finally {
          entry.wireSubscribed = false;
          if (entry.listeners.size === 0) this.removeEntry(entry);
        }
      });
    }
    await Promise.all([transition, listener.closed]);
  }

  private ensureWireSubscribed(entry: PatternEntry): Promise<void> {
    return this.enqueueTransition(entry, async () => {
      if (entry.listeners.size === 0 || entry.wireSubscribed) return;
      await PubSubCommands.subscribe(this.session, entry.pattern);
      entry.wireSubscribed = true;
    });
  }

  private enqueueTransition(entry: PatternEntry, operation: () => Promise<void>): Promise<void> {
    const transition = entry.transition.catch(() => undefined).then(operation);
    entry.transition = transition;
    void transition.catch(() => undefined);
    return transition;
  }

  private removeEntry(entry: PatternEntry): void {
    if (this.entries.get(entry.pattern) !== entry || entry.listeners.size > 0) return;
    this.entries.delete(entry.pattern);
    if (entry.wildcard) this.wildcard.remove(entry.pattern, entry);
    else this.exact.delete(entry.pattern);
  }

  private async handleFailure(entry: PatternEntry, listenerId: number, listener: LocalListener<any>, error: Error): Promise<void> {
    this.logger.error(`[PubSub] ${error.message}`);
    try {
      await this.detach(entry, listenerId, listener);
    } catch (detachError) {
      this.logger.error(`[PubSub] Failed to stop listener for "${entry.pattern}"`, detachError);
    }
  }

  private async restoreSubscriptions(): Promise<void> {
    const entries = Array.from(this.entries.values()).filter(entry => entry.listeners.size > 0);
    if (entries.length === 0) return;
    this.logger.info(`[PubSub] Restoring ${entries.length} subscription(s)...`);
    await Promise.all(entries.map(entry => this.enqueueTransition(entry, () => this.restoreEntry(entry))));
  }

  private async restoreEntry(entry: PatternEntry): Promise<void> {
    entry.wireSubscribed = false;
    if (entry.listeners.size === 0) return;
    try {
      await PubSubCommands.subscribe(this.session, entry.pattern);
      entry.wireSubscribed = true;
    } catch (error) {
      this.logger.error(`[PubSub] Failed to resubscribe to ${entry.pattern}`, error);
      // Connection lost again: the next reconnect retries the restore.
      if (!this.session.isConnected) return;
      for (const listener of [...entry.listeners.values()]) listener.fail(error as Error);
    }
  }

  private static isWildcard(pattern: string): boolean {
    return pattern.split('/').some(part => part === '+' || part === '#');
  }

  private static validateTopic(topic: string): void {
    const parts = topic.split('/');
    if (!topic || parts.some(part => part === '')) throw new Error('[PubSub] Topic cannot contain empty segments');
    if (parts.some(part => part.includes('+') || part.includes('#'))) {
      throw new Error(`[PubSub] Concrete topic cannot contain wildcards: "${topic}"`);
    }
  }

  private static validatePattern(pattern: string): void {
    const parts = pattern.split('/');
    if (!pattern || parts.some(part => part === '')) throw new Error('[PubSub] Pattern cannot contain empty segments');
    let wildcard = false;
    for (let index = 0; index < parts.length; index++) {
      const part = parts[index];
      if (part.includes('+') && part !== '+') throw new Error('[PubSub] + wildcard must occupy an entire segment');
      if (part.includes('#') && part !== '#') throw new Error('[PubSub] # wildcard must occupy an entire segment');
      if (part === '#' && index !== parts.length - 1) throw new Error('[PubSub] # wildcard must be the last segment');
      wildcard ||= part === '+' || part === '#';
    }
    if (!wildcard) throw new Error(`[PubSub] Pattern must contain a wildcard segment: "${pattern}"`);
  }
}
