export class Subscription {
  private stopPromise: Promise<void> | null = null;

  constructor(
    private readonly stopFn: () => Promise<void>,
    private readonly activeFn: () => boolean,
    public readonly closed: Promise<void>,
    private readonly errorFn: () => unknown,
    private readonly insideCallbackFn: () => boolean = () => false,
  ) { }

  get active(): boolean {
    return this.stopPromise === null && this.activeFn();
  }

  get error(): unknown {
    return this.errorFn();
  }

  stop(): Promise<void> {
    if (this.stopPromise === null) {
      this.stopPromise = Promise.resolve().then(() => this.stopFn());
      void this.stopPromise.catch(() => undefined);
    }
    // The stop waits for the running callback: awaiting it from there would deadlock.
    return this.insideCallbackFn() ? Promise.resolve() : this.stopPromise;
  }
}
