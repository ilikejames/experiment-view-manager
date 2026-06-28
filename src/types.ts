declare const _brand: unique symbol;

export type Timestamp = number & { readonly [_brand]: 'Timestamp' };
export type Milliseconds = number & { readonly [_brand]: 'Milliseconds' };

export type Acc<T> = {
  readonly state: Map<Timestamp, T>;
  readonly added: Set<Timestamp>;
  readonly removed: Set<Timestamp>;
};

export type Data = {
  readonly update: Timestamp;
};

export const ts = (n: number): Timestamp => n as Timestamp;
export const ms = (n: number): Milliseconds => n as Milliseconds;

export const emptyAcc = <T>(): Acc<T> => ({
  state: new Map(),
  added: new Set(),
  removed: new Set(),
});
