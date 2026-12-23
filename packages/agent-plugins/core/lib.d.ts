export function countBy<T, K extends PropertyKey>(items: readonly T[], keyOf: (item: T) => K): Record<K, number>
export function sumBy<T>(items: readonly T[], valueOf: (item: T) => number): number
export function uniqBy<T, U>(items: readonly T[], keyOf: (item: T) => U): T[]
