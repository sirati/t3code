export function rememberBoundedMap<K, V>(map: Map<K, V>, key: K, value: V, maxSize: number): void {
  map.delete(key);
  map.set(key, value);
  for (const oldest of map.keys()) {
    if (map.size <= maxSize) break;
    map.delete(oldest);
  }
}

export function setBoundedMap<K, V>(map: Map<K, V>, key: K, value: V, maxSize: number): void {
  rememberBoundedMap(map, key, value, maxSize);
}

export function rememberBoundedSet<K>(set: Set<K>, key: K, maxSize: number): void {
  set.delete(key);
  set.add(key);
  for (const oldest of set) {
    if (set.size <= maxSize) break;
    set.delete(oldest);
  }
}

export function parseEnvBoolean(value: string | undefined): boolean | undefined {
  if (value === undefined) return undefined;
  const normalized = value.trim().toLowerCase();
  if (normalized === "1" || normalized === "true" || normalized === "on") return true;
  if (normalized === "0" || normalized === "false" || normalized === "off") return false;
  return undefined;
}

export function parseEnvInt(value: string | undefined, min: number): number | undefined {
  if (value === undefined) return undefined;
  const parsed = Number.parseInt(value.trim(), 10);
  return Number.isSafeInteger(parsed) && parsed >= min ? parsed : undefined;
}

export function parseEnvPositiveInt(value: string | undefined, min = 1): number | undefined {
  return parseEnvInt(value, min);
}
