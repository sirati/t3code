const renameStarters = new Map<string, () => boolean>();

export function registerThreadRenameStarter(
  threadKey: string,
  startRename: () => boolean,
): () => void {
  renameStarters.set(threadKey, startRename);
  return () => {
    if (renameStarters.get(threadKey) === startRename) {
      renameStarters.delete(threadKey);
    }
  };
}

export function hasThreadRenameStarter(threadKey: string): boolean {
  return renameStarters.has(threadKey);
}

export function startRegisteredThreadRename(threadKey: string): boolean {
  return renameStarters.get(threadKey)?.() ?? false;
}
