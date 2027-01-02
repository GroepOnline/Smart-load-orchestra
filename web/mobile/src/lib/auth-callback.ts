export function isAuthCallbackLocation(callbackPath: string): boolean {
  const loc = globalThis.location;
  if (!loc) return false;
  return loc.pathname === callbackPath || loc.pathname === `${callbackPath}/`;
}

export function stripCallbackQueryFromUrl(): void {
  try {
    globalThis.history?.replaceState({}, "", "/app");
  } catch {
    // Ignore restricted history APIs.
  }
}
