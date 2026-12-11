const memberCountries = new Set(["US", "UK", "CA", "DE"]);

export function readMemberSessionId(token: string | null) {
  const claims = token?.split(".")[1];
  if (!claims) return null;
  try {
    const { member_id } = JSON.parse(atob(claims.replace(/-/g, "+").replace(/_/g, "/")));
    return Number.isSafeInteger(member_id) && member_id > 0 ? member_id as number : null;
  } catch {
    return null;
  }
}

export function normalizeMemberCountryAccess(access: unknown, countries?: unknown, modules?: unknown) {
  const stored = access && typeof access === "object" && !Array.isArray(access) ? Object.entries(access) : [];
  const entries = stored.length ? stored : Array.isArray(countries) ? countries.map((country) => [country, modules]) : [];
  const grants: Record<string, string[]> = {};

  for (const [country, allowedModules] of entries) {
    const key = String(country).trim().toUpperCase();
    if (memberCountries.has(key)) grants[key] = Array.isArray(allowedModules) ? allowedModules.map(String) : [];
  }
  return grants;
}
