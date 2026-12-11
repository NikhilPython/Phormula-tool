// TypeScript fallback for platform-specific auth storage modules.
// Metro selects authStorage.native.ts on devices and authStorage.web.ts in browsers.
export { getItemAsync, setItemAsync, deleteItemAsync } from "expo-secure-store";
